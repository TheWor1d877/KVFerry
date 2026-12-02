"""每层等待分布指标测试（D113、D114，11.4 M4 缺口闭合）。

与 test_layer_wait.py 的分工：那边覆盖单等待项的出口语义与打点字段，这边
覆盖 D114 记录的聚合形态——多请求合并等待项逐计划落记录、跨层累积记录与
drain 清空语义、开关配置解析两态（D137 放行口径的构造侧）。等待读数经
drain_layer_waits 取出，bench 侧按层聚合分布的口径测试在
bench/test_bench_layer_metrics.py（D114 bench 报告按层聚合出分布）。
"""

from types import SimpleNamespace

import pytest
import torch
from vllm.config.kv_transfer import KVTransferConfig
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole

from kvferry_connector.hooks import HookAggregator
from kvferry_connector.layer import LayerAggregator
from kvferry_connector.upstream import (
    KVFerryConnector,
    KVFerryConnectorMetadata,
    LoadPlan,
)

BLOCK_SPAN = 64


class FakeClock:
    """可手动推进的单调时钟，返回毫秒。"""

    def __init__(self, now: int = 1000) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


def _connector(
    aggregator: LayerAggregator,
    *,
    clock: FakeClock | None = None,
    layered: bool | str | None = None,
) -> KVFerryConnector:
    now = clock or FakeClock()
    extra: dict = {"block_size": 4}
    if layered is not None:
        # D113 开关显式注入；str 形态供非法取值用例。
        extra["layered_prefill_enabled"] = layered
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config=extra,
    )
    return KVFerryConnector(
        SimpleNamespace(
            kv_transfer_config=cfg,
            cache_config=SimpleNamespace(block_size=4),
        ),
        KVConnectorRole.WORKER,
        None,
        hooks=HookAggregator(),
        clock=now,
        block_size=4,
        layer_aggregator=aggregator,
        layer_wait_poll=lambda: now.advance(10),
    )


def _register_layers(connector: KVFerryConnector) -> None:
    connector.register_kv_caches(
        {
            "layer0": torch.zeros(2, BLOCK_SPAN, dtype=torch.uint8),
            "layer1": torch.zeros(2, BLOCK_SPAN, dtype=torch.uint8),
        }
    )


def _plan(request_id: str = "r1", *, layer_nos=(0, 0)) -> LoadPlan:
    return LoadPlan(
        request_id=request_id,
        block_hashes=("h0", "h1"),
        vllm_block_ids=(7, 8),
        block_seq_start=0,
        block_size=4,
        done=False,
        block_layer_nos=layer_nos,
        block_deadlines=(90000, 90000),
    )


def _seed_layer_event(
    aggregator: LayerAggregator, request_id: str, layer_no: int
) -> None:
    aggregator.register(request_id, layer_no, 1)
    aggregator.record(request_id, "assembled", layer_no, 0)


# --------------------------------------- 多请求合并等待项逐计划落记录（D114）


def test_multi_request_wait_records_one_row_per_plan():
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _connector(aggregator, clock=clock)
    _register_layers(connector)
    # 同层两个请求的合并等待项：等待出口逐计划落记录（D114 每条含请求 id），
    # 两条记录等待时长同窗、出口类型一致。层事件在等待中段聚合齐（轮询回
    # 调补回执），等待非零才计（D114 零等待不计）。
    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(loads=[_plan("r1"), _plan("r2")])
    )

    def poll() -> None:
        clock.advance(10)
        for request_id in ("r1", "r2"):
            aggregator.register(request_id, 0, 1)
            aggregator.record(request_id, "assembled", 0, clock())

    connector._layer_wait_poll = poll
    connector.wait_for_layer_load("layer0")
    records = connector.drain_layer_waits()
    assert [record.request_id for record in records] == ["r1", "r2"]
    assert {record.layer_no for record in records} == {0}
    assert {record.wait_ms for record in records} == {10}
    assert {record.exit_type for record in records} == {"assembled"}


# ----------------------------------------------- 跨层累积与 drain 清空（D114）


def test_layer_waits_accumulate_across_layers_and_drain_clears():
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _connector(aggregator, clock=clock)
    _register_layers(connector)
    # 同一请求跨两层的等待逐层累积：层 0 等 10ms、层 1 再等 10ms，一次 drain
    # 取出全部记录，再 drain 为空（取出并清空语义）。层事件都在等待中段聚
    # 合齐（轮询回调按当层补回执）。
    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(loads=[_plan("r1", layer_nos=(0, 0))])
    )

    def poll_for(layer_no: int):
        def poll() -> None:
            clock.advance(10)
            aggregator.register("r1", layer_no, 1)
            aggregator.record("r1", "assembled", layer_no, clock())

        return poll

    connector._layer_wait_poll = poll_for(0)
    connector.wait_for_layer_load("layer0")
    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(loads=[_plan("r1", layer_nos=(1, 1))])
    )
    connector._layer_wait_poll = poll_for(1)
    connector.wait_for_layer_load("layer1")
    records = connector.drain_layer_waits()
    assert [(record.layer_no, record.wait_ms) for record in records] == [(0, 10), (1, 10)]
    assert all(record.exit_type == "assembled" for record in records)
    assert connector.drain_layer_waits() == []


def test_layer_waits_are_not_recorded_when_layered_disabled():
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _connector(aggregator, clock=clock, layered=False)
    _register_layers(connector)
    # D113 开关关闭回主干：等待回调直接返回，无任何层等待记录（D114 读数
    # 只在层间流水形态产生）。
    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(loads=[_plan("r1")])
    )
    connector.wait_for_layer_load("layer0")
    assert connector.drain_layer_waits() == []


# ----------------------------------------------- 开关配置解析两态（D113/D137）


def test_layered_prefill_config_resolves_both_states():
    # D113 配置键布尔解析：缺省 true（层间流水形态），显式 false 回主干
    # async 口径（D137 放行口径的构造侧）。
    assert _connector(LayerAggregator())._layered_prefill is True
    assert _connector(LayerAggregator(), layered=False)._layered_prefill is False


def test_layered_prefill_config_rejects_non_bool():
    with pytest.raises(ValueError, match="layered_prefill_enabled must be a bool"):
        _connector(LayerAggregator(), layered="on")