"""每层等待分布指标测试（D113、D114）。

与 test_layer_wait.py 的分工：那边覆盖单等待项的出口语义与打点字段，这边
覆盖 D114 记录的聚合形态——多请求合并等待项逐计划落记录、跨层累积记录与
drain 清空语义、主干形态计划过滤与段回执聚合齐的等待判定（D148/D149）、
开关配置解析两态（D137 放行口径的构造侧）。等待读数经 drain_layer_waits
取出，bench 侧按层聚合分布的口径测试在 bench/test_bench_layer_metrics.py
（D114 bench 报告按层聚合出分布）。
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
    extra: dict = {
        "block_size": 4,
        "model_identity": "Qwen/Qwen3-1.7B@r20261213",
    }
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


def _plan(request_id: str = "r1", *, num_layers: int = 1) -> LoadPlan:
    # D148 层数本地推导：num_layers 是计划层段数，0 表示主干形态（D113）。
    return LoadPlan(
        request_id=request_id,
        block_hashes=("h0", "h1"),
        vllm_block_ids=(7, 8),
        block_seq_start=0,
        block_size=4,
        done=False,
        num_layers=num_layers,
        block_deadlines=(90000, 90000),
    )


# --------------------------------------- 多请求合并等待项逐计划落记录（D114）


def test_multi_request_wait_records_one_row_per_plan():
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _connector(aggregator, clock=clock)
    _register_layers(connector)
    # 同层两个请求的合并等待项：等待出口逐计划落记录（D114 每条含请求 id），
    # 两条记录等待时长同窗、出口类型一致。层 0 段回执在等待中段聚合齐（轮
    # 询回调补回执），等待非零才计（D114 零等待不计）。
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
    # 取出全部记录，再 drain 为空（取出并清空语义）。两层段回执都在等待中
    # 段聚合齐（轮询回调按当层补回执）。
    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(loads=[_plan("r1", num_layers=2)])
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
        KVFerryConnectorMetadata(loads=[_plan("r1", num_layers=2)])
    )
    connector._layer_wait_poll = poll_for(1)
    connector.wait_for_layer_load("layer1")
    records = connector.drain_layer_waits()
    assert [(record.layer_no, record.wait_ms) for record in records] == [
        (0, 10),
        (1, 10),
    ]
    assert all(record.exit_type == "assembled" for record in records)
    assert connector.drain_layer_waits() == []


# --------------------------------- 主干形态过滤与段聚合齐判定（D148/D149）


def test_wait_filters_trunk_plans_without_layers():
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _connector(aggregator, clock=clock)
    _register_layers(connector)
    # D148 主干形态计划（num_layers=0）不等待：同 meta 里层段计划照常等待，
    # 等待记录只落层段计划（D114 每条含请求 id）。
    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(
            loads=[_plan("r0", num_layers=0), _plan("r1", num_layers=1)]
        )
    )

    def poll() -> None:
        clock.advance(10)
        aggregator.register("r1", 0, 1)
        aggregator.record("r1", "assembled", 0, clock())

    connector._layer_wait_poll = poll
    connector.wait_for_layer_load("layer0")
    records = connector.drain_layer_waits()
    assert [record.request_id for record in records] == ["r1"]
    assert {record.layer_no for record in records} == {0}
    assert {record.wait_ms for record in records} == {10}
    assert {record.exit_type for record in records} == {"assembled"}


def test_wait_requires_all_block_segments_of_layer():
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _connector(aggregator, clock=clock)
    _register_layers(connector)
    # D109/D149 层事件按段回执聚合：计划两块，仅一块的第 0 段到时等待不
    # 返回（层期限未到、无失败态），全部块的第 0 段齐才按装配齐出口返回。
    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(loads=[_plan("r1", num_layers=1)])
    )
    aggregator.register("r1", 0, 2)
    aggregator.record("r1", "h0", 0, clock())
    rounds = iter(range(1))

    def poll() -> None:
        clock.advance(10)
        if next(rounds, None) == 0:
            # 首轮只推进时钟：另一块的段回执未到，层事件不齐。
            return
        aggregator.record("r1", "h1", 0, clock())

    connector._layer_wait_poll = poll
    connector.wait_for_layer_load("layer0")
    records = connector.drain_layer_waits()
    assert len(records) == 1
    assert records[0].exit_type == "assembled"
    assert records[0].wait_ms == 20


def test_layer_waits_are_not_recorded_when_layered_disabled():
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _connector(aggregator, clock=clock, layered=False)
    _register_layers(connector)
    # D113 开关关闭回主干：等待回调直接返回，无任何层等待记录（D114 读数
    # 只在层间流水形态产生）。
    connector.bind_connector_metadata(KVFerryConnectorMetadata(loads=[_plan("r1")]))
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
