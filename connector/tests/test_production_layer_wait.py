"""生产装配路径的层等待接线测试（D111/D112/D114）。

生产装载路径构造 connector（SCHEDULER 角色三位置参数 + extra_config 存储
地址，不经 demo 全参接线）：装配把层事件聚合器与块状态视图接进装配中心，
等待回调消费点经装配中心回落读取，构造期快照缺席不短路等待回调。时钟注入
与轮询推进对齐 test_layer_wait.py 替身风格，不 sleep、不连存储节点。
"""

from types import SimpleNamespace

import pytest
import torch
from vllm.config.kv_transfer import KVTransferConfig
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole

import kvferry_connector.upstream as upstream
from kvferry_connector.state import BlockState
from kvferry_connector.upstream import (
    AssemblyHub,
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


@pytest.fixture()
def hub(monkeypatch):
    """每个用例独立的进程内装配中心，避免跨用例污染。"""
    fresh = AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", fresh)
    yield fresh
    fresh.reset()


def _kv_cache_config(num_blocks: int = 16) -> SimpleNamespace:
    return SimpleNamespace(
        num_blocks=num_blocks,
        kv_cache_tensors=[
            SimpleNamespace(
                layers=["layer0"],
                offset=0,
                layer_stride=num_blocks * BLOCK_SPAN,
                block_stride=BLOCK_SPAN,
            )
        ],
        kv_cache_groups=[SimpleNamespace()],
        hash_block_size=4,
    )


def _vllm_config(extra: dict) -> SimpleNamespace:
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config=extra,
    )
    return SimpleNamespace(
        kv_transfer_config=cfg,
        cache_config=SimpleNamespace(block_size=4),
        compilation_config=None,
    )


def _production_connector(clock: FakeClock, poll=None) -> KVFerryConnector:
    # 生产装载路径形态：只有三个位置参数，等待读数不经构造注入。
    extra = {
        "block_size": 4,
        "deadline_ms": 5000,
        "recv_buffer_mib": 1,
        "storage_addr": "127.0.0.1:1",
        "model_identity": "Qwen/Qwen3-1.7B@r20261213",
    }
    return KVFerryConnector(
        _vllm_config(extra),
        KVConnectorRole.SCHEDULER,
        _kv_cache_config(),
        clock=clock,
        layer_wait_poll=poll,
    )


def _register_layers(connector: KVFerryConnector) -> None:
    connector.register_kv_caches(
        {"layer0": torch.zeros(16, BLOCK_SPAN, dtype=torch.uint8)}
    )


def _plan(deadlines: tuple[int, ...] = (1030, 1030)) -> LoadPlan:
    return LoadPlan(
        request_id="r1",
        block_hashes=("h0", "h1"),
        vllm_block_ids=(7, 8),
        block_seq_start=0,
        block_size=4,
        done=False,
        num_layers=1,
        block_deadlines=deadlines,
    )


def test_production_assembly_wires_layer_wait_views(hub):
    # 生产装配形态（D111）：装配把层事件聚合器与块状态视图接进装配中心，
    # 构造期快照缺席（接线完成晚于 connector 构造，时序竞态形态），等待
    # 回调消费点经装配中心回落读取可达聚合器。
    connector = _production_connector(FakeClock())
    engine = connector._transfer_engine
    assert engine is not None
    assert engine.ready
    assert hub.layer_aggregator is engine.scheduler.layer_aggregator
    assert hub.block_states is not None
    assert connector._layer_aggregator is None
    # 块状态视图读调度器块表：未登记返回 None，登记后返回状态值。
    assert hub.block_states.state("r1", "h0") is None
    engine.scheduler._table.register("r1", "h0", 0, "nodeA")
    assert hub.block_states.state("r1", "h0") == BlockState.NOT_SENT.value
    assert hub.block_states.gear_blocks() >= 0
    connector.shutdown()


def test_production_path_wait_reaches_aggregator_and_records(hub):
    # 已知答案探针：生产装配路径构造下等待回调不被第一闸门短路，层事件
    # 聚合器经装配中心回落读取，等待循环推进到层期限出口并产 wait 记录。
    clock = FakeClock()
    connector = _production_connector(clock, poll=lambda: clock.advance(10))
    _register_layers(connector)
    connector.bind_connector_metadata(KVFerryConnectorMetadata(loads=(_plan(),)))
    aggregator = hub.layer_aggregator
    assert aggregator is not None
    # 层 0 注册层块数但段回执未喂齐：等待循环推进到层期限出口（D112）。
    aggregator.register("r1", 0, 1)
    connector.wait_for_layer_load("layer0")
    records = connector.drain_layer_waits()
    assert len(records) == 1
    assert records[0].request_id == "r1"
    assert records[0].layer_no == 0
    assert records[0].exit_type == "deadline"
    # 期限 1030（轮询推进 30ms）+ 收敛轮询 200ms（撤读时序闭合）。
    assert records[0].wait_ms == 230
    connector.shutdown()


def test_wait_gap_logs_warning_when_aggregator_unset(hub, caplog):
    # 防静默失效（D111）：层间流水开启且本步 meta 带未终态装配计划而聚合器
    # 缺席时打 warning；每实例至多一条，重复回调不刷屏，不产 wait 记录。
    import logging

    clock = FakeClock()
    connector = _production_connector(clock)
    _register_layers(connector)
    connector.bind_connector_metadata(KVFerryConnectorMetadata(loads=(_plan(),)))
    hub.unbind_transfer()
    with caplog.at_level(logging.WARNING, logger="kvferry_connector.upstream"):
        connector.wait_for_layer_load("layer0")
        connector.wait_for_layer_load("layer0")
    lines = [
        record.getMessage()
        for record in caplog.records
        if "kvferry layer wait gap" in record.getMessage()
    ]
    assert len(lines) == 1
    assert "reason=aggregator_unset" in lines[0]
    assert connector.drain_layer_waits() == []
    connector.shutdown()
