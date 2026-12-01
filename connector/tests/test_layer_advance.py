"""提前一层出队与层号上报测试（D108/D110、R73）。

出队判定按层号不超过基线加一提前交付，其余层照块期限排序；层号读数经非核心
钩子聚合随决策查询上报，指令基线取下发时刻最新读数。时钟、决策调用、回执与
装配链路全部注入，不 sleep、不连网络。
"""

import logging
from types import SimpleNamespace

import pytest
import torch
from vllm.config.kv_transfer import KVTransferConfig
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole
from vllm.sampling_params import SamplingParams
from vllm.v1.core.kv_cache_manager import KVCacheBlocks
from vllm.v1.core.kv_cache_utils import KVCacheBlock
from vllm.v1.outputs import KVConnectorOutput
from vllm.v1.request import Request

import kvferry_connector.upstream as upstream
from kvferry_connector import decision_pb2, storage_pb2
from kvferry_connector.buffer import PinnedPool
from kvferry_connector.config import TransferConfig
from kvferry_connector.decision import DecisionClient
from kvferry_connector.hooks import HookAggregator, HookReporter
from kvferry_connector.scheduler import (
    AbortEvent,
    RequestDoneEvent,
    ScheduledBlock,
    Scheduler,
)
from kvferry_connector.state import BlockTable
from kvferry_connector.upstream import (
    LAYER_NO_STAT_KEY,
    AssemblyHub,
    Binding,
    KVFerryConnector,
    KVFerryConnectorStats,
    SchedulerRegistrar,
)

BLOCK_SIZE = 4
BLOCK_SPAN = 64


class FakeClock:
    """可手动推进的单调时钟，返回毫秒。"""

    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


def _make(
    cap: int = 8,
    slots: int = 8,
    block_bytes: int = 64,
    clock: FakeClock | None = None,
):
    now = clock or FakeClock()
    buffer = PinnedPool(slots * block_bytes, block_bytes)
    table = BlockTable()
    sent: list[ScheduledBlock] = []
    aborts: list[AbortEvent] = []
    dones: list[RequestDoneEvent] = []
    sched = Scheduler(
        TransferConfig(),
        table,
        buffer,
        now,
        sent.append,
        aborts.append,
        dones.append,
        cap,
    )
    return sched, table, buffer, sent, aborts, dones, now


class FakeDecisionCall:
    """注入的决策调用：回放预设响应，记录请求供断言读数组装。"""

    def __init__(self, response) -> None:
        self.response = response
        self.requests: list = []

    def __call__(self, request, timeout):
        self.requests.append(request)
        return self.response


def _retrieve_response(hashes: tuple[str, ...]):
    resp = decision_pb2.DecisionQueryResponse(
        action=decision_pb2.DECISION_ACTION_RETRIEVE
    )
    group = resp.layer_blocks.add(layer=storage_pb2.BLOCK_LAYER_REMOTE)
    for index, block_hash in enumerate(hashes):
        group.blocks.add(
            block_hash=block_hash, deadline_ms=5000 + index, node_id="nodeA"
        )
    return resp


def _hashes(count: int) -> list[bytes]:
    return [bytes([index]) * 32 for index in range(count)]


def _real_request(request_id: str, hashes: list[bytes]) -> Request:
    return Request(
        request_id=request_id,
        prompt_token_ids=list(range(len(hashes) * BLOCK_SIZE)),
        sampling_params=SamplingParams(max_tokens=2),
        pooling_params=None,
        block_hashes=list(hashes),
    )


def _real_blocks(block_ids: list[int]) -> KVCacheBlocks:
    return KVCacheBlocks(
        ([KVCacheBlock(block_id=block_id) for block_id in block_ids],)
    )


class FakeLookup:
    """命中查询假实现：决策路径不直查存储节点。"""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def lookup(self, block_hashes):
        hashes = list(block_hashes)
        self.calls.append(hashes)
        return []


class _DummyFetch:
    """守卫用的占位接收侧视图。"""

    def block_bytes(self) -> int:
        return BLOCK_SPAN

    def state(self, request_id: str, block_hash: str) -> str:
        return "pending"

    def data(self, block_hash: str) -> memoryview | None:
        return None


@pytest.fixture()
def hub(monkeypatch):
    """每个用例独立的进程内装配中心，避免跨用例污染。"""
    fresh = AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", fresh)
    yield fresh
    fresh.reset()


def _arm_hub(hub: AssemblyHub, registrar) -> None:
    """把装配链路接齐：worker 侧 HBM 用 uint8 张量，块字节与 block_span 一致。"""
    hub.bind_worker(
        {"layer0": torch.zeros(8, BLOCK_SPAN, dtype=torch.uint8)},
        SimpleNamespace(
            num_blocks=8,
            kv_cache_tensors=[
                SimpleNamespace(
                    layers=["layer0"],
                    offset=0,
                    layer_stride=8 * BLOCK_SPAN,
                    block_stride=BLOCK_SPAN,
                )
            ],
        ),
    )
    hub.bind_transfer(registrar=registrar, fetch=_DummyFetch())


def _make_connector(
    decision_call,
    hooks: HookAggregator,
    *,
    layer_provider=None,
):
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config={
            "deadline_ms": 1000,
            "block_size": BLOCK_SIZE,
        },
    )
    vllm_config = SimpleNamespace(
        kv_transfer_config=cfg,
        cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
    )
    return KVFerryConnector(
        vllm_config,
        KVConnectorRole.SCHEDULER,
        None,
        lookup=FakeLookup(),
        decision=DecisionClient(
            call=decision_call, timeout_ms=100, clock=FakeClock(0)
        ),
        hooks=hooks,
        clock=FakeClock(0),
        block_size=BLOCK_SIZE,
        layer_provider=layer_provider,
    )


def _worker_connector(hooks: HookAggregator):
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config={"block_size": BLOCK_SIZE},
    )
    vllm_config = SimpleNamespace(
        kv_transfer_config=cfg,
        cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
    )
    return KVFerryConnector(
        vllm_config,
        KVConnectorRole.WORKER,
        None,
        hooks=hooks,
        clock=FakeClock(0),
        block_size=BLOCK_SIZE,
    )


# ------------------------------------------------------- 提前一层出队（R73）


def test_layer_within_baseline_dequeues_ahead_of_deadline():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=3, slots=3)
    # R73 层号不超过基线加一的层提前出队：层 0 在基线内按层号桶先出，层 3
    # 与层 4 超基线加一改按期限，期限更紧的层 4 先于层 3。
    sched.enqueue(
        "r",
        [("l0", 0, 9000, 0), ("l3", 1, 1000, 3), ("l4", 2, 900, 4)],
        "nodeA",
        layer_no_baseline=1,
    )
    sched.tick()
    assert [b.block_id for b in sent] == ["l0", "l4", "l3"]


def test_layers_beyond_baseline_mix_with_trunk_by_deadline():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=3, slots=3)
    # R73 超基线加一的层不按层号优先：层 2 层号小于层 3 但期限更松，出队按
    # 期限与无层号块混排。
    sched.enqueue(
        "r",
        [("l2", 0, 700, 2), ("l3", 1, 500, 3), ("trunk", 2, 600)],
        "nodeA",
        layer_no_baseline=0,
    )
    sched.tick()
    assert [b.block_id for b in sent] == ["l3", "trunk", "l2"]


def test_layers_within_baseline_keep_layer_then_deadline_order():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=4, slots=4)
    # R73 基线内层照层号升序、同层期限升序（D108、R76）；无层号块期限再紧
    # 也排在层号桶之后。
    sched.enqueue(
        "r",
        [
            ("l0", 0, 9000, 0),
            ("l1", 1, 5000, 1),
            ("l2", 2, 8000, 2),
            ("trunk", 3, 1000),
        ],
        "nodeA",
        layer_no_baseline=2,
    )
    sched.tick()
    assert [b.block_id for b in sent] == ["l0", "l1", "l2", "trunk"]


def test_baseline_refresh_rebuckets_pending_blocks():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=1, slots=1)
    sched.enqueue("r", [("trunk", 0, 4000)], "nodeA")
    sched.enqueue("r", [("l2", 1, 5000, 2)], "nodeA", layer_no_baseline=0)
    sched.enqueue("r", [("l3", 2, 4500, 3)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["trunk"]
    # R73 基线随批次刷新：刷新后层 2 落回基线内，进层号桶，先于期限更紧的
    # 层 3 出队。
    sched.enqueue("r", [("l1", 3, 9000, 1)], "nodeA", layer_no_baseline=2)
    sched.on_block_done("trunk", 64)
    sched.tick()
    assert [b.block_id for b in sent] == ["trunk", "l1"]
    sched.on_block_done("l1", 64)
    sched.tick()
    assert [b.block_id for b in sent] == ["trunk", "l1", "l2"]
    sched.on_block_done("l2", 64)
    sched.tick()
    assert [b.block_id for b in sent] == ["trunk", "l1", "l2", "l3"]


# ------------------------------------------------------- 基线读数（D108）


def test_enqueue_without_baseline_keeps_previous_baseline():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=4, slots=4)
    sched.enqueue("r", [("b0", 0, 5000, 0)], "nodeA", layer_no_baseline=2)
    assert sched.request_layer_baseline("r") == 2
    # D108 基线随指令批次刷新，批次之间不更新：不带基线的批次读数保持旧值。
    sched.enqueue("r", [("b1", 1, 5000, 1)], "nodeA")
    assert sched.request_layer_baseline("r") == 2


# ------------------------------------------------------- 层号读数上报（D110）


def test_query_carries_layer_no_reading():
    # D110 决策客户端把层号读数组装进查询请求，缺省零值表示 prefill 未推进。
    call = FakeDecisionCall(response=_retrieve_response(("h1",)))
    client = DecisionClient(call=call, clock=FakeClock(0))
    client.query(prefix_hashes=["h1"], queue_length=1, last_layer_no=4)
    assert call.requests[0].last_layer_no == 4
    client.query(prefix_hashes=["h1"], queue_length=1)
    assert call.requests[1].last_layer_no == 0


def test_aggregator_records_layer_no_reading():
    # D110 层号从 0 起计数，读数按上报原值记录，零是合法读数。
    agg = HookAggregator()
    assert agg.last_layer_no() == 0
    reporter = HookReporter(sink=agg.feed, clock=FakeClock(1000))
    reporter.on_layer_advance(layer_no=0)
    assert agg.last_layer_no() == 0
    reporter.on_layer_advance(layer_no=3, now_ms=1050)
    assert agg.last_layer_no() == 3


def test_layer_reading_reported_in_decision_query(hub):
    # D110 层号读数经非核心钩子聚合随决策查询上报：connector 组装查询请求
    # 携带聚合器最新层号。
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    agg = HookAggregator()
    reporter = HookReporter(sink=agg.feed, clock=FakeClock(0))
    reporter.on_layer_advance(layer_no=3)
    call = FakeDecisionCall(
        response=_retrieve_response(tuple(h.hex() for h in hashes))
    )
    connector = _make_connector(
        call, agg, layer_provider=lambda request, matched: tuple(range(matched))
    )
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    assert call.requests[0].last_layer_no == 3


# ------------------------------------------------------- 指令基线（D108）


def test_binding_baseline_equals_latest_reading(hub):
    bindings: list[Binding] = []
    _arm_hub(hub, registrar=bindings.append)
    hashes = _hashes(3)
    agg = HookAggregator()
    reporter = HookReporter(sink=agg.feed, clock=FakeClock(0))
    reporter.on_layer_advance(layer_no=3)
    call = FakeDecisionCall(
        response=_retrieve_response(tuple(h.hex() for h in hashes))
    )
    connector = _make_connector(
        call, agg, layer_provider=lambda request, matched: tuple(range(matched))
    )
    request1 = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request1, 0)
    connector.update_state_after_alloc(request1, _real_blocks([7, 8]), 8)
    # D108 指令基线等于下发时刻决策侧最新层号读数，随指令批次刷新。
    reporter.on_layer_advance(layer_no=5)
    request2 = _real_request("r2", hashes)
    connector.get_num_new_matched_tokens(request2, 0)
    connector.update_state_after_alloc(request2, _real_blocks([9, 10]), 8)
    assert [b.layer_no_baseline for b in bindings] == [3, 5]
    assert [b.block_layer_nos for b in bindings] == [(0, 1), (0, 1)]


def test_binding_baseline_roundtrip_through_registrar(hub):
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=4, slots=4)
    _arm_hub(hub, registrar=SchedulerRegistrar(sched))
    hashes = _hashes(3)
    agg = HookAggregator()
    reporter = HookReporter(sink=agg.feed, clock=FakeClock(0))
    reporter.on_layer_advance(layer_no=3)
    call = FakeDecisionCall(
        response=_retrieve_response(tuple(h.hex() for h in hashes))
    )
    connector = _make_connector(
        call, agg, layer_provider=lambda request, matched: tuple(range(matched))
    )
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)
    # 指令基线往返：connector 读数进 Binding 基线，经 SchedulerRegistrar
    # 落成调度器请求级基线读数，逐块层号随指令下发（D108）。
    assert sched.request_layer_baseline("r1") == 3
    assert [b.layer_no for b in sent] == [0, 1]


def test_layer_nos_mismatch_falls_back_without_baseline(hub):
    bindings: list[Binding] = []
    _arm_hub(hub, registrar=bindings.append)
    hashes = _hashes(3)
    agg = HookAggregator()
    reporter = HookReporter(sink=agg.feed, clock=FakeClock(0))
    reporter.on_layer_advance(layer_no=3)
    call = FakeDecisionCall(
        response=_retrieve_response(tuple(h.hex() for h in hashes))
    )
    connector = _make_connector(
        call, agg, layer_provider=lambda request, matched: (0,)
    )
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)
    # D108 层号须逐块对齐命中块，不符按未携带层号回主干（D113），基线缺席。
    assert bindings[0].block_layer_nos == ()
    assert bindings[0].layer_no_baseline is None


# ------------------------------------------------------- 层名换算（D110、D111）


def test_wait_for_layer_load_records_layer_reading(hub):
    # D110 等待回调处记最近通过的层号：layer_name 经注册期层名表换算（D111），
    # kv_caches 键序即层序。
    agg = HookAggregator()
    connector = _worker_connector(agg)
    connector.register_kv_caches(
        {
            "layer0": torch.zeros(2, BLOCK_SPAN, dtype=torch.uint8),
            "layer1": torch.zeros(2, BLOCK_SPAN, dtype=torch.uint8),
        }
    )
    connector.wait_for_layer_load("layer1")
    assert agg.last_layer_no() == 1
    connector.wait_for_layer_load("layer0")
    # D110 层号从 0 起计数，零值层号是合法读数。
    assert agg.last_layer_no() == 0


def test_wait_for_layer_load_unknown_layer_keeps_reading(hub):
    # D111 层名不在注册期层名表内时不记读数；表未登记时同样不记。
    agg = HookAggregator()
    connector = _worker_connector(agg)
    connector.wait_for_layer_load("layer9")
    assert agg.last_layer_no() == 0
    connector.register_kv_caches(
        {"layer0": torch.zeros(2, BLOCK_SPAN, dtype=torch.uint8)}
    )
    connector.wait_for_layer_load("layer9")
    assert agg.last_layer_no() == 0


# ------------------------------------------------------- 日志打点


def test_layer_event_log_fields(caplog):
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue(
        "r", [("b0", 0, 5000, 0), ("b1", 1, 5000, 0)], "nodeA", layer_no_baseline=1
    )
    sched.tick()
    with caplog.at_level(logging.DEBUG, logger="kvferry_connector.scheduler"):
        sched.on_block_done("b0", 64)
        sched.on_block_done("b1", 64)
    # 层事件聚合完成打点字段齐全：请求 id、层号、层块数、聚合完成时刻与
    # 档位块数，打点不改变业务行为。
    lines = [
        r.getMessage() for r in caplog.records if "kvferry layer event" in r.getMessage()
    ]
    assert len(lines) == 1
    line = lines[0]
    assert "request_id=r" in line
    assert "layer_no=0" in line
    assert "block_count=2" in line
    assert "assembled_ms=" in line
    assert "gear_blocks=" in line


def test_layer_advance_log_fields(caplog):
    agg = HookAggregator()
    reporter = HookReporter(sink=agg.feed, clock=FakeClock(1000))
    with caplog.at_level(logging.DEBUG, logger="kvferry_connector.hooks"):
        reporter.on_layer_advance(layer_no=2)
        reporter.on_layer_advance(layer_no=3, now_ms=1040)
    # 层号读数更新打点字段齐全：请求 id、层号、距上层推进时长毫秒。
    lines = [
        r.getMessage()
        for r in caplog.records
        if "kvferry layer advance" in r.getMessage()
    ]
    assert len(lines) == 2
    assert "request_id=none" in lines[0]
    assert "layer_no=2" in lines[0]
    assert "delta_ms=0" in lines[0]
    assert "layer_no=3" in lines[1]
    assert "delta_ms=40" in lines[1]

# ------------------------------------------------------- 层号读数回流（D135）


def test_worker_stats_carries_layer_reading():
    # D135 worker 角色 get_kv_connector_stats 每步返回层号读数：读数取
    # worker 侧钩子聚合器最近读数，零值（prefill 未推进）同样回流。
    agg = HookAggregator()
    worker = _worker_connector(agg)
    worker.register_kv_caches(
        {
            "layer0": torch.zeros(2, BLOCK_SPAN, dtype=torch.uint8),
            "layer1": torch.zeros(2, BLOCK_SPAN, dtype=torch.uint8),
        }
    )
    stats = worker.get_kv_connector_stats()
    assert stats is not None
    assert stats.data.get(LAYER_NO_STAT_KEY) == 0
    worker.wait_for_layer_load("layer1")
    stats = worker.get_kv_connector_stats()
    assert stats.data.get(LAYER_NO_STAT_KEY) == 1
    # D110 层号从 0 起计数：layer0 换算层号 0，零值读数是合法读数。
    worker.wait_for_layer_load("layer0")
    assert worker.get_kv_connector_stats().data.get(LAYER_NO_STAT_KEY) == 0


def test_scheduler_updates_reading_from_worker_stats():
    # D135 调度进程 connector 在引擎既有 stats 汇总消费点
    # （update_connector_output）读出 worker 回流读数并更新非核心钩子
    # 聚合器的层号读数，每步一次。
    agg = HookAggregator()
    connector = _make_connector(FakeDecisionCall(response=None), agg)
    output = KVConnectorOutput()
    output.kv_connector_stats = KVFerryConnectorStats(layer_no=5)
    connector.update_connector_output(output)
    assert agg.last_layer_no() == 5
    # 回流读数非 KVFerry 形态或无层号键时不覆盖，读数保持既有值。
    other = KVConnectorOutput()
    other.kv_connector_stats = KVFerryConnectorStats(0.01)
    connector.update_connector_output(other)
    assert agg.last_layer_no() == 5


def test_instruction_baseline_uses_roundtrip_reading(hub):
    # D135 读数经 stats 通道往返闭环：worker 实例记读数 → worker stats
    # 回流 → 调度实例 update_connector_output 回填聚合器 → 随后指令基线
    # 取更新后的读数（模拟两份实例分居两侧、读数经 stats 往返）。
    worker_agg = HookAggregator()
    worker = _worker_connector(worker_agg)
    worker.register_kv_caches(
        {
            "layer0": torch.zeros(2, BLOCK_SPAN, dtype=torch.uint8),
            "layer1": torch.zeros(2, BLOCK_SPAN, dtype=torch.uint8),
        }
    )
    worker.wait_for_layer_load("layer1")
    output = KVConnectorOutput()
    output.kv_connector_stats = worker.get_kv_connector_stats()

    hashes = _hashes(2)
    agg = HookAggregator()
    call = FakeDecisionCall(
        response=_retrieve_response(tuple(h.hex() for h in hashes))
    )
    bindings: list[Binding] = []
    _arm_hub(hub, registrar=bindings.append)
    connector = _make_connector(
        call, agg, layer_provider=lambda request, matched: tuple(range(matched))
    )
    connector.update_connector_output(output)
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)
    # 指令基线取回流后的读数（worker 记到 layer1 → 读数 1），而非调度侧
    # 聚合器初始零值。
    assert bindings[0].layer_no_baseline == 1


def test_stats_aggregate_keeps_first_worker_reading():
    # D135 stats 聚合链先到的读数保留（TP 口径主 worker 值为准），后到的
    # 从 worker 读数不覆盖；decode 步时间键照常累加。
    main = KVFerryConnectorStats(layer_no=4)
    secondary = KVFerryConnectorStats(layer_no=9)
    merged = main.aggregate(secondary)
    assert merged.data.get(LAYER_NO_STAT_KEY) == 4
    assert merged.data["decode_step_count"] == 0


def test_stats_reset_keeps_layer_reading():
    # 层号读数是 gauge 型读数：reset 只清 decode 步时间计数，层号保留
    # （D135），reduce 透传层号供日志侧观察。
    stats = KVFerryConnectorStats(0.5, layer_no=3)
    assert not stats.is_empty()
    stats.reset()
    assert stats.data.get(LAYER_NO_STAT_KEY) == 3
    assert stats.data["decode_step_time_seconds_sum"] == 0.0
    assert stats.data["decode_step_count"] == 0
    assert not stats.is_empty()
    stats.reset()
    stats.data.pop(LAYER_NO_STAT_KEY)
    assert stats.is_empty()


def test_scheduler_stats_without_hub_stays_none(hub):
    # 10.1 口径回归：调度器角色未装配 StepStatsHub 时 stats 返回 None，
    # 引擎按空 stats 跳过聚合；worker 角色层号回流是 D135 新增分支，
    # 不改调度器角色既有语义。
    connector = _make_connector(FakeDecisionCall(response=None), HookAggregator())
    assert connector.get_kv_connector_stats() is None