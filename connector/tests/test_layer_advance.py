"""出队排序与层号读数上报测试（D152/D110/D135/D149）。

出队统一按 (期限, 块序) 排序（D152，指令层序字段作废后块粒度指令不带层号）；
层号读数经非核心钩子聚合随决策查询上报（D110）；层事件聚合改段回执驱动
（D149），块级装配回执不再喂层聚合。时钟、决策调用、回执与装配链路全部
注入，不 sleep、不连网络。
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
from kvferry_connector.layout import BlockKeyScope
from kvferry_connector.lookup import LookupResult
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
    KVFerryConnector,
    KVFerryConnectorStats,
    SchedulerRegistrar,
)

BLOCK_SIZE = 4
BLOCK_SPAN = 64

# 块键两段（D312）：决策查询按它与 prefix_hashes 同序补齐三段键。
SCOPE = BlockKeyScope("0123456789abcdef", (0, 0, 0))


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
    num_layers: int = 1,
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
        lambda batch: sent.extend(batch),
        aborts.append,
        dones.append,
        cap,
        num_layers=num_layers,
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
            block_key=SCOPE.key(block_hash).to_proto(),
            deadline_ms=5000 + index,
            node_id="nodeA",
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
    return KVCacheBlocks(([KVCacheBlock(block_id=block_id) for block_id in block_ids],))


class FakeLookup:
    """命中查询假实现：先扫描存储建位图，再按决策响应块定取回集。"""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def lookup(self, block_hashes):
        hashes = list(block_hashes)
        self.calls.append(hashes)
        return [LookupResult(block_hash=h, found=True) for h in hashes]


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


def _make_connector(decision_call, hooks: HookAggregator):
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config={
            "deadline_ms": 1000,
            "block_size": BLOCK_SIZE,
            "model_identity": "Qwen/Qwen3-1.7B@r20261213",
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
            call=decision_call, timeout_ms=100, clock=FakeClock(0), scope=SCOPE
        ),
        hooks=hooks,
        clock=FakeClock(0),
        block_size=BLOCK_SIZE,
        hash_to_id=upstream._hash_to_text,
    )


def _worker_connector(hooks: HookAggregator):
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config={
            "block_size": BLOCK_SIZE,
            "model_identity": "Qwen/Qwen3-1.7B@r20261213",
        },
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
        hash_to_id=upstream._hash_to_text,
    )


# ------------------------------------------------------- 出队排序（D152）


def test_blocks_dequeue_by_deadline_order():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=3, slots=3)
    # D152 出队排序统一 (期限, 块序)：期限紧的块先出。块粒度指令不带层号
    # 指令层序字段已作废，无层号桶与期限混排之分。
    sched.enqueue("r", [("l0", 0, 9000), ("l3", 1, 1000), ("l4", 2, 900)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["l4", "l3", "l0"]


def test_blocks_same_deadline_dequeue_by_block_seq():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=4, slots=4)
    # D152 同请求同期限时块序作次级键：前缀深度小的先出（D56 块序即前缀深度
    # 顺序）。
    sched.enqueue(
        "r",
        [("l0", 0, 5000), ("l1", 1, 5000), ("l2", 2, 5000), ("trunk", 3, 5000)],
        "nodeA",
    )
    sched.tick()
    assert [b.block_id for b in sent] == ["l0", "l1", "l2", "trunk"]


def test_blocks_mix_across_batches_by_deadline():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=1, slots=1)
    sched.enqueue("r", [("a", 0, 4000)], "nodeA")
    sched.enqueue("r", [("b", 1, 5000)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["a"]
    # 跨批次期限统一排序：后到批次期限更紧的块先于先到批次出队，无层号桶
    # 与基线刷新重排（指令层序字段已作废）。
    sched.enqueue("r", [("c", 2, 3000)], "nodeA")
    sched.on_block_done("a", 64)
    sched.tick()
    assert [b.block_id for b in sent] == ["a", "c"]
    sched.on_block_done("c", 64)
    sched.tick()
    assert [b.block_id for b in sent] == ["a", "c", "b"]


def test_blocks_without_deadline_dequeue_last():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=1, slots=1)
    # D152 无期限块视为永不到期排在有期限块之后；无期限块也不触发到期撤读。
    sched.enqueue("r", [("later", 0, None)], "nodeA")
    sched.enqueue("r", [("earlier", 1, 5000)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["earlier"]
    sched.on_block_done("earlier", 64)
    sched.tick()
    assert [b.block_id for b in sent] == ["earlier", "later"]
    clock.advance(6000)
    sched.tick()
    assert aborts == []


# ------------------------------------------------- 段回执聚合（D149）


def test_segment_receipts_drive_layer_events_per_layer():
    sched, table, buffer, sent, aborts, dones, clock = _make(
        cap=4, slots=4, num_layers=2
    )
    sched.enqueue("r", [("b0", 0, 5000), ("b1", 1, 5000)], "nodeA")
    # D149/D109 第 l 层全部块的第 l 段装配齐才产生层 l 事件：层 0 两段齐
    # 产生层 0 事件，单段未齐不产生。
    sched.on_segment_assembled("r", "b0", 0)
    assert sched.layer_aggregator.snapshot("r") == ()
    sched.on_segment_assembled("r", "b1", 0)
    events = sched.layer_aggregator.snapshot("r")
    assert len(events) == 1
    assert events[0].layer_no == 0
    assert events[0].block_count == 2
    # 层 1 段齐产生层 1 事件；重复段回执按块去重，不重复产事件。
    sched.on_segment_assembled("r", "b0", 1)
    sched.on_segment_assembled("r", "b1", 1)
    sched.on_segment_assembled("r", "b1", 1)
    events = sched.layer_aggregator.snapshot("r")
    assert [e.layer_no for e in events] == [0, 1]
    assert [e.block_count for e in events] == [2, 2]


def test_block_done_does_not_produce_layer_event():
    sched, table, buffer, sent, aborts, dones, clock = _make(
        cap=4, slots=4, num_layers=2
    )
    sched.enqueue("r", [("b0", 0, 5000)], "nodeA")
    # D149 块级装配回执不再喂层聚合：块完成只推进块状态，层事件只由
    # on_segment_assembled 段回执驱动。
    sched.on_block_done("b0", 64)
    assert sched.layer_aggregator.snapshot("r") == ()
    sched.on_segment_assembled("r", "b0", 0)
    assert [e.layer_no for e in sched.layer_aggregator.snapshot("r")] == [0]


# ------------------------------------------------------- 层号读数上报（D110）


def test_query_carries_layer_no_reading():
    # D110 决策客户端把层号读数组装进查询请求，缺省零值表示 prefill 未推进。
    call = FakeDecisionCall(response=_retrieve_response(("h1",)))
    client = DecisionClient(call=call, clock=FakeClock(0), scope=SCOPE)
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
    call = FakeDecisionCall(response=_retrieve_response(tuple(h.hex() for h in hashes)))
    connector = _make_connector(call, agg)
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    assert call.requests[0].last_layer_no == 3


# --------------------------------------------- 命中登记往返（D56/D68）


def test_binding_roundtrip_through_registrar(hub):
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=4, slots=4)
    _arm_hub(hub, registrar=SchedulerRegistrar(sched))
    hashes = _hashes(3)
    call = FakeDecisionCall(response=_retrieve_response(tuple(h.hex() for h in hashes)))
    connector = _make_connector(call, HookAggregator())
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)
    # 命中登记往返：Binding 经 SchedulerRegistrar 落成调度器入队，块序沿用
    # 完整请求块序（D56），逐块期限随决策输出下发（D68）。块粒度指令不带
    # 层号（指令层序字段已作废）。命中块数按请求满块数截断（请求 8 tokens = 2 满块）。
    assert [b.block_seq for b in sent] == [0, 1]
    assert [b.block_id for b in sent] == [h.hex() for h in hashes[:2]]
    assert [b.deadline_ms for b in sent] == [5000, 5001]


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
    sched.enqueue("r", [("b0", 0, 5000), ("b1", 1, 5000)], "nodeA")
    sched.tick()
    with caplog.at_level(logging.DEBUG, logger="kvferry_connector.scheduler"):
        # 主干单层形态喂层 0 段回执（D149）：两块段齐产生层事件（D109）。
        sched.on_segment_assembled("r", "b0", 0)
        sched.on_segment_assembled("r", "b1", 0)
    # 层事件聚合完成打点字段齐全：请求 id、层号、层块数、聚合完成时刻与
    # 档位块数，打点不改变业务行为。
    lines = [
        r.getMessage()
        for r in caplog.records
        if "kvferry layer event" in r.getMessage()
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


def test_decision_query_uses_roundtrip_reading(hub):
    # D135 读数经 stats 通道往返闭环：worker 实例记读数 → worker stats
    # 回流 → 调度实例 update_connector_output 回填聚合器 → 随后决策查询
    # 携带更新后的读数（模拟两份实例分居两侧、读数经 stats 往返）。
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
    call = FakeDecisionCall(response=_retrieve_response(tuple(h.hex() for h in hashes)))
    _arm_hub(hub, registrar=lambda binding: None)
    connector = _make_connector(call, agg)
    connector.update_connector_output(output)
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    # 决策查询取回流后的读数（worker 记到 layer1 → 读数 1），而非调度侧
    # 聚合器初始零值。
    assert call.requests[0].last_layer_no == 1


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
