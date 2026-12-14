"""层段交付测试（D109/D113/D148/D149、R76/R91）。

层段化后指令不再携带逐块层号与层号基线（指令层序字段已作废），块粒度调度按
(期限, 块序) 统一出队（D152）；层事件按段回执聚合（D149），每块参与全部
层段，第 l 层全部块的第 l 段齐才产生层 l 事件；开关两态经 connector 命中
链路验证 LoadPlan.num_layers 形态。时钟与回调全部注入，不 sleep、不连网络。
"""

from types import SimpleNamespace

import pytest
import torch
from vllm.config.kv_transfer import KVTransferConfig
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole
from vllm.sampling_params import SamplingParams
from vllm.v1.core.kv_cache_manager import KVCacheBlocks
from vllm.v1.core.kv_cache_utils import KVCacheBlock
from vllm.v1.request import Request

import kvferry_connector.upstream as upstream
from kvferry_connector.buffer import PinnedPool
from kvferry_connector.config import ConfigError, TransferConfig
from kvferry_connector.decision import DecisionBlock
from kvferry_connector.layer import LayerEvent
from kvferry_connector.lookup import LookupResult
from kvferry_connector.scheduler import (
    AbortEvent,
    RequestDoneEvent,
    ScheduledBlock,
    Scheduler,
)
from kvferry_connector.state import BlockTable
from kvferry_connector.upstream import (
    AssemblyHub,
    Binding,
    KVFerryConnector,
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
    cfg: TransferConfig | None = None,
    num_layers: int = 1,
):
    now = clock or FakeClock()
    buffer = PinnedPool(slots * block_bytes, block_bytes)
    table = BlockTable()
    sent: list[ScheduledBlock] = []
    aborts: list[AbortEvent] = []
    dones: list[RequestDoneEvent] = []
    sched = Scheduler(
        cfg or TransferConfig(),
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


def _binding(
    request_id: str = "r",
    hashes: tuple[str, ...] = ("h0", "h1", "h2", "h3"),
    *,
    deadlines: tuple[int, ...] = (),
    nodes: tuple[str, ...] = (),
) -> Binding:
    """构造一条命中登记指令（指令层序字段已作废）。"""
    matched = len(hashes)
    return Binding(
        request_id=request_id,
        block_hashes=hashes,
        block_size=4,
        start_block=0,
        matched_blocks=matched,
        source_node="nodeA",
        deadline_ms=5000,
        num_computed_tokens=0,
        external_tokens=matched * 4,
        block_deadlines=deadlines,
        block_nodes=nodes,
    )


def _hashes(count: int) -> list[bytes]:
    return [bytes([index]) * 32 for index in range(count)]


def _real_request(request_id: str, hashes: list[bytes]) -> Request:
    return Request(
        request_id=request_id,
        prompt_token_ids=list(range(len(hashes) * BLOCK_SIZE + 1)),
        sampling_params=SamplingParams(max_tokens=2),
        pooling_params=None,
        block_hashes=list(hashes),
    )


def _real_blocks(block_ids: list[int]) -> KVCacheBlocks:
    return KVCacheBlocks(([KVCacheBlock(block_id=block_id) for block_id in block_ids],))


class FakeLookup:
    """按块哈希集合返回命中。"""

    def __init__(self, found: set[str]) -> None:
        self.found = found

    def lookup(self, block_hashes):
        return [LookupResult(block_hash=h, found=h in self.found) for h in block_hashes]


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
    found: set[str],
    *,
    extra: dict | None = None,
    registrar=None,
):
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config={
            "deadline_ms": 1000,
            "block_size": BLOCK_SIZE,
            "model_identity": "Qwen/Qwen3-1.7B@r20261213",
            **(extra or {}),
        },
    )
    vllm_config = SimpleNamespace(
        kv_transfer_config=cfg,
        cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
    )
    kv_cache_config = SimpleNamespace(
        num_blocks=8,
        hash_block_size=BLOCK_SIZE,
        kv_cache_tensors=[
            SimpleNamespace(
                layers=["layer0"],
                offset=0,
                layer_stride=8 * BLOCK_SPAN,
                block_stride=BLOCK_SPAN,
            )
        ],
    )
    return KVFerryConnector(
        vllm_config,
        KVConnectorRole.SCHEDULER,
        kv_cache_config,
        lookup=FakeLookup(found),
        registrar=registrar,
        clock=FakeClock(0),
        block_size=BLOCK_SIZE,
        hash_to_id=upstream._hash_to_text,
    )


def _hit_and_plan(connector, hashes: list[bytes]):
    """走命中链路产出本步 meta：查询命中、确认块槽位、构建装配计划。"""
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)
    return connector.build_connector_meta(None)


# --------------------------------------------- 指令层序字段作废


def test_decision_block_carries_layer_no_field():
    # 指令层序字段作废前决策块携带层序号字段，响应不携带时为 None，层号由构造参数注入。
    assert DecisionBlock(block_hash="h", deadline_ms=1000).layer_no is None
    assert DecisionBlock(block_hash="h", deadline_ms=1000, layer_no=2).layer_no == 2


def test_binding_registration_enqueues_blocks_and_layer_ledgers():
    sched, table, buffer, sent, aborts, dones, clock = _make(
        cap=4, slots=4, num_layers=2
    )
    SchedulerRegistrar(sched)(_binding(hashes=("h0", "h1", "h2", "h3")))
    sched.tick()
    # 指令层序字段已作废：指令不再携带逐块层号与基线，登记链路按 (期限, 块序) 出队；
    # D149 每层登记层块数即请求块数，第 l 层全部块的第 l 段齐才产生层 l 事件。
    assert [b.block_id for b in sent] == ["h0", "h1", "h2", "h3"]
    for block_id in ("h0", "h1", "h2"):
        sched.on_segment_assembled("r", block_id, 0)
    assert sched.layer_aggregator.snapshot("r") == ()
    sched.on_segment_assembled("r", "h3", 0)
    events = sched.layer_aggregator.snapshot("r")
    assert [e.layer_no for e in events] == [0]
    assert events[0].block_count == 4


def test_layer_ledgers_accumulate_across_command_batches():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    # D109 层块数登记跨指令批次累加，覆盖分批入队与跨节点拆条（D56）：每批
    # 2 块，两次入队后层账本块数 4，全部块段齐才产生层事件。
    sched.enqueue("r", [("b0", 0, 5000), ("b1", 1, 5000)], "nodeA")
    sched.enqueue("r", [("b2", 2, 5000), ("b3", 3, 5000)], "nodeA")
    for block_id in ("b0", "b1", "b2"):
        sched.on_segment_assembled("r", block_id, 0)
    assert sched.layer_aggregator.snapshot("r") == ()
    sched.on_segment_assembled("r", "b3", 0)
    events = sched.layer_aggregator.snapshot("r")
    assert [e.block_count for e in events] == [4]
    assert [e.layer_no for e in events] == [0]


def test_enqueue_rejects_layer_no_quad_spec():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    # 指令层序字段已作废：块 spec 只支持 (block_id, deadline_ms)、(block_id, block_seq,
    # deadline_ms) 与 ScheduledBlock，四元组层号形态被拒绝。
    with pytest.raises(TypeError):
        sched.enqueue("r", [("b0", 0, 5000, 0)], "nodeA")


# ------------------------------------------------------- 排块口径（D152、R76）


def test_dispatch_orders_by_deadline():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=4, slots=4)
    # D152 出队排序统一 (期限, 块序)：层号桶已删（指令层序字段已作废），跨块按期限
    # 升序（R76）。
    sched.enqueue(
        "r",
        [
            ("b0", 0, 8000),
            ("b1", 1, 5000),
            ("b2", 2, 9000),
            ("b3", 3, 6000),
        ],
        "nodeA",
    )
    sched.tick()
    assert [b.block_id for b in sent] == ["b1", "b3", "b0", "b2"]


def test_deadline_order_beats_block_seq():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    # D152 期限是首键：块序小的期限晚，出队按期限升序，不按块序（R76）。
    sched.enqueue("r", [("b0", 0, 7000), ("b1", 1, 4000)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["b1", "b0"]


def test_same_deadline_orders_by_block_seq():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    # D152 同期限时块序作次级键：乱序入队（块序大的先入队），出队仍按块序，
    # 保证前缀深度小的先出。
    sched.enqueue("r", [("b1", 1, 4000), ("b0", 0, 4000)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["b0", "b1"]


def test_blocks_without_layer_no_keep_trunk_order():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=4, slots=4)
    # D152 出队序统一 (绝对期限, 块序) 口径，主干与层段形态同键。
    sched.enqueue("r", [("b0", 0, 9000), ("b1", 1, 4000), ("b2", 2, 4000)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["b1", "b2", "b0"]


def test_binding_registration_keeps_trunk_order():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=4, slots=4)
    # 指令层序字段已作废：指令层序字段整体移除，登记链路统一按 (期限, 块序) 出队。
    SchedulerRegistrar(sched)(
        _binding(hashes=("h0", "h1", "h2"), deadlines=(9000, 4000, 4000))
    )
    sched.tick()
    assert [b.block_id for b in sent] == ["h1", "h2", "h0"]


# ------------------------------------------------- 层事件段聚合（D109/D149）


def test_layer_event_emitted_when_layer_complete():
    sched, table, buffer, sent, aborts, dones, clock = _make(
        cap=2, slots=2, num_layers=2
    )
    sched.enqueue("r", [("b0", 0, 5000), ("b1", 1, 5000)], "nodeA")
    sched.tick()
    events: list[LayerEvent] = []
    sched.layer_aggregator.subscribe(events.append)
    sched.on_segment_assembled("r", "b0", 0)
    # 层内还有未装配段，不产生层事件（D109/D149）。
    assert events == []
    clock.advance(10)
    sched.on_segment_assembled("r", "b1", 0)
    assert len(events) == 1
    # D109 层事件四字段：请求 id、层序号、层块数、层内末段装配完成时刻。
    event = events[0]
    assert event.request_id == "r"
    assert event.layer_no == 0
    assert event.block_count == 2
    assert event.last_assembled_ms == clock.now


def test_layer_events_per_layer_need_full_assembly():
    sched, table, buffer, sent, aborts, dones, clock = _make(
        cap=3, slots=3, num_layers=2
    )
    sched.enqueue("r", [("b0", 0, 5000), ("b1", 1, 5000), ("b2", 2, 5000)], "nodeA")
    sched.tick()
    events: list[LayerEvent] = []
    sched.layer_aggregator.subscribe(events.append)
    sched.on_segment_assembled("r", "b0", 0)
    sched.on_segment_assembled("r", "b1", 0)
    # 层 0 还有未到段，层事件不产生（D109/D149）。
    assert events == []
    sched.on_segment_assembled("r", "b2", 0)
    assert [e.layer_no for e in events] == [0]
    sched.on_segment_assembled("r", "b0", 1)
    sched.on_segment_assembled("r", "b1", 1)
    sched.on_segment_assembled("r", "b2", 1)
    assert [e.layer_no for e in events] == [0, 1]
    assert [e.block_count for e in sched.layer_aggregator.snapshot("r")] == [3, 3]


def test_segment_receipts_order_independent_across_layers():
    sched, table, buffer, sent, aborts, dones, clock = _make(
        cap=2, slots=2, num_layers=2
    )
    sched.enqueue("r", [("b0", 0, 5000), ("b1", 1, 5000)], "nodeA")
    sched.tick()
    events: list[LayerEvent] = []
    sched.layer_aggregator.subscribe(events.append)
    # D149 每块参与全部层段：段回执乱序到达（段 1 先于段 0 到齐）时层事件
    # 按段号独立判定，层 1 事件先于层 0 产生。
    sched.on_segment_assembled("r", "b0", 1)
    sched.on_segment_assembled("r", "b1", 1)
    assert [e.layer_no for e in events] == [1]
    assert events[0].last_assembled_ms == 0
    clock.advance(5)
    sched.on_segment_assembled("r", "b0", 0)
    sched.on_segment_assembled("r", "b1", 0)
    assert [e.layer_no for e in events] == [1, 0]
    assert events[1].last_assembled_ms == clock.now


def test_single_block_spans_all_layer_segments():
    sched, table, buffer, sent, aborts, dones, clock = _make(
        cap=1, slots=1, num_layers=3
    )
    sched.enqueue("r", [("b0", 0, 5000)], "nodeA")
    sched.tick()
    events: list[LayerEvent] = []
    sched.layer_aggregator.subscribe(events.append)
    # D149 每个块参与全部层段：单块请求每层登记块数 1，段 l 回执齐即产层 l
    # 事件，层号互不干扰。
    for layer_no in range(2):
        sched.on_segment_assembled("r", "b0", layer_no)
    assert [e.layer_no for e in events] == [0, 1]
    assert [e.block_count for e in events] == [1, 1]
    sched.on_segment_assembled("r", "b0", 2)
    assert [e.layer_no for e in events] == [0, 1, 2]


def test_partial_block_failure_produces_no_layer_event():
    sched, table, buffer, sent, aborts, dones, clock = _make(
        cap=2, slots=2, num_layers=2
    )
    sched.enqueue("r", [("b0", 0, 5000), ("b1", 1, 5000)], "nodeA")
    sched.tick()
    events: list[LayerEvent] = []
    sched.layer_aggregator.subscribe(events.append)
    sched.on_segment_assembled("r", "b0", 0)
    sched.on_block_done("b0", 64)
    sched.on_block_failed("b1", "copy_error")
    # D109/D149 层事件按段回执聚合：失败块的段回执不再到来，层事件不产生；
    # 块级装配回执与失败回执照常落请求级集合（D61）。
    assert events == []
    assert len(dones) == 1
    assert dones[0].failed_block_ids == frozenset({"b1"})
    assert dones[0].completed_block_ids == frozenset({"b0"})


def test_duplicate_segment_receipt_does_not_reemit_event():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue("r", [("b0", 0, 5000)], "nodeA")
    sched.tick()
    events: list[LayerEvent] = []
    sched.layer_aggregator.subscribe(events.append)
    sched.on_segment_assembled("r", "b0", 0)
    sched.on_segment_assembled("r", "b0", 0)
    # 同一块重复段回执不重复产生层事件（D109）。
    assert len(events) == 1


def test_layer_snapshot_readable_per_request():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue("r", [("b0", 0, 5000)], "nodeA")
    sched.tick()
    sched.on_segment_assembled("r", "b0", 0)
    snapshot = sched.layer_aggregator.snapshot("r")
    assert [e.layer_no for e in snapshot] == [0]
    assert sched.layer_aggregator.snapshot("other") == ()


def test_block_done_receipts_feed_no_layer_event():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue("r", [("b0", 0, 5000)], "nodeA")
    sched.tick()
    events: list[LayerEvent] = []
    sched.layer_aggregator.subscribe(events.append)
    sched.on_block_done("b0", 64)
    # D149 块级装配回执不再喂层聚合，层事件只由段回执驱动；请求级回执照常
    # （D61）。
    assert events == []
    assert len(dones) == 1
    assert dones[0].completed_block_ids == frozenset({"b0"})


def test_request_done_shape_unchanged_with_segments():
    sched, table, buffer, sent, aborts, dones, clock = _make(
        cap=2, slots=2, num_layers=2
    )
    sched.enqueue("r", [("b0", 0, 5000), ("b1", 1, 5000)], "nodeA")
    sched.tick()
    for layer_no in (0, 1):
        for block_id in ("b0", "b1"):
            sched.on_segment_assembled("r", block_id, layer_no)
    sched.on_block_done("b0", 64)
    sched.on_block_done("b1", 64)
    # D149 段回执聚合不改变请求级完成回执形态（D61 口径）。
    assert len(dones) == 1
    assert dones[0].request_id == "r"
    assert dones[0].completed_block_ids == frozenset({"b0", "b1"})
    assert dones[0].failed_block_ids == frozenset()
    assert dones[0].prefix_depth == 2
    assert dones[0].transferred_bytes == 128
    assert aborts == []


def test_abort_shape_unchanged_with_segments():
    sched, table, buffer, sent, aborts, dones, clock = _make(
        cap=2, slots=2, num_layers=2
    )
    sched.enqueue("r", [("b0", 0, 5000), ("b1", 1, 5000)], "nodeA")
    sched.tick()
    sched.on_segment_assembled("r", "b0", 0)
    sched.on_segment_assembled("r", "b1", 0)
    sched.on_block_done("b0", 64)
    clock.advance(5000)
    sched.tick()
    # D149 段回执聚合不改变撤读与请求级失败回执形态（D59/D61 口径），撤读
    # 收尾清空层账本（D112）。
    assert len(aborts) == 1
    assert aborts[0].completed_block_ids == frozenset({"b0"})
    assert aborts[0].prefix_depth == 1
    assert aborts[0].transferred_bytes == 64
    assert len(dones) == 1
    assert dones[0].failed_block_ids == frozenset({"b1"})
    assert sched.layer_aggregator.snapshot("r") == ()


# --------------------------------------------- 层数两态与降级（D113/D148）


def test_disabled_switch_load_plan_has_no_layers(hub):
    # D113 开关关闭回主干：LoadPlan 不带层段数（num_layers=0），等待侧不做
    # 层等待，指令形态回整请求交付。
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    connector = _make_connector(
        {h.hex() for h in hashes},
        extra={"layered_prefill_enabled": False},
    )
    meta = _hit_and_plan(connector, hashes)
    assert len(meta.loads) == 1
    assert meta.loads[0].num_layers == 0


def test_enabled_switch_load_plan_carries_declared_layers(hub):
    # D148 层数本地推导：开关开启且配置键 kv_spec_num_layers 显式声明层数
    # 时，LoadPlan.num_layers 取声明值，等待侧按层段等待。
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    connector = _make_connector(
        {h.hex() for h in hashes},
        extra={"kv_spec_num_layers": 2},
    )
    meta = _hit_and_plan(connector, hashes)
    assert meta.loads[0].num_layers == 2


def test_enabled_switch_derives_single_layer_without_config(hub):
    # D113 开关开启但层数推导不出（无 kv_spec_num_layers 且调度侧无缓存布
    # 局）：层数按 1 处理，LoadPlan.num_layers 为 1，回单层整块口径。
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    connector = _make_connector({h.hex() for h in hashes})
    meta = _hit_and_plan(connector, hashes)
    assert meta.loads[0].num_layers == 1


def test_non_divisible_layers_degrade_to_single_layer(hub):
    # D148 层数与块字节非整除：推导失败降级整块交付（D113），层数按 1。
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    connector = _make_connector(
        {h.hex() for h in hashes},
        extra={"kv_spec_num_layers": 3},
    )
    meta = _hit_and_plan(connector, hashes)
    assert meta.loads[0].num_layers == 1


def test_connector_rejects_non_bool_switch(hub):
    # D113 配置键布尔口径：非布尔取值装配失败。
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    with pytest.raises(ConfigError):
        _make_connector(
            {h.hex() for h in hashes}, extra={"layered_prefill_enabled": "off"}
        )


def test_layer_ledger_aligned_by_request_total_across_split_enqueue():
    # D109/D149 层块数按请求总块数增量对齐：跨节点拆条分批 enqueue（D56）
    # 只补新增块差额，层账本阈值不随批次累加放大；否则层 l 事件永远等不满。
    sched, _, _, _, _, _, _ = _make(num_layers=2)
    sched.enqueue("r", [("b0", 0, 5000), ("b1", 1, 5000)], "nodeA")
    # 拆条第二批：同请求经另一来源节点再入队一块。
    sched.enqueue("r", [("b2", 2, 5000)], "nodeB")

    # 喂齐全部 3 块的层 0 段回执：层 0 事件恰好产生（阈值 = 请求总块数 3，
    # 若被放大为 2+3=5 则事件不产生）。
    for block_id in ("b0", "b1", "b2"):
        sched.on_segment_assembled("r", block_id, 0)
    snapshot = sched.layer_aggregator.snapshot("r")
    assert [event.layer_no for event in snapshot] == [0]

    # 层 1 段回执喂齐后层 1 事件独立产生。
    for block_id in ("b0", "b1", "b2"):
        sched.on_segment_assembled("r", block_id, 1)
    snapshot = sched.layer_aggregator.snapshot("r")
    assert [event.layer_no for event in snapshot] == [0, 1]
