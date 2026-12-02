"""层序交付测试（D108/D109/D113、R76）。

指令层序字段与层号基线经 Binding→SchedulerRegistrar→Scheduler 全链路注入，
逐块回执注入聚合器驱动层事件；开关两态经 connector 命中链路验证指令形态。
时钟与回调全部注入，不 sleep、不连网络。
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
        sent.append,
        aborts.append,
        dones.append,
        cap,
    )
    return sched, table, buffer, sent, aborts, dones, now


def _binding(
    request_id: str = "r",
    hashes: tuple[str, ...] = ("h0", "h1", "h2", "h3"),
    *,
    deadlines: tuple[int, ...] = (),
    nodes: tuple[str, ...] = (),
    layer_nos: tuple[int, ...] = (),
    baseline: int | None = None,
) -> Binding:
    """构造一条命中登记指令：层号与基线可选携带。"""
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
        block_layer_nos=layer_nos,
        layer_no_baseline=baseline,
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
    return KVCacheBlocks(
        ([KVCacheBlock(block_id=block_id) for block_id in block_ids],)
    )


class FakeLookup:
    """按块哈希集合返回命中。"""

    def __init__(self, found: set[str]) -> None:
        self.found = found

    def lookup(self, block_hashes):
        return [
            LookupResult(block_hash=h, found=h in self.found) for h in block_hashes
        ]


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
    layer_provider=None,
    registrar=None,
):
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config={
            "deadline_ms": 1000,
            "block_size": BLOCK_SIZE,
            **(extra or {}),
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
        lookup=FakeLookup(found),
        registrar=registrar,
        clock=FakeClock(0),
        block_size=BLOCK_SIZE,
        layer_provider=layer_provider,
    )


# ------------------------------------------------------- 指令层序字段（D108）


def test_decision_block_carries_layer_no_field():
    # D108 决策块携带层序号字段，响应不携带时为 None，层号由构造参数注入。
    assert DecisionBlock(block_hash="h", deadline_ms=1000).layer_no is None
    assert DecisionBlock(block_hash="h", deadline_ms=1000, layer_no=2).layer_no == 2


def test_binding_carries_layer_nos_and_baseline():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=4, slots=4)
    SchedulerRegistrar(sched)(
        _binding(hashes=("h0", "h1", "h2", "h3"), layer_nos=(0, 0, 1, 1), baseline=3)
    )
    sched.tick()
    # D108 逐块层序号随指令下发，指令级层号基线进调度器读数。
    assert [b.block_id for b in sent] == ["h0", "h1", "h2", "h3"]
    assert [b.layer_no for b in sent] == [0, 0, 1, 1]
    assert sched.request_layer_baseline("r") == 3


def test_baseline_refreshes_per_command_batch():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue("r", [("b0", 0, 5000, 0)], "nodeA", layer_no_baseline=2)
    assert sched.request_layer_baseline("r") == 2
    # D108 基线随指令批次刷新，批次之间不更新。
    sched.enqueue("r", [("b1", 1, 5000, 1)], "nodeA", layer_no_baseline=5)
    assert sched.request_layer_baseline("r") == 5


# ------------------------------------------------------- 排块口径（D108、R76）


def test_dispatch_orders_by_layer_then_deadline():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=4, slots=4)
    # 乱序入队：层 1 的块先入队且期限更紧，出队仍按层号升序（D108），
    # 同层内按期限升序（R76）。
    sched.enqueue(
        "r",
        [
            ("b0", 0, 8000, 1),
            ("b1", 1, 5000, 0),
            ("b2", 2, 9000, 1),
            ("b3", 3, 6000, 0),
        ],
        "nodeA",
    )
    sched.tick()
    assert [b.block_id for b in sent] == ["b1", "b3", "b0", "b2"]


def test_same_layer_orders_by_deadline_not_seq():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    # 同层内块序小的期限晚，出队按期限升序，不按块序（R76）。
    sched.enqueue("r", [("b0", 0, 7000, 0), ("b1", 1, 4000, 0)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["b1", "b0"]


def test_layer_order_beats_deadline():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    # 层 1 的期限更早，出队仍按层号升序（D108）。
    sched.enqueue("r", [("b0", 0, 9000, 0), ("b1", 1, 1000, 1)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["b0", "b1"]


def test_blocks_without_layer_no_keep_trunk_order():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=4, slots=4)
    # D113 请求未携带层号：出队序维持既有 (绝对期限, 块序) 口径。
    sched.enqueue("r", [("b0", 0, 9000), ("b1", 1, 4000), ("b2", 2, 4000)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["b1", "b2", "b0"]


def test_binding_without_layer_fields_keeps_trunk_order():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=4, slots=4)
    # D113 指令不带层序号字段时排块回主干口径，基线读数为空。
    SchedulerRegistrar(sched)(
        _binding(hashes=("h0", "h1", "h2"), deadlines=(9000, 4000, 4000))
    )
    sched.tick()
    assert [b.layer_no for b in sent] == [None, None, None]
    assert [b.block_id for b in sent] == ["h1", "h2", "h0"]
    assert sched.request_layer_baseline("r") is None


# ------------------------------------------------------- 层事件聚合（D109）


def test_layer_event_emitted_when_layer_complete():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue("r", [("b0", 0, 5000, 0), ("b1", 1, 5000, 0)], "nodeA")
    sched.tick()
    events: list[LayerEvent] = []
    sched.layer_aggregator.subscribe(events.append)
    sched.on_block_done("b0", 64)
    # 层内还有未装配块，不产生层事件（D109）。
    assert events == []
    clock.advance(10)
    sched.on_block_done("b1", 64)
    assert len(events) == 1
    # D109 层事件四字段：请求 id、层序号、层块数、层内末块装配完成时刻。
    event = events[0]
    assert event.request_id == "r"
    assert event.layer_no == 0
    assert event.block_count == 2
    assert event.last_assembled_ms == clock.now


def test_layer_events_per_layer_need_full_assembly():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=3, slots=3)
    sched.enqueue(
        "r",
        [("b0", 0, 5000, 0), ("b1", 1, 5000, 1), ("b2", 2, 5000, 1)],
        "nodeA",
    )
    sched.tick()
    events: list[LayerEvent] = []
    sched.layer_aggregator.subscribe(events.append)
    sched.on_block_done("b0", 64)
    assert [e.layer_no for e in events] == [0]
    sched.on_block_done("b1", 64)
    # 层 1 还有未装配块，层事件不产生（D109）。
    assert [e.layer_no for e in events] == [0]
    sched.on_block_done("b2", 64)
    assert [e.layer_no for e in events] == [0, 1]
    assert [e.block_count for e in sched.layer_aggregator.snapshot("r")] == [1, 2]


def test_partial_layer_failure_produces_no_layer_event():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue("r", [("b0", 0, 5000, 0), ("b1", 1, 5000, 0)], "nodeA")
    sched.tick()
    events: list[LayerEvent] = []
    sched.layer_aggregator.subscribe(events.append)
    sched.on_block_done("b0", 64)
    sched.on_block_failed("b1", "copy_error")
    # D109 层内全部块装配齐才产生层事件：层内部分块失败时不产层事件，
    # 请求级失败回执照常（D61）。
    assert events == []
    assert len(dones) == 1
    assert dones[0].failed_block_ids == frozenset({"b1"})
    assert dones[0].completed_block_ids == frozenset({"b0"})


def test_duplicate_assembly_does_not_reemit_event():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue("r", [("b0", 0, 5000, 0)], "nodeA")
    sched.tick()
    events: list[LayerEvent] = []
    sched.layer_aggregator.subscribe(events.append)
    sched.on_block_done("b0", 64)
    sched.on_block_done("b0", 64)
    # 同一块重复回执不重复产生层事件（D109）。
    assert len(events) == 1


def test_layer_snapshot_readable_per_request():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue("r", [("b0", 0, 5000, 0)], "nodeA")
    sched.tick()
    sched.on_block_done("b0", 64)
    snapshot = sched.layer_aggregator.snapshot("r")
    assert [e.layer_no for e in snapshot] == [0]
    assert sched.layer_aggregator.snapshot("other") == ()


def test_blocks_without_layer_no_produce_no_layer_event():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue("r", [("b0", 0, 5000)], "nodeA")
    sched.tick()
    events: list[LayerEvent] = []
    sched.layer_aggregator.subscribe(events.append)
    sched.on_block_done("b0", 64)
    # D109 层号缺席的块不聚合层事件，请求级回执照常（D61）。
    assert events == []
    assert len(dones) == 1
    assert dones[0].completed_block_ids == frozenset({"b0"})


def test_request_done_shape_unchanged_with_layers():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue(
        "r",
        [("b0", 0, 5000, 0), ("b1", 1, 5000, 0)],
        "nodeA",
        layer_no_baseline=1,
    )
    sched.tick()
    sched.on_block_done("b0", 64)
    sched.on_block_done("b1", 64)
    # D109 层事件聚合不改变请求级完成回执形态（D61 口径）。
    assert len(dones) == 1
    assert dones[0].request_id == "r"
    assert dones[0].completed_block_ids == frozenset({"b0", "b1"})
    assert dones[0].failed_block_ids == frozenset()
    assert dones[0].prefix_depth == 2
    assert dones[0].transferred_bytes == 128
    assert aborts == []


def test_abort_shape_unchanged_with_layers():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue(
        "r",
        [("b0", 0, 5000, 0), ("b1", 1, 5000, 0)],
        "nodeA",
        layer_no_baseline=1,
    )
    sched.tick()
    sched.on_block_done("b0", 64)
    clock.advance(5000)
    sched.tick()
    # D109 层事件聚合不改变撤读与请求级失败回执形态（D59/D61 口径）。
    assert len(aborts) == 1
    assert aborts[0].completed_block_ids == frozenset({"b0"})
    assert aborts[0].prefix_depth == 1
    assert aborts[0].transferred_bytes == 64
    assert len(dones) == 1
    assert dones[0].failed_block_ids == frozenset({"b1"})


# ------------------------------------------------------- 降级开关（D113）


def test_disabled_switch_strips_layer_fields_from_binding(hub):
    # D113 开关关闭：即便层号注入源可用，指令也不带层序号字段与基线。
    bindings: list[Binding] = []
    _arm_hub(hub, registrar=bindings.append)
    hashes = _hashes(2)
    connector = _make_connector(
        {h.hex() for h in hashes},
        extra={"layered_prefill_enabled": False},
        layer_provider=lambda request, matched: (0, 1),
    )
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)
    assert len(bindings) == 1
    assert bindings[0].block_layer_nos == ()
    assert bindings[0].layer_no_baseline is None


def test_enabled_switch_binding_carries_layer_fields(hub):
    # D108 开关开启且注入源给层号：Binding 逐块层号齐全，基线取下发时刻
    # 决策侧最新层号读数（D110），读数无数据时为零值。
    bindings: list[Binding] = []
    _arm_hub(hub, registrar=bindings.append)
    hashes = _hashes(2)
    connector = _make_connector(
        {h.hex() for h in hashes},
        layer_provider=lambda request, matched: (0, 1),
    )
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)
    assert bindings[0].block_layer_nos == (0, 1)
    assert bindings[0].layer_no_baseline == 0


def test_enabled_switch_without_layer_nos_falls_back(hub):
    # D113 开关开启但请求未携带层号（注入源返回 None）：指令不带层序号字段。
    bindings: list[Binding] = []
    _arm_hub(hub, registrar=bindings.append)
    hashes = _hashes(2)
    connector = _make_connector(
        {h.hex() for h in hashes},
        layer_provider=lambda request, matched: None,
    )
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)
    assert bindings[0].block_layer_nos == ()
    assert bindings[0].layer_no_baseline is None


def test_connector_rejects_non_bool_switch(hub):
    # D113 配置键布尔口径：非布尔取值装配失败。
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    with pytest.raises(ConfigError):
        _make_connector(
            {h.hex() for h in hashes}, extra={"layered_prefill_enabled": "off"}
        )