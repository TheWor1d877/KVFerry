"""多进程数据面接线测试（D63/D64）：共享中转区、两段式回执与 meta 通道。

覆盖运输引擎共享区形态与降级形态、装配回执释放槽、worker 侧只读视图与
回执回流、meta 计划槽偏移字段与装配口径门。CUDA 注册经 _load_cudart 注入
None 退 pageable，不依赖 GPU。
"""

import os
from types import SimpleNamespace

import pytest

import kvferry_connector.buffer as buffer_mod
import kvferry_connector.upstream as upstream
from kvferry_connector.assembly import Assembly
from kvferry_connector.buffer import PinnedPool, SharedPinnedAllocator, SlotState
from kvferry_connector.config import TransferConfig
from kvferry_connector.transfer import TransferEngine
from kvferry_connector.upstream import (
    KVFerryConnectorMetadata,
    KVFerryConnectorStats,
    LoadPlan,
    SharedRegionFetchView,
)

BLOCK_BYTES = 4096


@pytest.fixture(autouse=True)
def _no_cudart(monkeypatch):
    monkeypatch.setattr(buffer_mod, "_load_cudart", lambda: None)


def make_engine() -> TransferEngine:
    return TransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr="127.0.0.1:9101",
        lookup=SimpleNamespace(lookup=lambda hashes: []),
        cfg=TransferConfig(recv_buffer_mib=1),
        block_bytes=BLOCK_BYTES,
    )


class FakeScheduler:
    def __init__(self):
        self.done = []
        self.assembled = []

    def on_block_done(self, block_id, nbytes, *, assembled=True):
        self.done.append((block_id, nbytes, assembled))

    def on_block_assembled(self, request_id, block_id):
        self.assembled.append((request_id, block_id))


def test_transfer_engine_builds_shared_region():
    engine = make_engine()
    try:
        assert engine.ready
        name = engine.shared_region_name
        assert name
        # 共享区形态走两段式：收满只置已收，槽保留到装配回执（D64）。
        assert engine._assembly._defer_slot_release is True
        assert engine._buffer.slot_count >= 1
    finally:
        engine.close()
    assert engine.shared_region_name is None
    assert not os.path.exists("/dev/shm" + name)


def test_two_stage_receipt_releases_slot():
    """两段式回执释放槽（D64）的单元口径：装配中心未注入预占槽来源时自取自还
    （降级形态与单元装置口径）。引擎形态下槽归调度侧账本、由调度侧统一释放，
    其释放链见 test_scheduler_releases_reserved_slot。"""
    pool = PinnedPool(1 << 20, BLOCK_BYTES)
    slots_seen: list = []

    def on_assembled(event):
        slots_seen.append(event.block_id)

    asm = Assembly(
        pool,
        lambda view, bid, off: None,
        lambda event: None,
        on_data_complete=None,
        on_assembly_complete=on_assembled,
        defer_slot_release=True,
    )
    slot = pool.acquire()
    slot.state = SlotState.READY_TO_COPY
    asm._pending_slots["hash-1"] = slot
    free_before = pool.free_count

    assert asm.complete_assembly("req-1", "hash-1") is True
    assert slots_seen == ["hash-1"]
    assert pool.free_count == free_before + 1
    assert asm.complete_assembly("req-1", "hash-1") is False


def test_failed_terminal_event_releases_slot_without_receipt():
    """失败或撤读终态下装配中心自取自还槽的单元口径（D64）：块并入失败集合后
    装配回执不会到来，登记映射里的槽直接丢弃回池。"""
    pool = PinnedPool(1 << 20, BLOCK_BYTES)
    asm = Assembly(
        pool,
        lambda view, bid, off: None,
        lambda event: None,
        defer_slot_release=True,
    )
    slot = pool.acquire()
    slot.state = SlotState.READY_TO_COPY
    asm._pending_slots["hash-x"] = slot
    free_before = pool.free_count

    assert asm.discard("req-x", "hash-x") is True
    assert asm._pending_slots.get("hash-x") is None
    assert pool.free_count == free_before + 1


def test_scheduler_releases_reserved_slot():
    """引擎形态下槽归调度侧账本（D63/D64 单一所有权）：接收侧复用出队预占的
    槽不二次取槽也不释放，终态由调度侧 _release_block_resources 统一归还，
    避免同块双占与双释放。"""
    engine = make_engine()
    try:
        slot = engine._buffer.acquire()
        engine._scheduler._slots["hash-1"] = slot
        engine._scheduler._inflight_ids.add("hash-1")
        free_before = engine._buffer.free_count

        engine._scheduler._release_block_resources("hash-1")

        assert engine._scheduler._slots.get("hash-1") is None
        assert engine._buffer.free_count == free_before + 1
    finally:
        engine.close()


def test_fallback_inprocess_when_shared_region_fails(monkeypatch):
    def _boom(total_bytes):
        raise RuntimeError("shm unavailable")

    monkeypatch.setattr(buffer_mod, "_create_shared_region", _boom)
    engine = make_engine()
    try:
        assert engine.ready
        assert engine.shared_region_name is None
        # 降级形态维持单段式：收满即快照并回槽，多进程命中由调度侧守卫拒绝。
        assert engine._assembly._defer_slot_release is False
    finally:
        engine.close()


def test_shared_region_view_roundtrip():
    alloc = SharedPinnedAllocator(BLOCK_BYTES * 4, pinned_fallback=True)
    try:
        pool = PinnedPool(BLOCK_BYTES * 4, BLOCK_BYTES, allocator=alloc.allocate)
        slot = pool.acquire()
        slot.view[:BLOCK_BYTES] = b"\xab" * BLOCK_BYTES

        view = SharedRegionFetchView(
            SharedPinnedAllocator.worker_attach(alloc.name, pinned_fallback=True),
            BLOCK_BYTES,
        )
        plan = LoadPlan(
            request_id="req-1",
            block_hashes=("h0", "h1", "h2"),
            vllm_block_ids=(7, 8, 9),
            block_seq_start=0,
            block_size=4,
            block_offsets=(0, -1, -1),
        )
        view.update_plan(plan)
        assert view.state("req-1", "h0") == "done"
        assert view.state("req-1", "h1") == "pending"
        data = view.data("h0")
        assert data is not None
        assert bytes(data[:BLOCK_BYTES]) == b"\xab" * BLOCK_BYTES
        assert view.data("h1") is None

        done_plan = LoadPlan(
            request_id="req-1",
            block_hashes=("h0", "h1", "h2"),
            vllm_block_ids=(7, 8, 9),
            block_seq_start=0,
            block_size=4,
            done=True,
            failed_hashes=("h2",),
            block_offsets=(-1, -1, -1),
        )
        view.update_plan(done_plan)
        assert view.state("req-1", "h2") == "failed"

        view.note_assembled("req-1", "h0")
        assert view.take_receipts() == (("req-1", "h0"),)
        assert view.take_receipts() == ()
        view.close()
    finally:
        alloc.close()
        alloc.unlink()


def test_shared_region_view_live_offset_provider():
    """同进程引擎的实时槽偏移优先于计划账本：块在 forward 等待期间到达即可读。"""
    alloc = SharedPinnedAllocator(BLOCK_BYTES * 4, pinned_fallback=True)
    try:
        pool = PinnedPool(BLOCK_BYTES * 4, BLOCK_BYTES, allocator=alloc.allocate)
        slot = pool.acquire()
        slot.view[:BLOCK_BYTES] = b"\xab" * BLOCK_BYTES

        view = SharedRegionFetchView(
            SharedPinnedAllocator.worker_attach(alloc.name, pinned_fallback=True),
            BLOCK_BYTES,
            offset_provider=lambda block_hash: 0 if block_hash == "h0" else None,
        )
        assert view.state("req-1", "h0") == "done"
        assert view.state("req-1", "h1") == "pending"
        assert view.segment_received("h0", 0) is True
        data = view.segment_data("h0", 0)
        assert data is not None
        assert bytes(data) == b"\xab" * BLOCK_BYTES
        view.close()
    finally:
        alloc.close()
        alloc.unlink()


def test_shared_region_view_prefers_live_segment_ledger():
    """同进程段账本优先：段就绪可在块收齐前放行，块级偏移仍作兜底。"""
    alloc = SharedPinnedAllocator(BLOCK_BYTES * 4, pinned_fallback=True)
    try:
        pool = PinnedPool(BLOCK_BYTES * 4, BLOCK_BYTES, allocator=alloc.allocate)
        slot = pool.acquire()
        slot.view[:BLOCK_BYTES] = b"\xab" * BLOCK_BYTES

        view = SharedRegionFetchView(
            SharedPinnedAllocator.worker_attach(alloc.name, pinned_fallback=True),
            BLOCK_BYTES,
            offset_provider=lambda block_hash: 0 if block_hash == "h1" else None,
            segment_received_provider=lambda block_hash, layer_no: (
                block_hash == "h0" and layer_no == 0
            ),
            segment_data_provider=lambda block_hash, layer_no: (
                memoryview(b"\xcd" * BLOCK_BYTES)
                if block_hash == "h0" and layer_no == 0
                else None
            ),
        )
        assert view.segment_received("h0", 0) is True
        assert bytes(view.segment_data("h0", 0)) == b"\xcd" * BLOCK_BYTES
        assert view.segment_received("h0", 1) is False
        assert view.segment_received("h1", 1) is True
        assert bytes(view.segment_data("h1", 0)) == b"\xab" * BLOCK_BYTES
        view.close()
    finally:
        alloc.close()
        alloc.unlink()


def test_meta_defaults_carry_shared_fields():
    plan = LoadPlan(
        request_id="r",
        block_hashes=(),
        vllm_block_ids=(),
        block_seq_start=0,
        block_size=1,
    )
    assert plan.block_offsets == ()
    meta = KVFerryConnectorMetadata()
    assert meta.shared_region is None
    assert meta.loads == ()
    assert meta.saves == ()


def test_stats_receipts_aggregate_and_consume():
    worker = KVFerryConnectorStats(layer_no=2, assembly_receipts=(("req-1", "h0"),))
    other = KVFerryConnectorStats(layer_no=2, assembly_receipts=(("req-2", "h1"),))
    merged = worker.aggregate(other)
    assert merged.assembly_receipts == (("req-1", "h0"), ("req-2", "h1"))

    forwarded = []
    engine_stub = SimpleNamespace(
        complete_assembly_receipt=lambda rid, bid: forwarded.append((rid, bid))
    )
    fake_self = SimpleNamespace(_hub=SimpleNamespace(fetch=engine_stub))
    upstream.KVFerryConnector._consume_assembly_receipts(fake_self, merged)
    assert forwarded == [("req-1", "h0"), ("req-2", "h1")]


def test_consume_receipts_without_engine_is_noop():
    fake_self = SimpleNamespace(_hub=SimpleNamespace(fetch=None))
    stats = KVFerryConnectorStats(assembly_receipts=(("req-1", "h0"),))
    upstream.KVFerryConnector._consume_assembly_receipts(fake_self, stats)


def test_plan_has_shared_data_gate():
    view_stub = SimpleNamespace(note_assembled=lambda *args: None)
    base = dict(
        request_id="r",
        block_hashes=("a", "b"),
        vllm_block_ids=(1, 2),
        block_seq_start=0,
        block_size=1,
        done=True,
    )
    plan_with = LoadPlan(**base, block_offsets=(0, -1))
    plan_all_neg = LoadPlan(**base, block_offsets=(-1, -1))
    plan_without = LoadPlan(**base)
    gate = upstream.KVFerryConnector._plan_has_shared_data
    assert gate(plan_with, view_stub) is True
    assert gate(plan_all_neg, view_stub) is False
    assert gate(plan_without, view_stub) is False
    assert gate(plan_with, None) is False
    assert gate(plan_with, SimpleNamespace()) is False
