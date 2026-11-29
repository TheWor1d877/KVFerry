"""pinned 接收池的槽数与迁移测试（M4，8.1 数据帧与缓冲）。"""

import gc
import socket

import pytest

from kvferry_connector.buffer import PinnedPool, SharedPinnedAllocator, SlotState


def _pair():
    a, b = socket.socketpair()
    a.settimeout(2.0)
    b.settimeout(2.0)
    return a, b


def test_slot_count_floor_and_at_least_one():
    assert PinnedPool(256, 64).slot_count == 4
    assert PinnedPool(200, 64).slot_count == 3
    # 总量不足两个块的整数倍时向下取整，仍至少一槽。
    assert PinnedPool(65, 64).slot_count == 1


def test_total_less_than_block_raises():
    with pytest.raises(ValueError):
        PinnedPool(32, 64)


def test_invalid_block_bytes_raises():
    with pytest.raises(ValueError):
        PinnedPool(64, 0)


def test_idle_to_receiving_on_acquire():
    pool = PinnedPool(128, 64)
    slot = pool.acquire()
    assert slot is not None
    assert slot.state == SlotState.RECEIVING
    assert pool.free_count == 1


def test_acquire_returns_none_when_exhausted():
    pool = PinnedPool(64, 64)
    first = pool.acquire()
    assert first is not None
    assert pool.acquire() is None


def test_recv_into_writes_and_moves_to_ready():
    pool = PinnedPool(64, 64)
    a, b = _pair()
    try:
        data = b"abcdefgh"
        a.sendall(data)
        slot = pool.acquire()
        assert slot is not None
        got = pool.recv_into(slot, b, len(data))
        assert got == len(data)
        assert bytes(slot.view[: len(data)]) == data
        assert slot.filled == len(data)
        assert slot.state == SlotState.READY_TO_COPY
    finally:
        a.close()
        b.close()


def test_recv_into_rejects_oversize_length():
    pool = PinnedPool(64, 64)
    slot = pool.acquire()
    assert slot is not None
    with pytest.raises(ValueError):
        pool.recv_into(slot, object(), 65)  # type: ignore[arg-type]


def test_mark_copied_returns_to_idle():
    pool = PinnedPool(64, 64)
    a, b = _pair()
    try:
        a.sendall(b"0123456789")
        slot = pool.acquire()
        assert slot is not None
        pool.recv_into(slot, b, 10)
        pool.mark_copied(slot)
        assert slot.state == SlotState.IDLE
        assert slot.filled == 0
        assert pool.free_count == 1
    finally:
        a.close()
        b.close()


def test_release_returns_slot_for_reuse():
    pool = PinnedPool(64, 64)
    slot = pool.acquire()
    assert slot is not None
    pool.release(slot)
    assert slot.state == SlotState.IDLE
    again = pool.acquire()
    assert again is slot


def test_partial_recv_keeps_receiving_state():
    pool = PinnedPool(64, 64)
    a, b = _pair()
    try:
        a.sendall(b"12345")
        a.shutdown(socket.SHUT_WR)
        slot = pool.acquire()
        assert slot is not None
        got = pool.recv_into(slot, b, 10)
        assert got == 5
        assert slot.state == SlotState.RECEIVING
        assert bytes(slot.view[:5]) == b"12345"
        pool.release(slot)
    finally:
        a.close()
        b.close()


def test_allocator_injection_uses_provided_views():
    views: list[memoryview] = []

    def allocator(size: int) -> memoryview:
        view = memoryview(bytearray(size))
        views.append(view)
        return view

    pool = PinnedPool(128, 64, allocator=allocator)
    assert len(views) == 2
    slot = pool.acquire()
    assert slot is not None
    assert slot.view is views[0]


def test_mark_copied_from_wrong_state_raises():
    pool = PinnedPool(64, 64)
    slot = pool.acquire()
    assert slot is not None
    with pytest.raises(ValueError):
        pool.mark_copied(slot)

def test_shared_allocator_slices_by_offset():
    alloc = SharedPinnedAllocator(128, pinned_fallback=True)
    first = second = None
    try:
        first = alloc.allocate(64)
        second = alloc.allocate(64)
        assert first.nbytes == 64
        assert second.nbytes == 64
        assert bytes(first) == bytes(64)
        with pytest.raises(RuntimeError):
            alloc.allocate(1)
    finally:
        for view in (first, second):
            if view is not None:
                view.release()
        alloc.close()
        alloc.unlink()


def test_shared_allocator_drives_pool():
    alloc = SharedPinnedAllocator(128, pinned_fallback=True)
    pool = None
    try:
        pool = PinnedPool(128, 64, allocator=alloc.allocate)
        assert pool.slot_count == 2
        slot = pool.acquire()
        assert slot is not None
        assert pool.free_count == 1
    finally:
        if pool is not None:
            for slot in pool._slots:
                try:
                    slot.view.release()
                except (BufferError, ValueError):
                    pass
        del pool
        gc.collect()
        alloc.close()
        alloc.unlink()


def test_worker_attach_maps_same_region():
    alloc = SharedPinnedAllocator(64, pinned_fallback=True)
    try:
        attached = SharedPinnedAllocator.worker_attach(
            alloc.name, pinned_fallback=True
        )
        try:
            assert attached.view.nbytes == 64
            assert attached.view.readonly
        finally:
            attached.close()
    finally:
        alloc.close()
        alloc.unlink()