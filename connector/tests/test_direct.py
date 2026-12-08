"""直连读通道与显存中转池测试（D245、D247、D251）。

回环替身与模拟设备缓冲执行，不要求 nvidia-fs 节点与 libcufile。
"""

import ctypes
import os
from types import SimpleNamespace

import pytest

from kvferry_connector.config import TransferConfig
from kvferry_connector.direct import (
    CuFileDirectReader,
    DeviceBufferPool,
    DirectError,
    LoopbackDirectReader,
    _derive_pool_bytes,
    assemble_direct_reader,
    performance_gate,
)
from kvferry_connector.frame import crc32c

BLOCK_BYTES = 4096
_MIB = 1024 * 1024


def _host_allocator():
    """模拟设备缓冲分配器：主机内存一次覆盖整池，形态与真显存分配一致。"""

    def alloc(total: int):
        buf = bytearray(total)
        return ctypes.addressof(ctypes.c_char.from_buffer(buf)), memoryview(buf), None

    return alloc


class _FakeCuFileLib:
    """cuFileLib 替身（D241 七入口）：记录调用序，read 按段文件语义模拟。"""

    def __init__(self, segment_bytes: bytes | None = None) -> None:
        self.calls: list[tuple] = []
        self.segment_bytes = segment_bytes

    def driver_open(self) -> None:
        self.calls.append(("driver_open",))

    def handle_register(self, fd: int) -> object:
        self.calls.append(("handle_register", fd))
        return object()

    def read(
        self,
        cu_handle: object,
        dev_ptr: int,
        size: int,
        file_offset: int,
        dev_offset: int,
    ) -> int:
        self.calls.append(("read", dev_ptr, size, file_offset))
        if self.segment_bytes is None:
            return size
        chunk = self.segment_bytes[file_offset : file_offset + size]
        if chunk:
            ctypes.memmove(dev_ptr, chunk, len(chunk))
        return len(chunk)

    def handle_deregister(self, cu_handle: object) -> None:
        self.calls.append(("handle_deregister",))

    def buf_register(self, ptr: int, size: int) -> None:
        self.calls.append(("buf_register", ptr, size))

    def buf_deregister(self, ptr: int) -> None:
        self.calls.append(("buf_deregister", ptr))

    def driver_close(self) -> None:
        self.calls.append(("driver_close",))


def _write_segment(tmp_path, name: str, data: bytes):
    path = tmp_path / name
    path.write_bytes(data)
    return path


def test_loopback_reader_reads_segment(tmp_path):
    """回环替身读段（D247）：段文件字节直落模拟设备槽位，整块一致。"""
    data = bytes(range(256)) * 16
    seg = _write_segment(tmp_path, "seg-1.bin", data)
    pool = DeviceBufferPool(2 * BLOCK_BYTES, BLOCK_BYTES)
    reader = LoopbackDirectReader(pool)
    handle = reader.open_segment(str(seg))
    slot = pool.acquire()
    got = reader.read_into(handle, slot.dev_ptr, BLOCK_BYTES, 0)
    reader.close_handle(handle)
    assert got == BLOCK_BYTES
    assert bytes(slot.view) == data
    reader.close()
    pool.close()


def test_loopback_reader_short_read(tmp_path):
    """回环替身短读（D247）：返回实际字节，短读由调用方按该块失败处理。"""
    seg = _write_segment(tmp_path, "seg-2.bin", b"partial-bytes")
    pool = DeviceBufferPool(BLOCK_BYTES, BLOCK_BYTES)
    reader = LoopbackDirectReader(pool)
    handle = reader.open_segment(str(seg))
    slot = pool.acquire()
    got = reader.read_into(handle, slot.dev_ptr, BLOCK_BYTES, 0)
    assert got == len(b"partial-bytes")
    assert bytes(slot.view[:got]) == b"partial-bytes"
    reader.close_handle(handle)
    reader.close()
    pool.close()


def test_pool_slot_lifecycle():
    """池槽位与回收（D245）：空闲、读入中、待拷贝三态迁移，语义对齐
    buffer.SlotState。"""
    pool = DeviceBufferPool(3 * BLOCK_BYTES, BLOCK_BYTES)
    assert pool.slot_count == 3
    assert pool.available() == 3
    first = pool.acquire()
    assert first is not None
    assert first.index == 0
    assert first.state == "receiving"
    assert first.dev_ptr == pool.base_ptr
    second = pool.acquire()
    assert second.dev_ptr == pool.base_ptr + BLOCK_BYTES
    pool.mark_ready(first)
    assert first.state == "ready_to_copy"
    pool.mark_copied(first)
    assert first.state == "idle"
    assert pool.available() == 2
    pool.release(second)
    assert pool.available() == 3
    receiving = pool.acquire()
    pool.mark_ready(receiving)
    with pytest.raises(ValueError):
        pool.mark_ready(receiving)
    pool.release(receiving)
    pool.close()


def test_pool_full_backpressure():
    """池满背压（D247）：无空槽 acquire 返回 None，调用方不发起直读。"""
    pool = DeviceBufferPool(2 * BLOCK_BYTES, BLOCK_BYTES)
    slots = [pool.acquire() for _ in range(2)]
    assert all(slot is not None for slot in slots)
    assert pool.acquire() is None
    pool.release(slots[0])
    assert pool.acquire() is not None
    for slot in slots:
        if slot.state != "idle":
            pool.release(slot)
    pool.close()


def test_pool_close_releases_in_reverse():
    """关闭释放（D245）：反序清槽账本后释放整池，释放函数恰好一次。"""
    released = []

    def alloc(total: int):
        buf = bytearray(total)
        return (
            ctypes.addressof(ctypes.c_char.from_buffer(buf)),
            memoryview(buf),
            lambda: released.append(1),
        )

    pool = DeviceBufferPool(2 * BLOCK_BYTES, BLOCK_BYTES, device_allocator=alloc)
    slot = pool.acquire()
    pool.close()
    assert pool.slot_count == 0
    assert pool.available() == 0
    assert released == [1]
    with pytest.raises((ValueError, IndexError)):
        pool.release(slot)


def test_buf_register_whole_pool_once():
    """BufRegister 整池一次（D247）：装配期注册覆盖整池基址一次，运行期按
    槽复用不再注册；关闭反序注销。"""
    lib = _FakeCuFileLib()
    pool = DeviceBufferPool(2 * BLOCK_BYTES, BLOCK_BYTES)
    reader = CuFileDirectReader(pool, lib=lib)
    assert lib.calls.count(("buf_register", pool.base_ptr, pool.total_bytes)) == 1
    assert ("driver_open",) in lib.calls
    reader.close()
    assert lib.calls.count(("buf_deregister", pool.base_ptr)) == 1
    assert lib.calls.count(("driver_close",)) == 1
    pool.close()


def test_cufile_reader_read_into(tmp_path):
    """CuFileDirectReader 读段（D241、D247）：open_segment 注册句柄，
    read_into 返回实际字节并落槽。"""
    data = b"0123456789abcdef"
    seg = _write_segment(tmp_path, "seg-3.bin", data)
    lib = _FakeCuFileLib(segment_bytes=data)
    pool = DeviceBufferPool(BLOCK_BYTES, BLOCK_BYTES)
    reader = CuFileDirectReader(pool, lib=lib)
    handle = reader.open_segment(str(seg))
    slot = pool.acquire()
    got = reader.read_into(handle, slot.dev_ptr, BLOCK_BYTES, 0)
    assert got == len(data)
    assert bytes(slot.view[: len(data)]) == data
    reader.close_handle(handle)
    with pytest.raises(OSError):
        os.fstat(handle.fd)
    reader.close()
    pool.close()


def test_pool_crc_matches_frame_crc32c():
    """CRC 对拍（D247）：模拟槽软件 CRC 与 frame.crc32c 同多项式一致，
    已知向量核验 Castagnoli 反射形式。"""
    pool = DeviceBufferPool(BLOCK_BYTES, BLOCK_BYTES)
    slot = pool.acquire()
    known = b"123456789"
    slot.view[: len(known)] = known
    assert pool.crc(slot, len(known)) == 0xE3069283
    data = os.urandom(BLOCK_BYTES)
    slot.view[:] = data
    assert pool.crc(slot, BLOCK_BYTES) == crc32c(data)
    pool.release(slot)
    pool.close()


def test_pool_real_device_requires_device_crc():
    """真显存槽主机不可读：无 device_crc 构造拒绝（R145 设备内校验）。"""

    def alloc(total: int):
        return 0xDEADBEEF, None, lambda: None

    with pytest.raises(ValueError):
        DeviceBufferPool(BLOCK_BYTES, BLOCK_BYTES, device_allocator=alloc)


def test_performance_gate_profitable():
    """性能判据（D251）：nvme-direct 行 p25 高于 nvme-staged 行判有收益。"""
    loaded = {
        "nvme-direct": {"bandwidth_gib_s_p25": 2.8},
        "nvme-staged": {"bandwidth_gib_s_p25": 1.5},
    }
    assert performance_gate(loaded, BLOCK_BYTES) is True


def test_performance_gate_no_gain():
    """性能判据（D251）：nvme-direct 行 p25 不高于 nvme-staged 行判无收益
    返回 False，直连读通道不装配。"""
    loaded = {
        "nvme-direct": {"bandwidth_gib_s_p25": 1.5},
        "nvme-staged": {"bandwidth_gib_s_p25": 1.5},
    }
    assert performance_gate(loaded, BLOCK_BYTES) is False


def test_performance_gate_missing_rows_skips():
    """性能判据（D251）：产物缺任一行返回 True 跳过判据，按探测定档装配。"""
    assert performance_gate({}, BLOCK_BYTES) is True
    assert (
        performance_gate({"nvme-direct": {"bandwidth_gib_s_p25": 1.0}}, BLOCK_BYTES)
        is True
    )
    row_only = {"nvme-direct": _row(2.0), "nvme-staged": _row(1.0)}
    assert performance_gate(row_only, BLOCK_BYTES) is True


def _row(p25: float):
    return SimpleNamespace(bandwidth_gib_s_p25=p25)


def test_pool_capacity_derivation():
    """池容量推导（D245）：显式配置按 MiB 折字节，未设置按 KV 池块数推导
    且不低于 64 MiB。"""
    cfg = TransferConfig(direct_hbm_pool_mib=1)
    assert _derive_pool_bytes(cfg, BLOCK_BYTES, 8) == _MIB
    cfg = TransferConfig()
    assert _derive_pool_bytes(cfg, BLOCK_BYTES, 8) == 64 * _MIB
    assert _derive_pool_bytes(cfg, 7 * _MIB, 16) == 112 * _MIB


def test_assemble_assembles_loopback_reader():
    """装配定档到替身（D245、D247）：定档 gds、替身工厂与模拟池注入下装配
    成功，池槽数按容量除以块字节向下取整。"""
    cfg = TransferConfig(direct_read_enabled=True, direct_hbm_pool_mib=1)
    result = assemble_direct_reader(
        cfg,
        BLOCK_BYTES,
        8,
        mode="gds",
        reader_factory=lambda pool: LoopbackDirectReader(pool),
        device_allocator=_host_allocator(),
    )
    assert result is not None
    reader, pool = result
    assert isinstance(reader, LoopbackDirectReader)
    assert pool.slot_count == _MIB // BLOCK_BYTES
    reader.close()
    pool.close()


def test_assemble_disabled_falls_back():
    """开关关闭（D244）：直连读通道不装配，返回 None 落 pinned。"""
    cfg = TransferConfig(direct_read_enabled=False)
    assert (
        assemble_direct_reader(
            cfg,
            BLOCK_BYTES,
            8,
            mode="gds",
            device_allocator=_host_allocator(),
        )
        is None
    )


def test_assemble_unavailable_falls_back():
    """定档 unavailable（D243）：直连读通道不装配，返回 None 落 pinned。"""
    cfg = TransferConfig()
    assert (
        assemble_direct_reader(
            cfg,
            BLOCK_BYTES,
            8,
            mode="unavailable",
            device_allocator=_host_allocator(),
        )
        is None
    )


def test_assemble_gate_no_gain_falls_back():
    """判据判无收益（D251）：装配退 pinned 并记原因。"""
    cfg = TransferConfig()
    gate_rows = {
        "nvme-direct": {"bandwidth_gib_s_p25": 1.0},
        "nvme-staged": {"bandwidth_gib_s_p25": 2.0},
    }
    assert (
        assemble_direct_reader(
            cfg,
            BLOCK_BYTES,
            8,
            mode="gds",
            gate_rows=gate_rows,
            device_allocator=_host_allocator(),
        )
        is None
    )


def test_assemble_unknown_capacity_falls_back():
    """池容量推导不出（D245）：块字节或块数缺失时返回 None 落 pinned。"""
    cfg = TransferConfig()
    assert (
        assemble_direct_reader(
            cfg,
            0,
            8,
            mode="gds",
            device_allocator=_host_allocator(),
        )
        is None
    )


def test_assemble_alloc_failure_falls_back():
    """设备分配失败（D245）：整体返回 None 落 pinned 并记原因。"""

    def failing_alloc(_total: int):
        raise DirectError("cudaMalloc failed with rc=999")

    cfg = TransferConfig()
    assert (
        assemble_direct_reader(
            cfg,
            BLOCK_BYTES,
            8,
            mode="gds",
            device_allocator=failing_alloc,
        )
        is None
    )


def test_assemble_registers_whole_pool_once():
    """装配链整池注册一次（D247）：真实现经假库装配，BufRegister 恰一次。"""
    lib = _FakeCuFileLib()
    cfg = TransferConfig(direct_hbm_pool_mib=1)
    result = assemble_direct_reader(
        cfg,
        BLOCK_BYTES,
        8,
        mode="gds",
        reader_factory=lambda pool: CuFileDirectReader(pool, lib=lib),
        device_allocator=_host_allocator(),
    )
    assert result is not None
    reader, pool = result
    assert lib.calls.count(("buf_register", pool.base_ptr, pool.total_bytes)) == 1
    reader.close()
    pool.close()
