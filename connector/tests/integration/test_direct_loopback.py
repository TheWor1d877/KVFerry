"""直连读通道回环集成（D246、D247）：进程内装配取回组件与存储节点桩。

无 GDS 装置的机器以回环替身与模拟设备缓冲执行，不要求 nvidia-fs 节点与
libcufile；段 pin 回执与撤读释放经替身客户端记录，存储节点侧按 pin 账本
消费同一语义。
"""

import ctypes

from kvferry_connector.config import TransferConfig
from kvferry_connector.direct import (
    DeviceBufferPool,
    DirectChannel,
    LoopbackDirectReader,
    assemble_direct_reader,
)
from kvferry_connector.frame import crc32c
from kvferry_connector.transfer import TransferEngine
from kvferry_connector.upstream import Binding

BLOCK_BYTES = 4096


class _FakeReceipt:
    """段 pin 回执客户端替身（D246）：记录读后校验回执与撤读通知。"""

    def __init__(self) -> None:
        self.completes: list[tuple[str, list[str], str]] = []
        self.aborts: list[tuple[str, list[str]]] = []

    def complete_read(self, request_id: str, block_ids: list[str], status: str) -> bool:
        self.completes.append((request_id, list(block_ids), status))
        return True

    def abort_read(self, request_id: str, block_ids: list[str]) -> bool:
        self.aborts.append((request_id, list(block_ids)))
        return True


def _host_allocator():
    """模拟设备缓冲分配器：主机内存一次覆盖整池（D245 形态对齐）。"""

    def alloc(total: int):
        buf = bytearray(total)
        return ctypes.addressof(ctypes.c_char.from_buffer(buf)), memoryview(buf), None

    return alloc


def _entry(block_hash: str, seg_path: str, source_crc: int):
    from types import SimpleNamespace

    return SimpleNamespace(
        block_hash=block_hash,
        found=True,
        segment_offset=0,
        block_bytes=BLOCK_BYTES,
        segment_path=seg_path,
        source_crc=source_crc,
    )


class _FakeLookup:
    def __init__(self, entries: dict[str, object]) -> None:
        self.entries = entries

    def lookup(self, hashes: list[str]) -> list[object]:
        return [self.entries[h] for h in hashes]


def _binding(request_id: str, hashes: tuple[str, ...], deadline_ms: int = 1 << 40):
    return Binding(
        request_id=request_id,
        block_hashes=hashes,
        block_size=BLOCK_BYTES,
        start_block=0,
        matched_blocks=len(hashes),
        source_node="node-a",
        deadline_ms=deadline_ms,
        num_computed_tokens=0,
        external_tokens=0,
    )


def _make_channel(pool, receipt, device_copy=None):
    return DirectChannel(
        mode="gds",
        reader=LoopbackDirectReader(pool),
        pool=pool,
        receipt=receipt,
        device_copy=device_copy,
    )


def _make_engine(entries, channel, *, on_request_done=None, on_abort=None, clock=None):
    return TransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr="127.0.0.1:1",
        lookup=_FakeLookup(entries),
        cfg=TransferConfig(recv_buffer_mib=1),
        block_bytes=BLOCK_BYTES,
        on_request_done=on_request_done,
        on_abort=on_abort,
        clock=clock,
        direct=channel,
    )


def test_assemble_selects_loopback_reader():
    """装配定档到替身（D245、D247）：定档 gds、替身工厂注入下装配成功。"""
    cfg = TransferConfig(direct_hbm_pool_mib=1)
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
    assert pool.slot_count == (1024 * 1024) // BLOCK_BYTES
    reader.close()
    pool.close()


def test_assembly_to_receipt_release_flow(tmp_path):
    """段 pin 回执释放流（D246、D247）：直连读完成、设备内校验通过、经回执
    通知存储节点释放段 pin，KV 块拷贝回调收到槽位字节。"""
    data = bytes(range(256)) * 16
    seg = tmp_path / "seg-1.bin"
    seg.write_bytes(data)
    pool = DeviceBufferPool(2 * BLOCK_BYTES, BLOCK_BYTES)
    receipt = _FakeReceipt()
    copies: list[tuple[str, bytes]] = []

    def device_copy(slot, block_id: str) -> None:
        copies.append((block_id, bytes(slot.view)))

    channel = _make_channel(pool, receipt, device_copy=device_copy)
    done_events: list = []
    engine = _make_engine(
        {"h1": _entry("h1", str(seg), crc32c(data))},
        channel,
        on_request_done=done_events.append,
    )
    engine.register(_binding("r1", ("h1",)))
    assert engine.state("r1", "h1") == "done"
    assert receipt.completes == [("r1", ["h1"], "ok")]
    assert receipt.aborts == []
    assert copies and copies[0][0] == "h1" and copies[0][1] == data
    assert done_events[0].completed_block_ids == frozenset({"h1"})
    engine.close()
    pool.close()


def test_abort_releases_pin(tmp_path):
    """撤读释放（D246）：期限撤读未发起直连块，撤读事件同步释放段 pin。"""
    data = b"x" * BLOCK_BYTES
    seg = tmp_path / "seg-2.bin"
    seg.write_bytes(data)
    pool = DeviceBufferPool(BLOCK_BYTES, BLOCK_BYTES)
    receipt = _FakeReceipt()
    channel = _make_channel(pool, receipt)
    abort_events: list = []
    engine = _make_engine(
        {"h1": _entry("h1", str(seg), crc32c(data))},
        channel,
        clock=lambda: 10_000,
        on_abort=abort_events.append,
    )
    engine.register(_binding("r1", ("h1",), deadline_ms=1_000))
    assert abort_events, "期限已过的请求应撤读"
    assert receipt.aborts == [("r1", ["h1"])]
    assert receipt.completes == []
    assert pool.available() == 1
    engine.close()
    pool.close()


def test_fallback_pinned_assembly_state(tmp_path):
    """退 pinned 装配态（D245、D251）：开关关闭与定档 unavailable 时装配
    返回 None；未注入直连通道的引擎登记走既有段偏移账本。"""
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
    data = b"y" * BLOCK_BYTES
    seg = tmp_path / "seg-3.bin"
    seg.write_bytes(data)
    engine = _make_engine({"h1": _entry("h1", str(seg), crc32c(data))}, None)
    seen = {}

    def on_done(_event):
        seen["offsets"] = "h1" in engine._offsets
        seen["direct"] = "h1" in engine._direct_segments

    engine._on_request_done = on_done
    engine.register(_binding("r1", ("h1",)))
    assert seen["offsets"] is True
    assert seen["direct"] is False
    engine.close()
