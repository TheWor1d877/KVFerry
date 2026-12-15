"""数据面直连分支测试（D247、D246）。

覆盖直连分支不发请求帧、段路径记账、短读失败、校验不符失败、混合来源分面
与完成事件形态不变；帧面地址指向不可达端口，直连块完成不受帧面故障影响。
"""

import socket
import threading
from types import SimpleNamespace

from kvferry_connector.config import TransferConfig
from kvferry_connector.direct import DeviceBufferPool, LoopbackDirectReader
from kvferry_connector.frame import FRAME_HEADER_SIZE, FRAME_REQUEST, crc32c
from kvferry_connector.lookup import LookupResult
from kvferry_connector.scheduler import AbortEvent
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


class _FakeLookup:
    def __init__(self, entries: dict[str, object]) -> None:
        self.entries = entries

    def lookup(self, hashes: list[str]) -> list[object]:
        return [self.entries[h] for h in hashes]


def _entry(block_hash: str, seg_path: str | None, source_crc: int | None):
    return SimpleNamespace(
        block_hash=block_hash,
        found=True,
        segment_offset=0,
        block_bytes=BLOCK_BYTES,
        segment_path=seg_path,
        source_crc=source_crc,
    )


def _make_channel(pool, receipt, device_copy=None):
    return SimpleNamespace(
        mode="gds",
        reader=LoopbackDirectReader(pool),
        pool=pool,
        receipt=receipt,
        device_copy=device_copy,
    )


def _make_engine(
    entries,
    channel=None,
    *,
    num_layers: int = 1,
    transfer_addr: str = "127.0.0.1:1",
    clock=None,
    on_request_done=None,
    on_abort=None,
):
    engine = TransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr=transfer_addr,
        lookup=_FakeLookup(entries),
        cfg=TransferConfig(recv_buffer_mib=1),
        block_bytes=BLOCK_BYTES,
        num_layers=num_layers,
        clock=clock,
        on_request_done=on_request_done,
        on_abort=on_abort,
        direct=channel,
    )
    return engine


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


def _write_segment(tmp_path, name: str, data: bytes):
    path = tmp_path / name
    path.write_bytes(data)
    return path


def test_direct_block_completes_without_request_frame(tmp_path):
    """直连分支不发请求帧（D247）：块经直连读完成后数据连接未建立。"""
    data = bytes(range(256)) * 16
    seg = _write_segment(tmp_path, "seg-1.bin", data)
    pool = DeviceBufferPool(2 * BLOCK_BYTES, BLOCK_BYTES)
    receipt = _FakeReceipt()
    channel = _make_channel(pool, receipt)
    done_events: list = []
    engine = _make_engine(
        {"h1": _entry("h1", str(seg), crc32c(data))},
        channel,
        on_request_done=done_events.append,
    )
    engine.register(_binding("r1", ("h1",)))
    assert engine.state("r1", "h1") == "done"
    assert engine._sock is None
    assert receipt.completes == [("r1", ["h1"], "ok")]
    assert receipt.aborts == []
    assert len(done_events) == 1
    assert done_events[0].completed_block_ids == frozenset({"h1"})
    assert done_events[0].failed_block_ids == frozenset()
    assert done_events[0].transferred_bytes == BLOCK_BYTES
    engine.close()
    pool.close()


def test_direct_register_records_segment_path(tmp_path):
    """段路径记账（D247）：直连模式按段路径与块长度记账，替代段偏移账本。"""
    data = b"a" * BLOCK_BYTES
    seg = _write_segment(tmp_path, "seg-2.bin", data)
    pool = DeviceBufferPool(BLOCK_BYTES, BLOCK_BYTES)
    channel = _make_channel(pool, _FakeReceipt())
    engine = _make_engine({"h1": _entry("h1", str(seg), crc32c(data))}, channel)
    seen = {}

    def on_done(_event):
        seen["direct"] = engine._direct_segments.get("h1")
        seen["offsets"] = "h1" in engine._offsets

    engine._on_request_done = on_done
    engine.register(_binding("r1", ("h1",)))
    account = seen["direct"]
    assert account is not None
    assert account.segment_path == str(seg)
    assert account.source_crc == crc32c(data)
    assert account.segment_offset == 0
    assert seen["offsets"] is False
    assert engine._direct_segments == {}
    engine.close()
    pool.close()


def test_request_keys_released_after_done(tmp_path):
    """请求终态释放按块登记的映射（D323）：按块表不随请求数增长。"""
    data = b"a" * BLOCK_BYTES
    seg = _write_segment(tmp_path, "seg-keys.bin", data)
    pool = DeviceBufferPool(BLOCK_BYTES, BLOCK_BYTES)
    channel = _make_channel(pool, _FakeReceipt())
    engine = _make_engine({"h1": _entry("h1", str(seg), crc32c(data))}, channel)
    engine.register(_binding("r1", ("h1",)))
    assert engine._shard_bases == {}
    assert engine._base_to_shard == {}
    assert engine._logical_shards == {}
    assert engine._block_requests == {}
    assert engine._request_keys == {}
    assert engine._hash_refs == {}
    assert engine._shard_refs == {}
    assert engine._base_refs == {}
    engine.close()
    pool.close()


def test_direct_short_read_fails_block(tmp_path):
    """短读失败（D247）：槽回池、块并入失败集合、原因 short_read，段 pin
    经 failed 回执释放（D246）。"""
    seg = _write_segment(tmp_path, "seg-3.bin", b"short")
    pool = DeviceBufferPool(2 * BLOCK_BYTES, BLOCK_BYTES)
    receipt = _FakeReceipt()
    channel = _make_channel(pool, receipt)
    done_events: list = []
    engine = _make_engine(
        {"h1": _entry("h1", str(seg), crc32c(b"short" + b"\x00" * (BLOCK_BYTES - 5)))},
        channel,
        on_request_done=done_events.append,
    )
    engine.register(_binding("r1", ("h1",)))
    assert engine.state("r1", "h1") == "failed"
    assert pool.available() == 2
    assert done_events[0].failed_block_ids == frozenset({"h1"})
    assert receipt.completes == [("r1", ["h1"], "failed")]
    engine.close()
    pool.close()


def test_direct_crc_mismatch_fails_block(tmp_path):
    """校验不符失败（D247、R145）：设备内 CRC 与 source_crc 比对不符，槽回
    池、块并入失败集合。"""
    data = bytes(range(256)) * 16
    seg = _write_segment(tmp_path, "seg-4.bin", data)
    pool = DeviceBufferPool(BLOCK_BYTES, BLOCK_BYTES)
    receipt = _FakeReceipt()
    channel = _make_channel(pool, receipt)
    done_events: list = []
    engine = _make_engine(
        {"h1": _entry("h1", str(seg), crc32c(data) ^ 0xFFFF)},
        channel,
        on_request_done=done_events.append,
    )
    engine.register(_binding("r1", ("h1",)))
    assert engine.state("r1", "h1") == "failed"
    assert pool.available() == 1
    assert done_events[0].failed_block_ids == frozenset({"h1"})
    engine.close()
    pool.close()


def test_direct_layered_segments(tmp_path):
    """层段寻址（D146 口径）：直连读按层段偏移逐层落槽，完成事件走既有口径。"""
    data = bytes(range(256)) * 16
    seg = _write_segment(tmp_path, "seg-5.bin", data)
    pool = DeviceBufferPool(BLOCK_BYTES, BLOCK_BYTES)
    receipt = _FakeReceipt()
    channel = _make_channel(pool, receipt)
    done_events: list = []
    engine = _make_engine(
        {"h1": _entry("h1", str(seg), crc32c(data))},
        channel,
        num_layers=4,
        on_request_done=done_events.append,
    )
    engine.register(_binding("r1", ("h1",)))
    assert engine.state("r1", "h1") == "done"
    assert receipt.completes == [("r1", ["h1"], "ok")]
    assert done_events[0].transferred_bytes == BLOCK_BYTES
    engine.close()
    pool.close()


def test_mixed_sources_split_paths(tmp_path):
    """混合来源分面（D247）：同请求直连块不发请求帧，帧面块照常发请求帧，
    完成事件条数一致。"""
    data = bytes(range(256)) * 16
    seg = _write_segment(tmp_path, "seg-6.bin", data)
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(1)
    addr = f"127.0.0.1:{server.getsockname()[1]}"
    received: list[bytes] = []

    def serve() -> None:
        conn, _ = server.accept()
        with conn:
            received.append(conn.recv(FRAME_HEADER_SIZE))

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()

    pool = DeviceBufferPool(2 * BLOCK_BYTES, BLOCK_BYTES)
    receipt = _FakeReceipt()
    channel = _make_channel(pool, receipt)
    engine = _make_engine(
        {
            "h1": _entry("h1", str(seg), crc32c(data)),
            "h2": _entry("h2", None, None),
        },
        channel,
        transfer_addr=addr,
    )
    engine.register(_binding("r1", ("h1", "h2")))
    thread.join(timeout=2.0)
    assert len(received) == 1
    frame_block_id = received[0][8:72].rstrip(b"\x00").decode()
    assert frame_block_id == "h2"
    assert int.from_bytes(received[0][4:5], "big") == FRAME_REQUEST
    assert engine.state("r1", "h1") == "done"
    assert receipt.completes == [("r1", ["h1"], "ok")]
    engine.close()
    pool.close()
    server.close()


def test_complete_event_shape_unchanged(tmp_path):
    """完成事件形态不变（D247）：两直连块同请求产一条请求级完成事件，完成
    集合与字节计数与帧面同口径。"""
    data = bytes(range(256)) * 16
    seg = _write_segment(tmp_path, "seg-7.bin", data)
    pool = DeviceBufferPool(2 * BLOCK_BYTES, BLOCK_BYTES)
    receipt = _FakeReceipt()
    channel = _make_channel(pool, receipt)
    done_events: list = []
    engine = _make_engine(
        {
            "h1": _entry("h1", str(seg), crc32c(data)),
            "h2": _entry("h2", str(seg), crc32c(data)),
        },
        channel,
        on_request_done=done_events.append,
    )
    engine.register(_binding("r1", ("h1", "h2")))
    assert engine.state("r1", "h1") == "done"
    assert engine.state("r1", "h2") == "done"
    assert len(done_events) == 1
    assert done_events[0].completed_block_ids == frozenset({"h1", "h2"})
    assert done_events[0].transferred_bytes == 2 * BLOCK_BYTES
    engine.close()
    pool.close()


def test_abort_returns_slots_and_sends_abort_read():
    """撤读释放（D246）：未完成直连块逐槽回池，撤读事件同步发给存储节点
    释放段 pin。"""
    pool = DeviceBufferPool(BLOCK_BYTES, BLOCK_BYTES)
    receipt = _FakeReceipt()
    channel = _make_channel(pool, receipt)
    engine = _make_engine({}, channel)
    slot = pool.acquire()
    engine._direct_slots["h1"] = slot
    engine._direct_request_blocks["r1"] = ["h1"]
    engine._direct_segments["h1"] = SimpleNamespace(
        segment_path="/tmp/seg.bin", source_crc=1, segment_offset=0
    )
    abort_events: list = []
    engine._on_abort = abort_events.append
    event = AbortEvent(
        request_id="r1",
        completed_block_ids=frozenset(),
        prefix_depth=0,
        transferred_bytes=0,
        failed_block_ids=frozenset({"h1"}),
    )
    engine._handle_abort(event)
    assert pool.available() == 1
    assert receipt.aborts == [("r1", ["h1"])]
    assert "h1" not in engine._direct_slots
    assert "r1" not in engine._direct_request_blocks
    engine.close()
    pool.close()


def test_deadline_abort_releases_pending_pin(tmp_path):
    """期限撤读（D246）：未发起直连块撤读时同步发撤读事件释放段 pin。"""
    data = b"b" * BLOCK_BYTES
    seg = _write_segment(tmp_path, "seg-8.bin", data)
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
    assert pool.available() == 1
    engine.close()
    pool.close()


def test_frame_path_uses_segment_offset_ledger(tmp_path):
    """帧面块记账不变（D247）：缺段路径的命中块走既有段偏移账本。"""
    pool = DeviceBufferPool(BLOCK_BYTES, BLOCK_BYTES)
    channel = _make_channel(pool, _FakeReceipt())
    engine = _make_engine({"h1": _entry("h1", None, None)}, channel)
    seen = {}

    def on_done(_event):
        seen["offsets"] = "h1" in engine._offsets
        seen["direct"] = "h1" in engine._direct_segments

    engine._on_request_done = on_done
    engine.register(_binding("r1", ("h1",)))
    assert seen["offsets"] is True
    assert seen["direct"] is False
    engine.close()
    pool.close()


def test_missing_source_crc_falls_back_to_frame(tmp_path):
    """缺现算 CRC 的直连命中块保守走帧面（D246：直读命中项必携 source_crc）。"""
    data = bytes(range(256)) * 16
    seg = _write_segment(tmp_path, "seg-9.bin", data)
    pool = DeviceBufferPool(BLOCK_BYTES, BLOCK_BYTES)
    channel = _make_channel(pool, _FakeReceipt())
    engine = _make_engine({"h1": _entry("h1", str(seg), None)}, channel)
    seen = {}

    def on_done(_event):
        seen["offsets"] = "h1" in engine._offsets
        seen["direct"] = "h1" in engine._direct_segments

    engine._on_request_done = on_done
    engine.register(_binding("r1", ("h1",)))
    assert seen["offsets"] is True
    assert seen["direct"] is False
    engine.close()
    pool.close()


def test_device_copy_failure_fails_block(tmp_path):
    """设备内拷贝失败按该块失败：槽回池、块并入失败集合，完成事件形态不变。"""
    data = bytes(range(256)) * 16
    seg = _write_segment(tmp_path, "seg-10.bin", data)
    pool = DeviceBufferPool(BLOCK_BYTES, BLOCK_BYTES)
    receipt = _FakeReceipt()
    channel = _make_channel(pool, receipt, device_copy=_raise)
    done_events: list = []
    engine = _make_engine(
        {"h1": _entry("h1", str(seg), crc32c(data))},
        channel,
        on_request_done=done_events.append,
    )
    engine.register(_binding("r1", ("h1",)))
    assert engine.state("r1", "h1") == "failed"
    assert pool.available() == 1
    assert done_events[0].failed_block_ids == frozenset({"h1"})
    engine.close()
    pool.close()


def _raise(_slot, _block_id):
    raise RuntimeError("device copy failed")


def test_lookup_result_with_segment_path_registers_direct(tmp_path):
    """真 LookupResult 形态对接（D246、D247）：命中项携段路径与现算 CRC 时
    register 走直连记账；缺省空串与 None 保守走帧面。"""
    data = bytes(range(256)) * 16
    seg = _write_segment(tmp_path, "seg-11.bin", data)
    pool = DeviceBufferPool(BLOCK_BYTES, BLOCK_BYTES)
    receipt = _FakeReceipt()
    channel = _make_channel(pool, receipt)
    seen = {}

    def on_done(_event):
        seen["h1"] = engine._direct_segments.get("h1")
        seen["offsets"] = "h2" in engine._offsets
        seen["h2_direct"] = "h2" in engine._direct_segments

    engine = _make_engine(
        {
            "h1": LookupResult(
                block_hash="h1",
                found=True,
                segment_offset=0,
                block_bytes=BLOCK_BYTES,
                source_crc=crc32c(data),
                segment_path=str(seg),
            ),
            "h2": LookupResult(
                block_hash="h2",
                found=True,
                segment_offset=64,
                block_bytes=BLOCK_BYTES,
            ),
        },
        channel,
        on_request_done=on_done,
    )
    engine.register(_binding("r1", ("h1", "h2")))
    assert seen["h1"].segment_path == str(seg)
    assert seen["h1"].source_crc == crc32c(data)
    assert engine.state("r1", "h1") == "done"
    assert receipt.completes == [("r1", ["h1"], "ok")]
    assert seen["offsets"] is True
    assert seen["h2_direct"] is False
    engine.close()
    pool.close()
