"""数据通道帧与连接测试，期望值与 Go 侧 frame_test.go、conn_test.go 对齐（D58）。"""

import json
import logging
import re
import socket
import struct
import time
from dataclasses import replace
from types import SimpleNamespace

import pytest

import kvferry_connector.transfer as transfer_mod
from kvferry_connector.assembly import _SegmentLedger
from kvferry_connector.config import TransferConfig
from kvferry_connector.conn import recv_frame, send_frame
from kvferry_connector.frame import (
    AUTH_HEADER_SIZE,
    AUTH_MAGIC,
    FRAME_ACK,
    FRAME_AUTH,
    FRAME_DATA,
    FRAME_HEADER_SIZE,
    FRAME_REQUEST,
    RESULT_FAILED,
    RESULT_NA,
    RESULT_OK,
    BadBlockIDError,
    BadMagicError,
    CRCMismatchError,
    Frame,
    FrameError,
    FrameTooLargeError,
    ShortFrameError,
    UnknownFrameTypeError,
    crc32c,
    decode_frame,
    encode,
    encode_auth,
)
from kvferry_connector.layout import BlockKeyScope
from kvferry_connector.lookup import LookupResult, ShardLookup
from kvferry_connector.scheduler import AbortEvent, RequestDoneEvent
from kvferry_connector.state import BlockState
from kvferry_connector.transfer import TransferEngine, _RequestAssemblyPlan

DATA = b"block-bytes"
MAX_BLOCK_BYTES = 1 << 20
BLOCK_BYTES = 4096

_engines: list[TransferEngine] = []


@pytest.fixture(autouse=True)
def _close_engines():
    """用例结束后释放运输引擎（共享中转区 close 并 unlink，不留 /dev/shm 残留）。"""
    yield
    while _engines:
        _engines.pop().close()


def _make_engine(num_layers: int = 1) -> TransferEngine:
    engine = TransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr="127.0.0.1:9101",
        lookup=SimpleNamespace(lookup=lambda hashes: []),
        cfg=TransferConfig(recv_buffer_mib=1),
        block_bytes=BLOCK_BYTES,
        num_layers=num_layers,
    )
    _engines.append(engine)
    return engine


def test_probe_false_when_no_listener(monkeypatch):
    """数据面不可达时探测为假：准入据此让请求整请求重算，冷却窗口内不重试。"""
    picker = socket.socket()
    picker.bind(("127.0.0.1", 0))
    port = picker.getsockname()[1]
    picker.close()
    engine = TransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr=f"127.0.0.1:{port}",
        lookup=SimpleNamespace(lookup=lambda hashes: []),
        cfg=TransferConfig(recv_buffer_mib=1),
        block_bytes=BLOCK_BYTES,
    )
    _engines.append(engine)
    assert engine.probe() is False

    def _no_connect(*args, **kwargs):
        raise AssertionError("冷却窗口内不应重试建连")

    monkeypatch.setattr(transfer_mod, "connect", _no_connect)
    assert engine.probe() is False


def test_probe_true_with_listener():
    """数据面可建连时探测为真，重复探测复用同一连接。"""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    port = listener.getsockname()[1]
    engine = TransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr=f"127.0.0.1:{port}",
        lookup=SimpleNamespace(lookup=lambda hashes: []),
        cfg=TransferConfig(recv_buffer_mib=1),
        block_bytes=BLOCK_BYTES,
    )
    _engines.append(engine)
    try:
        assert engine.probe() is True
        assert engine.probe() is True
    finally:
        listener.close()


def test_engine_inflight_bytes_per_ms_transfers_scheduler_window():
    """在途速率出口透传调度器速率窗口读数（D100 窗口实测）：调度器就绪、窗口
    无样本时返回 0（无数据口径），随决策查询上报（D88 快照随查询携带）。"""
    engine = _make_engine()
    assert engine.scheduler is not None
    assert engine.inflight_bytes_per_ms() == 0


def test_segment_receipt_resolves_request_id_from_block_map():
    """段回执补请求号：数据帧不带请求号，接收循环传空，按块到请求登记映射
    补全后再喂层聚合；显式请求号不覆盖，未登记块保持空号（不误归属）。"""
    engine = _make_engine(num_layers=1)
    calls: list[tuple[str, str, int]] = []
    engine._scheduler = SimpleNamespace(
        on_segment_assembled=lambda *args: calls.append(args)
    )
    engine._block_requests["h1"] = "r1"
    engine._on_segment_assembled("", "h1", 0)
    engine._on_segment_assembled("r2", "h1", 0)
    engine._on_segment_assembled("", "unknown", 0)
    assert calls == [("r1", "h1", 0), ("r2", "h1", 0), ("", "unknown", 0)]


def test_request_frame_header_layout():
    buf = encode(Frame(type=FRAME_REQUEST, block_id="abc123", segment_offset=4096))
    assert len(buf) == FRAME_HEADER_SIZE
    assert buf[0:4] == bytes([0x4B, 0x56, 0x46, 0x31])
    assert buf[4] == FRAME_REQUEST
    assert buf[5] == RESULT_NA
    assert buf[6:8] == b"\x00\x00"
    assert buf[8:14] == b"abc123"
    assert buf[14:72] == b"\x00" * 58
    assert int.from_bytes(buf[72:80], "big") == 4096
    assert int.from_bytes(buf[80:84], "big") == 0
    assert int.from_bytes(buf[84:88], "big") == 0


def test_auth_frame_layout():
    """鉴权帧布局（D316）：8 字节头、token 与 CRC32C，与 Go 侧逐字节一致。"""
    token = "secret-token"
    buf = encode_auth(token)

    assert len(buf) == AUTH_HEADER_SIZE + len(token) + 4
    assert buf[0:4] == bytes([0x4B, 0x56, 0x46, 0x41])
    assert buf[4] == FRAME_AUTH
    assert buf[5] == 0
    assert int.from_bytes(buf[6:8], "big") == len(token)
    assert buf[AUTH_HEADER_SIZE : AUTH_HEADER_SIZE + len(token)] == token.encode()
    assert int.from_bytes(buf[-4:], "big") == crc32c(token.encode())
    assert AUTH_MAGIC == 0x4B564641


def test_data_frame_header_layout():
    buf = encode(Frame(type=FRAME_DATA, block_id="abc123", length=len(DATA), data=DATA))
    assert len(buf) == FRAME_HEADER_SIZE + len(DATA)
    assert buf[4] == FRAME_DATA
    assert int.from_bytes(buf[80:84], "big") == len(DATA)
    assert int.from_bytes(buf[84:88], "big") == crc32c(DATA)
    assert buf[88:] == DATA


def test_ack_frame_header_layout():
    buf = encode(Frame(type=FRAME_ACK, result=RESULT_FAILED, block_id="abc123"))
    assert len(buf) == FRAME_HEADER_SIZE
    assert buf[4] == FRAME_ACK
    assert buf[5] == RESULT_FAILED
    assert int.from_bytes(buf[80:84], "big") == 0


def test_data_frame_round_trip():
    frame = Frame(
        type=FRAME_DATA,
        block_id="0a1b2c3d",
        segment_offset=8 << 20,
        length=len(DATA),
        crc32c=crc32c(DATA),
        data=DATA,
    )
    buf = encode(frame)
    got = decode_frame(buf, MAX_BLOCK_BYTES)
    assert got.type == FRAME_DATA
    assert got.block_id == frame.block_id
    assert got.segment_offset == frame.segment_offset
    assert got.length == len(DATA)
    assert got.crc32c == crc32c(DATA)
    assert got.data == DATA
    assert encode(got) == buf


def test_crc32c_known_vector():
    # "123456789" 的 Castagnoli 校验值，与 Go 侧 crc32.Castagnoli 一致。
    assert crc32c(b"123456789") == 0xE3069283


def test_crc32c_extension_matches_pure_reference():
    """扩展实现与纯 Python 参考实现逐长度一致（D58 多项式口径不变）。

    生产路径用 C 扩展（SSE4.2 硬件加速，7MB 块校验毫秒级），纯 Python 实现
    保留作回退与参考基准；两实现同多项式同结果，帧校验行为不随实现切换。
    """
    import os

    from kvferry_connector.frame import _crc32c_pure

    for size in (0, 1, 7, 63, 64, 65, 255, 4096, 65536):
        data = os.urandom(size)
        assert crc32c(data) == _crc32c_pure(data)
    # 已知向量与 7MB 块字节量级再各核一次。
    assert crc32c(b"123456789") == _crc32c_pure(b"123456789")
    big = bytes(7340032)
    assert crc32c(big) == _crc32c_pure(big)


def test_crc32c_impl_resolution_modes():
    """CRC32C 实现解析三模式：pure 强制纯 Python，非法取值报错，
    extension 缺扩展时直接报错不降级（依赖漏声明当期暴露，不静默变慢）。"""
    import importlib.util

    from kvferry_connector import frame

    pure, pure_name = frame.resolve_crc32c(frame.CRC_IMPL_PURE)
    assert pure_name == "python"
    assert pure(b"123456789") == 0xE3069283

    with pytest.raises(RuntimeError, match="取值非法"):
        frame.resolve_crc32c("hardware")

    if importlib.util.find_spec("crc32c") is None:
        with pytest.raises(RuntimeError, match="crc32c"):
            frame.resolve_crc32c(frame.CRC_IMPL_EXTENSION)
    else:
        ext, ext_name = frame.resolve_crc32c(frame.CRC_IMPL_EXTENSION)
        assert ext_name == "extension"
        assert ext(b"123456789") == 0xE3069283

    assert frame.crc_impl() in ("extension", "python")


def test_tampered_data_fails_crc():
    buf = bytearray(
        encode(Frame(type=FRAME_DATA, block_id="aa", length=len(DATA), data=DATA))
    )
    buf[-1] ^= 0xFF
    with pytest.raises(CRCMismatchError):
        decode_frame(bytes(buf), MAX_BLOCK_BYTES)


def test_truncated_header():
    req = encode(Frame(type=FRAME_REQUEST, block_id="aa"))
    with pytest.raises(ShortFrameError):
        decode_frame(req[: FRAME_HEADER_SIZE - 1], MAX_BLOCK_BYTES)


def test_truncated_payload():
    buf = encode(Frame(type=FRAME_DATA, block_id="aa", length=len(DATA), data=DATA))
    with pytest.raises(ShortFrameError):
        decode_frame(buf[: len(buf) - 1], MAX_BLOCK_BYTES)


def test_bad_magic():
    buf = bytearray(encode(Frame(type=FRAME_REQUEST, block_id="aa")))
    buf[0] = 0
    with pytest.raises(BadMagicError):
        decode_frame(bytes(buf), MAX_BLOCK_BYTES)


def test_unknown_frame_type():
    buf = bytearray(encode(Frame(type=FRAME_REQUEST, block_id="aa")))
    buf[4] = 9
    with pytest.raises(UnknownFrameTypeError):
        decode_frame(bytes(buf), MAX_BLOCK_BYTES)


def test_length_over_limit():
    buf = encode(Frame(type=FRAME_DATA, block_id="aa", length=len(DATA), data=DATA))
    with pytest.raises(FrameTooLargeError):
        decode_frame(buf, len(DATA) - 1)


def test_bad_block_id():
    base = bytearray(encode(Frame(type=FRAME_REQUEST, block_id="aa")))

    # 含非 ASCII 字节。
    non_ascii = bytearray(base)
    non_ascii[8:72] = b"\x00" * 64
    non_ascii[8] = 0xFF
    with pytest.raises(BadBlockIDError):
        decode_frame(bytes(non_ascii), MAX_BLOCK_BYTES)

    # 终止符后填充非零。
    bad_padding = bytearray(base)
    bad_padding[8:72] = b"\x00" * 64
    bad_padding[8], bad_padding[10] = ord("a"), ord("b")
    with pytest.raises(BadBlockIDError):
        decode_frame(bytes(bad_padding), MAX_BLOCK_BYTES)


def test_block_id_64_chars_round_trip():
    block_id = "a" * 64
    buf = encode(Frame(type=FRAME_REQUEST, block_id=block_id))
    got = decode_frame(buf, MAX_BLOCK_BYTES)
    assert got.block_id == block_id
    assert encode(got) == buf


def test_block_id_65_chars_rejected():
    with pytest.raises(BadBlockIDError):
        encode(Frame(type=FRAME_REQUEST, block_id="a" * 65))


def test_block_id_zero_followed_by_nonzero_rejected():
    base = bytearray(encode(Frame(type=FRAME_REQUEST, block_id="aa")))
    base[8:72] = b"\x00" * 64
    base[8], base[9], base[10] = ord("a"), 0, ord("b")
    with pytest.raises(BadBlockIDError):
        decode_frame(bytes(base), MAX_BLOCK_BYTES)


def test_socketpair_round_trip():
    a, b = socket.socketpair()
    a.settimeout(2.0)
    b.settimeout(2.0)
    try:
        frames = [
            Frame(type=FRAME_REQUEST, block_id="aa", segment_offset=4096),
            Frame(
                type=FRAME_DATA,
                block_id="aa",
                length=len(DATA),
                crc32c=crc32c(DATA),
                data=DATA,
            ),
            Frame(type=FRAME_ACK, result=RESULT_OK, block_id="aa"),
        ]
        for frame in frames:
            send_frame(a, frame)
            got = recv_frame(b, MAX_BLOCK_BYTES)
            assert got.type == frame.type
            assert got.result == frame.result
            assert got.block_id == frame.block_id
            assert got.segment_offset == frame.segment_offset
            assert got.data == frame.data
    finally:
        a.close()
        b.close()


def test_recv_disconnect_raises_connection_error():
    a, b = socket.socketpair()
    a.settimeout(2.0)
    try:
        b.close()
        with pytest.raises(ConnectionError):
            recv_frame(a, MAX_BLOCK_BYTES)
    finally:
        a.close()


def test_recv_frame_skips_payload_for_request_with_range_length():
    # 请求帧可声明块内范围长度但不带数据，接收侧按帧类型读载荷（对齐 Go 侧
    # conn.go readLoop：只有数据帧按 length 读 payload，D146）。
    a, b = socket.socketpair()
    a.settimeout(2.0)
    b.settimeout(2.0)
    try:
        send_frame(
            a,
            Frame(
                type=FRAME_REQUEST,
                block_id="aa",
                segment_offset=4096,
                length=262144,
            ),
        )
        got = recv_frame(b, MAX_BLOCK_BYTES)
        assert got.type == FRAME_REQUEST
        assert got.segment_offset == 4096
        assert got.length == 262144
        # 随后一帧数据帧能正常收到，证明请求帧没有误按 length 读载荷。
        send_frame(
            a, Frame(type=FRAME_DATA, block_id="aa", length=len(DATA), data=DATA)
        )
        got = recv_frame(b, MAX_BLOCK_BYTES)
        assert got.type == FRAME_DATA
        assert got.data == DATA
    finally:
        a.close()
        b.close()


def test_recv_disconnect_mid_frame_raises_connection_error():
    a, b = socket.socketpair()
    a.settimeout(2.0)
    try:
        b.sendall(struct.pack(">I", 0x4B564631) + b"\x00" * 4)
        b.close()
        with pytest.raises(ConnectionError):
            recv_frame(a, MAX_BLOCK_BYTES)
    finally:
        a.close()


# ------------------------------------------------------------- 层段寻址


def test_request_frame_carries_range_length():
    # 层段请求帧形态：length 声明块内范围字节数，不带数据，Decode 往返还原；
    # 与 Go 侧 frame_test.go TestFrameRequestCarriesRangeLength 对齐（D146）。
    buf = encode(
        Frame(type=FRAME_REQUEST, block_id="abc123", segment_offset=4096, length=262144)
    )
    assert len(buf) == FRAME_HEADER_SIZE
    assert int.from_bytes(buf[80:84], "big") == 262144
    got = decode_frame(buf, MAX_BLOCK_BYTES)
    assert got.type == FRAME_REQUEST
    assert got.segment_offset == 4096
    assert got.length == 262144
    assert got.data == b""
    assert encode(got) == buf


def test_ack_frame_carries_length_rejected():
    # 确认帧带长度在编码与解码两侧仍拒绝（D58 口径不变）。
    with pytest.raises(FrameError):
        encode(Frame(type=FRAME_ACK, block_id="abc123", length=8))
    buf = bytearray(encode(Frame(type=FRAME_ACK, block_id="abc123")))
    buf[80:84] = (8).to_bytes(4, "big")
    with pytest.raises(ShortFrameError):
        decode_frame(bytes(buf), MAX_BLOCK_BYTES)


def _stub_send(monkeypatch):
    sent = []
    monkeypatch.setattr(
        transfer_mod, "send_frame", lambda sock, frame: sent.append(frame)
    )
    return sent


def test_ensure_connection_sends_auth_frame_first(monkeypatch):
    """连接建立后先发鉴权帧（D316），业务帧在其后。"""
    a, b = socket.socketpair()
    monkeypatch.setattr(transfer_mod, "connect", lambda addr, timeout_s=0: a)
    engine = TransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr="127.0.0.1:9101",
        lookup=SimpleNamespace(lookup=lambda hashes: []),
        cfg=TransferConfig(recv_buffer_mib=1, storage_token="channel-token"),
        block_bytes=BLOCK_BYTES,
        num_layers=1,
    )
    _engines.append(engine)
    try:
        b.settimeout(2)
        assert engine._ensure_connection() is a
        got = b.recv(AUTH_HEADER_SIZE + len("channel-token") + 4)
        assert got == encode_auth("channel-token")
    finally:
        b.close()


def test_send_request_segments_by_layer(monkeypatch):
    # 块按层序连发层段帧（R73）：第 l 段寻址 = lookup 偏移 + l×层段字节，
    # 长度取层段字节（D146）。
    sent = _stub_send(monkeypatch)
    engine = _make_engine(num_layers=4)
    engine._offsets["hash-1"] = 8192
    engine._ensure_connection = lambda: object()
    engine._send_request([SimpleNamespace(block_id="hash-1")])
    engine.flush_sends()
    assert [f.segment_offset for f in sent] == [8192, 9216, 10240, 11264]
    assert [f.length for f in sent] == [1024] * 4
    assert all(f.type == FRAME_REQUEST and f.block_id == "hash-1" for f in sent)


def test_send_request_single_layer_matches_whole_block(monkeypatch):
    # 单层（L=1）时偏移即 lookup 偏移、长度即块字节，是整块请求的特例形态，
    # 存储发送端路径不变（D148）。
    sent = _stub_send(monkeypatch)
    engine = _make_engine()
    engine._offsets["hash-1"] = 8192
    engine._ensure_connection = lambda: object()
    engine._send_request([SimpleNamespace(block_id="hash-1")])
    engine.flush_sends()
    assert len(sent) == 1
    assert sent[0].segment_offset == 8192
    assert sent[0].length == BLOCK_BYTES


def test_send_request_indivisible_layers_fallback_whole_block(monkeypatch):
    # 块字节与层数非整除时层间流水降级整块交付（D113），段循环退化为单帧。
    sent = _stub_send(monkeypatch)
    engine = _make_engine(num_layers=3)
    assert engine._num_layers == 1
    engine._offsets["hash-1"] = 8192
    engine._ensure_connection = lambda: object()
    engine._send_request([SimpleNamespace(block_id="hash-1")])
    engine.flush_sends()
    assert len(sent) == 1
    assert sent[0].segment_offset == 8192
    assert sent[0].length == BLOCK_BYTES


def test_send_request_segment_failure_fails_block(monkeypatch):
    # 段发送失败按块级失败上报（R91），路径与既有单帧失败口径一致。
    def boom(sock, frame):
        raise ConnectionError("broken")

    monkeypatch.setattr(transfer_mod, "send_frame", boom)
    engine = _make_engine(num_layers=4)
    engine._offsets["hash-1"] = 0
    engine._ensure_connection = lambda: object()
    failed = []
    engine._scheduler = SimpleNamespace(
        on_block_failed=lambda bid, reason: failed.append((bid, reason))
    )
    engine._send_request([SimpleNamespace(block_id="hash-1")])
    engine.flush_sends()
    assert failed == [("hash-1", "send_error:ConnectionError")]


def test_send_request_orders_layers_across_batch(monkeypatch):
    """批内层优先（R129）：先发全部块的 layer 0 段，再发 layer 1 段，不按
    块序把单块各层连发。"""
    sent = []
    monkeypatch.setattr(
        transfer_mod,
        "send_frame",
        lambda sock, frame: sent.append((frame.block_id, frame.segment_offset)),
    )
    engine = _make_engine(num_layers=2)
    engine._offsets["A"] = 0
    engine._offsets["B"] = 8192
    engine._ensure_connection = lambda: object()
    layer_bytes = BLOCK_BYTES // 2
    engine._send_request([SimpleNamespace(block_id="A"), SimpleNamespace(block_id="B")])
    engine.flush_sends()
    assert sent == [
        ("A", 0),
        ("B", 8192),
        ("A", layer_bytes),
        ("B", 8192 + layer_bytes),
    ]


def test_flush_sends_interleaves_requests_by_layer(monkeypatch):
    """同一 tick 两个请求各一批（各 2 块、2 层）：按层轮转发送，顺序为
    A0,B0,A1,B1（请求粒度），不再把一个请求的全部层发完才轮到另一个
    （R130 层游标跨批）。"""
    sent = []
    monkeypatch.setattr(
        transfer_mod,
        "send_frame",
        lambda sock, frame: sent.append((frame.block_id, frame.segment_offset)),
    )
    engine = _make_engine(num_layers=2)
    engine._offsets.update({"a0": 0, "a1": 8192, "b0": 16384, "b1": 24576})
    engine._ensure_connection = lambda: object()
    engine._send_request(
        [
            SimpleNamespace(request_id="A", block_id="a0"),
            SimpleNamespace(request_id="A", block_id="a1"),
        ]
    )
    engine._send_request(
        [
            SimpleNamespace(request_id="B", block_id="b0"),
            SimpleNamespace(request_id="B", block_id="b1"),
        ]
    )
    engine.flush_sends()
    layer_bytes = BLOCK_BYTES // 2
    assert sent == [
        ("a0", 0),
        ("a1", 8192),
        ("b0", 16384),
        ("b1", 24576),
        ("a0", layer_bytes),
        ("a1", 8192 + layer_bytes),
        ("b0", 16384 + layer_bytes),
        ("b1", 24576 + layer_bytes),
    ]


def test_flush_sends_skips_request_aborted_before_flush(monkeypatch):
    """flush 前撤读：请求的待发批次被移除，后续层段不再发送。"""
    sent = []
    monkeypatch.setattr(
        transfer_mod,
        "send_frame",
        lambda sock, frame: sent.append((frame.block_id, frame.segment_offset)),
    )
    engine = _make_engine(num_layers=2)
    engine._offsets.update({"a0": 0, "a1": 8192, "b0": 16384, "b1": 24576})
    engine._ensure_connection = lambda: object()
    engine._send_request(
        [
            SimpleNamespace(request_id="A", block_id="a0"),
            SimpleNamespace(request_id="A", block_id="a1"),
        ]
    )
    engine._send_request(
        [
            SimpleNamespace(request_id="B", block_id="b0"),
            SimpleNamespace(request_id="B", block_id="b1"),
        ]
    )
    engine._handle_abort(
        AbortEvent(
            request_id="A",
            completed_block_ids=frozenset(),
            prefix_depth=0,
            transferred_bytes=0,
            failed_block_ids=frozenset({"a0", "a1"}),
        )
    )
    engine.flush_sends()
    layer_bytes = BLOCK_BYTES // 2
    assert sent == [
        ("b0", 16384),
        ("b1", 24576),
        ("b0", 16384 + layer_bytes),
        ("b1", 24576 + layer_bytes),
    ]


def test_timing_send_to_first_non_negative_when_receipt_precedes_send(
    monkeypatch, caplog
):
    """首段回执可先于发送完成：send_to_first_ms 按 max(0, ...) 兜底，日志
    读数非负（P10 分段计时口径）。"""
    engine = _make_engine(num_layers=2)
    engine._timing = True
    engine._offsets["hash-1"] = 0
    engine._ensure_connection = lambda: object()

    def fake_send(sock, frame):
        # 第一帧发出时同步触发该块两层段回执：回执嵌套在发送过程中到达。
        engine._on_segment_assembled("r1", "hash-1", 0)
        engine._on_segment_assembled("r1", "hash-1", 1)

    monkeypatch.setattr(transfer_mod, "send_frame", fake_send)
    with caplog.at_level(logging.INFO, logger="kvferry_connector.transfer"):
        engine._send_request([SimpleNamespace(block_id="hash-1")])
        engine.flush_sends()

    records = [
        record for record in caplog.records if "block timing" in record.getMessage()
    ]
    assert records, "timing log not emitted"
    match = re.search(r"send_to_first_ms=(-?\d+\.\d+)", records[0].getMessage())
    assert match is not None
    assert float(match.group(1)) >= 0


# ------------------------------------------------------- 视图段查询（D149）


def test_engine_view_exposes_segment_queries():
    # D149 视图段粒度访问口委托装配中心段账本：等待侧经 FetchView 段方法
    # 读段就绪与槽视图切片；段收齐清账后返回未就绪，取数退块级整块字节。
    engine = _make_engine(num_layers=2)
    pool = engine._buffer
    slot = pool.acquire()
    seg_bytes = BLOCK_BYTES // 2
    seg0 = bytes([0x31]) * seg_bytes
    slot.view[:seg_bytes] = seg0
    ledger = _SegmentLedger(slot)
    ledger.received.add(0)
    engine._assembly._segments["blk1"] = ledger
    try:
        assert engine.segment_received("blk1", 0) is True
        assert engine.segment_received("blk1", 1) is False
        assert bytes(engine.segment_data("blk1", 0)) == seg0
        assert engine.segment_data("blk1", 1) is None
        # 段收齐清账（块级数据面完成）：段查询返回未就绪。
        engine._assembly._segments.pop("blk1")
        assert engine.segment_received("blk1", 0) is False
        assert engine.segment_data("blk1", 0) is None
    finally:
        pool.release(slot)


def test_engine_view_segment_queries_without_assembly():
    # 装配中心未建（块字节数未知，引擎未初始化）时段查询关闭返回 False/None。
    engine = TransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr="127.0.0.1:9101",
        lookup=SimpleNamespace(lookup=lambda hashes: []),
        cfg=TransferConfig(recv_buffer_mib=1),
        block_bytes=0,
    )
    _engines.append(engine)
    assert engine.segment_received("blk1", 0) is False
    assert engine.segment_data("blk1", 0) is None


def _ledger_records(path):
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def test_first_frame_ledger_once_per_request_and_cleanup(tmp_path, monkeypatch):
    """首帧账本：同一请求只写一次，请求终态后清理，下一段生命周期重记。"""
    ledger_path = tmp_path / "connector_ledger.jsonl"
    monkeypatch.setenv("KVFERRY_CONNECTOR_REQUEST_LEDGER", str(ledger_path))
    monkeypatch.setattr(transfer_mod, "send_frame", lambda sock, frame: None)
    engine = _make_engine(num_layers=2)
    engine._offsets["h1"] = 0
    engine._ensure_connection = lambda: object()
    block = SimpleNamespace(block_id="h1", request_id="r1")

    engine._send_request([block])
    engine.flush_sends()
    engine._send_request([block])
    engine.flush_sends()
    first_frames = [
        record
        for record in _ledger_records(ledger_path)
        if record["event"] == "first_frame"
    ]
    assert len(first_frames) == 1
    assert first_frames[0]["request_id"] == "r1"
    assert first_frames[0]["blocks"] == 1

    engine._handle_request_done(
        RequestDoneEvent(
            request_id="r1",
            completed_block_ids=frozenset({"h1"}),
            failed_block_ids=frozenset(),
            prefix_depth=1,
            transferred_bytes=BLOCK_BYTES,
        )
    )
    engine._send_request([block])
    engine.flush_sends()
    first_frames = [
        record
        for record in _ledger_records(ledger_path)
        if record["event"] == "first_frame"
    ]
    assert len(first_frames) == 2


def test_done_and_abort_ledger_fields(tmp_path, monkeypatch):
    """请求终态账本：done 记完成/失败/字节/耗时/结果，abort 记计数与原因。"""
    ledger_path = tmp_path / "connector_ledger.jsonl"
    monkeypatch.setenv("KVFERRY_CONNECTOR_REQUEST_LEDGER", str(ledger_path))
    engine = _make_engine()
    engine._starts["r1"] = time.monotonic_ns() - 5_000_000
    engine._handle_request_done(
        RequestDoneEvent(
            request_id="r1",
            completed_block_ids=frozenset({"h1"}),
            failed_block_ids=frozenset({"h2"}),
            prefix_depth=1,
            transferred_bytes=64,
        )
    )
    engine._handle_abort(
        AbortEvent(
            request_id="r2",
            completed_block_ids=frozenset({"h3"}),
            prefix_depth=0,
            transferred_bytes=32,
            failed_block_ids=frozenset({"h4", "h5"}),
        )
    )
    records = {record["event"]: record for record in _ledger_records(ledger_path)}
    done = records["done"]
    assert done["request_id"] == "r1"
    assert done["blocks"] == 2
    assert done["completed"] == 1
    assert done["failed"] == 1
    assert done["bytes"] == 64
    assert done["result"] == "partial"
    assert done["duration_ms"] >= 0
    abort = records["abort"]
    assert abort["request_id"] == "r2"
    assert abort["completed"] == 1
    assert abort["failed"] == 2
    assert abort["bytes"] == 32
    assert abort["reason"] is None


def test_layer_ready_ledger_via_existing_subscription(tmp_path, monkeypatch):
    """层就绪账本：层事件既有订阅回调处写 layer_ready，带层号。"""
    ledger_path = tmp_path / "connector_ledger.jsonl"
    monkeypatch.setenv("KVFERRY_CONNECTOR_REQUEST_LEDGER", str(ledger_path))
    engine = _make_engine()
    engine.scheduler.layer_aggregator.register("r1", 0, 1)
    engine.scheduler.on_segment_assembled("r1", "h1", 0)
    records = _ledger_records(ledger_path)
    layer_ready = [record for record in records if record["event"] == "layer_ready"]
    assert layer_ready == [
        {
            "t_ms": layer_ready[0]["t_ms"],
            "event": "layer_ready",
            "request_id": "r1",
            "layer_no": 0,
        }
    ]


class _SegmentScheduler:
    """记录段登记、入队与段完成事件的假调度器（D264、D265、D266）。"""

    def __init__(self) -> None:
        self.reservations: list[tuple[str, tuple, int]] = []
        self.enqueued: list[tuple[str, list, str]] = []
        self.segment_events: list = []

    def reserve_segments(self, request_id, segments, block_bytes):
        self.reservations.append((request_id, tuple(segments), block_bytes))
        return SimpleNamespace(state="held")

    def enqueue(self, request_id, blocks, node):
        self.enqueued.append((request_id, list(blocks), node))

    def tick(self) -> None:
        pass

    def on_segment_done(self, event) -> None:
        self.segment_events.append(event)


def test_register_segments_fetches_only_retrieve_and_emits_segment_done(caplog):
    """段登记只取回取回段，重算段不进传输；段内块齐后发段完成事件（D266）。"""
    caplog.set_level(logging.INFO, logger="kvferry_connector.transfer")
    looked_up: list[str] = []

    def lookup(hashes):
        looked_up.extend(hashes)
        return [
            SimpleNamespace(
                found=True,
                block_bytes=BLOCK_BYTES,
                segment_offset=0,
                segment_path="",
                source_crc=None,
            )
            for _ in hashes
        ]

    engine = _make_engine(num_layers=1)
    engine._lookup = SimpleNamespace(lookup=lookup)
    sched = _SegmentScheduler()
    engine._scheduler = sched
    hashes = [f"h{i}" for i in range(8)]
    binding = SimpleNamespace(
        request_id="r",
        start_block=0,
        matched_blocks=8,
        block_hashes=hashes,
        block_deadlines=[1000] * 8,
        block_nodes=["nodeA"] * 8,
        source_node="nodeA",
        deadline_ms=1000,
        segments=[
            {"start_block": 0, "block_count": 2, "action": "retrieve", "deadline_ms": 900},
            {"start_block": 2, "block_count": 2, "action": "recompute"},
            {"start_block": 4, "block_count": 2, "action": "retrieve", "deadline_ms": 1200},
        ],
    )
    engine.register(binding)
    assert looked_up == ["h0", "h1", "h4", "h5"]
    sent = [block_id for _, blocks, _ in sched.enqueued for block_id, _, _ in blocks]
    assert sent == ["h0", "h1", "h4", "h5"]
    assert sched.reservations[0][1] == (binding.segments[0], binding.segments[2])

    engine._note_segment_block("h0", True, BLOCK_BYTES)
    engine._note_segment_block("h1", True, BLOCK_BYTES)
    assert len(sched.segment_events) == 1
    first = sched.segment_events[0]
    assert first.start_block == 0
    assert first.completed_blocks == frozenset({0, 1})
    assert first.result == "ok"
    assert first.transferred_bytes == 2 * BLOCK_BYTES

    engine._note_segment_block("h4", True, BLOCK_BYTES)
    engine._note_segment_block("h5", False)
    second = sched.segment_events[1]
    assert second.start_block == 4
    assert second.completed_blocks == frozenset({4})
    assert second.failed_blocks == frozenset({5})
    assert second.result == "partial"
    assert second.reason == "transfer_failed"
    segment_logs = [
        record.getMessage()
        for record in caplog.records
        if "kvferry transfer segment" in record.getMessage()
    ]
    assert len(segment_logs) == 2
    assert "start_block=0" in segment_logs[0]
    assert "action=retrieve" in segment_logs[0]
    assert "result=ok" in segment_logs[0]
    assert "start_block=4" in segment_logs[1]
    assert "failed=1" in segment_logs[1]
    assert "result=partial" in segment_logs[1]


def test_register_segments_refetches_missing_blocks_via_datapath():
    """跨机段块本机无段时经数据面回源再登记（D303）：回源成功后重新查询命中，
    登记与帧面走既有通路；回源后仍 miss 或无回源能力按既有口径拒绝。"""
    looked_up: list[list[str]] = []

    def lookup(hashes):
        looked_up.append(list(hashes))
        if len(looked_up) == 1:
            # 首查：h1 本机无段（sink 下沉远端，本机 miss）。
            return [
                SimpleNamespace(
                    found=index == 0,
                    block_bytes=0,
                    segment_offset=0,
                    segment_path="",
                    source_crc=None,
                )
                for index, _ in enumerate(hashes)
            ]
        # 回源后重查：全部命中，偏移按序回填。
        return [
            SimpleNamespace(
                found=True,
                block_bytes=BLOCK_BYTES,
                segment_offset=index,
                segment_path="",
                source_crc=None,
            )
            for index, _ in enumerate(hashes)
        ]

    refetched: list[list[str]] = []

    class _DataPath:
        def refetch_all(self, hashes):
            refetched.append(list(hashes))
            return True

    engine = _make_engine(num_layers=1)
    engine._lookup = SimpleNamespace(lookup=lookup)
    engine._datapath = _DataPath()
    sched = _SegmentScheduler()
    engine._scheduler = sched
    hashes = ["h0", "h1"]
    binding = SimpleNamespace(
        request_id="r",
        start_block=0,
        matched_blocks=2,
        block_hashes=hashes,
        block_deadlines=[1000] * 2,
        block_nodes=["nodeA"] * 2,
        source_node="nodeA",
        deadline_ms=1000,
        segments=[
            {"start_block": 0, "block_count": 2, "action": "retrieve", "deadline_ms": 900},
        ],
    )
    engine.register(binding)
    # 只回源首查 miss 的块（h1），本机有段的 h0 不回源。
    assert refetched == [["h1"]]
    assert len(looked_up) == 2
    assert engine._offsets["h0"] == 0
    assert engine._offsets["h1"] == 1


def test_register_segments_refetch_still_missed_fails():
    """回源后仍 miss（远端也无块）按既有登记失败口径拒绝（D303）。"""

    def lookup(hashes):
        return [
            SimpleNamespace(
                found=False,
                block_bytes=0,
                segment_offset=0,
                segment_path="",
                source_crc=None,
            )
            for _ in hashes
        ]

    class _DataPath:
        def refetch_all(self, hashes):
            return True

    engine = _make_engine(num_layers=1)
    engine._lookup = SimpleNamespace(lookup=lookup)
    engine._datapath = _DataPath()
    engine._scheduler = _SegmentScheduler()
    binding = SimpleNamespace(
        request_id="r",
        start_block=0,
        matched_blocks=1,
        block_hashes=["h0"],
        block_deadlines=[1000],
        block_nodes=["nodeA"],
        source_node="nodeA",
        deadline_ms=1000,
        segments=[
            {"start_block": 0, "block_count": 1, "action": "retrieve", "deadline_ms": 900},
        ],
    )
    with pytest.raises(RuntimeError, match="not found on storage"):
        engine.register(binding)


def test_register_segments_refetch_shifts_segment_deadlines():
    """回源耗时补偿进段期限（D303）：回源成功后入队块的期限按实测回源
    耗时平移，避免回源先吃掉期限预算导致装配被期限撤读。"""

    def lookup(hashes):
        looked_up.append(list(hashes))
        if len(looked_up) == 1:
            return [
                SimpleNamespace(
                    found=False,
                    block_bytes=0,
                    segment_offset=0,
                    segment_path="",
                    source_crc=None,
                )
                for _ in hashes
            ]
        return [
            SimpleNamespace(
                found=True,
                block_bytes=BLOCK_BYTES,
                segment_offset=index,
                segment_path="",
                source_crc=None,
            )
            for index, _ in enumerate(hashes)
        ]

    looked_up: list[list[str]] = []

    class _DataPath:
        def refetch_all(self, hashes):
            # 制造至少 5ms 的实测回源耗时，保证平移量大于零。
            time.sleep(0.005)
            return True

    engine = _make_engine(num_layers=1)
    engine._lookup = SimpleNamespace(lookup=lookup)
    engine._datapath = _DataPath()
    sched = _SegmentScheduler()
    engine._scheduler = sched
    binding = SimpleNamespace(
        request_id="r",
        start_block=0,
        matched_blocks=1,
        block_hashes=["h0"],
        block_deadlines=[1000],
        block_nodes=["nodeA"],
        source_node="nodeA",
        deadline_ms=1000,
        segments=[
            {"start_block": 0, "block_count": 1, "action": "retrieve", "deadline_ms": 900},
        ],
    )
    engine.register(binding)
    assert sched.enqueued, "回源成功后应正常入队"
    enqueued_blocks = sched.enqueued[0][1]
    assert enqueued_blocks, "入队块非空"
    enqueued_deadlines = [item[2] if len(item) > 2 else item[-1] for item in enqueued_blocks]
    # 平移后的期限应超过原段期限 900（回源耗时至少 5ms）。
    assert all(deadline > 900 for deadline in enqueued_deadlines), enqueued_deadlines
    reserved_segments = sched.reservations[0][1]
    reserved_deadline = reserved_segments[0]["deadline_ms"]
    assert reserved_deadline > 900
    """未注入数据面回源时本机无段块按既有登记失败口径拒绝（D303 现行为保护）。"""

    def lookup(hashes):
        return [
            SimpleNamespace(
                found=False,
                block_bytes=0,
                segment_offset=0,
                segment_path="",
                source_crc=None,
            )
            for _ in hashes
        ]

    engine = _make_engine(num_layers=1)
    engine._lookup = SimpleNamespace(lookup=lookup)
    engine._scheduler = _SegmentScheduler()
    binding = SimpleNamespace(
        request_id="r",
        start_block=0,
        matched_blocks=1,
        block_hashes=["h0"],
        block_deadlines=[1000],
        block_nodes=["nodeA"],
        source_node="nodeA",
        deadline_ms=1000,
        segments=[
            {"start_block": 0, "block_count": 1, "action": "retrieve", "deadline_ms": 900},
        ],
    )
    with pytest.raises(RuntimeError, match="not found on storage"):
        engine.register(binding)


def test_register_segments_pairs_scheduler_reservation_and_release():
    """段模式在主路径走通：只预留取回段，段完成经 on_segment_done 释放（D265、D266）。"""
    engine = _make_engine(num_layers=1)
    engine._lookup = SimpleNamespace(
        lookup=lambda hashes: [
            SimpleNamespace(
                found=True,
                block_bytes=0,
                segment_offset=0,
                segment_path="",
                source_crc=None,
            )
            for _ in hashes
        ]
    )
    hashes = [f"s{i}" for i in range(6)]
    now = int(time.monotonic() * 1000)
    binding = SimpleNamespace(
        request_id="r",
        start_block=0,
        matched_blocks=4,
        block_hashes=hashes,
        block_deadlines=[now + 1000] * 6,
        block_nodes=["nodeA"] * 6,
        source_node="nodeA",
        deadline_ms=now + 1000,
        segments=[
            {
                "start_block": 0,
                "block_count": 2,
                "action": "retrieve",
                "deadline_ms": now + 900,
            },
            {"start_block": 2, "block_count": 2, "action": "recompute"},
            {
                "start_block": 4,
                "block_count": 2,
                "action": "retrieve",
                "deadline_ms": now + 1200,
            },
        ],
    )

    engine.scheduler._send_request = lambda batch: None  # 发送由段完成手动驱动
    engine.register(binding)

    reservation = engine.scheduler.reservation_of("r")
    assert reservation is not None
    assert [(seg.start_block, seg.block_count) for seg in reservation.segments] == [
        (0, 2),
        (4, 2),
    ]
    assert reservation.deadline_ms == now + 900

    for block_id in ("s0", "s1", "s4", "s5"):
        engine._note_segment_block(block_id, True, BLOCK_BYTES)

    released = engine.scheduler.reservation_of("r")
    assert released is not None
    assert released.segments == ()
    assert released.reserved_bytes == 0
    assert released.state == "released"


class _RecordingAssembly:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict]] = []

    def complete_assembly(self, request_id: str, block_id: str, **kwargs) -> bool:
        self.calls.append((request_id, block_id, kwargs))
        return True


def test_assembly_receipt_passes_segments_once_all_blocks_terminal():
    """真实完成路径接段装配（D267）：全部取回块终态后按段核账，未齐时走单块。"""
    engine = _make_engine(num_layers=1)
    recorder = _RecordingAssembly()
    engine._assembly = recorder
    engine._table.register("r", "h0", 0, "nodeA")
    engine._table.register("r", "h1", 1, "nodeA")
    engine._request_plans["r"] = _RequestAssemblyPlan(
        segments=(
            {
                "start_block": 0,
                "block_count": 2,
                "action": "retrieve",
                "deadline_ms": 900,
                "bitmap_version": 4,
            },
        ),
        bitmap=b"\x03",
        bitmap_blocks=2,
        bitmap_version=4,
    )
    engine._request_seqs["r"] = {0: "h0", 1: "h1"}

    engine._table.transition("r", "h0", BlockState.INFLIGHT)
    engine._table.transition("r", "h0", BlockState.RECEIVED)
    assert engine.complete_assembly_receipt("r", "h0") is True
    # 还有取回块在途：先按单块既有口径推进，不带段参数。
    assert recorder.calls[-1][2] == {}

    engine._table.transition("r", "h1", BlockState.INFLIGHT)
    engine._table.transition("r", "h1", BlockState.RECEIVED)
    assert engine.complete_assembly_receipt("r", "h1") is True
    kwargs = recorder.calls[-1][2]
    assert kwargs["assembled_blocks"] == {0, 1}
    assert kwargs["block_number"] == 1
    assert kwargs["bitmap"] == b"\x03"
    assert kwargs["bitmap_blocks"] == 2
    assert kwargs["bitmap_version"] == 4
    assert kwargs["segments"][0]["start_block"] == 0


def test_assembly_receipt_without_segment_plan_keeps_native_call():
    engine = _make_engine(num_layers=1)
    recorder = _RecordingAssembly()
    engine._assembly = recorder
    assert engine.complete_assembly_receipt("r", "h0") is True
    assert recorder.calls == [("r", "h0", {})]


# --------------------------------------------------------------- 分片布局（D312）

# 一个布局两片：本实例持 (0, 0, 0) 分片，另一片 (0, 0, 1) 由同布局的另一秩持有。
SHARD_SCOPE = BlockKeyScope(
    "0123456789abcdef", (0, 0, 0), ((0, 0, 0), (0, 0, 1))
)


class _ShardScheduler:
    """记录分片入队、段预留与段完成事件的假调度器。"""

    def __init__(self) -> None:
        self.enqueued: list[tuple[str, list, str]] = []
        self.reservations: list[tuple[str, tuple, int]] = []
        self.segment_events: list = []

    def enqueue(self, request_id, blocks, node):
        self.enqueued.append((request_id, list(blocks), node))

    def tick(self) -> None:
        pass

    def reserve_segments(self, request_id, segments, block_bytes):
        self.reservations.append((request_id, tuple(segments), block_bytes))
        return SimpleNamespace(state="held")

    def on_segment_done(self, event) -> None:
        self.segment_events.append(event)


def _make_shard_engine(num_layers: int = 1) -> TransferEngine:
    engine = TransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr="127.0.0.1:9101",
        lookup=SimpleNamespace(lookup=lambda hashes: []),
        cfg=TransferConfig(recv_buffer_mib=1),
        block_bytes=BLOCK_BYTES,
        num_layers=num_layers,
        scope=SHARD_SCOPE,
    )
    _engines.append(engine)
    return engine


def _shard_result(block_hash, offsets, found=(True, True)) -> LookupResult:
    shards = tuple(
        ShardLookup(
            shard_id=shard,
            found=is_found,
            segment_offset=offset,
            block_bytes=BLOCK_BYTES,
        )
        for shard, offset, is_found in zip(
            SHARD_SCOPE.shard_set, offsets, found, strict=True
        )
    )
    return LookupResult(
        block_hash=block_hash,
        found=all(found),
        segment_offset=offsets[0],
        block_bytes=BLOCK_BYTES,
        shards=shards,
    )


def _shard_binding(**overrides) -> SimpleNamespace:
    fields = {
        "request_id": "r1",
        "start_block": 0,
        "matched_blocks": 2,
        "block_hashes": ("h0", "h1"),
        "block_deadlines": [1000, 1000],
        "block_nodes": ["nodeA", "nodeA"],
        "block_shard_nodes": [("nodeA", "nodeB"), ("nodeA", "nodeB")],
        "source_node": "nodeA",
        "deadline_ms": 1000,
    }
    fields.update(overrides)
    return SimpleNamespace(**fields)


def _register_shards(engine, binding, results) -> _ShardScheduler:
    engine._scheduler = _ShardScheduler()
    engine._registrar = lambda item: None
    engine._lookup = SimpleNamespace(
        lookup=lambda hashes: [results[hash_] for hash_ in hashes]
    )
    engine.register(binding)
    return engine._scheduler


def test_register_expands_each_block_into_layout_shards():
    """一个逻辑块展开成全部分片块登记（D312）：偏移逐片记，入队序号取
    逻辑块号乘分片数加分片下标，来源节点逐片取。"""
    engine = _make_shard_engine()
    sched = _register_shards(
        engine,
        _shard_binding(),
        {
            "h0": _shard_result("h0", (100, 5096)),
            "h1": _shard_result("h1", (9192, 14188)),
        },
    )

    assert engine._offsets == {
        "h0#0": 100,
        "h0#1": 5096,
        "h1#0": 9192,
        "h1#1": 14188,
    }
    assert sched.enqueued == [
        ("r1", [("h0#0", 0, 1000), ("h1#0", 2, 1000)], "nodeA"),
        ("r1", [("h0#1", 1, 1000), ("h1#1", 3, 1000)], "nodeB"),
    ]


def test_register_rejects_block_when_one_shard_is_missing():
    """删掉一片即整块拒绝登记（D312）：不按已命中分片放行部分字节。"""
    engine = _make_shard_engine()

    with pytest.raises(RuntimeError, match="not found"):
        _register_shards(
            engine,
            _shard_binding(),
            {
                "h0": _shard_result("h0", (0, 0), found=(True, False)),
                "h1": _shard_result("h1", (4096, 8192)),
            },
        )


def test_done_event_requires_every_shard_and_counts_logical_prefix():
    """终态事件回到逻辑块口径（D61）：全分片完成才算完成，前缀按逻辑块计。"""
    engine = _make_shard_engine()
    _register_shards(
        engine,
        _shard_binding(),
        {
            "h0": _shard_result("h0", (0, 4096)),
            "h1": _shard_result("h1", (8192, 12288)),
        },
    )

    partial = RequestDoneEvent(
        request_id="r1",
        completed_block_ids=frozenset({"h0#0", "h1#0", "h1#1"}),
        failed_block_ids=frozenset(),
        prefix_depth=0,
        transferred_bytes=0,
    )
    translated = engine._translate_event(partial)
    # h0 只剩一片未完成：不算完成，前缀停在 0。
    assert translated.completed_block_ids == frozenset({"h1"})
    assert translated.prefix_depth == 0

    full = engine._translate_event(
        replace(
            partial,
            completed_block_ids=frozenset(
                {"h0#0", "h0#1", "h1#0", "h1#1"}
            ),
        )
    )
    assert full.completed_block_ids == frozenset({"h0", "h1"})
    assert full.prefix_depth == 2

    broken = engine._translate_event(
        replace(
            partial,
            completed_block_ids=frozenset({"h0#0"}),
            failed_block_ids=frozenset({"h0#1"}),
        )
    )
    assert broken.completed_block_ids == frozenset()
    assert broken.failed_block_ids == frozenset({"h0"})


def test_flush_sends_each_shard_to_its_own_node(monkeypatch):
    """分片可落不同存储节点（D312）：帧按分片发往各自节点，段偏移取该片
    偏移，帧块 id 只放块哈希段。"""
    pairs: list[tuple[object, Frame]] = []
    monkeypatch.setattr(
        transfer_mod, "send_frame", lambda sock, frame: pairs.append((sock, frame))
    )
    engine = _make_shard_engine()
    socks = {"nodeA": object(), "nodeB": object()}
    engine._connection_for = lambda node: socks[node]
    engine._offsets.update({"h0#0": 100, "h0#1": 5096})
    engine._shard_nodes.update({"h0#0": "nodeA", "h0#1": "nodeB"})

    engine._send_request(
        [SimpleNamespace(block_id="h0#0"), SimpleNamespace(block_id="h0#1")]
    )
    engine.flush_sends()

    assert [
        (sock is socks["nodeA"], frame.block_id, frame.segment_offset)
        for sock, frame in pairs
    ] == [(True, "h0", 100), (False, "h0", 5096)]


def test_flush_fails_only_shards_of_unreachable_node(monkeypatch):
    """某节点连不上只失败该节点上的分片（D312），其余分片照常发出。"""
    pairs: list[tuple[object, Frame]] = []
    monkeypatch.setattr(
        transfer_mod, "send_frame", lambda sock, frame: pairs.append((sock, frame))
    )
    engine = _make_shard_engine()
    failed: list[tuple[str, str]] = []
    engine._scheduler = SimpleNamespace(
        on_block_failed=lambda block_id, reason: failed.append((block_id, reason)),
        tick=lambda: None,
    )
    socks = {"nodeA": object(), "nodeB": None}
    engine._connection_for = lambda node: socks[node]
    engine._offsets.update({"h0#0": 0, "h0#1": 4096})
    engine._shard_nodes.update({"h0#0": "nodeA", "h0#1": "nodeB"})

    engine._send_request(
        [SimpleNamespace(block_id="h0#0"), SimpleNamespace(block_id="h0#1")]
    )
    engine.flush_sends()

    assert [frame.block_id for _, frame in pairs] == ["h0"]
    assert failed == [("h0#1", "connect_failed")]


def test_received_offsets_read_per_shard_and_own_slot():
    """逐分片槽偏移与自身分片偏移分开读（D312）：worker 只取自己那片。"""
    engine = _make_shard_engine()
    engine._received["h0#0"] = ("r1", 4096)
    engine._received["h0#1"] = ("r1", 8192)

    assert engine.received_offsets("h0") == (4096, 8192)
    assert engine.received_offset("h0") == 4096

    engine._received.pop("h0#1")
    assert engine.received_offsets("h0") == (4096, -1)


def test_state_waits_for_every_shard():
    """逻辑块状态按全部分片判（D312）：缺一片为 pending，全收才 done。"""
    engine = _make_shard_engine()
    engine._table.register("r1", "h0#0", 0, "nodeA")
    engine._table.register("r1", "h0#1", 1, "nodeA")

    engine._table.transition("r1", "h0#0", BlockState.INFLIGHT)
    engine._table.transition("r1", "h0#0", BlockState.RECEIVED)
    assert engine.state("r1", "h0") == "pending"

    engine._table.transition("r1", "h0#1", BlockState.INFLIGHT)
    engine._table.transition("r1", "h0#1", BlockState.RECEIVED)
    assert engine.state("r1", "h0") == "done"


def test_segment_reservation_and_done_count_every_shard():
    """段预留字节按分片累计（D312），段内逻辑块全分片终态才发段完成事件。"""
    engine = _make_shard_engine()
    sched = _register_shards(
        engine,
        _shard_binding(
            matched_blocks=1,
            block_hashes=("h0",),
            block_deadlines=[1000],
            block_nodes=["nodeA"],
            block_shard_nodes=[("nodeA", "nodeB")],
            segments=[
                {
                    "start_block": 0,
                    "block_count": 1,
                    "action": "retrieve",
                    "deadline_ms": 900,
                }
            ],
        ),
        {"h0": _shard_result("h0", (0, 4096))},
    )

    assert sched.reservations[0][2] == 2 * BLOCK_BYTES

    engine._note_segment_block("h0#0", True, BLOCK_BYTES)
    assert sched.segment_events == []

    engine._note_segment_block("h0#1", True, BLOCK_BYTES)
    assert len(sched.segment_events) == 1
    event = sched.segment_events[0]
    assert event.completed_blocks == frozenset({0})
    assert event.transferred_bytes == 2 * BLOCK_BYTES


def test_segment_done_fails_block_on_first_failed_shard():
    """任一分片失败立即把整块记失败（D312）：同块其余分片不再等待。"""
    engine = _make_shard_engine()
    sched = _register_shards(
        engine,
        _shard_binding(
            matched_blocks=1,
            block_hashes=("h0",),
            block_deadlines=[1000],
            block_nodes=["nodeA"],
            block_shard_nodes=[("nodeA", "nodeA")],
            segments=[
                {
                    "start_block": 0,
                    "block_count": 1,
                    "action": "retrieve",
                    "deadline_ms": 900,
                }
            ],
        ),
        {"h0": _shard_result("h0", (0, 4096))},
    )

    engine._note_segment_block("h0#1", False)

    assert len(sched.segment_events) == 1
    event = sched.segment_events[0]
    assert event.failed_blocks == frozenset({0})
    assert event.completed_blocks == frozenset()
    assert event.reason == "transfer_failed"
