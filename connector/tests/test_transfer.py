"""数据通道帧与连接测试，期望值与 Go 侧 frame_test.go、conn_test.go 对齐（D58）。"""

import socket
import struct

import pytest

from kvferry_connector.conn import recv_frame, send_frame
from kvferry_connector.frame import (
    FRAME_ACK,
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
    FrameTooLargeError,
    ShortFrameError,
    UnknownFrameTypeError,
    crc32c,
    decode_frame,
    encode,
)

DATA = b"block-bytes"
MAX_BLOCK_BYTES = 1 << 20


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


def test_data_frame_header_layout():
    buf = encode(
        Frame(type=FRAME_DATA, block_id="abc123", length=len(DATA), data=DATA)
    )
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
    from kvferry_connector.frame import _crc32c_pure

    import os

    for size in (0, 1, 7, 63, 64, 65, 255, 4096, 65536):
        data = os.urandom(size)
        assert crc32c(data) == _crc32c_pure(data)
    # 已知向量与 7MB 块字节量级再各核一次。
    assert crc32c(b"123456789") == _crc32c_pure(b"123456789")
    big = bytes(7340032)
    assert crc32c(big) == _crc32c_pure(big)


def test_tampered_data_fails_crc():
    buf = bytearray(encode(Frame(type=FRAME_DATA, block_id="aa", length=len(DATA), data=DATA)))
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