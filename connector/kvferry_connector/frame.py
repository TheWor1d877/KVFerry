"""数据通道帧编解码，与 Go 侧 storage/internal/transfer/frame.go 逐字节一致（D58）。"""

from __future__ import annotations

import logging
import os
import struct
from collections.abc import Callable
from dataclasses import dataclass

logger = logging.getLogger(__name__)

# 三种帧共用的定长头长度，布局见 frame_header 注释。
FRAME_HEADER_SIZE = 88
# 魔数取 ASCII "KVF1"，大端序写入头前四字节。
MAGIC = 0x4B564631
# 帧类型取值，88 字节头里 frame_type 只取请求、数据、确认三值。
FRAME_REQUEST = 1
FRAME_DATA = 2
FRAME_ACK = 3
# FrameAuth 是连接建立后的鉴权帧类型（D316）：独立 8 字节头与魔数，不复用
# 88 字节数据帧头。
FRAME_AUTH = 4
# 鉴权帧魔数取 ASCII "KVFA"。
AUTH_MAGIC = 0x4B564641
# 鉴权帧定长头：魔数 4、类型 1、保留 1、token 长度 2。
AUTH_HEADER_SIZE = 8
# token 长度上限，与 Go 侧 AuthTokenMax 一致。
AUTH_TOKEN_MAX = 4096
# 确认帧结果取值，请求帧与数据帧固定 RESULT_NA。
RESULT_NA = 0
RESULT_OK = 1
RESULT_FAILED = 2
# 块 id 定长槽长度，不足右侧补 0x00。
BLOCK_ID_SIZE = 64

_FRAME_TYPES = (FRAME_REQUEST, FRAME_DATA, FRAME_ACK)
# > 大端：magic I、type B、result B、reserved H、block_id 64s、
# segment_offset q、length I、crc32c I，共 88 字节。
_HEADER = struct.Struct(">IBBH64sqiI")
# > 大端：magic I、type B、reserved B、token 长度 H，共 8 字节。
_AUTH_HEADER = struct.Struct(">IBBH")


class FrameError(Exception):
    """帧编解码错误基类，与 Go 侧哨兵错误一一对应。"""


class BadMagicError(FrameError):
    """魔数不符（Go ErrBadMagic）。"""


class UnknownFrameTypeError(FrameError):
    """未知帧类型（Go ErrUnknownFrameType）。"""


class FrameTooLargeError(FrameError):
    """长度超过块字节上限（Go ErrFrameTooLarge）。"""


class ShortFrameError(FrameError):
    """缓冲截断或长度与载荷不符（Go ErrShortFrame）。"""


class CRCMismatchError(FrameError):
    """数据帧 CRC32C 不符（Go ErrCRCMismatch）。"""


class BadBlockIDError(FrameError):
    """块 id 非法（Go ErrBadBlockID）。"""


def _build_crc32c_table() -> tuple[int, ...]:
    # 反射多项式 0x82F63B78，与 Go hash/crc32.Castagnoli 同一条。
    poly = 0x82F63B78
    table = []
    for i in range(256):
        crc = i
        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ poly
            else:
                crc >>= 1
        table.append(crc)
    return tuple(table)


_CRC32C_TABLE = _build_crc32c_table()


def _crc32c_pure(data: bytes) -> int:
    """纯 Python 查表实现 CRC32C，不依赖第三方包。"""
    crc = 0xFFFFFFFF
    for b in data:
        crc = (crc >> 8) ^ _CRC32C_TABLE[(crc ^ b) & 0xFF]
    return crc ^ 0xFFFFFFFF


# CRC32C 实现选择（KVFERRY_CONNECTOR_CRC_IMPL）：auto 优先 C 扩展、缺失时回退
# 纯 Python 并记 ERROR；extension 强制 C 扩展，缺失即报错不降级；pure 强制纯
# Python（自检与对照用）。纯 Python 实现在 256KB 帧上约 21ms（约 12MB/s），
# 一块 7MB 的数据面耗时从毫秒级涨到数百毫秒并把 GIL 拖住整条链路，生产装配
# 必须用 extension，缺扩展要在装配期暴露而不是运行期静默变慢。
CRC_IMPL_ENV = "KVFERRY_CONNECTOR_CRC_IMPL"
CRC_IMPL_AUTO = "auto"
CRC_IMPL_EXTENSION = "extension"
CRC_IMPL_PURE = "pure"
_CRC_IMPLS = (CRC_IMPL_AUTO, CRC_IMPL_EXTENSION, CRC_IMPL_PURE)


def resolve_crc32c(mode: str) -> tuple[Callable[[bytes], int], str]:
    """按模式解析 CRC32C 实现，返回 (实现函数, 实现名)（实现名取 extension 或 python）。"""
    chosen = (mode or CRC_IMPL_AUTO).strip().lower()
    if chosen not in _CRC_IMPLS:
        raise RuntimeError(
            f"{CRC_IMPL_ENV} 取值非法: {mode!r}，只取 {'、'.join(_CRC_IMPLS)}"
        )
    if chosen == CRC_IMPL_PURE:
        return _crc32c_pure, "python"
    try:
        from crc32c import crc32c as extension
    except ImportError as exc:
        if chosen == CRC_IMPL_EXTENSION:
            raise RuntimeError(
                f"{CRC_IMPL_ENV}={CRC_IMPL_EXTENSION} 要求 crc32c 扩展可用，"
                "当前环境导入失败；crc32c 已在 connector/pyproject.toml 声明，"
                "镜像装配须安装依赖，不接受静默降级"
            ) from exc
        logger.error(
            "kvferry connector crc extension missing reason=import_error "
            "impl=python result=degraded；纯 Python CRC32C 约 12MB/s，"
            "取回吞吐与 decode 步都会被拖慢，请安装 crc32c",
        )
        return _crc32c_pure, "python"
    return extension, "extension"


crc32c, _CRC_IMPL = resolve_crc32c(os.environ.get(CRC_IMPL_ENV, ""))


def crc_impl() -> str:
    """当前生效的 CRC32C 实现名，供装配期打点核对（extension 或 python）。"""
    return _CRC_IMPL


@dataclass
class Frame:
    """一条数据通道帧。数据帧带 data 现算 CRC；请求帧不带 data，length 可声明
    块内范围字节数（层段传输按偏移与长度定位层段，D146），为零表示整块的既有
    形态；确认帧不带 data 且 length 恒为零（D58）。"""

    type: int
    result: int = RESULT_NA
    block_id: str = ""
    segment_offset: int = 0
    length: int = 0
    crc32c: int = 0
    data: bytes = b""


def _encode_block_id(block_id: str) -> bytes:
    try:
        raw = block_id.encode("ascii")
    except UnicodeEncodeError as exc:
        raise BadBlockIDError(f"block id {block_id!r} is not ascii") from exc
    if len(raw) > BLOCK_ID_SIZE:
        raise BadBlockIDError(f"block id {len(raw)} bytes exceeds {BLOCK_ID_SIZE}")
    if any(b < 0x20 or b > 0x7E for b in raw):
        raise BadBlockIDError("block id contains non-printable byte")
    return raw + b"\x00" * (BLOCK_ID_SIZE - len(raw))


def _decode_block_id(raw: bytes) -> str:
    # 取到第一个 0x00 或满 64 字节；满槽无终止符只要全为可打印 ASCII 同样合法。
    end = raw.find(b"\x00")
    if end < 0:
        end = len(raw)
    text = raw[:end]
    if not 1 <= len(text) <= BLOCK_ID_SIZE:
        raise BadBlockIDError(f"block id length {len(text)} not in 1..{BLOCK_ID_SIZE}")
    if any(b < 0x20 or b > 0x7E for b in text):
        raise BadBlockIDError("block id contains non-printable byte")
    if raw[end:] != b"\x00" * (len(raw) - end):
        raise BadBlockIDError("non-zero padding after block id terminator")
    return text.decode("ascii")


def _parse_header(buf: bytes) -> tuple[int, int, str, int, int, int]:
    """解析定长头，返回 type、result、block_id、segment_offset、length、crc32c。"""
    if len(buf) < FRAME_HEADER_SIZE:
        raise ShortFrameError(f"{len(buf)} bytes, want at least {FRAME_HEADER_SIZE}")
    (
        magic,
        frame_type,
        result,
        _reserved,
        raw_id,
        segment_offset,
        length,
        crc,
    ) = _HEADER.unpack_from(buf, 0)
    if magic != MAGIC:
        raise BadMagicError(f"magic 0x{magic:08x}, want 0x{MAGIC:08x}")
    if frame_type not in _FRAME_TYPES:
        raise UnknownFrameTypeError(f"unknown frame type {frame_type}")
    return frame_type, result, _decode_block_id(raw_id), segment_offset, length, crc


def encode_auth(token: str) -> bytes:
    """把 token 编码为鉴权帧（D316）：8 字节头、token 字节与 token 的 CRC32C。

    token 为空或超过上限拒绝；字节布局与 Go 侧 transfer.EncodeAuth 一致。
    """
    if not token:
        raise FrameError("auth token is empty")
    raw = token.encode("utf-8")
    if len(raw) > AUTH_TOKEN_MAX:
        raise FrameTooLargeError(
            f"auth token {len(raw)} bytes exceeds {AUTH_TOKEN_MAX}"
        )
    head = _AUTH_HEADER.pack(AUTH_MAGIC, FRAME_AUTH, 0, len(raw))
    return head + raw + struct.pack(">I", crc32c(raw))


def encode(frame: Frame) -> bytes:
    """把帧编码为完整字节串。数据帧按 data 现算 CRC32C，其余帧长度与 CRC 为零。"""
    if frame.type not in _FRAME_TYPES:
        raise UnknownFrameTypeError(f"unknown frame type {frame.type}")
    raw_id = _encode_block_id(frame.block_id)

    if frame.type == FRAME_DATA:
        if frame.length != len(frame.data):
            raise FrameError(
                f"frame length {frame.length} differs from payload {len(frame.data)}"
            )
        body = bytes(frame.data)
        length = len(body)
        crc = crc32c(body)
    else:
        if frame.data:
            raise FrameError("non-data frame carries payload")
        if frame.type == FRAME_ACK and frame.length != 0:
            raise FrameError("ack frame carries length")
        body = b""
        length = frame.length
        crc = 0

    head = _HEADER.pack(
        MAGIC, frame.type, frame.result, 0, raw_id, frame.segment_offset, length, crc
    )
    return head + body


def decode_frame(buf: bytes, max_block_bytes: int) -> Frame:
    """解析完整帧字节串。长度超上限直接拒绝，数据帧实读不足按截断处理。"""
    frame_type, result, block_id, segment_offset, length, crc = _parse_header(buf)
    if frame_type != FRAME_DATA:
        # 请求帧可声明块内范围长度（层段传输），Decode 不读载荷；确认帧带长度
        # 在编码与解码两侧仍拒绝，与 Go 侧 frame.go Decode 同口径。
        if frame_type == FRAME_ACK and length != 0:
            raise ShortFrameError(f"ack frame declares length {length}")
        return Frame(
            type=frame_type,
            result=result,
            block_id=block_id,
            segment_offset=segment_offset,
            length=length,
        )

    if length > max_block_bytes:
        raise FrameTooLargeError(f"frame length {length} exceeds max {max_block_bytes}")
    available = len(buf) - FRAME_HEADER_SIZE
    if available < length:
        raise ShortFrameError(f"got {available} payload bytes, want {length}")
    body = buf[FRAME_HEADER_SIZE : FRAME_HEADER_SIZE + length]
    got = crc32c(body)
    if got != crc:
        raise CRCMismatchError(f"got 0x{got:08x}, want 0x{crc:08x}")
    return Frame(
        type=frame_type,
        result=result,
        block_id=block_id,
        segment_offset=segment_offset,
        length=length,
        crc32c=crc,
        data=bytes(body),
    )
