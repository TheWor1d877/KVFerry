"""数据通道连接，与 Go 侧 storage/internal/transfer/conn.go 对应（D58）。

只做连接建立、整帧收发与错误分类，不做业务逻辑；块状态、期限与撤读由调度层
负责。decode 步时间的 stats 聚合点（StepStatsHub）也在本模块：vllm 侧
get_kv_connector_stats 的接线转发经此进回路窗口，回路口径见 control.py。
"""

from __future__ import annotations

import logging
import socket
from collections.abc import Callable

from .control import ControlLoop
from .frame import (
    FRAME_DATA,
    FRAME_HEADER_SIZE,
    Frame,
    FrameTooLargeError,
    _parse_header,
    decode_frame,
    encode,
    encode_auth,
)

logger = logging.getLogger(__name__)

# 默认连接与读超时。不设超时，对端不回帧时 recv 会永久阻塞，取回线程跟着挂住。
DEFAULT_TIMEOUT_S = 10.0


def connect(
    addr: str | tuple[str, int],
    timeout_s: float = DEFAULT_TIMEOUT_S,
    *,
    path: str | None = None,
) -> socket.socket:
    """连接数据通道。addr 取 host:port 字符串或 (host, port) 元组。

    path 非空时记录一条带 path 字段的通道建立日志，取值来自装配期路径选择（D60）。
    """
    host, port = _split_addr(addr)
    sock = socket.create_connection((host, port), timeout=timeout_s)
    sock.settimeout(timeout_s)
    # 层段请求帧与 ACK 都是小帧，Nagle 会把小帧压到前一段数据被确认后，
    # 逐段流水多出一次 RTT 级等待（D58 单连接顺序流水口径）。
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    if path is not None:
        logger.info("data channel connected: path=%s addr=%s:%d", path, host, port)
    return sock


def _split_addr(addr: str | tuple[str, int]) -> tuple[str, int]:
    if isinstance(addr, str):
        host, sep, port = addr.rpartition(":")
        if not sep or not host or not port:
            raise ValueError(f"address {addr!r} must be host:port")
        return host, int(port)
    host, port = addr
    return str(host), int(port)


def send_auth(sock: socket.socket, token: str) -> None:
    """发送数据通道鉴权首帧（D316）：连接建立后、任何 88 字节业务帧之前。

    编码失败或写出失败抛 ConnectionError，调用方关闭连接按建立失败处理。
    """
    try:
        payload = encode_auth(token)
    except Exception as exc:
        raise ConnectionError(f"encode auth frame: {exc}") from exc
    try:
        sock.sendall(payload)
    except OSError as exc:
        raise ConnectionError(f"send auth frame: {exc}") from exc


def send_frame(sock: socket.socket, frame: Frame) -> None:
    """编码并整帧写出。socket 断开时抛 ConnectionError。"""
    payload = encode(frame)
    try:
        sock.sendall(payload)
    except OSError as exc:
        raise ConnectionError(f"send frame: {exc}") from exc


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    chunks: list[bytes] = []
    got = 0
    while got < size:
        try:
            chunk = sock.recv(size - got)
        except OSError as exc:
            raise ConnectionError(f"recv frame: {exc}") from exc
        if not chunk:
            raise ConnectionError(f"connection closed after {got} of {size} bytes")
        chunks.append(chunk)
        got += len(chunk)
    return b"".join(chunks)


def recv_frame(sock: socket.socket, max_block_bytes: int) -> Frame:
    """读满定长头，按帧类型读数据区，再整帧解码。断线抛 ConnectionError。

    只有数据帧按头长度读载荷（对齐 Go 侧 conn.go readLoop 口径）：请求帧可
    声明块内范围长度（层段传输，D146）但不带数据，确认帧长度恒为零。
    """
    head = _recv_exact(sock, FRAME_HEADER_SIZE)
    frame_type, _result, _block_id, _offset, length, _crc = _parse_header(head)
    if length > max_block_bytes:
        raise FrameTooLargeError(f"frame length {length} exceeds max {max_block_bytes}")
    body = _recv_exact(sock, length) if frame_type == FRAME_DATA and length else b""
    return decode_frame(head + body, max_block_bytes)


class StepStatsHub:
    """get_kv_connector_stats 的 connector 侧聚合点（10.1 引擎内接线项）。

    vllm 适配器（upstream.py）实现 get_kv_connector_stats 时经本聚合点
    转发：每步读一次注入的步时间测量喂进回路窗口，读数包装进
    KVFerryConnectorStats 透传返回调用方。装配在适配器构造期注入本
    聚合点，worker 角色实例不装配，get_kv_connector_stats 返回 None。
    测量接口可注入：生产接线接引擎 decode 计时（与 request decode
    time 同口径，10.1 decode 步时间挂点），测试桩注入可控序列
    （10.3 注入装置）；单位秒，与基线表值同口径（D94）。
    """

    def __init__(
        self,
        loop: ControlLoop,
        measure: Callable[[], float | None],
    ) -> None:
        self._loop = loop
        self._measure = measure

    def collect(self) -> float | None:
        """读一次步时间测量：非 None 喂进回路窗口，读数透传给调用方。"""
        step_time_s = self._measure()
        if step_time_s is not None:
            self._loop.record_step(step_time_s)
        return step_time_s
