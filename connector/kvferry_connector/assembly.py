"""接收端装配：数据帧收进 pinned 槽、校验、拷入 HBM 并回结束确认。

对应 D56/D58 与 8.1 的「数据帧与缓冲」。只处理数据帧，不做调度与撤读；日志里
块状态前后值固定为 inflight→completed/failed，真实迁移由上层用 BlockTable 驱动。
"""

from __future__ import annotations

import logging
import socket
import time
from collections.abc import Callable
from dataclasses import dataclass

from .buffer import PinnedPool
from .frame import (
    FRAME_ACK,
    FRAME_DATA,
    FRAME_HEADER_SIZE,
    RESULT_FAILED,
    RESULT_OK,
    Frame,
    FrameTooLargeError,
    _parse_header,
    crc32c,
    encode,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BlockCompleteEvent:
    """块完成事件（D56）。时刻取传输引擎单调时钟毫秒。"""

    block_id: str
    completed_at_ms: int


class Assembly:
    """数据帧接收装配器。

    copy_to_hbm(slot_view, block_id, offset) 由上层注入，负责把槽里的字节拷进
    HBM 装配区；on_complete(event) 接收块完成事件。装配器自身不持有 GPU 或网络
    资源，槽池与 socket 都由调用方提供。
    """

    def __init__(
        self,
        pool: PinnedPool,
        copy_to_hbm: Callable[[memoryview, str, int], None],
        on_complete: Callable[[BlockCompleteEvent], None],
    ) -> None:
        self._pool = pool
        self._copy_to_hbm = copy_to_hbm
        self._on_complete = on_complete

    def receive_data(
        self, sock: socket.socket, request_id: str, source_node: str
    ) -> bool:
        """接收并装配一条数据帧，成功返回 True，失败返回 False。

        越界长度无法安全丢弃未知大小的数据，关闭连接并抛 FrameTooLargeError；
        无空闲槽时数据帧已完整到达，读掉数据区丢弃后回 failed，连接仍可继续；
        半块与 CRC 不符读满后丢弃并回 failed。失败路径都不调用 copy_to_hbm，
        也不产生完成事件。
        """
        head = _recv_exact(sock, FRAME_HEADER_SIZE)
        frame_type, _result, block_id, offset, length, crc = _parse_header(head)
        if frame_type != FRAME_DATA:
            raise ValueError(f"expected data frame, got type {frame_type}")

        if length > self._pool.block_bytes:
            # 长度越界时无法安全丢弃未知大小的数据，关闭连接并停止解析，
            # 避免残留字节把下一帧解析错位。
            self._log(request_id, block_id, source_node, 0, "failed", "too_large")
            sock.close()
            raise FrameTooLargeError(
                f"frame length {length} exceeds block_bytes {self._pool.block_bytes}"
            )

        slot = self._pool.acquire()
        if slot is None:
            # 池满时数据帧已完整到达，读掉数据区丢弃，回 failed 后连接仍可继续；
            # 背压与等待由 M6 的调度层负责。
            if length:
                _recv_exact(sock, length)
            self._send_ack(sock, block_id, RESULT_FAILED)
            self._log(
                request_id,
                block_id,
                source_node,
                length,
                "failed",
                "slot_unavailable",
            )
            return False

        got = self._pool.recv_into(slot, sock, length)
        if got != length:
            # 半块：槽里字节不完整，丢弃槽，绝不拷进装配区。
            self._pool.release(slot)
            self._send_ack(sock, block_id, RESULT_FAILED)
            self._log(request_id, block_id, source_node, got, "failed", "short")
            return False

        payload = slot.view[:length]
        if crc32c(payload) != crc:
            # 帧解码已校验的 CRC 在 recv_into 路径上要重新算一遍，不符即丢弃。
            self._pool.release(slot)
            self._send_ack(sock, block_id, RESULT_FAILED)
            self._log(request_id, block_id, source_node, got, "failed", "crc_mismatch")
            return False

        self._copy_to_hbm(payload, block_id, offset)
        self._pool.mark_copied(slot)
        self._send_ack(sock, block_id, RESULT_OK)
        self._on_complete(
            BlockCompleteEvent(
                block_id=block_id,
                completed_at_ms=time.monotonic_ns() // 1_000_000,
            )
        )
        self._log(request_id, block_id, source_node, length, "completed", "ok")
        return True

    def _send_ack(self, sock: socket.socket, block_id: str, result: int) -> None:
        sock.sendall(encode(Frame(type=FRAME_ACK, result=result, block_id=block_id)))

    def _log(
        self,
        request_id: str,
        block_id: str,
        source_node: str,
        nbytes: int,
        state_to: str,
        result: str,
    ) -> None:
        log = logger.info if state_to == "completed" else logger.warning
        log(
            "assembly block request_id=%s block_id=%s source_node=%s "
            "state_from=%s state_to=%s bytes=%d result=%s",
            request_id,
            block_id,
            source_node,
            "inflight",
            state_to,
            nbytes,
            result,
        )


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    """读满 size 字节定长头，断线时抛 ConnectionError。"""
    chunks: list[bytes] = []
    got = 0
    while got < size:
        chunk = sock.recv(size - got)
        if not chunk:
            raise ConnectionError(f"connection closed after {got} of {size} bytes")
        chunks.append(chunk)
        got += len(chunk)
    return b"".join(chunks)