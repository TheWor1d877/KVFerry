"""接收端装配：数据帧收进 pinned 槽、校验、拷入 HBM 并回结束确认。

对应 D56/D58 与 8.1 的「数据帧与缓冲」。只处理数据帧，不做调度与撤读；日志里
块状态前后值固定为 inflight→completed/failed，真实迁移由上层用 BlockTable 驱动。

完成事件分两级（D56）：数据面完成在数据帧收满校验通过、回 ok 之后；装配完成在
worker 把槽内数据拷进 HBM 之后。单进程同步拷贝两级同时发生，只发装配完成一级；
跨进程异步拷贝时以 defer_slot_release 打开两段式，装配完成由 worker 侧的拷贝
回调调用 complete_assembly 触发，槽在那一刻才回池（R48/D64）。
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
    """块完成事件（D56）。时刻取传输引擎单调时钟毫秒。

    stage 取 data 表示数据面完成，assembled 表示 worker 已把数据拷进 HBM。
    两段式（D64）下 slot_index 携带数据落进的槽序号、nbytes 携带块字节，
    供接收端换算槽偏移并推进块状态；单段式两字段为缺省值。
    """

    block_id: str
    completed_at_ms: int
    stage: str = "assembled"
    slot_index: int | None = None
    nbytes: int = 0


class Assembly:
    """数据帧接收装配器。

    copy_to_hbm(slot_view, block_id, offset) 由上层注入，负责把槽里的字节拷进
    HBM 装配区；on_complete(event) 接收块完成事件。装配器自身不持有 GPU 或网络
    资源，槽池与 socket 都由调用方提供。

    defer_slot_release 为 True 时进入两段式：收满校验后只发数据面完成并保留槽
    占用，等 worker 侧拷贝完成后调用 complete_assembly 释放槽并发装配完成事件。
    """

    def __init__(
        self,
        pool: PinnedPool,
        copy_to_hbm: Callable[[memoryview, str, int], None],
        on_complete: Callable[[BlockCompleteEvent], None],
        *,
        on_data_complete: Callable[[BlockCompleteEvent], None] | None = None,
        on_assembly_complete: Callable[[BlockCompleteEvent], None] | None = None,
        defer_slot_release: bool = False,
        slot_provider: Callable[[str], object | None] | None = None,
    ) -> None:
        self._pool = pool
        self._copy_to_hbm = copy_to_hbm
        self._on_complete = on_complete
        self._on_data_complete = on_data_complete
        self._on_assembly_complete = on_assembly_complete
        self._defer_slot_release = defer_slot_release
        # 槽位来源（D63/D64）：调度侧出队时已向池 acquire 预占块槽并记账本，
        # 接收侧取数据帧时经此回调复用同一槽。不注入时退回池 acquire（测试与
        # 单段式装置口径）。同块双占会把有效槽数压到一半：出队占一半、接收再
        # 占一半，块数超过池半量时首批就 slot_unavailable。
        self._slot_provider = slot_provider
        # 槽所有权：注入预占槽来源时槽由调度侧账本持有并统一归还，装配中心
        # 任何路径都不释放（否则与调度侧 _release_block_resources 双释放，
        # 实测 slot already idle）；未注入时装配中心自取自还。
        self._owns_slot = slot_provider is None
        # 两段式下已收未装配的块到槽的映射，装配回执按块 id 释放（D64）。
        self._pending_slots: dict[str, object] = {}

    def set_slot_provider(self, provider: Callable[[str], object | None] | None) -> None:
        """装配中心与调度器装配顺序解耦时后置注入槽来源（D63/D64）。"""
        self._slot_provider = provider
        self._owns_slot = provider is None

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

        slot = (
            self._slot_provider(block_id)
            if self._slot_provider is not None
            else self._pool.acquire()
        )
        if slot is None:
            # 池满时数据帧已完整到达，读掉数据区丢弃，回 failed 后连接仍可继续；
            # 背压与等待由调度层负责。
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
            if self._owns_slot:
                self._pool.release(slot)
            self._send_ack(sock, block_id, RESULT_FAILED)
            self._log(request_id, block_id, source_node, got, "failed", "short")
            return False

        payload = slot.view[:length]
        if crc32c(payload) != crc:
            # 帧解码已校验的 CRC 在 recv_into 路径上要重新算一遍，不符即丢弃。
            if self._owns_slot:
                self._pool.release(slot)
            self._send_ack(sock, block_id, RESULT_FAILED)
            self._log(request_id, block_id, source_node, got, "failed", "crc_mismatch")
            return False

        if self._defer_slot_release:
            # 两段式：拷贝由 worker 从共享中转区完成；接收端只记已收并保留槽。
            self._pending_slots[block_id] = slot
            self._send_ack(sock, block_id, RESULT_OK)
            now_ms = time.monotonic_ns() // 1_000_000
            if self._on_data_complete is not None:
                self._on_data_complete(
                    BlockCompleteEvent(
                        block_id=block_id,
                        completed_at_ms=now_ms,
                        stage="data",
                        slot_index=slot.index,
                        nbytes=length,
                    )
                )
            self._log(request_id, block_id, source_node, length, "completed", "ok")
            return True

        self._copy_to_hbm(payload, block_id, offset)
        if self._owns_slot:
            self._pool.mark_copied(slot)
        self._send_ack(sock, block_id, RESULT_OK)
        event = BlockCompleteEvent(
            block_id=block_id,
            completed_at_ms=time.monotonic_ns() // 1_000_000,
        )
        self._on_complete(event)
        self._log(request_id, block_id, source_node, length, "completed", "ok")
        return True

    def complete_assembly(self, request_id: str, block_id: str) -> bool:
        """worker 侧拷贝完成后按请求与块调用：释放槽并发装配完成事件（D64）。

        账本键取块 id；已并入失败或重复回执的块不在此映射里，返回 False 由
        调用方按迟到事件忽略。
        """
        slot = self._pending_slots.pop(block_id, None)
        if slot is None:
            return False
        if self._owns_slot:
            self._pool.mark_copied(slot)  # type: ignore[arg-type]
        if self._on_assembly_complete is not None:
            self._on_assembly_complete(
                BlockCompleteEvent(
                    block_id=block_id,
                    completed_at_ms=time.monotonic_ns() // 1_000_000,
                    stage="assembled",
                )
            )
        return True

    def discard(self, request_id: str, block_id: str) -> bool:
        """失败或撤读路径释放已收块占用的槽（D64）。

        块并入失败集合后装配回执不会再到来，槽在登记映射里直接丢弃回池；
        不在映射里的块返回 False 由调用方按无槽占用忽略。
        """
        slot = self._pending_slots.pop(block_id, None)
        if slot is None:
            return False
        if self._owns_slot:
            self._pool.release(slot)  # type: ignore[arg-type]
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