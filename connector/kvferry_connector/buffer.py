"""接收端 pinned 缓冲池（M4）。

槽数由总量除以块字节向下取整决定，槽在空闲、接收中、待拷贝之间迁移。本模块只
管内存分配与槽迁移，不做 CRC 校验与装配；装配由 assembly 模块驱动。分配器可
注入，默认用 bytearray，生产装配时由调用方换成 pinned 内存。
"""

from __future__ import annotations

import socket
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum


class SlotState(StrEnum):
    """槽状态。取稳定字符串，便于日志与跨模块比较。"""

    IDLE = "idle"
    RECEIVING = "receiving"
    READY_TO_COPY = "ready_to_copy"


@dataclass
class Slot:
    """一个接收槽。view 容量为块字节，filled 记本次已收字节数。"""

    index: int
    view: memoryview
    state: SlotState = SlotState.IDLE
    filled: int = 0


class PinnedPool:
    """固定槽数的接收缓冲池。

    分配器可注入：allocator(n) 返回容量不小于 n 的可写 memoryview。默认用
    bytearray，生产由调用方注入 pinned 内存（torch.pin_memory 或 cudaHostAlloc
    的 memoryview），默认路径不依赖 torch/CUDA。
    """

    def __init__(
        self,
        total_bytes: int,
        block_bytes: int,
        allocator: Callable[[int], memoryview] | None = None,
    ) -> None:
        if block_bytes <= 0:
            raise ValueError(f"block_bytes must be positive, got {block_bytes}")
        if total_bytes < block_bytes:
            # 连一个块都放不下就无法接收任何帧，启动即报错而不是带病运行。
            raise ValueError(
                f"total_bytes {total_bytes} is smaller than block_bytes {block_bytes}"
            )
        count = max(total_bytes // block_bytes, 1)
        self._block_bytes = block_bytes
        self._alloc = allocator or _default_allocator
        self._slots: list[Slot] = []
        for i in range(count):
            view = self._alloc(block_bytes)
            if not isinstance(view, memoryview):
                raise TypeError(f"allocator must return memoryview, got {type(view)!r}")
            if view.readonly:
                raise ValueError("allocator returned a read-only memoryview")
            if view.nbytes < block_bytes:
                raise ValueError(
                    f"allocator returned {view.nbytes} bytes, want at least {block_bytes}"
                )
            self._slots.append(Slot(i, view))
        self._free: deque[int] = deque(range(count))

    @property
    def slot_count(self) -> int:
        return len(self._slots)

    @property
    def block_bytes(self) -> int:
        return self._block_bytes

    @property
    def free_count(self) -> int:
        return len(self._free)

    def available(self) -> int:
        """返回空闲槽数，供调度层按槽数约束并发。

        只读查询，不改槽的三态语义；调度层取额度与空闲槽数的较小值。
        """
        return len(self._free)

    def acquire(self) -> Slot | None:
        """取一个空闲槽并置为接收中；没有空闲槽时返回 None。

        语义取非阻塞：取不到槽表示接收背压已满，调用方自行等待槽被拷走，池内
        不提供阻塞接口，避免接收线程在池里挂住。
        """
        if not self._free:
            return None
        slot = self._slots[self._free.popleft()]
        slot.state = SlotState.RECEIVING
        slot.filled = 0
        return slot

    def release(self, slot: Slot) -> None:
        """把槽丢弃回空闲，用于校验失败或半块等不进入装配的路径。"""
        self._release(slot)

    def mark_copied(self, slot: Slot) -> None:
        """装配拷贝完成后把槽置回空闲，槽重新可用。"""
        if slot.state != SlotState.READY_TO_COPY:
            raise ValueError(
                f"slot {slot.index} is {slot.state.value}, "
                f"want {SlotState.READY_TO_COPY.value}"
            )
        self._release(slot)

    def recv_into(self, slot: Slot, sock: socket.socket, length: int) -> int:
        """从 sock 读满 length 字节写进槽，返回实际读到的字节数。

        读满才把槽置为待拷贝；对端提前关闭时返回的字节数小于 length，调用方按
        半块处理。length 超过块字节属于协议越界，直接拒绝。
        """
        if length < 0 or length > self._block_bytes:
            raise ValueError(
                f"length {length} out of range for block_bytes {self._block_bytes}"
            )
        if slot.state != SlotState.RECEIVING:
            raise ValueError(
                f"slot {slot.index} is {slot.state.value}, "
                f"want {SlotState.RECEIVING.value}"
            )

        total = 0
        while total < length:
            got = sock.recv_into(slot.view[total:length], length - total)
            if got == 0:
                break
            total += got
        slot.filled = total
        if total == length:
            slot.state = SlotState.READY_TO_COPY
        return total

    def _release(self, slot: Slot) -> None:
        if slot.state == SlotState.IDLE:
            raise ValueError(f"slot {slot.index} is already idle")
        slot.state = SlotState.IDLE
        slot.filled = 0
        self._free.append(slot.index)


def _default_allocator(size: int) -> memoryview:
    # bytearray 在 CPython 下是普通可写堆内存，足够跑通接收与装配；
    # pinned 内存由生产装配时的注入分配器提供。
    return memoryview(bytearray(size))