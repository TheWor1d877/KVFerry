"""接收端 pinned 缓冲池与共享中转区分配器（D63）。

槽数由总量除以块字节向下取整决定，槽在空闲、接收中、待拷贝之间迁移。本模块只
管内存分配与槽迁移，不做 CRC 校验与装配；装配由 assembly 模块驱动。分配器可
注入，默认用 bytearray，生产用 SharedPinnedAllocator 从共享 pinned 中转区切片。
"""

from __future__ import annotations

import ctypes
import ctypes.util
import logging
import socket
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from multiprocessing.shared_memory import SharedMemory

logger = logging.getLogger(__name__)

# cudaHostRegisterDefault：按默认语义注册页锁定内存。
_CUDA_HOST_REGISTER_DEFAULT = 0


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


class AttachedPinnedRegion:
    """worker 进程侧的中转区映射（R48）。

    view 是整块共享内存的只读视图；close 只释放本进程的注册与映射，共享对象
    由创建侧进程负责销毁。
    """

    def __init__(
        self,
        view: memoryview,
        region: SharedMemory,
        cudart: ctypes.CDLL | None,
        addr: int | None,
    ) -> None:
        self.view = view
        self._region = region
        self._cudart = cudart
        self._addr = addr

    def close(self) -> None:
        if self._addr is not None and self._cudart is not None:
            self._cudart.cudaHostUnregister(ctypes.c_void_p(self._addr))
            self._addr = None
        try:
            self.view.release()
        except (BufferError, ValueError):
            pass
        try:
            self._region.close()
        except BufferError:
            pass


class SharedPinnedAllocator:
    """共享 pinned 中转区分配器（D63）。

    创建侧 mmap 一块共享内存并注册为 pinned，allocate 按偏移把槽位切片给
    PinnedPool；worker 进程经 worker_attach 映射同一共享对象并各自注册，只读
    消费（R48）。CUDA 不可用或注册失败时按 pinned_fallback 退 pageable 内存
    （R52）并记录降级日志，关闭降级时直接抛错。
    """

    def __init__(self, total_bytes: int, *, pinned_fallback: bool = True) -> None:
        if total_bytes <= 0:
            raise ValueError(f"total_bytes must be positive, got {total_bytes}")
        self._total_bytes = total_bytes
        self._offset = 0
        self._region = _create_shared_region(total_bytes)
        self._cudart = _load_cudart()
        try:
            self._addr = _register_pinned(
                self._region.name, self._region.buf, self._cudart, pinned_fallback
            )
        except RuntimeError:
            self._region.close()
            self._region.unlink()
            raise

    @property
    def name(self) -> str:
        return self._region.name

    def allocate(self, size: int) -> memoryview:
        """从共享区按偏移切出 size 字节的槽视图。

        PinnedPool 按「槽数 = 总容量 ÷ 单块字节」逐槽取切片；超出容量说明槽位
        账本与区容量不一致，直接报错而不是返回短块。
        """
        if size <= 0:
            raise ValueError(f"size must be positive, got {size}")
        if self._offset + size > self._total_bytes:
            raise RuntimeError(
                f"shared region exhausted: want {size} bytes at offset "
                f"{self._offset}, total {self._total_bytes}"
            )
        view = self._region.buf[self._offset : self._offset + size]
        self._offset += size
        return view

    @staticmethod
    def worker_attach(
        name: str, *, pinned_fallback: bool = True
    ) -> AttachedPinnedRegion:
        """worker 进程入口：映射同一共享对象并在本进程注册为 pinned。

        注册作用于 worker 进程自己的地址空间；pinned 不可用时按 pinned_fallback
        退 pageable，worker 侧照样拿到只读视图继续拷贝（R52）。
        """
        region = _attach_shared_region(name)
        try:
            cudart = _load_cudart()
            addr = _register_pinned(name, region.buf, cudart, pinned_fallback)
        except RuntimeError:
            region.close()
            raise
        return AttachedPinnedRegion(region.buf.toreadonly(), region, cudart, addr)

    def close(self) -> None:
        self._unregister()
        try:
            self._region.close()
        except BufferError:
            # 仍有槽位视图被调用方持有，mmap 随进程退出回收。
            logger.warning(
                "shared pinned region close deferred name=%s reason=live-views",
                self._region.name,
            )

    def unlink(self) -> None:
        """销毁共享对象，由创建侧进程在退出时调用。"""
        self._region.unlink()

    def _unregister(self) -> None:
        if self._addr is None or self._cudart is None:
            return
        self._cudart.cudaHostUnregister(ctypes.c_void_p(self._addr))
        self._addr = None


class PinnedPool:
    """固定槽数的接收缓冲池。

    分配器可注入：allocator(n) 返回容量不小于 n 的可写 memoryview。默认用
    bytearray，生产由调用方注入 SharedPinnedAllocator.allocate，默认路径不
    依赖 torch/CUDA。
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

    def slot_views(self) -> list[memoryview]:
        """返回按槽序排列的槽视图，供 RDMA 路径对接收落点注册 MR（D185）。"""
        return [slot.view for slot in self._slots]

    def close(self) -> None:
        """释放全部槽视图并清空槽位账本（D63）。

        共享内存对象在导出指针清零前无法关闭，引擎关闭路径先释放各槽
        memoryview 再关闭共享分配器；关闭后槽位不再可用，available 归零。
        """
        for slot in self._slots:
            try:
                slot.view.release()
            except (ValueError, BufferError):
                pass
        self._slots.clear()
        self._free.clear()

    @property
    def block_bytes(self) -> int:
        return self._block_bytes

    @property
    def free_count(self) -> int:
        return len(self._free)

    def available(self) -> int:
        """返回空闲槽数，供调度层按槽数约束并发。

        只读查询，不改槽的三态语义；调度层取额度与空闲槽数的较小值，池满即
        无空槽，暂停接收由调度层实现。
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

    def recv_into(
        self,
        slot: Slot,
        sock: socket.socket,
        length: int,
        *,
        offset: int = 0,
        mark_ready: bool = True,
    ) -> int:
        """从 sock 读满 length 字节写进槽内 offset 偏移处，返回实际读到的字节数。

        读满且 mark_ready 时把槽置为待拷贝；对端提前关闭时返回的字节数小于
        length，调用方按半块处理。length 加 offset 超过块字节属于协议越界，
        直接拒绝。层段路径传 mark_ready=False：段数据按块内相对偏移落位，
        槽在段收齐时由装配侧置待拷贝。
        """
        if length < 0 or offset < 0 or offset + length > self._block_bytes:
            raise ValueError(
                f"length {length} at offset {offset} out of range "
                f"for block_bytes {self._block_bytes}"
            )
        if slot.state != SlotState.RECEIVING:
            raise ValueError(
                f"slot {slot.index} is {slot.state.value}, "
                f"want {SlotState.RECEIVING.value}"
            )

        total = 0
        while total < length:
            got = sock.recv_into(
                slot.view[offset + total : offset + length], length - total
            )
            if got == 0:
                break
            total += got
        if mark_ready:
            slot.filled = total
            if total == length:
                slot.state = SlotState.READY_TO_COPY
        else:
            slot.filled = max(slot.filled, offset + total)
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


def _load_cudart() -> ctypes.CDLL | None:
    """加载 libcudart；本机无 CUDA 时返回 None。"""
    candidates = (
        ctypes.util.find_library("cudart"),
        "libcudart.so",
        "libcudart.so.12",
        "libcudart.so.11.0",
    )
    for name in candidates:
        if not name:
            continue
        try:
            return ctypes.CDLL(name)
        except OSError:
            continue
    return None


def _register_pinned(
    name: str,
    buf: memoryview,
    cudart: ctypes.CDLL | None,
    pinned_fallback: bool,
) -> int | None:
    """把 buf 所在区间注册为 pinned，返回注册地址；不可注册时降级或抛错。

    返回 None 表示退 pageable（R52）：CUDA 库缺失或 cudaHostRegister 返回非零
    且 pinned_fallback 开启；pinned_fallback 关闭时这两种情况都抛 RuntimeError。
    """
    if cudart is None:
        if not pinned_fallback:
            raise RuntimeError("cuda unavailable and pinned_fallback is disabled")
        logger.warning(
            "shared pinned region degraded to pageable name=%s reason=cuda unavailable",
            name,
        )
        return None
    addr = ctypes.addressof(ctypes.c_char.from_buffer(buf))
    rc = cudart.cudaHostRegister(
        ctypes.c_void_p(addr),
        ctypes.c_size_t(buf.nbytes),
        ctypes.c_size_t(_CUDA_HOST_REGISTER_DEFAULT),
    )
    if rc == 0:
        return addr
    if not pinned_fallback:
        raise RuntimeError(
            f"cudaHostRegister failed with rc={rc} and pinned_fallback is disabled"
        )
    logger.warning(
        "shared pinned region degraded to pageable name=%s reason=cudaHostRegister rc=%d",
        name,
        rc,
    )
    return None


def _create_shared_region(total_bytes: int) -> SharedMemory:
    return SharedMemory(create=True, size=total_bytes)


def _attach_shared_region(name: str) -> SharedMemory:
    return SharedMemory(name=name)
