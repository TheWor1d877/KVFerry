"""GDS 直连读通道与显存中转池（D245、D247、D251）。

取回组件装配期组装：段文件经 cuFileRead 直落自管显存中转池槽位，再由传输
stream 设备内拷进 KV 块；引擎 KV 池不注册进 cuFile，缓冲注册覆盖显存中转池
整体，装配期一次注册按槽复用（D247）。读后校验在设备内算 CRC32C，多项式与
frame.crc32c（Castagnoli 反射 0x82F63B78，与 Go hash/crc32.Castagnoli 同一
条）一致，与命中项 source_crc 比对（D247、R145）。

定档 gds 与 compat 共用同一 CuFileDirectReader，调用形态无分支（D247）；无
GDS 装置的回环集成用 LoopbackDirectReader，进程内把段文件读进模拟设备缓冲，
与真实现同签名。定档 unavailable、开关关闭、判据判无收益或池推导、设备分配、
缓冲注册任一失败时 assemble_direct_reader 返回 None，取回落既有 pinned 通路
（D245、D251）。
"""

from __future__ import annotations

import ctypes
import json
import logging
import math
import os
from abc import ABC, abstractmethod
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .buffer import SlotState, _load_cudart
from .config import TransferConfig
from .cufile import (
    MODE_UNAVAILABLE,
    CuFileError,
    CuFileLib,
    detect_mode,
)
from .frame import crc32c

logger = logging.getLogger(__name__)

# 逐档字节梯折 MiB 的单位常量；档位折算供判据日志与槽参数输出。
_MIB = 1024 * 1024
# 池容量推导下限（D245）：按 KV 池块数推导时不得低于 64 MiB。
_MIN_POOL_MIB = 64

# CRC32C 查表多项式：Castagnoli 反射形式，与 frame.crc32c、Go 侧
# crc32.Castagnoli 同一条（D247）。
_CRC32C_POLY = 0x82F63B78

# libnvrtc soname 候选清单：CUDA 主版本装机产出 soname 不一，按候选序回退。
_LIBNVRTC_CANDIDATES = ("libnvrtc.so.12", "libnvrtc.so.11.2", "libnvrtc.so")

# 设备内 CRC32C kernel 源码（NVRTC 运行时编译）：单线程查表法，表值由主机
# 传入，多项式经表与 frame.crc32c 一致（D247、R145）。
_CRC32C_KERNEL_SOURCE = """
__global__ void kvferry_crc32c(const unsigned char* data,
                               unsigned long long length,
                               const unsigned int* table,
                               unsigned int* out) {
    unsigned int crc = 0xFFFFFFFFu;
    for (unsigned long long i = 0; i < length; ++i) {
        crc = table[(crc ^ (unsigned int)data[i]) & 0xFFu] ^ (crc >> 8);
    }
    out[0] = crc ^ 0xFFFFFFFFu;
}
"""

_CUDA_MEMCPY_HOST_TO_DEVICE = 1
_CUDA_MEMCPY_DEVICE_TO_HOST = 2


class DirectError(RuntimeError):
    """直连读通道装配或运行失败：池推导、设备分配、缓冲注册与 kernel 编译。"""


def _build_crc32c_table() -> bytes:
    """生成 CRC32C 查表并按主机小端序列化，供 kernel 参数与软件对拍共用。"""
    table: list[int] = []
    for i in range(256):
        crc = i
        for _ in range(8):
            crc = (crc >> 1) ^ _CRC32C_POLY if crc & 1 else crc >> 1
        table.append(crc)
    return b"".join(value.to_bytes(4, "little") for value in table)


class DeviceCrc32:
    """设备内 CRC32C（NVRTC 运行时编译小 kernel，R145）：无新第三方依赖。

    编译经 ctypes 加载 libnvrtc 生成 PTX，模块与函数经 cudart 的模块管理
    入口装载；查表经 cudaMemcpy 上传设备常驻。任一步失败抛 DirectError，
    装配侧按整体失败退 pinned（D245）。懒编译：首次 compute 前完成编译，
    装配期经 prepare 提前暴露失败。
    """

    def __init__(self, cudart: ctypes.CDLL) -> None:
        self._cudart = cudart
        self._table_bytes = _build_crc32c_table()
        self._table_ptr: int | None = None
        self._out_ptr: int | None = None
        self._module = ctypes.c_void_p()
        self._func = ctypes.c_void_p()
        self._out_host = ctypes.c_uint()
        self._prepared = False

    def prepare(self) -> None:
        """编译 kernel 并上传查表（装配期调用，失败统一抛 DirectError，
        装配侧按整体失败退 pinned）。"""
        if self._prepared:
            return
        try:
            self._compile()
            self._upload_table()
            self._alloc_out()
        except (AttributeError, OSError) as exc:
            raise DirectError(f"crc kernel unavailable: {exc}") from exc
        self._prepared = True

    def compute(self, dev_ptr: int, length: int) -> int:
        """对设备缓冲 dev_ptr 起 length 字节算 CRC32C，返回校验值。"""
        if not self._prepared:
            self.prepare()
        length_v = ctypes.c_ulonglong(length)
        data_v = ctypes.c_void_p(dev_ptr)
        table_v = ctypes.c_void_p(self._table_ptr)
        out_v = ctypes.c_void_p(self._out_ptr)
        args = (
            ctypes.c_void_p(ctypes.addressof(data_v)),
            ctypes.c_void_p(ctypes.addressof(length_v)),
            ctypes.c_void_p(ctypes.addressof(table_v)),
            ctypes.c_void_p(ctypes.addressof(out_v)),
        )
        args_array = (ctypes.c_void_p * 4)(*args)
        rc = self._cudart.cudaLaunchKernel(
            self._func,
            ctypes.c_uint(1),
            ctypes.c_uint(1),
            ctypes.c_uint(1),
            ctypes.c_uint(1),
            ctypes.c_uint(1),
            ctypes.c_uint(1),
            args_array,
            ctypes.c_size_t(0),
            ctypes.c_void_p(0),
        )
        if rc != 0:
            raise DirectError(f"cudaLaunchKernel failed with rc={rc}")
        rc = self._cudart.cudaDeviceSynchronize()
        if rc != 0:
            raise DirectError(f"cudaDeviceSynchronize failed with rc={rc}")
        rc = self._cudart.cudaMemcpy(
            ctypes.byref(self._out_host),
            ctypes.c_void_p(self._out_ptr),
            ctypes.c_size_t(4),
            ctypes.c_int(_CUDA_MEMCPY_DEVICE_TO_HOST),
        )
        if rc != 0:
            raise DirectError(f"cudaMemcpy out failed with rc={rc}")
        return int(self._out_host.value)

    def close(self) -> None:
        if self._table_ptr is not None:
            self._cudart.cudaFree(ctypes.c_void_p(self._table_ptr))
            self._table_ptr = None
        if self._out_ptr is not None:
            self._cudart.cudaFree(ctypes.c_void_p(self._out_ptr))
            self._out_ptr = None

    def _check(self, rc: int, action: str) -> None:
        if rc != 0:
            raise DirectError(f"{action} failed with rc={rc}")

    def _compile(self) -> None:
        lib = self._load_nvrtc()
        prog = ctypes.c_void_p()
        source = _CRC32C_KERNEL_SOURCE.encode()
        rc = lib.nvrtcCreateProgram(
            ctypes.byref(prog),
            source,
            b"kvferry_crc32c.cu",
            0,
            None,
            None,
        )
        self._check(rc, "nvrtcCreateProgram")
        try:
            rc = lib.nvrtcCompileProgram(prog, 0, None)
            if rc != 0:
                log_size = ctypes.c_size_t()
                lib.nvrtcGetProgramLogSize(prog, ctypes.byref(log_size))
                log = ctypes.create_string_buffer(log_size.value)
                lib.nvrtcGetProgramLog(prog, log)
                raise DirectError(
                    f"nvrtcCompileProgram failed with rc={rc}: "
                    f"{log.value.decode(errors='replace')}"
                )
            ptx_size = ctypes.c_size_t()
            self._check(
                lib.nvrtcGetPTXSize(prog, ctypes.byref(ptx_size)), "nvrtcGetPTXSize"
            )
            ptx = ctypes.create_string_buffer(ptx_size.value)
            self._check(lib.nvrtcGetPTX(prog, ptx), "nvrtcGetPTX")
        finally:
            lib.nvrtcDestroyProgram(ctypes.byref(prog))
        self._module_load(ptx)
        self._function_load(b"kvferry_crc32c")

    def _module_load(self, ptx: ctypes.create_string_buffer) -> None:
        """模块装载：cudart 的模块管理入口符号缺失时（新版 CUDA 移除）回退
        驱动 API cuModuleLoadData，两侧都不可用抛 DirectError。"""
        try:
            rc = self._cudart.cudaModuleLoad(ctypes.byref(self._module), ptx)
            if rc == 0:
                return
        except AttributeError:
            pass
        libcuda = self._load_libcuda()
        rc = libcuda.cuModuleLoadData(ctypes.byref(self._module), ptx)
        self._check(rc, "cuModuleLoadData")

    def _function_load(self, name: bytes) -> None:
        try:
            rc = self._cudart.cudaModuleGetFunction(
                ctypes.byref(self._func), self._module, name
            )
            if rc == 0:
                return
        except AttributeError:
            pass
        libcuda = self._load_libcuda()
        rc = libcuda.cuModuleGetFunction(ctypes.byref(self._func), self._module, name)
        self._check(rc, "cuModuleGetFunction")

    @staticmethod
    def _load_libcuda() -> ctypes.CDLL:
        for name in ("libcuda.so.1", "libcuda.so"):
            try:
                lib = ctypes.CDLL(name)
                lib.cuModuleLoadData.restype = ctypes.c_int
                lib.cuModuleGetFunction.restype = ctypes.c_int
                return lib
            except OSError:
                continue
        raise DirectError("libcuda 不可加载，模块装载入口缺失")

    @staticmethod
    def _load_nvrtc() -> ctypes.CDLL:
        errors: list[str] = []
        for name in _LIBNVRTC_CANDIDATES:
            try:
                lib = ctypes.CDLL(name)
                lib.nvrtcCreateProgram.restype = ctypes.c_int
                lib.nvrtcCompileProgram.restype = ctypes.c_int
                lib.nvrtcGetProgramLogSize.restype = ctypes.c_int
                lib.nvrtcGetProgramLog.restype = ctypes.c_int
                lib.nvrtcGetPTXSize.restype = ctypes.c_int
                lib.nvrtcGetPTX.restype = ctypes.c_int
                lib.nvrtcDestroyProgram.restype = ctypes.c_int
                return lib
            except OSError as exc:
                errors.append(f"{name}: {exc}")
        raise DirectError("libnvrtc 不可加载: " + "; ".join(errors))

    def _upload_table(self) -> None:
        ptr = ctypes.c_void_p()
        self._check(
            self._cudart.cudaMalloc(
                ctypes.byref(ptr), ctypes.c_size_t(len(self._table_bytes))
            ),
            "cudaMalloc table",
        )
        self._table_ptr = ptr.value
        self._check(
            self._cudart.cudaMemcpy(
                ctypes.c_void_p(self._table_ptr),
                self._table_bytes,
                ctypes.c_size_t(len(self._table_bytes)),
                ctypes.c_int(_CUDA_MEMCPY_HOST_TO_DEVICE),
            ),
            "cudaMemcpy table",
        )

    def _alloc_out(self) -> None:
        ptr = ctypes.c_void_p()
        self._check(
            self._cudart.cudaMalloc(ctypes.byref(ptr), ctypes.c_size_t(4)),
            "cudaMalloc out",
        )
        self._out_ptr = ptr.value


@dataclass
class DirectSlot:
    """显存中转池槽位（D245）：dev_ptr 是槽首设备地址，view 在模拟形态是
    主机可见视图（软件 CRC 对拍与回环读数用），真显存形态为 None。"""

    index: int
    dev_ptr: int
    view: memoryview | None
    state: SlotState = SlotState.IDLE


class DeviceBufferPool:
    """自管显存中转池（D245、D247）：装配期一次分配按槽切分，三态对齐
    buffer.SlotState。

    分配经注入的 device_allocator 一次覆盖整池（cuMemAlloc 经 buffer._load_cudart
    的 ctypes CUDA 封装），返回 (指针, 主机视图, 释放函数)；注入为 None 时用
    主机内存模拟设备缓冲，供无 GDS 装置的回环集成。槽在空闲、读入中、待拷贝
    之间迁移：acquire 取空闲槽置读入中，读满置待拷贝，设备内拷进 KV 块完成
    驱动回池（mark_copied），失败或撤读按槽回池（release）。池满 acquire 返回
    None，调用方不从期限队列出队、不发起直读（D247 背压与既有接收暂停一致）。
    """

    def __init__(
        self,
        total_bytes: int,
        block_bytes: int,
        *,
        device_allocator: Callable[
            [int], tuple[int, memoryview | None, Callable[[], None]]
        ]
        | None = None,
        device_crc: Callable[[int, int], int] | None = None,
    ) -> None:
        if block_bytes <= 0:
            raise ValueError(f"block_bytes must be positive, got {block_bytes}")
        if total_bytes < block_bytes:
            raise ValueError(
                f"total_bytes {total_bytes} is smaller than block_bytes {block_bytes}"
            )
        self._block_bytes = block_bytes
        self._total_bytes = total_bytes
        self._host_buf: bytearray | None = None
        self._free_fn: Callable[[], None] | None = None
        if device_allocator is not None:
            ptr, view, free_fn = device_allocator(total_bytes)
            if ptr == 0:
                raise DirectError("device allocator returned a null pointer")
            self._base_ptr = ptr
            self._whole_view = view
            self._free_fn = free_fn
        else:
            buf = bytearray(total_bytes)
            self._host_buf = buf
            self._base_ptr = ctypes.addressof(ctypes.c_char.from_buffer(buf))
            self._whole_view = memoryview(buf)
        count = total_bytes // block_bytes
        self._slots: list[DirectSlot] = []
        for i in range(count):
            offset = i * block_bytes
            if self._whole_view is not None:
                view = self._whole_view[offset : offset + block_bytes]
            else:
                view = None
            self._slots.append(DirectSlot(i, self._base_ptr + offset, view))
        self._free: deque[int] = deque(range(count))
        self._device_crc = device_crc
        if self._whole_view is None and device_crc is None:
            raise ValueError(
                "device_crc is required for a real device pool without host view"
            )

    @property
    def block_bytes(self) -> int:
        return self._block_bytes

    @property
    def slot_count(self) -> int:
        return len(self._slots)

    @property
    def base_ptr(self) -> int:
        return self._base_ptr

    @property
    def total_bytes(self) -> int:
        return self._total_bytes

    def slot_dev_ptr(self, index: int) -> int:
        return self._slots[index].dev_ptr

    def available(self) -> int:
        return len(self._free)

    def acquire(self) -> DirectSlot | None:
        if not self._free:
            return None
        slot = self._slots[self._free.popleft()]
        slot.state = SlotState.RECEIVING
        return slot

    def mark_ready(self, slot: DirectSlot) -> None:
        """整块读满后把槽置待拷贝（读入中到待拷贝迁移）。"""
        if slot.state != SlotState.RECEIVING:
            raise ValueError(
                f"slot {slot.index} is {slot.state.value}, "
                f"want {SlotState.RECEIVING.value}"
            )
        slot.state = SlotState.READY_TO_COPY

    def release(self, slot: DirectSlot) -> None:
        if slot.state == SlotState.IDLE:
            raise ValueError(f"slot {slot.index} is already idle")
        slot.state = SlotState.IDLE
        self._free.append(slot.index)

    def mark_copied(self, slot: DirectSlot) -> None:
        """设备内拷进 KV 块完成后把槽驱动回池（D247）。"""
        if slot.state != SlotState.READY_TO_COPY:
            raise ValueError(
                f"slot {slot.index} is {slot.state.value}, "
                f"want {SlotState.READY_TO_COPY.value}"
            )
        self.release(slot)

    def crc(self, slot: DirectSlot, length: int) -> int:
        """对槽内前 length 字节算 CRC32C：注入的设备内入口优先（R145），
        模拟形态走软件 CRC，多项式与 frame.crc32c 一致（D247）。"""
        if self._device_crc is not None:
            return self._device_crc(slot.dev_ptr, length)
        if slot.view is None:
            raise DirectError(f"slot {slot.index} has no host view for software crc")
        return crc32c(bytes(slot.view[:length]))

    def close(self) -> None:
        """释放槽视图与整池分配：反序清槽账本后释放（D245）。"""
        for slot in reversed(self._slots):
            slot.state = SlotState.IDLE
            if slot.view is not None:
                try:
                    slot.view.release()
                except (ValueError, BufferError):
                    pass
        self._slots.clear()
        self._free.clear()
        if self._whole_view is not None:
            try:
                self._whole_view.release()
            except (ValueError, BufferError):
                pass
            self._whole_view = None
        if self._free_fn is not None:
            self._free_fn()
            self._free_fn = None
        self._host_buf = None


class DirectReader(ABC):
    """直连读通道最小契约（D247）：真实现与回环替身同签名。

    open_segment 打开段文件返回句柄；read_into 把段文件 file_offset 起
    length 字节直读进设备缓冲 dev_ptr，返回实际读取字节数，短读由调用方按
    该块失败处理（D247）；close_handle 关闭段句柄；close 释放通道资源。
    """

    @abstractmethod
    def open_segment(self, path: str) -> Any:
        """打开段文件，返回读句柄。"""

    @abstractmethod
    def read_into(
        self, handle: Any, dev_ptr: int, length: int, file_offset: int
    ) -> int:
        """段文件字节直读进设备缓冲，返回实际读取字节数。"""

    @abstractmethod
    def close_handle(self, handle: Any) -> None:
        """关闭段文件句柄。"""

    @abstractmethod
    def close(self) -> None:
        """释放通道资源：缓冲注销后释放驱动引用。"""


@dataclass
class SegmentHandle:
    """段文件句柄：fd 与 cuFile 注册句柄。"""

    path: str
    fd: int
    cu_handle: Any = None


class CuFileDirectReader(DirectReader):
    """cuFile 真实现（D241、D247）：cuFileLib 打开段文件，池级 BufRegister
    一次，read_into 走 cuFileRead。

    装配时重开驱动引用（探测收尾已关闭，注册前重开，D243 按需重开），缓冲
    注册覆盖整池一次按槽复用（D247）；gds 与 compat 两档共用同一组入口，调用
    形态无分支（D247）。构造失败抛 CuFileError，装配侧按整体失败退 pinned。
    """

    def __init__(self, pool: DeviceBufferPool, lib: Any | None = None) -> None:
        self._pool = pool
        self._lib = lib if lib is not None else CuFileLib()
        self._lib.driver_open()
        self._registered = False
        try:
            self._lib.buf_register(pool.base_ptr, pool.total_bytes)
            self._registered = True
        except CuFileError:
            self._lib.driver_close()
            raise

    def open_segment(self, path: str) -> SegmentHandle:
        fd = os.open(path, os.O_RDONLY)
        try:
            cu_handle = self._lib.handle_register(fd)
        except CuFileError:
            os.close(fd)
            raise
        return SegmentHandle(path=path, fd=fd, cu_handle=cu_handle)

    def read_into(
        self, handle: Any, dev_ptr: int, length: int, file_offset: int
    ) -> int:
        return self._lib.read(handle.cu_handle, dev_ptr, length, file_offset, 0)

    def close_handle(self, handle: Any) -> None:
        self._lib.handle_deregister(handle.cu_handle)
        os.close(handle.fd)

    def close(self) -> None:
        if self._registered:
            self._lib.buf_deregister(self._pool.base_ptr)
            self._registered = False
        self._lib.driver_close()


class LoopbackDirectReader(DirectReader):
    """回环替身（D247）：进程内把段文件读进模拟设备缓冲，供无 GDS 装置的
    回环集成。

    模拟设备缓冲是 DeviceBufferPool 模拟形态的主机内存，dev_ptr 按地址写；
    read_into 语义与真实现一致，返回实际读取字节数，短读由调用方按该块失败
    处理（D247）。不加载 libcufile，不要求 nvidia-fs 节点。
    """

    def __init__(self, pool: DeviceBufferPool | None = None) -> None:
        # pool 仅作形态占位：读落在 dev_ptr 指向的模拟设备内存，无需池账本。
        self._fds: dict[int, str] = {}

    def open_segment(self, path: str) -> int:
        fd = os.open(path, os.O_RDONLY)
        self._fds[fd] = path
        return fd

    def read_into(
        self, handle: Any, dev_ptr: int, length: int, file_offset: int
    ) -> int:
        data = os.pread(handle, length, file_offset)
        if data:
            ctypes.memmove(dev_ptr, data, len(data))
        return len(data)

    def close_handle(self, handle: Any) -> None:
        os.close(handle)
        self._fds.pop(handle, None)

    def close(self) -> None:
        for fd in list(self._fds):
            try:
                os.close(fd)
            except OSError:
                pass
        self._fds.clear()


@dataclass
class DirectChannel:
    """直连读通道装配产物：reader、池、段 pin 回执客户端与设备内拷贝回调。

    receipt 是段 pin 释放客户端（D246），形态与 rdma 的读完成回执客户端同构：
    complete_read(request_id, block_ids, status)、abort_read(request_id,
    block_ids)、close；device_copy 把槽位字节设备内拷进 KV 块（R119 同形
    态），未注入时完成只走调度账本。
    """

    mode: str
    reader: DirectReader
    pool: DeviceBufferPool
    receipt: Any | None = None
    device_copy: Callable[[DirectSlot, str], None] | None = None

    def close(self) -> None:
        self.reader.close()
        self.pool.close()
        if self.receipt is not None and hasattr(self.receipt, "close"):
            self.receipt.close()


def performance_gate(loaded_t1: Any, block_bytes: int) -> bool:
    """装配期性能判据（D251）：nvme-direct 行稳态带宽 p25 不高于
    nvme-staged 行同口径读数时判无收益返回 False，直连读通道不装配；产物缺
    任一行返回 True 跳过判据，按探测定档装配。

    loaded_t1 是已装载的 T1 表行映射，键为行名，行值携 bandwidth_gib_s_p25
    读数（表行对象或字典均可）。判据只在装配期读产物一次，运行期不复评
    （R148）；block_bytes 用于档位折算与判据日志，不改变比对口径。
    """
    direct = _row_p25(loaded_t1, "nvme-direct")
    staged = _row_p25(loaded_t1, "nvme-staged")
    if direct is None or staged is None:
        return True
    return direct > staged


def load_gate_rows(path: str | None) -> dict[str, dict[str, float]] | None:
    """装配期装载 T1 产物两行判据读数（D251）：提取 nvme-direct 与
    nvme-staged 行的稳态带宽 p25。

    产物形态为表库 t1 文件的 JSON 结构（t1 按行名分对象，行携
    bandwidth_gib_s_p25）。路径未配置、文件不可读、JSON 解析失败或缺任一行
    返回 None，按 D251 缺行跳过口径处理并记原因，判据跳过按探测定档装配。
    """
    if not path:
        logger.info(
            "kvferry direct gate rows unavailable reason=path_unset result=skip"
        )
        return None
    try:
        with open(path, encoding="utf-8") as handle:
            payload = json.load(handle)
    except (OSError, ValueError) as exc:
        logger.warning(
            "kvferry direct gate rows unavailable reason=%s result=skip", exc
        )
        return None
    rows = payload.get("t1") if isinstance(payload, dict) else None
    if not isinstance(rows, dict):
        logger.warning(
            "kvferry direct gate rows unavailable reason=t1_rows_missing result=skip"
        )
        return None
    gate_rows: dict[str, dict[str, float]] = {}
    for name in ("nvme-direct", "nvme-staged"):
        row = rows.get(name)
        value = row.get("bandwidth_gib_s_p25") if isinstance(row, dict) else None
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            logger.warning(
                "kvferry direct gate rows unavailable reason=row_missing_%s result=skip",
                name,
            )
            return None
        gate_rows[name] = {"bandwidth_gib_s_p25": float(value)}
    return gate_rows


def _row_p25(loaded_t1: Any, path: str) -> float | None:
    try:
        row = loaded_t1[path]
    except (KeyError, TypeError, IndexError):
        return None
    value = (
        row.get("bandwidth_gib_s_p25")
        if isinstance(row, dict)
        else getattr(row, "bandwidth_gib_s_p25", None)
    )
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        # 行读数损坏按缺行跳过口径处理（D251）：记原因后返回 None，判据跳过。
        logger.warning(
            "kvferry direct performance gate row unreadable path=%s result=skip",
            path,
        )
        return None


def _derive_pool_bytes(cfg: TransferConfig, block_bytes: int, num_blocks: int) -> int:
    """显存中转池容量推导（D245）：显式配置按 MiB 折字节，未设置按 KV 池
    块数推导且不低于 64 MiB。"""
    if cfg.direct_hbm_pool_mib is not None:
        return int(cfg.direct_hbm_pool_mib) * _MIB
    derived = math.ceil(num_blocks * block_bytes / _MIB)
    return max(derived, _MIN_POOL_MIB) * _MIB


def _cuda_allocator(
    cudart: ctypes.CDLL,
) -> Callable[[int], tuple[int, memoryview | None, Callable[[], None]]]:
    """真显存分配器：cuMemAlloc 口径经 buffer._load_cudart 的 ctypes CUDA
    封装一次覆盖整池（D245），释放函数随槽关闭反序执行。"""

    def alloc(total_bytes: int) -> tuple[int, memoryview | None, Callable[[], None]]:
        ptr = ctypes.c_void_p()
        rc = cudart.cudaMalloc(ctypes.byref(ptr), ctypes.c_size_t(total_bytes))
        if rc != 0:
            raise DirectError(f"cudaMalloc failed with rc={rc}")
        allocated = ptr.value

        def free() -> None:
            cudart.cudaFree(ctypes.c_void_p(allocated))

        return allocated, None, free

    return alloc


def assemble_direct_reader(
    cfg: TransferConfig,
    block_bytes: int,
    num_blocks: int,
    *,
    mode: str | None = None,
    gate_rows: Any | None = None,
    reader_factory: Callable[[DeviceBufferPool], DirectReader] | None = None,
    device_allocator: Callable[[int], tuple[int, memoryview | None, Callable[[], None]]]
    | None = None,
    device_crc: Callable[[int, int], int] | None = None,
) -> tuple[DirectReader, DeviceBufferPool] | None:
    """装配直连读通道与显存中转池（D245、D247、D251）：定档非 unavailable
    且开关开启时装配，池推导、设备分配、缓冲注册或 kernel 编译任一失败返回
    None，调用方落 pinned 通路并记原因。

    装配顺序：定档、开关、性能判据（D251）、池容量推导（D245）、池分配、
    读通道构造（含整池 BufRegister 一次，D247）。mode 缺省走五级探测
    （D243）；gate_rows 未注入或缺行时判据跳过（D251 产物缺行口径）；
    reader_factory 注入回环替身供无 GDS 装置的回环集成。
    """
    if not cfg.direct_read_enabled:
        logger.info(
            "kvferry direct channel unassembled reason=disabled result=fallback_pinned"
        )
        return None
    if mode is None:
        mode = detect_mode()
    if mode == MODE_UNAVAILABLE:
        logger.info(
            "kvferry direct channel unassembled reason=mode_unavailable "
            "result=fallback_pinned"
        )
        return None
    if gate_rows is not None and not performance_gate(gate_rows, block_bytes):
        logger.warning(
            "kvferry direct channel unassembled reason=performance_gate "
            "block_bytes=%d result=fallback_pinned",
            block_bytes,
        )
        return None
    if block_bytes <= 0 or num_blocks <= 0:
        logger.warning(
            "kvferry direct channel unassembled reason=pool_capacity_unknown "
            "result=fallback_pinned"
        )
        return None
    pool_bytes = _derive_pool_bytes(cfg, block_bytes, num_blocks)
    if device_allocator is None:
        cudart = _load_cudart()
        if cudart is None:
            logger.warning(
                "kvferry direct channel unassembled reason=cuda_unavailable "
                "result=fallback_pinned"
            )
            return None
        device_allocator = _cuda_allocator(cudart)
        if device_crc is None:
            try:
                kernel = DeviceCrc32(cudart)
                kernel.prepare()
                device_crc = kernel.compute
            except DirectError as exc:
                logger.warning(
                    "kvferry direct channel unassembled reason=crc_kernel %s "
                    "result=fallback_pinned",
                    exc,
                )
                return None
    pool: DeviceBufferPool | None = None
    try:
        pool = DeviceBufferPool(
            pool_bytes,
            block_bytes,
            device_allocator=device_allocator,
            device_crc=device_crc,
        )
        reader = (
            reader_factory(pool)
            if reader_factory is not None
            else CuFileDirectReader(pool)
        )
    except (DirectError, CuFileError, OSError, ValueError) as exc:
        if pool is not None:
            pool.close()
        logger.warning(
            "kvferry direct channel unassembled reason=%s result=fallback_pinned",
            exc,
        )
        return None
    logger.info(
        "kvferry direct channel assembled mode=%s slots=%d block_bytes=%d "
        "pool_bytes=%d result=ready",
        mode,
        pool.slot_count,
        block_bytes,
        pool_bytes,
    )
    return reader, pool
