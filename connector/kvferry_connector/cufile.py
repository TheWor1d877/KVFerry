"""cuFile 探测定档与七入口 ctypes 封装（D243、D241）。

标定与取回组件两侧共用的共享模块：五级探测定档 gds、compat、unavailable
三态互斥（D243），停级原因经 probe_reasons 供装配日志与标定输出；定档在
装配期一次定死，运行期不重探不切换（R144）。封装对齐 cuFile 端到端读的
七入口（D241）：段文件经 cuFileHandleRegister 打开，设备缓冲经
cuFileBufRegister 注册后 cuFileRead 直落显存，收尾按反序注销。
"""

from __future__ import annotations

import ctypes
import logging
import os
import re
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)

# 定档三值（D242、D243），三态互斥。
MODE_GDS = "gds"
MODE_COMPAT = "compat"
MODE_UNAVAILABLE = "unavailable"

# libcufile soname 候选清单与文件句柄类型取值（cuFile.h 的 CUfileHandleType_e）：
# 各 GDS 版本装机产出的 soname 不一（ldconfig 缓存可能只有 .so.0 与 .so），按
# 候选序回退，首个可加载者生效，探测与运行时装载共用（D243 三级）。
_LIBCUFILE_CANDIDATES = ("libcufile.so.1", "libcufile.so.0", "libcufile.so")

# 属性读取符号名候选（D243 五级）：GDS 各版本导出名不一，cuFile 1.19.1 起
# 为 cuFileDriverGetProperties，主线契约名 cuFileGetDriverProperties 保留在前，
# 按候选序取首个可解析者。
_PROPERTIES_SYMBOLS = ("cuFileGetDriverProperties", "cuFileDriverGetProperties")

# 驱动属性位判据（D243）：dstatusflags 声明驱动对各 FS 类型的 GDS 支持，
# dcontrolflags 的 ALLOW_COMPAT_MODE 为 /etc/cufile.json 配置回显。
_NVME_SUPPORTED_FLAG = 1 << 4
_ALLOW_COMPAT_MODE_FLAG = 1 << 1

_HANDLE_TYPE_FILE = 1

# 库加载入口，单测替换成替身以覆盖候选回退路径。
_cdll = ctypes.CDLL


class CuFileError(RuntimeError):
    """cuFile 库加载、符号缺失或调用返回非零。"""


class CUfileError_t(ctypes.Structure):
    """cuFile 入口返回值（cufile.h）：err 与 cu_err 双枚举各 4 字节（D241）。"""

    _fields_ = [
        ("err", ctypes.c_int),
        ("cu_err", ctypes.c_int),
    ]


class CUfileDescr_t(ctypes.Structure):
    """段文件描述（D241）：句柄类型与 fd 两字段。"""

    _fields_ = [
        ("type", ctypes.c_int),
        ("fd", ctypes.c_int),
    ]


class CUfileHandle_t(ctypes.Structure):
    """段文件句柄（D241）：descr 由调用方填充，其余两段由库注册时填充。"""

    _fields_ = [
        ("descr", CUfileDescr_t),
        ("fs_ops", ctypes.c_void_p),
        ("file_offset", ctypes.c_void_p),
    ]


class _CUfileNvfsProps(ctypes.Structure):
    """nvfs 段（cufile.h 权威布局）：GDS 支持位判据在 dstatusflags，
    兼容模式配置回显在 dcontrolflags（D243）。"""

    _fields_ = [
        ("major_version", ctypes.c_uint),
        ("minor_version", ctypes.c_uint),
        ("poll_thresh_size", ctypes.c_size_t),
        ("max_direct_io_size", ctypes.c_size_t),
        ("dstatusflags", ctypes.c_uint),
        ("dcontrolflags", ctypes.c_uint),
    ]


class CUfileDrvProps_t(ctypes.Structure):
    """cuFileDriverGetProperties 出参（D243 五级）：nvfs 段加 fflags 等六
    字段，按装机 cufile.h 完整布局定义，sizeof 与库一致。"""

    _fields_ = [
        ("nvfs", _CUfileNvfsProps),
        ("fflags", ctypes.c_uint),
        ("max_device_cache_size", ctypes.c_uint),
        ("per_buffer_cache_size", ctypes.c_uint),
        ("max_device_pinned_mem_size", ctypes.c_uint),
        ("max_batch_io_size", ctypes.c_uint),
        ("max_batch_io_timeout_msecs", ctypes.c_uint),
    ]


class CuFileLib:
    """libcufile 七入口 ctypes 封装（D241）：加载失败或符号缺失抛 CuFileError。

    加载按 soname 候选清单回退，属性读取按符号名候选清单解析（D243 五级），
    实际生效 soname 与属性符号名记在 soname 与 props_symbol 属性。
    DriverOpen、HandleRegister、BufRegister、Read、BufDeregister、
    HandleDeregister、DriverClose 七入口按 cuFile 端到端读链路排布；
    属性读取供探测第五级（D243）。
    """

    def __init__(self, lib: ctypes.CDLL | None = None) -> None:
        if lib is not None:
            self._lib = lib
            self.soname = None
            self.props_symbol = self._resolve_props_symbol(lib)
        else:
            self._lib, self.soname, self.props_symbol = self._load()
        self._bind_symbols(self._lib, self.props_symbol)

    @classmethod
    def _load(cls) -> tuple[ctypes.CDLL, str, str]:
        """按候选清单回退加载 libcufile，soname 可加载且属性符号可解析的首个
        候选生效（D243 三级）；全部失败抛 CuFileError，原因携候选清单与逐候选
        失败文本。探测（_probe_load）与运行时装载共用本路径。"""
        errors: list[str] = []
        for candidate in _LIBCUFILE_CANDIDATES:
            try:
                lib = _cdll(candidate)
                props_symbol = cls._resolve_props_symbol(lib)
                cls._bind_symbols(lib, props_symbol)
                return lib, candidate, props_symbol
            except (OSError, CuFileError) as exc:
                errors.append(f"{candidate}: {exc}")
        raise CuFileError(
            "候选 "
            + "、".join(_LIBCUFILE_CANDIDATES)
            + " 全部不可加载: "
            + "; ".join(errors)
        )

    @staticmethod
    def _resolve_props_symbol(lib: ctypes.CDLL) -> str:
        """属性读取符号按候选序解析，取首个可导出者（D243 五级）。"""
        for symbol in _PROPERTIES_SYMBOLS:
            try:
                getattr(lib, symbol)
            except AttributeError:
                continue
            return symbol
        raise CuFileError("属性读取符号缺失: " + "、".join(_PROPERTIES_SYMBOLS))

    @staticmethod
    def _bind_symbols(lib: ctypes.CDLL, props_symbol: str) -> None:
        """逐入口按装机 cufile.h 签名声明 ctypes 形态；符号缺失按
        CuFileError 处理。返回 CUfileError_t 结构体的入口 restype 必须声明
        为结构体，按 int 声明会让库把 props 当返回缓冲写入（D241）。"""
        try:
            lib.cuFileDriverOpen.argtypes = []
            lib.cuFileDriverOpen.restype = CUfileError_t
            lib.cuFileHandleRegister.argtypes = [
                ctypes.POINTER(CUfileHandle_t),
                ctypes.POINTER(CUfileDescr_t),
            ]
            lib.cuFileHandleRegister.restype = CUfileError_t
            lib.cuFileBufRegister.argtypes = [
                ctypes.c_void_p,
                ctypes.c_size_t,
                ctypes.c_int,
            ]
            lib.cuFileBufRegister.restype = CUfileError_t
            lib.cuFileRead.argtypes = [
                CUfileHandle_t,
                ctypes.c_void_p,
                ctypes.c_size_t,
                ctypes.c_int64,
                ctypes.c_int64,
            ]
            lib.cuFileRead.restype = ctypes.c_ssize_t
            lib.cuFileBufDeregister.argtypes = [ctypes.c_void_p]
            lib.cuFileBufDeregister.restype = CUfileError_t
            lib.cuFileHandleDeregister.argtypes = [CUfileHandle_t]
            lib.cuFileHandleDeregister.restype = None
            lib.cuFileDriverClose.argtypes = []
            lib.cuFileDriverClose.restype = CUfileError_t
            getattr(lib, props_symbol).argtypes = [ctypes.POINTER(CUfileDrvProps_t)]
            getattr(lib, props_symbol).restype = CUfileError_t
        except AttributeError as exc:
            raise CuFileError(f"libcufile 符号缺失: {exc}") from exc

    @staticmethod
    def _check(result: CUfileError_t, action: str) -> None:
        """CUfileError_t 返回值校验：err 非 0 抛 CuFileError（D241）。"""
        if result.err != 0:
            raise CuFileError(f"{action} 失败，err={result.err} cu_err={result.cu_err}")

    def driver_open(self) -> None:
        """打开 cuFile 驱动（D243 探测第四级）。"""
        self._check(self._lib.cuFileDriverOpen(), "cuFileDriverOpen")

    def driver_close(self) -> None:
        self._check(self._lib.cuFileDriverClose(), "cuFileDriverClose")

    def handle_register(self, fd: int) -> CUfileHandle_t:
        """段文件 fd 注册成 cuFile 句柄（D241）。"""
        descr = CUfileDescr_t(type=_HANDLE_TYPE_FILE, fd=fd)
        handle = CUfileHandle_t()
        self._check(
            self._lib.cuFileHandleRegister(ctypes.byref(handle), ctypes.byref(descr)),
            "cuFileHandleRegister",
        )
        return handle

    def handle_deregister(self, handle: CUfileHandle_t) -> None:
        self._lib.cuFileHandleDeregister(handle)

    def buf_register(self, ptr: int, size: int) -> None:
        """设备缓冲注册（D247）：显存中转池整池一次注册按槽复用。"""
        self._check(
            self._lib.cuFileBufRegister(ctypes.c_void_p(ptr), ctypes.c_size_t(size), 0),
            "cuFileBufRegister",
        )

    def buf_deregister(self, ptr: int) -> None:
        self._check(
            self._lib.cuFileBufDeregister(ctypes.c_void_p(ptr)), "cuFileBufDeregister"
        )

    def read(
        self,
        handle: CUfileHandle_t,
        dev_ptr: int,
        size: int,
        file_offset: int,
        dev_offset: int,
    ) -> int:
        """段文件字节直读进设备缓冲（D241、D247）：返回实际读取字节，短读
        由调用方按该块失败处理（D247），负值抛 CuFileError。"""
        n = self._lib.cuFileRead(
            handle,
            ctypes.c_void_p(dev_ptr),
            ctypes.c_size_t(size),
            ctypes.c_int64(file_offset),
            ctypes.c_int64(dev_offset),
        )
        if n < 0:
            raise CuFileError(f"cuFileRead 失败，返回 {n}")
        return int(n)

    def driver_properties(self) -> CUfileDrvProps_t:
        """读驱动属性（D243 探测第五级）：走解析生效的属性读取符号。"""
        props = CUfileDrvProps_t()
        self._check(
            getattr(self._lib, self.props_symbol)(ctypes.byref(props)),
            self.props_symbol,
        )
        return props


@dataclass(frozen=True)
class ProbeEnv:
    """五级探测源（D243）：单测与标定注入替身，缺省走真实环境探测函数。"""

    module_present: Callable[[], bool]
    device_nodes: Callable[[], list[int]]
    load_library: Callable[[], Any]
    driver_open: Callable[[Any], None]
    read_properties: Callable[[Any], str]
    driver_close: Callable[[Any], None]


def _probe_module() -> bool:
    """一级：nvidia_fs 内核模块经 sysfs 或 lsmod 查证（D243）。"""
    if os.path.isdir("/sys/module/nvidia_fs"):
        return True
    try:
        result = subprocess.run(
            ["lsmod"], capture_output=True, text=True, timeout=5, check=False
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return "nvidia_fs" in result.stdout


def _probe_devices() -> list[int]:
    """二级：/dev 目录按 nvidia-fsN 前缀枚举设备节点，节点名带序号 N（D243）。"""
    try:
        with os.scandir("/dev") as entries:
            names = [entry.name for entry in entries]
    except OSError as exc:
        raise CuFileError(f"/dev 目录枚举失败: {exc}") from exc
    nodes = []
    for name in names:
        match = re.fullmatch(r"nvidia-fs(\d+)", name)
        if match:
            nodes.append(int(match.group(1)))
    return sorted(nodes)


def _probe_load() -> CuFileLib:
    """三级：libcufile 查证可加载（D243）。"""
    return CuFileLib()


def _probe_driver_open(lib: CuFileLib) -> None:
    """四级：cuFileDriverOpen 查证驱动可打开（D243）。"""
    lib.driver_open()


def _probe_properties(lib: CuFileLib) -> str:
    """五级：cuFileDriverGetProperties 读驱动属性并按位判据定档（D243）。

    dstatusflags 的 NVMe 支持位非零定档 gds；NVMe 支持位为零而
    dcontrolflags 的 ALLOW_COMPAT_MODE 置位定档 compat；两判据均不成立
    抛 CuFileError，文案携位判定结果，detect_mode 按读不出属性停级。
    """
    props = lib.driver_properties()
    status = props.nvfs.dstatusflags
    control = props.nvfs.dcontrolflags
    if status & _NVME_SUPPORTED_FLAG:
        return MODE_GDS
    if control & _ALLOW_COMPAT_MODE_FLAG:
        return MODE_COMPAT
    raise CuFileError(
        f"NVMe 支持位为零（dstatusflags={status}），"
        f"ALLOW_COMPAT_MODE 未置位（dcontrolflags={control}）"
    )


def _probe_close(lib: CuFileLib) -> None:
    """探测收尾释放驱动引用，装配方与标定侧按需重开。"""
    lib.driver_close()


_DEFAULT_ENV = ProbeEnv(
    module_present=_probe_module,
    device_nodes=_probe_devices,
    load_library=_probe_load,
    driver_open=_probe_driver_open,
    read_properties=_probe_properties,
    driver_close=_probe_close,
)

_reasons: list[str] = []


def _stop(level: int, reason: str) -> str:
    """停级记因：原因进 probe_reasons 序列，warning 携 probe_level 与 reason（D243）。"""
    _reasons.append(f"probe_level={level} reason={reason}")
    logger.warning(
        "kvferry cufile probe stopped probe_level=%d mode=%s reason=%s",
        level,
        MODE_UNAVAILABLE,
        reason,
    )
    return MODE_UNAVAILABLE


def detect_mode(env: ProbeEnv | None = None) -> str:
    """五级探测定档（D243）：返回 gds、compat、unavailable 三值之一。

    前四级全过且第五级读出属性后按位判据定档：dstatusflags 的 NVMe 支持
    位非零定档 gds，NVMe 支持位为零而 dcontrolflags 的 ALLOW_COMPAT_MODE
    置位定档 compat，前四级任一级失败、读不出属性或两判据均不成立定档
    unavailable（D242 口径即退 pinned）。每级失败记原因进 probe_reasons
    并打 warning；调用方装配期调用一次并保存结果（R144）。
    """
    probe = env if env is not None else _DEFAULT_ENV
    _reasons.clear()

    try:
        present = probe.module_present()
    except CuFileError as exc:
        return _stop(1, f"nvidia_fs 模块查证失败: {exc}")
    if not present:
        return _stop(1, "nvidia_fs 内核模块未加载")

    try:
        nodes = probe.device_nodes()
    except CuFileError as exc:
        return _stop(2, f"/dev/nvidia-fsN 节点枚举失败: {exc}")
    if not nodes:
        return _stop(2, "/dev 目录无 nvidia-fsN 设备节点")

    try:
        lib = probe.load_library()
    except CuFileError as exc:
        return _stop(3, f"libcufile 不可加载: {exc}")

    try:
        probe.driver_open(lib)
    except CuFileError as exc:
        return _stop(4, f"cuFileDriverOpen 失败: {exc}")

    try:
        try:
            mode = probe.read_properties(lib)
        except CuFileError as exc:
            return _stop(
                5, f"cuFileDriverGetProperties 读不出属性或位判据不成立: {exc}"
            )
        logger.info("kvferry cufile probe done probe_level=5 mode=%s reason=", mode)
        return mode
    finally:
        try:
            probe.driver_close(lib)
        except CuFileError as exc:
            logger.warning("kvferry cufile probe close failed reason=%s", exc)


def probe_reasons() -> list[str]:
    """返回最近一次 detect_mode 的停级原因序列（D243），供装配日志与标定输出。"""
    return list(_reasons)
