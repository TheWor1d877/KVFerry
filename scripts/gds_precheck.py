#!/usr/bin/env python3
"""GDS 直连路径前置预检：一次输出本机是否具备 GDS 条件（D243）。

输出两段：环境事实（卡名、nvidia_fs 模块、/dev/nvidia-fsN 节点、libcufile
可加载性、nvme 本地盘、存储数据目录文件系统）与探测定档结果。定档走
connector 包共享模块 cufile 的五级探测，命中停级时逐条打印 probe_reasons。

退出码：定档 gds 或 compat 返回 0，定档 unavailable 返回 2，供脚本判断。

用法：python3 scripts/gds_precheck.py
"""

from __future__ import annotations

import ctypes
import subprocess
import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]
_CONNECTOR_DIR = _REPO_ROOT / "connector"

# 定档三值（D242、D243）：脚本自带取值不 import cufile，环境缺包时仍能打印
# 环境事实段；探测定档本身经 _load_cufile 按需引入共享模块。
MODE_GDS = "gds"
MODE_COMPAT = "compat"
MODE_UNAVAILABLE = "unavailable"

# 退出码：可用于直连（gds、compat）返回 0，定档退 pinned 返回 2。
EXIT_READY = 0
EXIT_UNAVAILABLE = 2

# 环境事实的探测落点：单测按 tmp_path 替换三项路径。
_MODULE_SYSFS = Path("/sys/module/nvidia_fs")
_DEV_DIR = Path("/dev")
_DATA_DIR = Path("/var/lib/kvferry")

# libcufile soname 候选清单（D243 三级），与 cufile.py 同序。
_LIBCUFILE_CANDIDATES = ("libcufile.so.1", "libcufile.so.0", "libcufile.so")

_cdll = ctypes.CDLL


def _run_text(cmd: list[str]) -> str | None:
    """执行查询命令取标准输出：命令缺失、超时或非零退出返回 None。"""
    try:
        result = subprocess.run(
            cmd, capture_output=True, text=True, timeout=10, check=False
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    return result.stdout


def gpu_names() -> str:
    """nvidia-smi 列出的卡名，逐个顿号连接；无命令或无设备记无。"""
    out = _run_text(["nvidia-smi", "--query-gpu=name", "--format=csv,noheader"])
    if out is None:
        return "无（nvidia-smi 不可用或未列出设备）"
    names = [line.strip() for line in out.splitlines() if line.strip()]
    return "、".join(names) if names else "无"


def kernel_module() -> str:
    """nvidia_fs 内核模块：sysfs 或 lsmod 查证，与探测一级同口径。"""
    if _MODULE_SYSFS.is_dir():
        return "已加载（sysfs 可查）"
    out = _run_text(["lsmod"])
    if out is None:
        return "未查证（lsmod 不可用）"
    return "已加载" if "nvidia_fs" in out else "未加载"


def device_nodes() -> str:
    """/dev 目录下 nvidia-fsN 设备节点，与探测二级同口径。"""
    nodes = sorted(path.name for path in _DEV_DIR.glob("nvidia-fs*"))
    return "、".join(f"/dev/{name}" for name in nodes) if nodes else "无"


def library_state() -> str:
    """libcufile 按候选清单回退加载，首个可加载候选生效（探测三级同口径）。"""
    errors: list[str] = []
    for candidate in _LIBCUFILE_CANDIDATES:
        try:
            _cdll(candidate)
        except OSError as exc:
            errors.append(f"{candidate}: {exc}")
            continue
        return f"{candidate} 可加载"
    return "不可加载（" + "; ".join(errors) + "）"


def nvme_disks() -> str:
    """nvme list 列出的本地盘设备路径（段文件所在介质）。"""
    out = _run_text(["nvme", "list"])
    if out is None:
        return "未查证（nvme-cli 不可用或命令失败）"
    devices = [
        line.split()[0] for line in out.splitlines() if line.strip().startswith("/dev/")
    ]
    return "、".join(devices) if devices else "无"


def storage_filesystem() -> str:
    """存储数据目录是否存在及所在文件系统；目录缺失时取最近存在的上层。"""
    probe = _DATA_DIR
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    out = _run_text(["stat", "-f", "-c", "%T", str(probe)])
    if out is None:
        return f"{_DATA_DIR} 文件系统未查证（stat 不可用）"
    fstype = out.strip()
    if probe != _DATA_DIR:
        return f"{_DATA_DIR} 不存在，上层 {probe} 文件系统 {fstype}"
    return f"{_DATA_DIR} 文件系统 {fstype}"


def collect_facts() -> list[tuple[str, str]]:
    """环境事实逐项取读数，按输出顺序返回（标签, 取值）。"""
    return [
        ("GPU 卡名", gpu_names()),
        ("nvidia_fs 模块", kernel_module()),
        ("/dev/nvidia-fs 节点", device_nodes()),
        ("libcufile", library_state()),
        ("nvme 本地盘", nvme_disks()),
        ("存储数据目录", storage_filesystem()),
    ]


def _load_cufile():
    """按 connector 目录插入 sys.path 引入共享模块，不依赖安装（D250 同做法）。"""
    if str(_CONNECTOR_DIR) not in sys.path:
        sys.path.insert(0, str(_CONNECTOR_DIR))
    from kvferry_connector import cufile

    return cufile


def detect() -> tuple[str, list[str]]:
    """调共享模块五级探测定档，返回定档三值与停级原因序列（D243）。"""
    cufile = _load_cufile()
    return cufile.detect_mode(), cufile.probe_reasons()


def exit_code_for(mode: str) -> int:
    """定档可直连（gds、compat）返回 0，其余返回 2。"""
    return EXIT_READY if mode in (MODE_GDS, MODE_COMPAT) else EXIT_UNAVAILABLE


def main(argv: list[str] | None = None) -> int:
    del argv  # 无参数：一次输出全部事实与定档结果
    print("== 环境事实 ==")
    for label, value in collect_facts():
        print(f"{label}: {value}")
    print("== 探测定档 ==")
    mode, reasons = detect()
    print(f"mode: {mode}")
    if reasons:
        for reason in reasons:
            print(f"reason: {reason}")
    else:
        print("reason: 五级全过，无停级")
    code = exit_code_for(mode)
    print("== 结论 ==")
    print(f"结论: {mode}，退出码 {code}")
    return code


if __name__ == "__main__":
    sys.exit(main())
