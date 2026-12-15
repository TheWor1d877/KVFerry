"""scripts/gds_precheck.py 的环境事实读数与三种退出码单测。

脚本按路径加载（scripts 目录无包结构，同 test_gen_model_spec.py 的 importlib
模式）；环境事实的命令与路径经替身替换，不读真实 /dev、/sys 与命令输出。
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

_SCRIPTS_DIR = Path(__file__).resolve().parent


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


precheck = _load_module("gds_precheck", _SCRIPTS_DIR / "gds_precheck.py")

_FACTS = [
    ("GPU 卡名", "NVIDIA A100-SXM4-80GB"),
    ("nvidia_fs 模块", "已加载（sysfs 可查）"),
    ("/dev/nvidia-fs 节点", "/dev/nvidia-fs0"),
    ("libcufile", "libcufile.so.0 可加载"),
    ("nvme 本地盘", "/dev/nvme0n1"),
    ("存储数据目录", "/var/lib/kvferry 文件系统 xfs"),
]


def _stub_facts(monkeypatch):
    monkeypatch.setattr(precheck, "collect_facts", lambda: list(_FACTS))


# ---- 三态定档退出码：gds、compat 返回 0，unavailable 返回 2 ----


def test_exit_code_for_three_modes():
    assert precheck.exit_code_for("gds") == 0
    assert precheck.exit_code_for("compat") == 0
    assert precheck.exit_code_for("unavailable") == 2


def test_main_gds_exits_zero(capsys, monkeypatch):
    _stub_facts(monkeypatch)
    monkeypatch.setattr(precheck, "detect", lambda: ("gds", []))
    assert precheck.main([]) == 0
    out = capsys.readouterr().out
    assert "GPU 卡名: NVIDIA A100-SXM4-80GB" in out
    assert "nvidia_fs 模块: 已加载（sysfs 可查）" in out
    assert "/dev/nvidia-fs 节点: /dev/nvidia-fs0" in out
    assert "libcufile: libcufile.so.0 可加载" in out
    assert "nvme 本地盘: /dev/nvme0n1" in out
    assert "存储数据目录: /var/lib/kvferry 文件系统 xfs" in out
    assert "mode: gds" in out
    assert "reason: 五级全过，无停级" in out
    assert "结论: gds，退出码 0" in out


def test_main_compat_exits_zero(capsys, monkeypatch):
    _stub_facts(monkeypatch)
    monkeypatch.setattr(precheck, "detect", lambda: ("compat", []))
    assert precheck.main([]) == 0
    out = capsys.readouterr().out
    assert "mode: compat" in out
    assert "结论: compat，退出码 0" in out


def test_main_unavailable_exits_two_with_stopped_level(capsys, monkeypatch):
    # 停级原因逐条打印，原因文本自带 probe_level=N（D243 记因口径）。
    _stub_facts(monkeypatch)
    monkeypatch.setattr(
        precheck,
        "detect",
        lambda: ("unavailable", ["probe_level=1 reason=nvidia_fs 内核模块未加载"]),
    )
    assert precheck.main([]) == 2
    out = capsys.readouterr().out
    assert "mode: unavailable" in out
    assert "reason: probe_level=1 reason=nvidia_fs 内核模块未加载" in out
    assert "结论: unavailable，退出码 2" in out


# ---- 环境事实读数：模块、设备节点、库加载、nvme 与数据目录 ----


def test_kernel_module_prefers_sysfs(tmp_path, monkeypatch):
    sysfs = tmp_path / "nvidia_fs"
    sysfs.mkdir()
    monkeypatch.setattr(precheck, "_MODULE_SYSFS", sysfs)
    assert precheck.kernel_module() == "已加载（sysfs 可查）"


def test_kernel_module_reads_lsmod(tmp_path, monkeypatch):
    monkeypatch.setattr(precheck, "_MODULE_SYSFS", tmp_path / "absent")
    monkeypatch.setattr(
        precheck, "_run_text", lambda cmd: "nvidia_fs 213 0\nnvidia 4521 12\n"
    )
    assert precheck.kernel_module() == "已加载"
    monkeypatch.setattr(precheck, "_run_text", lambda cmd: "nvidia 4521 12\n")
    assert precheck.kernel_module() == "未加载"
    monkeypatch.setattr(precheck, "_run_text", lambda cmd: None)
    assert precheck.kernel_module() == "未查证（lsmod 不可用）"


def test_device_nodes_lists_numbered_nodes(tmp_path, monkeypatch):
    dev = tmp_path / "dev"
    dev.mkdir()
    (dev / "nvidia-fs1").write_text("", encoding="utf-8")
    (dev / "nvidia-fs0").write_text("", encoding="utf-8")
    (dev / "nvidiactl").write_text("", encoding="utf-8")
    monkeypatch.setattr(precheck, "_DEV_DIR", dev)
    assert precheck.device_nodes() == "/dev/nvidia-fs0、/dev/nvidia-fs1"


def test_device_nodes_reports_empty(tmp_path, monkeypatch):
    monkeypatch.setattr(precheck, "_DEV_DIR", tmp_path)
    assert precheck.device_nodes() == "无"


def test_library_state_falls_back_to_next_candidate(monkeypatch):
    def fake_cdll(name):
        if name != "libcufile.so":
            raise OSError(f"{name}: cannot open shared object file")
        return object()

    monkeypatch.setattr(precheck, "_cdll", fake_cdll)
    assert precheck.library_state() == "libcufile.so 可加载"


def test_library_state_reports_all_candidates(monkeypatch):
    def fake_cdll(name):
        raise OSError(f"{name}: cannot open shared object file")

    monkeypatch.setattr(precheck, "_cdll", fake_cdll)
    state = precheck.library_state()
    assert state.startswith("不可加载（")
    assert "libcufile.so.1" in state and "libcufile.so" in state


def test_nvme_disks_reads_list_output(monkeypatch):
    listing = (
        "Node             Generic               SN                   Model\n"
        "/dev/nvme0n1     /dev/ng0n1            S3Z9NX0M          SAMSUNG MZQL2\n"
        "/dev/nvme1n1     /dev/ng1n1            S3Z9NX0N          SAMSUNG MZQL2\n"
    )
    monkeypatch.setattr(precheck, "_run_text", lambda cmd: listing)
    assert precheck.nvme_disks() == "/dev/nvme0n1、/dev/nvme1n1"
    monkeypatch.setattr(precheck, "_run_text", lambda cmd: None)
    assert precheck.nvme_disks() == "未查证（nvme-cli 不可用或命令失败）"


def test_storage_filesystem_existing_dir(tmp_path, monkeypatch):
    data_dir = tmp_path / "kvferry"
    data_dir.mkdir()
    monkeypatch.setattr(precheck, "_DATA_DIR", data_dir)
    monkeypatch.setattr(precheck, "_run_text", lambda cmd: "xfs\n")
    assert precheck.storage_filesystem() == f"{data_dir} 文件系统 xfs"


def test_storage_filesystem_missing_dir_walks_up(tmp_path, monkeypatch):
    # 目录缺失时取最近存在的上层，并在输出里标明不存在。
    data_dir = tmp_path / "absent" / "kvferry"
    monkeypatch.setattr(precheck, "_DATA_DIR", data_dir)
    monkeypatch.setattr(precheck, "_run_text", lambda cmd: "overlay\n")
    text = precheck.storage_filesystem()
    assert f"{data_dir} 不存在" in text
    assert f"上层 {tmp_path} 文件系统 overlay" in text


def test_collect_facts_covers_six_items(monkeypatch):
    monkeypatch.setattr(precheck, "gpu_names", lambda: "无")
    monkeypatch.setattr(precheck, "kernel_module", lambda: "未加载")
    monkeypatch.setattr(precheck, "device_nodes", lambda: "无")
    monkeypatch.setattr(precheck, "library_state", lambda: "不可加载（无）")
    monkeypatch.setattr(precheck, "nvme_disks", lambda: "无")
    monkeypatch.setattr(precheck, "storage_filesystem", lambda: "/var/lib/kvferry 不存在")
    labels = [label for label, _ in precheck.collect_facts()]
    assert labels == [
        "GPU 卡名",
        "nvidia_fs 模块",
        "/dev/nvidia-fs 节点",
        "libcufile",
        "nvme 本地盘",
        "存储数据目录",
    ]


# ---- 探测定档引入：共享模块经替身返回定档与停级原因 ----


def test_detect_returns_mode_and_reasons(monkeypatch):
    class _Stub:
        detect_mode = staticmethod(lambda: "unavailable")
        probe_reasons = staticmethod(lambda: ["probe_level=2 reason=/dev 无节点"])

    monkeypatch.setattr(precheck, "_load_cufile", lambda: _Stub)
    assert precheck.detect() == ("unavailable", ["probe_level=2 reason=/dev 无节点"])
