"""决策服务按轮生命周期管理的装置自测（D93 装置接线）。

覆盖 bench 接管决策服务生命周期的四条路径：每轮 env 指向正确轮目录、端口
占用显式失败、组间重启与最终清理、启动失败清理；另覆盖 recheck 编排钩子的
接线（每轮启动、门槛按依赖表）与轮目录预创建同 run_round 检查的兼容口径。
不依赖真实决策服务二进制与端口，进程启动、端口探测、就绪等待与进程停止
全部替换为记录型桩。模块加载口径同 test_bench_loadgen.py：config/record/
overlap_groups/loadgen 以别名进 sys.modules，运行阶段临时覆盖原名，fixture
退出即还原。
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

_BENCH_DIR = Path(__file__).resolve().parent
_BENCH_ALIASES = (
    "bench_decision_config",
    "bench_decision_record",
    "bench_decision_overlap_groups",
    "bench_decision_loadgen",
    "bench_decision_recheck",
)


def _load_bench_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _BENCH_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def loadgen():
    saved = {
        name: sys.modules.get(name)
        for name in ("config", "record", "overlap_groups", "loadgen")
    }
    bench_config = _load_bench_module("bench_decision_config", "config.py")
    sys.modules["config"] = bench_config
    try:
        bench_record = _load_bench_module("bench_decision_record", "record.py")
        sys.modules["record"] = bench_record
        bench_overlap = _load_bench_module(
            "bench_decision_overlap_groups", "overlap_groups.py"
        )
        sys.modules["overlap_groups"] = bench_overlap
        bench_loadgen = _load_bench_module("bench_decision_loadgen", "loadgen.py")
        sys.modules["loadgen"] = bench_loadgen
        yield bench_loadgen
    finally:
        for name in _BENCH_ALIASES:
            sys.modules.pop(name, None)
        for name, module in saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


@pytest.fixture(scope="module")
def bench(loadgen):
    """加载 recheck.py：config/record/loadgen 用本文件的别名模块顶替，
    make_engine_hook 运行阶段 import loadgen 命中别名模块，可 mock。"""
    bench_recheck = _load_bench_module("bench_decision_recheck", "recheck.py")
    return bench_recheck


@pytest.fixture(autouse=True)
def _reset_managed(loadgen):
    loadgen._managed_decision = None
    yield
    loadgen._managed_decision = None


class _FakeProc:
    def __init__(self, pid: int):
        self.pid = pid


@pytest.fixture()
def decision_stubs(loadgen, monkeypatch):
    """决策进程管理桩：端口空闲、启动记录、就绪即过、停止记录。返回
    (spawned, stopped)，spawned 收 (command, log_path, env)，stopped 收 pid。"""
    monkeypatch.setattr(loadgen, "_decision_port_free", lambda port: True)
    spawned: list[dict] = []
    stopped: list[int] = []

    def fake_spawn(command, log_path, env):
        spawned.append({"command": command, "log_path": log_path, "env": env})
        return _FakeProc(61000 + len(spawned))

    monkeypatch.setattr(loadgen, "_spawn", fake_spawn)
    monkeypatch.setattr(loadgen, "_wait_decision_ready", lambda *a, **k: None)

    def fake_stop(procs, grace_s=20.0):
        stopped.extend(proc["pid"] for proc in procs)

    monkeypatch.setattr(loadgen, "_stop_pids", fake_stop)
    return spawned, stopped


def _setup_round_root(loadgen, monkeypatch, tmp_path):
    monkeypatch.setenv(loadgen.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.setenv(loadgen.config.ENV_DECISION_BIN, "/fake/kvferry-decision")


# ---- decision_bin：env 缺失报清晰错误，配置后返回路径 ----


def test_decision_bin_requires_env(loadgen, monkeypatch):
    monkeypatch.delenv(loadgen.config.ENV_DECISION_BIN, raising=False)
    with pytest.raises(ValueError, match="KVFERRY_DECISION_BIN"):
        loadgen.config.decision_bin()


def test_decision_bin_resolves_env(loadgen, monkeypatch, tmp_path):
    bin_path = tmp_path / "kvferry-decision"
    monkeypatch.setenv(loadgen.config.ENV_DECISION_BIN, str(bin_path))
    assert loadgen.config.decision_bin() == bin_path


# ---- decision_round_env：三路径按当轮轮目录注入 ----


def test_decision_round_env_targets_round_dir(loadgen, monkeypatch, tmp_path):
    monkeypatch.setenv(loadgen.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    env = loadgen.decision_round_env("S", "kvferry", "p0-lenshort-low", "hot", 1)
    run_dir = loadgen.config.round_dir("S", "kvferry", "p0-lenshort-low", "hot", 1)
    cfg = loadgen.config
    assert env[cfg.ENV_DECISION_RECORD_PATH] == str(run_dir / "decision.jsonl")
    assert env[cfg.ENV_DECISION_FALLBACK_EVENT_PATH] == str(run_dir / "fallback.jsonl")
    assert env[cfg.ENV_DECISION_RETENTION_EVENT_PATH] == str(run_dir / "evict.jsonl")


def test_decision_round_env_respects_stage(loadgen, monkeypatch, tmp_path):
    monkeypatch.setenv(loadgen.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    cfg = loadgen.config
    prod = loadgen.decision_round_env("S", "kvferry", "c", "hot", 1, "prod")
    smoke = loadgen.decision_round_env("S", "kvferry", "c", "hot", 1, "smoke")
    assert prod[cfg.ENV_DECISION_RECORD_PATH].startswith(str(tmp_path / "prod"))
    assert smoke[cfg.ENV_DECISION_RECORD_PATH].startswith(str(tmp_path / "smoke"))


# ---- 启动：命令、env、日志与轮目录预创建 ----


def test_start_decision_injects_round_env_and_command(
    loadgen, monkeypatch, tmp_path, decision_stubs
):
    _setup_round_root(loadgen, monkeypatch, tmp_path)
    spawned, _ = decision_stubs
    info = loadgen.start_decision_for_round("S", "kvferry", "p0-lenshort-low", "hot", 1)
    assert info["pid"] == 61001
    assert loadgen._managed_decision == {"pid": 61001}
    run_dir = loadgen.config.round_dir("S", "kvferry", "p0-lenshort-low", "hot", 1)
    assert run_dir.is_dir()
    assert len(spawned) == 1
    item = spawned[0]
    assert item["command"] == [
        "/fake/kvferry-decision",
        "-listen",
        ":9200",
        "-admin-listen",
        loadgen.config.DECISION_ADMIN_LISTEN_ADDR,
        "-nodes",
        "node-1",
    ]
    cfg = loadgen.config
    assert item["env"][cfg.ENV_DECISION_RECORD_PATH] == str(run_dir / "decision.jsonl")
    assert item["env"][cfg.ENV_DECISION_FALLBACK_EVENT_PATH] == str(
        run_dir / "fallback.jsonl"
    )
    assert item["env"][cfg.ENV_DECISION_RETENTION_EVENT_PATH] == str(
        run_dir / "evict.jsonl"
    )
    assert item["log_path"] == loadgen.config.logs_dir("S") / "decision-kvferry-1.log"


def test_start_decision_passes_log_offset_to_ready_wait(
    loadgen, monkeypatch, tmp_path
):
    _setup_round_root(loadgen, monkeypatch, tmp_path)
    monkeypatch.setattr(loadgen, "_decision_port_free", lambda port: True)
    log_path = loadgen.config.logs_dir("S") / "decision-kvferry-1.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    old = b'{"msg":"rebuild completed"}\n'
    log_path.write_bytes(old)
    monkeypatch.setattr(loadgen, "_spawn", lambda *a, **k: _FakeProc(62001))
    monkeypatch.setattr(loadgen, "_stop_pids", lambda *a, **k: None)
    waited: list[dict] = []
    monkeypatch.setattr(
        loadgen,
        "_wait_decision_ready",
        lambda *a, **k: waited.append({"args": a, "kwargs": k}),
    )
    loadgen.start_decision_for_round("S", "kvferry", "c", "hot", 1)
    assert len(waited) == 1
    assert waited[0]["args"][1] == 62001
    assert waited[0]["kwargs"] == {"log_path": log_path, "log_offset": len(old)}


def test_wait_decision_ready_requires_rebuild_completed_log(
    loadgen, monkeypatch, tmp_path
):
    import httpx

    class _Response:
        status_code = 200

    monkeypatch.setattr(httpx, "get", lambda *a, **k: _Response())
    monkeypatch.setattr(loadgen, "_pid_alive", lambda pid: True)
    log_path = tmp_path / "decision.log"
    old = b'{"msg":"rebuild completed"}\n'
    log_path.write_bytes(old)
    with pytest.raises(loadgen.DecisionError, match="重建窗口"):
        loadgen._wait_decision_ready(
            "127.0.0.1:9202", 123, 0.05, log_path=log_path, log_offset=len(old)
        )
    with open(log_path, "ab") as handle:
        handle.write(b'{"msg":"rebuild completed"}\n')
    loadgen._wait_decision_ready(
        "127.0.0.1:9202", 123, 1.0, log_path=log_path, log_offset=len(old)
    )


# ---- 端口占用：显式失败，不启动进程 ----


def test_start_decision_fails_on_port_conflict(loadgen, monkeypatch, tmp_path):
    _setup_round_root(loadgen, monkeypatch, tmp_path)
    monkeypatch.setattr(loadgen, "_decision_port_free", lambda port: False)
    spawned: list = []
    monkeypatch.setattr(loadgen, "_spawn", lambda *a, **k: spawned.append(a))
    with pytest.raises(loadgen.DecisionError, match="已被占用"):
        loadgen.start_decision_for_round("S", "kvferry", "c", "hot", 1)
    assert spawned == []
    assert loadgen._managed_decision is None


# ---- 就绪失败：杀进程清理并传播错误 ----


def test_start_decision_cleans_up_on_ready_failure(
    loadgen, monkeypatch, tmp_path, decision_stubs
):
    _setup_round_root(loadgen, monkeypatch, tmp_path)
    _, stopped = decision_stubs

    def boom(port, pid, timeout_s, **kwargs):
        raise loadgen.DecisionError(f"决策服务端口 {port} 就绪检查未通过: 超时")

    monkeypatch.setattr(loadgen, "_wait_decision_ready", boom)
    with pytest.raises(loadgen.DecisionError):
        loadgen.start_decision_for_round("S", "kvferry", "c", "hot", 1)
    assert stopped == [61001]
    assert loadgen._managed_decision is None


# ---- 组间重启与最终清理：启动前停旧实例，收尾幂等 ----


def test_group_switch_stops_previous_instance(
    loadgen, monkeypatch, tmp_path, decision_stubs
):
    _setup_round_root(loadgen, monkeypatch, tmp_path)
    _, stopped = decision_stubs
    first = loadgen.start_decision_for_round("S", "kvferry", "c", "hot", 1)
    second = loadgen.start_decision_for_round("S", "kvferry", "c", "hot", 2)
    third = loadgen.start_decision_for_round("S", "fetch-all", "c", "hot", 1)
    assert stopped == [first["pid"], second["pid"]]
    assert loadgen._managed_decision == {"pid": third["pid"]}
    loadgen.stop_managed_decision()
    assert stopped == [first["pid"], second["pid"], third["pid"]]
    assert loadgen._managed_decision is None


def test_stop_managed_decision_idempotent(loadgen, monkeypatch):
    loadgen.stop_managed_decision()
    calls: list[list[int]] = []

    def fake_stop(procs, grace_s=20.0):
        calls.append([proc["pid"] for proc in procs])

    monkeypatch.setattr(loadgen, "_stop_pids", fake_stop)
    loadgen._managed_decision = {"pid": 63000}
    loadgen.stop_managed_decision()
    loadgen.stop_managed_decision()
    assert calls == [[63000]]
    assert loadgen._managed_decision is None


# ---- 轮目录检查：预创建目录与占位表放行，已有产物拒绝 ----


def test_ensure_round_dir_allows_precreated(loadgen, tmp_path):
    run_dir = tmp_path / "hot-1"
    run_dir.mkdir(parents=True)
    (run_dir / "decision.jsonl").touch()
    (run_dir / "fallback.jsonl").touch()
    loadgen.ensure_round_dir_available(run_dir)


def test_ensure_round_dir_rejects_executed_round(loadgen, tmp_path):
    run_dir = tmp_path / "hot-1"
    run_dir.mkdir(parents=True)
    (run_dir / loadgen.record.RUN_META_FILE).write_text("{}", encoding="utf-8")
    with pytest.raises(loadgen.EngineError, match="拒绝覆盖"):
        loadgen.ensure_round_dir_available(run_dir)


# ---- 依赖表口径与 recheck 编排钩子接线 ----


def test_decision_gate_follows_dependency_table(loadgen):
    # 依赖表的 decision-service 标记只覆盖 kvferry（真实仲裁）；两个强制组走
    # force_action 旁路但记录仍由决策服务写入，钩子门槛因此直接用
    # RECHECK_GROUPS（见 make_engine_hook），不依赖本标记。
    assert loadgen.config.group_needs_decision_service("kvferry")
    assert not loadgen.config.group_needs_decision_service("fetch-all")
    assert not loadgen.config.group_needs_decision_service("recompute-all")


def _plan(bench):
    return bench.RecheckPlan(
        tier="M",
        cell=bench.config.parse_cell("p0-lenshort-low"),
        model_path=Path("/models/qwen3-4b"),
        kv_pool_gib=4,
        replicas=1,
        port=8000,
        gateway="http://127.0.0.1:9000",
        engine_ports=(8001,),
        reps=2,
    )


def test_engine_hook_starts_decision_per_round(bench, loadgen, monkeypatch, tmp_path):
    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.setenv(bench.config.ENV_DECISION_BIN, "/fake/kvferry-decision")
    engine_calls: list[tuple[str, int]] = []

    def fake_start_engine(**kwargs):
        engine_calls.append(("start", kwargs["group"]))

    def fake_reset_engine(tier, group):
        engine_calls.append(("reset", group))

    monkeypatch.setattr(loadgen, "start_engine", fake_start_engine)
    monkeypatch.setattr(loadgen, "reset_engine", fake_reset_engine)
    started: list[dict] = []
    monkeypatch.setattr(
        loadgen,
        "start_decision_for_round",
        lambda **kwargs: started.append(kwargs),
    )
    hook = bench.make_engine_hook(_plan(bench))
    hook("kvferry", 1)
    hook("kvferry", 2)
    hook("fetch-all", 1)
    assert engine_calls == [
        ("start", "kvferry"),
        ("reset", "kvferry"),
        ("start", "fetch-all"),
    ]
    assert [call["group"] for call in started] == ["kvferry", "kvferry", "fetch-all"]
    assert [call["rep"] for call in started] == [1, 2, 1]
    assert all(call["cell_id"] == "p0-lenshort-low" for call in started)
    assert all(call["mode"] == "warm" for call in started)


def test_engine_hook_skips_decision_for_group_without_dependency(
    bench, loadgen, monkeypatch, tmp_path
):
    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.setattr(loadgen, "start_engine", lambda **kwargs: {})
    started: list = []
    monkeypatch.setattr(
        loadgen, "start_decision_for_round", lambda **kwargs: started.append(kwargs)
    )
    plan = bench.RecheckPlan(
        tier="M",
        cell=bench.config.parse_cell("p0-lenshort-low"),
        model_path=Path("/models/qwen3-4b"),
        kv_pool_gib=4,
        replicas=1,
        port=8000,
        gateway="http://127.0.0.1:9000",
        engine_ports=(8001,),
    )
    hook = bench.make_engine_hook(plan)
    hook("native", 1)
    assert started == []
