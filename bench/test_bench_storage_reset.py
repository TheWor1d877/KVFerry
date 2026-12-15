"""存储层复位接线的 bench 侧单测。

覆盖三件事：loadgen.reset_storage 客户端对存储管理端点的调用与失败路径；
loadgen._clear_storage 的组判定与端点依赖（依赖 KVFerry 存储的组必须经管理
端点复位，sticky-static/connector/native 无 KVFerry 存储残留不复位）；recheck
编排钩子每组每 rep 的引擎清态与存储复位次序（fake 引擎与 fake 复位客户端
注入，断言复位在引擎清态之后逐组逐 rep 调用）。模块加载口径同
test_bench_record.py：bench/config.py 以 "bench_reset_config" 名进
sys.modules，运行阶段临时覆盖 "config"，fixture 退出即还原。
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

_BENCH_DIR = Path(__file__).resolve().parent
_BENCH_ALIASES = (
    "bench_reset_config",
    "bench_reset_record",
    "bench_reset_overlap",
    "bench_reset_loadgen",
    "bench_reset_recheck",
)

ADMIN_ENDPOINT = "http://127.0.0.1:9102"


def _load_bench_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _BENCH_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def bench():
    saved = {
        name: sys.modules.get(name)
        for name in ("config", "record", "overlap_groups", "loadgen", "recheck")
    }
    bench_config = _load_bench_module("bench_reset_config", "config.py")
    sys.modules["config"] = bench_config
    try:
        sys.modules["record"] = _load_bench_module("bench_reset_record", "record.py")
        sys.modules["overlap_groups"] = _load_bench_module(
            "bench_reset_overlap", "overlap_groups.py"
        )
        lg = _load_bench_module("bench_reset_loadgen", "loadgen.py")
        sys.modules["loadgen"] = lg
        rc = _load_bench_module("bench_reset_recheck", "recheck.py")
        yield SimpleNamespace(loadgen=lg, recheck=rc)
    finally:
        for name in _BENCH_ALIASES:
            sys.modules.pop(name, None)
        for name, module in saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


class _ResetRecorder:
    """fake 存储复位客户端：记录 (endpoint,) 调用。"""

    def __init__(self):
        self.calls: list[tuple[str]] = []

    def __call__(self, endpoint: str) -> None:
        self.calls.append((endpoint,))


# ---- loadgen.reset_storage：管理端点客户端 ----


def test_reset_storage_posts_admin_path(bench, monkeypatch):
    posts = []

    def fake_post(url, timeout=None, headers=None):
        posts.append((url, timeout))
        return SimpleNamespace(status_code=200)

    monkeypatch.setitem(sys.modules, "httpx", SimpleNamespace(post=fake_post))
    bench.loadgen.reset_storage(ADMIN_ENDPOINT + "/")
    assert posts == [(f"{ADMIN_ENDPOINT}/admin/reset", 30.0)]


def test_reset_storage_http_error_raises(bench, monkeypatch):
    monkeypatch.setitem(
        sys.modules,
        "httpx",
        SimpleNamespace(
            post=lambda url, timeout=None, headers=None: SimpleNamespace(status_code=500)
        ),
    )
    with pytest.raises(bench.loadgen.DependencyError, match="HTTP 500"):
        bench.loadgen.reset_storage(ADMIN_ENDPOINT)


def test_reset_storage_unreachable_raises(bench, monkeypatch):
    def fake_post(url, timeout=None, headers=None):
        raise OSError("connection refused")

    monkeypatch.setitem(sys.modules, "httpx", SimpleNamespace(post=fake_post))
    with pytest.raises(bench.loadgen.DependencyError, match="存储层复位失败"):
        bench.loadgen.reset_storage(ADMIN_ENDPOINT)


# ---- loadgen._clear_storage：组判定与端点依赖 ----


def test_clear_storage_skips_groups_without_kvferry_storage(bench, monkeypatch):
    recorder = _ResetRecorder()
    monkeypatch.setattr(bench.loadgen, "reset_storage", recorder)
    # 依赖表口径：sticky-static 挂分层存储、connector 挂 offload、native 无存储，
    # 均不经 KVFerry 存储，无残留可清。
    for group in ("native", "connector", "sticky-static"):
        bench.loadgen._clear_storage(group)
    assert recorder.calls == []


def test_clear_storage_requires_admin_endpoint(bench, monkeypatch):
    monkeypatch.delenv(bench.loadgen.config.ENV_STORAGE_ADMIN_ENDPOINT, raising=False)
    for group in ("kvferry", "fetch-all", "recompute-all"):
        with pytest.raises(
            bench.loadgen.DependencyError, match="KVFERRY_STORAGE_ADMIN_ENDPOINT"
        ):
            bench.loadgen._clear_storage(group)


def test_clear_storage_resets_via_admin_endpoint(bench, monkeypatch):
    recorder = _ResetRecorder()
    monkeypatch.setattr(bench.loadgen, "reset_storage", recorder)
    monkeypatch.setenv(bench.loadgen.config.ENV_STORAGE_ADMIN_ENDPOINT, ADMIN_ENDPOINT)
    bench.loadgen._clear_storage("kvferry")
    bench.loadgen._clear_storage("recompute-all")
    assert recorder.calls == [(ADMIN_ENDPOINT,), (ADMIN_ENDPOINT,)]


# ---- 引擎清态钩子：start_engine 与 reset_engine 在健康通过后复位存储 ----


def _patch_engine_io(bench, monkeypatch, events):
    monkeypatch.setattr(
        bench.loadgen, "check_gateway", lambda endpoint: endpoint or "gw"
    )
    monkeypatch.setattr(bench.loadgen, "load_registry", lambda tier: None)
    monkeypatch.setattr(
        bench.loadgen,
        "_spawn",
        lambda command, log_path, env: SimpleNamespace(pid=4242),
    )
    monkeypatch.setattr(
        bench.loadgen, "_stop_pids", lambda procs, grace_s=20.0: events.append("stop")
    )

    def fake_wait_health(port, pid, timeout):
        events.append("health")

    monkeypatch.setattr(bench.loadgen, "_wait_health", fake_wait_health)
    monkeypatch.setattr(
        bench.loadgen,
        "save_registry",
        lambda tier, registry: Path("/tmp/fake-registry"),
    )


def test_start_engine_clears_storage_after_health(bench, monkeypatch):
    events: list[Any] = []
    _patch_engine_io(bench, monkeypatch, events)
    recorder = _ResetRecorder()
    monkeypatch.setattr(bench.loadgen, "reset_storage", recorder)
    monkeypatch.setenv(bench.loadgen.config.ENV_STORAGE_ADMIN_ENDPOINT, ADMIN_ENDPOINT)
    # kvferry 组引擎装配 KVFerryConnector，决策与存储业务端点须就绪（D125）。
    monkeypatch.setenv(bench.loadgen.config.ENV_STORAGE_ENDPOINT, "127.0.0.1:9100")
    monkeypatch.setenv(bench.loadgen.config.ENV_DECISION_ENDPOINT, "127.0.0.1:9200")
    # 块字节口径是 connector 装配的必配依赖（D143）：缺失按依赖未就绪报错。
    monkeypatch.setenv(bench.loadgen.config.ENV_KV_SPEC_BLOCK_BYTES, "2359296")

    bench.loadgen.start_engine(
        tier="M",
        model_path=Path("/models/qwen3-4b"),
        base_port=8000,
        kv_pool_gib=4,
        replicas=1,
        group="kvferry",
    )
    # 引擎清态（健康通过）在前，存储复位在后。
    assert events == ["health"]
    assert recorder.calls == [(ADMIN_ENDPOINT,)]


def test_reset_engine_clears_storage_after_restart(bench, monkeypatch):
    events: list[Any] = []
    _patch_engine_io(bench, monkeypatch, events)
    monkeypatch.setattr(
        bench.loadgen,
        "load_registry",
        lambda tier: {
            "tier": tier,
            "model_path": "/models/qwen3-4b",
            "kv_pool_gib": 4,
            "procs": [
                {
                    "port": 8001,
                    "pid": 4242,
                    "command": ["vllm", "serve", "m", "--port", "8001"],
                }
            ],
        },
    )
    recorder = _ResetRecorder()
    monkeypatch.setattr(bench.loadgen, "reset_storage", recorder)
    monkeypatch.setenv(bench.loadgen.config.ENV_STORAGE_ADMIN_ENDPOINT, ADMIN_ENDPOINT)
    # 命令按当组装配重建（D143）：fetch-all 组装配 connector 需要业务端点与块字节口径。
    monkeypatch.setenv(bench.loadgen.config.ENV_STORAGE_ENDPOINT, "127.0.0.1:9100")
    monkeypatch.setenv(bench.loadgen.config.ENV_DECISION_ENDPOINT, "127.0.0.1:9200")
    monkeypatch.setenv(bench.loadgen.config.ENV_KV_SPEC_BLOCK_BYTES, "2359296")

    bench.loadgen.reset_engine("M", "fetch-all")
    assert events == ["stop", "health"]
    assert recorder.calls == [(ADMIN_ENDPOINT,)]


def test_reset_engine_rebuilds_command_for_current_group(bench, monkeypatch):
    """reset_engine 按当组装配重建命令（rep 外层编排的装配错位修复）：登记命令
    是上一个 start_engine 组的装配时，直接复用会把 force_action 旁路带进当组
    轮次。用例登记 recompute-all 的旁路命令，reset 到 kvferry，断言重启命令
    按当组重建为无 force_action 的 KVFerryConnector 装配并写回登记。"""
    _patch_engine_io(bench, monkeypatch, [])
    monkeypatch.setattr(
        bench.loadgen,
        "load_registry",
        lambda tier: {
            "tier": tier,
            "model_path": "/models/qwen3-4b",
            "kv_pool_gib": 4,
            "procs": [
                {
                    "port": 8001,
                    "pid": 4242,
                    "command": [
                        "vllm",
                        "serve",
                        "m",
                        "--port",
                        "8001",
                        "--kv-transfer-config",
                        '{"kv_connector":"KVFerryConnector","force_action":1}',
                    ],
                }
            ],
        },
    )
    saved: dict[str, Any] = {}
    monkeypatch.setattr(
        bench.loadgen,
        "save_registry",
        lambda tier, registry: (
            saved.update(registry=registry) or Path("/tmp/fake-registry")
        ),
    )
    monkeypatch.setattr(bench.loadgen, "reset_storage", lambda endpoint: None)
    monkeypatch.setenv(bench.loadgen.config.ENV_STORAGE_ADMIN_ENDPOINT, ADMIN_ENDPOINT)
    monkeypatch.setenv(bench.loadgen.config.ENV_STORAGE_ENDPOINT, "127.0.0.1:9100")
    monkeypatch.setenv(bench.loadgen.config.ENV_DECISION_ENDPOINT, "127.0.0.1:9200")
    monkeypatch.setenv(bench.loadgen.config.ENV_KV_SPEC_BLOCK_BYTES, "2359296")

    bench.loadgen.reset_engine("M", "kvferry")
    command = saved["registry"]["procs"][0]["command"]
    assert "--port" in command and "8001" in command
    config_arg = command[command.index("--kv-transfer-config") + 1]
    assert "KVFerryConnector" in config_arg
    assert "force_action" not in config_arg


# ---- recheck 编排：每组每 rep 复位被调用且在引擎清态之后 ----


def _plan(recheck, reps: int = 3):
    return recheck.RecheckPlan(
        tier="M",
        cell=recheck.config.parse_cell("p0-lenshort-low"),
        model_path=Path("/models/qwen3-4b"),
        kv_pool_gib=4,
        replicas=1,
        port=8000,
        gateway="http://127.0.0.1:9000",
        engine_ports=(8001,),
        reps=reps,
    )


def test_engine_hook_clears_storage_every_rep(bench, monkeypatch):
    loadgen = bench.loadgen
    recheck = bench.recheck
    events: list[tuple[str, str]] = []

    def fake_start_engine(**kwargs):
        # 模拟真实接线：start_engine 健康通过后清存储（引擎清态在前）。
        events.append(("start", kwargs["group"]))
        loadgen._clear_storage(kwargs["group"])

    def fake_reset_engine(tier, group):
        # 模拟真实接线：reset_engine 重启健康通过后清存储。
        events.append(("reset", group))
        loadgen._clear_storage(group)

    recorder = _ResetRecorder()

    def fake_reset_storage(endpoint):
        recorder(endpoint)
        events.append(("storage", "reset"))

    monkeypatch.setattr(loadgen, "start_engine", fake_start_engine)
    monkeypatch.setattr(loadgen, "reset_engine", fake_reset_engine)
    monkeypatch.setattr(loadgen, "reset_storage", fake_reset_storage)
    # D93 装置接线：钩子在引擎清态后按轮启动决策服务，与本测试焦点正交，
    # 桩掉避免触碰真实二进制与端口。
    monkeypatch.setattr(loadgen, "start_decision_for_round", lambda **kwargs: {})
    monkeypatch.setenv(loadgen.config.ENV_STORAGE_ADMIN_ENDPOINT, ADMIN_ENDPOINT)

    hook = recheck.make_engine_hook(_plan(recheck))
    for rep in (1, 2, 3):
        for group in recheck.RECHECK_GROUPS:
            hook(group, rep)

    # 组首 rep 走 start_engine、后续 rep 走 reset_engine，每组每 rep 复位一次，
    # 且复位都在该 rep 的引擎清态之后。
    expected: list[tuple[str, str]] = []
    for rep in (1, 2, 3):
        for group in recheck.RECHECK_GROUPS:
            expected.append(("start" if rep == 1 else "reset", group))
            expected.append(("storage", "reset"))
    assert events == expected
    assert len(recorder.calls) == 9
