"""轮内代价表库签名锁定的单测（D191）。

覆盖点：签名取表库根全部版本目录名与当前版本目录各文件的修改时刻与大小、
轮内文件变化与新版本目录落入都改变签名、根未配置或无版本目录签名跳过、
签名一致轮正常出数（valid 与 run_meta 记录锁定与观察值）、轮内签名变化整轮
移 quarantine 且 run_meta 记录签名与不一致时刻。

端到端用例用本地假网关与假副本 metrics 端点跑 loadgen.run_round，不依赖
GPU 与真实 vLLM。模块加载口径同 test_bench_loadgen.py：bench/config.py 以
"bench_sig_config" 名进 sys.modules，运行阶段临时覆盖 "config"，fixture
退出即还原。
"""

from __future__ import annotations

import importlib.util
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest

_BENCH_DIR = Path(__file__).resolve().parent
_BENCH_ALIASES = (
    "bench_sig_config",
    "bench_sig_record",
    "bench_sig_overlap",
    "bench_sig_loadgen",
)


def _load_bench_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _BENCH_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def bench():
    saved = {
        name: sys.modules.get(name) for name in ("config", "record", "overlap_groups")
    }
    bench_config = _load_bench_module("bench_sig_config", "config.py")
    sys.modules["config"] = bench_config
    try:
        bench_record = _load_bench_module("bench_sig_record", "record.py")
        sys.modules["record"] = bench_record
        bench_overlap = _load_bench_module("bench_sig_overlap", "overlap_groups.py")
        sys.modules["overlap_groups"] = bench_overlap
        bench_loadgen = _load_bench_module("bench_sig_loadgen", "loadgen.py")
        yield SimpleNamespace(
            config=bench_config, record=bench_record, loadgen=bench_loadgen
        )
    finally:
        for name in _BENCH_ALIASES:
            sys.modules.pop(name, None)
        for name, module in saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


@pytest.fixture(autouse=True)
def _isolate_roots(monkeypatch, tmp_path):
    monkeypatch.setenv("KVFERRY_BENCH_DATA_ROOT", str(tmp_path / "data"))
    monkeypatch.delenv("KVFERRY_BENCH_RECHECK_STAGE", raising=False)


# ---- 签名取值：版本目录名全集与当前版本目录各文件 ----


def _make_table_root(root: Path) -> Path:
    version = root / "20260101T000000Z"
    version.mkdir(parents=True)
    (version / "table.json").write_text("v1", encoding="utf-8")
    return root


def test_signature_covers_versions_and_current_files(bench, tmp_path, monkeypatch):
    table_root = _make_table_root(tmp_path / "table")
    (table_root / "20260101T000000Z" / "notes").mkdir()
    monkeypatch.setenv(bench.config.ENV_COST_TABLE_ROOT, str(table_root))
    signature = bench.loadgen.cost_table_signature()
    assert signature["versions"] == ["20260101T000000Z"]
    assert set(signature["current_files"]) == {"table.json"}
    entry = signature["current_files"]["table.json"]
    assert entry["size"] == 2
    assert entry["mtime_ns"] > 0


def test_signature_changes_on_file_write(bench, tmp_path, monkeypatch):
    table_root = _make_table_root(tmp_path / "table")
    monkeypatch.setenv(bench.config.ENV_COST_TABLE_ROOT, str(table_root))
    before = bench.loadgen.cost_table_signature()
    table = table_root / "20260101T000000Z" / "table.json"
    with open(table, "a", encoding="utf-8") as handle:
        handle.write("x")
    after = bench.loadgen.cost_table_signature()
    assert after != before


def test_signature_changes_on_new_version_dir(bench, tmp_path, monkeypatch):
    # 轮内落新表版本：版本目录名全集变化即签名不一致（D191 的轮内换表形态）。
    table_root = _make_table_root(tmp_path / "table")
    monkeypatch.setenv(bench.config.ENV_COST_TABLE_ROOT, str(table_root))
    before = bench.loadgen.cost_table_signature()
    (table_root / "20260202T000000Z").mkdir()
    (table_root / "20260202T000000Z" / "table.json").write_text("v2", encoding="utf-8")
    after = bench.loadgen.cost_table_signature()
    assert after != before
    assert after["versions"] == ["20260101T000000Z", "20260202T000000Z"]


@pytest.mark.parametrize(
    ("setup", "env"),
    [
        (lambda root: None, ""),
        (lambda root: None, "missing"),
        (lambda root: root.mkdir(), "junk"),
    ],
)
def test_signature_skipped_without_table_root(bench, tmp_path, monkeypatch, setup, env):
    # 根未配置、不可读或无版本目录：签名锁定跳过（None），轮次不因此作废。
    setup(tmp_path / "table")
    if env == "missing":
        monkeypatch.setenv(bench.config.ENV_COST_TABLE_ROOT, str(tmp_path / "nope"))
    elif env == "junk":
        monkeypatch.setenv(bench.config.ENV_COST_TABLE_ROOT, str(tmp_path / "table"))
    else:
        monkeypatch.delenv(bench.config.ENV_COST_TABLE_ROOT, raising=False)
    assert bench.loadgen.cost_table_signature() is None


# ---- run_round 端到端：签名一致正常出数、轮内变化整轮 quarantine ----


def _gateway_server(on_post=None):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            body = b'{"data":[]}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):  # noqa: N802
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                self.rfile.read(length)
            if on_post is not None:
                on_post()
            body = (
                b'data: {"choices":[{"text":"ok"}],"usage":{"prompt_tokens_details":'
                b'{"cached_tokens":1},"completion_tokens":1}}\n\n'
                b"data: [DONE]\n\n"
            )
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):  # 静默测试流量
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def _metrics_server():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            body = b"vllm:num_requests_waiting 0\n"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):  # 静默测试流量
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def _write_trace(bench, tmp_path, cell_id, n_requests=12):
    path = bench.config.trace_path("S", cell_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        json.dumps(
            {
                "prefix_ratio": 0.0,
                "length_tier": "short",
                "load_tier": "low",
                "model_tier": "S",
                "synthetic_ratio": 0.0,
                "n_requests": n_requests,
                "seed": 0,
            }
        )
    ]
    for index in range(n_requests):
        lines.append(
            json.dumps({"t_ms": 0, "n_input": 10, "session": index, "text": "x"})
        )
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _round_spec(bench, tmp_path, gateway_port, metrics_port, rep):
    return bench.loadgen.RoundSpec(
        tier="S",
        cell=bench.config.CELL_BY_ID["p0-lenshort-low"],
        mode="hot",
        group="native",
        rep=rep,
        kv_pool_gib=4,
        replicas=1,
        model_path=tmp_path / "model",
        port=8000,
        gateway=f"http://127.0.0.1:{gateway_port}",
        engine_ports=[metrics_port],
        group_params={},
    )


def test_run_round_signature_consistent_produces_numbers(bench, tmp_path, monkeypatch):
    table_root = _make_table_root(tmp_path / "table")
    monkeypatch.setenv(bench.config.ENV_COST_TABLE_ROOT, str(table_root))
    _write_trace(bench, tmp_path, "p0-lenshort-low")
    gateway = _gateway_server()
    metrics = _metrics_server()
    try:
        spec = _round_spec(
            bench, tmp_path, gateway.server_address[1], metrics.server_address[1], 1
        )
        result = bench.loadgen.run_round(spec)
    finally:
        gateway.shutdown()
        gateway.server_close()
        metrics.shutdown()
        metrics.server_close()
    assert result["valid"] is True
    assert result["reasons"] == []
    run_dir = bench.config.round_dir("S", "native", "p0-lenshort-low", "hot", 1)
    assert Path(result["run_dir"]) == run_dir
    meta = bench.record.read_run_meta(run_dir)
    signature = meta["cost_table_signature"]
    assert signature["locked"] is not None
    assert signature["locked"] == signature["observed"]
    assert "mismatch_at" not in signature
    assert meta["hit_recovery_params"] == bench.config.hit_recovery_params()
    assert set(meta["hit_recovery_params"]) == {
        "baseline_n",
        "window_w",
        "threshold",
        "consecutive_windows",
    }
    assert meta["validity"]["signature"]["ok"] is True
    assert meta["validity"]["valid"] is True
    assert len(meta["metrics"]["hit_series"]) == 12
    assert meta["metrics"]["hit_series"][0] == {"n_input": 10, "cached_tokens": 1}
    assert meta["metrics"]["n_completed"] == 12


def test_run_round_signature_mismatch_quarantines_round(bench, tmp_path, monkeypatch):
    table_root = _make_table_root(tmp_path / "table")
    monkeypatch.setenv(bench.config.ENV_COST_TABLE_ROOT, str(table_root))
    _write_trace(bench, tmp_path, "p0-lenshort-low")
    table_file = table_root / "20260101T000000Z" / "table.json"

    def drop_new_version():
        # 轮内落新表版本：请求处理中向表文件追加字节，模拟换表（D191）。
        with open(table_file, "a", encoding="utf-8") as handle:
            handle.write("drift")

    gateway = _gateway_server(on_post=drop_new_version)
    metrics = _metrics_server()
    try:
        spec = _round_spec(
            bench, tmp_path, gateway.server_address[1], metrics.server_address[1], 2
        )
        result = bench.loadgen.run_round(spec)
    finally:
        gateway.shutdown()
        gateway.server_close()
        metrics.shutdown()
        metrics.server_close()
    assert result["valid"] is False
    assert any("签名" in reason for reason in result["reasons"])
    quarantined = Path(result["run_dir"])
    assert quarantined.parent.name == "quarantine"
    assert quarantined.name == "hot-2"
    meta = bench.record.read_run_meta(quarantined)
    signature = meta["cost_table_signature"]
    assert signature["locked"] != signature["observed"]
    assert signature["locked"]["versions"] == ["20260101T000000Z"]
    assert signature["observed"]["current_files"]["table.json"]["size"] > 2
    assert isinstance(signature["mismatch_at"], str) and signature["mismatch_at"]
    assert meta["validity"]["signature"]["ok"] is False
    assert meta["validity"]["valid"] is False
    assert not bench.config.round_dir(
        "S", "native", "p0-lenshort-low", "hot", 2
    ).exists()
