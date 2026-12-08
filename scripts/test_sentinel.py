"""作废哨兵判据、增量基线与进程终止的单测（D8、D13、D179）。

覆盖点：Prometheus 文本解析与 token/deferred 读数、文件增量与截断处理、产物行
result=failed 与 HTTP 500、引擎致命栈的 EngineCore 限定与停机噪音排除、bench
console Traceback、显存阈值、请求滞留与 deferred 持续时长、进度信号只认产物与
token（engine 日志与 sample 周期行不计入）、SIGTERM 到 SIGKILL 的终止路径、
哨兵日志字段与 CLI/env 配置。
"""

from __future__ import annotations

import importlib.util
import json
import signal
import sys
from pathlib import Path

_SCRIPTS = Path(__file__).resolve().parent


def _load_sentinel():
    spec = importlib.util.spec_from_file_location(
        "sentinel_test_module", _SCRIPTS / "sentinel.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("sentinel_test_module", module)
    spec.loader.exec_module(module)
    return module


sentinel = _load_sentinel()


def _config(tmp_path, **kwargs):
    """测试用配置：默认不拉 metrics、不查显存，避免外部依赖。"""
    run_dir = Path(kwargs.pop("run_dir", tmp_path / "run"))
    run_dir.mkdir(parents=True, exist_ok=True)
    defaults = {
        "run_dir": run_dir,
        "sentinel_log": tmp_path / "sentinel.log",
        "state_path": None,
        "metrics_url": "",
        "gpu_enabled": False,
        "startup_grace_s": 0.0,
        "stall_s": 60.0,
    }
    defaults.update(kwargs)
    return sentinel.SentinelConfig(**defaults)


def _deferred_metrics(count: float) -> str:
    return f'vllm:num_requests_waiting_by_reason{{reason="deferred"}} {count}\n'


# ---- Prometheus 解析与关键读数 ----


def test_parse_metrics_labels_and_token_total():
    text = "\n".join(
        [
            "# HELP vllm:prompt_tokens_total 累计 prompt token",
            'vllm:prompt_tokens_total{model="m"} 30',
            'vllm:prompt_tokens_total{model="n"} 12',
            'vllm:generation_tokens_total{model="m"} 7',
            "vllm:num_requests_waiting 3",
            "坏行",
        ]
    )
    metrics = sentinel.parse_metrics(text)
    assert sentinel.sum_metric(metrics, "vllm:prompt_tokens_total") == 42
    assert sentinel.token_total(metrics) == 49
    assert sentinel.waiting_total(metrics) == 3


def test_token_total_uses_present_series_only():
    prompt_only = sentinel.parse_metrics("vllm:prompt_tokens_total 5\n")
    assert sentinel.token_total(prompt_only) == 5
    assert sentinel.token_total(sentinel.parse_metrics("")) is None


def test_deferred_waiting_reads_reason_label():
    text = (
        'vllm:num_requests_waiting_by_reason{reason="deferred"} 2\n'
        'vllm:num_requests_waiting_by_reason{reason="waiting"} 9\n'
    )
    metrics = sentinel.parse_metrics(text)
    assert sentinel.deferred_waiting(metrics) == 2
    assert (
        sentinel.deferred_waiting(
            sentinel.parse_metrics("vllm:num_requests_waiting 2\n")
        )
        is None
    )


# ---- 文件增量 ----


def test_read_increment_resumes_and_resets_on_truncate(tmp_path):
    path = tmp_path / "loadgen.log"
    path.write_text("a\nb\n", encoding="utf-8")
    first, offset = sentinel.read_increment(path, 0)
    assert first == "a\nb\n"
    path.write_text("c\n", encoding="utf-8")
    second, offset = sentinel.read_increment(path, offset)
    assert second == "c\n"
    assert sentinel.read_increment(path, offset)[0] == ""


def test_read_increment_keeps_partial_line(tmp_path):
    path = tmp_path / "loadgen.log"
    path.write_text("完整\n半", encoding="utf-8")
    text, offset = sentinel.read_increment(path, 0)
    assert text == "完整\n"
    with open(path, "a", encoding="utf-8") as handle:
        handle.write("行\n")
    text, offset = sentinel.read_increment(path, offset)
    assert text == "半行\n"


# ---- 产物行判据 ----


def test_find_product_hits_result_failed():
    rows = [{"event": "done", "request_id": "r1", "result": "failed"}]
    hits = sentinel.find_product_hits(Path("connector_ledger.jsonl"), rows)
    assert hits == [
        (
            sentinel.CONDITION_RESULT_FAILED,
            "connector_ledger.jsonl request_id=r1 result=failed",
        )
    ]


def test_find_product_hits_http_500_only_on_failure_rows():
    failed = [
        {
            "event": "request_done",
            "request_id": "r2",
            "completed": False,
            "error": "HTTP 500: b'boom'",
        }
    ]
    hits = sentinel.find_product_hits(Path("loadgen.log"), failed)
    assert [condition for condition, _ in hits] == [sentinel.CONDITION_HTTP_500]
    ok = [{"event": "request_done", "request_id": "r3", "completed": True, "error": ""}]
    assert sentinel.find_product_hits(Path("loadgen.log"), ok) == []


def test_text_has_http_500_requires_http_context():
    assert sentinel.text_has_http_500("请求返回 HTTP 500")
    assert sentinel.text_has_http_500("status_code=500")
    assert not sentinel.text_has_http_500("处理了 500 个 token")


# ---- 致命栈 ----


def test_engine_fatal_requires_enginecore():
    fatal = "\n".join(
        [
            "Traceback (most recent call last):",
            '  File "engine.py", line 12, in run',
            "EngineCore pid=42 调度断言失败",
            "AssertionError: bad state",
        ]
    )
    assert sentinel.find_engine_fatal(fatal) is not None
    assert (
        sentinel.find_engine_fatal("Traceback (most recent call last):\n  File x\nboom")
        is None
    )


def test_engine_fatal_excludes_shutdown_noise():
    noise = "\n".join(
        [
            "Traceback (most recent call last):",
            '  File "vllm/v1/engine/async_llm.py", line 9, in output_handler',
            "EngineCore pid=42 正在收尾",
            "EngineDeadError: engine process died",
            "[shutdown] 停机",
        ]
    )
    assert sentinel.find_engine_fatal(noise) is None


def test_bench_traceback_mark():
    assert sentinel.has_traceback("Traceback (most recent call last):\n  boom")
    assert not sentinel.has_traceback("全部完成")


# ---- 显存 ----


def test_parse_nvidia_smi_takes_max_ratio():
    parsed = sentinel.parse_nvidia_smi("1024, 8192\n4096, 8192\n")
    assert parsed == {"used_mib": 5120, "total_mib": 16384, "ratio": 0.5}
    assert sentinel.parse_nvidia_smi("没有读数") is None


def test_vram_threshold_hits(tmp_path):
    config = _config(tmp_path, stall_s=10**9, startup_grace_s=10**9)
    state = sentinel.init_state(config, 0.0)
    hit = sentinel.run_cycle(
        config,
        state,
        1.0,
        metrics_text="",
        gpu={"ratio": 0.96, "used_mib": 100, "total_mib": 104},
        run_alive=True,
    )
    assert hit is not None
    assert hit.conditions == [sentinel.CONDITION_VRAM]
    assert hit.counts["gpu_used_ratio"] == 0.96


def test_vram_below_threshold_no_hit(tmp_path):
    config = _config(tmp_path, stall_s=10**9, startup_grace_s=10**9)
    state = sentinel.init_state(config, 0.0)
    hit = sentinel.run_cycle(
        config,
        state,
        1.0,
        metrics_text="",
        gpu={"ratio": 0.5, "used_mib": 50, "total_mib": 100},
        run_alive=True,
    )
    assert hit is None


# ---- 基线与进度 ----


def test_baseline_ignores_history_then_detects_new_failure(tmp_path):
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    log_path = run_dir / "loadgen.log"
    log_path.write_text(
        json.dumps({"event": "done", "result": "failed"}) + "\n", encoding="utf-8"
    )
    config = _config(tmp_path, run_dir=run_dir, stall_s=10**9)
    state = sentinel.init_state(config, 100.0)
    assert (
        sentinel.run_cycle(config, state, 1060.0, metrics_text="", run_alive=True)
        is None
    )
    with open(log_path, "a", encoding="utf-8") as handle:
        handle.write(
            json.dumps({"event": "done", "request_id": "r9", "result": "failed"}) + "\n"
        )
    hit = sentinel.run_cycle(config, state, 1120.0, metrics_text="", run_alive=True)
    assert hit is not None
    assert hit.conditions == [sentinel.CONDITION_RESULT_FAILED]
    assert "r9" in hit.details[0]


def test_stall_respects_startup_grace(tmp_path):
    config = _config(tmp_path, stall_s=60.0, startup_grace_s=120.0)
    state = sentinel.init_state(config, 0.0)
    assert (
        sentinel.run_cycle(config, state, 100.0, metrics_text="", run_alive=True)
        is None
    )
    hit = sentinel.run_cycle(config, state, 181.0, metrics_text="", run_alive=True)
    assert hit is not None
    assert hit.conditions == [sentinel.CONDITION_STALL]


def test_token_growth_resets_stall(tmp_path):
    config = _config(tmp_path, stall_s=60.0)
    state = sentinel.init_state(config, 0.0)
    sentinel.run_cycle(
        config,
        state,
        10.0,
        metrics_text="vllm:prompt_tokens_total 100\n",
        run_alive=True,
    )
    assert (
        sentinel.run_cycle(
            config,
            state,
            50.0,
            metrics_text="vllm:prompt_tokens_total 200\n",
            run_alive=True,
        )
        is None
    )
    assert (
        sentinel.run_cycle(
            config,
            state,
            109.0,
            metrics_text="vllm:prompt_tokens_total 200\n",
            run_alive=True,
        )
        is None
    )
    hit = sentinel.run_cycle(
        config,
        state,
        111.0,
        metrics_text="vllm:prompt_tokens_total 200\n",
        run_alive=True,
    )
    assert hit is not None
    assert hit.conditions == [sentinel.CONDITION_STALL]
    assert hit.counts["tokens_total"] == 200


def test_product_completion_resets_stall(tmp_path):
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    config = _config(tmp_path, run_dir=run_dir, stall_s=60.0)
    state = sentinel.init_state(config, 0.0)
    log_path = run_dir / "loadgen.log"
    with open(log_path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps({"event": "request_done", "completed": True}) + "\n")
    sentinel.run_cycle(config, state, 10.0, metrics_text="", run_alive=True)
    assert (
        sentinel.run_cycle(config, state, 69.0, metrics_text="", run_alive=True) is None
    )
    hit = sentinel.run_cycle(config, state, 71.0, metrics_text="", run_alive=True)
    assert hit is not None
    assert hit.conditions == [sentinel.CONDITION_STALL]


def test_periodic_sample_rows_do_not_count_progress(tmp_path):
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    config = _config(tmp_path, run_dir=run_dir, stall_s=60.0)
    state = sentinel.init_state(config, 0.0)
    log_path = run_dir / "loadgen.log"
    with open(log_path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps({"event": "sample", "queue_len": 3}) + "\n")
    assert (
        sentinel.run_cycle(config, state, 31.0, metrics_text="", run_alive=True) is None
    )
    with open(log_path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps({"event": "sample", "queue_len": 4}) + "\n")
    hit = sentinel.run_cycle(config, state, 61.0, metrics_text="", run_alive=True)
    assert hit is not None
    assert hit.conditions == [sentinel.CONDITION_STALL]


def test_engine_log_growth_does_not_count_progress(tmp_path):
    engine_log = tmp_path / "engine-8000.log"
    engine_log.write_text("INFO EngineCore 启动\n", encoding="utf-8")
    config = _config(tmp_path, engine_logs=[engine_log], stall_s=60.0)
    state = sentinel.init_state(config, 0.0)
    with open(engine_log, "a", encoding="utf-8") as handle:
        handle.write("INFO EngineCore gear threshold 每秒刷屏\n")
    assert (
        sentinel.run_cycle(config, state, 31.0, metrics_text="", run_alive=True) is None
    )
    with open(engine_log, "a", encoding="utf-8") as handle:
        handle.write("INFO EngineCore gear threshold 每秒刷屏\n")
    hit = sentinel.run_cycle(config, state, 61.0, metrics_text="", run_alive=True)
    assert hit is not None
    assert hit.conditions == [sentinel.CONDITION_STALL]


def test_console_growth_counts_progress_and_traceback(tmp_path):
    console = tmp_path / "bench-console.log"
    config = _config(tmp_path, bench_console=console, stall_s=60.0)
    state = sentinel.init_state(config, 0.0)
    console.write_text("开始回放\n", encoding="utf-8")
    sentinel.run_cycle(config, state, 10.0, metrics_text="", run_alive=True)
    assert (
        sentinel.run_cycle(config, state, 69.0, metrics_text="", run_alive=True) is None
    )
    with open(console, "a", encoding="utf-8") as handle:
        handle.write("Traceback (most recent call last):\n  boom\n")
    hit = sentinel.run_cycle(config, state, 71.0, metrics_text="", run_alive=True)
    assert hit is not None
    assert sentinel.CONDITION_BENCH_TRACEBACK in hit.conditions


# ---- deferred 持续时长 ----


def test_deferred_stall_duration(tmp_path):
    config = _config(tmp_path, stall_s=10**9, deferred_s=60.0)
    state = sentinel.init_state(config, 0.0)
    sentinel.run_cycle(
        config, state, 0.0, metrics_text=_deferred_metrics(2), run_alive=True
    )
    assert (
        sentinel.run_cycle(
            config, state, 59.0, metrics_text=_deferred_metrics(2), run_alive=True
        )
        is None
    )
    hit = sentinel.run_cycle(
        config, state, 60.0, metrics_text=_deferred_metrics(2), run_alive=True
    )
    assert hit is not None
    assert hit.conditions == [sentinel.CONDITION_DEFERRED_STALL]
    assert hit.counts["deferred_waiting"] == 2


def test_deferred_timer_resets_when_count_drops(tmp_path):
    config = _config(tmp_path, stall_s=10**9, deferred_s=60.0)
    state = sentinel.init_state(config, 0.0)
    sentinel.run_cycle(
        config, state, 0.0, metrics_text=_deferred_metrics(2), run_alive=True
    )
    sentinel.run_cycle(
        config, state, 30.0, metrics_text=_deferred_metrics(0), run_alive=True
    )
    sentinel.run_cycle(
        config, state, 40.0, metrics_text=_deferred_metrics(1), run_alive=True
    )
    assert (
        sentinel.run_cycle(
            config, state, 99.0, metrics_text=_deferred_metrics(1), run_alive=True
        )
        is None
    )
    hit = sentinel.run_cycle(
        config, state, 100.0, metrics_text=_deferred_metrics(1), run_alive=True
    )
    assert hit is not None
    assert hit.conditions == [sentinel.CONDITION_DEFERRED_STALL]


# ---- 进程终止 ----


def _fake_process(escalate: bool):
    proc = {"alive": True, "signals": [], "now": 0.0}

    def kill(pid, sig):
        proc["signals"].append(sig)
        if sig == signal.SIGKILL:
            proc["alive"] = False
        elif sig == signal.SIGTERM and not escalate:
            proc["alive"] = False

    def sleep(seconds):
        proc["now"] += seconds

    return proc, kill, sleep


def test_terminate_pid_graceful():
    proc, kill, sleep = _fake_process(escalate=False)
    action = sentinel.terminate_pid(
        42,
        30.0,
        kill_fn=kill,
        alive_fn=lambda pid: proc["alive"],
        sleep_fn=sleep,
        clock_fn=lambda: proc["now"],
    )
    assert action["action"] == "terminated"
    assert proc["signals"] == [signal.SIGTERM]


def test_terminate_pid_escalates_to_sigkill():
    proc, kill, sleep = _fake_process(escalate=True)
    action = sentinel.terminate_pid(
        42,
        2.0,
        kill_fn=kill,
        alive_fn=lambda pid: proc["alive"],
        sleep_fn=sleep,
        clock_fn=lambda: proc["now"],
    )
    assert proc["signals"] == [signal.SIGTERM, signal.SIGKILL]
    assert action["signals"] == ["SIGTERM", "SIGKILL"]


def test_terminate_pid_observed_and_already_exited():
    observed = sentinel.terminate_pid(42, 1.0, enabled=False)
    assert observed["action"] == "observed"
    exited = sentinel.terminate_pid(42, 1.0, alive_fn=lambda pid: False)
    assert exited["action"] == "already_exited"
    assert sentinel.terminate_pid(None, 1.0)["action"] == "observed"


# ---- 状态、日志与 CLI ----


def test_state_roundtrip_keeps_offsets_and_tokens():
    state = sentinel.SentinelState(
        offsets={"a": 3},
        completions=2,
        tokens=None,
        last_progress_ts=5.0,
        started_ts=1.0,
        deferred_since=None,
        polls=4,
    )
    restored = sentinel.state_from_dict(
        json.loads(json.dumps(sentinel.state_to_dict(state)))
    )
    assert restored.offsets == {"a": 3}
    assert restored.completions == 2
    assert restored.tokens is None
    assert restored.polls == 4


def test_init_state_applies_baseline_override(tmp_path):
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    log_path = run_dir / "loadgen.log"
    log_path.write_text("历史\n", encoding="utf-8")
    config = _config(tmp_path, run_dir=run_dir, baseline_offsets={str(log_path): 7})
    state = sentinel.init_state(config, 5.0)
    assert state.offsets[str(log_path)] == 7
    assert state.started_ts == 5.0


def test_append_sentinel_log_fields(tmp_path):
    log_path = tmp_path / "sentinel.log"
    sentinel.append_sentinel_log(
        log_path,
        {
            "ts": "2026-12-05T00:00:00Z",
            "event": "invalidated",
            "conditions": ["stall"],
            "counts": {"completions": 3},
        },
    )
    row = json.loads(log_path.read_text(encoding="utf-8").splitlines()[-1])
    assert row["event"] == "invalidated"
    assert row["conditions"] == ["stall"]
    assert row["counts"] == {"completions": 3}


def test_baseline_offsets_parse_rejects_bad_input():
    parsed = sentinel.parse_baseline_offsets(["/tmp/a.log=12"])
    assert parsed == {"/tmp/a.log": 12}
    for bad in ("/tmp/a.log", "/tmp/a.log=x", "/tmp/a.log=-1"):
        try:
            sentinel.parse_baseline_offsets([bad])
        except ValueError:
            continue
        raise AssertionError(f"应拒绝 {bad}")


def test_cli_env_defaults(monkeypatch, tmp_path):
    monkeypatch.setenv("KVFERRY_SENTINEL_RUN_DIR", str(tmp_path / "run"))
    monkeypatch.setenv("KVFERRY_SENTINEL_INTERVAL_S", "30")
    monkeypatch.setenv("KVFERRY_SENTINEL_ENGINE_LOGS", "/tmp/e1.log,/tmp/e2.log")
    args = sentinel.build_parser().parse_args([])
    config = sentinel.config_from_args(args)
    assert str(config.run_dir) == str(tmp_path / "run")
    assert config.interval_s == 30.0
    assert [str(path) for path in config.engine_logs] == ["/tmp/e1.log", "/tmp/e2.log"]
    assert config.sentinel_log == config.run_dir / "sentinel.log"


def test_main_once_requires_run_dir():
    assert sentinel.main(["--once"]) == 2


def test_main_once_writes_invalidation_after_new_failure(tmp_path):
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    log_path = run_dir / "loadgen.log"
    log_path.write_text(
        json.dumps({"event": "done", "result": "failed"}) + "\n", encoding="utf-8"
    )
    common = [
        "--run-dir",
        str(run_dir),
        "--metrics-url",
        "",
        "--disable-vram",
        "--once",
    ]
    assert sentinel.main(common) == 0
    with open(log_path, "a", encoding="utf-8") as handle:
        handle.write(
            json.dumps({"event": "done", "request_id": "r7", "result": "failed"}) + "\n"
        )
    assert sentinel.main(common) == 2
    rows = [
        json.loads(line)
        for line in (run_dir / "sentinel.log").read_text(encoding="utf-8").splitlines()
    ]
    assert rows[0]["event"] == "start"
    invalidated = [row for row in rows if row["event"] == "invalidated"]
    assert len(invalidated) == 1
    assert invalidated[0]["conditions"] == [sentinel.CONDITION_RESULT_FAILED]
    assert "poll" in invalidated[0]["counts"]
    assert invalidated[0]["action"]["action"] == "observed"
