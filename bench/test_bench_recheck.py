"""决策误差复核对照驱动的装置自测（步骤 7）。

覆盖驱动编排与全部硬断言触发路径：fake 引擎钩子与 fake 轮产物注入（不依赖
GPU 与真实 vLLM），断言触发即 HardAssertionError 且编排立即终止（不再进入
后续轮次、不产出报告）。模块加载口径同 test_bench_record.py：bench/config.py
以 "bench_recheck_config" 名进 sys.modules，运行阶段临时覆盖 "config"，
fixture 退出即还原。
"""

from __future__ import annotations

import importlib.util
import json
import sys
from dataclasses import replace
from pathlib import Path

import pytest

_BENCH_DIR = Path(__file__).resolve().parent
_BENCH_ALIASES = (
    "bench_recheck_config",
    "bench_recheck_record",
    "bench_recheck_recheck",
)


def _load_bench_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _BENCH_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def recheck():
    saved = {name: sys.modules.get(name) for name in ("config", "record")}
    bench_config = _load_bench_module("bench_recheck_config", "config.py")
    sys.modules["config"] = bench_config
    try:
        bench_record = _load_bench_module("bench_recheck_record", "record.py")
        sys.modules["record"] = bench_record
        yield _load_bench_module("bench_recheck_recheck", "recheck.py")
    finally:
        for name in _BENCH_ALIASES:
            sys.modules.pop(name, None)
        for name, module in saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


IDS = [f"req-{i:03d}" for i in range(6)]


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


def _art(recheck, group, rep, *, ttft=None, actions=None, source="bypass", sha="trace-0", n_planned=6, n_completed=6):
    ttft_ms = {rid: (ttft[rid] if ttft else 100.0 + 10.0 * i) for i, rid in enumerate(IDS)}
    decisions = {
        rid: {"action": (actions[rid] if actions else "retrieve"), "source": source}
        for rid in IDS
    }
    return recheck.RepArtifacts(
        group=group,
        rep=rep,
        n_planned=n_planned,
        n_completed=n_completed,
        ttft_ms=ttft_ms,
        decisions=decisions,
        trace_sha256=sha,
    )


def _happy_script(recheck):
    """全齐基线：req-000 决策选错边（损失 100ms）、req-004 两强制中位相等
    记 tie、req-005 三轮决策动作无唯一众数记不稳定。"""
    fetch = {"req-000": 50.0, "req-001": 200.0, "req-002": 200.0, "req-003": 200.0, "req-004": 80.0, "req-005": 60.0}
    recompute = {"req-000": 150.0, "req-001": 100.0, "req-002": 100.0, "req-003": 100.0, "req-004": 80.0, "req-005": 90.0}
    actions = {
        "req-000": ["recompute", "recompute", "recompute"],
        "req-001": ["recompute", "recompute", "recompute"],
        "req-002": ["recompute", "recompute", "recompute"],
        "req-003": ["recompute", "recompute", "recompute"],
        "req-004": ["retrieve", "retrieve", "retrieve"],
        "req-005": ["retrieve", "recompute", "not_retrievable"],
    }
    script = {}
    for rep in (1, 2, 3):
        script[("kvferry", rep)] = _art(
            recheck, "kvferry", rep,
            actions={rid: actions[rid][rep - 1] for rid in IDS},
            source="arbiter",
        )
        script[("fetch-all", rep)] = _art(
            recheck, "fetch-all", rep, ttft=fetch, actions={rid: "retrieve" for rid in IDS}
        )
        script[("recompute-all", rep)] = _art(
            recheck, "recompute-all", rep, ttft=recompute,
            actions={rid: "recompute" for rid in IDS},
        )
    return script


class _ScriptedRunner:
    def __init__(self, script):
        self.script = dict(script)
        self.calls = []

    def __call__(self, group, rep):
        self.calls.append((group, rep))
        return self.script.pop((group, rep))


def _run_expect_hard(recheck, tmp_path, script, code):
    hook_calls = []

    def hook(group, rep):
        hook_calls.append((group, rep))

    runner = _ScriptedRunner(script)
    with pytest.raises(recheck.HardAssertionError) as excinfo:
        recheck.run_recheck(
            _plan(recheck), engine_hook=hook, round_runner=runner, root=tmp_path
        )
    assert excinfo.value.code == code
    assert f"硬断言 {code}" in str(excinfo.value)
    return hook_calls, runner


# ---- 正常通过：编排顺序、对照统计与报告落盘 ----


def test_run_recheck_happy_path_writes_report(recheck, tmp_path):
    hook_calls = []

    def hook(group, rep):
        hook_calls.append((group, rep))

    runner = _ScriptedRunner(_happy_script(recheck))
    summary = recheck.run_recheck(
        _plan(recheck), engine_hook=hook, round_runner=runner, root=tmp_path
    )
    assert hook_calls == [
        (group, rep) for rep in (1, 2, 3) for group in recheck.RECHECK_GROUPS
    ]
    assert summary["n_requests"] == 6
    assert summary["n_mismatch"] == 2
    assert summary["mismatch_ratio"] == pytest.approx(1 / 3)
    assert summary["loss_p50_ms"] == pytest.approx(100.0)
    assert summary["loss_p99_ms"] == pytest.approx(100.0)
    assert summary["assertions"] == {str(code): "ok" for code in range(1, 7)}
    assert set(summary["groups"]) == set(recheck.RECHECK_GROUPS)
    assert set(summary["runs"]) == set(recheck.RECHECK_GROUPS)
    report_dir = Path(summary["report_dir"])
    rows = [
        json.loads(line)
        for line in (report_dir / "alignment.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    assert len(rows) == 6
    by_id = {row["request_id"]: row for row in rows}
    assert by_id["req-000"]["best_edge"] == "retrieve"
    assert by_id["req-000"]["decision_action"] == "recompute"
    assert by_id["req-000"]["mismatch"] is True
    assert by_id["req-000"]["loss_ms"] == pytest.approx(100.0)
    assert by_id["req-001"]["best_edge"] == "recompute"
    assert by_id["req-001"]["mismatch"] is False
    assert by_id["req-001"]["loss_ms"] == 0.0
    assert by_id["req-004"]["best_edge"] == "tie"
    assert by_id["req-004"]["mismatch"] is False
    assert by_id["req-004"]["loss_ms"] == 0.0
    assert by_id["req-005"]["decision_action"] is None
    assert by_id["req-005"]["mismatch"] is True
    assert by_id["req-005"]["loss_ms"] is None
    report = json.loads((report_dir / "report.json").read_text(encoding="utf-8"))
    assert report["groups"]["fetch-all"]["ttft_p50_ms"] is not None
    assert report["groups"]["recompute-all"]["ttft_p99_ms"] is not None
    assert report["runs"]["kvferry"]["1"]["n_completed"] == 6


# ---- 断言 5：完成数不等于发送数，首轮即终止 ----


def test_conservation_violation_terminates(recheck, tmp_path):
    script = _happy_script(recheck)
    script[("kvferry", 1)] = replace(script[("kvferry", 1)], n_completed=4)
    hook_calls, _ = _run_expect_hard(recheck, tmp_path, script, recheck.ASSERT_CONSERVATION)
    assert hook_calls == [("kvferry", 1)]
    assert not (tmp_path / "recheck").exists()


# ---- 断言 1：三遍组同 rep 完成数不一致，rep 收齐即终止 ----


def test_completed_counts_unequal_terminates(recheck, tmp_path):
    script = _happy_script(recheck)
    script[("fetch-all", 1)] = replace(
        script[("fetch-all", 1)], n_planned=4, n_completed=4
    )
    hook_calls, _ = _run_expect_hard(
        recheck, tmp_path, script, recheck.ASSERT_COMPLETED_COUNTS_EQUAL
    )
    assert len(hook_calls) == 3


# ---- 断言 2：强制组逐请求缺行，缺失请求按组单独列出 ----


def test_missing_alignment_row_terminates(recheck, tmp_path):
    script = _happy_script(recheck)
    ttft = {k: v for k, v in script[("fetch-all", 2)].ttft_ms.items() if k != "req-004"}
    script[("fetch-all", 2)] = replace(script[("fetch-all", 2)], ttft_ms=ttft)
    hook_calls, _ = _run_expect_hard(recheck, tmp_path, script, recheck.ASSERT_ALIGNMENT_COMPLETE)
    assert len(hook_calls) == 9
    assert not (tmp_path / "recheck").exists()


def test_alignment_missing_normal_rep_terminates(recheck, tmp_path):
    script = _happy_script(recheck)
    ttft = {k: v for k, v in script[("kvferry", 2)].ttft_ms.items() if k != "req-003"}
    script[("kvferry", 2)] = replace(script[("kvferry", 2)], ttft_ms=ttft)
    hook_calls, _ = _run_expect_hard(recheck, tmp_path, script, recheck.ASSERT_ALIGNMENT_COMPLETE)
    assert len(hook_calls) == 9


def test_decision_missing_row_terminates(recheck, tmp_path):
    script = _happy_script(recheck)
    decisions = {
        k: v for k, v in script[("kvferry", 3)].decisions.items() if k != "req-002"
    }
    script[("kvferry", 3)] = replace(script[("kvferry", 3)], decisions=decisions)
    hook_calls, _ = _run_expect_hard(recheck, tmp_path, script, recheck.ASSERT_ALIGNMENT_COMPLETE)
    assert len(hook_calls) == 9


# ---- 断言 3：负 TTFT 立即终止 ----


def test_negative_ttft_terminates(recheck, tmp_path):
    script = _happy_script(recheck)
    ttft = dict(script[("recompute-all", 2)].ttft_ms)
    ttft["req-000"] = -5.0
    script[("recompute-all", 2)] = replace(script[("recompute-all", 2)], ttft_ms=ttft)
    hook_calls, _ = _run_expect_hard(recheck, tmp_path, script, recheck.ASSERT_TTFT_SANE)
    assert len(hook_calls) == 6


# ---- 断言 4：强制组 bypass 覆盖率不足与空决策记录 ----


def test_bypass_coverage_insufficient_terminates(recheck, tmp_path):
    script = _happy_script(recheck)
    decisions = dict(script[("fetch-all", 1)].decisions)
    decisions["req-001"] = {"action": "retrieve", "source": "arbiter"}
    script[("fetch-all", 1)] = replace(script[("fetch-all", 1)], decisions=decisions)
    hook_calls, _ = _run_expect_hard(recheck, tmp_path, script, recheck.ASSERT_BYPASS_COVERAGE)
    assert len(hook_calls) == 2


def test_bypass_empty_decisions_terminates(recheck, tmp_path):
    script = _happy_script(recheck)
    script[("recompute-all", 3)] = replace(script[("recompute-all", 3)], decisions={})
    hook_calls, _ = _run_expect_hard(recheck, tmp_path, script, recheck.ASSERT_BYPASS_COVERAGE)
    assert len(hook_calls) == 9


# ---- 断言 6：轨迹指纹不一致，不进入后续轮次 ----


def test_trace_fingerprint_mismatch_terminates(recheck, tmp_path):
    script = _happy_script(recheck)
    script[("recompute-all", 1)] = replace(
        script[("recompute-all", 1)], trace_sha256="trace-9"
    )
    hook_calls, _ = _run_expect_hard(
        recheck, tmp_path, script, recheck.ASSERT_TRACE_REPRODUCIBLE
    )
    assert len(hook_calls) == 3


# ---- 轮产物解析：run_meta、loadgen.log 与决策记录末行覆盖 ----


def test_collect_rep_artifacts_parses_run_dir(recheck, tmp_path):
    run_dir = tmp_path / "hot-1"
    recheck.record.init_round_tables(run_dir)
    recheck.record.write_run_meta(
        run_dir,
        {
            "metrics": {"n_planned": 3, "n_completed": 2},
            "trace_sha256": "sha-x",
        },
    )
    events = [
        {"event": "round_start", "round": "hot-1"},
        {"event": "request_done", "request_id": "r1", "ttft_ms": 12.5},
        {"event": "request_done", "request_id": "r2", "ttft_ms": None},
        "not-json",
        {"event": "sample", "queue_len": 1},
        {"event": "request_done", "request_id": "r1", "ttft_ms": 13.5},
    ]
    log_path = run_dir / recheck.LOADGEN_LOG_FILE
    with open(log_path, "w", encoding="utf-8") as handle:
        for event in events:
            if isinstance(event, str):
                handle.write(event + "\n")
            else:
                handle.write(recheck.record.jsonl_line(event))
    recheck.record.append_decision(
        run_dir,
        {"session": "s", "request_id": "r1", "action": "retrieve", "source": "arbiter"},
    )
    recheck.record.append_decision(
        run_dir,
        {
            "session": "s",
            "request_id": "r1",
            "action": "retrieve",
            "source": "arbiter",
            "ttft_ms": 123,
        },
    )
    art = recheck.collect_rep_artifacts(run_dir, "kvferry", 1)
    assert (art.group, art.rep) == ("kvferry", 1)
    assert (art.n_planned, art.n_completed) == (3, 2)
    assert art.trace_sha256 == "sha-x"
    assert art.ttft_ms == {"r1": 13.5}
    assert set(art.decisions) == {"r1"}
    assert art.decisions["r1"]["ttft_ms"] == 123


# ---- 报告目录：已存在拒绝覆盖 ----


def test_report_dir_rejects_existing(recheck, tmp_path):
    plan = _plan(recheck)
    explicit = tmp_path / "explicit"
    explicit.mkdir()
    with pytest.raises(RuntimeError, match="拒绝覆盖"):
        recheck.report_dir(tmp_path, plan, explicit=explicit)
    stamp_dir = recheck.report_dir(tmp_path, plan)
    stamp_dir.mkdir(parents=True)
    with pytest.raises(RuntimeError, match="拒绝覆盖"):
        recheck.report_dir(tmp_path, plan)


# ---- config.stage_root：冒烟根与正式根按 bench 根分树 ----


def test_stage_root_stage_split(recheck, monkeypatch, tmp_path):
    monkeypatch.setenv(recheck.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    assert (
        recheck.config.stage_root(recheck.config.RECHECK_STAGE_PROD)
        == tmp_path / "prod"
    )
    assert (
        recheck.config.stage_root(recheck.config.RECHECK_STAGE_SMOKE)
        == tmp_path / "smoke"
    )
    with pytest.raises(ValueError, match="未知对照阶段"):
        recheck.config.stage_root("bad")


def test_stage_root_env_default(recheck, monkeypatch, tmp_path):
    monkeypatch.setenv(recheck.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.delenv(recheck.config.ENV_RECHECK_STAGE, raising=False)
    assert recheck.config.stage_root() == tmp_path / "prod"
    monkeypatch.setenv(recheck.config.ENV_RECHECK_STAGE, recheck.config.RECHECK_STAGE_SMOKE)
    assert recheck.config.stage_root() == tmp_path / "smoke"

# ---- 守恒缺口：run_meta 失败分类进产物视图与断言明细 ----


def test_collect_failed_causes_and_conservation_detail(recheck, tmp_path):
    run_dir = tmp_path / "hot-1"
    recheck.record.init_round_tables(run_dir)
    recheck.record.write_run_meta(
        run_dir,
        {
            "metrics": {
                "n_planned": 30,
                "n_completed": 15,
                "n_failed": 15,
                "n_failed_by_cause": {"gateway_no_healthy_upstream": 15},
            },
            "trace_sha256": "sha-y",
        },
    )
    art = recheck.collect_rep_artifacts(run_dir, "kvferry", 1)
    assert art.failed_by_cause == {"gateway_no_healthy_upstream": 15}
    with pytest.raises(recheck.HardAssertionError) as excinfo:
        recheck.assert_conservation(
            art.n_planned,
            art.n_completed,
            group="kvferry",
            rep=1,
            failed_by_cause=art.failed_by_cause,
        )
    assert excinfo.value.code == recheck.ASSERT_CONSERVATION
    assert "gateway_no_healthy_upstream" in str(excinfo.value)


def test_run_recheck_conservation_detail_carries_cause(recheck, tmp_path):
    script = _happy_script(recheck)
    script[("kvferry", 1)] = replace(
        script[("kvferry", 1)],
        n_completed=4,
        failed_by_cause={"gateway_no_healthy_upstream": 2},
    )
    hook_calls = []

    def hook(group, rep):
        hook_calls.append((group, rep))

    with pytest.raises(recheck.HardAssertionError) as excinfo:
        recheck.run_recheck(
            _plan(recheck), engine_hook=hook, round_runner=_ScriptedRunner(script), root=tmp_path
        )
    assert "gateway_no_healthy_upstream" in str(excinfo.value)
    assert hook_calls == [("kvferry", 1)]