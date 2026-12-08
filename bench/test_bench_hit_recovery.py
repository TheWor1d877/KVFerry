"""命中率恢复窗口判定与 summary 收集的单测（D192）。

覆盖点：基线取升级完成前 baseline_n 个请求、逐窗命中率记录、恢复点与恢复
请求数、连续窗口计数中断清零、基线不完整不判定恢复、窗口缺读数记 None、
参数缺省取 config.hit_recovery_params()、恢复判定经 update_run_meta 写回
run_meta、collect 聚合把恢复请求数收进 summary 行。

模块加载口径同 test_bench_record.py：bench/config.py 以 "bench_recovery_config"
名进 sys.modules，运行阶段临时覆盖 "config"，fixture 退出即还原。
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

_BENCH_DIR = Path(__file__).resolve().parent
_BENCH_ALIASES = (
    "bench_recovery_config",
    "bench_recovery_record",
    "bench_recovery_hit",
    "bench_recovery_run",
)


def _load_bench_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _BENCH_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def bench():
    saved = sys.modules.get("config")
    bench_config = _load_bench_module("bench_recovery_config", "config.py")
    sys.modules["config"] = bench_config
    try:
        bench_record = _load_bench_module("bench_recovery_record", "record.py")
        bench_hit = _load_bench_module("bench_recovery_hit", "hit_recovery.py")
        bench_run = _load_bench_module("bench_recovery_run", "run.py")
        yield type(
            "Bench",
            (),
            {
                "config": bench_config,
                "record": bench_record,
                "hit": bench_hit,
                "run": bench_run,
            },
        )
    finally:
        for name in _BENCH_ALIASES:
            sys.modules.pop(name, None)
        if saved is None:
            sys.modules.pop("config", None)
        else:
            sys.modules["config"] = saved


def _hits(rates: list[float], n_input: int = 10) -> list[dict]:
    # cached_tokens 按 rate 折算成整数（n_input=10 时 cached 即命中比例）。
    return [
        {"n_input": n_input, "cached_tokens": round(rate * n_input)} for rate in rates
    ]


_PARAMS = {"baseline_n": 4, "window_w": 3, "threshold": 0.9, "consecutive_windows": 2}


# ---- 恢复判定主场景：基线、逐窗记录、恢复点与恢复请求数 ----


def test_judge_records_windows_and_recovery_point(bench):
    # 基线 hits[0:4] 命中率 0.5，required 0.45；窗口 1、2 不达，窗口 3、4
    # 连续达标判恢复，恢复点取窗口 4 末请求序号 16。
    rates = [0.5] * 4 + [0.2] * 3 + [0.3] * 3 + [0.5] * 3 + [0.5] * 3
    result = bench.hit.judge_hit_recovery(_hits(rates), 4, params=_PARAMS)
    assert result["baseline_hit_rate"] == 0.5
    assert result["required_hit_rate"] == 0.45
    assert result["params"] == _PARAMS
    assert [w["hit_rate"] for w in result["windows"]] == [0.2, 0.3, 0.5, 0.5]
    assert result["windows"][0]["start_index"] == 4
    assert result["windows"][0]["end_index"] == 7
    assert result["recovered"] is True
    assert result["recovered_at_index"] == 16
    assert result["recovery_requests"] == 12


def test_judge_streak_resets_on_failed_window(bench):
    # 窗口 3 达标、窗口 4 不达清零、窗口 5 达标只累计 1：连续 2 窗不成立，
    # 不判恢复。
    rates = [0.5] * 4 + [0.3] * 3 + [0.5] * 3 + [0.3] * 3 + [0.5] * 3 + [0.3] * 3
    result = bench.hit.judge_hit_recovery(_hits(rates), 4, params=_PARAMS)
    assert result["recovered"] is False
    assert result["recovered_at_index"] is None
    assert result["recovery_requests"] is None


def test_judge_incomplete_baseline_records_windows_only(bench):
    # 升级完成序号不足 baseline_n：基线不成立，恢复不判定，窗口命中率照记
    # （曲线可观测）。
    rates = [0.5] * 3 + [0.5] * 3
    result = bench.hit.judge_hit_recovery(_hits(rates), 3, params=_PARAMS)
    assert result["baseline_hit_rate"] is None
    assert result["required_hit_rate"] is None
    assert result["recovered"] is False
    assert len(result["windows"]) == 1
    assert result["windows"][0]["hit_rate"] == 0.5


def test_judge_window_with_missing_reads_is_none(bench):
    # 窗口内缺 cached_tokens 读数的窗口记 None：窗口 0 达标、窗口 1 缺读数
    # 连续计数清零、窗口 2 达标只累计 1，连续 2 窗不成立，不判恢复。
    rates = [0.5] * 4 + [0.5] * 3 + [0.5] * 3 + [0.5] * 3
    hits = _hits(rates)
    hits[9]["cached_tokens"] = None
    result = bench.hit.judge_hit_recovery(hits, 4, params=_PARAMS)
    assert result["windows"][0]["hit_rate"] == 0.5
    assert result["windows"][1]["hit_rate"] is None
    assert result["windows"][2]["hit_rate"] == 0.5
    assert result["recovered"] is False


def test_judge_default_params_from_config(bench):
    result = bench.hit.judge_hit_recovery([], 0)
    assert result["params"] == bench.config.hit_recovery_params()
    assert result["windows"] == []


# ---- 恢复判定写回 run_meta 与 collect 聚合 ----


def test_update_run_meta_writes_hit_recovery(bench, tmp_path):
    bench.record.init_round_tables(tmp_path)
    bench.record.write_run_meta(tmp_path, {"validity": {"valid": True}})
    verdict = {"recovery_requests": 12, "recovered_at_index": 16}
    path = bench.record.update_run_meta(tmp_path, {"hit_recovery": verdict})
    assert path == tmp_path / bench.record.RUN_META_FILE
    meta = bench.record.read_run_meta(tmp_path)
    assert meta["hit_recovery"] == verdict
    assert meta["validity"] == {"valid": True}


@pytest.fixture(autouse=True)
def _isolate_roots(monkeypatch, tmp_path):
    monkeypatch.setenv("KVFERRY_BENCH_DATA_ROOT", str(tmp_path / "data"))
    monkeypatch.delenv("KVFERRY_BENCH_RECHECK_STAGE", raising=False)


def _write_recovery_round(bench, tier, group, cell_id, mode, rep, recovery_requests):
    run_dir = bench.config.round_dir(tier, group, cell_id, mode, rep)
    bench.record.init_round_tables(run_dir)
    bench.record.write_run_meta(
        run_dir,
        {
            "tier": tier,
            "group": group,
            "cell": cell_id,
            "mode": mode,
            "validity": {"valid": True, "reasons": []},
            "metrics": {
                "hit_recovery": {
                    "recovered": True,
                    "recovered_at_index": 16,
                    "recovery_requests": recovery_requests,
                }
            },
        },
    )
    return run_dir


def test_aggregate_collects_recovery_requests_into_summary(bench):
    # 演练轮 run_meta 带恢复判定：collect 聚合后 summary 行出现恢复请求数。
    _write_recovery_round(bench, "S", "native", "p0-lenshort-low", "hot", 1, 12)
    _write_recovery_round(bench, "S", "native", "p0-lenshort-low", "hot", 2, 8)
    rows = bench.run.aggregate("S", None)
    assert len(rows) == 1
    assert rows[0]["group"] == "native"
    assert rows[0]["hit_recovery_requests"] == 10.0


def test_aggregate_leaves_recovery_requests_empty_without_verdict(bench):
    # 非演练轮 run_meta 无 hit_recovery 判定：summary 行该列留空。
    run_dir = bench.config.round_dir("S", "native", "p0-lenshort-low", "hot", 1)
    bench.record.init_round_tables(run_dir)
    bench.record.write_run_meta(
        run_dir,
        {
            "group": "native",
            "cell": "p0-lenshort-low",
            "mode": "hot",
            "validity": {"valid": True, "reasons": []},
            "metrics": {},
        },
    )
    rows = bench.run.aggregate("S", None)
    assert rows[0]["hit_recovery_requests"] is None
