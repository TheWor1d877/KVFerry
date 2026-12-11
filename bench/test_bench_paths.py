"""bench 产物路径按 stage 分根的单测。

目标结构（冻结约定）：bench 根取 data_root 的父目录，其下 data/、prod/、smoke/
三个顶层目录；data 层存跨 run 复用的共享数据（traces、source），prod 与 smoke
内部同构（runs/recheck/logs/summary/procs）。覆盖点：三顶层按约定生成、prod 与
smoke 同格同组态同轮的目录互不冲突、stage 缺省读 KVFERRY_BENCH_RECHECK_STAGE
且显式传参覆盖、未知 stage 报错、traces 恒落共享层，以及 record 通路（作废轮
隔离、逐轮汇总遍历、同格上一轮对账）只在所属 stage 根内动作。
模块加载口径同 test_bench_record.py：bench/config.py 以 "bench_paths_config"
名进 sys.modules，运行阶段临时覆盖 "config"，fixture 退出即还原。
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

_BENCH_DIR = Path(__file__).resolve().parent
_BENCH_ALIASES = ("bench_paths_config", "bench_paths_record")


def _load_bench_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _BENCH_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def bench():
    saved = sys.modules.get("config")
    bench_config = _load_bench_module("bench_paths_config", "config.py")
    sys.modules["config"] = bench_config
    try:
        bench_record = _load_bench_module("bench_paths_record", "record.py")
        from types import SimpleNamespace

        yield SimpleNamespace(config=bench_config, record=bench_record)
    finally:
        for name in _BENCH_ALIASES:
            sys.modules.pop(name, None)
        if saved is None:
            sys.modules.pop("config", None)
        else:
            sys.modules["config"] = saved


@pytest.fixture(autouse=True)
def _isolate_roots(monkeypatch, tmp_path):
    # 每个用例独立的 bench 根：数据根指 tmp_path/data，产物根即 tmp_path 下的
    # prod/ 与 smoke/；stage 缺省 prod，用例内显式覆盖。
    monkeypatch.setenv("KVFERRY_BENCH_DATA_ROOT", str(tmp_path / "data"))
    monkeypatch.delenv("KVFERRY_BENCH_RECHECK_STAGE", raising=False)


# runs 层目录段取组态名（D232），轮次目录名取态值；对账与隔离在组态目录内。
TIER, GROUP, CELL, MODE, REP = "M", "kvferry-cold", "p0-lenshort-low", "cold", 1


# ---- 三顶层目录按约定生成 ----


def test_bench_root_holds_three_top_levels(bench, tmp_path):
    config = bench.config
    assert config.data_root() == tmp_path / "data"
    assert config.bench_root() == tmp_path
    assert config.stage_root("prod") == tmp_path / "prod"
    assert config.stage_root("smoke") == tmp_path / "smoke"
    assert config.stage_root(None) == tmp_path / "prod"


# ---- prod 与 smoke 同格同组态同轮目录互不冲突 ----


def test_round_dir_never_collides_across_stages(bench, tmp_path):
    config = bench.config
    prod = config.round_dir(TIER, GROUP, CELL, MODE, REP, "prod")
    smoke = config.round_dir(TIER, GROUP, CELL, MODE, REP, "smoke")
    assert prod == tmp_path / "prod" / "runs" / TIER / GROUP / CELL / f"{MODE}-{REP}"
    assert smoke == tmp_path / "smoke" / "runs" / TIER / GROUP / CELL / f"{MODE}-{REP}"
    assert prod != smoke
    shared = tmp_path / "data"
    assert shared not in prod.parents
    assert shared not in smoke.parents


# ---- 各产物函数按 stage 分根 ----


def test_stage_functions_follow_explicit_stage(bench, tmp_path):
    config = bench.config
    assert config.runs_root(TIER, "smoke") == tmp_path / "smoke" / "runs" / TIER
    assert config.cell_dir(TIER, GROUP, CELL, "smoke") == (
        tmp_path / "smoke" / "runs" / TIER / GROUP / CELL
    )
    assert config.quarantine_dir(TIER, GROUP, CELL, "smoke") == (
        tmp_path / "smoke" / "runs" / TIER / GROUP / CELL / "quarantine"
    )
    assert config.summary_path(TIER, "smoke") == (
        tmp_path / "smoke" / "summary" / TIER / "summary.csv"
    )
    assert (
        config.procs_path(TIER, "smoke")
        == tmp_path / "smoke" / "procs" / f"{TIER}.json"
    )
    assert config.logs_dir(TIER, "smoke") == tmp_path / "smoke" / "logs" / TIER


def test_stage_default_reads_env_and_explicit_overrides(bench, tmp_path, monkeypatch):
    config = bench.config
    monkeypatch.setenv("KVFERRY_BENCH_RECHECK_STAGE", "smoke")
    assert config.runs_root(TIER) == tmp_path / "smoke" / "runs" / TIER
    assert config.summary_path(TIER).parent.parent == tmp_path / "smoke" / "summary"
    assert config.logs_dir(TIER) == tmp_path / "smoke" / "logs" / TIER
    assert config.procs_path(TIER) == tmp_path / "smoke" / "procs" / f"{TIER}.json"
    assert config.round_dir(TIER, GROUP, CELL, MODE, REP) == (
        tmp_path / "smoke" / "runs" / TIER / GROUP / CELL / f"{MODE}-{REP}"
    )
    # 显式传参覆盖环境变量：对照入口（recheck --stage）走这条路。
    assert config.runs_root(TIER, "prod") == tmp_path / "prod" / "runs" / TIER


def test_stage_root_rejects_unknown_stage(bench):
    config = bench.config
    with pytest.raises(ValueError, match="未知对照阶段"):
        config.stage_root("bad")
    with pytest.raises(ValueError, match="未知对照阶段"):
        config.runs_root(TIER, "bad")
    with pytest.raises(ValueError, match="未知对照阶段"):
        config.stage_root("  ")


# ---- 共享数据层回归：traces 恒落 data 层，不受 stage 影响 ----


def test_traces_stay_in_data_layer(bench, tmp_path, monkeypatch):
    config = bench.config
    monkeypatch.setenv("KVFERRY_BENCH_RECHECK_STAGE", "smoke")
    assert config.traces_dir(TIER) == tmp_path / "data" / "traces" / TIER
    assert config.trace_path(TIER, CELL) == (
        tmp_path / "data" / "traces" / TIER / f"trace-{CELL}.jsonl"
    )


# ---- record 通路：作废隔离、逐轮遍历与对账只在所属 stage 根内 ----


def _write_valid_round(bench, stage):
    run_dir = bench.config.round_dir(TIER, GROUP, CELL, MODE, REP, stage)
    bench.record.init_round_tables(run_dir)
    bench.record.write_run_meta(
        run_dir,
        {
            "tier": TIER,
            "group": GROUP,
            "cell": CELL,
            "mode": MODE,
            "rep": REP,
            "metrics": {"n_completed": 6},
            "validity": {"valid": True},
        },
    )
    return run_dir


def test_move_to_quarantine_per_stage(bench, monkeypatch):
    config, record = bench.config, bench.record
    prod_dir = _write_valid_round(bench, "prod")
    smoke_dir = _write_valid_round(bench, "smoke")
    # record 通路自身不持有 stage：作废隔离与轮目录一样经 config 缺省链读
    # 环境变量，切环境变量即切根。
    monkeypatch.setenv("KVFERRY_BENCH_RECHECK_STAGE", "prod")
    moved_prod = record.move_to_quarantine(prod_dir, TIER, GROUP, CELL)
    monkeypatch.setenv("KVFERRY_BENCH_RECHECK_STAGE", "smoke")
    moved_smoke = record.move_to_quarantine(smoke_dir, TIER, GROUP, CELL)
    assert (
        moved_prod == config.quarantine_dir(TIER, GROUP, CELL, "prod") / prod_dir.name
    )
    assert (
        moved_smoke
        == config.quarantine_dir(TIER, GROUP, CELL, "smoke") / smoke_dir.name
    )
    assert moved_prod != moved_smoke


def test_iter_round_metas_scans_only_own_stage(bench, monkeypatch):
    config, record = bench.config, bench.record
    _write_valid_round(bench, "prod")
    _write_valid_round(bench, "smoke")
    monkeypatch.setenv("KVFERRY_BENCH_RECHECK_STAGE", "prod")
    prod_metas = list(record.iter_round_metas(TIER))
    monkeypatch.setenv("KVFERRY_BENCH_RECHECK_STAGE", "smoke")
    smoke_metas = list(record.iter_round_metas(TIER))
    assert len(prod_metas) == 1
    assert str(prod_metas[0][0]).startswith(str(config.stage_root("prod")))
    assert len(smoke_metas) == 1
    assert str(smoke_metas[0][0]).startswith(str(config.stage_root("smoke")))


def test_find_previous_round_within_stage(bench, monkeypatch):
    config, record = bench.config, bench.record
    for stage in ("prod", "smoke"):
        run_dir = config.round_dir(TIER, GROUP, CELL, MODE, 1, stage)
        record.init_round_tables(run_dir)
        record.write_run_meta(
            run_dir,
            {
                "group": GROUP,
                "cell": CELL,
                "mode": MODE,
                "rep": 1,
                "metrics": {"n_completed": 6},
                "validity": {"valid": True},
            },
        )
    # prod 的 rep2 对账找 prod 的 rep1，smoke 的 rep2 对账找 smoke 的 rep1，
    # 同 cell/mode/rep 的两份 rep1 轮目录互不串用。
    monkeypatch.setenv("KVFERRY_BENCH_RECHECK_STAGE", "prod")
    previous_prod = record.find_previous_round(TIER, GROUP, CELL, MODE, 2)
    monkeypatch.setenv("KVFERRY_BENCH_RECHECK_STAGE", "smoke")
    previous_smoke = record.find_previous_round(TIER, GROUP, CELL, MODE, 2)
    assert previous_prod is not None
    assert previous_smoke is not None


def test_round_meta_roundtrip_keeps_tables(bench):
    record = bench.record
    run_dir = _write_valid_round(bench, "smoke")
    meta = record.read_run_meta(run_dir)
    assert meta["metrics"]["n_completed"] == 6
    assert (run_dir / "decision.jsonl").is_file()
    assert meta["validity"]["valid"] is True

def test_iter_valid_round_metas_keeps_valid_and_order(bench, monkeypatch):
    # 组内有效轮枚举（D10 组内对账口径）：无效轮与 quarantine 不计，序号升序。
    config, record = bench.config, bench.record
    monkeypatch.setenv("KVFERRY_BENCH_RECHECK_STAGE", "prod")
    for rep, valid in ((1, True), (2, False), (3, True)):
        run_dir = config.round_dir(TIER, GROUP, CELL, MODE, rep, "prod")
        record.init_round_tables(run_dir)
        record.write_run_meta(
            run_dir,
            {
                "group": GROUP,
                "cell": CELL,
                "mode": MODE,
                "rep": rep,
                "metrics": {"n_completed": 6, "ttft_p50_ms": 10.0 * rep},
                "validity": {"valid": valid},
            },
        )
    metas = record.iter_valid_round_metas(TIER, GROUP, CELL, MODE)
    assert [meta["rep"] for _, meta in metas] == [1, 3]
    assert [meta["metrics"]["ttft_p50_ms"] for _, meta in metas] == [10.0, 30.0]
    assert all((round_dir / "run_meta.json").is_file() for round_dir, _ in metas)
    # 冷热互不串：warm 态枚举为空。
    assert record.iter_valid_round_metas(TIER, GROUP, CELL, "warm") == []
