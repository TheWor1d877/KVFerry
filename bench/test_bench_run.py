"""bench/run.py 的逐格验收、冒烟行核对与作废归因单测（D 号/R 号口径）。

run.py 顶层 `import config` 与 `import record` 指向 bench 目录同名模块。测试按路径
加载 bench/config.py、bench/record.py 并临时注册到 sys.modules，再加载 run.py；
导入的 loadgen 用轻量假模块顶替，避免拉起 vllm 依赖。fixture 退出即还原。
"""

from __future__ import annotations

import importlib.util
import json
import sys
import types
from pathlib import Path

import pytest

_BENCH_DIR = Path(__file__).resolve().parent


def _load_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _BENCH_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def bench_run():
    keys = ("config", "record", "loadgen", "bench_run")
    saved = {key: sys.modules.get(key) for key in keys}
    bench_config = _load_module("bench_config", "config.py")
    sys.modules["config"] = bench_config
    bench_record = _load_module("bench_record", "record.py")
    sys.modules["record"] = bench_record
    fake_loadgen = types.ModuleType("loadgen")
    fake_loadgen.load_registry = lambda tier: None
    fake_loadgen.EngineError = type("EngineError", (Exception,), {})
    fake_loadgen.GatewayError = type("GatewayError", (Exception,), {})
    sys.modules["loadgen"] = fake_loadgen
    module = _load_module("bench_run", "run.py")
    try:
        yield module
    finally:
        for key, value in saved.items():
            if value is None:
                sys.modules.pop(key, None)
            else:
                sys.modules[key] = value


def _run_args(**overrides):
    base = {
        "tier": "S",
        "group": "native",
        "cell": "p0-lenshort-low",
        "mode": "cold",
        "reps": 1,
        "kv_pool_gib": None,
        "replicas": None,
        "model_path": None,
        "port": None,
        "max_output_tokens": 128,
        "max_inflight": 0,
        "request_timeout_s": 1.0,
        "dry_run": False,
        "stage": "prod",
    }
    base.update(overrides)
    return types.SimpleNamespace(**base)


def _write_smoke_summary(bench_run, tier, group, cell, mode, valid_reps):
    path = bench_run.config.summary_path(tier, bench_run.config.RECHECK_STAGE_SMOKE)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "group,cell,mode,valid_reps\n"
        f"{group},{cell},{mode},{valid_reps}\n",
        encoding="utf-8",
    )
    return path


# ---- 作废归因分类 ----


def test_classify_valid_round_has_no_category(bench_run):
    attribution = bench_run.classify_round_attribution(True, [])
    assert attribution == {"category": None, "action": None, "items": []}


def test_classify_harness_reasons(bench_run):
    attribution = bench_run.classify_round_attribution(
        False, ["与同格上一轮对账不通过", "负载台先于引擎饱和"]
    )
    assert attribution["category"] == "harness"
    assert attribution["action"] == "修装置后重跑该轮"
    assert [item["category"] for item in attribution["items"]] == [
        "harness",
        "harness",
    ]


def test_classify_sut_reason(bench_run):
    attribution = bench_run.classify_round_attribution(
        False, ["请求完成数不足（error）"]
    )
    assert attribution["category"] == "sut"
    assert attribution["action"] == "重跑该轮"


# ---- 逐格验收汇总与按类别筛选 ----


def _sample_rounds(bench_run):
    return [
        {
            "mode": "cold",
            "rep": 1,
            "valid": True,
            "reasons": [],
            "run_dir": "a",
            "attribution": bench_run.classify_round_attribution(True, []),
        },
        {
            "mode": "cold",
            "rep": 2,
            "valid": False,
            "reasons": ["对账不通过"],
            "run_dir": "b",
            "attribution": bench_run.classify_round_attribution(
                False, ["对账不通过"]
            ),
        },
        {
            "mode": "hot",
            "rep": 1,
            "valid": False,
            "reasons": ["请求完成数不足 error"],
            "run_dir": "c",
            "attribution": bench_run.classify_round_attribution(
                False, ["请求完成数不足 error"]
            ),
        },
    ]


def test_build_cell_acceptance_counts_and_filter(bench_run):
    rounds = _sample_rounds(bench_run)
    acceptance = bench_run.build_cell_acceptance(
        "S", "native", "prod", "p0-lenshort-low", rounds
    )
    assert acceptance["total_rounds"] == 3
    assert acceptance["valid_rounds"] == 1
    assert acceptance["invalid_rounds"] == 2
    assert acceptance["accepted"] is False
    assert acceptance["invalid_by_category"] == {
        "sut": 1,
        "harness": 1,
        "mixed": 0,
    }
    assert [
        item["run_dir"]
        for item in bench_run.filter_invalid_rounds(rounds, "harness")
    ] == ["b"]
    assert [
        item["run_dir"] for item in bench_run.filter_invalid_rounds(rounds, "sut")
    ] == ["c"]
    assert [
        item["run_dir"] for item in bench_run.filter_invalid_rounds(rounds, "all")
    ] == ["b", "c"]


def test_write_cell_acceptance_roundtrip(bench_run, tmp_path):
    acceptance = bench_run.build_cell_acceptance(
        "S", "native", "prod", "p0-lenshort-low", []
    )
    path = bench_run.write_cell_acceptance(tmp_path / "cell", acceptance)
    assert path == tmp_path / "cell" / "accept.json"
    loaded = json.loads(path.read_text(encoding="utf-8"))
    assert loaded["cell"] == "p0-lenshort-low"
    assert loaded["accepted"] is False


# ---- 正式根冒烟行核对 ----


def test_find_missing_smoke_rows_when_no_summary(bench_run, monkeypatch, tmp_path):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    cells = bench_run.config.resolve_cells("p0-lenshort-low")
    missing = bench_run.find_missing_smoke_rows("S", "native", cells, ("cold",))
    assert missing == [("p0-lenshort-low", "cold")]


def test_find_missing_smoke_rows_pass_when_row_present(
    bench_run, monkeypatch, tmp_path
):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    _write_smoke_summary(bench_run, "S", "native", "p0-lenshort-low", "cold", 1)
    cells = bench_run.config.resolve_cells("p0-lenshort-low")
    assert bench_run.find_missing_smoke_rows("S", "native", cells, ("cold",)) == []


def test_cmd_run_blocks_prod_without_smoke_row(
    bench_run, monkeypatch, tmp_path, capsys
):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.setenv(bench_run.config.ENV_RECHECK_STAGE, "prod")
    args = _run_args(stage="prod")
    assert bench_run.cmd_run(args) == 2
    err = capsys.readouterr().err
    assert "冒烟根缺" in err
    assert "正式跑阻断" in err


def test_cmd_run_prod_passes_check_when_smoke_row_present(
    bench_run, monkeypatch, tmp_path
):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.setenv(bench_run.config.ENV_RECHECK_STAGE, "prod")
    _write_smoke_summary(bench_run, "S", "native", "p0-lenshort-low", "cold", 1)
    args = _run_args(stage="prod")
    engine_error = sys.modules["loadgen"].EngineError
    # 冒烟行齐备后不再被护栏阻断，继续走到副本登记检查（假 loadgen 返回 None）。
    with pytest.raises(engine_error):
        bench_run.cmd_run(args)


def test_cmd_run_dry_run_not_blocked_by_missing_smoke(
    bench_run, monkeypatch, tmp_path, capsys
):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.setenv(bench_run.config.ENV_RECHECK_STAGE, "prod")
    args = _run_args(stage="prod", dry_run=True)
    assert bench_run.cmd_run(args) == 0
    out = capsys.readouterr().out
    assert "stage=prod" in out