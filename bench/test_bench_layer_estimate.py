"""固定开销账推算自测（R77）。

覆盖推算核心算式（手算样例对账）、层数与表缺失的 skipped 口径（不给拍脑
袋层数的推算值）、对照报告推算节的落位。加载口径同 test_bench_layer_metrics.py：
config 以别名进 sys.modules，fixture 退出即还原。
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

_BENCH_DIR = Path(__file__).resolve().parent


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
        for name in (
            "config",
            "record",
            "overlap_groups",
            "recheck",
            "layer_metrics",
            "loadgen",
        )
    }
    bench_config = _load_bench_module("bench_le_config", "config.py")
    sys.modules["config"] = bench_config
    try:
        bench_record = _load_bench_module("bench_le_record", "record.py")
        sys.modules["record"] = bench_record
        _load_bench_module("bench_le_overlap", "overlap_groups.py")
        sys.modules["overlap_groups"] = sys.modules["bench_le_overlap"]
        bench_layer_metrics = _load_bench_module("layer_metrics", "layer_metrics.py")
        sys.modules["layer_metrics"] = bench_layer_metrics
        bench_recheck = _load_bench_module("recheck", "recheck.py")
        sys.modules["recheck"] = bench_recheck
        bench_loadgen = _load_bench_module("loadgen", "loadgen.py")
        sys.modules["loadgen"] = bench_loadgen
        bench_estimate = _load_bench_module("layer_estimate", "layer_estimate.py")
        sys.modules["layer_estimate"] = bench_estimate
        bench_layered = _load_bench_module("layered_check_le", "layered_check.py")
        yield SimpleNamespace(
            config=bench_config,
            record=bench_record,
            estimate=bench_estimate,
            layered=bench_layered,
        )
    finally:
        for name, module in saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


_ACCOUNT_INPUT = dict(
    n_layers=28,
    bytes_per_token=114688,
    prefix_tokens=3327,
    bandwidth_bps=10 * 1024**3,
    fixed_cost_s=5e-05,
    t2_per_token_s=3e-06,
)


def test_estimate_account_hand_computed(bench):
    # 手算样例对账（p50-lenmid 首请求 3327 token）：单层 KV 13 MiB 级、单层
    # 计算与交付毫秒级、交付主导（计算被覆盖）、收益约主干两成。
    account = bench.estimate.estimate_account(**_ACCOUNT_INPUT)
    assert account["layer_kv_mib"] == pytest.approx(12.99, abs=0.02)
    assert account["layer_compute_ms"] == pytest.approx(0.356, abs=0.001)
    assert account["layer_xfer_ms"] == pytest.approx(1.319, abs=0.002)
    assert account["layer_exposed_wait_ms"] == pytest.approx(0.963, abs=0.002)
    assert account["total_xfer_ms"] == pytest.approx(35.53, abs=0.05)
    assert account["backbone_ms"] == pytest.approx(45.51, abs=0.05)
    assert account["layered_ms"] == pytest.approx(35.53, abs=0.05)
    assert account["gain_ms"] == pytest.approx(9.98, abs=0.05)
    assert account["gain_pct"] == pytest.approx(21.9, abs=0.2)
    assert account["layer_amplified_fixed_ms"] == pytest.approx(1.4, abs=0.001)
    # 单层固定开销占单层交付约 3.8%：口径为单层 fixed 除以单层交付。
    assert account["fixed_share_pct"] == pytest.approx(3.79, abs=0.05)


def test_estimate_skipped_without_layers(bench, monkeypatch):
    # 层数未注入整节 skipped：不给拍脑袋层数的推算值。
    monkeypatch.delenv(bench.config.ENV_KV_SPEC_NUM_LAYERS, raising=False)
    section = bench.estimate.build_estimate_section(
        {"p50-lenmid-low": [{"n_input": 3327}]}
    )
    assert "skipped" in section
    assert bench.config.ENV_KV_SPEC_NUM_LAYERS in section["skipped"]
    assert section["cells"] == {}


def test_estimate_skipped_on_missing_table(bench, monkeypatch, tmp_path):
    # 层数注入但表目录缺失：skipped 记原因，不崩、不静默产缺输入的推算值。
    monkeypatch.setenv(bench.config.ENV_KV_SPEC_NUM_LAYERS, "28")
    monkeypatch.setenv(bench.config.ENV_COST_TABLE_ROOT, str(tmp_path))
    monkeypatch.setenv(bench.config.ENV_COST_TABLE_VERSION, "20990101T000000Z")
    section = bench.estimate.build_estimate_section(
        {"p50-lenmid-low": [{"n_input": 3327}]}
    )
    assert "skipped" in section


def test_estimate_table_values_loaded(bench, tmp_path):
    # 表值读取：t1 tcp-remote 节与 t2 prefill-only 档位取最接近前缀的一档。
    table_dir = tmp_path / "20990101T000000Z"
    table_dir.mkdir()
    (table_dir / "t1_fetch.json").write_text(
        json.dumps(
            {
                "t1": {
                    "tcp-remote": {
                        "bandwidth_gib_s_median": 10,
                        "fixed_cost_s_median": 5e-05,
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    (table_dir / "t2_recompute.json").write_text(
        json.dumps(
            {
                "t2": {
                    "prefill-only": {
                        "1024": {"per_token_s_median": 1.8e-06},
                        "4096": {"per_token_s_median": 3e-06},
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    values = bench.estimate.load_table_values(table_dir)
    assert values["t1"]["bandwidth_gib_s_median"] == 10
    # 3327 token 取 4096 档（最近邻）。
    assert bench.estimate._median_per_token(values["t2_tiers"], 3327) == pytest.approx(
        3e-06
    )


def test_report_carries_estimate_section(bench, tmp_path, monkeypatch):
    # 推算节落对照报告：run_layered_check 传入 estimate_section 时写进
    # report.json（fake 钩子与 fake 轮产物，不依赖 GPU）。
    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    plan = bench.layered.LayeredPlan(
        tier="S",
        cells=tuple(
            bench.config.parse_cell(c) for c in ("p50-lenmid-low", "p50-lenmid-high")
        ),
        model_path=tmp_path / "model",
        kv_pool_gib=2,
        replicas=1,
        port=8000,
        gateway="http://127.0.0.1:9000",
        engine_ports=(8000,),
        mode="warm",
        reps=1,
    )
    estimate = {"n_layers": 28, "cells": {}}

    def runner(cell, group, rep):
        from test_bench_layer_metrics import _write_round_artifacts

        _write_round_artifacts(bench, tmp_path, group, cell.cell_id, n_completed=3)
        return {
            "valid": True,
            "reasons": [],
            "run_dir": str(
                bench.config.round_dir("S", group, cell.cell_id, "warm", rep)
            ),
        }

    summary = bench.layered.run_layered_check(
        plan,
        engine_hook=lambda cell, group, rep: None,
        round_runner=runner,
        root=tmp_path / "bench-root",
        estimate_section=estimate,
    )
    assert summary["estimate"] == estimate
    report = json.loads((Path(summary["report_dir"]) / "report.json").read_text())
    assert report["estimate"] == estimate
