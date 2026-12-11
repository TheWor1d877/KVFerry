"""重叠与串行两组配置与报告测试（D101、D102）。

模块加载沿 test_bench_config/test_bench_record 的按路径模式：bench 目录无
__init__.py，config 以 bench_config 名按路径加载，运行期临时覆盖
sys.modules["config"] 供 overlap_groups/run/record 加载，fixture 退出即还原。
占比口径函数消费 kvferry_connector.metrics（D101 单点），导入路径由
overlap_groups 注入。构造三时刻行与步时间区间按 D101 手算样例给值。
"""

from __future__ import annotations

import dataclasses
import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

_BENCH_DIR = Path(__file__).resolve().parent
_ROOT = _BENCH_DIR.parent


def _load_bench_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _BENCH_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def bench():
    saved = sys.modules.get("config")
    bench_config = _load_bench_module("bench_config_m5", "config.py")
    sys.modules["config"] = bench_config
    try:
        record = _load_bench_module("bench_record_m5", "record.py")
        overlap_groups = _load_bench_module("bench_overlap_groups", "overlap_groups.py")
        run = _load_bench_module("bench_run_m5", "run.py")
        yield SimpleNamespace(
            config=bench_config,
            record=record,
            overlap_groups=overlap_groups,
            run=run,
        )
    finally:
        if saved is None:
            sys.modules.pop("config", None)
        else:
            sys.modules["config"] = saved


# ---- 两组配置：组注册、与 kvferry 一致、开关承载（D102） ----


def test_overlap_and_serial_groups_registered(bench):
    og = bench.overlap_groups
    assert og.OVERLAP_GROUP in bench.config.GROUPS
    assert og.SERIAL_GROUP in bench.config.GROUPS
    assert bench.config.resolve_group("overlap") == "overlap"
    assert bench.config.resolve_group("serial") == "serial"


def test_group_spec_matches_kvferry(bench):
    # 两组组配置与 kvferry 组一致（D102）：存储、取回策略、预算需求、offload
    # 与依赖表逐键同值。
    base_spec = bench.config.GROUP_SPEC["kvferry"]
    base_deps = bench.config.GROUP_DEPENDENCIES["kvferry"]
    for group in ("overlap", "serial"):
        spec = bench.config.GROUP_SPEC[group]
        for key in (
            "storage",
            "fetch_policy",
            "needs_fetch_budget",
            "needs_connector_budget",
            "offload",
        ):
            assert spec[key] == base_spec[key], f"{group}.{key}"
        assert bench.config.GROUP_DEPENDENCIES[group] == base_deps


def test_overlap_switch_in_group_config(bench):
    # 开关承载在 bench 组配置（D102）：overlap 组 on、serial 组 off；非两组
    # 无开关语义。
    og = bench.overlap_groups
    assert og.overlap_mode("overlap") == "on"
    assert og.overlap_mode("serial") == "off"
    assert og.overlap_enabled("overlap") is True
    assert og.overlap_enabled("serial") is False
    with pytest.raises(ValueError):
        og.overlap_mode("kvferry")
    with pytest.raises(ValueError):
        og.overlap_mode("native")


def test_switch_passed_via_launch_params_not_connector_keys(bench):
    # 开关经组启动参数传引擎副本（D102），且不进 connector 配置键（无新键）。
    connector_dir = str(_ROOT / "connector")
    if connector_dir not in sys.path:
        sys.path.insert(0, connector_dir)
    from kvferry_connector.config import TransferConfig

    names = {field.name for field in dataclasses.fields(TransferConfig)}
    assert not any("overlap" in name for name in names)
    assert bench.config.group_launch_params("overlap")["overlap-mode"] == "on"
    assert bench.config.group_launch_params("serial")["overlap-mode"] == "off"
    assert "overlap-mode" not in bench.config.group_launch_params("kvferry")


def test_groups_share_same_trace(bench):
    # 两组共用同一批轨迹（D102）：轨迹按 tier 与格生成，不按组区分。
    og = bench.overlap_groups
    cell = "p0-lenshort-low"
    assert og.shared_trace_path("overlap", "S", cell) == bench.config.trace_path(
        "S", cell
    )
    assert og.shared_trace_path("overlap", "S", cell) == og.shared_trace_path(
        "serial", "S", cell
    )
    with pytest.raises(ValueError):
        og.shared_trace_path("kvferry", "S", cell)


# ---- 逐请求占比标注与落盘（D101） ----

# 手算样例：窗口 [100, 300)，步区间交 40+80+20=140，占比 0.7（D101）。
_SPANS = [(80, 140), (140, 220), (280, 340)]


def _write_overlap_rows(bench, run_dir, staging_split=False):
    base = {
        "arrived_ms": 0,
        "fetch_start_ms": 100,
        "released_ms": 300,
        "window_ms": 200,
    }
    bench.record.append_jsonl(
        run_dir / "overlap.jsonl",
        {"request_id": "r1", "mode": "overlap", "staging": "pinned", **base},
    )
    bench.record.append_jsonl(
        run_dir / "overlap.jsonl",
        {"request_id": "r2", "mode": "serial", "staging": "pinned", **base},
    )
    if staging_split:
        bench.record.append_jsonl(
            run_dir / "overlap.jsonl",
            {
                "request_id": "r3",
                "mode": "overlap",
                "staging": "pageable",
                **base,
            },
        )


def test_annotate_rows_and_rewrite(bench, tmp_path):
    og = bench.overlap_groups
    run_dir = tmp_path / "cold-1"
    run_dir.mkdir()
    _write_overlap_rows(bench, run_dir)
    rows = og.load_overlap_rows(run_dir)
    annotated = og.annotate_rows(rows, _SPANS)
    # 重叠行：分子 140、窗口 200，占比 0.7（D101）。
    assert annotated[0]["overlap_ms"] == 140
    assert annotated[0]["ratio"] == pytest.approx(0.7)
    # 串行口径（D102）：窗口内无计算步，重叠时长与占比零。
    assert annotated[1]["ratio"] == 0.0
    assert annotated[1]["overlap_ms"] == 0
    og.rewrite_overlap_table(run_dir, annotated)
    reread = og.load_overlap_rows(run_dir)
    assert reread[0]["ratio"] == pytest.approx(0.7)
    assert reread[0]["overlap_ms"] == 140
    assert reread[1]["ratio"] == 0.0


def test_load_step_spans(bench, tmp_path):
    og = bench.overlap_groups
    run_dir = tmp_path

    # (时刻, 步长) 换算 [时刻-步长, 时刻)；步长非正的样本跳过（D88 同口径）。
    bench.record.append_jsonl(
        run_dir / "steps.jsonl", {"monotonic_ms": 140, "step_ms": 60}
    )
    bench.record.append_jsonl(
        run_dir / "steps.jsonl", {"monotonic_ms": 220, "step_ms": 80}
    )
    bench.record.append_jsonl(
        run_dir / "steps.jsonl", {"monotonic_ms": 300, "step_ms": 0}
    )
    assert og.load_step_spans(run_dir) == [(80, 140), (140, 220)]
    assert og.load_step_spans(tmp_path / "nope") == []


# ---- 轮级聚合与 pinned/pageable 分报（D101、D102） ----


def _split_rows():
    # pinned 两行加权 (50+60)/(100+300)=0.275（非占比均值 0.35，D101）；
    # pageable 一行 30/300=0.1；ttft 分报各自独立。
    return [
        {
            "request_id": "r1",
            "mode": "overlap",
            "staging": "pinned",
            "window_ms": 100,
            "overlap_ms": 50,
            "ratio": 0.5,
            "ttft_ms": 120.0,
        },
        {
            "request_id": "r2",
            "mode": "overlap",
            "staging": "pinned",
            "window_ms": 300,
            "overlap_ms": 60,
            "ratio": 0.2,
            "ttft_ms": 240.0,
        },
        {
            "request_id": "r3",
            "mode": "overlap",
            "staging": "pageable",
            "window_ms": 300,
            "overlap_ms": 30,
            "ratio": 0.1,
            "ttft_ms": 90.0,
        },
    ]


def test_summarize_round_weighted_and_split(bench):
    og = bench.overlap_groups
    summary = og.summarize_round(_split_rows())
    assert summary["overlap_ratio"] == pytest.approx(0.275)
    assert summary["overlap_ratio_pageable"] == pytest.approx(0.1)
    assert summary["ttft_pinned_ms"] == [120.0, 240.0]
    assert summary["ttft_p50_pinned_ms"] == pytest.approx(180.0)
    assert summary["ttft_p90_pinned_ms"] == pytest.approx(228.0)
    assert summary["ttft_pageable_ms"] == [90.0]
    assert summary["ttft_p50_pageable_ms"] == pytest.approx(90.0)


def test_serial_round_summary_zero(bench):
    # 串行轮（D102 对照点）：逐请求占比零，轮级加权值零，TTFT 照常出数。
    og = bench.overlap_groups
    rows = [
        {
            "request_id": "r1",
            "mode": "serial",
            "staging": "pinned",
            "window_ms": 200,
            "overlap_ms": 0,
            "ratio": 0.0,
            "ttft_ms": 100.0,
        }
    ]
    summary = og.summarize_round(rows)
    assert summary["overlap_ratio"] == 0.0
    assert summary["ttft_p50_pinned_ms"] == pytest.approx(100.0)


def test_summarize_empty_round(bench):
    summary = bench.overlap_groups.summarize_round([])
    assert summary["overlap_ratio"] is None
    assert summary["overlap_ratio_pageable"] is None
    assert summary["ttft_p50_pinned_ms"] is None


def test_collect_round_metrics_end_to_end(bench, tmp_path):
    og = bench.overlap_groups
    run_dir = tmp_path / "cold-1"
    run_dir.mkdir()
    # 三时刻表无行：未采集返回空 dict，报告字段维持未采集。
    assert og.collect_round_metrics(run_dir) == {}
    _write_overlap_rows(bench, run_dir, staging_split=True)
    bench.record.append_jsonl(
        run_dir / "steps.jsonl", {"monotonic_ms": 140, "step_ms": 60}
    )
    bench.record.append_jsonl(
        run_dir / "steps.jsonl", {"monotonic_ms": 220, "step_ms": 80}
    )
    bench.record.append_jsonl(
        run_dir / "steps.jsonl", {"monotonic_ms": 340, "step_ms": 60}
    )
    summary = og.collect_round_metrics(run_dir, {"r1": 120.0, "r2": 240.0, "r3": 90.0})
    assert summary["overlap_collected"] is True
    # pinned 口径两行按窗口时长加权（D101）：r1 重叠行 140/200=0.7 与 r2 串行
    # 行 0/200=0，轮值 (140+0)/(200+200)=0.35；pageable 行单行 0.7。
    assert summary["overlap_ratio"] == pytest.approx(0.35)
    assert summary["overlap_ratio_pageable"] == pytest.approx(0.7)
    assert summary["ttft_p50_pinned_ms"] == pytest.approx(180.0)
    # 占比逐请求落盘（D101）：回写后的表带 ratio 与 ttft_ms。
    reread = og.load_overlap_rows(run_dir)
    assert [row["request_id"] for row in reread] == ["r1", "r2", "r3"]
    assert reread[0]["ratio"] == pytest.approx(0.7)
    assert reread[1]["ratio"] == 0.0
    assert reread[0]["ttft_ms"] == 120.0


# ---- 报告列与汇总（D101、D102） ----

_NEW_COLUMNS = (
    "overlap_ratio",
    "overlap_ratio_pageable",
    "ttft_p50_pinned_ms",
    "ttft_p50_pageable_ms",
)


def _write_round_metas(bench, tmp_path):
    def write_meta(group, cell, mode, rep, metrics):
        run_dir = bench.config.round_dir("S", group, cell, mode, rep)
        run_dir.mkdir(parents=True, exist_ok=True)
        bench.record.write_run_meta(
            run_dir,
            {
                "group": group,
                "cell": cell,
                "mode": mode,
                "rep": rep,
                "validity": {"valid": True},
                "metrics": metrics,
            },
        )

    write_meta(
        "overlap",
        "p0-lenshort-low",
        "cold",
        1,
        {
            "overlap_ratio": 0.5,
            "overlap_ratio_pageable": None,
            "ttft_pinned_ms": [100.0, 200.0],
            "ttft_pageable_ms": [],
            "ttft_ms": [100.0, 200.0],
        },
    )
    write_meta(
        "overlap",
        "p0-lenshort-low",
        "cold",
        2,
        {
            "overlap_ratio": 0.7,
            "overlap_ratio_pageable": 0.1,
            "ttft_pinned_ms": [300.0],
            "ttft_pageable_ms": [50.0],
            "ttft_ms": [300.0],
        },
    )
    write_meta(
        "serial",
        "p0-lenshort-low",
        "cold",
        1,
        {
            "overlap_ratio": 0.0,
            "overlap_ratio_pageable": None,
            "ttft_pinned_ms": [400.0],
            "ttft_pageable_ms": [],
            "ttft_ms": [400.0],
        },
    )


def test_summary_columns_extend(bench):
    # 既有列在前，四个重叠执行列随其后（沿用既有报告格式，D102）；后续
    # 新列一律追加尾部（p99、重算 token、固定窗口与对照族区间三列）。
    columns = bench.config.SUMMARY_COLUMNS
    assert columns[:11] == (
        "tier",
        "group",
        "cell",
        "mode",
        "valid_reps",
        "ttft_p50_ms",
        "ttft_p90_ms",
        "prefix_hit_rate",
        "prompt_tokens",
        "cached_tokens",
        "fetch_bytes",
    )
    assert columns[12:16] == _NEW_COLUMNS
    assert columns[-6:] == (
        "ttft_p99_ms",
        "recompute_tokens",
        "goodput_window_completed",
        "ttft_p50_median_ms",
        "ttft_p50_p25_ms",
        "ttft_p50_p75_ms",
    )


def test_aggregate_includes_overlap_columns(bench, tmp_path, monkeypatch):
    # 数据根指向 bench 根下的 data 层，轮目录缺省落 prod 根（stage 缺省 prod），
    # 产物全部收在 tmp_path 内。
    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.delenv(bench.config.ENV_RECHECK_STAGE, raising=False)
    _write_round_metas(bench, tmp_path)
    rows = bench.run.aggregate("S", None)
    by_group = {row["group"]: row for row in rows}
    # overlap 组两轮占比取均值 (0.5+0.7)/2=0.6；pageable 只收有值的轮。
    assert by_group["overlap"]["overlap_ratio"] == pytest.approx(0.6)
    assert by_group["overlap"]["overlap_ratio_pageable"] == pytest.approx(0.1)
    # pinned TTFT 收两轮逐请求值 [100,200,300] 重算 p50=200；pageable [50]。
    assert by_group["overlap"]["ttft_p50_pinned_ms"] == pytest.approx(200.0)
    assert by_group["overlap"]["ttft_p50_pageable_ms"] == pytest.approx(50.0)
    # 串行组占比零（D102 对照点），TTFT 照常进报告。
    assert by_group["serial"]["overlap_ratio"] == 0.0
    assert by_group["serial"]["ttft_p50_pinned_ms"] == pytest.approx(400.0)


def test_collect_writes_overlap_columns(bench, tmp_path, monkeypatch):
    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.delenv(bench.config.ENV_RECHECK_STAGE, raising=False)
    _write_round_metas(bench, tmp_path)
    exit_code = bench.run.cmd_collect(SimpleNamespace(tier="S", group="all"))
    assert exit_code == 0
    header = bench.config.summary_path("S").read_text(encoding="utf-8").splitlines()[0]
    for name in _NEW_COLUMNS:
        assert name in header
