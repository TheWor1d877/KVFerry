"""重叠与串行两组：配置读取、逐请求占比标注与轮级分报聚合（D101、D102）。

两组组配置与 kvferry 组一致，共用同一批轨迹与格子（D102）；重叠执行开关
承载在 bench 组配置（GROUP_SPEC 的 overlap_mode），不进 connector 配置键，
经组启动参数 overlap-mode 传给引擎副本。串行组关闭重叠执行：等待取回的
请求占住调度器，窗口内不推进其他请求的计算步，占比恒为零，作占比口径的
对照点。

占比口径单点在 connector/kvferry_connector/metrics.py（D101）：逐请求窗口
取取回发起至装配完成放行，分子由引擎逐步落盘的步时间（steps.jsonl，与钩子
step 上报同构，D88）按窗口切分求和。本模块把逐请求标注与轮级聚合接进 bench
既有报告：overlap.jsonl 占比逐请求落盘，轮级按窗口时长加权聚合成轮值进
run_meta.metrics 与 summary.csv，pinned 主口径与 pageable 降级口径分开聚合，
各自出占比与首 token 时间（D102）。
"""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import config
import record

OVERLAP_GROUP = "overlap"
SERIAL_GROUP = "serial"
OVERLAP_GROUPS = (OVERLAP_GROUP, SERIAL_GROUP)

# 轮内度量表：三时刻逐请求表与步时间表（D101 分子来源），随 TABLES 建空表。
OVERLAP_TABLE = "overlap.jsonl"
STEPS_TABLE = "steps.jsonl"

STAGING_PINNED = "pinned"
STAGING_PAGEABLE = "pageable"


def _metrics():
    """加载 connector 度量模块，占比与聚合口径单点（D101）。"""
    connector_dir = str(Path(__file__).resolve().parents[1] / "connector")
    if connector_dir not in sys.path:
        sys.path.insert(0, connector_dir)
    from kvferry_connector import metrics

    return metrics


def overlap_mode(group: str) -> str:
    """组配置里的重叠执行开关读数（D102）：overlap 组 on，serial 组 off。

    开关承载在 bench 组配置（GROUP_SPEC 的 overlap_mode），不在 connector
    配置键里；非两组无开关语义，报错不猜。
    """
    spec = config.GROUP_SPEC.get(group)
    if spec is None or "overlap_mode" not in spec:
        raise ValueError(f"组 {group} 无重叠执行开关（仅 overlap/serial 两组）")
    return str(spec["overlap_mode"])


def overlap_enabled(group: str) -> bool:
    """重叠执行是否开启（D102）：开关读数 on 为开启。"""
    return overlap_mode(group) == "on"


def shared_trace_path(group: str, tier: str, cell_id: str) -> Path:
    """两组共用的轨迹路径（D102）：轨迹按 tier 与格生成，不按组区分。"""
    if group not in OVERLAP_GROUPS:
        raise ValueError(f"组 {group} 不属重叠/串行两组")
    return config.trace_path(tier, cell_id)


def load_overlap_rows(run_dir: Path) -> list[dict[str, Any]]:
    """读三时刻逐请求表；无文件或空表返回空列表。"""
    path = run_dir / OVERLAP_TABLE
    if not path.is_file():
        return []
    rows: list[dict[str, Any]] = []
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            if isinstance(row, dict):
                rows.append(row)
    return rows


def load_step_spans(run_dir: Path) -> list[tuple[int, int]]:
    """读步时间表并换算步区间（D101 分子来源，换算口径单点在 metrics）。"""
    path = run_dir / STEPS_TABLE
    if not path.is_file():
        return []
    steps: list[tuple[int, int]] = []
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            if isinstance(row, dict):
                steps.append((int(row["monotonic_ms"]), int(row["step_ms"])))
    return _metrics().step_spans_from_reports(steps)


def annotate_rows(
    rows: list[Mapping[str, Any]], step_spans: list[tuple[int, int]]
) -> list[dict[str, Any]]:
    """逐行标注重叠时长与占比（D101 占比逐请求落盘），返回新行列表。

    占比为零（串行口径或空窗口）的行重叠时长一并记零，两字段保持一致
    （D102：串行组窗口内没有计算步）。
    """
    metrics = _metrics()
    annotated: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        start = int(item.get("fetch_start_ms", 0))
        end = int(item.get("released_ms", 0))
        ratio = metrics.request_overlap_ratio(item, step_spans)
        overlap = metrics.overlap_ms_in_window(start, end, step_spans)
        if ratio == 0.0:
            overlap = 0
        item["ratio"] = ratio
        item["overlap_ms"] = overlap
        annotated.append(item)
    return annotated


def rewrite_overlap_table(run_dir: Path, rows: list[Mapping[str, Any]]) -> Path:
    """把标注后的行原子重写回三时刻表（D101 占比逐请求落盘）。"""
    path = run_dir / OVERLAP_TABLE
    tmp = run_dir / (OVERLAP_TABLE + ".tmp")
    with open(tmp, "w", encoding="utf-8", newline="\n") as handle:
        for row in rows:
            handle.write(record.jsonl_line(row))
    os.replace(tmp, path)
    return path


def _percentile(values: list[float], percent: float) -> float | None:
    # 与 run.py 同口径的线性插值分位（沿用既有报告口径）。
    import math

    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * percent / 100.0
    lower = math.floor(rank)
    upper = math.ceil(rank)
    if lower == upper:
        return ordered[int(rank)]
    weight = rank - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight


def summarize_round(rows: list[Mapping[str, Any]]) -> dict[str, Any]:
    """轮级聚合与分报（D101 加权轮值、D102 pinned 与 pageable 分报）。

    overlap_ratio 取 pinned 主口径轮值，pageable 降级窗口单独聚合不混进
    主口径（10.1 度量与 bench 对照节）；首 token 时间按行内 ttft_ms（负载台
    按 request_id 关联）分口径报逐请求列表与 p50/p90。串行组行占比全零，
    轮值自然为零。
    """
    metrics = _metrics()
    pinned = [
        row
        for row in rows
        if str(row.get("staging", STAGING_PINNED)) == STAGING_PINNED
    ]
    pageable = [
        row
        for row in rows
        if str(row.get("staging", STAGING_PINNED)) == STAGING_PAGEABLE
    ]
    ttft_pinned = [
        float(row["ttft_ms"]) for row in pinned if row.get("ttft_ms") is not None
    ]
    ttft_pageable = [
        float(row["ttft_ms"]) for row in pageable if row.get("ttft_ms") is not None
    ]
    return {
        "overlap_ratio": metrics.round_aggregate_rows(pinned),
        "overlap_ratio_pageable": metrics.round_aggregate_rows(pageable),
        "ttft_pinned_ms": ttft_pinned,
        "ttft_pageable_ms": ttft_pageable,
        "ttft_p50_pinned_ms": _percentile(ttft_pinned, 50),
        "ttft_p90_pinned_ms": _percentile(ttft_pinned, 90),
        "ttft_p50_pageable_ms": _percentile(ttft_pageable, 50),
        "ttft_p90_pageable_ms": _percentile(ttft_pageable, 90),
    }


def collect_round_metrics(
    run_dir: Path, ttft_by_request: dict[str, float | None] | None = None
) -> dict[str, Any]:
    """轮结束后装配重叠度量进报告（M5：三时刻落盘 → 占比 → 轮级聚合）。

    三时刻表无行（既有六组或引擎侧接线未启用）返回空 dict，报告字段维持
    未采集；有行时按 request_id 关联负载台 TTFT，逐请求标注占比并回写
    三时刻表，再出轮级聚合与分报字段。
    """
    rows = load_overlap_rows(run_dir)
    if not rows:
        return {}
    for row in rows:
        request_id = str(row.get("request_id", ""))
        if ttft_by_request and request_id in ttft_by_request:
            row["ttft_ms"] = ttft_by_request[request_id]
    annotated = annotate_rows(rows, load_step_spans(run_dir))
    rewrite_overlap_table(run_dir, annotated)
    summary = summarize_round(annotated)
    summary["overlap_collected"] = True
    return summary