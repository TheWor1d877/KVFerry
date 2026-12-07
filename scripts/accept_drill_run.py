#!/usr/bin/env python3
"""演练产物验收（M7）：run_meta 与轮目录产物字段齐全、数值合理、读数自洽才判合格。

验收对象是 drill_bench.py 产出的演练轮目录（run_meta.json 与 hits.jsonl），
按 run_meta 实际写入键检查三类：

1. 必填键非空：kind、method、variant、stage、node、started_at、finished_at、
   hit_recovery_params、hit_recovery、metrics、reconciliation；条件必填：
   seed_hashes 非空时 probe_verification 必填且 ok 为真（M5 比对判过才进
   验收），--heartbeat 变体 decision_log_counts 必填且计数值非负，
   kill-replica 场景 reroute_corrected 必填。
2. 数值区间：started_at 与 finished_at 为可解析 ISO 时刻且 finished_at 不早于
   started_at；hit_recovery_params 的 baseline_n、window_w、consecutive_windows
   为正整数，threshold 在 (0,1] 区间；hit_recovery 的基线命中率、阈值命中率与
   逐窗命中率为空或落在 [0,1] 区间（未采集记空），recovery_requests、
   recovered_at_index、upgrade_index 为空或落在 [0, 总请求数]；
   transport_failure_violations 的事件数与请求数非负。
3. 读数自洽（对 hits.jsonl 行数口径）：总请求数取行数，命中数（ok 为真且
   cached_tokens 大于零）+ 失败数（ok 为假）= 总请求数，计数取
   drill_collect.count_hit_fail（等式断言与 M6 交叉对账同一算法）；对账结论
   reconciliation.verify_ok 为真。

问题逐条列进 problems，缺项、空值或区间不自洽即验收不通过。退出码：0 验收
通过，1 验收不通过，2 参数非法。
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
BENCH_DIR = SCRIPTS_DIR.parent / "bench"
sys.path.insert(0, str(BENCH_DIR))
sys.path.insert(0, str(SCRIPTS_DIR))

import drill_collect as collect  # noqa: E402  scripts/drill_collect.py（等式计数同一写点）
import record  # noqa: E402  bench/record.py（run_meta 读法共用写点）

REQUIRED_KEYS = (
    "kind",
    "method",
    "variant",
    "stage",
    "node",
    "started_at",
    "finished_at",
    "hit_recovery_params",
    "hit_recovery",
    "metrics",
    "reconciliation",
)


def _empty(value) -> bool:
    return value is None or value == "" or value == {} or value == []


def _is_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _parse_iso(value):
    """ISO 时刻解析（started_at/finished_at 与 drill_bench 写入格式同口径），
    不可解析返回 None。"""
    if not isinstance(value, str):
        return None
    from datetime import datetime

    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def accept_run(run_dir: Path) -> dict:
    """验收单轮演练产物：返回 {ok, problems, total_requests, hit, fail}，ok 取
    problems 是否为空，total_requests/hit/fail 为 hits.jsonl 行数口径读数。"""
    try:
        meta = record.read_run_meta(run_dir)
    except (OSError, ValueError, KeyError) as exc:
        return {
            "ok": False,
            "problems": [f"run_meta.json 读取失败: {type(exc).__name__}: {exc}"],
            "total_requests": 0,
            "hit": 0,
            "fail": 0,
        }
    problems: list[str] = []
    for key in REQUIRED_KEYS:
        if _empty(meta.get(key)):
            problems.append(f"必填键 {key} 缺失或为空")
    if meta.get("seed_hashes"):
        probe = meta.get("probe_verification")
        if _empty(probe) or probe.get("ok") is not True:
            problems.append(
                "seed_hashes 非空时必填键 probe_verification 缺失、为空或 ok 不为真"
            )
    counts = meta.get("decision_log_counts")
    if meta.get("variant") == "heartbeat":
        if (
            not isinstance(counts, dict)
            or _empty(counts)
            or any(
                not _is_number(value) or value < 0 for value in counts.values()
            )
        ):
            problems.append(
                "heartbeat 变体必填键 decision_log_counts 缺失、为空或计数值为负"
            )
    if meta.get("method") == "kill-replica" and meta.get("reroute_corrected") is None:
        problems.append("kill-replica 场景必填键 reroute_corrected 缺失")
    violations = meta.get("transport_failure_violations")
    if violations is not None and not isinstance(violations, dict):
        problems.append("transport_failure_violations 不是对象")
        violations = None
    if isinstance(violations, dict):
        for key in ("events", "requests"):
            value = violations.get(key)
            if not _is_number(value) or value < 0:
                problems.append(f"transport_failure_violations.{key} 缺失或为负数")
    corrected = meta.get("reroute_corrected")
    if corrected is not None and (not _is_number(corrected) or corrected < 0):
        problems.append("reroute_corrected 为负数")
    reconciliation = meta.get("reconciliation")
    if isinstance(reconciliation, dict) and reconciliation:
        if reconciliation.get("verify_ok") is not True:
            problems.append("对账结论 reconciliation.verify_ok 不为真")

    started = _parse_iso(meta.get("started_at"))
    finished = _parse_iso(meta.get("finished_at"))
    if started is None:
        problems.append("started_at 不是可解析的 ISO 时刻")
    if finished is None:
        problems.append("finished_at 不是可解析的 ISO 时刻")
    if started is not None and finished is not None and finished < started:
        problems.append("finished_at 早于 started_at")

    params = meta.get("hit_recovery_params")
    if not isinstance(params, dict):
        params = {}
    for key in ("baseline_n", "window_w", "consecutive_windows"):
        value = params.get(key)
        if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
            problems.append(f"hit_recovery_params.{key} 不是正整数")
    threshold = params.get("threshold")
    if not _is_number(threshold) or not 0 < threshold <= 1:
        problems.append("hit_recovery_params.threshold 不在 (0,1] 区间")

    verdict = meta.get("hit_recovery")
    if not isinstance(verdict, dict):
        verdict = {}
    for key in ("baseline_hit_rate", "required_hit_rate"):
        rate = verdict.get(key)
        if rate is not None and (not _is_number(rate) or not 0 <= rate <= 1):
            problems.append(f"hit_recovery.{key} 不在 [0,1] 区间")
    windows = verdict.get("windows")
    if windows is not None and not isinstance(windows, list):
        problems.append("hit_recovery.windows 不是数组")
        windows = None
    for window in windows or []:
        rate = window.get("hit_rate") if isinstance(window, dict) else None
        if rate is not None and (not _is_number(rate) or not 0 <= rate <= 1):
            problems.append(
                f"hit_recovery 窗口 {window.get('window')} 命中率不在 [0,1] 区间"
            )

    hits = collect.read_hits(run_dir / "hits.jsonl")
    total = len(hits)
    readings = collect.count_hit_fail(hits)
    if total == 0:
        problems.append("hits.jsonl 无读数行，总请求数为零")
    elif readings["hit"] + readings["fail"] + readings["bypassed"] != total:
        problems.append(
            f"读数不自洽: 命中数 {readings['hit']} + 失败数 {readings['fail']}"
            f" + 旁路数 {readings['bypassed']} != 总请求数 {total}"
        )
    for key in ("recovery_requests", "recovered_at_index", "upgrade_index"):
        value = verdict.get(key)
        if value is not None and (
            not _is_number(value) or value < 0 or value > total
        ):
            problems.append(f"hit_recovery.{key} 为负数或超出总请求数 {total}")
    return {
        "ok": not problems,
        "problems": problems,
        "total_requests": total,
        "hit": readings["hit"],
        "fail": readings["fail"],
        "bypassed": readings["bypassed"],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="accept_drill_run.py", description="演练产物验收"
    )
    parser.add_argument("run_dir", help="演练轮目录")
    args = parser.parse_args(argv)
    run_dir = Path(args.run_dir).expanduser()
    if not run_dir.is_dir():
        print(f"accept_drill_run: 轮目录不存在: {run_dir}", file=sys.stderr)
        return 2
    result = accept_run(run_dir)
    if result["ok"]:
        print(
            f"验收: 通过（总请求数 {result['total_requests']}，"
            f"命中 {result['hit']}，失败 {result['fail']}）"
        )
        return 0
    for problem in result["problems"]:
        print(f"验收不通过: {problem}")
    return 1


if __name__ == "__main__":
    sys.exit(main())