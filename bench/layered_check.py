"""层间流水对照驱动：两臂 layered/no-layered、短/长队列两档与分布读法。

层间流水族两臂（D113）：layered 臂开层间流水、no-layered 臂关（主干整请求
预取，命中回 async 口径）。开关承载在 connector 配置键 layered_prefill_enabled
（D113），bench 按臂装配注入（loadgen._kvferry_connector_transfer）；两臂的
组配置与 kvferry 组一致（D102 组机制），决策走真实仲裁，共用同格同轨迹，决策
服务由 bench 按轮启动与停止（D93 装置接线）。

短队列与长队列两档由格的负载档承载（low=短队列、high=长队列），各档分开报
prefill 等待时间、TTFT 与每层等待分布，主干列同表（D114）。prefill 等待时间
取逐请求层等待时长总和的分布（D114，connector 等待出口逐条记录、bench 按层
聚合出分布）；主干组无逐层读数，等待发生在门禁不可逐层观测，等待列记 null，
对照承载在 TTFT 列。分布读法分类（11.1 对照与分布读法）按档按组标注：
front_concentrated（前几层集中，交付起步慢）与 uniform（全层均匀，带宽不够）
两种修法不同，insufficient 样本不足不给读法。

硬终止口径沿 recheck：任一轮判定无效、组间完成数不一致或轨迹指纹不一致即
终止，不产出报告。层等待读数从引擎日志按轮时间窗解析（layer_metrics，追加
式日志坑：不带时间窗的统计会把历史轮算进本轮）。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import config
import layer_metrics
import recheck
import record

LAYERED_GROUP = "layered"
NO_LAYERED_GROUP = "no-layered"
LAYERED_GROUPS = (LAYERED_GROUP, NO_LAYERED_GROUP)
DEFAULT_LAYERCHECK_MODE = "warm"
# 短/长队列两档的缺省格：负载档 low=短队列（重叠窗口小）、high=长队列。
DEFAULT_CELLS = ("p50-lenmid-low", "p50-lenmid-high")
QUEUE_TIER_BY_LOAD = {"low": "short", "high": "long"}

ENGINE_HOOK = Callable[[config.Cell, str, int], None]
ROUND_RUNNER = Callable[[config.Cell, str, int], dict[str, Any]]


class LayeredCheckError(RuntimeError):
    """对照终止：轮判定无效、组间不一致或轨迹指纹不一致。"""


@dataclass(frozen=True)
class LayeredPlan:
    """层间流水对照计划：两臂共用同档轨迹与引擎装配参数（R3 全族同值）。"""

    tier: str
    cells: tuple[config.Cell, ...]
    model_path: Path
    kv_pool_gib: int
    replicas: int
    port: int
    gateway: str
    engine_ports: tuple[int, ...]
    mode: str = DEFAULT_LAYERCHECK_MODE
    reps: int = config.DEFAULT_REPS
    max_output_tokens: int = config.DEFAULT_MAX_OUTPUT_TOKENS
    max_inflight: int = 0
    request_timeout_s: float = config.DEFAULT_REQUEST_TIMEOUT_S
    # 临时冒烟开关（跑完恢复）：groups 允许只跑单臂；trace_overrides 按格
    # 指向切片轨迹文件；share_warmup 让第二臂跳过预热并共用首臂写入存储的块。
    groups: tuple[str, ...] = LAYERED_GROUPS
    trace_overrides: dict[str, Path] = field(default_factory=dict)
    share_warmup: bool = False

    def __post_init__(self) -> None:
        # mode 取值统一 cold / warm（D235）：构造期校验，非法取值拒绝编排。
        if self.mode not in ("cold", "warm"):
            raise ValueError(f"未知跑法: {self.mode}（取值 cold/warm）")


def assert_group_counts_equal(
    counts: dict[str, int], *, cell_id: str, rep: int
) -> None:
    """两臂同 rep 的请求完成数一致：同一轨迹同一起点，完成数不一致说明
    装配或负载异常，对照不成立。"""
    if len(set(counts.values())) > 1:
        detail = "、".join(
            f"{group}={count}" for group, count in sorted(counts.items())
        )
        raise LayeredCheckError(
            f"两臂 rep {rep} 请求完成数不一致（格 {cell_id}）: {detail}"
        )


def assert_trace_reproducible(
    baseline_sha: str, sha: str, *, group: str, rep: int
) -> None:
    """同种子同配置的轨迹逐字节一致（沿 recheck 断言 6 口径）。"""
    if sha != baseline_sha:
        raise LayeredCheckError(
            f"轨迹逐字节不一致: 基准 {baseline_sha or '(空)'}，"
            f"组 {group} rep {rep} {sha or '(空)'}"
        )


def _p50(values: list[Any]) -> float | None:
    numbers = [
        float(value)
        for value in values
        if isinstance(value, (int, float)) and not isinstance(value, bool)
    ]
    if not numbers:
        return None
    return recheck._percentile(numbers, 50)


def _last_lifecycle(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """取请求最后一段生命周期（P11 账本口径）。

    warmup 与正式轮共用引擎，同一 request_id 会有两段生命周期；以最后一次
    register 为锚，向前带上同段的 admission。锚前遇到 done/abort 说明上段
    已结束，不再向前取。
    """
    register_indexes = [
        index for index, event in enumerate(events) if event.get("event") == "register"
    ]
    if register_indexes:
        start = register_indexes[-1]
        for index in range(start - 1, -1, -1):
            kind = events[index].get("event")
            if kind in ("done", "abort"):
                break
            if kind == "admission":
                start = index
                break
        return events[start:]
    admission_indexes = [
        index for index, event in enumerate(events) if event.get("event") == "admission"
    ]
    return events[admission_indexes[-1] :] if admission_indexes else events


def summarize_ledger(
    paths: str | Path | list[str] | list[Path] | tuple[str | Path, ...],
) -> dict[str, Any]:
    """从 connector 账本汇总每请求观测读数。

    文件缺失给 skipped 口径不报错；每请求只取最后一段生命周期（最后一次
    register 起，含同段 admission），warmup 段不计。
    """
    if isinstance(paths, (str, Path)):
        path_list: list[str | Path] = [paths]
    else:
        path_list = list(paths)
    events_by_request: dict[str, list[dict[str, Any]]] = {}
    found = False
    for raw_path in path_list:
        path = Path(raw_path)
        if not path.is_file():
            continue
        found = True
        try:
            text = path.read_text(encoding="utf-8")
        except OSError:
            continue
        for line in text.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(event, dict):
                continue
            request_id = event.get("request_id")
            if request_id is None:
                continue
            events_by_request.setdefault(str(request_id), []).append(event)
    if not found:
        return {"skipped": "connector_ledger.jsonl 缺失"}

    requests = 0
    admitted = 0
    rejected = 0
    queue_overrun = 0
    done_count = 0
    abort_count = 0
    completed_blocks = 0
    failed_blocks = 0
    est_gt_remaining = 0
    rates: list[Any] = []
    queue_blocks_values: list[Any] = []
    est_values: list[Any] = []
    remaining_values: list[Any] = []
    first_frame_values: list[Any] = []
    first_layer_values: list[Any] = []

    for events in events_by_request.values():
        lifecycle = _last_lifecycle(events)
        if not lifecycle:
            continue
        requests += 1
        admission = None
        register = None
        first_frame = None
        first_layer = None
        done = None
        abort = None
        for event in lifecycle:
            kind = event.get("event")
            if kind == "admission":
                admission = event
            elif kind == "register":
                register = event
            elif kind == "first_frame" and first_frame is None:
                first_frame = event
            elif (
                kind == "layer_ready"
                and int(event.get("layer_no", -1)) == 0
                and first_layer is None
            ):
                first_layer = event
            elif kind == "done":
                done = event
            elif kind == "abort":
                abort = event
        if admission is not None:
            result = admission.get("result")
            if result == "admit":
                admitted += 1
            elif result == "reject":
                rejected += 1
            if admission.get("reason") == "queue_overrun":
                queue_overrun += 1
            rates.append(admission.get("rate_bytes_per_ms"))
            queue_blocks_values.append(admission.get("queue_blocks"))
            est_values.append(admission.get("est_ms"))
            remaining_values.append(admission.get("remaining_ms"))
            est_ms = admission.get("est_ms")
            remaining_ms = admission.get("remaining_ms")
            if isinstance(est_ms, (int, float)) and isinstance(
                remaining_ms, (int, float)
            ):
                if est_ms > remaining_ms:
                    est_gt_remaining += 1
        anchor = register.get("t_ms") if register is not None else None
        if isinstance(anchor, (int, float)):
            if first_frame is not None and isinstance(
                first_frame.get("t_ms"), (int, float)
            ):
                first_frame_values.append(first_frame["t_ms"] - anchor)
            if first_layer is not None and isinstance(
                first_layer.get("t_ms"), (int, float)
            ):
                first_layer_values.append(first_layer["t_ms"] - anchor)
        if done is not None:
            done_count += 1
            completed_blocks += int(done.get("completed") or 0)
            failed_blocks += int(done.get("failed") or 0)
        if abort is not None:
            abort_count += 1
            if done is None:
                completed_blocks += int(abort.get("completed") or 0)
                failed_blocks += int(abort.get("failed") or 0)

    numeric_queue = [
        float(value)
        for value in queue_blocks_values
        if isinstance(value, (int, float)) and not isinstance(value, bool)
    ]
    return {
        "requests": requests,
        "admitted": admitted,
        "rejected": rejected,
        "queue_overrun": queue_overrun,
        "rate_bytes_per_ms_p50": _p50(rates),
        "queue_blocks_p50": _p50(queue_blocks_values),
        "queue_blocks_max": max(numeric_queue) if numeric_queue else None,
        "est_ms_p50": _p50(est_values),
        "remaining_ms_p50": _p50(remaining_values),
        "first_frame_ms_p50": _p50(first_frame_values),
        "first_layer_ms_p50": _p50(first_layer_values),
        "done": done_count,
        "abort": abort_count,
        "completed_blocks": completed_blocks,
        "failed_blocks": failed_blocks,
        "est_ms_gt_remaining_ms": est_gt_remaining,
    }


def collect_round_artifacts(
    run_dir: Path,
    group: str,
    rep: int,
    *,
    tier: str,
    mode: str,
    engine_ports: list[int],
) -> dict[str, Any]:
    """从轮产物收集对照读数：逐请求 TTFT（recheck 同口径解析）、层等待记录
    （引擎日志按轮时间窗解析，layer_metrics 单点）、完成数与轨迹指纹。"""
    meta = record.read_run_meta(run_dir)
    ttft = recheck.collect_rep_artifacts(run_dir, group, rep, mode=mode).ttft_ms
    started_at = str(meta.get("started_at") or "")
    finished_at = str(meta.get("finished_at") or "")
    waits: list[dict[str, Any]] = []
    if started_at and finished_at:
        from loadgen import ENGINE_LOG_PREFIX

        for port in engine_ports:
            log_path = config.logs_dir(tier) / f"{ENGINE_LOG_PREFIX}{port}.log"
            waits.extend(
                layer_metrics.parse_layer_waits(
                    log_path,
                    started_at,
                    finished_at,
                    mode=mode,
                    rep=rep,
                )
            )
    metrics = meta.get("metrics") or {}
    validity = meta.get("validity") or {}
    pressure = validity.get("pressure") or {}
    return {
        "group": group,
        "rep": rep,
        "n_completed": int(metrics.get("n_completed") or 0),
        "ttft_ms": ttft,
        "layer_waits": waits,
        "trace_sha256": str(meta.get("trace_sha256") or ""),
        "process_check": pressure.get("process_check"),
        "connector_ledger_path": str(run_dir / "connector_ledger.jsonl"),
    }


def summarize_group_rounds(
    rounds: list[dict[str, Any]],
) -> dict[str, Any]:
    """组级聚合：跨轮合并逐请求 TTFT 与层等待记录，出 TTFT 分位、prefill
    等待时间分布、每层分布与读法分类（D114）。主干组（no-layered）无逐层
    读数，等待与分布列记空，读法 insufficient。"""
    ttft: list[float] = []
    waits: list[dict[str, Any]] = []
    runs: dict[str, Any] = {}
    for art in rounds:
        ttft.extend(art["ttft_ms"].values())
        waits.extend(art["layer_waits"])
        totals = layer_metrics.per_request_wait_totals(art["layer_waits"])
        runs[str(art["rep"])] = {
            "n_completed": art["n_completed"],
            "ttft_p50_ms": recheck._percentile(list(art["ttft_ms"].values()), 50),
            "n_wait_records": len(art["layer_waits"]),
            "prefill_wait_p50_ms": recheck._percentile(list(totals.values()), 50),
            "process_check": art.get("process_check"),
            "connector_ledger": art.get("connector_ledger"),
        }
    buckets = layer_metrics.bucket_layer_waits(waits)
    totals = layer_metrics.per_request_wait_totals(waits)
    process_checks = sorted(
        {str(art["process_check"]) for art in rounds if art.get("process_check")}
    )
    ledger_paths = [
        art["connector_ledger_path"]
        for art in rounds
        if art.get("connector_ledger_path")
    ]
    return {
        "ttft_p50_ms": recheck._percentile(ttft, 50),
        "ttft_p99_ms": recheck._percentile(ttft, 99),
        "prefill_wait_p50_ms": recheck._percentile(list(totals.values()), 50),
        "prefill_wait_p99_ms": recheck._percentile(list(totals.values()), 99),
        "layer_distribution": buckets,
        "distribution_reading": layer_metrics.classify_layer_distribution(buckets),
        "n_wait_records": len(waits),
        "process_check": process_checks,
        "connector_ledger": (
            summarize_ledger(ledger_paths)
            if ledger_paths
            else {"skipped": "connector_ledger.jsonl 缺失"}
        ),
        "runs": runs,
    }


def report_dir(root: Path, plan: LayeredPlan, explicit: Path | None = None) -> Path:
    """对照报告目录：缺省按 根/layered/档/跑法-UTC时刻 生成；目录已存在拒绝
    覆盖（与 recheck 报告目录同口径）。两档一份报告（档在报告分节）。"""
    if explicit is not None:
        if explicit.exists():
            raise RuntimeError(f"对照报告目录已存在，拒绝覆盖: {explicit}")
        return explicit
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    path = root / "layered" / plan.tier / f"{plan.mode}-{stamp}"
    if path.exists():
        raise RuntimeError(f"对照报告目录已存在，拒绝覆盖: {path}")
    return path


def write_report(directory: Path, summary: dict[str, Any]) -> None:
    """落盘对照报告 report.json（两档各节，主干列同表）。"""
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "report.json"
    with open(path, "w", encoding="utf-8", newline="\n") as handle:
        json.dump(summary, handle, ensure_ascii=False, indent=2)
        handle.write("\n")


def run_layered_check(
    plan: LayeredPlan,
    *,
    engine_hook: ENGINE_HOOK,
    round_runner: ROUND_RUNNER,
    root: Path,
    explicit_report_dir: Path | None = None,
    estimate_section: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """编排档 × 两臂 × reps 轮：每轮前钩子重启清态，不一致即终止。

    引擎装配按臂：rep 1 经 start_engine 按臂装配拉起（layered 臂带开关
    on、no-layered 臂带 off），rep 2 起经 reset_engine 按当臂重建命令（装配
    错位修复后的语义）；决策服务按轮启动停止（D93）。轮读数就地收集，组间
    完成数与轨迹指纹逐轮核对。轮判定沿用 recheck 口径：轮产物落 quarantine
    照样进对照（低压档压力判定在 S 档为常态不过，recheck 同口径），组间完成
    数一致与轨迹指纹一致兜底对照成立。estimate_section 非空时作为推算节
    （固定开销账按标定表值复算，推算值进对照报告）写进报告。"""
    artifacts: dict[str, dict[str, dict[int, dict[str, Any]]]] = {}
    for cell in plan.cells:
        # 轨迹指纹基线按档重置：两档是不同格，轨迹本就不同，指纹一致只在
        # 同档内跨组跨轮成立（沿 recheck 断言 6 口径）。
        baseline_sha: str | None = None
        cell_arts: dict[str, dict[int, dict[str, Any]]] = {
            group: {} for group in plan.groups
        }
        for rep in range(1, plan.reps + 1):
            rep_arts: dict[str, dict[str, Any]] = {}
            for group in plan.groups:
                engine_hook(cell, group, rep)
                result = round_runner(cell, group, rep)
                art = collect_round_artifacts(
                    Path(result["run_dir"]),
                    group,
                    rep,
                    tier=plan.tier,
                    mode=plan.mode,
                    engine_ports=list(plan.engine_ports),
                )
                if art["group"] != group or art["rep"] != rep:
                    raise LayeredCheckError(
                        f"轮产物标识不符: 请求 {group}-{rep}，"
                        f"返回 {art['group']}-{art['rep']}"
                    )
                if "connector_ledger" in result:
                    art["connector_ledger"] = result["connector_ledger"]
                if baseline_sha is None:
                    baseline_sha = art["trace_sha256"]
                else:
                    assert_trace_reproducible(
                        baseline_sha, art["trace_sha256"], group=group, rep=rep
                    )
                rep_arts[group] = art
                cell_arts[group][rep] = art
            assert_group_counts_equal(
                {group: art["n_completed"] for group, art in rep_arts.items()},
                cell_id=cell.cell_id,
                rep=rep,
            )
        artifacts[cell.cell_id] = cell_arts
    cells_summary: dict[str, Any] = {}
    for cell in plan.cells:
        cell_arts = artifacts[cell.cell_id]
        cells_summary[cell.cell_id] = {
            "queue_tier": QUEUE_TIER_BY_LOAD.get(cell.load_tier, cell.load_tier),
            "groups": {
                group: summarize_group_rounds(
                    [cell_arts[group][rep] for rep in range(1, plan.reps + 1)]
                )
                for group in plan.groups
            },
        }
    summary = {
        "tier": plan.tier,
        "mode": plan.mode,
        "reps": plan.reps,
        "cells": cells_summary,
    }
    if estimate_section is not None:
        # 推算节：固定开销账按标定表值复算，推算值进对照报告；
        # 输入缺失时上游给 skipped 口径的节，不静默缺席。
        summary["estimate"] = estimate_section
    directory = report_dir(root, plan, explicit_report_dir)
    write_report(directory, summary)
    summary["report_dir"] = str(directory)
    return summary


def make_engine_hook(plan: LayeredPlan) -> ENGINE_HOOK:
    """真实重启清态钩子：臂首 rep 经 start_engine 按臂装配拉起（开关经装配
    注入，loadgen._kvferry_connector_transfer 按臂读配置），同臂后续 rep
    经 reset_engine 按当组重建命令；决策服务按轮启动（D93），决策记录路径随
    当轮格与轮目录注入，主流程成功或抛错都停止最后一轮实例。"""
    import loadgen

    first_group = plan.groups[0]
    # 共用预热时非首组不清存储：第二组继承第一组预热与正式轮写入的块。

    def hook(cell: config.Cell, group: str, rep: int) -> None:
        keep_storage = plan.share_warmup and group != first_group
        run_dir = config.round_dir(plan.tier, group, cell.cell_id, plan.mode, rep)
        ledger_path = run_dir / "connector_ledger.jsonl"
        if rep == 1:
            loadgen.start_engine(
                tier=plan.tier,
                model_path=plan.model_path,
                base_port=plan.port,
                kv_pool_gib=plan.kv_pool_gib,
                replicas=plan.replicas,
                group=group,
                clear_storage=not keep_storage,
                ledger_path=ledger_path,
            )
        else:
            loadgen.reset_engine(
                plan.tier,
                group,
                clear_storage=not keep_storage,
                ledger_path=ledger_path,
            )
        if group in LAYERED_GROUPS:
            loadgen.start_decision_for_round(
                tier=plan.tier,
                group=group,
                cell_id=cell.cell_id,
                mode=plan.mode,
                rep=rep,
            )

    return hook


def make_round_runner(plan: LayeredPlan) -> ROUND_RUNNER:
    """真实轮执行：构造 RoundSpec 走既有 run_round 通路，产物就地解析。"""
    import loadgen

    def runner(cell: config.Cell, group: str, rep: int) -> dict[str, Any]:
        spec = loadgen.RoundSpec(
            tier=plan.tier,
            cell=cell,
            mode=plan.mode,
            group=group,
            rep=rep,
            kv_pool_gib=plan.kv_pool_gib,
            replicas=plan.replicas,
            model_path=plan.model_path,
            port=plan.port,
            gateway=plan.gateway,
            engine_ports=list(plan.engine_ports),
            group_params=config.group_launch_params(group),
            max_output_tokens=plan.max_output_tokens,
            max_inflight=plan.max_inflight,
            request_timeout_s=plan.request_timeout_s,
            trace_file=plan.trace_overrides.get(cell.cell_id),
        )
        first_group = plan.groups[0]
        if plan.mode == "warm":
            # 共用预热：非首组跳过预热，直接吃第一组写入存储的块（首组轮次
            # 结束时存储里已有这些块）。
            if not (plan.share_warmup and group != first_group):
                # warm 轮预热沿 run.py 编排口径：同轨迹先跑一遍把块写进存储，
                # 正式轮才有命中可取（warmup 不落轮目录，不进对照读数）。
                loadgen.warmup_round(spec)
            # warmup 与正式轮之间留清单同步窗：warmup 尾批写块的 manifest
            # 事件还在向决策服务传播，立即开轮会命中未就绪的块，装配
            # load_error 打崩引擎（冒烟第六次实测）。recheck 组间有引擎重启
            # 间隔自然覆盖该窗口，本编排 warmup 与正式轮共用同一引擎，需要
            # 显式等待。共用预热时第二组也留该窗，覆盖第一组尾批的传播余量。
            time.sleep(config.WARMUP_SETTLE_S)
        result = loadgen.run_round(spec)
        result["connector_ledger"] = summarize_ledger(
            Path(result["run_dir"]) / "connector_ledger.jsonl"
        )
        return result

    return runner


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="bench/layered_check.py",
        description=(
            "层间流水对照驱动：两臂 layered/no-layered、短/长队列两档与分布读法。"
        ),
    )
    parser.add_argument("--tier", required=True, help="模型档 S / M / L")
    parser.add_argument(
        "--cells",
        nargs="+",
        default=list(DEFAULT_CELLS),
        help=(
            "两档格 ID（空格分隔，缺省短/长队列两档）："
            "负载档 low 为短队列、high 为长队列"
        ),
    )
    parser.add_argument(
        "--groups",
        nargs="+",
        default=list(LAYERED_GROUPS),
        help="两臂（缺省两臂全跑），可只传 layered 或 no-layered",
    )
    parser.add_argument(
        "--trace",
        action="append",
        default=[],
        metavar="CELL_ID=PATH",
        help="按格覆盖轨迹文件（可重复），用于切片轨迹冒烟",
    )
    parser.add_argument(
        "--share-warmup",
        action="store_true",
        help="第二组跳过预热并共用第一组写入存储的块（临时冒烟开关）",
    )
    parser.add_argument(
        "--mode",
        default=DEFAULT_LAYERCHECK_MODE,
        choices=("cold", "warm"),
        help="轮跑法，默认 warm",
    )
    parser.add_argument(
        "--reps", type=int, default=config.DEFAULT_REPS, help="每组每档轮数"
    )
    parser.add_argument(
        "--stage", default=None, help="产物根阶段 smoke / prod，缺省读环境变量"
    )
    parser.add_argument(
        "--report-dir", default=None, help="显式报告目录，缺省按根与 UTC 时刻生成"
    )
    parser.add_argument(
        "--model-path", default=None, help="模型本地路径，缺省按副本登记"
    )
    parser.add_argument(
        "--port", type=int, default=None, help="引擎基准端口，缺省按副本登记"
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    import loadgen

    tier = config.normalize_tier(args.tier)
    cells = tuple(config.parse_cell(cell_id) for cell_id in args.cells)
    groups = tuple(args.groups)
    if len(set(groups)) != len(groups):
        raise ValueError(f"--groups 有重复组: {args.groups}")
    unknown = [group for group in groups if group not in LAYERED_GROUPS]
    if unknown:
        raise ValueError(
            f"未知组: {', '.join(unknown)}（取值 {'/'.join(LAYERED_GROUPS)}）"
        )
    # 族外执行装置拒绝（D326）：PD 族与 TP 族的组态由各自脚本承载，本入口
    # 不拉起；校验在解析参数之后、任何引擎与存储动作之前。
    for group in groups:
        runtime_error = config.group_runtime_error(group)
        if runtime_error:
            raise ValueError(runtime_error)
    trace_overrides: dict[str, Path] = {}
    for item in args.trace:
        cell_id, sep, raw_path = item.partition("=")
        if not sep or not cell_id.strip() or not raw_path.strip():
            raise ValueError(f"--trace 须为 CELL_ID=PATH，got {item!r}")
        cell = config.parse_cell(cell_id)
        trace_overrides[cell.cell_id] = Path(raw_path).expanduser()
    registry = loadgen.load_registry(tier)
    if registry is None:
        raise loadgen.EngineError(
            f"{tier} 档没有副本登记: {config.procs_path(tier)}；先执行 up"
        )
    model_path = (
        Path(args.model_path).expanduser()
        if args.model_path
        else Path(registry["model_path"])
    )
    # --stage 显式声明时写回环境变量：轮产物目录与日志目录的 stage 均读该
    # 变量，写回后与报告根（stage_root）同根（recheck main 同口径）。
    report_root = config.stage_root(args.stage)
    if args.stage is not None:
        os.environ[config.ENV_RECHECK_STAGE] = args.stage.strip().lower()
    plan = LayeredPlan(
        tier=tier,
        cells=cells,
        model_path=model_path,
        kv_pool_gib=int(registry["kv_pool_gib"]),
        replicas=int(registry["replicas"]),
        port=args.port if args.port is not None else int(registry["base_port"]),
        gateway=config.gateway_endpoint() or "",
        engine_ports=tuple(int(proc["port"]) for proc in registry["procs"]),
        mode=args.mode,
        reps=args.reps,
        groups=groups,
        trace_overrides=trace_overrides,
        share_warmup=args.share_warmup,
    )
    try:
        summary = run_layered_check(
            plan,
            engine_hook=make_engine_hook(plan),
            round_runner=make_round_runner(plan),
            root=report_root,
            explicit_report_dir=(
                Path(args.report_dir).expanduser() if args.report_dir else None
            ),
            estimate_section=build_estimate_section(plan),
        )
    finally:
        # D93 装置接线：bench 按轮启动的决策服务实例在主流程成功或抛错后都
        # 要清理（finally 语义）。
        loadgen.stop_managed_decision()
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


def build_estimate_section(plan: LayeredPlan) -> dict[str, Any]:
    """构造报告推算节：按档读轨迹前缀中位与标定表值算账。

    推算输入缺失（层数未注入、表缺失、轨迹缺失）记 skipped 口径的节，不崩
    对照、不静默产缺输入的推算值；捕获窄异常类型，KeyboardInterrupt 不吞。"""
    import layer_estimate
    import loadgen

    try:
        requests_by_cell: dict[str, list[dict[str, Any]]] = {}
        for cell in plan.cells:
            trace_file = plan.trace_overrides.get(cell.cell_id) or config.trace_path(
                plan.tier, cell.cell_id
            )
            _, requests = loadgen.load_trace(trace_file)
            requests_by_cell[cell.cell_id] = requests
        return layer_estimate.build_estimate_section(requests_by_cell)
    except (OSError, ValueError, KeyError) as exc:
        return {"skipped": f"推算输入缺失: {exc}"}


if __name__ == "__main__":
    sys.exit(main())
