"""决策误差复核对照驱动：三遍组编排、逐请求对齐与硬断言。

对照在线决策与强制旁路两个实测边的决策误差。三遍组（D125）在同一固定种子
轨迹上各跑 reps 轮：正常组（kvferry，决策走真实仲裁）与强制对照组（fetch-all
强制取回、recompute-all 强制重算，决策经 force_action 旁路）；fetch-all 与
recompute-all 是归因用的调试臂（D234），不进族跑法，本工具是调试臂的单跑
入口。每轮前经编排钩子重启引擎清 KV 池，并把存储层经管理端点复位回空态
（三组同起点，对照成立前置）；决策服务由 bench 按轮启动与停止（D93 装置接
线），决策记录与退回、驱逐事件表按当轮轮目录注入；逐请求按 request id 对
齐 TTFT，每请求取 reps 轮中位数，强制取回与强制重算的中位数较小者为该请求
的实测最优边，对照正常组决策结果统计选错边占比与损失分布。

硬断言清单（任何一条不符立即终止并输出具体条目，禁止跑完再统一验收）：
1. 三遍组请求完成数一致；
2. 逐请求对齐后无缺行，强制组缺失的请求单独列出；
3. 全部 TTFT 非负且组内 p50 ≤ p99；
4. 强制组决策记录 source=bypass 覆盖率 100%；
5. 完成数等于发送数（总量守恒）；
6. 同种子同配置两次 rep 的输入侧产物（轨迹请求序列）逐字节一致。

逐请求 TTFT 与决策记录从每轮既有产物读取（run_meta.json 的聚合口径、
loadgen.log 的 request_done 事件、决策服务写入的 decision.jsonl），驱动不改
既有组运行语义；引擎命令构造复用 loadgen.build_vllm_command。产物根经
config.stage_root 分冒烟与正式两根（prod 与 smoke 目录树同构，互不共用）。
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import statistics
import sys
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import config
import layer_metrics
import record

# request id 归一函数单点在 layer_metrics（D125 对齐键空间），层等待读数解
# 析与对齐共用同一口径；这里保留原名引用，模块内调用与既有测试
# 的属性访问不中断。
_external_request_id = layer_metrics.external_request_id
_strip_round_prefix = layer_metrics.strip_round_prefix

RECHECK_GROUPS = ("kvferry", "fetch-all", "recompute-all")
NORMAL_GROUP = "kvferry"
FORCED_GROUPS = ("fetch-all", "recompute-all")
DEFAULT_REPS = config.DEFAULT_RECHECK_REPS
DEFAULT_RECHECK_MODE = "warm"

SOURCE_ARBITER = "arbiter"
SOURCE_BYPASS = "bypass"

ACTION_RETRIEVE = "retrieve"
ACTION_RECOMPUTE = "recompute"
ACTION_NOT_RETRIEVABLE = "not_retrievable"

DECISION_FILE = "decision.jsonl"
LOADGEN_LOG_FILE = "loadgen.log"

ASSERT_COMPLETED_COUNTS_EQUAL = 1
ASSERT_ALIGNMENT_COMPLETE = 2
ASSERT_TTFT_SANE = 3
ASSERT_BYPASS_COVERAGE = 4
ASSERT_CONSERVATION = 5
ASSERT_TRACE_REPRODUCIBLE = 6
ASSERTIONS = (
    ASSERT_COMPLETED_COUNTS_EQUAL,
    ASSERT_ALIGNMENT_COMPLETE,
    ASSERT_TTFT_SANE,
    ASSERT_BYPASS_COVERAGE,
    ASSERT_CONSERVATION,
    ASSERT_TRACE_REPRODUCIBLE,
)

EngineHook = Callable[[str, int], None]
RoundRunner = Callable[[str, int], "RepArtifacts"]


class HardAssertionError(RuntimeError):
    """硬断言失败异常：code 为断言条目号，消息携带具体条目内容。"""

    def __init__(self, code: int, message: str) -> None:
        super().__init__(f"硬断言 {code}: {message}")
        self.code = code


@dataclass(frozen=True)
class RepArtifacts:
    """单组单 rep 的轮产物视图：完成数、逐请求 TTFT、决策记录与轨迹指纹。

    ttft_ms 只收非空 TTFT（request_done 事件无值不进表），decisions 按
    request id 收决策记录行（同请求多行按回填语义取末行）。
    """

    group: str
    rep: int
    n_planned: int
    n_completed: int
    ttft_ms: dict[str, float]
    decisions: dict[str, dict[str, Any]]
    trace_sha256: str
    failed_by_cause: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class RecheckPlan:
    """对照实验计划：三遍组共用同格轨迹与引擎装配参数（R3 全族同值）。"""

    tier: str
    cell: config.Cell
    model_path: Path
    kv_pool_gib: int
    replicas: int
    port: int
    gateway: str
    engine_ports: tuple[int, ...]
    mode: str = DEFAULT_RECHECK_MODE
    reps: int = DEFAULT_REPS
    max_output_tokens: int = config.DEFAULT_MAX_OUTPUT_TOKENS
    max_inflight: int = 0
    request_timeout_s: float = config.DEFAULT_REQUEST_TIMEOUT_S


def _percentile(values: list[float], percent: float) -> float | None:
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


# -------------------------------------------------------------- 硬断言清单


def assert_conservation(
    n_sent: int,
    n_completed: int,
    *,
    group: str,
    rep: int,
    failed_by_cause: dict[str, int] | None = None,
) -> None:
    """硬断言 5：完成数等于发送数（总量守恒）。失败时带上轮内失败请求
    的归类计数，直接指向失败来源（网关无健康副本、连接错误、超时等）。"""
    if n_completed != n_sent:
        detail = f"发送 {n_sent} 完成数 {n_completed}"
        if failed_by_cause:
            detail += f"，失败分类 {failed_by_cause}"
        raise HardAssertionError(
            ASSERT_CONSERVATION,
            f"总量守恒不成立: 组 {group} rep {rep} {detail}",
        )


def assert_trace_reproducible(
    baseline_sha: str, sha: str, *, group: str, rep: int
) -> None:
    """硬断言 6：同种子同配置的轨迹请求序列逐字节一致（指纹取轨迹文件
    sha256，覆盖元数据行与全部请求行）。"""
    if sha != baseline_sha:
        raise HardAssertionError(
            ASSERT_TRACE_REPRODUCIBLE,
            f"同种子同配置轨迹逐字节不一致: 基准 {baseline_sha or '(空)'}，"
            f"组 {group} rep {rep} {sha or '(空)'}",
        )


def assert_bypass_coverage(
    decisions: dict[str, dict[str, Any]], *, group: str, rep: int
) -> None:
    """硬断言 4：强制组决策记录 source=bypass 覆盖率 100%。

    分母是决策记录行数，空表按覆盖率不成立处理（不视为 100% 通过）。
    """
    if not decisions:
        raise HardAssertionError(
            ASSERT_BYPASS_COVERAGE,
            f"组 {group} rep {rep} 决策记录为空，source=bypass 覆盖率不成立",
        )
    non_bypass = {
        request_id: str(row.get("source", ""))
        for request_id, row in decisions.items()
        if str(row.get("source", "")) != SOURCE_BYPASS
    }
    if non_bypass:
        sample = dict(sorted(non_bypass.items())[:5])
        raise HardAssertionError(
            ASSERT_BYPASS_COVERAGE,
            f"组 {group} rep {rep} source=bypass 覆盖率不足 100%: 非 bypass "
            f"{len(non_bypass)}/{len(decisions)} 条, 示例 {sample}",
        )


def assert_completed_counts_equal(counts: dict[str, int], *, rep: int) -> None:
    """硬断言 1：三遍组同 rep 的请求完成数一致。"""
    if len(set(counts.values())) > 1:
        detail = "、".join(
            f"{group}={count}" for group, count in sorted(counts.items())
        )
        raise HardAssertionError(
            ASSERT_COMPLETED_COUNTS_EQUAL,
            f"三遍组 rep {rep} 请求完成数不一致: {detail}",
        )


def assert_ttft_sane(values: list[float], *, label: str) -> None:
    """硬断言 3：全部 TTFT 非负且组内 p50 ≤ p99。"""
    negatives = [value for value in values if value < 0]
    if negatives:
        raise HardAssertionError(
            ASSERT_TTFT_SANE,
            f"{label} 出现负 TTFT: {sorted(negatives)[:5]}（共 {len(negatives)} 条）",
        )
    p50 = _percentile(values, 50)
    p99 = _percentile(values, 99)
    if p50 is not None and p99 is not None and p50 > p99:
        raise HardAssertionError(
            ASSERT_TTFT_SANE,
            f"{label} 分位失序: p50 {p50:.3f} > p99 {p99:.3f}",
        )


def assert_alignment_complete(
    missing: dict[str, list[str]],
    decision_missing: dict[str, list[str]],
    base_size: int,
) -> None:
    """硬断言 2：逐请求对齐后无缺行，缺失请求按组单独列出。"""
    if missing:
        raise HardAssertionError(
            ASSERT_ALIGNMENT_COMPLETE,
            f"逐请求对齐缺行（基准集 {base_size} 请求）: {missing}",
        )
    if decision_missing:
        raise HardAssertionError(
            ASSERT_ALIGNMENT_COMPLETE,
            f"正常组决策记录缺行（基准集 {base_size} 请求）: {decision_missing}",
        )


# -------------------------------------------------------------- 对齐与对照


def _decision_edge(action: str) -> str:
    """决策动作到对照边的映射：retrieve 按取回边，其余动作（含 not_retrievable）
    按重算边——connector 对非取回动作返回 None 走引擎原生 prefill，即重算语义
    （与 D125 旁路不可取回输出重算同口径）。"""
    return "retrieve" if action == ACTION_RETRIEVE else "recompute"


def _majority_action(actions: list[str]) -> str | None:
    """正常组 reps 轮决策动作的众数；无唯一众数返回 None（决策不稳定）。"""
    ordered = Counter(actions).most_common(2)
    if not ordered:
        return None
    if len(ordered) > 1 and ordered[0][1] == ordered[1][1]:
        return None
    return ordered[0][0]


def align_requests(
    artifacts: dict[tuple[str, int], RepArtifacts],
    reps: int,
    local_hits: set[str] | None = None,
) -> list[dict[str, Any]]:
    """逐请求按 request id 对齐三遍组 TTFT 并产出对照行。

    对齐键是归一后的轨迹请求 id：负载台的 X-Request-Id 与 connector 决策查询
    的 request_id 经 _external_request_id 与 _strip_round_prefix 归一（剥
    cmpl 包装与 {mode}{rep}- 轮前缀），id 编码 mode 与 rep 不编码组，跨组
    跨 rep 同序号即同轨迹请求。
    对齐全集取三组全部 rep 的 TTFT 键并集：任何组任何 rep 缺请求（含正常组
    自身各 rep 间不齐）或正常组决策记录缺行都按硬断言 2 终止，交集基准会把
    共同缺失的请求静默排除，不采用。实测最优边取强制取回与强制重算中位数的
    较小者，两者相等记 tie（决策不选错、损失记零）。
    local_hits 是引擎日志判定为本地前缀全命中的请求 id（D67：已命中前缀不进
    决策查询，此类请求合法地无决策行）：从正常组决策缺行检查中豁免，并从对照
    行排除——三组对该请求都是本地 prefill，取回决策无从谈起，计入误差只会
    制造假选错。
    """
    base_ids: set[str] = set()
    for group in RECHECK_GROUPS:
        for rep in range(1, reps + 1):
            base_ids |= set(artifacts[(group, rep)].ttft_ms)
    missing: dict[str, list[str]] = {}
    for group in RECHECK_GROUPS:
        for rep in range(1, reps + 1):
            absent = sorted(base_ids - set(artifacts[(group, rep)].ttft_ms))
            if absent:
                missing[f"{group}-{rep}"] = absent
    decision_missing: dict[str, list[str]] = {}
    exempt = local_hits or set()
    # 豁免只对当轮无决策行的请求生效：引擎日志跨组跨轮追加，历史轮的本地
    # 全命中行经 request id 归一化后与本轮同 id，整表照搬会把本轮进过决策
    # 查询的请求也豁免掉，对照行被清空。D67 语义是「本地全命中不进决策查
    # 询」，当轮有决策行即进过决策查询，与豁免互斥。
    exempt_by_rep = {
        rep: exempt - set(artifacts[(NORMAL_GROUP, rep)].decisions)
        for rep in range(1, reps + 1)
    }
    exempt_final = set.intersection(*exempt_by_rep.values()) if exempt_by_rep else set()
    for rep in range(1, reps + 1):
        absent = sorted(
            base_ids
            - set(artifacts[(NORMAL_GROUP, rep)].decisions)
            - exempt_by_rep[rep]
        )
        if absent:
            decision_missing[f"{NORMAL_GROUP}-{rep}"] = absent
    assert_alignment_complete(missing, decision_missing, len(base_ids))

    edge_median_group = {"retrieve": "fetch-all", "recompute": "recompute-all"}
    rows: list[dict[str, Any]] = []
    for request_id in sorted(base_ids - exempt_final):
        medians = {
            group: statistics.median(
                [
                    artifacts[(group, rep)].ttft_ms[request_id]
                    for rep in range(1, reps + 1)
                ]
            )
            for group in RECHECK_GROUPS
        }
        if medians["fetch-all"] < medians["recompute-all"]:
            best_edge, best_median = "retrieve", medians["fetch-all"]
        elif medians["recompute-all"] < medians["fetch-all"]:
            best_edge, best_median = "recompute", medians["recompute-all"]
        else:
            best_edge, best_median = "tie", None
        decision_action = _majority_action(
            [
                str(
                    artifacts[(NORMAL_GROUP, rep)]
                    .decisions[request_id]
                    .get("action", "")
                )
                for rep in range(1, reps + 1)
                if request_id in artifacts[(NORMAL_GROUP, rep)].decisions
            ]
        )
        if decision_action is None:
            effective_edge = None
            mismatch = True
            loss_ms = None
        else:
            effective_edge = _decision_edge(decision_action)
            if best_edge == "tie" or effective_edge == best_edge:
                mismatch = False
                loss_ms = 0.0
            else:
                mismatch = True
                loss_ms = medians[edge_median_group[effective_edge]] - best_median
        rows.append(
            {
                "request_id": request_id,
                "median_ms": medians,
                "best_edge": best_edge,
                "decision_action": decision_action,
                "effective_edge": effective_edge,
                "mismatch": mismatch,
                "loss_ms": loss_ms,
            }
        )
    return rows


def build_summary(
    plan: RecheckPlan,
    artifacts: dict[tuple[str, int], RepArtifacts],
    rows: list[dict[str, Any]],
) -> dict[str, Any]:
    """对照汇总：选错边占比、损失分布 P50/P99、组 TTFT 汇总列与各轮明细。

    损失分布只收选错且可计量的请求（决策不稳定无单一决策边，损失不入分布）。
    """
    mismatches = [row for row in rows if row["mismatch"]]
    losses = [row["loss_ms"] for row in mismatches if row["loss_ms"] is not None]
    groups: dict[str, Any] = {}
    runs: dict[str, Any] = {}
    for group in RECHECK_GROUPS:
        medians = [row["median_ms"][group] for row in rows]
        groups[group] = {
            "ttft_p50_ms": _percentile(medians, 50),
            "ttft_p99_ms": _percentile(medians, 99),
        }
        runs[group] = {}
        for rep in range(1, plan.reps + 1):
            art = artifacts[(group, rep)]
            values = list(art.ttft_ms.values())
            runs[group][str(rep)] = {
                "n_planned": art.n_planned,
                "n_completed": art.n_completed,
                "ttft_p50_ms": _percentile(values, 50),
                "ttft_p99_ms": _percentile(values, 99),
            }
    return {
        "tier": plan.tier,
        "cell": plan.cell.cell_id,
        "mode": plan.mode,
        "reps": plan.reps,
        "n_requests": len(rows),
        "n_mismatch": len(mismatches),
        "mismatch_ratio": (len(mismatches) / len(rows)) if rows else None,
        "loss_p50_ms": _percentile(losses, 50),
        "loss_p99_ms": _percentile(losses, 99),
        "groups": groups,
        "runs": runs,
        "assertions": {str(code): "ok" for code in ASSERTIONS},
    }


# -------------------------------------------------------------- 报告产出


def report_dir(root: Path, plan: RecheckPlan, explicit: Path | None = None) -> Path:
    """对照报告目录：显式指定按给值，否则按 根/recheck/档/格/跑法-UTC时刻
    生成；目录已存在拒绝覆盖（与 run_round 轮目录同口径）。"""
    if explicit is not None:
        if explicit.exists():
            raise RuntimeError(f"对照报告目录已存在，拒绝覆盖: {explicit}")
        return explicit
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    path = root / "recheck" / plan.tier / plan.cell.cell_id / f"{plan.mode}-{stamp}"
    if path.exists():
        raise RuntimeError(f"对照报告目录已存在，拒绝覆盖: {path}")
    return path


def write_report(
    directory: Path, rows: list[dict[str, Any]], summary: dict[str, Any]
) -> None:
    """落盘逐请求对齐表 alignment.jsonl 与汇总 report.json。"""
    directory.mkdir(parents=True, exist_ok=True)
    alignment_path = directory / "alignment.jsonl"
    for row in rows:
        record.append_jsonl(alignment_path, row)
    report_path = directory / "report.json"
    with open(report_path, "w", encoding="utf-8", newline="\n") as handle:
        json.dump(summary, handle, ensure_ascii=False, indent=2)
        handle.write("\n")


# -------------------------------------------------------------- 三遍组编排


def run_recheck(
    plan: RecheckPlan,
    *,
    engine_hook: EngineHook,
    round_runner: RoundRunner,
    root: Path,
    explicit_report_dir: Path | None = None,
) -> dict[str, Any]:
    """编排三遍组 × reps 轮：每 rep 前钩子重启清态，断言随数据就绪即时执行。

    断言执行时点：守恒（5）、轨迹指纹（6）与强制组 bypass 覆盖率（4）在各轮
    产物返回后立即核对，组间完成数一致（1）与 TTFT 口径（3）在每 rep 三组收
    齐后立即核对，对齐缺行（2）在对齐时核对——任一不符即抛 HardAssertionError
    终止，不进入后续轮次与报告。
    """
    # 族外执行装置拒绝（D326）：复核三遍组只走 bench 组，PD 族与 TP 族的组态
    # 由各自脚本承载，本入口不拉起。
    for group in RECHECK_GROUPS:
        runtime_error = config.group_runtime_error(group)
        if runtime_error:
            raise ValueError(runtime_error)
    artifacts: dict[tuple[str, int], RepArtifacts] = {}
    baseline_sha: str | None = None
    for rep in range(1, plan.reps + 1):
        rep_arts: dict[str, RepArtifacts] = {}
        for group in RECHECK_GROUPS:
            engine_hook(group, rep)
            art = round_runner(group, rep)
            if art.group != group or art.rep != rep:
                raise RuntimeError(
                    f"轮产物标识不符: 请求 {group}-{rep}，返回 {art.group}-{art.rep}"
                )
            assert_conservation(
                art.n_planned,
                art.n_completed,
                group=group,
                rep=rep,
                failed_by_cause=art.failed_by_cause,
            )
            if baseline_sha is None:
                baseline_sha = art.trace_sha256
            else:
                assert_trace_reproducible(
                    baseline_sha, art.trace_sha256, group=group, rep=rep
                )
            if group in FORCED_GROUPS:
                assert_bypass_coverage(art.decisions, group=group, rep=rep)
            artifacts[(group, rep)] = art
            rep_arts[group] = art
        assert_completed_counts_equal(
            {group: art.n_completed for group, art in rep_arts.items()}, rep=rep
        )
        for group, art in rep_arts.items():
            assert_ttft_sane(list(art.ttft_ms.values()), label=f"组 {group} rep {rep}")
    local_hits = local_hit_request_ids(
        plan.tier,
        [int(p) for p in plan.engine_ports],
        mode=plan.mode,
        reps=plan.reps,
    )
    rows = align_requests(artifacts, plan.reps, local_hits=local_hits)
    for group in RECHECK_GROUPS:
        assert_ttft_sane(
            [row["median_ms"][group] for row in rows],
            label=f"组 {group} 逐请求中位数",
        )
    summary = build_summary(plan, artifacts, rows)
    directory = report_dir(root, plan, explicit_report_dir)
    write_report(directory, rows, summary)
    summary["report_dir"] = str(directory)
    return summary


_LOOKUP_LINE_RE = re.compile(
    r"upstream lookup request_id=(\S+) blocks=(\d+) matched=\d+"
)


def local_hit_request_ids(
    tier: str, engine_ports: list[int], *, mode: str, reps: int
) -> set[str]:
    """从引擎日志收集本地前缀全命中的请求 id（轨迹请求空间）。

    D67：已命中前缀不进决策查询，前缀全命中（start_block >= blocks）的请求
    合法地无决策行。引擎日志是共享 logs 层产物，行含结构化 lookup 字段；解析
    失败或文件缺失按空集合处理，不阻塞对齐。三组共用引擎端口，日志跨组追加，
    命中行只需存在即构成豁免证据。日志行 id 带轮前缀而不带轮号，归一按 mode
    与 reps 范围逐个尝试剥 {mode}{rep}- 前缀（D125 三遍组键归一口径）。"""
    hits: set[str] = set()
    from loadgen import ENGINE_LOG_PREFIX

    for port in engine_ports:
        log_path = config.logs_dir(tier) / f"{ENGINE_LOG_PREFIX}{port}.log"
        if not log_path.is_file():
            continue
        with open(log_path, encoding="utf-8", errors="ignore") as handle:
            for line in handle:
                m = _LOOKUP_LINE_RE.search(line)
                if not m:
                    continue
                blocks, start_block = int(m.group(2)), 0
                sb = re.search(r"start_block=(\d+)", line)
                if sb:
                    start_block = int(sb.group(1))
                if blocks > 0 and start_block >= blocks:
                    raw = _external_request_id(m.group(1))
                    normalized = raw
                    for rep in range(1, reps + 1):
                        stripped = _strip_round_prefix(raw, mode, rep)
                        if stripped != raw:
                            normalized = stripped
                            break
                    hits.add(normalized)
    return hits


def collect_rep_artifacts(
    run_dir: Path, group: str, rep: int, *, mode: str
) -> RepArtifacts:
    """从轮目录既有产物解析 RepArtifacts：run_meta 聚合口径、loadgen.log 的
    request_done 逐请求 TTFT、决策记录逐行（同请求多行按回填语义取末行）。
    TTFT 键与决策键统一剥 {mode}{rep}- 轮前缀归一到轨迹请求空间（D125），
    跨 rep 同序号即同请求，对齐与中位数按轨迹键成立。"""
    meta = record.read_run_meta(run_dir)
    metrics = meta.get("metrics") or {}
    ttft_ms: dict[str, float] = {}
    log_path = run_dir / LOADGEN_LOG_FILE
    if log_path.is_file():
        with open(log_path, encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(event, dict) or event.get("event") != "request_done":
                    continue
                request_id = _strip_round_prefix(
                    str(event.get("request_id") or ""), mode, rep
                )
                value = event.get("ttft_ms")
                if request_id and value is not None:
                    ttft_ms[request_id] = float(value)
    decisions: dict[str, dict[str, Any]] = {}
    decision_path = run_dir / DECISION_FILE
    if decision_path.is_file():
        with open(decision_path, encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    row = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(row, dict):
                    continue
                request_id = _strip_round_prefix(
                    _external_request_id(str(row.get("request_id") or "")), mode, rep
                )
                if request_id:
                    decisions[request_id] = row
    causes = metrics.get("n_failed_by_cause")
    failed_by_cause = (
        {str(key): int(value) for key, value in causes.items()}
        if isinstance(causes, dict)
        else {}
    )
    return RepArtifacts(
        group=group,
        rep=rep,
        n_planned=int(metrics.get("n_planned") or 0),
        n_completed=int(metrics.get("n_completed") or 0),
        ttft_ms=ttft_ms,
        decisions=decisions,
        trace_sha256=str(meta.get("trace_sha256") or ""),
        failed_by_cause=failed_by_cause,
    )


# -------------------------------------------------------------- 真实编排入口


def make_engine_hook(plan: RecheckPlan) -> EngineHook:
    """真实重启清态钩子：组首 rep 经 start_engine 按组装配拉起（强制对照组与
    正常组的引擎命令不同，组切换即换装配），同组后续 rep 经 reset_engine 重启
    副本清 KV 池。存储层复位接在引擎清态之后（start_engine 与 reset_engine
    内部均经 loadgen._clear_storage 调存储管理端点，此时无在飞写，无在飞请求）。
    引擎命令构造复用 loadgen.build_vllm_command。决策服务按轮由 bench 管理
    生命周期（D93 装置接线）：引擎清态后、run_round 前启动当轮实例，三个路径
    env 指向当轮轮目录；门槛直接用 RECHECK_GROUPS 而非依赖表的
    decision-service 标记——两个强制组走 force_action 旁路，决策记录与事件
    仍由决策服务写入（GROUP_DEPENDENCIES 未给它们标 decision-service）。
    start_decision_for_round 内部先停上一轮实例，组间与轮间切换统一承载，
    最后一轮实例由真实入口 main 的 finally 停止（成功或抛错都执行）。"""
    import loadgen

    def hook(group: str, rep: int) -> None:
        if rep == 1:
            loadgen.start_engine(
                tier=plan.tier,
                model_path=plan.model_path,
                base_port=plan.port,
                kv_pool_gib=plan.kv_pool_gib,
                replicas=plan.replicas,
                group=group,
            )
        else:
            loadgen.reset_engine(plan.tier, group)
        if group in RECHECK_GROUPS:
            loadgen.start_decision_for_round(
                tier=plan.tier,
                group=group,
                cell_id=plan.cell.cell_id,
                mode=plan.mode,
                rep=rep,
            )

    return hook


def make_round_runner(plan: RecheckPlan) -> RoundRunner:
    """真实轮执行：构造 RoundSpec 走既有 run_round 通路，产物就地解析。"""
    import loadgen

    def runner(group: str, rep: int) -> RepArtifacts:
        spec = loadgen.RoundSpec(
            tier=plan.tier,
            cell=plan.cell,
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
        )
        if plan.mode == "warm":
            # 热态轮的命中起点：先用同一轨迹把块灌进存储，等清单同步窗，再重
            # 启引擎清本地前缀缓存并保住存储块。不重启引擎时整段 prompt 在本地
            # 前缀缓存里命中，连接器在无块可查处提前返回，外部查询一次都不发；
            # 清存储则当轮无块可命中，两者都让热态轮退化成冷态轮。
            loadgen.warmup_round(spec)
            time.sleep(config.WARMUP_SETTLE_S)
            loadgen.reset_engine(plan.tier, group, clear_storage=False)
        result = loadgen.run_round(spec)
        return collect_rep_artifacts(
            Path(result["run_dir"]), group, rep, mode=plan.mode
        )

    return runner


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="bench/recheck.py",
        description="决策误差复核对照驱动：三遍组编排、逐请求对齐与硬断言。",
    )
    parser.add_argument("--tier", required=True, help="模型档 S / M / L")
    parser.add_argument("--cell", default=config.DEFAULT_CELL, help="格 ID（单格）")
    parser.add_argument(
        "--mode",
        default=DEFAULT_RECHECK_MODE,
        choices=("cold", "warm"),
        help="轮跑法，默认 warm",
    )
    parser.add_argument(
        "--reps", type=int, default=config.DEFAULT_RECHECK_REPS, help="每遍组轮数"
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
    cell = config.parse_cell(args.cell)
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
    # --stage 显式声明时写回环境变量：轮产物目录（config.round_dir）、引擎与
    # 预热日志目录（config.logs_dir）的 stage 均读该变量，写回后与报告根
    # （stage_root）同根，对照组轮产物与报告不跨 stage。缺省（未声明）保持
    # 环境变量现状，与逐轮产物、日志走同一缺省链。
    report_root = config.stage_root(args.stage)
    if args.stage is not None:
        os.environ[config.ENV_RECHECK_STAGE] = args.stage.strip().lower()
    plan = RecheckPlan(
        tier=tier,
        cell=cell,
        model_path=model_path,
        kv_pool_gib=int(registry["kv_pool_gib"]),
        replicas=int(registry["replicas"]),
        port=args.port if args.port is not None else int(registry["base_port"]),
        gateway=config.gateway_endpoint() or "",
        engine_ports=tuple(int(proc["port"]) for proc in registry["procs"]),
        mode=args.mode,
        reps=args.reps,
    )
    try:
        summary = run_recheck(
            plan,
            engine_hook=make_engine_hook(plan),
            round_runner=make_round_runner(plan),
            root=report_root,
            explicit_report_dir=(
                Path(args.report_dir).expanduser() if args.report_dir else None
            ),
        )
    finally:
        # D93 装置接线：bench 按轮启动的决策服务实例在主流程成功或抛错后都要
        # 清理（finally 语义）；hook 内启动时已停旧实例，此处收尾最后一轮实例。
        loadgen.stop_managed_decision()
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
