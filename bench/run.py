"""装置唯一命令入口：tracegen、up、run、reset、collect（D12）。"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import config
import record

# 逐格验收落盘文件名：每格乘组态的全部轮跑完后写一份，含有效/作废结论
# 与作废归因。
CELL_ACCEPT_FILE = "accept.json"

# 作废归因类别（D 号/R 号）：把 loadgen 透传的 validity.reasons 判据文本归到
# 被测系统或装置两类，并在 run.py 层组装处置动作，不改 loadgen 的判据实现。
_INVALID_CATEGORY_SUT = "sut"
_INVALID_CATEGORY_HARNESS = "harness"
_INVALID_CATEGORY_MIXED = "mixed"

# 判据关键字到类别的映射：现有五条判据（对账、饱和、压力档、表签名、决策
# 分布）都是装置侧读数校验，归装置；其余命中完成数/报错的归被测系统。未命中
# 按装置。
_REASON_CATEGORY_KEYWORDS = (
    ("对账", _INVALID_CATEGORY_HARNESS),
    ("饱和", _INVALID_CATEGORY_HARNESS),
    ("压力档", _INVALID_CATEGORY_HARNESS),
    ("签名", _INVALID_CATEGORY_HARNESS),
    ("决策分布", _INVALID_CATEGORY_HARNESS),
    ("完成", _INVALID_CATEGORY_SUT),
    ("error", _INVALID_CATEGORY_SUT),
)
_CATEGORY_ACTION = {
    _INVALID_CATEGORY_HARNESS: "修装置后重跑该轮",
    _INVALID_CATEGORY_SUT: "重跑该轮",
    _INVALID_CATEGORY_MIXED: "修装置并重跑该轮",
}


def _print_error(message: str) -> None:
    print(f"错误: {message}", file=sys.stderr)


def _add_tier(parser: argparse.ArgumentParser, required: bool = True) -> None:
    parser.add_argument("--tier", required=required, help="模型档 S / M / L")


def _add_run_knobs(parser: argparse.ArgumentParser) -> None:
    # up 与 run 共用的容量与轮次旋钮：KV 池容量与副本数全族同值（R3）。
    parser.add_argument(
        "--cell", default=config.DEFAULT_CELL, help="格 ID，或 all 表示该族格集串行"
    )
    parser.add_argument(
        "--kv-pool-gib", type=int, default=None, help="KV 池容量（GiB），全族同值"
    )
    parser.add_argument(
        "--replicas", type=int, default=None, help="引擎副本数，全族同值"
    )
    parser.add_argument(
        "--reps",
        type=int,
        default=None,
        help="每格每态跑的轮数；族编排未显式给出时按族取值（D261，对照族 5 其余 2），单格跑缺省 2",
    )


def _add_model_runtime(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--model-path", default=None, help="模型本地路径")
    parser.add_argument("--port", type=int, default=None, help="vLLM 基准端口")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="bench/run.py",
        description="KVFerry 实验装置：轨迹生成、拉起、跑轮、复位与汇总。",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    tracegen = subparsers.add_parser("tracegen", help="生成轨迹")
    _add_tier(tracegen)
    tracegen.add_argument("--cell", default=config.DEFAULT_CELL, help="格 ID，或 all")
    tracegen.add_argument("--base-trace", default=None, help="Mooncake 底稿 JSONL")
    tracegen.add_argument("--corpus", default=None, help="本地语料文本文件")
    tracegen.add_argument(
        "--baseline-rate", type=float, default=None, help="基线完成速率（req/s）"
    )
    tracegen.add_argument(
        "--seed", type=int, default=config.DEFAULT_SEED, help="随机种子"
    )
    tracegen.add_argument("--n-requests", type=int, default=None, help="每格请求数")
    _add_model_runtime(tracegen)
    tracegen.add_argument("--dry-run", action="store_true", help="只打印计划，不落盘")
    tracegen.set_defaults(handler=cmd_tracegen)

    up = subparsers.add_parser("up", help="拉起网关检查与引擎副本")
    _add_tier(up)
    _add_run_knobs(up)
    up.add_argument(
        "--group", default="native", help="基组名：" + " / ".join(config.GROUPS)
    )
    _add_model_runtime(up)
    up.add_argument("--dry-run", action="store_true", help="只打印计划，不启动进程")
    up.set_defaults(handler=cmd_up)

    run = subparsers.add_parser("run", help="跑单格组态或整族")
    _add_tier(run)
    _add_run_knobs(run)
    run.add_argument(
        "--family",
        default=None,
        choices=tuple(config.FAMILIES),
        help="族编排，决定该轮跑的组态集与格集（D231）",
    )
    run.add_argument(
        "--group",
        default=None,
        help="组态名 <基组名>-cold / <基组名>-warm（D232）；--family 给定时不参与编排",
    )
    run.add_argument(
        "--max-output-tokens",
        type=int,
        default=config.DEFAULT_MAX_OUTPUT_TOKENS,
        help="每请求输出 token 上限",
    )
    run.add_argument("--max-inflight", type=int, default=0, help="并发上限，0 表示不限")
    run.add_argument(
        "--request-timeout-s",
        type=float,
        default=config.DEFAULT_REQUEST_TIMEOUT_S,
        help="单请求超时（秒）",
    )
    run.add_argument(
        "--stage", default=None, help="产物根阶段 smoke / prod，缺省读环境变量"
    )
    run.add_argument("--dry-run", action="store_true", help="只打印计划，不发请求")
    run.set_defaults(handler=cmd_run)

    reset = subparsers.add_parser("reset", help="手动重启副本并清空 KV 池与存储层")
    _add_tier(reset)
    reset.add_argument(
        "--group", default="native", help="基组名：" + " / ".join(config.GROUPS)
    )
    reset.add_argument("--dry-run", action="store_true", help="只打印计划，不执行复位")
    reset.set_defaults(handler=cmd_reset)

    collect = subparsers.add_parser("collect", help="汇总每轮有效结果")
    _add_tier(collect)
    collect.add_argument(
        "--group", default="all", help="组态名（D232）或基组名，或 all"
    )
    collect.add_argument(
        "--stage", default=None, help="产物根阶段 smoke / prod，缺省读环境变量"
    )
    collect.set_defaults(handler=cmd_collect)

    return parser


def cmd_tracegen(args: argparse.Namespace) -> int:
    import tracegen

    tier = config.normalize_tier(args.tier)
    model_path = (
        Path(args.model_path).expanduser()
        if args.model_path
        else config.default_model_path(tier)
    )
    base_trace = Path(args.base_trace).expanduser() if args.base_trace else None
    corpus = Path(args.corpus).expanduser() if args.corpus else None
    return tracegen.run_tracegen(
        tier=tier,
        cell_arg=args.cell,
        base_trace_path=base_trace,
        corpus_path=corpus,
        model_path=model_path,
        baseline_rate=args.baseline_rate,
        seed=args.seed,
        n_requests=args.n_requests,
        dry_run=args.dry_run,
    )


def cmd_up(args: argparse.Namespace) -> int:
    import loadgen

    tier = config.normalize_tier(args.tier)
    group = config.resolve_group(args.group)
    if group == "all":
        raise ValueError("up 的 --group 只能取单个组")
    # 族外执行装置拒绝（D326）：PD 族与 TP 族的组态由各自脚本承载，up 不装配。
    runtime_error = config.group_runtime_error(group)
    if runtime_error:
        _print_error(runtime_error)
        return 2
    dependency_error = config.group_dependency_error(group)
    if dependency_error:
        _print_error(dependency_error)
        return 2
    model_path = (
        Path(args.model_path).expanduser()
        if args.model_path
        else config.default_model_path(tier)
    )
    port = args.port if args.port is not None else config.DEFAULT_PORT
    params = config.group_launch_params(group)
    if args.dry_run:
        print(f"up tier={tier} group={group} model_path={model_path} port={port}")
        print(
            f"kv_pool_gib={args.kv_pool_gib} replicas={args.replicas} params={params}"
        )
        print(f"gateway={config.gateway_endpoint() or '(未配置)'}")
        return 0
    if args.kv_pool_gib is None:
        raise ValueError("up 需要 --kv-pool-gib")
    if args.replicas is None:
        raise ValueError("up 需要 --replicas")
    registry = loadgen.start_engine(
        tier=tier,
        model_path=model_path,
        base_port=port,
        kv_pool_gib=args.kv_pool_gib,
        replicas=args.replicas,
        group=group,
    )
    ports = ", ".join(str(proc["port"]) for proc in registry["procs"])
    print(f"已拉起 {len(registry['procs'])} 个副本，端口 {ports}")
    print(f"进程登记: {config.procs_path(tier)}")
    return 0


def _registry_values(
    args: argparse.Namespace, registry: dict[str, Any]
) -> tuple[int, int, list[int]]:
    # KV 池容量与副本数全族同值（R3）；装配与登记组的核对在轮次循环内按
    # 当轮基组名执行（D232：冷态轮经复位按基组重建装配，热态轮复用装配）。
    kv_pool_gib = int(registry["kv_pool_gib"])
    replicas = int(registry["replicas"])
    if args.kv_pool_gib is not None and args.kv_pool_gib != kv_pool_gib:
        raise ValueError(
            f"--kv-pool-gib={args.kv_pool_gib} 与 up 登记值 {kv_pool_gib} 不一致（R3：全族同值）"
        )
    if args.replicas is not None and args.replicas != replicas:
        raise ValueError(
            f"--replicas={args.replicas} 与 up 登记值 {replicas} 不一致（R3：全族同值）"
        )
    ports = [int(proc["port"]) for proc in registry["procs"]]
    if args.port is not None and args.port != int(registry["base_port"]):
        raise ValueError(
            f"--port={args.port} 与 up 登记基准端口 {registry['base_port']} 不一致"
        )
    return kv_pool_gib, replicas, ports


def _reason_category(reason: str) -> str:
    text = (reason or "").strip()
    for keyword, category in _REASON_CATEGORY_KEYWORDS:
        if keyword in text:
            return category
    # 未命中关键字按装置归因：现有 validity 判据全部校验装置侧读数。
    return _INVALID_CATEGORY_HARNESS


def classify_round_attribution(valid: bool, reasons: list[str]) -> dict[str, Any]:
    """组装单轮归因：有效轮三字段留空；作废轮逐条原因归类并给处置动作。"""
    if valid:
        return {"category": None, "action": None, "items": []}
    items = [
        {"reason": reason, "category": _reason_category(reason), "action": None}
        for reason in reasons
    ]
    categories = {item["category"] for item in items}
    if len(categories) > 1:
        category = _INVALID_CATEGORY_MIXED
    elif categories:
        category = next(iter(categories))
    else:
        category = _INVALID_CATEGORY_HARNESS
    action = _CATEGORY_ACTION[category]
    for item in items:
        item["action"] = action
    return {"category": category, "action": action, "items": items}


def build_cell_acceptance(
    tier: str,
    group: str,
    stage: str,
    cell_id: str,
    rounds: list[dict[str, Any]],
) -> dict[str, Any]:
    """把一格一个组态的全部轮结果汇总成验收结论：有效/作废计数、按类别
    细分与逐轮明细。"""
    total = len(rounds)
    valid_rounds = sum(1 for item in rounds if item.get("valid"))
    invalid = total - valid_rounds
    by_category = {
        _INVALID_CATEGORY_SUT: 0,
        _INVALID_CATEGORY_HARNESS: 0,
        _INVALID_CATEGORY_MIXED: 0,
    }
    for item in rounds:
        if item.get("valid"):
            continue
        category = (item.get("attribution") or {}).get("category")
        if category in by_category:
            by_category[category] += 1
    return {
        "schema_version": 1,
        "tier": tier,
        "group": group,
        "cell": cell_id,
        "stage": stage,
        "total_rounds": total,
        "valid_rounds": valid_rounds,
        "invalid_rounds": invalid,
        "accepted": total > 0 and valid_rounds == total,
        "invalid_by_category": by_category,
        "rounds": rounds,
    }


def build_decision_distribution_verdict(
    tier: str,
    group: str,
    cell_id: str,
    mode: str,
) -> dict[str, Any]:
    """决策分布断言（D258，格级）：格收齐轮后汇总该格该组态全部有效轮的
    decision.jsonl 动作分布，取回占比为 0 或 1 判代价表错误或装配错误，
    该格该组态的全部读数不进结论。跨轮按行累加（同轮内同请求按回填语义
    取末行）；分母为 0 不判；调试臂走 force 旁路不判。"""
    import loadgen

    base = loadgen.base_group_of(group)
    if base not in config.DECISION_ARBITER_GROUPS:
        return {
            "ok": True,
            "note": "该组态不带决策记录，不判",
            "n_decisions": 0,
            "retrieve_ratio": None,
        }
    total = 0
    retrieve_count = 0
    rounds = 0
    for round_dir, _meta in record.iter_valid_round_metas(tier, group, cell_id, mode):
        rounds += 1
        actions = loadgen._decision_actions_by_request(round_dir / "decision.jsonl")
        total += len(actions)
        retrieve_count += sum(1 for action in actions.values() if action == "retrieve")
    if total == 0:
        return {
            "ok": True,
            "note": "决策记录缺失或无行，不判",
            "rounds": rounds,
            "n_decisions": 0,
            "retrieve_ratio": None,
        }
    ratio = retrieve_count / total
    ok = 0.0 < ratio < 1.0
    return {
        "ok": ok,
        "reason": None if ok else "决策分布断言不通过：取回占比落两端极值",
        "rounds": rounds,
        "n_decisions": total,
        "retrieve_count": retrieve_count,
        "retrieve_ratio": round(ratio, 6),
        "note": None,
    }


def write_cell_acceptance(cell_dir: Path, payload: dict[str, Any]) -> Path:
    """验收结论落盘到格目录：先写临时文件再原子替换，避免半截文件。"""
    cell_dir.mkdir(parents=True, exist_ok=True)
    target = cell_dir / CELL_ACCEPT_FILE
    tmp = cell_dir / (CELL_ACCEPT_FILE + ".tmp")
    with open(tmp, "w", encoding="utf-8", newline="\n") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    os.replace(tmp, target)
    return target


def filter_invalid_rounds(
    rounds: list[dict[str, Any]], category: str = "all"
) -> list[dict[str, Any]]:
    """按归因类别筛作废轮：category 取 all / sut / harness / mixed。"""
    invalid = [item for item in rounds if not item.get("valid")]
    if category == "all":
        return invalid
    return [
        item
        for item in invalid
        if (item.get("attribution") or {}).get("category") == category
    ]


def read_summary_rows(tier: str, stage: str) -> list[dict[str, str]]:
    path = config.summary_path(tier, stage)
    if not path.is_file():
        return []
    with open(path, encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def _row_valid_reps(row: dict[str, str]) -> int:
    try:
        return int(row.get("valid_reps") or 0)
    except (TypeError, ValueError):
        return 0


def _resolve_run_plan(
    args: argparse.Namespace,
) -> tuple[tuple[str, ...], tuple[config.Cell, ...], str | None]:
    """run 的编排仲裁（D235）：--family 给定时组态集取族表（D231），--cell
    all 表示该族格集串行，--group 不参与编排（显式同时给出报错）；单格跑
    取 --cell 单个格 ID 与 --group 单个组态名。返回族 ID 供 reps 按族取值
    （D261），单格跑族 ID 为 None。"""
    cell_arg = (args.cell or "").strip()
    if getattr(args, "family", None) is not None:
        if args.group is not None:
            raise ValueError(
                "--family 与 --group 不应同时给：族跑法的组态集由族表决定"
                "（D231），单格跑用 --cell <格 ID> --group <组态名>"
            )
        family = config.FAMILIES[args.family]
        configs = family["configs"]
        cells = (
            tuple(config.parse_cell(cell_id) for cell_id in family["cells"])
            if cell_arg == "all"
            else (config.parse_cell(cell_arg),)
        )
        return configs, cells, args.family
    if cell_arg == "all":
        raise ValueError(
            "--cell all 需要 --family：该族格集串行按族跑法执行（D235），"
            "单格跑用 --cell <格 ID> --group <组态名>"
        )
    configs = (args.group if args.group is not None else config.DEFAULT_GROUP,)
    return configs, (config.parse_cell(cell_arg),), None


def find_missing_smoke_rows(
    tier: str,
    configs: tuple[str, ...],
    cells: tuple[config.Cell, ...],
) -> list[tuple[str, str]]:
    """正式跑前核对冒烟根：每个格乘组态都要有一条有效轮数大于 0 的汇总
    行（D235），核对键为汇总行的 group 列（组态名，D232）与 mode 列（态
    值），缺行返回清单供阻断，冒烟通过才进正式根。"""
    rows = read_summary_rows(tier, config.RECHECK_STAGE_SMOKE)
    passed = {
        (row.get("group"), row.get("cell"), row.get("mode"))
        for row in rows
        if _row_valid_reps(row) > 0
    }
    missing: list[tuple[str, str]] = []
    for config_name in configs:
        _, state = config.parse_group_config(config_name)
        for cell in cells:
            if (config_name, cell.cell_id, state) not in passed:
                missing.append((cell.cell_id, config_name))
    return missing


def cmd_run(args: argparse.Namespace) -> int:
    import loadgen

    tier = config.normalize_tier(args.tier)
    configs, cells, family_id = _resolve_run_plan(args)
    parsed_configs: list[tuple[str, str, str]] = []
    for config_name in configs:
        # 组态名解析（D232）：基组名承载副本装配，态承载冷热规程。
        base, state = config.parse_group_config(config_name)
        parsed_configs.append((config_name, base, state))

    # 族外执行装置拒绝（D326）：PD 族与 TP 族的组态由各自脚本承载，run 的
    # 族编排不拉起这两族；校验在解析组态之后、任何引擎与存储动作之前。
    for base in dict.fromkeys(base for _, base, _ in parsed_configs):
        runtime_error = config.group_runtime_error(base)
        if runtime_error:
            _print_error(runtime_error)
            return 2

    # reps 按族取值（D261）：族编排未显式传 --reps 时取族级轮数（对照族 5，
    # 其余族 2），显式传值覆盖族值；单格跑缺省 DEFAULT_REPS。
    if args.reps is not None:
        reps = args.reps
    elif family_id is not None:
        reps = config.FAMILY_REPS[family_id]
    else:
        reps = config.DEFAULT_REPS
    if reps <= 0:
        raise ValueError("--reps 必须为正整数")
    if getattr(args, "stage", None) is not None:
        # --stage 显式声明时写回环境变量：逐轮产物、日志、汇总与冒烟核对同根
        # 都读该变量，正式跑前才能定位到 smoke 根（D 号/R 号）。
        os.environ[config.ENV_RECHECK_STAGE] = args.stage.strip().lower()
    stage = config.stage_root().name
    if not args.dry_run and stage == config.RECHECK_STAGE_PROD:
        missing = find_missing_smoke_rows(
            tier, tuple(name for name, _, _ in parsed_configs), cells
        )
        if missing:
            for cell_id, config_name in missing:
                _print_error(
                    f"冒烟根缺 {tier}/{config_name}/{cell_id} 的通过行，正式跑阻断"
                )
            _print_error(
                "正式跑前须先在 smoke 根跑通对应格并执行 collect 产出汇总，缺行不进 prod"
            )
            return 2
    registry = loadgen.load_registry(tier)
    if args.dry_run:
        kv_pool_gib = args.kv_pool_gib or (
            registry["kv_pool_gib"] if registry else "未定"
        )
        replicas = args.replicas or (registry["replicas"] if registry else "未定")
        family_text = f" family={args.family}" if getattr(args, "family", None) else ""
        print(
            f"run stage={stage} tier={tier}{family_text}"
            f" configs={','.join(name for name, _, _ in parsed_configs)}"
            f" cells={len(cells)}"
            f" reps={reps}"
            f" kv_pool_gib={kv_pool_gib} replicas={replicas}"
        )
        for cell in cells:
            for config_name, _, _ in parsed_configs:
                for rep in range(1, reps + 1):
                    print(f"{cell.cell_id}\t{config_name}-{rep}")
        return 0
    if registry is None:
        raise loadgen.EngineError(
            f"{tier} 档没有副本登记，先执行 up（{config.procs_path(tier)}）"
        )
    # 依赖就绪校验在 dry-run 之后：dry-run 只打印计划，不起引擎不发请求，
    # 依赖组件未就绪不阻断计划核对。
    for base in dict.fromkeys(base for _, base, _ in parsed_configs):
        dependency_error = config.group_dependency_error(base)
        if dependency_error:
            _print_error(dependency_error)
            return 2
    kv_pool_gib, replicas, ports = _registry_values(args, registry)
    gateway = config.gateway_endpoint()
    if not gateway:
        raise loadgen.GatewayError(
            f"未配置 {config.ENV_GATEWAY_ENDPOINT}；装置不降级为直连副本"
        )
    loadgen.check_gateway(gateway)
    model_path = (
        Path(args.model_path).expanduser()
        if args.model_path
        else Path(registry["model_path"])
    )

    failures = 0
    all_rounds: list[dict[str, Any]] = []
    for cell in cells:
        for config_name, base, state in parsed_configs:
            group_params = config.group_launch_params(base)
            cell_config_rounds: list[dict[str, Any]] = []
            for rep in range(1, reps + 1):
                spec = loadgen.RoundSpec(
                    tier=tier,
                    cell=cell,
                    mode=state,
                    group=config_name,
                    rep=rep,
                    kv_pool_gib=kv_pool_gib,
                    replicas=replicas,
                    model_path=model_path,
                    port=int(registry["base_port"]),
                    gateway=gateway,
                    engine_ports=ports,
                    group_params=group_params,
                    max_output_tokens=args.max_output_tokens,
                    max_inflight=args.max_inflight,
                    request_timeout_s=args.request_timeout_s,
                )
                if state == "cold":
                    # 冷态组态规程（D232）：轮跑前重启副本、清 KV 池与存储层，
                    # 复用复位清态路径；副本装配按基组名重建，与冷热无关，
                    # 登记组随之更新为当轮基组。
                    registry = loadgen.reset_engine(tier, base)
                else:
                    # 热态组态规程（D232）：先按该格共享前缀比例打预热请求，
                    # 稳态后开始计数，预热轮不计入结果，复用现有预热路径。
                    # 热态轮复用上一轮装配，登记组与当轮基组不一致即阻断。
                    registered = (registry or {}).get("group")
                    if registered is not None and registered != base:
                        _print_error(
                            f"组态 {config_name} 的装配与登记组 {registered} 不一致，"
                            "先跑该组态的冷态轮或重新执行 up"
                        )
                        return 2
                    loadgen.warmup_round(spec)
                result = loadgen.run_round(spec)
                metrics = result["metrics"]
                ttft = metrics["ttft_p50_ms"]
                ttft_text = "未采集" if ttft is None else f"{ttft:.3f} ms"
                state_text = "有效" if result["valid"] else "作废"
                attribution = classify_round_attribution(
                    bool(result["valid"]), result["reasons"]
                )
                entry = {
                    "mode": state,
                    "rep": rep,
                    "valid": bool(result["valid"]),
                    "reasons": list(result["reasons"]),
                    "run_dir": str(result["run_dir"]),
                    "attribution": attribution,
                }
                cell_config_rounds.append(entry)
                all_rounds.append(entry)
                print(
                    f"{cell.cell_id}\t{config_name}-{rep}\t{state_text}"
                    f"\tcompleted={metrics['n_completed']}/{metrics['n_planned']}"
                    f"\tttft_p50={ttft_text}\t{result['run_dir']}"
                )
                if not result["valid"]:
                    failures += 1
                    print(
                        f"  作废原因[{attribution.get('category')}]"
                        f"（{attribution.get('action')}）: "
                        + "；".join(result["reasons"])
                    )
            acceptance = build_cell_acceptance(
                tier, config_name, stage, cell.cell_id, cell_config_rounds
            )
            decision_verdict = build_decision_distribution_verdict(
                tier, config_name, cell.cell_id, state
            )
            acceptance["decision_distribution"] = decision_verdict
            accept_path = write_cell_acceptance(
                config.cell_dir(tier, config_name, cell.cell_id), acceptance
            )
            if not decision_verdict["ok"]:
                print(
                    f"  决策分布断言不通过（D258 格级）：取回占比"
                    f" {decision_verdict['retrieve_ratio']}"
                    f"，该格该组态读数不进结论"
                )
            by_category = acceptance["invalid_by_category"]
            extras = (
                f" / 混合 {by_category[_INVALID_CATEGORY_MIXED]}"
                if by_category[_INVALID_CATEGORY_MIXED]
                else ""
            )
            print(
                f"格 {cell.cell_id} 组态 {config_name} 验收：有效"
                f" {acceptance['valid_rounds']}"
                f"/{acceptance['total_rounds']}，作废 {acceptance['invalid_rounds']}"
                f"（被测系统 {by_category[_INVALID_CATEGORY_SUT]}"
                f" / 装置 {by_category[_INVALID_CATEGORY_HARNESS]}{extras}）"
                f" → {accept_path}"
            )
    if failures:
        sut = len(filter_invalid_rounds(all_rounds, _INVALID_CATEGORY_SUT))
        harness = len(filter_invalid_rounds(all_rounds, _INVALID_CATEGORY_HARNESS))
        print(
            f"有 {failures} 轮作废（被测系统 {sut} / 装置 {harness}），"
            "已移进各格 quarantine/，详见 accept.json 与 run_meta.json"
        )
    return 0


def cmd_reset(args: argparse.Namespace) -> int:
    import loadgen

    tier = config.normalize_tier(args.tier)
    group = config.resolve_group(args.group)
    if group == "all":
        raise ValueError("reset 的 --group 只能取单个组")
    dependency_error = config.group_dependency_error(group)
    if dependency_error:
        _print_error(dependency_error)
        return 2
    if args.dry_run:
        print(f"reset tier={tier} group={group}（重启副本，清 KV 池与存储层）")
        return 0
    loadgen.reset_engine(tier, group)
    print(f"已复位 {tier} 档副本（group={group}）")
    return 0


def _fmt(value: Any, digits: int = 6) -> str:
    if value is None:
        return ""
    if isinstance(value, float):
        return f"{value:.{digits}f}"
    return str(value)


def _config_sort_key(name: str) -> tuple[int, int]:
    """汇总行分组排序键（D232）：组态名按基组序与冷前热后排序；基组名
    目录段（recheck 轮）按基组序；未知名排最后，不阻断汇总。"""
    try:
        base, state = config.parse_group_config(name)
    except ValueError:
        try:
            return (config.GROUPS.index(name), 0)
        except ValueError:
            return (len(config.GROUPS), 2)
    return (config.GROUPS.index(base), 0 if state == "cold" else 1)


def aggregate(tier: str, group: str | None) -> list[dict[str, Any]]:
    buckets: dict[tuple[str, str, str], dict[str, Any]] = {}
    for _, meta in record.iter_round_metas(tier, group):
        validity = meta.get("validity") or {}
        if validity.get("valid") is not True:
            continue
        metrics = meta.get("metrics") or {}
        # 聚合键（D232/D233）：group 列存组态名、mode 列存态值，汇总行按
        # 格 × 组态聚合，schema 列名不破坏性变更。
        key = (
            str(meta.get("group")),
            str(meta.get("cell")),
            str(meta.get("mode")),
        )
        bucket = buckets.setdefault(
            key,
            {
                "reps": 0,
                "ttft": [],
                "round_p50": [],
                "hit_input": 0,
                "cached": 0,
                "hit_collected": False,
                "fetch": 0,
                "fetch_collected": False,
                "overlap_ratio": [],
                "overlap_ratio_pageable": [],
                "ttft_pinned": [],
                "ttft_pageable": [],
                "hit_recovery_requests": [],
                "goodput_window_completed": [],
                "recompute_tokens": [],
            },
        )
        bucket["reps"] += 1
        bucket["ttft"].extend(
            float(value)
            for value in (metrics.get("ttft_ms") or [])
            if value is not None
        )
        # 重叠执行列（D101/D102）：占比收各轮轮值取均值，首 token 时间收逐
        # 请求值重算分位，pinned 主口径与 pageable 降级口径分开。
        if metrics.get("overlap_ratio") is not None:
            bucket["overlap_ratio"].append(float(metrics["overlap_ratio"]))
        if metrics.get("overlap_ratio_pageable") is not None:
            bucket["overlap_ratio_pageable"].append(
                float(metrics["overlap_ratio_pageable"])
            )
        bucket["ttft_pinned"].extend(
            float(value)
            for value in (metrics.get("ttft_pinned_ms") or [])
            if value is not None
        )
        bucket["ttft_pageable"].extend(
            float(value)
            for value in (metrics.get("ttft_pageable_ms") or [])
            if value is not None
        )
        if metrics.get("hit_collected") and metrics.get("cached_tokens") is not None:
            bucket["hit_collected"] = True
            bucket["cached"] += int(metrics["cached_tokens"])
            bucket["hit_input"] += int(metrics.get("input_tokens") or 0)
        if (
            metrics.get("fetch_bytes_collected")
            and metrics.get("fetch_bytes") is not None
        ):
            bucket["fetch_collected"] = True
            bucket["fetch"] += int(metrics["fetch_bytes"])
        # 恢复请求数（D192）：收各有效轮恢复判定结果取均值，非演练轮无该
        # 判定不收。
        recovery = metrics.get("hit_recovery")
        if isinstance(recovery, dict) and recovery.get("recovery_requests") is not None:
            bucket["hit_recovery_requests"].append(float(recovery["recovery_requests"]))
        # 对照族区间三列（D261）：收各有效轮的 TTFT P50 轮值，区间是轮级
        # P50 序列的分位；非对照族行后续留空。
        if metrics.get("ttft_p50_ms") is not None:
            bucket["round_p50"].append(float(metrics["ttft_p50_ms"]))
        # 固定窗口完成请求数（D259）：收各有效轮的窗口口径计数取均值，与
        # 轨迹回放口径的完成数分开报。
        if metrics.get("goodput_window_completed") is not None:
            bucket["goodput_window_completed"].append(
                float(metrics["goodput_window_completed"])
            )
        # 重算 token 数（4.3）：收各有效轮的轮值求和，无决策记录的组态不收。
        if metrics.get("recompute_tokens") is not None:
            bucket["recompute_tokens"].append(int(metrics["recompute_tokens"]))

    rows: list[dict[str, Any]] = []
    for (group_name, cell_id, mode), bucket in sorted(
        buckets.items(),
        key=lambda item: (_config_sort_key(item[0][0]), item[0][1]),
    ):
        ttft = bucket["ttft"]
        hit_rate = (
            bucket["cached"] / bucket["hit_input"]
            if bucket["hit_collected"] and bucket["hit_input"] > 0
            else None
        )
        # 对照族区间三列（D261）：基组属对照族才填值，区间是各轮 P50 的
        # 分位，非对照族行留空。
        try:
            base_group = config.parse_group_config(group_name)[0]
        except ValueError:
            base_group = group_name
        is_compare = base_group in config.COMPARE_BASE_GROUPS
        round_p50 = bucket["round_p50"]
        rows.append(
            {
                "tier": tier,
                "group": group_name,
                "cell": cell_id,
                "mode": mode,
                "valid_reps": bucket["reps"],
                "ttft_p50_ms": _percentile(ttft, 50),
                "ttft_p90_ms": _percentile(ttft, 90),
                "ttft_p99_ms": _percentile(ttft, 99),
                "prefix_hit_rate": hit_rate,
                "prompt_tokens": bucket["hit_input"]
                if bucket["hit_collected"]
                else None,
                "cached_tokens": bucket["cached"] if bucket["hit_collected"] else None,
                "fetch_bytes": bucket["fetch"] if bucket["fetch_collected"] else None,
                "overlap_ratio": _mean(bucket["overlap_ratio"]),
                "overlap_ratio_pageable": _mean(bucket["overlap_ratio_pageable"]),
                "ttft_p50_pinned_ms": _percentile(bucket["ttft_pinned"], 50),
                "ttft_p50_pageable_ms": _percentile(bucket["ttft_pageable"], 50),
                "hit_recovery_requests": _mean(bucket["hit_recovery_requests"]),
                "ttft_p50_median_ms": (
                    _percentile(round_p50, 50) if is_compare else None
                ),
                "ttft_p50_p25_ms": (
                    _percentile(round_p50, 25) if is_compare else None
                ),
                "ttft_p50_p75_ms": (
                    _percentile(round_p50, 75) if is_compare else None
                ),
                "goodput_window_completed": _mean(bucket["goodput_window_completed"]),
                "recompute_tokens": (
                    sum(bucket["recompute_tokens"])
                    if bucket["recompute_tokens"]
                    else None
                ),
            }
        )
    return rows


def _mean(values: list[float]) -> float | None:
    """多轮轮值的简单均值；无值返回 None（未采集口径，D102）。"""
    if not values:
        return None
    return sum(values) / len(values)


def _percentile(values: list[float], percent: float) -> float | None:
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


def _resolve_collect_group(value: str) -> str:
    """collect 的 --group 取值（D232）：runs 层目录段为组态名，过滤值优先
    按组态名校验；recheck 轮目录段为基组名，按基组名兜底放行；非法名报错
    不静默空汇总。"""
    name = value.strip()
    if name == "all":
        return "all"
    try:
        config.parse_group_config(name)
        return name
    except ValueError:
        config.resolve_group(name)
        return name


def cmd_collect(args: argparse.Namespace) -> int:
    if getattr(args, "stage", None) is not None:
        # 与 run 同口径：显式声明阶段时写回环境变量，汇总读对应产物根
        # （D 号/R 号：冒烟与正式汇总不串根）。
        os.environ[config.ENV_RECHECK_STAGE] = args.stage.strip().lower()
    tier = config.normalize_tier(args.tier)
    group = _resolve_collect_group(args.group)
    rows = aggregate(tier, None if group == "all" else group)
    path = config.summary_path(tier)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(config.SUMMARY_COLUMNS)
        for row in rows:
            writer.writerow(
                [
                    row["tier"],
                    row["group"],
                    row["cell"],
                    row["mode"],
                    row["valid_reps"],
                    _fmt(row["ttft_p50_ms"], 3),
                    _fmt(row["ttft_p90_ms"], 3),
                    _fmt(row["prefix_hit_rate"], 6),
                    _fmt(row["prompt_tokens"]),
                    _fmt(row["cached_tokens"]),
                    _fmt(row["fetch_bytes"]),
                    _fmt(row["hit_recovery_requests"], 1),
                    _fmt(row["overlap_ratio"], 6),
                    _fmt(row["overlap_ratio_pageable"], 6),
                    _fmt(row["ttft_p50_pinned_ms"], 3),
                    _fmt(row["ttft_p50_pageable_ms"], 3),
                    _fmt(row["ttft_p99_ms"], 3),
                    _fmt(row["recompute_tokens"]),
                    _fmt(row["goodput_window_completed"], 1),
                    _fmt(row["ttft_p50_median_ms"], 3),
                    _fmt(row["ttft_p50_p25_ms"], 3),
                    _fmt(row["ttft_p50_p75_ms"], 3),
                ]
            )
    print(f"写入 {len(rows)} 行: {path}")
    return 0


HANDLERS: dict[str, Callable[[argparse.Namespace], int]] = {
    "tracegen": cmd_tracegen,
    "up": cmd_up,
    "run": cmd_run,
    "reset": cmd_reset,
    "collect": cmd_collect,
}


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return HANDLERS[args.command](args)
    except KeyboardInterrupt:
        _print_error("已中断")
        return 130
    except Exception as exc:
        _print_error(f"{type(exc).__name__}: {exc}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
