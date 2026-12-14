"""负载台：轨迹回放、并发发请求、指标采集、每秒采样、轮次判定与引擎进程管理。"""

from __future__ import annotations

import asyncio
import json
import math
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import config
import layer_metrics
import overlap_groups
import record

TRACE_META_FIELDS = (
    "prefix_ratio",
    "length_tier",
    "load_tier",
    "model_tier",
    "synthetic_ratio",
    "n_requests",
    "seed",
)
TRACE_REQUEST_FIELDS = ("t_ms", "n_input", "session", "text")
WAITING_METRIC = "vllm:num_requests_waiting"
ENGINE_LOG_PREFIX = "engine-"
DECISION_LOG_PREFIX = "decision-"
DECISION_NODES = "node-1"
WARMUP_LOG_NAME = "warmup.log"
ROUND_LOG_NAME = "loadgen.log"
GATEWAY_READY_PATH = "/v1/models"

# bench 按轮启动的决策服务实例登记（D93 装置接线）：单槽——监听 :9200 的实例
# 至多一个，启动前停旧、主流程收尾停最后一轮，登记即生命周期的事实来源。
_managed_decision: dict[str, int] | None = None


class GatewayError(RuntimeError):
    pass


class EngineError(RuntimeError):
    pass


class DependencyError(RuntimeError):
    pass


class DecisionError(RuntimeError):
    pass


def decision_round_env(
    tier: str,
    group: str,
    cell_id: str,
    mode: str,
    rep: int,
    stage: str | None = None,
) -> dict[str, str]:
    """当轮决策服务三路径 env（D93、D13）：决策记录 decision.jsonl、退回事件表
    fallback.jsonl（D124）与驱逐事件表 evict.jsonl（D129）按轮目录注入。决策
    侧三个写入器都以追加模式打开文件，父目录必须已存在，轮目录由
    start_decision_for_round 在启动前预创建。"""
    run_dir = config.round_dir(tier, group, cell_id, mode, rep, stage)
    return {
        config.ENV_DECISION_RECORD_PATH: str(run_dir / "decision.jsonl"),
        config.ENV_DECISION_FALLBACK_EVENT_PATH: str(run_dir / "fallback.jsonl"),
        config.ENV_DECISION_RETENTION_EVENT_PATH: str(run_dir / "evict.jsonl"),
    }


def _probe_component_endpoints(group: str) -> None:
    # TODO B 类条目一：每轮发请求前对依赖组件端点做连接前探活，就绪才继续；
    # 未配置或不可达报 DependencyError，不降级为无依据轮次（与网关端点不降级
    # 口径一致）。协议选型理由见 config.probe_grpc_endpoint。group 取基组名
    # （D232：组态名经 base_group_of 解析后传入），依赖表按基组名查。
    try:
        if config.group_needs_kvferry_storage(group):
            config.probe_grpc_endpoint(
                config.storage_endpoint(),
                config.ENV_STORAGE_ENDPOINT,
                "KVFerry 存储节点",
            )
        if config.group_needs_decision_service(group):
            config.probe_grpc_endpoint(
                config.decision_endpoint(),
                config.ENV_DECISION_ENDPOINT,
                "决策服务",
            )
    except ValueError as exc:
        raise DependencyError(str(exc)) from None


def cost_table_signature() -> dict[str, Any] | None:
    """代价表库签名（D191）：表库根（KVFERRY_COST_TABLE_ROOT）下全部版本
    目录名与当前版本目录各文件的修改时刻与大小，轮内比对与锁定值不一致即
    整轮作废。根未配置、不可读或无版本目录返回 None，该轮签名锁定跳过
    （决策侧表缺失退回语义不受影响，D30、D36）。"""
    root_text = os.environ.get(config.ENV_COST_TABLE_ROOT, "")
    versions = config.table_version_dirs(root_text)
    if not versions:
        return None
    current = Path(root_text).expanduser() / versions[-1]
    files: dict[str, dict[str, int]] = {}
    try:
        for path in sorted(current.iterdir()):
            if not path.is_file():
                continue
            stat = path.stat()
            files[path.name] = {
                "mtime_ns": stat.st_mtime_ns,
                "size": stat.st_size,
            }
    except OSError:
        return None
    return {"versions": versions, "current_files": files}


@dataclass
class RoundSpec:
    tier: str
    cell: config.Cell
    mode: str
    group: str
    rep: int
    kv_pool_gib: int
    replicas: int
    model_path: Path
    port: int
    gateway: str
    engine_ports: list[int]
    group_params: dict[str, Any] = field(default_factory=dict)
    max_output_tokens: int = config.DEFAULT_MAX_OUTPUT_TOKENS
    max_inflight: int = 0
    request_timeout_s: float = config.DEFAULT_REQUEST_TIMEOUT_S
    # 切片轨迹覆盖（临时冒烟开关）：非空时替代按格推导的轨迹文件。
    trace_file: Path | None = None


def base_group_of(group: str) -> str:
    """组态名或基组名统一解析出基组名（D232）：组态名 `<基组名>-cold/-warm`
    经 parse_group_config 切尾部态后缀；基组名直传（recheck/layered_check
    编排）经 resolve_group 校验后原样返回。依赖表、存储组表与组配置的查表
    口径一律按基组名，与冷热无关。"""
    try:
        base, _ = config.parse_group_config(group)
        return base
    except ValueError:
        return config.resolve_group(group)


def _iso(timestamp: float | None = None) -> str:
    return (
        datetime.fromtimestamp(timestamp or time.time())
        .astimezone()
        .isoformat(timespec="milliseconds")
    )


def _auth_headers(token: str) -> dict[str, str]:
    """装置侧 HTTP 鉴权头（D314、D315）：token 为空时不带 authorization。"""
    return {"Authorization": f"Bearer {token}"} if token else {}


def check_gateway(endpoint: str | None) -> str:
    if not endpoint:
        raise GatewayError(
            f"未配置 {config.ENV_GATEWAY_ENDPOINT}；装置不降级为直连副本"
        )
    base = endpoint.rstrip("/")
    try:
        response = __import__("httpx").get(f"{base}/health", timeout=5.0)
    except Exception as exc:
        raise GatewayError(
            f"网关端点不可达: {base}（{type(exc).__name__}: {exc}）"
        ) from exc
    if response.status_code >= 400:
        raise GatewayError(
            f"网关端点健康检查失败: {base}/health 返回 HTTP {response.status_code}"
        )
    return base


def wait_gateway_ready(
    gateway: str,
    *,
    timeout_s: float | None = None,
    interval_s: float = 0.5,
) -> None:
    """端到端就绪门禁：网关到副本的通路可用后才允许开跑。

    网关 /health 只表示进程存活（D23）。副本重启期网关探针会把节点摘除，
    恢复要求连续 probe.threshold 次成功，这段窗口内 /v1/* 一律返回 503
    no healthy upstream。引擎 /health 已 200 时该窗口通常还没走完，此时开跑
    会让最早一批请求全部失败。GET /v1/models 经代理转发到副本，不触发
    connector 与决策，用来确认端到端通路。
    """
    import httpx

    base = gateway.rstrip("/")
    url = f"{base}{GATEWAY_READY_PATH}"
    headers = _auth_headers(config.gateway_token())
    limit = config.DEFAULT_HEALTH_TIMEOUT_S if timeout_s is None else timeout_s
    deadline = time.monotonic() + limit
    last = "尚无响应"
    while time.monotonic() < deadline:
        try:
            response = httpx.get(url, timeout=5.0, headers=headers)
            if response.status_code < 400:
                return
            last = f"HTTP {response.status_code}"
        except Exception as exc:
            last = f"{type(exc).__name__}: {exc}"
        time.sleep(interval_s)
    raise GatewayError(f"网关端到端就绪检查未通过: {url}（{last}）")


def load_trace(path: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    if not path.is_file():
        raise EngineError(f"轨迹文件不存在: {path}")
    with open(path, encoding="utf-8") as handle:
        lines = [line for line in handle if line.strip()]
    if not lines:
        raise EngineError(f"轨迹文件为空: {path}")
    try:
        meta = json.loads(lines[0])
    except json.JSONDecodeError as exc:
        raise EngineError(f"轨迹元数据不是合法 JSON: {path}（{exc}）") from exc
    missing = [name for name in TRACE_META_FIELDS if name not in meta]
    if missing:
        raise EngineError(f"轨迹元数据缺字段: {', '.join(missing)}")
    requests: list[dict[str, Any]] = []
    for index, line in enumerate(lines[1:]):
        try:
            request = json.loads(line)
        except json.JSONDecodeError as exc:
            raise EngineError(f"轨迹第 {index + 2} 行不是合法 JSON: {exc}") from exc
        missing = [name for name in TRACE_REQUEST_FIELDS if name not in request]
        if missing:
            raise EngineError(f"轨迹第 {index + 2} 行缺字段: {', '.join(missing)}")
        requests.append(request)
    if len(requests) != int(meta.get("n_requests", -1)):
        raise EngineError(
            f"轨迹请求数与元数据不一致: 实际 {len(requests)}，元数据 {meta.get('n_requests')}"
        )
    return meta, requests


def _vllm_entry() -> list[str]:
    venv_bin = config.REPO_ROOT / ".venv" / "bin" / "vllm"
    if venv_bin.is_file():
        return [str(venv_bin), "serve"]
    found = shutil.which("vllm")
    if found:
        return [found, "serve"]
    return [sys.executable, "-m", "vllm.entrypoints.openai.api_server"]


KVFERRY_CONNECTOR_GROUPS = (
    "fetch-all",
    "recompute-all",
    "kvferry",
    # 层间流水与主干两组（D113）：同样装配 KVFerryConnector，差异
    # 只在 layered_prefill_enabled 开关键（bench 按组装配注入两态）。
    "layered",
    "no-layered",
    # 非连续命中开关两组（D275）：同样装配 KVFerryConnector，差异只在
    # non_contiguous_hit_enabled 开关键（双键同值下发，D268）。
    "nc-on",
    "nc-off",
)


def _kvferry_connector_transfer(
    group: str, *, kv_pool_gib: int = 2, tier: str = "S"
) -> dict[str, Any]:
    """KVFerryConnector 装配（D125、D143）：强制对照组经 force_action 旁路，
    kvferry 组不带该键走真实仲裁；extra 携带写块通路七键（D143），口径四项
    缺省取当档档位表值、显式 env 覆盖口，须与 storage 节点 spec 口径一致
    （D44）。决策与存储端点缺失、口径值非法按依赖未就绪报错，不降级为无
    connector 轮次（与端点探活不降级口径一致）。"""
    decision_addr = config.decision_endpoint()
    if not decision_addr:
        raise DependencyError(
            f"依赖组件未就绪：组 {group} 需要 {config.ENV_DECISION_ENDPOINT}"
        )
    storage_addr = config.storage_endpoint()
    if not storage_addr:
        raise DependencyError(
            f"依赖组件未就绪：组 {group} 需要 {config.ENV_STORAGE_ENDPOINT}"
        )
    extra: dict[str, Any] = {
        "storage_addr": storage_addr,
        "decision_addr": decision_addr,
        "model_identity": config.MODEL_IDENTITY,
    }
    # connector 鉴权（D315、D316）：token 非空时显式注入，决策 gRPC 与存储
    # gRPC/数据通道首帧都带 Bearer；空值不注入，由装配期缺 token 显式失败。
    if config.decision_token():
        extra["decision_token"] = config.decision_token()
    if config.storage_token():
        extra["storage_token"] = config.storage_token()
    try:
        extra.update(config.put_kv_extra_config(tier))
    except ValueError as exc:
        raise DependencyError(f"依赖配置未就绪：组 {group} {exc}") from None
    force_action = config.group_force_action(group)
    if force_action is not None:
        extra["force_action"] = force_action
    layered_prefill = config.group_layered_prefill(group)
    if layered_prefill is not None:
        # 层间流水开关承载在 connector 配置键（D113）：bench 按组装配注入
        # 两态，layered 组开、no-layered 组关回主干整请求预取。无开关语义的
        # 组不注入键，connector 缺省 true。
        extra["layered_prefill_enabled"] = layered_prefill
    # 非连续命中开关（D275，双键同值下发的 connector 侧）：挂 connector 的
    # 组全量显式注入，nc-on 组 true、其余组 false，与引擎环境变量同值
    # （D268）；扩展包缺省 true 不作依赖，防止静默翻转主干口径。
    extra["non_contiguous_hit_enabled"] = config.group_non_contiguous_hit(group)

    # 接收中转区容量（D63）：层间流水要等一层在全部块上收齐才放行，接收槽
    # 必须覆盖引擎 KV 池里的全部块，否则请求前缀深度超过槽数时，前一批块
    # 占满槽位、后一批块进不了接收区，层等待永远等不齐（P13 冒烟实测：7 MiB
    # 块下 512 MiB 只有 73 槽，124 块的前缀在 layer 0 等到期限）。中转区按
    # 引擎 KV 池同量配置，槽数不小于引擎可容纳块数。
    extra["recv_buffer_mib"] = 1024 * kv_pool_gib
    if config.pin_full_gear():
        # 档位钉满额（临时冒烟开关）：步进与最低档同取 1.0，回路只能停在
        # 满额，先验取回并发是否足够。
        extra["concurrency_step_frac"] = 1.0
        extra["concurrency_min_frac"] = 1.0

    return {
        "kv_connector": "KVFerryConnector",
        "kv_connector_module_path": "kvferry_connector.upstream",
        "kv_role": "kv_consumer",
        "kv_load_failure_policy": "recompute",
        "kv_connector_extra_config": extra,
    }


def _group_transfer_config(
    group: str, *, kv_pool_gib: int = 2, tier: str = "S"
) -> dict[str, Any] | None:
    """按组装配 kv-transfer-config：connector 组用 vLLM CPU offload，强制对照组
    与 kvferry 组用 KVFerryConnector，其余组不装配。tier 随当轮模型档传入
    connector 装配，档位表口径按该档取值。"""
    if group == "connector":
        budget = config.connector_budget_bytes()
        if budget is None:
            raise DependencyError(
                f"依赖组件未就绪：组 connector 需要 {config.ENV_CONNECTOR_BUDGET}（connector-budget，单位字节）"
            )
        return {
            "kv_connector": "OffloadingConnector",
            "kv_role": "kv_both",
            "kv_connector_extra_config": {"cpu_bytes_to_use": budget},
        }
    if group in KVFERRY_CONNECTOR_GROUPS:
        return _kvferry_connector_transfer(group, kv_pool_gib=kv_pool_gib, tier=tier)
    return None


def build_vllm_command(
    tier: str, model_path: Path, port: int, kv_pool_gib: int, group: str
) -> list[str]:
    entry = _vllm_entry()
    context_limit = config.TOKEN_LIMIT_BY_TIER[tier]
    kv_bytes = int(kv_pool_gib * config.KV_BYTES_PER_GIB)
    if entry[-1] == "serve":
        command = entry + [str(model_path)]
    else:
        command = entry + ["--model", str(model_path)]
    command += [
        "--served-model-name",
        config.MODEL_NAME_BY_TIER[tier],
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
        "--max-model-len",
        str(context_limit),
        "--kv-cache-memory-bytes",
        str(kv_bytes),
    ]
    transfer = _group_transfer_config(group, kv_pool_gib=kv_pool_gib, tier=tier)
    if transfer is not None:
        command += [
            "--kv-transfer-config",
            json.dumps(transfer, ensure_ascii=False, separators=(",", ":")),
        ]
    return command


def _engine_env(
    tier: str, group: str, ledger_path: str | Path | None = None
) -> dict[str, str]:
    env = os.environ.copy()
    env["KVFERRY_BENCH_TIER"] = tier
    env["KVFERRY_BENCH_GROUP"] = group
    if ledger_path is not None:
        env[config.ENV_REQUEST_LEDGER] = str(ledger_path)
    for key, value in config.group_launch_params(group).items():
        name = "KVFERRY_BENCH_" + key.upper().replace("-", "_")
        env[name] = "" if value is None else str(value)
    # 非连续命中开关（D275，双键同值下发的引擎侧）：扩展包装进环境后缺省
    # true 会静默翻转主干口径，全部组显式下发——nc-on 组 true，其余组 false。
    env["KVFERRY_NON_CONTIGUOUS_HIT_ENABLED"] = (
        "true" if config.group_non_contiguous_hit(group) else "false"
    )
    return env


def load_registry(tier: str) -> dict[str, Any] | None:
    path = config.procs_path(tier)
    if not path.is_file():
        return None
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def save_registry(tier: str, registry: dict[str, Any]) -> Path:
    path = config.procs_path(tier)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", encoding="utf-8", newline="\n") as handle:
        json.dump(registry, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    os.replace(tmp, path)
    return path


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _spawn(command: list[str], log_path: Path, env: dict[str, str]) -> subprocess.Popen:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with open(log_path, "ab") as log_handle:
        return subprocess.Popen(
            command,
            stdout=log_handle,
            stderr=subprocess.STDOUT,
            env=env,
            start_new_session=True,
        )


def _wait_health(port: int, pid: int, timeout: float) -> None:
    import httpx

    deadline = time.monotonic() + timeout
    last = "尚无响应"
    url = f"http://127.0.0.1:{port}/health"
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            raise EngineError(f"副本端口 {port} 进程提前退出（pid={pid}）")
        try:
            response = httpx.get(url, timeout=3.0)
            if response.status_code < 400:
                return
            last = f"HTTP {response.status_code}"
        except Exception as exc:
            last = f"{type(exc).__name__}: {exc}"
        time.sleep(2.0)
    raise EngineError(f"副本端口 {port} 健康检查未通过: {last}")


def _stop_pids(procs: list[dict[str, Any]], grace_s: float = 20.0) -> None:
    pids = [int(proc["pid"]) for proc in procs if _pid_alive(int(proc["pid"]))]
    for pid in pids:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    deadline = time.monotonic() + grace_s
    while time.monotonic() < deadline and any(_pid_alive(pid) for pid in pids):
        time.sleep(0.5)
    for pid in pids:
        if _pid_alive(pid):
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def stop_engine(tier: str) -> None:
    registry = load_registry(tier)
    if registry is None:
        return
    _stop_pids(registry.get("procs", []))
    path = config.procs_path(tier)
    try:
        path.unlink()
    except FileNotFoundError:
        pass


def _decision_port_free(port: int) -> bool:
    # 端口占用探测（D93 装置接线约定 2）：连接成功即已被占用。常驻决策实例的
    # 记录路径指向别处，静默复用会让当轮记录继续落错位置，占用即显式失败。
    try:
        with socket.create_connection(
            ("127.0.0.1", port), timeout=config.DECISION_PROBE_TIMEOUT_S
        ):
            return False
    except OSError:
        return True


def _decision_rebuild_completed(log_path: Path, log_offset: int) -> bool:
    """判断当轮决策日志在起始偏移之后是否出现重建完成打点（D49）。"""
    try:
        with open(log_path, "rb") as handle:
            handle.seek(log_offset)
            return b'"msg":"rebuild completed"' in handle.read()
    except OSError:
        return False


def _wait_decision_ready(
    admin_addr: str,
    pid: int,
    timeout_s: float,
    *,
    log_path: Path | None = None,
    log_offset: int = 0,
) -> None:
    # 决策服务就绪等待（D93 装置接线约定 4）：先轮询 admin 端点的 /healthz
    # 确认进程装配与监听完成（D87、D317），再等当轮日志出现 rebuild completed
    # 确认重建窗口关闭（D49）；重建窗口期查询全降级重算，kvferry 组会整组
    # 落空，因此就绪门禁同时等监听就绪与窗口关闭；进程提前退出立即报错。
    import httpx

    url = f"http://{admin_addr}/healthz"
    headers = _auth_headers(config.decision_admin_token())
    deadline = time.monotonic() + timeout_s
    last = "尚无响应"
    serving = False
    window_closed = log_path is None
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            raise DecisionError(f"决策服务进程提前退出（pid={pid}）")
        if not window_closed and log_path is not None:
            window_closed = _decision_rebuild_completed(log_path, log_offset)
        if not serving:
            try:
                response = httpx.get(
                    url, timeout=config.DECISION_PROBE_TIMEOUT_S, headers=headers
                )
                if response.status_code == 200:
                    serving = True
                else:
                    last = f"HTTP {response.status_code}"
            except Exception as exc:
                last = f"{type(exc).__name__}: {exc}"
        if serving and window_closed:
            return
        time.sleep(0.5)
    if not serving:
        raise DecisionError(f"决策服务健康端点 {url} 就绪检查未通过: {last}")
    raise DecisionError(
        f"决策服务重建窗口在 {timeout_s}s 内未关闭: 日志 {log_path} 未出现 "
        "rebuild completed 打点"
    )


def start_decision_for_round(
    tier: str,
    group: str,
    cell_id: str,
    mode: str,
    rep: int,
    *,
    stage: str | None = None,
) -> dict[str, int]:
    """按轮启动决策服务实例（D93 装置接线约定 1）：每轮开跑前由 recheck 钩子
    调用，三个路径 env 指向当轮轮目录（decision_round_env）；启动前先停上一轮
    实例，组间与轮间切换统一由「启动前停旧」承载。端口占用显式失败（约定 2，
    不允许静默复用常驻实例）；轮目录预创建（决策侧写入器用追加模式，父目录
    必须已存在）；就绪等待失败即杀进程清理（约定 4）。表配置 env
    （KVFERRY_COST_TABLE_*）沿用操作者环境原值，bench 不组装；决策 FORM 形态
    两键缺省从档位表读（decision_form_defaults，缺省值唯一来源
    KV_SPEC_BY_TIER），操作者显式声明的同名 env 优先于缺省，未声明时按当档
    表值注入，决策服务必填两键不依赖操作者手工携带。下发地址 -sink-addr 取
    存储节点业务 gRPC 端点（config.storage_endpoint，与引擎 extra 的
    storage_addr 同源），未配置时省略该参数，决策服务侧未注入下发模块即
    不下发。"""
    global _managed_decision
    stop_managed_decision()
    port = config.DECISION_PORT
    if not _decision_port_free(port):
        raise DecisionError(
            f"决策服务端口 {port} 已被占用；bench 按轮管理决策服务（D93），"
            "请先停掉常驻决策实例再重跑（常驻实例的记录路径指向别处，"
            "静默复用会让当轮记录继续落错位置）"
        )
    env_paths = decision_round_env(tier, group, cell_id, mode, rep, stage)
    Path(env_paths[config.ENV_DECISION_RECORD_PATH]).parent.mkdir(
        parents=True, exist_ok=True
    )
    command = [
        str(config.decision_bin()),
        "-listen",
        config.DECISION_LISTEN_ADDR,
        "-admin-listen",
        config.DECISION_ADMIN_LISTEN_ADDR,
        "-nodes",
        DECISION_NODES,
    ]
    # sink_remote 下发地址（D76）：存储节点业务 gRPC 端点经 config.storage_endpoint()
    # 取值，与引擎 extra 的 storage_addr 同源（SinkBlock 在业务 BlockStore 服务上，
    # 存储管理端点是 KVFERRY_STORAGE_ADMIN_ENDPOINT 另一口径）；未配置时省略该
    # 参数，决策服务侧未注入下发模块即不下发。
    storage_endpoint = config.storage_endpoint()
    if storage_endpoint:
        command.extend(["-sink-addr", storage_endpoint])
    env = os.environ.copy()
    env.update(env_paths)
    # 决策 FORM 两键缺省从档位表读：操作者显式声明的键保留原值（env 覆盖口），
    # 未声明或空白时按当档表值注入，决策服务必填两键不再依赖操作者手工携带。
    for form_env, form_value in config.decision_form_defaults(tier).items():
        if not env.get(form_env, "").strip():
            env[form_env] = form_value
    log_path = config.logs_dir(tier) / f"{DECISION_LOG_PREFIX}{group}-{rep}.log"
    log_offset = log_path.stat().st_size if log_path.exists() else 0
    process = _spawn(command, log_path, env)
    _managed_decision = {"pid": process.pid}
    try:
        _wait_decision_ready(
            config.DECISION_ADMIN_LISTEN_ADDR,
            process.pid,
            config.DECISION_READY_TIMEOUT_S,
            log_path=log_path,
            log_offset=log_offset,
        )
    except Exception:
        stop_managed_decision()
        raise
    return dict(_managed_decision)


def stop_managed_decision() -> None:
    """停掉 bench 按轮启动的决策服务实例：幂等（无实例直接返回）。recheck 主
    流程成功或抛错都要清理（D93 装置接线约定 1 的 finally 语义），真实入口在
    recheck.main 收尾调用；组间与轮间切换在 start_decision_for_round 内触发。"""
    global _managed_decision
    if _managed_decision is None:
        return
    procs = [_managed_decision]
    _managed_decision = None
    _stop_pids(procs)


def ensure_round_dir_available(run_dir: Path) -> None:
    """轮目录可写检查：run_meta.json 已存在即该轮已执行过，拒绝覆盖；目录被
    决策服务按轮启动预创建（D93 装置接线）或仅含 0 字节占位表不算产物，允许
    run_round 继续建表（init_round_tables 对已存在目录与表文件按 exist_ok
    兼容，不清空）。"""
    if (run_dir / record.RUN_META_FILE).exists():
        raise EngineError(f"轮目录已有产物，拒绝覆盖: {run_dir}")


def start_engine(
    tier: str,
    model_path: Path,
    base_port: int,
    kv_pool_gib: int,
    replicas: int,
    group: str,
    *,
    clear_storage: bool = True,
    ledger_path: str | Path | None = None,
) -> dict[str, Any]:
    gateway = check_gateway(config.gateway_endpoint())
    if load_registry(tier) is not None:
        stop_engine(tier)
    if replicas <= 0:
        raise EngineError("replicas 必须为正整数")
    if kv_pool_gib <= 0:
        raise EngineError("kv-pool-gib 必须为正整数")
    env = _engine_env(tier, group, ledger_path)
    procs: list[dict[str, Any]] = []
    for index in range(replicas):
        port = base_port + index
        command = build_vllm_command(tier, model_path, port, kv_pool_gib, group)
        log_path = config.logs_dir(tier) / f"{ENGINE_LOG_PREFIX}{port}.log"
        process = _spawn(command, log_path, env)
        procs.append(
            {
                "port": port,
                "pid": process.pid,
                "log_path": str(log_path),
                "command": command,
            }
        )
    registry = {
        "tier": tier,
        "model_path": str(model_path),
        "kv_pool_gib": kv_pool_gib,
        "replicas": replicas,
        "base_port": base_port,
        "group": group,
        "gateway": gateway,
        "launch_params": config.group_launch_params(group),
        "procs": procs,
        "created_at": _iso(),
    }
    save_registry(tier, registry)
    try:
        for proc in procs:
            _wait_health(
                int(proc["port"]), int(proc["pid"]), config.DEFAULT_HEALTH_TIMEOUT_S
            )
    except Exception:
        _stop_pids(procs)
        try:
            config.procs_path(tier).unlink()
        except FileNotFoundError:
            pass
        raise
    if clear_storage:
        _clear_storage(group)
    return registry


def reset_storage(endpoint: str) -> None:
    """存储层复位客户端：POST {endpoint}/admin/reset 把段存储清回空态（段头
    清零、索引与位图回初始）。不可达或非 2xx 按 DependencyError 报错，不降级
    为带着残留块跑轮次。"""
    import httpx

    try:
        response = httpx.post(
            f"{endpoint.rstrip('/')}/admin/reset",
            timeout=30.0,
            headers=_auth_headers(config.storage_token()),
        )
    except Exception as exc:
        raise DependencyError(
            f"存储层复位失败: {endpoint}（{type(exc).__name__}: {exc}）"
        ) from exc
    if response.status_code >= 400:
        raise DependencyError(
            f"存储层复位失败: {endpoint} 返回 HTTP {response.status_code}"
        )


def _clear_storage(group: str) -> None:
    """存储层复位（步骤 7 对照前置的装置接线）：依赖 KVFerry 存储的组在引擎
    清态后把存储层清回空态，保证每组每 rep 从同一起点跑。判定用依赖表口径
    （group_needs_kvferry_storage）：kvferry、fetch-all、recompute-all、
    overlap、serial 复位；sticky-static 挂分层存储、connector 挂 offload，
    不经 KVFerry 存储便无残留可清。复位经存储管理端点
    （KVFERRY_STORAGE_ADMIN_ENDPOINT，kvferry-storage -admin-listen 开启），
    未配置按依赖未就绪报错。"""
    if not config.group_needs_kvferry_storage(group):
        return
    endpoint = config.storage_admin_endpoint()
    if not endpoint:
        raise DependencyError(
            f"依赖组件未就绪：组 {group} 需要 {config.ENV_STORAGE_ADMIN_ENDPOINT}"
            "（存储层复位管理端点）"
        )
    reset_storage(endpoint)


def reset_engine(
    tier: str,
    group: str,
    *,
    clear_storage: bool = True,
    ledger_path: str | Path | None = None,
) -> dict[str, Any]:
    registry = load_registry(tier)
    if registry is None:
        raise EngineError(
            f"{tier} 档没有副本登记: {config.procs_path(tier)}；先执行 up"
        )
    # 命令按当组装配重建：recheck 编排 rep 在外层、组在内层，rep 2 起登记命令
    # 是上一个 start_engine 组的装配，直接复用会把 force_action 旁路带进当组
    # 轮次（kvferry 决策行标 bypass、三遍组从 rep 2 起跑成同一路径），对照与
    # 取回闭环语义失效。
    model_path = Path(registry["model_path"])
    kv_pool_gib = int(registry["kv_pool_gib"])
    commands = [
        build_vllm_command(tier, model_path, int(proc["port"]), kv_pool_gib, group)
        for proc in registry["procs"]
    ]
    _stop_pids(registry["procs"])
    env = _engine_env(tier, group, ledger_path)
    procs: list[dict[str, Any]] = []
    for command in commands:
        port = int(command[command.index("--port") + 1])
        log_path = config.logs_dir(tier) / f"{ENGINE_LOG_PREFIX}{port}.log"
        process = _spawn(command, log_path, env)
        procs.append(
            {
                "port": port,
                "pid": process.pid,
                "log_path": str(log_path),
                "command": command,
            }
        )
    registry["procs"] = procs
    registry["group"] = group
    registry["launch_params"] = config.group_launch_params(group)
    registry["created_at"] = _iso()
    save_registry(tier, registry)
    try:
        for proc in procs:
            _wait_health(
                int(proc["port"]), int(proc["pid"]), config.DEFAULT_HEALTH_TIMEOUT_S
            )
    except Exception:
        _stop_pids(procs)
        raise
    if clear_storage:
        _clear_storage(group)
    return registry


class RoundLogger:
    def __init__(self, path: Path, identity: dict[str, Any]):
        self.path = path
        self.identity = identity
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = open(self.path, "a", encoding="utf-8", newline="\n", buffering=1)

    def emit(self, event: str, **fields: Any) -> None:
        payload = {"ts": _iso(), "event": event}
        payload.update(self.identity)
        payload.update(fields)
        self._handle.write(record.jsonl_line(payload))

    def close(self) -> None:
        if not self._handle.closed:
            self._handle.close()


class Sampler:
    def __init__(self, ports: list[int], t0: float):
        import psutil

        self.ports = list(ports)
        self.t0 = t0
        self.process = psutil.Process()
        self.process.cpu_percent(interval=None)

    def sample(self) -> dict[str, Any]:
        queue_length = self._queue_length()
        cpu_percent = self.process.cpu_percent(interval=None)
        try:
            connections = len(self.process.net_connections(kind="inet"))
        except (OSError, RuntimeError):
            connections = None
        return {
            "t_rel_s": round(time.monotonic() - self.t0, 3),
            "queue_len": queue_length,
            # 抓取失败与真实 0 区分：失败记 True，不伪造 0（P12）。
            "queue_len_error": queue_length is None,
            "loadgen_cpu_pct": cpu_percent,
            "loadgen_conns": connections,
        }

    def _queue_length(self) -> float | None:
        import httpx

        total = 0.0
        seen = False
        for port in self.ports:
            try:
                response = httpx.get(f"http://127.0.0.1:{port}/metrics", timeout=2.0)
            except Exception:
                continue
            if response.status_code >= 400:
                continue
            for line in response.text.splitlines():
                if line.startswith(WAITING_METRIC):
                    parts = line.rsplit(None, 1)
                    if len(parts) == 2:
                        try:
                            total += float(parts[1])
                            seen = True
                        except ValueError:
                            continue
        return total if seen else None


def _request_id(spec: RoundSpec, index: int) -> str:
    return f"{spec.mode}{spec.rep}-{index:06d}"


async def _send_one(
    client,
    spec: RoundSpec,
    request: dict[str, Any],
    request_id: str,
    logger: RoundLogger,
    semaphore: asyncio.Semaphore | None,
) -> dict[str, Any]:
    if semaphore is not None:
        await semaphore.acquire()
    t_send = time.monotonic()
    result: dict[str, Any] = {
        "request_id": request_id,
        "session": request["session"],
        "n_input": request["n_input"],
        "ttft_ms": None,
        "output_tokens": 0,
        "cached_tokens": None,
        "completed": False,
        "error": None,
        # 单调时刻（D259 固定窗口口径）：t_send_mono 为请求发车（到达）时刻，
        # t_done_mono 为收到末个 token 的时刻，失败轮不记完成时刻。
        "t_send_mono": t_send,
        "t_done_mono": None,
    }
    try:
        # 组别头（D232）：发组态名标识轮次组态；网关不消费该头，不参与路由。
        headers = {
            "X-Request-Id": request_id,
            "X-KVFerry-Session": str(request["session"]),
            "X-KVFerry-Group": spec.group,
        }
        headers.update(_auth_headers(config.gateway_token()))
        policy = spec.group_params.get("fetch-policy")
        if policy is not None:
            headers["X-KVFerry-Fetch-Policy"] = str(policy)
        payload = {
            "model": config.MODEL_NAME_BY_TIER[spec.tier],
            "prompt": request["text"],
            "max_tokens": spec.max_output_tokens,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        url = spec.gateway.rstrip("/") + "/v1/completions"
        first = None
        chunks = 0
        usage = None
        async with client.stream(
            "POST", url, json=payload, headers=headers
        ) as response:
            if response.status_code >= 400:
                body = await response.aread()
                raise RuntimeError(f"HTTP {response.status_code}: {body[:200]!r}")
            async for raw_line in response.aiter_lines():
                if not raw_line or not raw_line.startswith("data:"):
                    continue
                data = raw_line[5:].strip()
                if not data or data == "[DONE]":
                    continue
                try:
                    chunk = json.loads(data)
                except json.JSONDecodeError:
                    continue
                if isinstance(chunk.get("usage"), dict):
                    usage = chunk["usage"]
                choices = chunk.get("choices") or []
                for choice in choices:
                    piece = choice.get("text")
                    if piece is None:
                        piece = (choice.get("delta") or {}).get("content")
                    if piece:
                        chunks += 1
                        if first is None:
                            first = time.monotonic()
        result["output_tokens"] = chunks
        if first is not None:
            result["ttft_ms"] = round((first - t_send) * 1000.0, 3)
        if usage is not None:
            details = usage.get("prompt_tokens_details") or {}
            if "cached_tokens" in details and details["cached_tokens"] is not None:
                result["cached_tokens"] = int(details["cached_tokens"])
            if usage.get("completion_tokens") is not None:
                result["usage_completion_tokens"] = int(usage["completion_tokens"])
        result["completed"] = True
        result["t_done_mono"] = time.monotonic()
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        if semaphore is not None:
            semaphore.release()
    logger.emit(
        "request_done",
        request_id=request_id,
        session=request["session"],
        finished_at=_iso(),
        ttft_ms=result["ttft_ms"],
        completed=result["completed"],
        error=result["error"],
    )
    return result


async def _sample_loop(
    sampler: Sampler,
    logger: RoundLogger,
    samples: list[dict[str, Any]],
    stop: asyncio.Event,
) -> None:
    while not stop.is_set():
        sample = await asyncio.to_thread(sampler.sample)
        samples.append(sample)
        logger.emit("sample", **sample)
        try:
            await asyncio.wait_for(stop.wait(), timeout=config.SAT_SAMPLE_INTERVAL_S)
        except TimeoutError:
            pass


async def _replay(
    spec: RoundSpec,
    requests: list[dict[str, Any]],
    logger: RoundLogger,
    sampler: Sampler,
    samples: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    t0 = sampler.t0
    stop = asyncio.Event()
    sample_task = asyncio.create_task(_sample_loop(sampler, logger, samples, stop))
    semaphore = asyncio.Semaphore(spec.max_inflight) if spec.max_inflight > 0 else None
    limits = __import__("httpx").Limits(
        max_connections=None, max_keepalive_connections=None
    )
    timeout = __import__("httpx").Timeout(spec.request_timeout_s, connect=10.0)
    results: list[dict[str, Any]] = []
    try:
        async with __import__("httpx").AsyncClient(
            timeout=timeout, limits=limits
        ) as client:
            tasks = []
            for index, request in enumerate(requests):
                delay = t0 + float(request["t_ms"]) / 1000.0 - time.monotonic()
                if delay > 0:
                    await asyncio.sleep(delay)
                request_id = _request_id(spec, index)
                tasks.append(
                    asyncio.create_task(
                        _send_one(client, spec, request, request_id, logger, semaphore)
                    )
                )
            gathered = await asyncio.gather(*tasks, return_exceptions=True)
            for item in gathered:
                if isinstance(item, Exception):
                    results.append(
                        {
                            "request_id": "unknown",
                            "session": "unknown",
                            "n_input": 0,
                            "ttft_ms": None,
                            "output_tokens": 0,
                            "cached_tokens": None,
                            "completed": False,
                            "error": f"{type(item).__name__}: {item}",
                        }
                    )
                else:
                    results.append(item)
    finally:
        stop.set()
        await sample_task
    return results


def collect_drill_events(
    gateway: str,
    run_dir: Path,
    planned_ids: set[str],
    logger: RoundLogger,
) -> dict[str, Any]:
    import httpx

    url = gateway.rstrip("/") + "/drill-events"
    result: dict[str, Any] = {
        "endpoint": url,
        "collected": False,
        "n_events": 0,
        "n_by_action": {},
        "reroute_total": 0,
        "reroute_matched": 0,
        "reroute_unmatched": [],
        "error": None,
    }
    try:
        response = httpx.get(
            url, timeout=10.0, headers=_auth_headers(config.gateway_token())
        )
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
        logger.emit("drill_events", **result)
        return result
    if response.status_code >= 400:
        result["error"] = f"HTTP {response.status_code}"
        logger.emit("drill_events", **result)
        return result
    try:
        events = response.json()
    except ValueError as exc:
        result["error"] = f"响应 JSON 解析失败: {exc}"
        logger.emit("drill_events", **result)
        return result
    if not isinstance(events, list):
        result["error"] = "响应不是 JSON 数组"
        logger.emit("drill_events", **result)
        return result
    for event in events:
        if not isinstance(event, dict):
            result["error"] = "事件不是 JSON 对象"
            logger.emit("drill_events", **result)
            return result
    counts: dict[str, int] = {}
    for event in events:
        record.append_drill(run_dir, event)
        action = str(event.get("action", ""))
        counts[action] = counts.get(action, 0) + 1
    unmatched = [
        str(event.get("request_id") or "")
        for event in events
        if str(event.get("action")) == "reroute"
        and str(event.get("request_id") or "") not in planned_ids
    ]
    reroute_total = counts.get("reroute", 0)
    result["collected"] = True
    result["n_events"] = len(events)
    result["n_by_action"] = counts
    result["reroute_total"] = reroute_total
    result["reroute_matched"] = reroute_total - len(unmatched)
    result["reroute_unmatched"] = unmatched
    logger.emit("drill_events", **result)
    return result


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


def _failure_cause(item: dict[str, Any]) -> str:
    """失败请求按错误文本归类，供守恒断言直接给出失败来源。"""
    error = item.get("error")
    if not error:
        return "unknown"
    text = str(error)
    if "no healthy upstream" in text or "HTTP 503" in text:
        return "gateway_no_healthy_upstream"
    if "HTTP " in text:
        return "http_error"
    if "ConnectError" in text or "ConnectTimeout" in text:
        return "connect_error"
    if "Timeout" in text or "ReadTimeout" in text:
        return "timeout"
    return "other"


def _ledger_request_matches(ledger_id: str, planned_ids: set[str]) -> bool:
    """账本 request_id 与本轮规划 request_id 对齐。

    connector 在网关请求 ID 前加 ``cmpl-``、后加 ``-<shard>-<hash>``，这里按
    前缀边界匹配，避免 000000 与 0000000 一类前缀互相误配。
    """
    if not ledger_id:
        return False
    if ledger_id in planned_ids:
        return True
    for planned in planned_ids:
        if ledger_id.startswith(f"cmpl-{planned}-") or ledger_id.startswith(
            f"{planned}-"
        ):
            return True
    return False


def _round_ledger_path(run_dir: Path) -> Path:
    """本轮 connector 账本路径：轮目录内按轮文件优先，其次取引擎同名环境变量。

    layered_check 在引擎装配时把账本注入 ``run_dir/connector_ledger.jsonl``；
    run.py 等外部拉起引擎的跑法把路径放在 ``KVFERRY_CONNECTOR_REQUEST_LEDGER``，账本
    可能落在轮目录外（如 smoke/a1/）。两处都按同一份账本格式读取。
    """
    candidate = run_dir / "connector_ledger.jsonl"
    if candidate.is_file():
        return candidate
    env_path = os.environ.get(config.ENV_REQUEST_LEDGER, "").strip()
    return Path(env_path) if env_path else candidate


def _fetch_bytes_from_ledger(
    ledger_path: str | Path | None,
    planned_ids: set[str],
    window_ms: tuple[int, int] | None = None,
) -> int | None:
    """按 connector 账本聚合本轮成功取回字节。

    只认 ``done`` 事件里最后一次生命周期的成功完成记录：同一 request_id 的
    重试会追加多条 done，后写的覆盖前一条，避免重复计数；预热段与正式段共用
    账本文件但引擎会生成不同 request_id，由 ``window_ms`` 时间窗排除。成功
    判定取 done 的 ``result=ok`` 且 ``failed=0``、``completed>0``，字节直接
    取账本 ``bytes`` 字段（不按块数估算）。

    账本不存在、不可读或没有事件行时返回 None，调用侧降级为未采集。
    """
    if ledger_path is None:
        return None
    path = Path(ledger_path)
    if not path.is_file():
        return None
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return None
    done_by_request: dict[str, dict[str, Any]] = {}
    found_event = False
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        found_event = True
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(event, dict) or event.get("event") != "done":
            continue
        if window_ms is not None:
            try:
                event_ms = int(event["t_ms"])
            except (KeyError, TypeError, ValueError):
                continue
            if not window_ms[0] <= event_ms <= window_ms[1]:
                continue
        request_id = str(event.get("request_id") or "")
        if not _ledger_request_matches(request_id, planned_ids):
            continue
        done_by_request[request_id] = event
    if not found_event:
        return None
    total = 0
    for event in done_by_request.values():
        if str(event.get("result") or "") != "ok":
            continue
        try:
            completed = int(event["completed"])
            failed = int(event["failed"])
        except (KeyError, TypeError, ValueError):
            continue
        if completed <= 0 or failed != 0:
            continue
        raw_bytes = event.get("bytes")
        if raw_bytes is None:
            continue
        try:
            total += max(0, int(raw_bytes))
        except (TypeError, ValueError):
            continue
    return total


def _decision_actions_by_request(decision_path: Path | None) -> dict[str, str]:
    """决策记录的动作映射（D258 与重算 token 数）：decision.jsonl 的 request
    id 经 layer_metrics.external_request_id 归一回负载台 id 空间，同请求多行
    按回填语义取末行。文件缺失或为空返回空表。"""
    if decision_path is None or not decision_path.is_file():
        return {}
    actions: dict[str, str] = {}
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
            request_id = layer_metrics.external_request_id(
                str(row.get("request_id") or "")
            )
            if request_id:
                actions[request_id] = str(row.get("action") or "")
    return actions


def _summarize(
    meta: dict[str, Any],
    requests: list[dict[str, Any]],
    results: list[dict[str, Any]],
    group: str,
    ledger_path: str | Path | None = None,
    ledger_window_ms: tuple[int, int] | None = None,
    decision_path: Path | None = None,
) -> dict[str, Any]:
    completed = [item for item in results if item.get("completed")]
    failed = [item for item in results if not item.get("completed")]
    failed_by_cause: dict[str, int] = {}
    for item in failed:
        cause = _failure_cause(item)
        failed_by_cause[cause] = failed_by_cause.get(cause, 0) + 1
    ttft = [item["ttft_ms"] for item in completed if item.get("ttft_ms") is not None]
    input_tokens = sum(int(item["n_input"]) for item in completed)
    output_tokens = sum(
        int(
            item.get("usage_completion_tokens")
            if item.get("usage_completion_tokens") is not None
            else (item.get("output_tokens") or 0)
        )
        for item in completed
    )
    cached_values = [
        int(item["cached_tokens"])
        for item in completed
        if item.get("cached_tokens") is not None
    ]
    cached_tokens = sum(cached_values) if cached_values else None
    hit_rate = (
        cached_tokens / input_tokens
        if cached_tokens is not None and input_tokens > 0
        else None
    )
    fetch_bytes = None
    fetch_collected = False
    # group 取基组名（D232：调用方经 base_group_of 解析），存储挂载按基组判。
    if group not in config.STORAGE_GROUPS:
        fetch_note: str | None = "该组不计取回字节"
    else:
        planned_ids = {
            str(item["request_id"])
            for item in results
            if item.get("request_id") not in (None, "unknown")
        }
        fetch_bytes = _fetch_bytes_from_ledger(
            ledger_path, planned_ids, ledger_window_ms
        )
        if fetch_bytes is None:
            fetch_note = "账本缺失或为空"
        else:
            fetch_collected = True
            fetch_note = None if fetch_bytes > 0 else "账本无成功取回记录"
    # 逐请求命中序列（按轨迹顺序）：n_input 与 cached_tokens 成对，缺读数
    # 记 None；恢复窗口判定（D192）按该序列出基线与逐窗命中率。
    hit_series = [
        {
            "n_input": int(request["n_input"]),
            "cached_tokens": item.get("cached_tokens") if item else None,
        }
        for request, item in zip(requests, results, strict=True)
    ]
    # 固定窗口完成请求数（D259）：窗口自轮内首个请求发车时刻起算
    # GOODPUT_WINDOW_S 秒，完成时刻（收到末个 token）落在窗口内且成功完成
    # 的请求计入；超时与改路后仍失败的请求 completed 为 False，天然不计。
    send_moments = [
        float(item["t_send_mono"])
        for item in results
        if item.get("t_send_mono") is not None
    ]
    goodput_start = min(send_moments) if send_moments else None
    goodput_completed = None
    if goodput_start is not None:
        window_end = goodput_start + float(config.GOODPUT_WINDOW_S)
        goodput_completed = sum(
            1
            for item in results
            if item.get("completed")
            and item.get("t_done_mono") is not None
            and goodput_start <= float(item["t_done_mono"]) < window_end
        )
    # 重算 token 数（4.3）：决策动作非取回（含 not_retrievable，与 recheck
    # 的边映射一致）的请求的输入 token 总和；无决策记录的组态不采集。
    recompute_tokens = None
    recompute_note: str | None = None
    if base_group_of(group) in config.DECISION_ARBITER_GROUPS:
        actions = _decision_actions_by_request(decision_path)
        if actions:
            recompute_tokens = sum(
                int(item["n_input"])
                for item in results
                if str(item["request_id"]) in actions
                and actions[str(item["request_id"])] != "retrieve"
            )
            recompute_note = None if recompute_tokens > 0 else "决策记录无重算动作"
        else:
            recompute_note = "决策记录缺失或为空"
    return {
        "n_planned": len(requests),
        "n_completed": len(completed),
        "n_failed": len(failed),
        "n_failed_by_cause": failed_by_cause,
        "planned_input_tokens": sum(int(item["n_input"]) for item in requests),
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "ttft_ms": ttft,
        "ttft_p50_ms": _percentile(ttft, 50),
        "ttft_p90_ms": _percentile(ttft, 90),
        "ttft_p99_ms": _percentile(ttft, 99),
        "cached_tokens": cached_tokens,
        "prefix_hit_rate": hit_rate,
        "hit_collected": cached_tokens is not None,
        "hit_series": hit_series,
        "fetch_bytes": fetch_bytes,
        "fetch_bytes_collected": fetch_collected,
        "fetch_bytes_note": fetch_note,
        "goodput_window_s": config.GOODPUT_WINDOW_S,
        "goodput_window_completed": goodput_completed,
        "recompute_tokens": recompute_tokens,
        "recompute_note": recompute_note,
    }


def judge_pressure(samples: list[dict[str, Any]], load_tier: str) -> dict[str, Any]:
    engine_start = None
    for sample in samples:
        queue = sample.get("queue_len")
        if queue is not None and float(queue) > 0:
            engine_start = float(sample.get("t_rel_s", 0.0))
            break
    span = 0.0
    if samples and engine_start is not None:
        span = max(
            0.0,
            float(samples[-1].get("t_rel_s", 0.0)) - engine_start,
        )
    window_len = min(config.MEASURE_WINDOW_S, span)
    window = [
        sample
        for sample in samples
        if engine_start is None
        or engine_start
        <= float(sample.get("t_rel_s", 0.0))
        <= engine_start + window_len
    ]
    if not window:
        return {"ok": False, "reason": "没有采样", "window_samples": 0}
    valid = [sample for sample in window if sample.get("queue_len") is not None]
    missing_samples = len(window) - len(valid)
    if not valid:
        # 采样抓取全失败不判整轮无效（P12）：标注为过程检查，busy_ratio 与
        # backlog 无有效样本，不伪造 0。
        return {
            "ok": True,
            "reason": None,
            "load_tier": load_tier,
            "window_s": config.MEASURE_WINDOW_S,
            "window_actual_s": 0.0,
            "window_samples": len(window),
            "missing_samples": missing_samples,
            "process_check": "队列长度未采集",
        }
    busy = [float(sample["queue_len"]) > 0 for sample in valid]
    busy_ratio = sum(busy) / len(busy)
    max_backlog = _max_backlog_seconds(valid)
    actual = float(valid[-1]["t_rel_s"]) - float(valid[0]["t_rel_s"])
    # 压缩切片（轨迹跨度不足测量窗）无法在整窗上凑满 95% 非空占比：起点爬坡与
    # 末尾排空都落在同一窗口里。此时以连续非空时长证明压力，非空占比只作过程
    # 检查记录，不再判整轮无效（P12 实因）。
    compressed = 0.0 < span < config.MEASURE_WINDOW_S
    if load_tier == "high":
        ok = max_backlog >= config.HIGH_LOAD_MIN_BACKLOG_S and (
            busy_ratio >= config.HIGH_LOAD_MIN_BUSY_RATIO or compressed
        )
        if ok:
            reason = None
        elif compressed:
            reason = "压缩切片连续非空不足 30 秒"
        else:
            reason = "高压档要求队列非空占比达到 95% 且连续非空不少于 30 秒"
    elif load_tier == "low":
        ok = busy_ratio < config.LOW_LOAD_MAX_BUSY_RATIO
        reason = None if ok else "低压档要求队列非空占比低于 20%"
    else:
        return {"ok": False, "reason": f"未知压力档: {load_tier}"}
    result = {
        "ok": ok,
        "reason": reason,
        "load_tier": load_tier,
        "window_s": config.MEASURE_WINDOW_S,
        "window_actual_s": round(actual, 3),
        "window_samples": len(window),
        "missing_samples": missing_samples,
        "busy_ratio": round(busy_ratio, 6),
        "max_backlog_s": round(max_backlog, 3),
    }
    if missing_samples:
        # 部分采样失败仍在有效样本上判定，报告标出丢弃数供过程检查。
        result["process_check"] = "队列长度部分未采集"
    if (
        load_tier == "high"
        and compressed
        and busy_ratio < config.HIGH_LOAD_MIN_BUSY_RATIO
    ):
        note = f"压缩切片：窗口 {actual:.1f} 秒，队列非空占比 {busy_ratio * 100:.1f}%"
        existing = result.get("process_check")
        result["process_check"] = f"{existing}；{note}" if existing else note
    return result


def _max_backlog_seconds(window: list[dict[str, Any]]) -> float:
    best = 0.0
    start = None
    for sample in window:
        moment = float(sample["t_rel_s"])
        queue = sample.get("queue_len")
        if queue is not None and float(queue) > 0:
            if start is None:
                start = moment
            best = max(best, moment - start)
        else:
            start = None
    return best


def judge_saturation(samples: list[dict[str, Any]]) -> dict[str, Any]:
    sat_streak_required = 3
    engine_start = None
    loadgen_start = None
    sat_streak = 0
    for sample in samples:
        moment = float(sample.get("t_rel_s", 0.0))
        queue = sample.get("queue_len")
        if engine_start is None and queue is not None and float(queue) > 0:
            engine_start = moment
        cpu = sample.get("loadgen_cpu_pct")
        connections = sample.get("loadgen_conns")
        cpu_sat = cpu is not None and float(cpu) >= config.LOADGEN_CPU_SAT_PCT
        conn_sat = (
            connections is not None
            and float(connections) >= config.LOADGEN_CONNECTION_SAT
        )
        if cpu_sat or conn_sat:
            sat_streak = sat_streak + 1
            if sat_streak == 1:
                sat_first = moment
        else:
            sat_streak = 0
            sat_first = None
        if loadgen_start is None and sat_streak >= sat_streak_required:
            loadgen_start = sat_first
    ok = True
    reason = None
    if loadgen_start is not None:
        if engine_start is None or loadgen_start < engine_start:
            ok = False
            reason = "负载台先于引擎饱和"
    return {
        "ok": ok,
        "reason": reason,
        "engine_saturation_start_s": engine_start,
        "loadgen_saturation_start_s": loadgen_start,
        "cpu_sat_pct": config.LOADGEN_CPU_SAT_PCT,
        "connection_sat": config.LOADGEN_CONNECTION_SAT,
    }


def judge_decision_distribution(
    group: str, decision_path: Path | None
) -> dict[str, Any]:
    """当轮决策分布观察（D258 的轮级输入）：带决策记录的组态汇总当轮
    decision.jsonl 的动作分布，随 validity 入库供格级断言汇总；本函数只
    观察，不参与轮次作废——取回占比落两端极值的判定在格收齐轮后由 run
    按格汇总执行（D258），冷态首轮存储空导致的全重算是合法状态，轮级
    极值不判。分母为 0 记 note；调试臂走 force 旁路不观察。"""
    base = base_group_of(group)
    if base not in config.DECISION_ARBITER_GROUPS:
        return {
            "ok": True,
            "reason": None,
            "note": "该组态不带决策记录，不判",
            "n_decisions": 0,
            "retrieve_ratio": None,
        }
    actions = _decision_actions_by_request(decision_path)
    total = len(actions)
    if total == 0:
        return {
            "ok": True,
            "reason": None,
            "note": "决策记录缺失或为空，不判",
            "n_decisions": 0,
            "retrieve_ratio": None,
        }
    retrieve_count = sum(1 for action in actions.values() if action == "retrieve")
    ratio = retrieve_count / total
    return {
        "ok": True,
        "reason": None,
        "n_decisions": total,
        "retrieve_count": retrieve_count,
        "retrieve_ratio": round(ratio, 6),
        "note": None,
    }


def judge_reconciliation(
    tier: str,
    group: str,
    cell_id: str,
    mode: str,
    rep: int,
    metrics: dict[str, Any],
) -> dict[str, Any]:
    """组内对账（D10）：各轮完成请求数与 token 数同首轮精确相等，P50 TTFT
    与组内有效轮（含当轮）中位数偏差不超过 10%，偏差超限的轮单独作废。
    组内无既有有效轮时跳过。"""
    peers = [meta for _, meta in record.iter_valid_round_metas(tier, group, cell_id, mode)]
    if not peers:
        return {"ok": True, "reason": "无同格同态有效轮，跳过对账", "peer_rounds": 0}
    first = peers[0].get("metrics") or {}
    checks: dict[str, Any] = {}
    ok = True
    for name in ("n_completed", "input_tokens", "output_tokens"):
        left = first.get(name)
        right = metrics.get(name)
        equal = left == right
        checks[name] = {"first": left, "current": right, "equal": equal}
        ok = ok and equal
    peer_p50 = [
        float((peer.get("metrics") or {})["ttft_p50_ms"])
        for peer in peers
        if (peer.get("metrics") or {}).get("ttft_p50_ms") is not None
    ]
    new_p50 = metrics.get("ttft_p50_ms")
    if not peer_p50 or new_p50 is None:
        checks["ttft_p50"] = {
            "peer_median": None,
            "current": new_p50,
            "ok": True,
        }
    else:
        median = _percentile([*peer_p50, float(new_p50)], 50)
        denominator = max(abs(float(median)), abs(float(new_p50)), 1e-9)
        deviation = abs(float(median) - float(new_p50)) / denominator
        within = deviation <= 0.10
        checks["ttft_p50"] = {
            "peer_median": median,
            "current": new_p50,
            "deviation": round(deviation, 6),
            "limit": 0.10,
            "ok": within,
        }
        ok = ok and within
    return {
        "ok": ok,
        "reason": None if ok else "与组内有效轮对账不通过",
        "peer_rounds": len(peers),
        "checks": checks,
    }


def run_round(spec: RoundSpec) -> dict[str, Any]:
    # 组态名解析一次（D232）：依赖探活与取回字节采集按基组名查表；轮目录、
    # 对账、隔离与 run_meta 保持组态名（runs 层目录段与 meta group 字段）。
    base_group = base_group_of(spec.group)
    gateway = check_gateway(spec.gateway)
    wait_gateway_ready(spec.gateway)
    _probe_component_endpoints(base_group)
    trace_file = spec.trace_file or config.trace_path(spec.tier, spec.cell.cell_id)
    meta, requests = load_trace(trace_file)
    if str(meta.get("model_tier")) != spec.tier:
        raise EngineError(
            f"轨迹模型档 {meta.get('model_tier')} 与本次 {spec.tier} 不一致，重新生成轨迹"
        )
    run_dir = config.round_dir(
        spec.tier, spec.group, spec.cell.cell_id, spec.mode, spec.rep
    )
    ensure_round_dir_available(run_dir)
    record.init_round_tables(run_dir)
    identity = {
        "round": f"{spec.mode}-{spec.rep}",
        "tier": spec.tier,
        "cell": spec.cell.cell_id,
        "mode": spec.mode,
        "group": spec.group,
        "rep": spec.rep,
    }
    logger = RoundLogger(run_dir / ROUND_LOG_NAME, identity)
    started_at = time.time()
    logger.emit("round_start", started_at=_iso(started_at), n_requests=len(requests))
    # 轮内签名锁定（D191）：每轮 run 前锁定代价表库签名，轮结束比对，锁定值
    # 与轮内签名不一致整轮作废；签名与不一致时刻随 run_meta.json 入库。
    signature_locked = cost_table_signature()
    logger.emit(
        "signature_locked",
        root=os.environ.get(config.ENV_COST_TABLE_ROOT, ""),
        locked=signature_locked is not None,
        versions=(
            len(signature_locked["versions"]) if signature_locked is not None else 0
        ),
        files=(
            len(signature_locked["current_files"])
            if signature_locked is not None
            else 0
        ),
    )

    t0 = time.monotonic()
    sampler = Sampler(spec.engine_ports, t0)
    samples: list[dict[str, Any]] = []
    results = asyncio.run(_replay(spec, requests, logger, sampler, samples))
    round_end_mono = time.monotonic()
    finished_at = time.time()

    # connector 账本按轮落轮目录（layered_check 引擎装配时注入该路径），
    # fetch_bytes 从账本成功完成记录聚合，不再依赖存储层 ready 标志。时间窗
    # 从本轮开局取到收尾，排除同账本文件里预热段的 done 记录。
    metrics = _summarize(
        meta,
        requests,
        results,
        base_group,
        _round_ledger_path(run_dir),
        (int(t0 * 1000), int(round_end_mono * 1000) + 1000),
        decision_path=run_dir / "decision.jsonl",
    )
    # 重叠执行度量（D101/D102）：三时刻落盘表有行时逐请求标注占比并出
    # 轮级聚合与 pinned/pageable 分报；无行时字段不进 metrics（未采集）。
    ttft_by_request = {str(item["request_id"]): item.get("ttft_ms") for item in results}
    metrics.update(overlap_groups.collect_round_metrics(run_dir, ttft_by_request))
    planned_ids = {_request_id(spec, index) for index in range(len(requests))}
    drill = collect_drill_events(gateway, run_dir, planned_ids, logger)
    reconciliation = judge_reconciliation(
        spec.tier, spec.group, spec.cell.cell_id, spec.mode, spec.rep, metrics
    )
    saturation = judge_saturation(samples)
    pressure = judge_pressure(samples, spec.cell.load_tier)
    signature_observed = cost_table_signature()
    signature_matched = (
        signature_locked is None or signature_observed == signature_locked
    )
    signature_check: dict[str, Any] = {
        "locked": signature_locked,
        "observed": signature_observed,
    }
    if not signature_matched:
        signature_check["mismatch_at"] = _iso()
    signature_judge = {
        "ok": signature_matched,
        "reason": None if signature_matched else "轮内代价表库签名与锁定值不一致",
    }
    decision_distribution = judge_decision_distribution(
        spec.group, run_dir / "decision.jsonl"
    )
    reasons: list[str] = []
    if not reconciliation["ok"]:
        reasons.append(reconciliation["reason"] or "对账不通过")
    if not saturation["ok"]:
        reasons.append(saturation["reason"] or "饱和判定不通过")
    if not pressure["ok"]:
        reasons.append(pressure["reason"] or "压力档不通过")
    if not signature_judge["ok"]:
        reasons.append(signature_judge["reason"] or "表签名不通过")

    valid = not reasons

    machine = config.machine_info(spec.tier)
    run_meta = {
        "schema_version": 1,
        "tier": spec.tier,
        "cell": spec.cell.cell_id,
        "mode": spec.mode,
        "group": spec.group,
        "rep": spec.rep,
        "kv_pool_gib": spec.kv_pool_gib,
        "replicas": spec.replicas,
        "engine_ports": spec.engine_ports,
        "trace_file": trace_file.name,
        "trace_sha256": config.sha256_file(trace_file),
        "trace_meta": meta,
        "seed": meta.get("seed"),
        "prefix_ratio": meta.get("prefix_ratio"),
        "synthetic_ratio": meta.get("synthetic_ratio"),
        "length_tier": meta.get("length_tier"),
        "load_tier": meta.get("load_tier"),
        "model_tier": meta.get("model_tier"),
        "group_params": spec.group_params,
        "cost_table_version": config.cost_table_version(),
        "cost_table_signature": signature_check,
        "hit_recovery_params": config.hit_recovery_params(),
        "bench_code_version": config.bench_code_version(),
        "machine": machine,
        "baseline": config.baseline_snapshot(spec.kv_pool_gib),
        "gateway": gateway,
        "started_at": _iso(started_at),
        "finished_at": _iso(finished_at),
        "duration_s": round(finished_at - started_at, 3),
        "loadgen": {
            "pid": os.getpid(),
            "cpu_sat_pct": config.LOADGEN_CPU_SAT_PCT,
            "connection_sat": config.LOADGEN_CONNECTION_SAT,
        },
        "metrics": metrics,
        "drill": drill,
        "validity": {
            "valid": valid,
            "reasons": reasons,
            "reconciliation": reconciliation,
            "saturation": saturation,
            "pressure": pressure,
            "signature": signature_judge,
            "decision_distribution": decision_distribution,
        },
    }
    record.write_run_meta(run_dir, run_meta)
    logger.emit(
        "signature_check",
        matched=signature_matched,
        mismatch_at=signature_check.get("mismatch_at"),
    )
    logger.emit(
        "round_end",
        finished_at=_iso(finished_at),
        valid=valid,
        reasons=reasons,
        ttft_p50_ms=metrics["ttft_p50_ms"],
        ttft_p99_ms=metrics["ttft_p99_ms"],
        n_completed=metrics["n_completed"],
    )
    logger.close()
    final_dir = run_dir
    if not valid:
        final_dir = record.move_to_quarantine(
            run_dir, spec.tier, spec.group, spec.cell.cell_id
        )
    return {
        "run_dir": str(final_dir),
        "valid": valid,
        "reasons": reasons,
        "metrics": metrics,
    }


def warmup_round(spec: RoundSpec) -> int:
    # 组态名解析一次（D232）：预热轮的依赖探活按基组名查表，与正式轮同口径。
    base_group = base_group_of(spec.group)
    check_gateway(spec.gateway)
    wait_gateway_ready(spec.gateway)
    _probe_component_endpoints(base_group)
    trace_file = spec.trace_file or config.trace_path(spec.tier, spec.cell.cell_id)
    meta, requests = load_trace(trace_file)
    if str(meta.get("model_tier")) != spec.tier:
        raise EngineError(
            f"轨迹模型档 {meta.get('model_tier')} 与本次 {spec.tier} 不一致，重新生成轨迹"
        )
    log_path = config.logs_dir(spec.tier) / WARMUP_LOG_NAME
    identity = {
        "warmup": True,
        "tier": spec.tier,
        "cell": spec.cell.cell_id,
        "mode": spec.mode,
        "group": spec.group,
    }
    logger = RoundLogger(log_path, identity)
    logger.emit("warmup_start", started_at=_iso())
    t0 = time.monotonic()
    sampler = Sampler(spec.engine_ports, t0)
    samples: list[dict[str, Any]] = []
    results = asyncio.run(_replay(spec, requests, logger, sampler, samples))
    completed = sum(1 for item in results if item.get("completed"))
    logger.emit(
        "warmup_end", finished_at=_iso(), completed=completed, n_requests=len(requests)
    )
    logger.close()
    return completed
