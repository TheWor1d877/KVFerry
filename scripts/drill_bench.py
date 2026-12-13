#!/usr/bin/env python3
"""三类故障演练编排（docs/12.4 演练里程碑）。

对每类演练完成一条完整链路：环境就绪检查、按 stage 分根建演练轮目录
（数据根 drills/prod 或 drills/smoke 下，--stage 选用，缺省 prod）、写
KVFERRY_DRILL_RECORD_PATH、拉起演练负载（scripts/drillload 编译产物）、按
时间线执行 drill_run.sh 动作、采集网关与决策事件进演练记录（D209、D201）、
负载读数与事件数交叉对账（M6，R126）、已知答案探针读回比对（M5）、按 D192
恢复窗口参数判定命中率回落与恢复，经 bench 的 record.update_run_meta 把判
定写回当轮 run_meta.json。

逐段命中断言与即时终止：cut-data-plane 三段式（基线 40s / 断窗 60s / 恢复
40s）每段结束做命中断言，基线段请求数不足 D192 基线量或命中率不可计算即终
止整轮（动作不执行、后续段不跑）；断窗段窗口命中率不可计算即尽力恢复现场后
终止；负载段结束统一过判定门（等式断言与 D192 恢复判定门）。drill_run.sh
动作退出码非零即终止整轮，不再继续后续编排与采集，blockers 落 run_meta
并退出非零。

场景与命中率口径（负载读数逐请求落 hits.jsonl）：

    kill-storage            lookup 口径：直连目标节点存储 Pod LookupBlocks，
                            found 块数为命中读数，影响范围限定单节点。
    kill-replica            gateway 口径：网关 HTTP 负载，改路请求按
                            /drill-events 的 reroute 事件 request_id 修正为零。
    cut-data-plane          fetch 口径：副本所在节点容器内 TCP 探测存储 :9100，
                            探测失败经 must_fetch 查询与回填报传输失败，违约
                            事件由传输失败触发；心跳失联事件按决策日志核对为零。
    cut-data-plane --heartbeat   healthz 口径：决策 /healthz 翻转（D87 判据含
                            失联节点，与命中查询的调度池摘除同源 D51），辅以
                            must_fetch 决策查询，核对失联四态跳过命中查询路径。

等式断言口径（对 hits.jsonl 行数）：总请求数取行数，命中数取 ok 为真且
cached_tokens 大于零的行数，失败数取 ok 为假的行数，旁路数取 ok 为真且
cached_tokens 等于零的行数（kill-replica 改路修正置零的请求，不计命中也
不计失败），三量满足命中数 + 失败数 + 旁路数 = 总请求数。计数唯一写点在
drill_collect.count_hit_fail，等式断言与 M6 交叉对账共用同一算法。

已知答案探针（M5）：seed 块内容可预知（第 i 块整块字节为 i），kill-storage
场景 seed 后把哈希清单写进 run_meta 的 seed_hashes，verify 通路经 drillload
verify-read 对抽样块（首块、末块、随机若干，PROBE_SAMPLE_BLOCKS 可调）走
GetBlock 读回与期望字节逐字节比对，结果落 run_meta 的 probe_verification，
比对不一致进 blockers 非零退出。

产物验收与跑后清理（M7、M8）：对账与探针通路结束后对轮产物跑验收
（scripts/accept_drill_run.py 的 accept_run，检查必填键、数值区间与读数自
洽），结论落 run_meta 的 acceptance 段并打印，验收不通过写 blockers 整轮非
零退出。收尾统一清理：终止 port-forward 进程、关闭负载日志句柄、unlink
/tmp/kvferry-pf-<端口>.log、删除 /tmp/drillload；轮目录移入数据根
archive/<轮目录名>/（同名加序号后缀避让）并在 archive/registry.jsonl 登记
用途。SIGTERM 经 handler 转 SystemExit 走同一清理与归档通路，SIGKILL 无
处理通路。

生命周期彩排与资源回比（M9）：--lifecycle-rehearsal 开关下，起跑负载前采集
显存与各组件进程数写 run_meta 的 resource_baseline 段；演练主线与采集对账完
成、blockers 收口后经 drill_run.sh restart-loop 按次数重启目标组件（每次等
Pod 回 Ready），再采一轮读数与跑前快照比对，落 run_meta 的 resource_reconcile
段，偏离超容差（显存 ±512 MiB、组件进程数 ±1，env 可调）即终止整轮，不再跑
产物验收；回比与归档先后衔接（回比在 finally 归档前）。

作废哨兵（M4）：起跑负载前旁起 scripts/sentinel.py 常驻轮询（观测模式
--no-kill，间隔用哨兵缺省 60s，启动宽限 600s 覆盖主线与彩排时长），监控轮产
物与 bench console（drill_bench 日志同步落 run_dir/bench_console.log）。演练
引擎不经宿主暴露 vLLM /metrics，metrics-url 显式置空（哨兵跳过 token 与
deferred 判据，产物与显存判据照跑）；引擎日志在 Pod 内，宿主无可监控文件，
--engine-log 不传，致命栈判据依赖 bench console 的 Traceback。哨兵命中作废
条件退出（退出码 2）由编排检查点 poll 到后按 DrillAbort 口径终止整轮；哨兵
自身异常退出（非 0 非 2）记 blocker 不终止编排（哨兵故障不误杀 run）。收尾
统一按 pid 清理哨兵、负载与 port-forward 子进程（terminate → wait，超时
kill，不按模式串 pkill）。

退出码：0 演练完成且判定、对账与产物验收成立，1 演练、断言、对账或验收失败
（摘要与证据写 run_meta.json 的 blockers），2 参数非法。
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
BENCH_DIR = SCRIPTS_DIR.parent / "bench"
sys.path.insert(0, str(BENCH_DIR))
sys.path.insert(0, str(SCRIPTS_DIR))

import accept_drill_run  # noqa: E402  scripts/accept_drill_run.py（M7 产物验收）
import config  # noqa: E402  bench/config.py（D192 参数与数据根）
import drill_collect as collect  # noqa: E402  scripts/drill_collect.py（等式计数与读数读法共用写点）
import hit_recovery  # noqa: E402  bench/hit_recovery.py（D192 判定）
import record  # noqa: E402  bench/record.py（run_meta 写回）

DRILLLOAD_BIN = Path("/tmp/drillload")
DRILLLOAD_SRC = SCRIPTS_DIR / "drillload"
SENTINEL_PATH = SCRIPTS_DIR / "sentinel.py"
NAMESPACE = "kvferry"
PF_GW_PORT, PF_DEC_PORT, PF_ADMIN_PORT = 19000, 19200, 19201
FETCH_DURATION_S = 160
HEARTBEAT_DURATION_S = 180
REPLICA_DURATION_S = 150
INTERVAL_MS = 200
SEED_BLOCKS = 8
PROBE_SAMPLE_BLOCKS = 3
BASELINE_SEGMENT_S = 40
# cut-data-plane 的基线段时长：40s 在 200ms 间隔下恰好 200 条，零余量，远端
# fetch 启动延迟波动 0.2s 即跌破 D192 基线 200；取 60s 给 50% 余量。
CUT_BASELINE_S = 60
CUT_SEGMENT_S = 60
RECOVER_SEGMENT_S = 40
REHEARSAL_COMPONENT_LABELS = {
    # 存储拆成两个工作负载后按角色取 app 标签：彩排节点跑引擎，存储为本地角色。
    "storage": "kvferry-storage-local",
    "replica": "kvferry-replica-mock",
    "decision": "kvferry-decision",
}
COMPONENT_PROCESS_PATTERNS = {
    "storage": "kvferry-storage",
    "replica": "kvferry-replica-mock",
    "decision": "kvferry-decision",
}
# 副本部署形态（D222）：mock 形态副本组件 kvferry-replica-mock 双副本，real
# 形态真副本 StatefulSet kvferry-replica，引擎进程命令行携模型目录路径。
REPLICA_STS_NAMES = {"mock": "kvferry-replica-mock", "real": "kvferry-replica"}
REPLICA_PROC_PATTERN = "/models/qwen3-1.7b"
_REPLICA_FORM = None


def replica_form() -> str:
    """副本部署形态探测（结果缓存一轮）：集群内存在真副本 StatefulSet
    kvferry-replica 即 real 形态，否则 mock 形态。"""
    global _REPLICA_FORM
    if _REPLICA_FORM is None:
        result = subprocess.run(
            [
                "kubectl",
                "get",
                "sts",
                "-n",
                NAMESPACE,
                REPLICA_STS_NAMES["real"],
                "--no-headers",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        _REPLICA_FORM = "real" if result.returncode == 0 else "mock"
    return _REPLICA_FORM


def replica_component() -> str:
    """副本组件 app 标签按部署形态取：real 形态真副本 kvferry-replica，
    mock 形态 kvferry-replica-mock（D222）。"""
    return REPLICA_STS_NAMES[replica_form()]


def component_label(component: str) -> str:
    """组件 app 标签按形态解析：replica 键随部署形态取，其余组件固定映射。"""
    return (
        replica_component()
        if component == "replica"
        else REHEARSAL_COMPONENT_LABELS[component]
    )


def process_patterns() -> dict[str, str]:
    """组件进程匹配串按形态解析：real 形态副本引擎进程命令行携模型目录
    路径，匹配串取 REPLICA_PROC_PATTERN；其余组件与 mock 形态取常量映射。"""
    resolved = dict(COMPONENT_PROCESS_PATTERNS)
    if replica_form() == "real":
        resolved["replica"] = REPLICA_PROC_PATTERN
    return resolved


ENV_VRAM_TOLERANCE_MIB = "KVFERRY_DRILL_VRAM_TOLERANCE_MIB"
ENV_PROC_TOLERANCE = "KVFERRY_DRILL_PROC_TOLERANCE"
VRAM_TOLERANCE_MIB_DEFAULT = 512
PROC_TOLERANCE_DEFAULT = 1
SENTINEL_STARTUP_GRACE_S = 600


class DrillAbort(Exception):
    """演练当段即停：动作退出码非零或命中断言不达，消息写进 blockers 后整轮
    非零退出，后续编排与采集不执行。"""


_CONSOLE_PATH: Path | None = None


def log(message: str) -> None:
    line = f"drill_bench: {message}"
    print(line, flush=True)
    if _CONSOLE_PATH is not None:
        try:
            with open(_CONSOLE_PATH, "a", encoding="utf-8") as handle:
                handle.write(line + "\n")
        except OSError:
            pass


def fail(run_dir: Path, message: str) -> int:
    """失败收尾：摘要写 run_meta 的 blockers，返回 1（如实 BLOCKED 口径）。"""
    record.update_run_meta(run_dir, {"blockers": [message]})
    log(f"演练失败: {message}")
    return 1


def build_run_dir(stage: str, method: str, variant: str, node: str) -> Path:
    """按 stage 分根建演练轮目录（M2）：数据根 drills/<stage>/ 下以时刻、
    方法变体与节点命名，冒烟与正式演练产物各落各根。"""
    run_dir = config.drill_root(stage) / (
        f"{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}-{method}{variant}-{node}"
    )
    run_dir.mkdir(parents=True, exist_ok=True)
    return run_dir


def assert_hit_equation(hits: list[dict]) -> None:
    """等式断言（1.4/1.8 类，对 hits.jsonl 行数口径）：命中数（ok 为真且
    cached_tokens 大于零的行数）+ 失败数（ok 为假的行数）+ 旁路数（ok 为真
    且 cached_tokens 等于零的行数，改路修正置零）= 总请求数（行数），
    计数取 drill_collect.count_hit_fail（M6 交叉对账同一算法），不成立即终止
    整轮并列出三量。"""
    total = len(hits)
    readings = collect.count_hit_fail(hits)
    if readings["hit"] + readings["fail"] + readings["bypassed"] != total:
        raise DrillAbort(
            f"等式断言不成立: 命中数 {readings['hit']} + 失败数 {readings['fail']}"
            f" + 旁路数 {readings['bypassed']} != 总请求数 {total}"
        )


def assert_baseline_ready(hits: list[dict]) -> float:
    """基线段命中断言：段内请求数达 D192 基线请求量（baseline_n）且按 token
    加权的段命中率可计算且非零，任一不成立即终止整轮（初始命中率不达，
    后续动作与段不执行）；成立时返回段命中率，供断窗段方向断言取阈值。"""
    baseline_n = int(config.hit_recovery_params()["baseline_n"])
    if len(hits) < baseline_n:
        raise DrillAbort(
            f"基线段命中不达: 请求数 {len(hits)} 不足 D192 基线 {baseline_n}"
        )
    rate = hit_recovery._window_rate(hits, 0, len(hits))
    if rate is None or rate <= 0:
        raise DrillAbort(f"基线段命中不达: 段命中率 {rate}")
    return rate


def assert_segment_cut_effective(
    hits: list[dict], start: int, end: int, baseline_rate: float, label: str
) -> None:
    """断窗段命中断言（D192 口径）：段窗口命中率按 token 加权可计算且低于
    基线阈值（基线命中率 × D192 threshold），未跌破即故障未生效，终止整轮。"""
    rate = hit_recovery._window_rate(hits, start, end)
    if rate is None:
        raise DrillAbort(f"{label}窗口命中率不可计算（读数缺失或输入 token 合计为零）")
    threshold = float(config.hit_recovery_params()["threshold"])
    required = threshold * baseline_rate
    if rate >= required:
        raise DrillAbort(
            f"{label}命中率未跌破基线: {rate:.3f} 不低于阈值 {required:.3f}，故障未生效"
        )


def assert_recovered(verdict: dict) -> None:
    """恢复判定门（D192）：判定不成立即终止整轮。"""
    if not verdict.get("recovered"):
        raise DrillAbort(
            f"恢复判定不成立: recovered=False，恢复请求数"
            f" {verdict.get('recovery_requests')}"
        )


def judge_segment_and_gate(
    run_dir: Path, hits: list[dict], upgrade_index: int, *, equation: bool = True
) -> dict:
    """负载段结束判定门：等式断言（equation 为假时跳过，改路修正置零后的
    重判行不计命中失败口径）→ D192 判定写回 run_meta → 恢复判定门。"""
    if equation:
        assert_hit_equation(hits)
    verdict = judge_and_write(run_dir, hits, upgrade_index)
    assert_recovered(verdict)
    return verdict


def ensure_drillload() -> None:
    if DRILLLOAD_BIN.is_file():
        return
    # GOWORK 禁用值只有 off：传 0 会被当作 go.work 路径，向上搜索命中仓库
    # 根 workspace 后拒绝构建不在清单里的 drillload 模块。
    env = dict(os.environ, CGO_ENABLED="0", GOWORK="off")
    subprocess.run(
        ["go", "build", "-o", str(DRILLLOAD_BIN), "."],
        cwd=DRILLLOAD_SRC,
        check=True,
        capture_output=True,
        env=env,
    )


def ensure_port_forward(
    local_port: int, target: str, remote_port: int
) -> subprocess.Popen | None:
    """本地端口不可达时拉起转发进程并轮询到端口就绪（上限 15 秒），可达时返回
    None（复用外部转发）。端口映射取 local_port:remote_port（svc 端口），端口
    就绪判定用 TCP 连接探测，gRPC 与 HTTP 端点通用；转发启动失败或超时的诊断
    写 /tmp/kvferry-pf-<端口>.log。"""
    import socket

    def listening() -> bool:
        probe = socket.socket()
        probe.settimeout(2)
        try:
            probe.connect(("127.0.0.1", local_port))
            return True
        except OSError:
            return False
        finally:
            probe.close()

    if listening():
        return None
    err_path = Path(f"/tmp/kvferry-pf-{local_port}.log")
    err_file = open(err_path, "w", encoding="utf-8")
    proc = subprocess.Popen(
        [
            "kubectl",
            "port-forward",
            "-n",
            NAMESPACE,
            target,
            f"{local_port}:{remote_port}",
        ],
        stdout=err_file,
        stderr=subprocess.STDOUT,
    )
    deadline = time.time() + 15
    while time.time() < deadline:
        if listening():
            return proc
        if proc.poll() is not None:
            log(f"port-forward {target} 端口 {local_port} 启动退出，详见 {err_path}")
            return None
        time.sleep(0.5)
    log(f"port-forward {target} 端口 {local_port} 未在 15s 内就绪，详见 {err_path}")
    proc.terminate()
    return None


def http_ok(url: str, timeout: float = 5.0) -> bool:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.status == 200
    except (urllib.error.URLError, OSError):
        return False


def pod_ips(label: str) -> list[str]:
    result = subprocess.run(
        ["kubectl", "get", "pods", "-n", NAMESPACE, "-l", f"app={label}", "-o", "json"],
        capture_output=True,
        text=True,
        check=True,
    )
    items = json.loads(result.stdout).get("items", [])
    return [
        item["status"].get("podIP", "") for item in items if item["status"].get("podIP")
    ]


def pod_ip_on_node(label: str, node: str) -> str:
    result = subprocess.run(
        [
            "kubectl",
            "get",
            "pods",
            "-n",
            NAMESPACE,
            "-l",
            f"app={label}",
            "--field-selector",
            f"spec.nodeName={node}",
            "-o",
            "json",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    items = json.loads(result.stdout).get("items", [])
    return next((item["status"].get("podIP", "") for item in items), "")


def cluster_ip(service: str) -> str:
    result = subprocess.run(
        [
            "kubectl",
            "get",
            "svc",
            "-n",
            NAMESPACE,
            service,
            "-o",
            "jsonpath={.spec.clusterIP}",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.strip()


def wait_pod_ready(app: str, timeout_s: int = 150) -> bool:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        result = subprocess.run(
            [
                "kubectl",
                "wait",
                "--for=condition=Ready",
                "pods",
                "-n",
                NAMESPACE,
                "-l",
                f"app={app}",
                "--timeout=10s",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode == 0:
            return True
        time.sleep(3)
    return False


def drill_run(args: list[str], record_path: Path) -> int:
    env = dict(os.environ, KVFERRY_DRILL_RECORD_PATH=str(record_path))
    result = subprocess.run(
        ["bash", str(SCRIPTS_DIR / "drill_run.sh"), *args],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    if result.returncode != 0:
        log(
            f"drill_run {' '.join(args)} 退出码 {result.returncode}: {result.stderr.strip()}"
        )
    return result.returncode


def drill_collect(record_path: Path, verify: bool) -> tuple[bool, str]:
    env = dict(os.environ, KVFERRY_DRILL_RECORD_PATH=str(record_path))
    args = [str(SCRIPTS_DIR / "drill_collect.py")]
    if verify:
        args.append("--verify")
    result = subprocess.run(
        [sys.executable, *args],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    output = (result.stdout + result.stderr).strip()
    return result.returncode == 0, output


def drillload_env() -> dict[str, str]:
    """演练写入块口径四项（D221）：从部署集群段 ConfigMap
    kvferry-cluster-storage-files 的 spec.json 读出，转成 drillload 的四个
    KVFERRY_KV_SPEC_* 环境变量。口径单一写点在部署清单集群段
    （scripts/gen_model_spec.py 生成并落点校验，D198），drill 不自持数字；
    ConfigMap 名由 configMapGenerator 追加内容哈希后缀，按
    kvferry-cluster-storage-files- 前缀定位（D307 文件段承载 spec.json），
    取不到或命中多份即抛 DrillAbort，不回落缺省。"""
    listing = subprocess.run(
        ["kubectl", "get", "configmap", "-n", "kvferry", "-o", "name"],
        capture_output=True,
        text=True,
        check=False,
    )
    if listing.returncode != 0:
        raise DrillAbort(f"读取部署存储口径失败: {listing.stderr.strip()}")
    names = [
        entry.split("/", 1)[1]
        for entry in listing.stdout.split()
        if entry.startswith("configmap/kvferry-cluster-storage-files-")
    ]
    if len(names) != 1:
        raise DrillAbort(
            f"集群段存储文件 ConfigMap 应恰一份，实际 {len(names)}: {names}"
        )
    result = subprocess.run(
        [
            "kubectl",
            "get",
            "configmap",
            names[0],
            "-n",
            "kvferry",
            "-o",
            "jsonpath={.data.spec\\.json}",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0 or not result.stdout.strip():
        raise DrillAbort(f"读取部署存储口径失败: {result.stderr.strip()}")
    spec = json.loads(result.stdout)
    missing = [
        key
        for key in ("block_bytes", "bytes_per_token", "kv_precision", "alignment_pad")
        if key not in spec
    ]
    if missing:
        raise DrillAbort(f"部署存储 spec.json 缺口径键: {missing}")
    return {
        "KVFERRY_KV_SPEC_BLOCK_BYTES": str(spec["block_bytes"]),
        "KVFERRY_KV_SPEC_BYTES_PER_TOKEN": str(spec["bytes_per_token"]),
        "KVFERRY_KV_SPEC_PRECISION": str(spec["kv_precision"]),
        "KVFERRY_KV_SPEC_ALIGNMENT_PAD": str(spec["alignment_pad"]),
    }


def verify_seed_blocks(run_dir: Path, hashes: str) -> tuple[bool, str]:
    """已知答案探针读回比对（M5）：对 seed 块按首块、末块与其余随机抽样经
    drillload verify-read 走 GetBlock 读回，与期望字节逐字节比对，返回比对
    是否一致与探针输出；目标存储节点 IP 按演练节点重新解析（动作重启后
    Pod IP 可能变化）。"""
    node = str(record.read_run_meta(run_dir).get("node") or "")
    storage_ip = pod_ip_on_node("kvferry-storage-local", node)
    if not storage_ip:
        return False, f"节点 {node} 上没有存储 Pod IP"
    result = subprocess.run(
        [
            str(DRILLLOAD_BIN),
            "verify-read",
            "-target",
            f"{storage_ip}:9100",
            "-hash",
            hashes,
            "-sample",
            str(PROBE_SAMPLE_BLOCKS),
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
        env=dict(os.environ, **drillload_env()),
    )
    return result.returncode == 0, (result.stdout + result.stderr).strip()


_LOAD_LOG_HANDLES: list = []
_LOAD_PROCS: list = []
_SENTINEL_PROC: list = []


def start_load(args: list[str], out_path: Path) -> subprocess.Popen:
    log_file = out_path.with_suffix(".log")
    handle = open(log_file, "w", encoding="utf-8")
    _LOAD_LOG_HANDLES.append(handle)
    proc = subprocess.Popen(
        [str(DRILLLOAD_BIN), *args],
        stdout=handle,
        stderr=subprocess.STDOUT,
        env=dict(os.environ, **drillload_env()),
    )
    _LOAD_PROCS.append(proc)
    return proc


def stop_child(proc) -> None:
    """子进程按 pid 清理（M4、pitfalls 23）：terminate → wait 5 秒，超时
    kill 再 wait；不按模式串 pkill。无 terminate 接口的替身对象跳过。"""
    terminate = getattr(proc, "terminate", None)
    if terminate is None:
        return
    try:
        terminate()
    except OSError:
        return
    try:
        proc.wait(timeout=5)
        return
    except (subprocess.TimeoutExpired, OSError):
        pass
    kill = getattr(proc, "kill", None)
    if kill is not None:
        try:
            kill()
        except OSError:
            return
    try:
        proc.wait(timeout=5)
    except (subprocess.TimeoutExpired, OSError):
        pass


def start_sentinel(run_dir: Path) -> subprocess.Popen | None:
    """旁起作废哨兵（M4）：常驻轮询（间隔用哨兵缺省 60s），观测模式
    --no-kill，命中作废条件时以退出码 2 退出，由编排检查点 poll 到后按
    DrillAbort 口径终止整轮。run_pid 指向编排进程，编排退出后哨兵随之退出。
    演练引擎不经宿主暴露 vLLM /metrics，metrics-url 显式置空；引擎日志在
    Pod 内，--engine-log 不传。启动宽限 600s 覆盖演练主线与生命周期彩排
    时长。拉起失败记日志返回 None，不阻断编排。"""
    argv = [
        sys.executable,
        str(SENTINEL_PATH),
        "--run-dir",
        str(run_dir),
        "--run-pid",
        str(os.getpid()),
        "--bench-console",
        str(run_dir / "bench_console.log"),
        "--metrics-url",
        "",
        "--no-kill",
        "--startup-grace-s",
        str(SENTINEL_STARTUP_GRACE_S),
    ]
    try:
        proc = subprocess.Popen(
            argv,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    except OSError as exc:
        log(f"哨兵拉起失败: {exc}")
        return None
    _SENTINEL_PROC.append(proc)
    return proc


def check_sentinel_once(blockers: list[str]) -> None:
    """哨兵检查点（M4）：哨兵命中作废条件退出（退出码 2）按 DrillAbort 终止
    整轮；哨兵自身异常退出（非 0 非 2，含提前退出 0）记 blocker 不终止编排
    （哨兵故障不误杀 run）。哨兵仍在轮询（poll 返回 None）时无事。"""
    if not _SENTINEL_PROC:
        return
    rc = _SENTINEL_PROC[0].poll()
    if rc is None:
        return
    if rc == 2:
        raise DrillAbort("哨兵命中作废条件退出（退出码 2），现场见轮目录 sentinel.log")
    blockers.append(f"哨兵异常退出（退出码 {rc}），本轮继续编排")
    _SENTINEL_PROC.clear()


def cleanup_run_artifacts(forwards: list | None = None) -> None:
    """跑后清理（M8、M4）：终止 port-forward、哨兵与负载子进程（按 pid
    terminate → wait，超时 kill）、关闭负载日志句柄、unlink port-forward 诊
    断日志、删除 /tmp/drillload 构建产物。幂等，供 main 的 finally 与外部终
    止通路共用。"""
    for proc in _SENTINEL_PROC:
        stop_child(proc)
    _SENTINEL_PROC.clear()
    for proc in _LOAD_PROCS:
        stop_child(proc)
    _LOAD_PROCS.clear()
    for proc in forwards or []:
        if proc is not None:
            stop_child(proc)
    for handle in _LOAD_LOG_HANDLES:
        try:
            handle.close()
        except OSError:
            pass
    _LOAD_LOG_HANDLES.clear()
    for port in (PF_GW_PORT, PF_DEC_PORT, PF_ADMIN_PORT):
        Path(f"/tmp/kvferry-pf-{port}.log").unlink(missing_ok=True)
    try:
        DRILLLOAD_BIN.unlink(missing_ok=True)
    except OSError:
        pass


def read_gpu_memory(output: str | None = None, nvidia_smi: str = "nvidia-smi") -> dict:
    """显存读数（M9 资源回比）：nvidia-smi 逐卡 used/total 求和。GPU 不可用
    （命令失败或输出无有效卡值）时 used 与 total 记 0、available 为 False，
    字段无空值。``output`` 传入时直接解析该文本，供单测注入。"""
    if output is None:
        try:
            result = subprocess.run(
                [
                    nvidia_smi,
                    "--query-gpu=memory.used,memory.total",
                    "--format=csv,noheader,nounits",
                ],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            output = result.stdout if result.returncode == 0 else ""
        except (OSError, subprocess.SubprocessError):
            output = ""
    used_mib = 0
    total_mib = 0
    for line in output.splitlines():
        parts = [part.strip() for part in line.split(",")]
        if len(parts) < 2:
            continue
        try:
            used = int(float(parts[0]))
            total = int(float(parts[1]))
        except ValueError:
            continue
        if total > 0:
            used_mib += used
            total_mib += total
    return {"used_mib": used_mib, "total_mib": total_mib, "available": total_mib > 0}


def count_processes(
    patterns: dict[str, str] | None = None, ps_output: str | None = None
) -> dict[str, int]:
    """按组件统计宿主进程数（M9 资源回比）：ps 全量命令行输出逐行包含组件
    匹配串即计一条，覆盖集群节点容器内的引擎与决策进程（宿主进程表可见）。
    ``ps_output`` 传入时直接统计该文本，供单测注入；ps 不可用时各组件记 0。"""
    resolved = process_patterns() if patterns is None else patterns
    if ps_output is None:
        try:
            result = subprocess.run(
                ["ps", "-eo", "args="],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            ps_output = result.stdout if result.returncode == 0 else ""
        except (OSError, subprocess.SubprocessError):
            ps_output = ""
    lines = ps_output.splitlines()
    return {
        component: sum(1 for line in lines if pattern in line)
        for component, pattern in resolved.items()
    }


def take_resource_snapshot(
    gpu_output: str | None = None, ps_output: str | None = None
) -> dict:
    """跑前资源快照（M9）：显存读数与各组件进程数，落 run_meta 的
    resource_baseline 段；字段无空值，采集不到的读数记 0。"""
    gpu = read_gpu_memory(output=gpu_output)
    return {
        "gpu_used_mib": gpu["used_mib"],
        "gpu_total_mib": gpu["total_mib"],
        "gpu_available": gpu["available"],
        "process_counts": count_processes(ps_output=ps_output),
        "taken_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }


def reconciliation_tolerances() -> tuple[int, int]:
    """资源回比容差（M9）：显存 ±512 MiB、组件进程数 ±1，env 显式覆盖。"""
    vram_raw = os.environ.get(ENV_VRAM_TOLERANCE_MIB, "").strip()
    vram = int(vram_raw) if vram_raw.isdigit() else VRAM_TOLERANCE_MIB_DEFAULT
    proc_raw = os.environ.get(ENV_PROC_TOLERANCE, "").strip()
    proc = int(proc_raw) if proc_raw.isdigit() else PROC_TOLERANCE_DEFAULT
    return vram, proc


def compare_resource_snapshots(
    baseline: dict, current: dict, vram_tol_mib: int, proc_tol: int
) -> tuple[bool, list[str]]:
    """资源回比比对（M9）：显存仅在两侧 GPU 读数都可用时比对，可用性翻转或
    偏离超容差即差异；各组件进程数偏离超容差即差异。返回是否全部在容差内与
    差异清单。"""
    diffs: list[str] = []
    base_gpu = bool(baseline.get("gpu_available"))
    cur_gpu = bool(current.get("gpu_available"))
    if base_gpu != cur_gpu:
        diffs.append(f"显存读数可用性翻转: 跑前 {base_gpu} 回比 {cur_gpu}")
    elif base_gpu:
        base_used = int(baseline.get("gpu_used_mib") or 0)
        cur_used = int(current.get("gpu_used_mib") or 0)
        delta = cur_used - base_used
        if abs(delta) > vram_tol_mib:
            diffs.append(
                f"显存 {cur_used} MiB 偏离跑前 {base_used} MiB"
                f" 超容差 {vram_tol_mib} MiB（差 {delta:+d} MiB）"
            )
    base_counts = baseline.get("process_counts") or {}
    cur_counts = current.get("process_counts") or {}
    for component in sorted(set(base_counts) | set(cur_counts)):
        base_n = int(base_counts.get(component) or 0)
        cur_n = int(cur_counts.get(component) or 0)
        delta = cur_n - base_n
        if abs(delta) > proc_tol:
            diffs.append(
                f"组件 {component} 进程数 {cur_n} 偏离跑前 {base_n}"
                f" 超容差 {proc_tol}（差 {delta:+d}）"
            )
    return (not diffs), diffs


def run_lifecycle_rehearsal(
    run_dir: Path, node: str, record_path: Path, component: str, times: int
) -> None:
    """生命周期彩排（M9）：经 drill_run.sh restart-loop 按次数重启目标组件
    （每次等 Pod 回 Ready），随后采集显存与各组件进程数，与跑前
    resource_baseline 比对，超容差即 DrillAbort 终止整轮。restart-loop 动作
    退出码非零时先尽力等待组件回 Ready 恢复现场再终止。"""
    rc = drill_run(["restart-loop", node, component, str(times)], record_path)
    if rc != 0:
        wait_pod_ready(component_label(component))
        raise DrillAbort(f"restart-loop 动作退出码 {rc}")
    baseline = record.read_run_meta(run_dir).get("resource_baseline") or {}
    if not baseline:
        raise DrillAbort("跑前资源快照缺失，无法回比")
    current = take_resource_snapshot()
    vram_tol, proc_tol = reconciliation_tolerances()
    within, diffs = compare_resource_snapshots(baseline, current, vram_tol, proc_tol)
    record.update_run_meta(
        run_dir,
        {
            "resource_reconcile": {
                "within_tolerance": within,
                "diffs": diffs,
                "current": current,
                "vram_tolerance_mib": vram_tol,
                "proc_tolerance": proc_tol,
            }
        },
    )
    if not within:
        raise DrillAbort("资源回比超容差: " + "; ".join(diffs))
    log("资源回比在容差内")


def archive_run_dir(run_dir: Path, argv: list[str]) -> Path:
    """轮目录归档（M8）：跑完移入数据根 archive/<轮目录名>/，同名轮目录加
    序号后缀避让，并在 archive/registry.jsonl 追加一行用途登记（场景与跑法）。"""
    meta = record.read_run_meta(run_dir)
    archive_root = config.data_root() / "archive"
    archive_root.mkdir(parents=True, exist_ok=True)
    target = archive_root / run_dir.name
    serial = 1
    while target.exists():
        target = archive_root / f"{run_dir.name}-{serial}"
        serial += 1
    shutil.move(str(run_dir), str(target))
    record.append_jsonl(
        archive_root / "registry.jsonl",
        {
            "run": target.name,
            "kind": meta.get("kind"),
            "stage": meta.get("stage"),
            "method": meta.get("method"),
            "variant": meta.get("variant"),
            "node": meta.get("node"),
            "command": "drill_bench.py " + " ".join(argv),
            "archived_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        },
    )
    return target


def _terminate_on_sigterm(signum: int, _frame: object) -> None:
    """SIGTERM 转 SystemExit（128 加信号号）：终止信号经 finally 走跑后清理
    与归档，不按默认硬退出；SIGKILL 无处理通路，清理不保证。"""
    raise SystemExit(128 + signum)


def align_upgrade_index(hits: list[dict], event_ts_ms: int) -> int:
    """升级时点对账（D192）：首个 ts_ms 不早于事件时刻的请求序号；事件时刻
    缺失时取 0。"""
    for index, row in enumerate(hits):
        if int(row.get("ts_ms", 0)) >= event_ts_ms:
            return index
    return 0


def judge_and_write(run_dir: Path, hits: list[dict], upgrade_index: int) -> dict:
    """按 D192 参数判定恢复窗口并写回 run_meta：顶层 hit_recovery 与
    metrics.hit_recovery 双落点，前者是 D192 记录口径，后者供 bench collect
    聚合（summary.csv 的 hit_recovery_requests 列）。"""
    verdict = hit_recovery.judge_hit_recovery(hits, upgrade_index)
    record.update_run_meta(
        run_dir,
        {
            "hit_recovery": verdict,
            "metrics": {
                "hit_recovery": {
                    "recovered": verdict["recovered"],
                    "recovered_at_index": verdict["recovered_at_index"],
                    "recovery_requests": verdict["recovery_requests"],
                }
            },
        },
    )
    return verdict


def decision_log_counts(
    start_iso: str, window_ts_ms: int, end_ts_ms: int
) -> dict[str, int]:
    """决策日志失联打点计数（D51）：窗口内 node disconnected、node dead、
    node recovered、node connected 各迁移打点条数。"""
    result = subprocess.run(
        [
            "kubectl",
            "logs",
            "-n",
            NAMESPACE,
            "deploy/kvferry-decision",
            "--since-time",
            start_iso,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    counts = {"disconnected": 0, "dead": 0, "recovered": 0, "connected": 0}
    for line in result.stdout.splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        msg = str(row.get("msg", ""))
        key = msg.replace("node ", "")
        if key not in counts:
            continue
        ts = _iso_to_ms(row.get("time", ""))
        if ts and window_ts_ms <= ts <= end_ts_ms:
            counts[key] += 1
    return counts


def _iso_to_ms(time_str: str) -> int:
    from datetime import datetime

    try:
        moment = datetime.fromisoformat(time_str.replace("Z", "+00:00"))
        return int(moment.timestamp() * 1000)
    except ValueError:
        return 0


def read_action_ts_all(record_path: Path) -> list[int]:
    """全部动作行 ts_ms 按记录顺序（D209）：找不到动作行返回空列表。"""
    if not record_path.is_file():
        return []
    stamps: list[int] = []
    for line in record_path.read_text(encoding="utf-8").splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if row.get("events") == [] and row.get("method"):
            stamps.append(int(row.get("ts_ms", 0)))
    return stamps


def read_action_ts(record_path: Path) -> int:
    """首条动作行 ts_ms（D209）：找不到动作行取 0。"""
    stamps = read_action_ts_all(record_path)
    return stamps[0] if stamps else 0


def read_event_rows(record_path: Path) -> list[dict]:
    if not record_path.is_file():
        return []
    rows = []
    for line in record_path.read_text(encoding="utf-8").splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if row.get("events"):
            rows.append(row)
    return rows


def _count_unreachable(file_lines: list[str], lines: set[int]) -> tuple[int, int]:
    """按行号回读违约事件清单原文并统计传输失败违约（D126）：reason 取
    storage_unreachable 的条数与涉及请求数（request_id 去重）。"""
    events = 0
    request_ids: set[str] = set()
    for line_no in lines:
        if 1 <= line_no <= len(file_lines):
            try:
                payload = json.loads(file_lines[line_no - 1])
            except json.JSONDecodeError:
                continue
            if payload.get("reason") == "storage_unreachable":
                events += 1
                request_ids.add(str(payload.get("request_id") or ""))
    return events, len(request_ids)


def count_transport_violations(record_path: Path) -> dict[str, int]:
    """统计演练记录引用的决策事件行中由传输失败触发的违约读数
    （transport_failure_violations，docs/metrics.md 演练记录计数节口径）：
    按记录里决策事件表行号引用经 kubectl exec 回读原文，reason 取
    storage_unreachable 的条数与涉及请求数分计，随 run_meta.json 落盘。"""
    refs: dict[str, set[int]] = {}
    for row in read_event_rows(record_path):
        for ref in row.get("events", []):
            source = str(ref.get("source") or "")
            if source and source != "gateway":
                refs.setdefault(source, set()).add(int(ref.get("line") or 0))
    events = 0
    requests = 0
    for source, lines in sorted(refs.items()):
        result = subprocess.run(
            [
                "kubectl",
                "exec",
                "-n",
                NAMESPACE,
                "deploy/kvferry-decision",
                "--",
                "cat",
                f"/tmp/{source}",
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
        file_events, file_requests = _count_unreachable(
            result.stdout.splitlines(), lines
        )
        events += file_events
        requests += file_requests
    return {"events": events, "requests": requests}


def run_kill_storage(
    run_dir: Path, node: str, record_path: Path
) -> tuple[dict, list[str]]:
    blockers: list[str] = []
    storage_ip = pod_ip_on_node("kvferry-storage-local", node)
    if not storage_ip:
        raise DrillAbort(f"节点 {node} 上没有存储 Pod IP")
    seed = subprocess.run(
        [
            str(DRILLLOAD_BIN),
            "seed",
            "-target",
            f"{storage_ip}:9100",
            "-n",
            str(SEED_BLOCKS),
            "-node-id",
            node,
        ],
        capture_output=True,
        text=True,
        check=False,
        env=dict(os.environ, **drillload_env()),
    )
    if seed.returncode != 0:
        raise DrillAbort(f"seed 写块失败: {seed.stderr.strip()}")
    hashes = seed.stdout.strip()
    record.update_run_meta(run_dir, {"seed_hashes": hashes})
    hits_path = run_dir / "hits.jsonl"
    load = start_load(
        [
            "load",
            "-mode",
            "lookup",
            "-target",
            f"{storage_ip}:9100",
            "-hash",
            hashes,
            "-out",
            str(hits_path),
            "-interval-ms",
            str(INTERVAL_MS),
            "-duration-s",
            str(FETCH_DURATION_S),
        ],
        run_dir / "lookup_load.log",
    )
    time.sleep(45)
    rc = drill_run(["kill-storage", node], record_path)
    if rc != 0:
        raise DrillAbort(f"kill-storage 动作退出码 {rc}")
    if not wait_pod_ready("kvferry-storage-local"):
        blockers.append("存储 Pod 未在 150s 内回到 Ready")
    load.wait(timeout=FETCH_DURATION_S + 60)
    hits = collect.read_hits(hits_path)
    verdict = judge_segment_and_gate(
        run_dir, hits, align_upgrade_index(hits, read_action_ts(record_path))
    )
    return verdict, blockers


def run_kill_replica(
    run_dir: Path, node: str, record_path: Path
) -> tuple[dict, list[str]]:
    blockers: list[str] = []
    hits_path = run_dir / "hits.jsonl"
    load = start_load(
        # 网关负载路径取 /v1/models：网关自身 /health 不走转发（D23），测不到
        # 副本摘除语义；vLLM 的 /v1/models GET 200，mock 副本任意路径 200
        # （D196），两形态都经网关转发到副本。
        [
            "load",
            "-mode",
            "gateway",
            "-target",
            "http://127.0.0.1:19000/v1/models",
            "-out",
            str(hits_path),
            "-interval-ms",
            str(INTERVAL_MS),
            "-duration-s",
            "150",
            "-session",
            f"drill-{int(time.time())}",
        ],
        run_dir / "gateway_load.log",
    )
    time.sleep(45)
    rc = drill_run(["kill-replica", node], record_path)
    if rc != 0:
        raise DrillAbort(f"kill-replica 动作退出码 {rc}")
    # 副本恢复等待按部署形态取 StatefulSet 名，期望 Ready 数取 sts 的
    # spec.replicas，不硬编码副本数。
    sts = replica_component()
    want = subprocess.run(
        [
            "kubectl",
            "get",
            "sts",
            "-n",
            NAMESPACE,
            sts,
            "-o",
            "jsonpath={.spec.replicas}",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    expected = want.stdout.strip() or "1"
    deadline = time.time() + 150
    while time.time() < deadline:
        result = subprocess.run(
            [
                "kubectl",
                "get",
                "sts",
                "-n",
                NAMESPACE,
                sts,
                "-o",
                "jsonpath={.status.readyReplicas}",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.stdout.strip() == expected:
            break
        time.sleep(3)
    load.wait(timeout=REPLICA_DURATION_S + 90)
    # 判定先按负载原始读数出：改路修正要等 collect 把 reroute 事件转写进
    # 演练记录后统一执行（apply_reroute_corrections），修正后重算判定。
    hits = collect.read_hits(hits_path)
    verdict = judge_segment_and_gate(
        run_dir, hits, align_upgrade_index(hits, read_action_ts(record_path))
    )
    return verdict, blockers


def apply_reroute_corrections(run_dir: Path, record_path: Path) -> int:
    """改路请求命中读数修正（事件对齐口径）：collect 把 reroute 事件转写进
    演练记录后，按 reroute 事件的 request_id 把对应负载请求的 cached_tokens
    置零（前缀不在改路后的副本上），返回修正条数；修正后由调用方重算恢复
    窗口判定。"""
    reroute_ids = {
        str(ref["event"].get("request_id") or "")
        for row in read_event_rows(record_path)
        for ref in row.get("events", [])
        if ref.get("source") == "gateway" and ref["event"].get("action") == "reroute"
    }
    reroute_ids.discard("")
    if not reroute_ids:
        return 0
    hits_path = run_dir / "hits.jsonl"
    hits = collect.read_hits(hits_path)
    corrected = 0
    for row in hits:
        if row.get("request_id") in reroute_ids and row.get("cached_tokens"):
            row["cached_tokens"] = 0
            corrected += 1
    hits_path.write_text(
        "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in hits),
        encoding="utf-8",
    )
    return corrected


def run_fetch_segment(
    run_dir: Path,
    node: str,
    remote_bin: str,
    remote_hits: str,
    decision_addr: str,
    probe_target: str,
    duration_s: int,
    dial_ms: int,
) -> None:
    """跑一段 fetch 负载并等待结束：读数以追加模式写节点内同一文件，分段
    会话各自独立执行，避免长时后台 exec 会话。"""
    result = subprocess.run(
        [
            "docker",
            "exec",
            node,
            remote_bin,
            "load",
            "-mode",
            "fetch",
            "-target",
            decision_addr,
            "-probe-target",
            probe_target,
            "-hash",
            "drill-cut",
            "-out",
            remote_hits,
            "-interval-ms",
            str(INTERVAL_MS),
            "-duration-s",
            str(duration_s),
            "-dial-timeout-ms",
            str(dial_ms),
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=duration_s + 90,
    )
    if result.returncode != 0:
        log(
            f"fetch 段退出码 {result.returncode}: {(result.stdout + result.stderr).strip()[:200]}"
        )


def fetch_remote_hits(node: str, remote_hits: str) -> list[dict]:
    """回读节点内演练读数文件（逐段命中断言用，不落盘）：逐行 JSON，非法行
    跳过。"""
    result = subprocess.run(
        ["docker", "exec", node, "cat", remote_hits],
        capture_output=True,
        text=True,
        check=False,
    )
    rows: list[dict] = []
    for line in result.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return rows


def run_cut_data_plane(
    run_dir: Path, node: str, record_path: Path
) -> tuple[dict, list[str]]:
    blockers: list[str] = []
    node_storage_ip = pod_ip_on_node("kvferry-storage-local", node)
    # 断数据面探针打远端存储入口：远端角色两个 Pod 两个 IP，取首个即可，
    # 本地角色的目标节点 IP 不在该列表内，过滤保留以防同机重复。
    storage_ips = [
        ip for ip in pod_ips("kvferry-storage-remote") if ip != node_storage_ip
    ]
    if not storage_ips:
        raise DrillAbort("未找到目标存储 Pod IP")
    probe_target = f"{storage_ips[0]}:9100"
    decision_addr = f"{cluster_ip('kvferry-decision')}:9200"
    remote_hits = "/tmp/drill-fetch-hits.jsonl"
    # 节点容器 /tmp 挂载 noexec，二进制落 /usr/local/bin；读数文件留在 /tmp。
    remote_bin = "/usr/local/bin/drillload"
    with open(DRILLLOAD_BIN, "rb") as payload:
        subprocess.run(
            [
                "docker",
                "exec",
                "-i",
                node,
                "sh",
                "-c",
                f"cat > {remote_bin} && chmod +x {remote_bin}",
            ],
            stdin=payload,
            capture_output=True,
            check=True,
        )
    subprocess.run(
        ["docker", "exec", node, "rm", "-f", remote_hits],
        capture_output=True,
        check=False,
    )
    # 三段时间线：基线段（数据面连通）、断窗段（规则生效、探测全失败）、
    # 恢复段（resume 后连通），读数追加进同一文件形成连续命中率序列；
    # 每段结束做命中断言（M3），断言不达即终止整轮，后续段不执行。
    run_fetch_segment(
        run_dir,
        node,
        remote_bin,
        remote_hits,
        decision_addr,
        probe_target,
        CUT_BASELINE_S,
        400,
    )
    baseline_hits = fetch_remote_hits(node, remote_hits)
    baseline_rate = assert_baseline_ready(baseline_hits)
    rc = drill_run(["cut-data-plane", node], record_path)
    if rc != 0:
        raise DrillAbort(f"cut-data-plane 动作退出码 {rc}")
    run_fetch_segment(
        run_dir,
        node,
        remote_bin,
        remote_hits,
        decision_addr,
        probe_target,
        CUT_SEGMENT_S,
        400,
    )
    window_hits = fetch_remote_hits(node, remote_hits)
    try:
        assert_segment_cut_effective(
            window_hits,
            len(baseline_hits),
            len(window_hits),
            baseline_rate,
            "断窗段",
        )
    except DrillAbort:
        # 断窗段断言失败时规则仍在，先尽力恢复数据面现场再终止。
        drill_run(["resume-data-plane", node], record_path)
        raise
    rc = drill_run(["resume-data-plane", node], record_path)
    if rc != 0:
        raise DrillAbort(f"resume-data-plane 动作退出码 {rc}")
    run_fetch_segment(
        run_dir,
        node,
        remote_bin,
        remote_hits,
        decision_addr,
        probe_target,
        RECOVER_SEGMENT_S,
        400,
    )
    with open(run_dir / "hits.jsonl", "wb") as sink:
        subprocess.run(
            ["docker", "exec", node, "cat", remote_hits],
            stdout=sink,
            capture_output=False,
            check=True,
        )
    subprocess.run(
        ["docker", "exec", node, "rm", "-f", remote_bin, remote_hits],
        capture_output=True,
        check=False,
    )
    hits = collect.read_hits(run_dir / "hits.jsonl")
    verdict = judge_segment_and_gate(
        run_dir, hits, align_upgrade_index(hits, read_action_ts(record_path))
    )
    return verdict, blockers


def wait_decision_healthy(timeout_s: int = 90) -> None:
    """heartbeat 轮前置（D87）：决策 /healthz 必须就绪（重建窗口关闭且无失联
    节点）。前一轮演练的失联滞回未消时 healthz 返回 503，heartbeat 基线段必然
    不达；轮询到 200 为止，超时即终止整轮并列出前置原因。"""
    deadline = time.time() + timeout_s
    url = f"http://127.0.0.1:{PF_ADMIN_PORT}/healthz"
    while True:
        try:
            with urllib.request.urlopen(url, timeout=5) as resp:
                if resp.status == 200:
                    return
        except (OSError, urllib.error.URLError):
            pass
        if time.time() >= deadline:
            raise DrillAbort(
                f"heartbeat 前置不满足: 决策 /healthz 在 {timeout_s}s 内未就绪"
                "（D87：存在失联节点），上一轮演练的失联滞回未消或节点真实失联"
            )
        time.sleep(3)


def run_cut_heartbeat(
    run_dir: Path, node: str, record_path: Path, start_iso: str
) -> tuple[dict, list[str]]:
    blockers: list[str] = []
    wait_decision_healthy()

    hits_path = run_dir / "hits.jsonl"
    dec_path = run_dir / "decision_hits.jsonl"
    healthz_load = start_load(
        [
            "load",
            "-mode",
            "healthz",
            "-target",
            f"http://127.0.0.1:{PF_ADMIN_PORT}/healthz",
            "-out",
            str(hits_path),
            "-interval-ms",
            str(INTERVAL_MS),
            "-duration-s",
            str(HEARTBEAT_DURATION_S),
        ],
        run_dir / "healthz_load.log",
    )
    decision_load = start_load(
        [
            "load",
            "-mode",
            "decision",
            "-target",
            f"127.0.0.1:{PF_DEC_PORT}",
            "-hash",
            "drill-cut",
            "-out",
            str(dec_path),
            "-interval-ms",
            "1000",
            "-duration-s",
            str(HEARTBEAT_DURATION_S),
        ],
        run_dir / "decision_load.log",
    )
    time.sleep(45)
    rc = drill_run(["cut-data-plane", node, "--heartbeat"], record_path)
    if rc != 0:
        raise DrillAbort(f"cut-data-plane --heartbeat 动作退出码 {rc}")
    time.sleep(55)
    rc = drill_run(["resume-data-plane", node], record_path)
    if rc != 0:
        raise DrillAbort(f"resume-data-plane 动作退出码 {rc}")
    healthz_load.wait(timeout=HEARTBEAT_DURATION_S + 60)
    decision_load.wait(timeout=HEARTBEAT_DURATION_S + 60)
    hits = collect.read_hits(hits_path)
    action_ts = read_action_ts_all(record_path)
    cut_ts = action_ts[0] if action_ts else 0
    cut_index = align_upgrade_index(hits, cut_ts)
    resume_index = align_upgrade_index(hits, action_ts[-1]) if len(action_ts) > 1 else 0
    # 断窗生效判定一（D228）：healthz 读数按 cut 与 resume 两动作时刻切段，
    # 基线取 cut 前段，断窗段命中率跌破基线阈值才判故障生效；healthz 读数
    # 行自带 n_input 与 cached_tokens（成功满命中、失败置零），按 token 加权
    # 口径与数据面路径同一断言写点。基线与断窗断言任一不达即终止整轮，此时
    # cut 动作已执行、心跳规则仍在，先尽力恢复现场。
    try:
        baseline_rate = assert_baseline_ready(hits[:cut_index])
        assert_segment_cut_effective(
            hits, cut_index, resume_index, baseline_rate, "断窗段"
        )
    except DrillAbort:
        drill_run(["resume-data-plane", node], record_path)
        raise
    verdict = judge_segment_and_gate(run_dir, hits, cut_index)
    window_end = int(time.time() * 1000)
    counts = decision_log_counts(start_iso, cut_ts, window_end)
    record.update_run_meta(run_dir, {"decision_log_counts": counts})
    # 断窗生效判定二（D228）：cut 生效则决策日志必有 node disconnected 打点，
    # 计数为零说明故障生效但决策无感，场景不通过，终止整轮。
    if counts["disconnected"] < 1:
        raise DrillAbort(
            f"决策日志无失联打点: disconnected 计数 {counts['disconnected']}，"
            f"故障未生效"
        )
    return verdict, blockers


def main(argv: list[str] | None = None) -> int:
    global _CONSOLE_PATH
    parser = argparse.ArgumentParser(
        prog="drill_bench.py", description="三类故障演练编排"
    )
    parser.add_argument(
        "method", choices=["kill-storage", "kill-replica", "cut-data-plane"]
    )
    parser.add_argument("node", help="目标集群节点名")
    parser.add_argument(
        "--heartbeat", action="store_true", help="cut-data-plane 的心跳断法变体"
    )
    parser.add_argument(
        "--stage",
        default=config.DEFAULT_RECHECK_STAGE,
        choices=(config.RECHECK_STAGE_SMOKE, config.RECHECK_STAGE_PROD),
        help="演练产物分根（M2）：smoke/prod 各落各根，缺省 prod",
    )
    parser.add_argument(
        "--lifecycle-rehearsal",
        action="store_true",
        help="生命周期彩排（M9）：跑前采资源快照，主线完成后按次数重启目标组件并回比资源回落，超容差即终止",
    )
    parser.add_argument(
        "--rehearsal-component",
        default="replica",
        choices=tuple(REHEARSAL_COMPONENT_LABELS),
        help="彩排重启的组件短名，缺省 replica",
    )
    parser.add_argument(
        "--rehearsal-times",
        type=int,
        default=3,
        help="彩排重启次数，缺省 3",
    )
    args = parser.parse_args(argv)
    if args.lifecycle_rehearsal and args.rehearsal_times < 1:
        parser.error("--rehearsal-times 需为正整数")
    effective_argv = list(argv) if argv is not None else sys.argv[1:]
    signal.signal(signal.SIGTERM, _terminate_on_sigterm)

    run_dir: Path | None = None
    forwards: list = []
    try:
        ensure_drillload()
        variant = "-heartbeat" if args.heartbeat else ""
        run_dir = build_run_dir(args.stage, args.method, variant, args.node)
        _CONSOLE_PATH = run_dir / "bench_console.log"
        record_path = run_dir / "drill_record.jsonl"
        record_path.touch()
        record.write_run_meta(
            run_dir,
            {
                "kind": "drill",
                "method": args.method,
                "variant": "heartbeat" if args.heartbeat else "data-plane",
                "stage": args.stage,
                "node": args.node,
                "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "hit_recovery_params": config.hit_recovery_params(),
            },
        )
        if args.lifecycle_rehearsal:
            # 跑前资源快照（M9）：起跑负载前采集，写 run_meta 的
            # resource_baseline 段，供重启循环后的资源回比。
            record.update_run_meta(
                run_dir, {"resource_baseline": take_resource_snapshot()}
            )
            log("跑前资源快照已写 run_meta 的 resource_baseline 段")
        start_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

        forwards = [
            ensure_port_forward(PF_GW_PORT, "svc/kvferry-gateway", 9000),
            ensure_port_forward(PF_DEC_PORT, "svc/kvferry-decision", 9200),
            ensure_port_forward(PF_ADMIN_PORT, "deploy/kvferry-decision", 9201),
        ]
        # 作废哨兵旁起（M4）：起跑负载前常驻轮询，观测模式，命中退出码 2
        # 由编排检查点接手。
        start_sentinel(run_dir)
        try:
            try:
                if args.method == "kill-storage":
                    verdict, blockers = run_kill_storage(
                        run_dir, args.node, record_path
                    )
                elif args.method == "kill-replica":
                    verdict, blockers = run_kill_replica(
                        run_dir, args.node, record_path
                    )
                else:
                    verdict, blockers = (
                        run_cut_heartbeat(run_dir, args.node, record_path, start_iso)
                        if args.heartbeat
                        else run_cut_data_plane(run_dir, args.node, record_path)
                    )
            except DrillAbort as exc:
                # 当段即停（M3）：动作失败或命中断言不达，不继续后续编排与
                # 采集，写 blockers 非零退出。
                return fail(run_dir, str(exc))
            except Exception as exc:  # noqa: BLE001
                return fail(run_dir, f"{type(exc).__name__}: {exc}")

            # 哨兵检查点（M4）：主线结束即查哨兵退出码，命中作废条件不再采集。
            check_sentinel_once(blockers)

            # 采集与对账仍在转发进程存活期内：port-forward 覆盖场景、采集与对账
            # 全程，收尾统一终止。
            ok, output = drill_collect(record_path, verify=False)
            if not ok:
                blockers.append(f"collect 失败: {output}")
            else:
                log(f"collect: {output}")
            ok, output = drill_collect(record_path, verify=True)
            reconciliation = {"verify_ok": ok, "detail": output}
            record.update_run_meta(run_dir, {"reconciliation": reconciliation})
            log(f"对账: {output}")
            if not ok:
                blockers.append(f"对账不一致: {output}")
            seed_hashes = str(record.read_run_meta(run_dir).get("seed_hashes") or "")
            if seed_hashes:
                probe_ok, probe_output = verify_seed_blocks(run_dir, seed_hashes)
                record.update_run_meta(
                    run_dir,
                    {"probe_verification": {"ok": probe_ok, "detail": probe_output}},
                )
                log(f"探针读回比对: {probe_output}")
                if not probe_ok:
                    blockers.append(f"探针读回比对失败: {probe_output}")
            violations = count_transport_violations(record_path)
            record.update_run_meta(
                run_dir, {"transport_failure_violations": violations}
            )
            log(f"传输失败违约: {violations}")
            if args.method == "kill-replica":
                corrected = apply_reroute_corrections(run_dir, record_path)
                record.update_run_meta(run_dir, {"reroute_corrected": corrected})
                log(f"改路修正: {corrected} 条请求读数置零")
                hits = collect.read_hits(run_dir / "hits.jsonl")
                # 改路修正置零后的重判不计命中失败口径（equation=False），
                # 恢复判定门照过。
                verdict = judge_segment_and_gate(
                    run_dir,
                    hits,
                    align_upgrade_index(hits, read_action_ts(record_path)),
                    equation=False,
                )

            record.update_run_meta(
                run_dir,
                {"finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())},
            )
            if blockers:
                record.update_run_meta(run_dir, {"blockers": blockers})
                return 1
            # 生命周期彩排（M9）：blockers 收口后、验收前重启目标组件并回比
            # 资源回落，超容差即终止整轮（不再跑产物验收）；回比在归档前。
            if args.lifecycle_rehearsal:
                run_lifecycle_rehearsal(
                    run_dir,
                    args.node,
                    record_path,
                    args.rehearsal_component,
                    args.rehearsal_times,
                )
            # 哨兵检查点（M4）：彩排后、验收前再查哨兵退出码。
            check_sentinel_once(blockers)
            # 产物验收（M7）：verify 通路收尾自动跑，结论落 run_meta 的
            # acceptance 段，验收不通过写 blockers 整轮非零退出。
            acceptance = accept_drill_run.accept_run(run_dir)
            record.update_run_meta(run_dir, {"acceptance": acceptance})
            if acceptance["ok"]:
                log(
                    f"验收: 通过（总请求数 {acceptance['total_requests']}，"
                    f"命中 {acceptance['hit']}，失败 {acceptance['fail']}）"
                )
            else:
                for problem in acceptance["problems"]:
                    log(f"验收不通过: {problem}")
                record.update_run_meta(run_dir, {"blockers": acceptance["problems"]})
                return 1
            summary = _summarize(verdict, run_dir)
            log(summary)
            return 0
        except DrillAbort as exc:
            return fail(run_dir, str(exc))
    finally:
        # 跑后清理与归档（M8）：SIGTERM 经 handler 转 SystemExit 也走本通路；
        # 归档失败只记日志，不掩盖原返回值。
        cleanup_run_artifacts(forwards)
        _CONSOLE_PATH = None
        if run_dir is not None:
            try:
                archived = archive_run_dir(run_dir, effective_argv)
                log(f"轮目录已归档: {archived}")
            except Exception as exc:  # noqa: BLE001
                log(f"归档失败: {type(exc).__name__}: {exc}")


def _summarize(verdict: dict, run_dir: Path) -> str:
    meta = record.read_run_meta(run_dir)
    hits = collect.read_hits(run_dir / "hits.jsonl")
    window_rates = [
        f"{w['hit_rate']:.3f}" if w.get("hit_rate") is not None else "null"
        for w in verdict.get("windows", [])
    ]
    return (
        f"轮目录 {run_dir}\n"
        f"请求数 {len(hits)}，恢复判定 recovered={verdict['recovered']}"
        f"，恢复请求数 {verdict['recovery_requests']}\n"
        f"窗口命中率 {','.join(window_rates)}\n"
        f"对账 {meta.get('reconciliation', {}).get('detail', '')[:200]}"
    )


if __name__ == "__main__":
    sys.exit(main())
