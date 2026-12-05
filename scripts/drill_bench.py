#!/usr/bin/env python3
"""三类故障演练编排（docs/12.4 演练里程碑）。

对每类演练完成一条完整链路：环境就绪检查、建演练轮目录（仓库外数据根
drills/ 下）、写 KVFERRY_DRILL_RECORD_PATH、拉起演练负载（scripts/drillload
编译产物）、按时间线执行 drill_run.sh 动作、采集网关与决策事件进演练记录
（D209、D201）、逐条对账（R126）、按 D192 恢复窗口参数判定命中率回落与恢复，
经 bench 的 record.update_run_meta 把判定写回当轮 run_meta.json。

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

退出码：0 演练完成且判定与对账成立，1 演练或对账失败（摘要与证据写
run_meta.json 的 blockers），2 参数非法。
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
BENCH_DIR = SCRIPTS_DIR.parent / "bench"
sys.path.insert(0, str(BENCH_DIR))

import config  # noqa: E402  bench/config.py（D192 参数与数据根）
import hit_recovery  # noqa: E402  bench/hit_recovery.py（D192 判定）
import record  # noqa: E402  bench/record.py（run_meta 写回）

DRILLLOAD_BIN = Path("/tmp/drillload")
DRILLLOAD_SRC = SCRIPTS_DIR / "drillload"
NAMESPACE = "kvferry"
PF_GW_PORT, PF_DEC_PORT, PF_ADMIN_PORT = 19000, 19200, 19201
FETCH_DURATION_S = 160
HEARTBEAT_DURATION_S = 180
REPLICA_DURATION_S = 150
INTERVAL_MS = 200
SEED_BLOCKS = 8


def log(message: str) -> None:
    print(f"drill_bench: {message}", flush=True)


def fail(run_dir: Path, message: str) -> int:
    """失败收尾：摘要写 run_meta 的 blockers，返回 1（如实 BLOCKED 口径）。"""
    record.update_run_meta(run_dir, {"blockers": [message]})
    log(f"演练失败: {message}")
    return 1


def ensure_drillload() -> None:
    if DRILLLOAD_BIN.is_file():
        return
    env = dict(os.environ, CGO_ENABLED="0", GOWORK="0")
    subprocess.run(
        ["go", "build", "-o", str(DRILLLOAD_BIN), "."],
        cwd=DRILLLOAD_SRC, check=True, capture_output=True, env=env,
    )


def ensure_port_forward(local_port: int, target: str, remote_port: int) -> subprocess.Popen | None:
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
        ["kubectl", "port-forward", "-n", NAMESPACE, target,
         f"{local_port}:{remote_port}"],
        stdout=err_file, stderr=subprocess.STDOUT,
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
        capture_output=True, text=True, check=True,
    )
    items = json.loads(result.stdout).get("items", [])
    return [item["status"].get("podIP", "") for item in items if item["status"].get("podIP")]


def pod_ip_on_node(label: str, node: str) -> str:
    result = subprocess.run(
        ["kubectl", "get", "pods", "-n", NAMESPACE, "-l", f"app={label}",
         "--field-selector", f"spec.nodeName={node}", "-o", "json"],
        capture_output=True, text=True, check=True,
    )
    items = json.loads(result.stdout).get("items", [])
    return next((item["status"].get("podIP", "") for item in items), "")


def cluster_ip(service: str) -> str:
    result = subprocess.run(
        ["kubectl", "get", "svc", "-n", NAMESPACE, service,
         "-o", "jsonpath={.spec.clusterIP}"],
        capture_output=True, text=True, check=True,
    )
    return result.stdout.strip()


def wait_pod_ready(app: str, timeout_s: int = 150) -> bool:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        result = subprocess.run(
            ["kubectl", "wait", "--for=condition=Ready", "pods", "-n", NAMESPACE,
             "-l", f"app={app}", "--timeout=10s"],
            capture_output=True, text=True, check=False,
        )
        if result.returncode == 0:
            return True
        time.sleep(3)
    return False


def drill_run(args: list[str], record_path: Path) -> int:
    env = dict(os.environ, KVFERRY_DRILL_RECORD_PATH=str(record_path))
    result = subprocess.run(
        ["bash", str(SCRIPTS_DIR / "drill_run.sh"), *args],
        capture_output=True, text=True, env=env, check=False,
    )
    if result.returncode != 0:
        log(f"drill_run {' '.join(args)} 退出码 {result.returncode}: {result.stderr.strip()}")
    return result.returncode


def drill_collect(record_path: Path, verify: bool) -> tuple[bool, str]:
    env = dict(os.environ, KVFERRY_DRILL_RECORD_PATH=str(record_path))
    args = [str(SCRIPTS_DIR / "drill_collect.py")]
    if verify:
        args.append("--verify")
    result = subprocess.run(
        [sys.executable, *args], capture_output=True, text=True, env=env, check=False,
    )
    output = (result.stdout + result.stderr).strip()
    return result.returncode == 0, output


def start_load(args: list[str], out_path: Path) -> subprocess.Popen:
    log_file = out_path.with_suffix(".log")
    handle = open(log_file, "w", encoding="utf-8")
    return subprocess.Popen(
        [str(DRILLLOAD_BIN), *args], stdout=handle, stderr=subprocess.STDOUT,
    )


def read_hits(path: Path) -> list[dict]:
    if not path.is_file():
        return []
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line:
            rows.append(json.loads(line))
    return rows


def align_upgrade_index(hits: list[dict], event_ts_ms: int) -> int:
    """升级时点对账（D192）：首个 ts_ms 不早于事件时刻的请求序号；事件时刻
    缺失时取 0。"""
    for index, row in enumerate(hits):
        if int(row.get("ts_ms", 0)) >= event_ts_ms:
            return index
    return 0


def judge_and_write(
    run_dir: Path, hits: list[dict], upgrade_index: int
) -> dict:
    """按 D192 参数判定恢复窗口并写回 run_meta：顶层 hit_recovery 与
    metrics.hit_recovery 双落点，前者是 D192 记录口径，后者供 bench collect
    聚合（summary.csv 的 hit_recovery_requests 列）。"""
    verdict = hit_recovery.judge_hit_recovery(hits, upgrade_index)
    record.update_run_meta(
        run_dir,
        {
            "hit_recovery": verdict,
            "metrics": {"hit_recovery": {
                "recovered": verdict["recovered"],
                "recovered_at_index": verdict["recovered_at_index"],
                "recovery_requests": verdict["recovery_requests"],
            }},
        },
    )
    return verdict


def decision_log_counts(start_iso: str, window_ts_ms: int, end_ts_ms: int) -> dict[str, int]:
    """决策日志失联打点计数（D51）：窗口内 node disconnected、node dead、
    node recovered、node connected 各迁移打点条数。"""
    result = subprocess.run(
        ["kubectl", "logs", "-n", NAMESPACE, "deploy/kvferry-decision",
         "--since-time", start_iso],
        capture_output=True, text=True, check=False,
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


def read_action_ts(record_path: Path) -> int:
    """首条动作行 ts_ms（D209）：找不到动作行取 0。"""
    if not record_path.is_file():
        return 0
    for line in record_path.read_text(encoding="utf-8").splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if row.get("events") == [] and row.get("method"):
            return int(row.get("ts_ms", 0))
    return 0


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
            ["kubectl", "exec", "-n", NAMESPACE, "deploy/kvferry-decision",
             "--", "cat", f"/tmp/{source}"],
            capture_output=True, text=True, check=False, timeout=60,
        )
        file_events, file_requests = _count_unreachable(
            result.stdout.splitlines(), lines
        )
        events += file_events
        requests += file_requests
    return {"events": events, "requests": requests}



def run_kill_storage(run_dir: Path, node: str, record_path: Path) -> tuple[dict, list[str]]:
    blockers: list[str] = []
    storage_ip = pod_ip_on_node("kvferry-storage", node)
    if not storage_ip:
        return {}, [f"节点 {node} 上没有存储 Pod IP"]
    seed = subprocess.run(
        [str(DRILLLOAD_BIN), "seed", "-target", f"{storage_ip}:9100",
         "-n", str(SEED_BLOCKS), "-node-id", node],
        capture_output=True, text=True, check=False,
    )
    if seed.returncode != 0:
        return {}, [f"seed 写块失败: {seed.stderr.strip()}"]
    hashes = seed.stdout.strip()
    hits_path = run_dir / "hits.jsonl"
    load = start_load(
        ["load", "-mode", "lookup", "-target", f"{storage_ip}:9100",
         "-hash", hashes, "-out", str(hits_path),
         "-interval-ms", str(INTERVAL_MS), "-duration-s", str(FETCH_DURATION_S)],
        run_dir / "lookup_load.log",
    )
    time.sleep(45)
    rc = drill_run(["kill-storage", node], record_path)
    if rc != 0:
        blockers.append(f"kill-storage 动作退出码 {rc}")
    if not wait_pod_ready("kvferry-storage"):
        blockers.append("存储 Pod 未在 150s 内回到 Ready")
    load.wait(timeout=FETCH_DURATION_S + 60)
    hits = read_hits(hits_path)
    verdict = judge_and_write(
        run_dir, hits, align_upgrade_index(hits, read_action_ts(record_path))
    )
    return verdict, blockers


def run_kill_replica(run_dir: Path, node: str, record_path: Path) -> tuple[dict, list[str]]:
    blockers: list[str] = []
    hits_path = run_dir / "hits.jsonl"
    load = start_load(
        ["load", "-mode", "gateway", "-target", "http://127.0.0.1:19000/",
         "-out", str(hits_path), "-interval-ms", str(INTERVAL_MS),
         "-duration-s", "150", "-session", f"drill-{int(time.time())}"],
        run_dir / "gateway_load.log",
    )
    time.sleep(45)
    rc = drill_run(["kill-replica", node], record_path)
    if rc != 0:
        blockers.append(f"kill-replica 动作退出码 {rc}")
    deadline = time.time() + 150
    while time.time() < deadline:
        result = subprocess.run(
            ["kubectl", "get", "sts", "-n", NAMESPACE, "kvferry-replica-mock",
             "-o", "jsonpath={.status.readyReplicas}"],
            capture_output=True, text=True, check=False,
        )
        if result.stdout.strip() == "2":
            break
        time.sleep(3)
    load.wait(timeout=REPLICA_DURATION_S + 90)
    # 判定先按负载原始读数出：改路修正要等 collect 把 reroute 事件转写进
    # 演练记录后统一执行（apply_reroute_corrections），修正后重算判定。
    hits = read_hits(hits_path)
    verdict = judge_and_write(run_dir, hits, align_upgrade_index(hits, read_action_ts(record_path)))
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
    hits = read_hits(hits_path)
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
    run_dir: Path, node: str, remote_bin: str, remote_hits: str,
    decision_addr: str, probe_target: str, duration_s: int, dial_ms: int,
) -> None:
    """跑一段 fetch 负载并等待结束：读数以追加模式写节点内同一文件，分段
    会话各自独立执行，避免长时后台 exec 会话。"""
    result = subprocess.run(
        ["docker", "exec", node, remote_bin, "load", "-mode", "fetch",
         "-target", decision_addr, "-probe-target", probe_target,
         "-hash", "drill-cut", "-out", remote_hits,
         "-interval-ms", str(INTERVAL_MS), "-duration-s", str(duration_s),
         "-dial-timeout-ms", str(dial_ms)],
        capture_output=True, text=True, check=False, timeout=duration_s + 90,
    )
    if result.returncode != 0:
        log(f"fetch 段退出码 {result.returncode}: {(result.stdout + result.stderr).strip()[:200]}")


def run_cut_data_plane(run_dir: Path, node: str, record_path: Path) -> tuple[dict, list[str]]:
    blockers: list[str] = []
    node_storage_ip = pod_ip_on_node("kvferry-storage", node)
    storage_ips = [ip for ip in pod_ips("kvferry-storage") if ip != node_storage_ip]
    if not storage_ips:
        return {}, ["未找到目标存储 Pod IP"]
    probe_target = f"{storage_ips[0]}:9100"
    decision_addr = f"{cluster_ip('kvferry-decision')}:9200"
    remote_hits = "/tmp/drill-fetch-hits.jsonl"
    # 节点容器 /tmp 挂载 noexec，二进制落 /usr/local/bin；读数文件留在 /tmp。
    remote_bin = "/usr/local/bin/drillload"
    with open(DRILLLOAD_BIN, "rb") as payload:
        subprocess.run(
            ["docker", "exec", "-i", node, "sh", "-c",
             f"cat > {remote_bin} && chmod +x {remote_bin}"],
            stdin=payload, capture_output=True, check=True,
        )
    subprocess.run(
        ["docker", "exec", node, "rm", "-f", remote_hits],
        capture_output=True, check=False,
    )
    # 三段时间线：基线段（数据面连通）、断窗段（规则生效、探测全失败）、
    # 恢复段（resume 后连通），读数追加进同一文件形成连续命中率序列。
    run_fetch_segment(run_dir, node, remote_bin, remote_hits,
                      decision_addr, probe_target, 40, 400)
    rc = drill_run(["cut-data-plane", node], record_path)
    if rc != 0:
        blockers.append(f"cut-data-plane 动作退出码 {rc}")
    run_fetch_segment(run_dir, node, remote_bin, remote_hits,
                      decision_addr, probe_target, 60, 400)
    rc = drill_run(["resume-data-plane", node], record_path)
    if rc != 0:
        blockers.append(f"resume-data-plane 动作退出码 {rc}")
    run_fetch_segment(run_dir, node, remote_bin, remote_hits,
                      decision_addr, probe_target, 40, 400)
    with open(run_dir / "hits.jsonl", "wb") as sink:
        subprocess.run(
            ["docker", "exec", node, "cat", remote_hits],
            stdout=sink, capture_output=False, check=True,
        )
    subprocess.run(
        ["docker", "exec", node, "rm", "-f", remote_bin, remote_hits],
        capture_output=True, check=False,
    )
    hits = read_hits(run_dir / "hits.jsonl")
    verdict = judge_and_write(run_dir, hits, align_upgrade_index(hits, read_action_ts(record_path)))
    return verdict, blockers


def run_cut_heartbeat(run_dir: Path, node: str, record_path: Path, start_iso: str) -> tuple[dict, list[str]]:
    blockers: list[str] = []

    hits_path = run_dir / "hits.jsonl"
    dec_path = run_dir / "decision_hits.jsonl"
    healthz_load = start_load(
        ["load", "-mode", "healthz", "-target",
         f"http://127.0.0.1:{PF_ADMIN_PORT}/healthz", "-out", str(hits_path),
         "-interval-ms", str(INTERVAL_MS), "-duration-s", str(HEARTBEAT_DURATION_S)],
        run_dir / "healthz_load.log",
    )
    decision_load = start_load(
        ["load", "-mode", "decision", "-target", f"127.0.0.1:{PF_DEC_PORT}",
         "-hash", "drill-cut", "-out", str(dec_path),
         "-interval-ms", "1000", "-duration-s", str(HEARTBEAT_DURATION_S)],
        run_dir / "decision_load.log",
    )
    time.sleep(45)
    rc = drill_run(["cut-data-plane", node, "--heartbeat"], record_path)
    if rc != 0:
        blockers.append(f"cut-data-plane --heartbeat 动作退出码 {rc}")
    time.sleep(55)
    rc = drill_run(["resume-data-plane", node], record_path)
    if rc != 0:
        blockers.append(f"resume-data-plane 动作退出码 {rc}")
    healthz_load.wait(timeout=HEARTBEAT_DURATION_S + 60)
    decision_load.wait(timeout=HEARTBEAT_DURATION_S + 60)
    hits = read_hits(hits_path)
    verdict = judge_and_write(run_dir, hits, align_upgrade_index(hits, read_action_ts(record_path)))
    window_end = int(time.time() * 1000)
    counts = decision_log_counts(start_iso, read_action_ts(record_path), window_end)
    record.update_run_meta(run_dir, {"decision_log_counts": counts})
    return verdict, blockers


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="drill_bench.py", description="三类故障演练编排")
    parser.add_argument("method", choices=["kill-storage", "kill-replica", "cut-data-plane"])
    parser.add_argument("node", help="目标 kind 节点名")
    parser.add_argument("--heartbeat", action="store_true", help="cut-data-plane 的心跳断法变体")
    args = parser.parse_args(argv)

    ensure_drillload()
    data_root = Path(config.data_root()).expanduser()
    variant = "-heartbeat" if args.heartbeat else ""
    run_dir = data_root / "drills" / f"{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}-{args.method}{variant}-{args.node}"
    run_dir.mkdir(parents=True, exist_ok=True)
    record_path = run_dir / "drill_record.jsonl"
    record_path.touch()
    record.write_run_meta(run_dir, {
        "kind": "drill",
        "method": args.method,
        "variant": "heartbeat" if args.heartbeat else "data-plane",
        "node": args.node,
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "hit_recovery_params": config.hit_recovery_params(),
    })
    start_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    forwards = [
        ensure_port_forward(PF_GW_PORT, "svc/kvferry-gateway", 9000),
        ensure_port_forward(PF_DEC_PORT, "svc/kvferry-decision", 9200),
        ensure_port_forward(PF_ADMIN_PORT, "deploy/kvferry-decision", 9201),
    ]
    try:
        try:
            if args.method == "kill-storage":
                verdict, blockers = run_kill_storage(run_dir, args.node, record_path)
            elif args.method == "kill-replica":
                verdict, blockers = run_kill_replica(run_dir, args.node, record_path)
            else:
                verdict, blockers = (
                    run_cut_heartbeat(run_dir, args.node, record_path, start_iso)
                    if args.heartbeat
                    else run_cut_data_plane(run_dir, args.node, record_path)
                )
        except Exception as exc:  # noqa: BLE001
            return fail(run_dir, f"{type(exc).__name__}: {exc}")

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
        violations = count_transport_violations(record_path)
        record.update_run_meta(run_dir, {"transport_failure_violations": violations})
        log(f"传输失败违约: {violations}")
        if args.method == "kill-replica":
            corrected = apply_reroute_corrections(run_dir, record_path)
            record.update_run_meta(run_dir, {"reroute_corrected": corrected})
            log(f"改路修正: {corrected} 条请求读数置零")
            hits = read_hits(run_dir / "hits.jsonl")
            verdict = judge_and_write(
                run_dir, hits, align_upgrade_index(hits, read_action_ts(record_path))
            )

        record.update_run_meta(run_dir, {"finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})
        if blockers:
            record.update_run_meta(run_dir, {"blockers": blockers})
            return 1
        summary = _summarize(verdict, run_dir)
        log(summary)
        return 0
    finally:
        for proc in forwards:
            if proc is not None:
                proc.terminate()


def _summarize(verdict: dict, run_dir: Path) -> str:
    meta = record.read_run_meta(run_dir)
    hits = read_hits(run_dir / "hits.jsonl")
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