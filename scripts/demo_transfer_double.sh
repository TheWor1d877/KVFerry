#!/usr/bin/env bash
# 双实例演示装置：一条命令完成编译 storage、起两个实例（不同 node_id、数据
# 目录、gRPC 与数据通道端口）、pytest 驱动回环取回/期限压测/迟到演练/限速演练、
# 收集记录并清理。记录写 $KVFERRY_DEMO_DIR（缺省 /tmp/kvferry_demo）下的
# records.json，不进仓库。
# 用法：
#   bash scripts/demo_transfer_double.sh
# 可选环境变量：
#   KVFERRY_DEMO_DIR   产物目录，缺省 /tmp/kvferry_demo
#   KVFERRY_DEMO_RATE  实例 A 的 rate_limit_mbps，缺省 20
#   KVFERRY_DEMO_TRANSFER_PATH  数据通道路径，tcp 或 rdma（D60），缺省 tcp
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RES_DIR="${KVFERRY_DEMO_DIR:-/tmp/kvferry_demo}"
RATE_MBPS="${KVFERRY_DEMO_RATE:-20}"
TRANSFER_PATH="${KVFERRY_DEMO_TRANSFER_PATH:-tcp}"
PIDS_FILE="$RES_DIR/run.pids"

# 本地装置档：显式关闭存储数据面鉴权，不放宽生产默认（生产缺省 auth_required
# true）。本装置不启动决策服务，仍按部署口径导出 storage 出站决策事件流的
# token，便于同一脚本在带决策服务时直接复用。
export KVFERRY_STORAGE_DECISION_TOKEN="${KVFERRY_STORAGE_DECISION_TOKEN:-$(python3 -c 'import secrets; print(secrets.token_urlsafe(16))')}"

log() { echo "[demo_double] $*"; }
die() { echo "[demo_double] $*" >&2; exit 1; }

case "$TRANSFER_PATH" in
  tcp|rdma) ;;
  *) die "KVFERRY_DEMO_TRANSFER_PATH 取值须为 tcp 或 rdma，收到 $TRANSFER_PATH" ;;
esac

# rdma 路径下 LookupBlocks 命中先暂存进读缓存并回注册地址（D184），读缓存须开启。
READ_CACHE_BYTES=0
if [ "$TRANSFER_PATH" = rdma ]; then
  READ_CACHE_BYTES=268435456
fi

# pick_free_port 返回一个暂未被占用的本地端口；拉起前占用可能被抢，仅用于演练。
pick_free_port() {
  python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
}

# wait_port 等待 TCP 端口可连，超时 30 秒。
wait_port() {
  local port="$1" name="$2" i
  for i in $(seq 1 150); do
    if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
      exec 3>&- 3<&- || true
      log "$name 就绪：127.0.0.1:$port"
      return 0
    fi
    sleep 0.2
  done
  die "$name 端口 127.0.0.1:$port 等待超时"
}

# cleanup 杀掉本装置起的两个实例并清理数据目录与二进制；records.json 与日志保留。
cleanup() {
  local pid
  if [ -f "$PIDS_FILE" ]; then
    while read -r pid; do
      [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
    done < "$PIDS_FILE"
    while read -r pid; do
      [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
    done < "$PIDS_FILE"
    rm -f "$PIDS_FILE"
  fi
  rm -rf "$RES_DIR/data-a" "$RES_DIR/data-b" "$RES_DIR/bins"
}
trap cleanup EXIT INT TERM

# 幂等：上次异常退出留下的实例按本装置配置路径匹配后先清理再启动。
pkill -f "$RES_DIR/config-" 2>/dev/null || true
sleep 0.3

rm -rf "$RES_DIR"
mkdir -p "$RES_DIR/bins" "$RES_DIR/data-a" "$RES_DIR/data-b"

log "编译 storage 二进制"
(cd "$REPO_ROOT/storage" && go build -o "$RES_DIR/bins/kvferry-storage" ./cmd/kvferry-storage)

GRPC_A="$(pick_free_port)"
TX_A="$(pick_free_port)"
GRPC_B="$(pick_free_port)"
TX_B="$(pick_free_port)"

# 两实例各自独立口径与数据目录；A 挂令牌桶复现跨机带宽口径，B 不限速。
cat > "$RES_DIR/spec-a.json" <<'JSON'
{"block_bytes": 262144, "kv_precision": "fp16", "bytes_per_token": 64, "alignment_pad": 0}
JSON
cat > "$RES_DIR/spec-b.json" <<'JSON'
{"block_bytes": 65536, "kv_precision": "fp16", "bytes_per_token": 64, "alignment_pad": 0}
JSON

cat > "$RES_DIR/config-a.yaml" <<EOF
node_id: storage-node-a
role: remote
members: ["127.0.0.1:$GRPC_A"]
decision_endpoint: 127.0.0.1:1
data_dir: $RES_DIR/data-a
capacity_bytes: 268435456
engine_endpoint: 127.0.0.1:0
listen: 127.0.0.1:$GRPC_A
transfer_listen: 127.0.0.1:$TX_A
transfer_path: $TRANSFER_PATH
rate_limit_mbps: $RATE_MBPS
heartbeat_interval_s: 30
read_cache_bytes: $READ_CACHE_BYTES
# 本地装置档：关闭鉴权，见脚本头注释。
auth_required: false
EOF

cat > "$RES_DIR/config-b.yaml" <<EOF
node_id: storage-node-b
role: remote
members: ["127.0.0.1:$GRPC_B"]
decision_endpoint: 127.0.0.1:1
data_dir: $RES_DIR/data-b
capacity_bytes: 268435456
engine_endpoint: 127.0.0.1:0
listen: 127.0.0.1:$GRPC_B
transfer_listen: 127.0.0.1:$TX_B
transfer_path: $TRANSFER_PATH
rate_limit_mbps: 0
heartbeat_interval_s: 30
read_cache_bytes: $READ_CACHE_BYTES
# 本地装置档：关闭鉴权，见脚本头注释。
auth_required: false
EOF

log "起实例 A：node-a gRPC 127.0.0.1:$GRPC_A 数据通道 127.0.0.1:$TX_A 限速 ${RATE_MBPS}Mbps"
"$RES_DIR/bins/kvferry-storage" --config "$RES_DIR/config-a.yaml" --spec-file "$RES_DIR/spec-a.json" \
  --admin-listen 127.0.0.1:0 > "$RES_DIR/storage-a.log" 2>&1 &
PID_A=$!
log "起实例 B：node-b gRPC 127.0.0.1:$GRPC_B 数据通道 127.0.0.1:$TX_B 不限速"
"$RES_DIR/bins/kvferry-storage" --config "$RES_DIR/config-b.yaml" --spec-file "$RES_DIR/spec-b.json" \
  --admin-listen 127.0.0.1:0 > "$RES_DIR/storage-b.log" 2>&1 &
PID_B=$!
printf '%s\n%s\n' "$PID_A" "$PID_B" > "$PIDS_FILE"

wait_port "$GRPC_A" "实例 A gRPC"
wait_port "$TX_A" "实例 A 数据通道"
wait_port "$GRPC_B" "实例 B gRPC"
wait_port "$TX_B" "实例 B 数据通道"

# pytest 解释器：优先本仓 .venv；worktree 无 .venv 时按 git 公共目录回退主仓
# 的 .venv，不伪造解释器存在。
PY_BIN="$REPO_ROOT/.venv/bin/python"
if [ ! -x "$PY_BIN" ]; then
  MAIN_ROOT="$(cd "$REPO_ROOT" && cd "$(dirname "$(git rev-parse --git-common-dir)")" && pwd)"
  if [ -x "$MAIN_ROOT/.venv/bin/python" ]; then
    PY_BIN="$MAIN_ROOT/.venv/bin/python"
  fi
fi
[ -x "$PY_BIN" ] || die "缺 $PY_BIN，先在仓库根或主仓建 .venv"

log "跑双实例集成用例（pytest）"
(
  cd "$REPO_ROOT"
  KVFERRY_DEMO_REUSE=1 \
  KVFERRY_DEMO_AUTH_REQUIRED=0 \
  KVFERRY_DEMO_RECORDS="$RES_DIR/records.json" \
  KVFERRY_DEMO_RATE="$RATE_MBPS" \
  KVFERRY_DEMO_TRANSFER_PATH="$TRANSFER_PATH" \
  KVFERRY_DEMO_A_NODE_ID=storage-node-a \
  KVFERRY_DEMO_A_GRPC="127.0.0.1:$GRPC_A" \
  KVFERRY_DEMO_A_TRANSFER="127.0.0.1:$TX_A" \
  KVFERRY_DEMO_A_BLOCK_BYTES=262144 \
  KVFERRY_DEMO_A_LOG="$RES_DIR/storage-a.log" \
  KVFERRY_DEMO_B_NODE_ID=storage-node-b \
  KVFERRY_DEMO_B_GRPC="127.0.0.1:$GRPC_B" \
  KVFERRY_DEMO_B_TRANSFER="127.0.0.1:$TX_B" \
  KVFERRY_DEMO_B_BLOCK_BYTES=65536 \
  KVFERRY_DEMO_B_LOG="$RES_DIR/storage-b.log" \
  "$PY_BIN" -m pytest connector/tests/integration/test_double_instance.py -q
)

# 带宽对照的过关标准受标定表带宽基线产出限制，如实标注，不伪造数字。
"$PY_BIN" - "$RES_DIR/records.json" <<'PY'
import json
import sys

path = sys.argv[1]
with open(path, encoding="utf-8") as f:
    data = json.load(f)
data["bandwidth_calibration"] = {
    "status": "受限",
    "reason": "标定表未产出带宽基线（TODO：带宽表只有 loopback 口径），本装置只记录限速值与实测带宽的偏差，不做与标定表的对照",
}
with open(path, "w", encoding="utf-8") as f:
    json.dump(data, f, indent=2, ensure_ascii=False)
    f.write("\n")
PY

log "记录摘要（$RES_DIR/records.json）"
"$PY_BIN" - "$RES_DIR/records.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as f:
    data = json.load(f)

lf = data.get("loopback_fetch", {})
print(
    f"  回环取回: 块数={lf.get('blocks')} 成功率={lf.get('fetch_success_rate')} "
    f"期限错过率={lf.get('deadline_miss_rate')}"
)
dp = data.get("deadline_pressure", {})
print(
    f"  期限压测: 完成={dp.get('completed')} 失败={dp.get('failed')} "
    f"前缀深度={dp.get('prefix_depth')} 撤读对账={dp.get('abort_reconciled')}"
)
lc = data.get("late_completion", {})
print(
    f"  迟到演练: 迟到完成丢弃={lc.get('dropped')} 装配区无晚到写入={lc.get('assembly_clean')}"
)
rl = data.get("rate_limit", {})
print(
    f"  限速演练: 限速={rl.get('rate_limit_mbps')}Mbps 实测={rl.get('measured_mbps')}Mbps "
    f"偏差={rl.get('deviation_pct')}%"
)
bc = data.get("bandwidth_calibration", {})
print(f"  bandwidth_calibration: {bc.get('status')}——{bc.get('reason')}")
ps = data.get("path_switch_parity", {})
if ps:
    line = f"  path_switch_parity: {ps.get('status')}"
    if "parity" in ps:
        line += f" parity={ps.get('parity')}"
    for name, rnd in ps.get("rounds", {}).items():
        line += (
            f" {name}(指令={rnd.get('instructions')}"
            f" 完成事件={rnd.get('completed_events')}"
            f" 完成块={rnd.get('completed_blocks')})"
        )
    print(line)
PY

log "演练完成，记录与实例日志在 $RES_DIR"