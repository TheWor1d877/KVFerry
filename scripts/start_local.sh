#!/usr/bin/env bash
# KVFerry 单机启动脚本：拉起决策服务与存储节点两个进程（D55）。
# 用法：
#   bash scripts/start_local.sh init --dir <目录> [--data-dir <数据目录>]
#       生成最小示例配置 config.yaml 与引擎口径文件 spec.json
#   bash scripts/start_local.sh start --config <yaml> --spec-file <json>
#       [--decision-listen :9200] [--nodes node-1] [--block-bytes 1048576]
#       构建二进制并前台拉起两进程，Ctrl-C 一并退出
#   bash scripts/start_local.sh smoke
#       临时目录与随机端口拉起两进程，完成一次 PutBlock 与 GetBlock 验证后清理
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

usage() {
  sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'
}

die() {
  echo "[start_local] $*" >&2
  exit 1
}

# local_token 生成本机装置用的 RPC token；只用于本次进程，不写文件。
local_token() {
  python3 - <<'PY'
import secrets
print(secrets.token_urlsafe(16))
PY
}

# pick_free_port 返回一个暂未被占用的本地端口；拉起前占用可能被抢，仅用于冒烟。
pick_free_port() {
  python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
}

# wait_port 等待 TCP 端口可连，超时 15 秒。
wait_port() {
  local port="$1" name="$2" i
  for i in $(seq 1 75); do
    if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
      exec 3>&- 3<&- || true
      echo "[start_local] $name 就绪：127.0.0.1:$port"
      return 0
    fi
    sleep 0.2
  done
  die "$name 端口 127.0.0.1:$port 等待超时"
}

# build_bins 构建 storage 与 decision 两个二进制到指定目录。
build_bins() {
  local out="$1"
  echo "[start_local] 构建二进制到 $out"
  (cd "$REPO_ROOT" && go build -o "$out/kvferry-decision" ./decision/cmd/kvferry-decision)
  (cd "$REPO_ROOT" && go build -o "$out/kvferry-storage" ./storage/cmd/kvferry-storage)
}

# write_cost_table_fixture 在指定目录生成一套结构自洽的装置档代价表（D26、D27、
# D28、D29）：决策进程不装载表就无法启动（D123），本机装置不依赖仓库外标定库。
write_cost_table_fixture() {
  local root="$1"
  python3 - "$root" <<'PY'
import hashlib
import json
import os
import sys

root = sys.argv[1]
version = "20260101T000101Z"
dir_path = os.path.join(root, version)
os.makedirs(dir_path, exist_ok=True)
base = {
    "version": version,
    "calibrated_at": "2026-01-01T00:00:00Z",
    "gpu_name": "test-gpu",
    "nic": "test-nic",
    "pcie_topology": "test-topo",
    "driver_version": "test-driver",
    "engine_version": "test-engine",
    "model": "test-model",
    "kv_precision": "fp16",
    "block_tokens": 16,
}
fit = {
    "bandwidth_gib_s_median": 2.5,
    "bandwidth_gib_s_p25": 2.0,
    "fixed_cost_s_median": 1.5e-4,
    "fixed_cost_s_p25": 1.0e-4,
    "min_block_mib": 8,
    "min_block_s_median": 0.012,
    "min_block_s_p25": 0.01,
}
def cell(per):
    return {"per_token_s_median": per * 1.2, "per_token_s_p25": per}
files = {
    "t1_fetch.json": dict(base, t1={"dram": fit, "nvme-direct": fit, "tcp-remote": fit},
                          t1_write={"nvme-write": fit}),
    "t2_recompute.json": dict(base, t2={
        "prefill-only": {"1024": cell(1.5e-6), "4096": cell(2.5e-6), "16384": cell(3.5e-6),
                         "32768": cell(4.5e-6), "65536": cell(5.5e-6)},
        "mixed": {"1024": cell(2.0e-6), "4096": cell(3.0e-6), "16384": cell(4.0e-6),
                  "32768": cell(5.0e-6), "65536": cell(6.0e-6)},
    }),
    "t3_interference.json": dict(base,
        t3_forward={"1": {"0": 1.0, "512": 0.95, "1024": 0.9},
                    "2": {"0": 0.98, "512": 0.93, "1024": 0.88},
                    "4": {"0": 0.96, "512": 0.91, "1024": 0.86}},
        t3_reverse={"0": {"1": 0.018, "2": 0.032, "4": 0.035},
                    "1": {"1": 1.0, "2": 1.1, "4": 1.2},
                    "2": {"1": 1.05, "2": 1.15, "4": 1.25},
                    "4": {"1": 1.1, "2": 1.2, "4": 1.3}}),
    "t4_decision.json": dict(base, t4={"lookup_s": 1e-5, "rpc_s": 2e-4}),
    "tuned.json": dict(base, tuned={"hysteresis": 0.8, "gate_pct": 5.0, "concurrency_cap": 8.0}),
}
manifest_files = {}
for name, payload in files.items():
    data = (json.dumps(payload, indent=2, ensure_ascii=False) + "\n").encode()
    with open(os.path.join(dir_path, name), "wb") as f:
        f.write(data)
    manifest_files[name] = {"version": version, "sha256": hashlib.sha256(data).hexdigest()}
manifest = {"version": version, "files": manifest_files}
data = (json.dumps(manifest, indent=2, ensure_ascii=False) + "\n").encode()
with open(os.path.join(dir_path, "manifest.json"), "wb") as f:
    f.write(data)
PY
}

# emit_form_env 按 spec.json 输出决策形态环境变量（D122），供调用方读取。
emit_form_env() {
  local spec_file="$1"
  python3 - "$spec_file" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as f:
    spec = json.load(f)
for key, env in (
    ("block_bytes", "KVFERRY_DECISION_FORM_BLOCK_BYTES"),
    ("bytes_per_token", "KVFERRY_DECISION_FORM_BYTES_PER_TOKEN"),
    ("kv_precision", "KVFERRY_DECISION_FORM_KV_PRECISION"),
    ("alignment_pad", "KVFERRY_DECISION_FORM_ALIGNMENT_PAD"),
):
    print(f"{env}={spec.get(key, '')}")
PY
}

cmd_init() {
  local dir="" data_dir=""
  while [ $# -gt 0 ]; do
    case "$1" in
      --dir) dir="$2"; shift 2 ;;
      --data-dir) data_dir="$2"; shift 2 ;;
      -h|--help) usage; exit 0 ;;
      *) die "init 未知参数: $1" ;;
    esac
  done
  [ -n "$dir" ] || die "init 需要 --dir <目录>"
  data_dir="${data_dir:-$dir/data}"
  mkdir -p "$dir" "$data_dir"
  cat > "$dir/spec.json" <<'JSON'
{
  "block_bytes": 1048576,
  "kv_precision": "fp16",
  "bytes_per_token": 16384,
  "alignment_pad": 0
}
JSON
  cat > "$dir/config.yaml" <<EOF
# 存储节点最小示例配置（D42）：角色与五项必填 + 常用默认。
node_id: node-1
role: remote
members: ["127.0.0.1:9100"]
decision_endpoint: 127.0.0.1:9200
data_dir: $data_dir
capacity_bytes: 10737418240
engine_endpoint: 127.0.0.1:0
listen: :9100
heartbeat_interval_s: 30
read_cache_bytes: 1073741824
nvme_watermark_pct: 90
# 本地装置档：显式关闭存储鉴权，不放宽生产默认（生产缺省 auth_required true）。
auth_required: false
EOF
  echo "[start_local] 示例配置已生成：$dir/config.yaml 与 $dir/spec.json"
  echo "[start_local] 拉起：bash scripts/start_local.sh start --config $dir/config.yaml --spec-file $dir/spec.json"
}

cmd_start() {
  local config="" spec_file="" decision_listen=":9200" nodes="node-1"
  while [ $# -gt 0 ]; do
    case "$1" in
      --config) config="$2"; shift 2 ;;
      --spec-file) spec_file="$2"; shift 2 ;;
      --decision-listen) decision_listen="$2"; shift 2 ;;
      --nodes) nodes="$2"; shift 2 ;;
      -h|--help) usage; exit 0 ;;
      *) die "start 未知参数: $1" ;;
    esac
  done
  [ -n "$config" ] || die "start 需要 --config <yaml>"
  [ -n "$spec_file" ] || die "start 需要 --spec-file <json>"

  local tmp rpc_token cost_root line
  tmp="$(mktemp -d /tmp/kvferry-local.XXXXXX)"
  rpc_token="$(local_token)"
  build_bins "$tmp"

  # 决策进程的必填运行参数：表库根（D36、D123）、记录落盘路径（D93）与形态
  # （D122）。未提供表库时在临时目录生成装置档占位表，不读仓库外标定产物。
  cost_root="${KVFERRY_COST_TABLE_ROOT:-$tmp/cost-table}"
  if [ -z "${KVFERRY_COST_TABLE_ROOT:-}" ]; then
    write_cost_table_fixture "$cost_root"
    echo "[start_local] 未设置 KVFERRY_COST_TABLE_ROOT，使用装置档占位代价表：$cost_root"
  fi
  export KVFERRY_COST_TABLE_ROOT="$cost_root"
  export KVFERRY_DECISION_RECORD_PATH="$tmp/decision-record.jsonl"
  while IFS= read -r line; do
    [ -n "$line" ] && export "$line"
  done <<< "$(emit_form_env "$spec_file")"

  echo "[start_local] 拉起决策服务：$decision_listen"
  "$tmp/kvferry-decision" -listen "$decision_listen" -nodes "$nodes" -rpc-token "$rpc_token" &
  dec_pid=$!

  echo "[start_local] 拉起存储节点（配置：$config）"
  KVFERRY_STORAGE_DECISION_TOKEN="$rpc_token" \
    "$tmp/kvferry-storage" --config "$config" --spec-file "$spec_file" &
  sto_pid=$!

  trap 'kill "$dec_pid" "$sto_pid" 2>/dev/null || true; wait "$dec_pid" "$sto_pid" 2>/dev/null || true' EXIT INT TERM
  echo "[start_local] 两进程运行中，Ctrl-C 一并退出"
  wait "$sto_pid"
}

cmd_smoke() {
  # tmp、dec_pid、sto_pid 不用 local：EXIT trap 在函数返回后才触发，
  # 局部变量届时已销毁，清理函数拿不到 pid 与目录。
  tmp="$(mktemp -d /tmp/kvferry-smoke.XXXXXX)"
  dec_port="$(pick_free_port)"
  sto_port="$(pick_free_port)"
  tx_port="$(pick_free_port)"

  cleanup() {
    for pid in "${dec_pid:-}" "${sto_pid:-}"; do
      [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
    done
    wait "${dec_pid:-}" "${sto_pid:-}" 2>/dev/null || true
    rm -rf "${tmp:-}"
  }
  trap cleanup EXIT

  local data_dir="$tmp/data" rpc_token
  rpc_token="$(local_token)"
  mkdir -p "$data_dir"
  cat > "$tmp/spec.json" <<'JSON'
{
  "block_bytes": 4096,
  "kv_precision": "fp16",
  "bytes_per_token": 64,
  "alignment_pad": 0
}
JSON
  cat > "$tmp/config.yaml" <<EOF
node_id: node-1
role: remote
members: ["127.0.0.1:$sto_port"]
decision_endpoint: 127.0.0.1:$dec_port
data_dir: $data_dir
capacity_bytes: 10485760
engine_endpoint: 127.0.0.1:0
listen: 127.0.0.1:$sto_port
transfer_listen: 127.0.0.1:$tx_port
read_cache_bytes: 0
heartbeat_interval_s: 1
# 本地冒烟档：显式关闭存储鉴权，不放宽生产默认（生产缺省 auth_required true）。
auth_required: false
EOF

  build_bins "$tmp"

  # 决策进程必填运行参数：表库根（D36、D123）、记录落盘路径（D93）与形态
  # （D122）。冒烟用临时装置档占位表，不依赖仓库外标定产物。
  export KVFERRY_COST_TABLE_ROOT="${KVFERRY_COST_TABLE_ROOT:-$tmp/cost-table}"
  if [ "$KVFERRY_COST_TABLE_ROOT" = "$tmp/cost-table" ]; then
    write_cost_table_fixture "$KVFERRY_COST_TABLE_ROOT"
  fi
  export KVFERRY_DECISION_RECORD_PATH="$tmp/decision-record.jsonl"
  export KVFERRY_DECISION_FORM_BLOCK_BYTES=4096
  export KVFERRY_DECISION_FORM_BYTES_PER_TOKEN=64
  export KVFERRY_DECISION_FORM_KV_PRECISION=fp16

  echo "[start_local] 冒烟：决策服务 127.0.0.1:$dec_port，存储节点 127.0.0.1:$sto_port"
  "$tmp/kvferry-decision" -listen "127.0.0.1:$dec_port" -nodes node-1 -rpc-token "$rpc_token" > "$tmp/decision.log" 2>&1 &
  dec_pid=$!
  wait_port "$dec_port" "决策服务"

  KVFERRY_STORAGE_DECISION_TOKEN="$rpc_token" \
    "$tmp/kvferry-storage" --config "$tmp/config.yaml" --spec-file "$tmp/spec.json" \
    --admin-listen 127.0.0.1:0 > "$tmp/storage.log" 2>&1 &
  sto_pid=$!
  wait_port "$sto_port" "存储节点"

  # 等节点完成启动清单上报与事件流建立，再发起写读验证。
  sleep 2

  cat > "$tmp/smoke_client.go" <<'GO'
package main

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"flag"
	"fmt"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/TheWor1d877/KVFerry/storage/api"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9100", "存储节点地址")
	flag.Parse()
	data := make([]byte, 4096)
	if _, err := crand.Read(data); err != nil {
		fmt.Fprintln(os.Stderr, "random bytes:", err)
		os.Exit(1)
	}
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintln(os.Stderr, "dial:", err)
		os.Exit(1)
	}
	defer conn.Close()
	client := api.NewBlockStoreClient(conn)
	kvSpec := &api.KVSpec{BlockBytes: 4096, KvPrecision: "fp16", BytesPerToken: 64}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := client.PutBlock(ctx, &api.PutBlockRequest{
		NodeId:    "node-1",
		BlockHash: "smoke-hash-0001",
		Spec:      kvSpec,
		BlockData: data,
	}); err != nil {
		fmt.Fprintln(os.Stderr, "putblock:", err)
		os.Exit(1)
	}
	resp, err := client.GetBlock(ctx, &api.GetBlockRequest{
		BlockHash: "smoke-hash-0001",
		Spec:      kvSpec,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "getblock:", err)
		os.Exit(1)
	}
	if !bytes.Equal(resp.GetBlockData(), data) {
		fmt.Fprintln(os.Stderr, "getblock: readback bytes differ from written")
		os.Exit(1)
	}
	fmt.Println("putblock/getblock verified")
}
GO

  (cd "$REPO_ROOT/storage" && go run "$tmp/smoke_client.go" -addr "127.0.0.1:$sto_port")

  echo "[start_local] 冒烟通过：两进程就绪并完成一次 PutBlock 与 GetBlock"
}

case "${1:-}" in
  init) shift; cmd_init "$@" ;;
  start) shift; cmd_start "$@" ;;
  smoke) shift; cmd_smoke "$@" ;;
  -h|--help|"" ) usage ;;
  *) die "未知子命令: $1（可用：init、start、smoke）" ;;
esac