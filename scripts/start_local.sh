#!/usr/bin/env bash
# KVFerry 单机启动脚本：拉起决策服务与存储节点两个进程（D55）。
# 用法：
#   bash scripts/start_local.sh init --dir <目录> [--data-dir <数据目录>]
#       生成最小示例配置 config.yaml 与引擎口径文件 spec.json
#   bash scripts/start_local.sh start --config <yaml> --spec-file <json>
#       [--decision-listen :9200] [--nodes node-1]
#       构建二进制并前台拉起两进程，Ctrl-C 一并退出；代价表与决策记录写在临时目录
#   bash scripts/start_local.sh smoke
#       临时目录与随机端口拉起两进程，完成一次 PutBlock 与 GetBlock 验证后清理
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PYTHON_BIN="$REPO_ROOT/.venv/bin/python"
[ -x "$PYTHON_BIN" ] || PYTHON_BIN="python3"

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

# ensure_tables 生成可装载的合成代价表（D30、D123）：决策服务没有代价表不启动，
# 单机验证只需要表结构成立，数值取合成基线。输出表版本号。
ensure_tables() {
  local root="$1"
  PYTHONPATH="$REPO_ROOT/calibrate" "$PYTHON_BIN" - "$root" <<'PY'
import sys
from pathlib import Path

import config
import tables

fit = lambda bw, fixed, min_bytes, min_s: tables.PathFit(  # noqa: E731
    bandwidth_gib_s_median=bw,
    bandwidth_gib_s_p25=bw * 0.95,
    fixed_cost_s_median=fixed,
    fixed_cost_s_p25=fixed * 1.1,
    min_block_mib=min_bytes,
    min_block_s_median=min_s,
    min_block_s_p25=min_s * 1.05,
)

payload = tables.CostTables(
    version="20260101T000000Z",
    provenance=config.Provenance(
        gpu_name="synthetic",
        nic="loopback",
        pcie_topology="00:00.0",
        driver_version="synthetic",
        engine_version="synthetic",
        model="synthetic",
        kv_precision="fp16",
        block_tokens=16,
    ),
    calibrated_at="2026-01-01T00:00:00Z",
    t1={
        "dram": fit(20.0, 1e-4, 8, 5e-4),
        "nvme-direct": fit(3.0, 2e-4, 8, 3.4e-3),
        "nvme-staged": fit(6.0, 3e-4, 8, 2.6e-3),
        "tcp-loopback": fit(12.0, 2e-4, 8, 8e-4),
        "tcp-remote": fit(1.2, 1e-3, 8, 1e-2),
        "rdma-hbm": fit(12.0, 2e-4, 8, 1e-3),
        "rdma-pinned": fit(6.0, 3e-4, 8, 2e-3),
    },
    t2={
        "mixed": {
            1024: tables.RecomputeCell(
                per_token_s_median=1e-5, per_token_s_p25=1.1e-5
            )
        },
        "prefill-only": {
            1024: tables.RecomputeCell(
                per_token_s_median=8e-6, per_token_s_p25=8.8e-6
            )
        },
    },
    t3_forward={1: {0: 1.0, 512: 0.9}},
    t3_reverse={1: {1: 0.1}},
    t4={"lookup_s": 1e-6, "rpc_s": 1e-4},
    tuned={"hysteresis": 0.8, "gate_pct": 5.0, "concurrency_cap": 4.0},
)
print(tables.write_version(Path(sys.argv[1]), payload).name)
PY
}

# decision_env 装配决策服务启动环境（D122、D123、D93）：代价表根与版本、引擎形态
# 两键与决策记录路径全部经环境变量注入。
decision_env() {
  local tables_root="$1" version="$2" record_path="$3" spec_file="$4"
  local form
  form="$("$PYTHON_BIN" - "$spec_file" <<'PY'
import json
import sys

spec = json.load(open(sys.argv[1]))
print(spec["block_bytes"], spec["bytes_per_token"])
PY
)"
  read -r form_block_bytes form_bytes_per_token <<<"$form"
  export KVFERRY_COST_TABLE_ROOT="$tables_root"
  export KVFERRY_COST_TABLE_VERSION="$version"
  export KVFERRY_DECISION_RECORD_PATH="$record_path"
  export KVFERRY_DECISION_FORM_BLOCK_BYTES="$form_block_bytes"
  export KVFERRY_DECISION_FORM_BYTES_PER_TOKEN="$form_bytes_per_token"
  export KVFERRY_DECISION_FORM_CHUNKED="true"
  export KVFERRY_DECISION_FORM_KV_PRECISION="fp16"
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
listen: 127.0.0.1:9100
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

  local tmp rpc_token cost_root
  tmp="$(mktemp -d /tmp/kvferry-local.XXXXXX)"
  rpc_token="$(local_token)"
  build_bins "$tmp"

  # 决策进程的必填运行参数：表库根（D36、D123）、记录落盘路径（D93）与形态
  # （D122）。未提供表库时在临时目录生成合成代价表，不读仓库外标定产物。
  local tables_version
  cost_root="${KVFERRY_COST_TABLE_ROOT:-$tmp/tables}"
  tables_version="$(ensure_tables "$cost_root")"
  decision_env "$cost_root" "$tables_version" "$tmp/decision-record.jsonl" "$spec_file"
  echo "[start_local] 代价表已生成：$cost_root/$tables_version"

  echo "[start_local] 拉起决策服务：$decision_listen"
  "$tmp/kvferry-decision" -listen "$decision_listen" -nodes "$nodes" -rpc-token "$rpc_token" &
  dec_pid=$!

  echo "[start_local] 拉起存储节点（配置：$config）"
  KVFERRY_STORAGE_DECISION_TOKEN="$rpc_token" \
    "$tmp/kvferry-storage" --config "$config" --spec-file "$spec_file" &
  sto_pid=$!

  trap 'kill "$dec_pid" "$sto_pid" 2>/dev/null || true; wait "$dec_pid" "$sto_pid" 2>/dev/null || true; rm -rf "$tmp"' EXIT INT TERM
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
  # （D122）。冒烟用临时合成代价表，不依赖仓库外标定产物。
  local tables_version cost_root
  cost_root="${KVFERRY_COST_TABLE_ROOT:-$tmp/tables}"
  tables_version="$(ensure_tables "$cost_root")"
  decision_env "$cost_root" "$tables_version" "$tmp/decision-record.jsonl" "$tmp/spec.json"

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

const (
	smokeLayoutID  = "0123456789abcdef"
	smokeBlockHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

func shardKey(tpRank uint32) *api.BlockKey {
	layout, hash := smokeLayoutID, smokeBlockHash
	return &api.BlockKey{
		LayoutId:  &layout,
		ShardId:   &api.ShardId{PpRank: 0, DcpRank: 0, TpRank: tpRank},
		BlockHash: &hash,
	}
}

func main() {
	addr := flag.String("addr", "127.0.0.1:9100", "存储节点地址")
	flag.Parse()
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

	// 同一逻辑块的两片各写一次，键的三段分别落 (0,0,0) 与 (0,0,1)。
	payloads := map[uint32][]byte{}
	for _, tp := range []uint32{0, 1} {
		data := make([]byte, 4096)
		if _, err := crand.Read(data); err != nil {
			fmt.Fprintln(os.Stderr, "random bytes:", err)
			os.Exit(1)
		}
		payloads[tp] = data
		if _, err := client.PutBlock(ctx, &api.PutBlockRequest{
			NodeId:    "node-1",
			BlockKey:  shardKey(tp),
			Spec:      kvSpec,
			BlockData: data,
		}); err != nil {
			fmt.Fprintln(os.Stderr, "putblock:", err)
			os.Exit(1)
		}
	}

	// 批量查询携带同一逻辑块的全部分片键，两片都应命中且各有自己的段偏移。
	resp, err := client.LookupBlocks(ctx, &api.LookupBlocksRequest{
		BlockKeys: []*api.BlockKey{shardKey(0), shardKey(1)},
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "lookupblocks:", err)
		os.Exit(1)
	}
	if len(resp.GetEntries()) != 2 {
		fmt.Fprintf(os.Stderr, "lookupblocks: got %d entries, want 2\n", len(resp.GetEntries()))
		os.Exit(1)
	}
	for _, entry := range resp.GetEntries() {
		if !entry.GetFound() {
			fmt.Fprintln(os.Stderr, "lookupblocks: shard missing")
			os.Exit(1)
		}
		tp := entry.GetBlockKey().GetShardId().GetTpRank()
		data, err := client.GetBlock(ctx, &api.GetBlockRequest{
			BlockKey: shardKey(tp),
			Spec:     kvSpec,
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, "getblock:", err)
			os.Exit(1)
		}
		if !bytes.Equal(data.GetBlockData(), payloads[tp]) {
			fmt.Fprintf(os.Stderr, "getblock: shard %d readback differs\n", tp)
			os.Exit(1)
		}
	}
	fmt.Println("putblock/lookupblocks/getblock verified for two shards")
}
GO

  (cd "$REPO_ROOT/storage" && go run "$tmp/smoke_client.go" -addr "127.0.0.1:$sto_port")

  echo "[start_local] 冒烟通过：两进程就绪并完成两分片的写入、批量查询与读回"
}

cmd_tables() {
  # 只生成合成代价表并打印版本号：本机验收与租机装置共用同一份生成逻辑，
  # 避免表内容在两处漂移（曾经因本地表缺 tcp-loopback 行白跑一轮租机）。
  local out="${1:-}"
  [ -n "$out" ] || die "tables 需要 <输出目录>"
  mkdir -p "$out"
  ensure_tables "$out"
}

case "${1:-}" in
  init) shift; cmd_init "$@" ;;
  start) shift; cmd_start "$@" ;;
  smoke) shift; cmd_smoke "$@" ;;
  tables) shift; cmd_tables "$@" ;;
  -h|--help|"" ) usage ;;
  *) die "未知子命令: $1（可用：init、start、smoke、tables）" ;;
esac