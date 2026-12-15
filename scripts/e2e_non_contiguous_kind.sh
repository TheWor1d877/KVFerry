#!/usr/bin/env bash
# 非连续命中真机验收脚本：
# 在集群上按 64/128/200 token 三段递增前缀建立 3 个块，用块集合差
# 识别中间块 h1；基线与带洞请求都以 must_fetch 强制取回，基线断言
# 取回 3 块，带洞断言 hit_blocks=2、miss_blocks=1、洞后仍有 retrieve 段、
# 首 token 一致且首 token logprob 差不超过 0.1。取回路径与重算路径的
# KV 存在 bf16 末位差，生成文本不保证逐字节一致。
#
# 用法：bash scripts/e2e_non_contiguous_kind.sh --case baseline|hole [--run-id <标识>]
#   --case baseline  建 3 块后连跑两次 200 token，均取回 3 块且两次输出一致
#   --case hole      建 3 块后跑基线，删中间块，再跑 200 token 做带洞比对
#
# 前置：集群已按 scripts/cluster.sh up 拉起；网关经宿主端口转发可达
# （缺省 http://127.0.0.1:19000，可用 KVFERRY_E2E_BASE_URL 覆盖）。脚本
# 启动前断言三项：引擎 args 含 --no-enable-prefix-caching、引擎渲染的
# storage_addr 指向引擎所在节点、该节点管理端点可用 storagectl 访问。
# 证据落盘 $HOME/.cache/kvferry/e2e/<run_id>/。退出码 0 通过、1 失败、2 参数非法。
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NAMESPACE="${KVFERRY_NAMESPACE:-kvferry}"
REPLICA_POD="${KVFERRY_REPLICA_POD:-kvferry-replica-0}"
DECISION_DEPLOY="${KVFERRY_DECISION_DEPLOY:-kvferry-decision}"
GATEWAY_URL="${KVFERRY_E2E_BASE_URL:-http://127.0.0.1:19000}"
MODEL="${KVFERRY_E2E_MODEL:-Qwen/Qwen3-1.7B}"
STORAGE_ADMIN_PORT="${KVFERRY_STORAGE_ADMIN_PORT:-9102}"
LOCAL_STORAGE_ADMIN_PORT="${KVFERRY_LOCAL_STORAGE_ADMIN_PORT:-19102}"
PROMPT_TOKENS=200
GEN_TOKENS=8
# 首 token logprob 容差：取回与重算两条前向路径存在 bf16 级数值差，
# 混合路径不保证逐字节一致，按首 token 与 logprob 容差判定。
FIRST_LOGPROB_TOL=0.1
# 块粒度：block_bytes / bytes_per_token = 7340032 / 114688 = 64 token。
BLOCK_TOKENS=64

CASE=""
RUN_ID=""
EVID=""
PF_PID=""
ADMIN_PF_PID=""
ENGINE_NODE=""
STORAGE_ADDR=""
ADMIN_ADDR=""
DECISION_TOKEN=""
STORAGE_TOKEN=""
GATEWAY_TOKEN=""
H0=""
H1=""
H2=""

usage() {
  echo "用法: bash scripts/e2e_non_contiguous_kind.sh --case baseline|hole [--run-id <标识>]" >&2
}

usage_exit() { # usage_exit <退出码>
  usage
  exit "$1"
}

die() { # die <信息>
  echo "e2e: $*" >&2
  exit 1
}

log() { echo "e2e: $*"; }

parse_args() { # parse_args <args...>
  while [ $# -gt 0 ]; do
    case "$1" in
      --case)
        [ $# -ge 2 ] || usage_exit 2
        CASE="$2"
        shift 2
        ;;
      --run-id)
        [ $# -ge 2 ] || usage_exit 2
        RUN_ID="$2"
        shift 2
        ;;
      *)
        usage_exit 2
        ;;
    esac
  done
  case "$CASE" in
    baseline | hole) ;;
    *) usage_exit 2 ;;
  esac
}

cleanup() {
  if [ -n "$PF_PID" ]; then
    kill "$PF_PID" 2>/dev/null || true
    wait "$PF_PID" 2>/dev/null || true
  fi
  if [ -n "$ADMIN_PF_PID" ]; then
    kill "$ADMIN_PF_PID" 2>/dev/null || true
    wait "$ADMIN_PF_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

# ---- 预检 -------------------------------------------------------------

preflight() {
  kubectl -n "$NAMESPACE" get pod "$REPLICA_POD" >/dev/null 2>&1 ||
    die "找不到引擎 Pod $NAMESPACE/$REPLICA_POD"

  local args
  args="$(kubectl -n "$NAMESPACE" get pod "$REPLICA_POD" -o jsonpath='{.spec.containers[0].args}')"
  case "$args" in
    *--no-enable-prefix-caching*) ;;
    *) die "引擎 args 缺 --no-enable-prefix-caching，重复 prompt 会被本地前缀缓存吃掉" ;;
  esac

  local cfg
  cfg="$(kubectl -n "$NAMESPACE" exec "$REPLICA_POD" -- cat /config-out/kv-transfer-config.json)" ||
    die "读不到引擎渲染配置 /config-out/kv-transfer-config.json"
  STORAGE_ADDR="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["kv_connector_extra_config"]["storage_addr"])' <<<"$cfg")" ||
    die "引擎渲染配置缺 storage_addr"
  ENGINE_NODE="$(kubectl -n "$NAMESPACE" get pod "$REPLICA_POD" -o jsonpath='{.spec.nodeName}')"
  local node_ip storage_host pod i
  node_ip="$(kubectl get node "$ENGINE_NODE" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')"
  storage_host="${STORAGE_ADDR%:*}"
  [ -n "$node_ip" ] || die "读不到节点 $ENGINE_NODE 的 InternalIP"
  [ "$storage_host" = "$node_ip" ] ||
    die "storage_addr=$STORAGE_ADDR 未指向引擎所在节点 $ENGINE_NODE($node_ip)"

  # 管理端点只绑 Pod 回环（D316），经 port-forward 访问。
  pod="$(kubectl -n "$NAMESPACE" get pods \
    -l 'app in (kvferry-storage-local,kvferry-storage-remote)' \
    --field-selector "spec.nodeName=${ENGINE_NODE}" \
    -o jsonpath='{.items[0].metadata.name}')"
  [ -n "$pod" ] || die "节点 $ENGINE_NODE 上没有存储 Pod"
  ADMIN_ADDR="127.0.0.1:$LOCAL_STORAGE_ADMIN_PORT"
  kubectl -n "$NAMESPACE" port-forward "pod/$pod" \
    "$LOCAL_STORAGE_ADMIN_PORT:$STORAGE_ADMIN_PORT" >/dev/null 2>&1 &
  ADMIN_PF_PID=$!
  for i in $(seq 1 20); do
    (echo >/dev/tcp/127.0.0.1/"$LOCAL_STORAGE_ADMIN_PORT") >/dev/null 2>&1 && break
    sleep 0.5
  done

  STORAGE_TOKEN="$(kubectl -n "$NAMESPACE" get secret kvferry-storage-auth \
    -o jsonpath='{.data.token}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  [ -n "$STORAGE_TOKEN" ] || die "Secret kvferry-storage-auth 缺 token"

  DECISION_TOKEN="$(kubectl -n "$NAMESPACE" get secret kvferry-decision-rpc \
    -o jsonpath='{.data.admin-token}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  [ -n "$DECISION_TOKEN" ] || die "Secret kvferry-decision-rpc 缺 admin-token"

  GATEWAY_TOKEN="$(kubectl -n "$NAMESPACE" get secret kvferry-gateway-auth \
    -o jsonpath='{.data.token}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  [ -n "$GATEWAY_TOKEN" ] || die "Secret kvferry-gateway-auth 缺 token"

  log "预检通过：node=$ENGINE_NODE storage=$STORAGE_ADDR admin=$ADMIN_ADDR storage_pod=$pod"
}

ensure_gateway() { # 网关不可达时起一条端口转发
  if curl -fsS -m 3 -H "Authorization: Bearer $GATEWAY_TOKEN" "$GATEWAY_URL/v1/models" >/dev/null 2>&1; then
    return 0
  fi
  local port="${GATEWAY_URL##*:}"
  port="${port%%/*}"
  log "网关不可达，起端口转发 localhost:$port -> kvferry-gateway:9000"
  kubectl -n "$NAMESPACE" port-forward svc/kvferry-gateway "$port:9000" \
    >"$EVID/port-forward.log" 2>&1 &
  PF_PID=$!
  local i=0
  while [ $i -lt 30 ]; do
    if curl -fsS -m 2 -H "Authorization: Bearer $GATEWAY_TOKEN" "$GATEWAY_URL/v1/models" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
    i=$((i + 1))
  done
  die "网关 30 秒内未就绪：$GATEWAY_URL"
}

build_storagectl() {
  local go="${KVFERRY_GO:-}"
  if [ -z "$go" ]; then
    go="$(command -v go || true)"
  fi
  [ -n "$go" ] || go=/usr/local/go/bin/go
  [ -x "$go" ] || die "go 不可用，无法构建 kvferry-storagectl"
  ( cd "$REPO_ROOT/storage" && "$go" build -o "$EVID/kvferry-storagectl" ./cmd/kvferry-storagectl ) ||
    die "构建 kvferry-storagectl 失败"
}

ctl() { # ctl <子命令> [参数...]
  local sub="$1"
  shift
  "$EVID/kvferry-storagectl" "$sub" --addr "$ADMIN_ADDR" --token "$STORAGE_TOKEN" "$@"
}

# ---- 存储与决策观测 ---------------------------------------------------

snapshot_blocks() { # snapshot_blocks <输出文件>；按哈希升序
  ctl list | python3 -c 'import json,sys
for item in json.load(sys.stdin)["blocks"]:
    print(item["block_hash"])' | sort -u >"$1"
}

wait_new_block() { # wait_new_block <之前快照> <新块输出> <超时秒>
  local before="$1" out="$2" timeout="${3:-30}" i=0
  while [ $i -lt "$timeout" ]; do
    snapshot_blocks "$EVID/.blocks_now"
    comm -13 "$before" "$EVID/.blocks_now" >"$out"
    [ -s "$out" ] && return 0
    sleep 1
    i=$((i + 1))
  done
  return 1
}

decision_index_hashes() { # 输出引擎节点在决策索引里的哈希，一行一个
  local hdr=()
  if [ -n "$DECISION_TOKEN" ]; then
    hdr=(--header "Authorization: Bearer $DECISION_TOKEN")
  fi
  kubectl -n "$NAMESPACE" exec "deploy/$DECISION_DEPLOY" -- \
    wget -qO- "${hdr[@]}" "http://127.0.0.1:9201/admin/index?node=$ENGINE_NODE" 2>/dev/null |
    python3 -c 'import json,sys
print("\n".join(json.load(sys.stdin).get("hashes") or []))'
}

index_contains() { # index_contains <哈希>；0 包含、1 不包含、2 读取失败
  local out="$EVID/.index_hashes" rc=0
  if ! decision_index_hashes >"$out" 2>/dev/null; then
    return 2
  fi
  grep -qxF "$1" "$out" || rc=$?
  return "$rc"
}

wait_index_appear() { # wait_index_appear <哈希> <超时秒>
  local hash="$1" timeout="${2:-60}" i=0
  while [ $i -lt "$timeout" ]; do
    if index_contains "$hash"; then
      return 0
    fi
    sleep 1
    i=$((i + 1))
  done
  return 1
}

wait_index_drop() { # wait_index_drop <哈希> <超时秒>
  local hash="$1" timeout="${2:-60}" i=0 rc
  while [ $i -lt "$timeout" ]; do
    rc=0
    index_contains "$hash" || rc=$?
    if [ "$rc" -eq 1 ]; then
      return 0
    fi
    if [ "$rc" -eq 2 ]; then
      log "读决策索引失败，重试"
    fi
    sleep 1
    i=$((i + 1))
  done
  return 1
}

# ---- 请求与日志 -------------------------------------------------------

ask() { # ask <标签> <token 数> <must_fetch 0|1> <响应文件>
  local tag="$1" ntok="$2" must="$3" out="$4"
  python3 - "$GATEWAY_URL" "$MODEL" "$tag" "$EVID/prompt_tokens.json" "$ntok" "$must" "$GATEWAY_TOKEN" <<'PY' >"$out"
import json
import sys
import urllib.request

base, model, tag, prompt_path, ntok, must, token = sys.argv[1:8]
ids = json.load(open(prompt_path))[: int(ntok)]
body = {
    "model": model,
    "prompt": ids,
    "max_tokens": 8,
    "temperature": 0.0,
    "seed": 0,
    "ignore_eos": True,
    "logprobs": 1,
}
if must == "1":
    body["kv_transfer_params"] = {"kvferry_policy": "must_fetch"}
req = urllib.request.Request(
    base.rstrip("/") + "/v1/completions",
    data=json.dumps(body).encode(),
    headers={
        "Content-Type": "application/json",
        "X-Request-Id": tag,
        "Authorization": f"Bearer {token}",
    },
)
try:
    with urllib.request.urlopen(req, timeout=300) as resp:
        payload = json.load(resp)
    choice = payload["choices"][0]
    lp = choice.get("logprobs") or {}
    tokens = lp.get("tokens") or []
    logprobs = lp.get("token_logprobs") or []
    print(json.dumps({
        "ok": True,
        "tag": tag,
        "id": payload.get("id"),
        "text": choice["text"],
        "first_token": tokens[0] if tokens else None,
        "first_logprob": logprobs[0] if logprobs else None,
        "usage": payload.get("usage"),
    }, ensure_ascii=False))
except Exception as exc:  # 请求失败按一次失败尝试记录，由脚本重试
    print(json.dumps({"ok": False, "tag": tag, "error": str(exc)}, ensure_ascii=False))
PY
}

response_text() { # response_text <响应文件> <文本输出>
  python3 - "$1" "$2" <<'PY'
import json
import sys

data = json.load(open(sys.argv[1]))
if not data.get("ok"):
    sys.exit(1)
open(sys.argv[2], "w").write(data["text"])
PY
}

capture_logs() { # capture_logs <标签> <输出文件>；带 scanner 行才算就绪
  local tag="$1" out="$2" i=0
  : >"$out"
  while [ $i -lt 30 ]; do
    kubectl -n "$NAMESPACE" logs "$REPLICA_POD" --tail=4000 2>/dev/null |
      grep -F -- "$tag" >"$out" || true
    if grep -q "kvferry upstream scan request_id=[^ ]*$tag" "$out"; then
      return 0
    fi
    sleep 1
    i=$((i + 1))
  done
  return 1
}

has_line() { # has_line <文件> <ERE>
  grep -Eq "$2" "$1"
}

# ---- 主流程 -----------------------------------------------------------

main_build() { # 三段递增前缀建 3 块，写 H0/H1/H2
  local tag_a="$RUN_ID-a64" tag_b="$RUN_ID-a128" tag_c="$RUN_ID-a200"
  local resp="$EVID/build"

  snapshot_blocks "$EVID/blocks_before.txt"
  cp "$EVID/blocks_before.txt" "$EVID/.blocks_prev"

  log "建块 1/3：64 token"
  ask "$tag_a" "$BLOCK_TOKENS" 0 "$resp-a64.json" || true
  wait_new_block "$EVID/.blocks_prev" "$EVID/.new-a64" 30 ||
    die "64 token 请求后未见新块"
  [ "$(wc -l <"$EVID/.new-a64")" -eq 1 ] || die "64 token 应新增 1 块"
  H0="$(cat "$EVID/.new-a64")"
  cp "$EVID/.blocks_now" "$EVID/.blocks_prev"

  log "建块 2/3：128 token"
  ask "$tag_b" "$((BLOCK_TOKENS * 2))" 0 "$resp-a128.json" || true
  wait_new_block "$EVID/.blocks_prev" "$EVID/.new-a128" 30 ||
    die "128 token 请求后未见新块"
  [ "$(wc -l <"$EVID/.new-a128")" -eq 1 ] || die "128 token 应新增 1 块"
  H1="$(cat "$EVID/.new-a128")"
  cp "$EVID/.blocks_now" "$EVID/.blocks_prev"

  log "建块 3/3：200 token"
  ask "$tag_c" "$PROMPT_TOKENS" 0 "$resp-a200.json" || true
  wait_new_block "$EVID/.blocks_prev" "$EVID/.new-a200" 30 ||
    die "200 token 请求后未见新块"
  [ "$(wc -l <"$EVID/.new-a200")" -eq 1 ] || die "200 token 应新增 1 块"
  H2="$(cat "$EVID/.new-a200")"

  snapshot_blocks "$EVID/blocks_built.txt"
  cp "$EVID/blocks_built.txt" "$EVID/blocks_baseline.txt"
  log "块识别：h0=$H0 h1=$H1 h2=$H2"

  wait_index_appear "$H0" 60 && wait_index_appear "$H2" 60 && wait_index_appear "$H1" 60 ||
    die "决策索引 60 秒内未收录三块"
}

run_baseline() { # run_baseline <标签> <文本输出>；断言取回 3 块
  local tag="$1"
  local text="$2"
  local resp="$EVID/${tag}_response.json"
  ask "$tag" "$PROMPT_TOKENS" 1 "$resp"
  response_text "$resp" "$text" || die "$tag 请求失败：$(cat "$resp")"
  capture_logs "$tag" "$EVID/${tag}_connector.log" || die "$tag 未见 scan 日志"
  has_line "$EVID/${tag}_connector.log" \
    "kvferry upstream scan request_id=[^ ]*$tag[^ ]* blocks=3 hit_blocks=3 miss_blocks=0" ||
    die "$tag 未命中 3 块"
  has_line "$EVID/${tag}_connector.log" \
    "kvferry upstream decision_segment request_id=[^ ]*$tag[^ ]* start_block=0 block_count=3 action=retrieve" ||
    die "$tag 未按取回 3 块裁决"
  has_line "$EVID/${tag}_connector.log" \
    "kvferry upstream done request_id=[^ ]*$tag[^ ]* completed=3 failed=0" ||
    die "$tag 取回未完成 3 块"
  grep -E "kvferry upstream scan request_id=[^ ]*$tag[^ ]* " "$EVID/${tag}_connector.log" | head -1
}

ensure_hole() { # 删除 H1 并等决策索引移除
  local rc=0
  index_contains "$H1" || rc=$?
  case "$rc" in
    0)
      ctl delete --block "$H1" >"$EVID/delete-h1.json" || die "删除 $H1 失败"
      ;;
    1)
      if wait_index_appear "$H1" 15; then
        # 上一次尝试重算后可能重新保存了 H1
        ctl delete --block "$H1" >"$EVID/delete-h1.json" || die "删除 $H1 失败"
      fi
      ;;
    *)
      die "读决策索引失败，无法确认洞位"
      ;;
  esac
  wait_index_drop "$H1" 60 || die "决策索引 60 秒内未移除 $H1"
  ctl verify --block "$H1" >"$EVID/verify-h1.json" || true
  grep -q '"status":"missing"' "$EVID/verify-h1.json" ||
    die "存储校验未返回 missing：$(cat "$EVID/verify-h1.json")"
  snapshot_blocks "$EVID/blocks_hole.txt"
}

run_hole() {
  local attempt tag text resp ok=0
  for attempt in 1 2; do
    local must=0
    [ "$attempt" -eq 2 ] && must=1
    tag="$RUN_ID-hole$attempt"
    text="$EVID/${tag}.txt"
    resp="$EVID/${tag}_response.json"

    ensure_hole
    log "带洞取回（第 $attempt 次，must_fetch=$must）"
    ask "$tag" "$PROMPT_TOKENS" "$must" "$resp"
    if ! response_text "$resp" "$text"; then
      log "带洞请求失败：$(cat "$resp")，重试"
      continue
    fi
    capture_logs "$tag" "$EVID/${tag}_connector.log" || {
      log "第 $attempt 次未见 scan 日志，重试"
      continue
    }
    if ! has_line "$EVID/${tag}_connector.log" \
      "kvferry upstream scan request_id=[^ ]*$tag[^ ]* blocks=3 hit_blocks=2 miss_blocks=1"; then
      log "第 $attempt 次扫描命中不符（期望 hit=2/miss=1），重试"
      continue
    fi
    if ! has_line "$EVID/${tag}_connector.log" \
      "kvferry upstream decision_segment request_id=[^ ]*$tag[^ ]* start_block=0 block_count=1 action=retrieve"; then
      log "第 $attempt 次无洞前 retrieve 段，重试"
      continue
    fi
    if ! has_line "$EVID/${tag}_connector.log" \
      "kvferry upstream decision_segment request_id=[^ ]*$tag[^ ]* start_block=2 block_count=1 action=retrieve"; then
      log "第 $attempt 次无洞后 retrieve 段，重试"
      continue
    fi
    if ! has_line "$EVID/${tag}_connector.log" \
      "kvferry upstream done request_id=[^ ]*$tag[^ ]* completed=2 failed=0"; then
      log "第 $attempt 次取回未完成 2 块，重试"
      continue
    fi
    ok=1
    echo "$tag" >"$EVID/.hole_tag"
    break
  done
  [ "$ok" -eq 1 ] || die "两次带洞取回均未达到验收口径"
}

compare_first_token() { # compare_first_token <基线响应> <带洞响应> <logprob 容差>
  python3 - "$1" "$2" "$3" <<'PY'
import json
import sys

base = json.load(open(sys.argv[1]))
hole = json.load(open(sys.argv[2]))
tol = float(sys.argv[3])
for name, item in (("baseline", base), ("hole", hole)):
    if not item.get("ok") or item.get("first_token") is None:
        print(f"{name} 响应无首 token 记录", file=sys.stderr)
        sys.exit(2)
if base["first_token"] != hole["first_token"]:
    print(f"首 token 不同：{base['first_token']!r} vs {hole['first_token']!r}", file=sys.stderr)
    sys.exit(1)
delta = abs(float(base["first_logprob"]) - float(hole["first_logprob"]))
print(json.dumps({
    "first_token": base["first_token"],
    "baseline_logprob": base["first_logprob"],
    "hole_logprob": hole["first_logprob"],
    "delta": delta,
}, ensure_ascii=False))
sys.exit(0 if delta <= tol else 1)
PY
}

main() {
  parse_args "$@"
  if [ -z "$RUN_ID" ]; then
    RUN_ID="e1-$(date +%Y%m%d-%H%M%S)"
  fi
  EVID="${KVFERRY_E2E_EVIDENCE_ROOT:-$HOME/.cache/kvferry/e2e}/$RUN_ID"
  mkdir -p "$EVID"

  preflight
  build_storagectl
  ctl stats >"$EVID/stats_before.json" || die "管理端点不可达：$ADMIN_ADDR"
  ensure_gateway

  python3 - "$RUN_ID" >"$EVID/prompt_tokens.json" <<'PY'
import hashlib
import json
import random
import sys

rng = random.Random(int.from_bytes(hashlib.sha256(sys.argv[1].encode()).digest(), "big"))
print(json.dumps(rng.sample(range(1000, 150000), 200)))
PY

  main_build

  log "基线请求（命中 3 块）"
  run_baseline "$RUN_ID-base1" "$EVID/baseline.txt"
  [ -n "$H1" ] || die "中间块标识为空"

  if [ "$CASE" = "baseline" ]; then
    # 搬运速率窗口 1 秒（D100）：首次取回刚结束就发同样的请求，窗口里的实测速率
    # 会把路径占用比例顶高（D173），决策按占用折算的取回耗时高过重算，第二次
    # 请求被判重算。等窗口排空再发，两次都是同一路径的取回。
    sleep 2
    run_baseline "$RUN_ID-base2" "$EVID/baseline2.txt"
    cmp -s "$EVID/baseline.txt" "$EVID/baseline2.txt" ||
      die "两次基线输出不一致"
    ctl stats >"$EVID/stats_after.json" || true
    local hash
    hash="$(sha256sum "$EVID/baseline.txt" | cut -d' ' -f1)"
    printf 'run_id=%s\ncase=%s\nh0=%s\nh1=%s\nh2=%s\nbaseline_hash=%s\ndiff=identical\nresult=ok\n' \
      "$RUN_ID" "$CASE" "$H0" "$H1" "$H2" "$hash" >"$EVID/summary.txt"
    log "baseline 通过：hit_blocks=3 diff=identical"
    echo "evidence=$EVID"
    exit 0
  fi

  run_hole

  local hole_tag
  hole_tag="$(cat "$EVID/.hole_tag")"
  local compare
  compare="$(compare_first_token "$EVID/${RUN_ID}-base1_response.json" "$EVID/${hole_tag}_response.json" "$FIRST_LOGPROB_TOL" 2>"$EVID/compare_error.txt")" ||
    die "带洞首 token 或 logprob 超出容差：$(cat "$EVID/compare_error.txt")"
  log "首 token 与 logprob 对比：$compare"

  ctl verify --block "$H0" >"$EVID/verify-h0.json" || true
  ctl verify --block "$H2" >"$EVID/verify-h2.json" || true
  snapshot_blocks "$EVID/blocks_after.txt"
  ctl stats >"$EVID/stats_after.json" || true

  local hole_hash base_hash token_repr delta
  hole_hash="$(sha256sum "$EVID/${hole_tag}.txt" | cut -d' ' -f1)"
  base_hash="$(sha256sum "$EVID/baseline.txt" | cut -d' ' -f1)"
  token_repr="$(python3 -c 'import json,sys; print(json.dumps(json.loads(sys.argv[1])["first_token"], ensure_ascii=False))' "$compare")"
  delta="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["delta"])' "$compare")"
  printf 'run_id=%s\ncase=%s\nengine_node=%s\nstorage_addr=%s\nadmin_addr=%s\nh0=%s\nh1=%s\nh2=%s\nbaseline_hash=%s\nhole_hash=%s\nhit_blocks=2\nmiss_blocks=1\nfirst_token=%s\nlogprob_delta=%s\ndiff=first_token_match\nresult=ok\n' \
    "$RUN_ID" "$CASE" "$ENGINE_NODE" "$STORAGE_ADDR" "$ADMIN_ADDR" \
    "$H0" "$H1" "$H2" "$base_hash" "$hole_hash" "$token_repr" "$delta" >"$EVID/summary.txt"

  cat "$EVID/summary.txt"
  echo "evidence=$EVID"
}

main "$@"
