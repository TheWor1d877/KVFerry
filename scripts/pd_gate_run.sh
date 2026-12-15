#!/usr/bin/env bash
# PD 闸门实测：port-forward 把 kind-kvferry-pd 集群的 P、D 两引擎转到本地端口，
# 用 scripts/pd_router.py 跑冷/热两轮（热轮带不经 PD 的对照段），合并写
# /tmp/kvferry-pd-evidence/gate.json。
#
# 只读取集群，不创建集群、不改任何集群对象。context 不存在即明确报错退出。
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONTEXT="${KVFERRY_PD_CONTEXT:-kind-kvferry-pd}"
NAMESPACE="${KVFERRY_PD_NAMESPACE:-kvferry-pd}"
EVIDENCE_DIR="${KVFERRY_PD_EVIDENCE_DIR:-/tmp/kvferry-pd-evidence}"
P_LOCAL_PORT="${KVFERRY_PD_P_LOCAL_PORT:-8100}"
D_LOCAL_PORT="${KVFERRY_PD_D_LOCAL_PORT:-8101}"
MODEL="${KVFERRY_PD_MODEL:-Qwen/Qwen3-1.7B}"
P_APP="${KVFERRY_PD_P_APP:-kvferry-engine-p}"
D_APP="${KVFERRY_PD_D_APP:-kvferry-engine-d}"
ENGINE_PORT="${KVFERRY_PD_ENGINE_PORT:-8000}"
# 缺省 prompt 必须长于两个满块（vLLM 块大小 64 token）：块哈希只在块边界产出，
# 短于一块的请求 KVFerry 拿不到哈希，既不查也不传，判据②③ 就没有被测到。
PROMPT="${KVFERRY_PD_PROMPT:-KVFerry 把 vLLM 的 KV 缓存外置成存储池，命中时按块取回，未命中时整请求重算并上传满块。PD 两段部署里，预填池同时挂 KVFerry 与 Nixl 两个连接器，Nixl 负责把预填好的块交给解码池，KVFerry 负责跨请求的块复用。现在请你只做一件事：用一句话说明在一个前缀已经命中外置存储的请求里，Nixl 的块交付和 KVFerry 的块取回谁先发生，以及为什么。以下是补充材料，请一并读入作为上下文，不要复述。材料一：vLLM 的调度器每步为请求分配整数块，块大小取缓存粒度与哈希粒度的较大者，请求的块哈希按块序链式计算，只有满块才有哈希，因此短于一块的 prompt 不产生任何块哈希，也不会进外置存储。材料二：多连接器把命中查询按注册顺序下发，前一个连接器报出的外部 token 数会成为后一个连接器的已计算前缀起点，后一个连接器就拿不到重算机会，这就是判定命中归属的依据。材料三：解码池只挂消费端连接器，它不做预填，收到远端块之后直接从最后一个 prompt token 之后开始解码，首 token 的概率来自这一次解码步。材料四：租约到期前预填池的块要保持可取，消费端在注册看门狗超时后会放弃等待并按中止处理。材料五：跨机取回要先向决策服务登记块归属，归属表按副本与节点组织，取回侧按段裁决从哪个节点拉哪一段。}"
FORWARD_READY_S="${KVFERRY_PD_FORWARD_READY_S:-30}"
ROUTER_TIMEOUT_S="${KVFERRY_PD_ROUTER_TIMEOUT_S:-600}"

die() { echo "pd_gate_run: $1" >&2; exit 1; }
note() { echo "pd_gate_run: $1"; }

command -v kubectl >/dev/null 2>&1 || die "缺 kubectl"
[ -x "$REPO_ROOT/.venv/bin/python" ] || die "缺 $REPO_ROOT/.venv/bin/python"

kubectl config get-contexts -o name | grep -qx "$CONTEXT" \
  || die "kubectl context '$CONTEXT' 不存在；PD 集群由并行代理创建（kind create cluster --name kvferry-pd 后 apply deploy/overlays/pd），本脚本不创建集群"

pod_of_app() {
  local app="$1"
  kubectl --context "$CONTEXT" -n "$NAMESPACE" get pods \
    -l "app=$app" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true
}

P_POD="$(pod_of_app "$P_APP")"
D_POD="$(pod_of_app "$D_APP")"
{ [ -n "$P_POD" ] && [ -n "$D_POD" ]; } \
  || die "context $CONTEXT 的 namespace $NAMESPACE 内未同时找到 app=$P_APP 与 app=$D_APP 的引擎 Pod（P=$P_POD D=$D_POD）；KVFERRY_PD_P_APP / KVFERRY_PD_D_APP 可覆盖标签，本脚本不创建集群"
note "P Pod=$P_POD，D Pod=$D_POD"

# 引擎鉴权（deploy/pd 给两引擎注入 VLLM_API_KEY）：从集群 Secret 读 Bearer 凭据，
# pd_router.py 经 KVFERRY_PD_ENGINE_API_KEY 取值；Secret 缺失时留空，由引擎 401 显式失败。
ENGINE_API_KEY="$(kubectl --context "$CONTEXT" -n "$NAMESPACE" get secret \
  kvferry-engine-api-key -o jsonpath='{.data.api-key}' 2>/dev/null | base64 -d || true)"
export KVFERRY_PD_ENGINE_API_KEY="$ENGINE_API_KEY"

mkdir -p "$EVIDENCE_DIR"
note "port-forward P→127.0.0.1:$P_LOCAL_PORT，D→127.0.0.1:$D_LOCAL_PORT"
kubectl --context "$CONTEXT" -n "$NAMESPACE" port-forward "pod/$P_POD" \
  "$P_LOCAL_PORT:$ENGINE_PORT" >"$EVIDENCE_DIR/port-forward-p.log" 2>&1 &
P_FWD_PID=$!
kubectl --context "$CONTEXT" -n "$NAMESPACE" port-forward "pod/$D_POD" \
  "$D_LOCAL_PORT:$ENGINE_PORT" >"$EVIDENCE_DIR/port-forward-d.log" 2>&1 &
D_FWD_PID=$!
cleanup() { kill "$P_FWD_PID" "$D_FWD_PID" 2>/dev/null || true; }
trap cleanup EXIT

wait_port() { # wait_port <端口>
  local port="$1" waited=0
  while [ "$waited" -lt "$FORWARD_READY_S" ]; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
      return 0
    fi
    sleep 1
    waited=$((waited + 1))
  done
  return 1
}
wait_port "$P_LOCAL_PORT" || die "P port-forward 未在 ${FORWARD_READY_S}s 内就绪，看 $EVIDENCE_DIR/port-forward-p.log"
wait_port "$D_LOCAL_PORT" || die "D port-forward 未在 ${FORWARD_READY_S}s 内就绪，看 $EVIDENCE_DIR/port-forward-d.log"

P_URL="http://127.0.0.1:$P_LOCAL_PORT/v1"
D_URL="http://127.0.0.1:$D_LOCAL_PORT/v1"

note "冷轮（首轮，含不经 PD 的对照段）"
"$REPO_ROOT/.venv/bin/python" "$REPO_ROOT/scripts/pd_router.py" \
  --p-url "$P_URL" --d-url "$D_URL" --baseline-url "$D_URL" \
  --model "$MODEL" --prompt "$PROMPT" --max-tokens 16 --temperature 0 --logprobs 1 \
  --timeout-s "$ROUTER_TIMEOUT_S" --out "$EVIDENCE_DIR/cold.json"

note "热轮（同 prompt 第二轮，验证 KVFerry 命中接管加载）"
"$REPO_ROOT/.venv/bin/python" "$REPO_ROOT/scripts/pd_router.py" \
  --p-url "$P_URL" --d-url "$D_URL" \
  --model "$MODEL" --prompt "$PROMPT" --max-tokens 16 --temperature 0 --logprobs 1 \
  --timeout-s "$ROUTER_TIMEOUT_S" --out "$EVIDENCE_DIR/hot.json"

"$REPO_ROOT/.venv/bin/python" - "$EVIDENCE_DIR" <<'PY'
import json
import sys

evidence = sys.argv[1]
with open(f"{evidence}/cold.json", encoding="utf-8") as handle:
    cold = json.load(handle)
with open(f"{evidence}/hot.json", encoding="utf-8") as handle:
    hot = json.load(handle)
merged = {
    "summary": {
        "cold_prefill_tokens": cold.get("prefill_tokens"),
        "cold_decode_first_token_id": cold.get("decode_first_token_id"),
        "cold_baseline_first_token_id": cold["stages"]
        .get("baseline", {})
        .get("first_token_id"),
        "hot_prefill_tokens": hot.get("prefill_tokens"),
        "hot_decode_first_token_id": hot.get("decode_first_token_id"),
    },
    "cold": cold,
    "hot": hot,
}
path = f"{evidence}/gate.json"
with open(path, "w", encoding="utf-8") as handle:
    json.dump(merged, handle, ensure_ascii=False, indent=2)
print(f"pd_gate_run: 合并结果写入 {path}")
summary = merged["summary"]
print(
    "pd_gate_run: 冷轮 prefill_tokens=%s 首 token=%s｜对照首 token=%s"
    "｜热轮 prefill_tokens=%s 首 token=%s"
    % (
        summary["cold_prefill_tokens"],
        summary["cold_decode_first_token_id"],
        summary["cold_baseline_first_token_id"],
        summary["hot_prefill_tokens"],
        summary["hot_decode_first_token_id"],
    )
)
PY

note "闸门实测完成：$EVIDENCE_DIR/gate.json（cold.json / hot.json 为分段原始结果）"
