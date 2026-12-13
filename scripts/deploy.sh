#!/usr/bin/env bash
# KVFerry 集群部署入口：一条命令完成清单渲染、应用、就绪等待、端口转发与
# 健康验证。渲染用 kubectl kustomize 读 deploy/overlays/<target>，应用与等待
# 逐资源执行；网关经 kubectl port-forward 转发到本地端口后做 /health 健康验证。
# 卸载与数据清理不在本脚本范围。
#
# 用法：
#   bash scripts/deploy.sh mock
#   bash scripts/deploy.sh real
#
# 退出码：0 成功，1 部署或健康验证失败，2 参数非法。
#
# 环境变量（可覆盖缺省）：
#   KVFERRY_DEPLOY_GATEWAY_LOCAL_PORT   网关本地转发端口，缺省 9000
#   KVFERRY_DEPLOY_WAIT_TIMEOUT_S       单资源就绪等待超时秒，缺省 600
#   KVFERRY_DEPLOY_HEALTH_TIMEOUT_S     健康验证超时秒，缺省 120
#   KVFERRY_CLUSTER_STORAGE_LOCAL_MEM   kvferry-storage-local 内存限额覆盖，缺省不
#                                       覆盖（沿用清单渲染值：real 16Gi、mock 1Gi）
set -euo pipefail

NAMESPACE="kvferry"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OVERLAY_DIR="$REPO_ROOT/deploy/overlays"
FORWARD_PID_FILE="/tmp/kvferry-deploy-port-forward.pid"
GATEWAY_LOCAL_PORT="${KVFERRY_DEPLOY_GATEWAY_LOCAL_PORT:-9000}"
WAIT_TIMEOUT_S="${KVFERRY_DEPLOY_WAIT_TIMEOUT_S:-600}"
HEALTH_TIMEOUT_S="${KVFERRY_DEPLOY_HEALTH_TIMEOUT_S:-120}"
STORAGE_LOCAL_MEM="${KVFERRY_CLUSTER_STORAGE_LOCAL_MEM:-}"

# 限额取值为 Kubernetes 资源量字符串，只接受整数加可选单位；不合法即按参数
# 非法退出，避免把任意串拼进 patch 载荷。
if [ -n "$STORAGE_LOCAL_MEM" ] && ! [[ "$STORAGE_LOCAL_MEM" =~ ^[0-9]+(Ki|Mi|Gi|Ti|Pi|Ei|k|M|G|T|P|E)?$ ]]; then
  echo "KVFERRY_CLUSTER_STORAGE_LOCAL_MEM 取值非法: $STORAGE_LOCAL_MEM（形如 16Gi）" >&2
  exit 2
fi

usage_exit() {
  cat >&2 <<'EOF'
用法: bash scripts/deploy.sh mock|real
EOF
  exit 2
}

[ $# -eq 1 ] || usage_exit
TARGET="$1"
case "$TARGET" in
  mock|real) ;;
  *) usage_exit ;;
esac

for tool in kubectl curl; do
  command -v "$tool" >/dev/null 2>&1 || { echo "$tool 不在 PATH" >&2; exit 1; }
done

echo "==> 渲染 deploy/overlays/$TARGET"
RENDERED="$(mktemp /tmp/kvferry-deploy-XXXXXX.yaml)"
trap 'rm -f "$RENDERED"' EXIT
kubectl kustomize --load-restrictor=LoadRestrictionsNone "$OVERLAY_DIR/$TARGET" > "$RENDERED"

echo "==> kubectl apply"
kubectl apply -f "$RENDERED"

# 限额覆盖放在 apply 之后、就绪等待之前：apply 会把限额拉回清单渲染值，
# 覆盖按容器名做战略合并，不依赖容器下标。
if [ -n "$STORAGE_LOCAL_MEM" ] &&
  kubectl -n "$NAMESPACE" get daemonset/kvferry-storage-local >/dev/null 2>&1; then
  echo "==> 覆盖 kvferry-storage-local 内存限额为 $STORAGE_LOCAL_MEM"
  kubectl -n "$NAMESPACE" patch daemonset kvferry-storage-local --type=strategic -p \
    "{\"spec\":{\"template\":{\"spec\":{\"containers\":[{\"name\":\"kvferry-storage\",\"resources\":{\"limits\":{\"memory\":\"$STORAGE_LOCAL_MEM\"}}}]}}}}"
fi

echo "==> 等待工作负载就绪（单资源超时 ${WAIT_TIMEOUT_S}s）"
for resource in \
  daemonset/kvferry-storage-local \
  daemonset/kvferry-storage-remote \
  deployment/kvferry-decision \
  deployment/kvferry-gateway \
  statefulset/kvferry-replica-mock \
  statefulset/kvferry-replica; do
  # 两个 overlay 的资源集不同：清单里不存在的资源跳过，存在的逐个等 rollout。
  if kubectl -n "$NAMESPACE" get "$resource" >/dev/null 2>&1; then
    kubectl -n "$NAMESPACE" rollout status "$resource" --timeout="${WAIT_TIMEOUT_S}s"
  fi
done

echo "==> 端口转发网关 svc/kvferry-gateway 到本地 :$GATEWAY_LOCAL_PORT"
if [ -f "$FORWARD_PID_FILE" ] && kill -0 "$(cat "$FORWARD_PID_FILE")" 2>/dev/null; then
  kill "$(cat "$FORWARD_PID_FILE")" 2>/dev/null || true
  sleep 1
fi
kubectl -n "$NAMESPACE" port-forward svc/kvferry-gateway "$GATEWAY_LOCAL_PORT":9000 >/dev/null 2>&1 &
FORWARD_PID=$!
echo "$FORWARD_PID" > "$FORWARD_PID_FILE"

echo "==> 健康验证 http://127.0.0.1:$GATEWAY_LOCAL_PORT/health"
DEADLINE=$(( $(date +%s) + HEALTH_TIMEOUT_S ))
until curl -sf -o /dev/null "http://127.0.0.1:$GATEWAY_LOCAL_PORT/health"; do
  if [ "$(date +%s)" -ge "$DEADLINE" ]; then
    echo "健康验证超时：网关 /health 在 ${HEALTH_TIMEOUT_S}s 内未返回 200" >&2
    exit 1
  fi
  sleep 2
done

echo "部署完成：target=$TARGET namespace=$NAMESPACE 网关 http://127.0.0.1:$GATEWAY_LOCAL_PORT"
echo "端口转发进程 pid=$(cat "$FORWARD_PID_FILE")，停止转发执行 kill $(cat "$FORWARD_PID_FILE")"