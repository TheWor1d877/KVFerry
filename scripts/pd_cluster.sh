#!/usr/bin/env bash
# PD 双池最小集群形态的拉起 / 收摊脚本（本机 kind 集群接入闸门用）。
#
# 与 scripts/cluster.sh 分工：cluster.sh 负责建集群、构建导入镜像、apply real
# 层的单池与四组件；本脚本只在 real 层已就位的前提下，切换 PD 形态——把单池
# kvferry-replica 缩到 0、清空存储、apply deploy/overlays/pd 渲染出的 P、D 两个
# 引擎，并支持回滚（down 删 PD、把 kvferry-replica 恢复为 1）。
#
# 本脚本只改运行期对象与 /tmp 产物，不做任何 rm -rf、不动仓库源码。存储复位端点
# 的端口从集群内清单 / 本仓库清单读出，不硬编码猜测：优先活对象 containerPort，
# 退回解析本地清单 --admin-listen。管理端点只绑 Pod 回环（D316），复位经
# kubectl port-forward 逐 Pod 调用，token 从 Secret kvferry-storage-auth 读出。
#
# 用法：bash scripts/pd_cluster.sh render|up|down|status
#   render  渲染 PD overlay 到 /tmp/kvferry-pd.yaml 并自检关键键是否齐备；
#   up      缩单池→清存储→apply PD→等两引擎 /health 就绪；
#   down    删 PD 清单→把 kvferry-replica 恢复为 1；
#   status  打印 PD 两 Pod 的所在节点、宿主机显存占用与引擎日志里 connector 注册行。
# 命名空间缺省 kvferry，KVFERRY_NAMESPACE 可覆盖；就绪等待秒数缺省 1200（fp8
# 冷启动 + 单机共享显存偏慢），KVFERRY_PD_READY_TIMEOUT_S 可覆盖。
set -euo pipefail

NAMESPACE="${KVFERRY_NAMESPACE:-kvferry}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PD_DIR="$REPO_ROOT/deploy/overlays/pd"
RENDERED="/tmp/kvferry-pd.yaml"
READY_TIMEOUT_S="${KVFERRY_PD_READY_TIMEOUT_S:-1200}"
SINGLE_POOL_STABLESET="kvferry-replica"
SINGLE_POOL_REPLICAS=1

die() { echo "pd_cluster: $1" >&2; exit 1; }

note() { echo "pd_cluster: $1"; }

usage() {
  echo "用法: bash scripts/pd_cluster.sh render|up|down|status" >&2
  exit 2
}

# render_pd 渲染 PD overlay 到 RENDERED：deploy/ 平铺、overlay 引 root 外 base
# 文件，需放行限制，与 scripts/cluster.sh 同口径。
render_pd() {
  kubectl kustomize --load-restrictor=LoadRestrictionsNone "$PD_DIR" > "$RENDERED" \
    || die "渲染 deploy/overlays/pd 失败"
}

# self_check 校验渲染产物关键键齐备：MultiConnector、两处 transfer_mode、
# kv_producer、kv_consumer 各至少命中，缺任一项即判定模板被改坏。
self_check() {
  local mc tm kp kc
  mc="$(grep -c "MultiConnector" "$RENDERED" || true)"
  tm="$(grep -c "transfer_mode" "$RENDERED" || true)"
  kp="$(grep -c "kv_producer" "$RENDERED" || true)"
  kc="$(grep -c "kv_consumer" "$RENDERED" || true)"
  note "自检命中 MultiConnector=$mc transfer_mode=$tm kv_producer=$kp kv_consumer=$kc"
  [ "$mc" -ge 1 ] || die "渲染产物缺 MultiConnector"
  [ "$tm" -ge 2 ] || die "渲染产物 transfer_mode 命中不足两处（P、D 各一）"
  [ "$kp" -ge 1 ] || die "渲染产物缺 kv_producer（P 侧 Nixl）"
  [ "$kc" -ge 1 ] || die "渲染产物缺 kv_consumer（D 侧 Nixl）"
}

# storage_admin_port 取存储复位管理端口（admin）：优先读活对象 DaemonSet 声明的
# admin containerPort；读不到时退回解析本仓库清单的 --admin-listen，仍属清单口径。
storage_admin_port() {
  local port=""
  port="$(kubectl get daemonset kvferry-storage-local -n "$NAMESPACE" \
    -o jsonpath='{.spec.template.spec.containers[?(@.name=="kvferry-storage")].ports[?(@.name=="admin")].containerPort}' \
    2>/dev/null || true)"
  if [ -z "$port" ]; then
    port="$(kubectl get daemonset kvferry-storage-remote -n "$NAMESPACE" \
      -o jsonpath='{.spec.template.spec.containers[?(@.name=="kvferry-storage")].ports[?(@.name=="admin")].containerPort}' \
      2>/dev/null || true)"
  fi
  if [ -z "$port" ]; then
    # 清单解析退回：抓 --admin-listen 下一行的 ":PORT"。
    port="$(grep -A1 -- "--admin-listen" \
      "$REPO_ROOT/deploy/storage-local-daemonset.yaml" 2>/dev/null \
      | tr -d ' "' | grep -o ':[0-9]\{2,5\}' | head -1 | tr -d ':')" || true
  fi
  [ -n "$port" ] || die "无法从清单或活对象确定存储 admin 端口"
  echo "$port"
}

# storage_admin_pods 列全部存储 Pod 名：local 与 remote 两组 DaemonSet 的 Pod
# 都要清，因 PD 两引擎按所在节点的 :9100 写。
storage_admin_pods() {
  local app pod
  for app in kvferry-storage-local kvferry-storage-remote; do
    for pod in $(kubectl get pods -n "$NAMESPACE" -l "app=$app" \
      -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null); do
      [ -n "$pod" ] && echo "$pod"
    done
  done
}

# storage_admin_token 从 Secret 读管理端点 token（D316）；管理端点始终鉴权，
# token 为空时复位必然 401，直接报错。
storage_admin_token() {
  local token
  token="$(kubectl -n "$NAMESPACE" get secret kvferry-storage-auth \
    -o jsonpath='{.data.token}' 2>/dev/null | base64 -d 2>/dev/null || true)"
  [ -n "$token" ] || die "Secret kvferry-storage-auth 缺 token，无法调用存储管理端点"
  echo "$token"
}

# reset_storage 逐 Pod 经 port-forward 调 POST /admin/reset（D316）：管理端点只绑
# Pod 回环，不能从节点地址直连。调用前单池已缩到 0；复位失败仅告警不中断，
# 交主对话排查（脏块风险已在提示里说明）。
reset_storage() {
  local port pods pod token local_port pid i
  port="$(storage_admin_port)"
  pods="$(storage_admin_pods)"
  token="$(storage_admin_token)"
  [ -n "$pods" ] || die "未发现可复位的存储 Pod（real 层是否已拉起？）"
  local_port="${KVFERRY_STORAGE_ADMIN_LOCAL_PORT:-19102}"
  note "将清空存储：admin 端口 $port，目标 Pod："
  echo "$pods" | sed 's/^/  - /'
  for pod in $pods; do
    note "  POST http://127.0.0.1:$local_port/admin/reset（pod/$pod）"
    kubectl -n "$NAMESPACE" port-forward "pod/$pod" "$local_port:$port" >/dev/null 2>&1 &
    pid=$!
    for i in $(seq 1 20); do
      (echo >/dev/tcp/127.0.0.1/"$local_port") >/dev/null 2>&1 && break
      sleep 0.5
    done
    if command -v curl >/dev/null 2>&1; then
      curl -fsS -X POST -H "Authorization: Bearer $token" \
        "http://127.0.0.1:$local_port/admin/reset" && echo ||
        note "  警告：$pod 复位请求失败，检查存储 Pod 日志"
    else
      kubectl run kvferry-pd-reset --rm -i --restart=Never -n "$NAMESPACE" \
        --image=vllm/vllm-openai:v0.34.0 --image-pull-policy=IfNotPresent -- \
        python3 -c "import urllib.request;print(urllib.request.urlopen(urllib.request.Request('http://127.0.0.1:$local_port/admin/reset',method='POST',headers={'Authorization':'Bearer $token'})).read().decode())" \
        || note "  警告：$pod 复位请求失败"
    fi
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
}

# scale_single_pool 幂等设单池副本数，打印现状。
scale_single_pool() { # scale_single_pool <副本数>
  local n="$1"
  if ! kubectl get statefulset "$SINGLE_POOL_STABLESET" -n "$NAMESPACE" >/dev/null 2>&1; then
    note "未找到 StatefulSet/$SINGLE_POOL_STABLESET，跳过缩放（real 层未拉起或已改名）"
    return 0
  fi
  note "将 $SINGLE_POOL_STABLESET 副本设为 $n，当前现状："
  kubectl get pods -n "$NAMESPACE"
  kubectl scale statefulset "$SINGLE_POOL_STABLESET" -n "$NAMESPACE" --replicas="$n" \
    || die "缩放 $SINGLE_POOL_STABLESET 失败"
}

# wait_pd_ready 等 P、D 两引擎 Pod Ready：readinessProbe 与 startupProbe 均打
# /health，Pod Ready 即 /health 就绪，无需额外 exec（引擎镜像不保证带 wget/curl）。
wait_pd_ready() {
  local role
  for role in prefill decode; do
    note "等待 PD 引擎就绪（/health）：kvferry.io/pd-role=$role"
    kubectl wait --for=condition=Ready pods -n "$NAMESPACE" \
      -l "app=kvferry-pd,kvferry.io/pd-role=$role" \
      --timeout="${READY_TIMEOUT_S}s" \
      || die "kvferry.io/pd-role=$role 未在 ${READY_TIMEOUT_S}s 内 Ready，看 pd_cluster status 与 kubectl logs"
  done
}

cmd_render() {
  note "渲染 PD overlay 到 $RENDERED 并自检"
  render_pd
  self_check
  note "render 通过：$RENDERED"
}

cmd_up() {
  note "up 流程：缩单池→清存储→apply PD→等就绪"
  command -v kubectl >/dev/null 2>&1 || die "缺 kubectl"
  render_pd
  self_check
  scale_single_pool 0
  reset_storage
  note "apply PD 清单 $RENDERED"
  kubectl apply -f "$RENDERED" || die "apply PD 失败"
  wait_pd_ready
  note "PD 拉起完成，节点与显存看 status 子命令"
  kubectl get pods -n "$NAMESPACE" -l app=kvferry-pd -o wide
}

cmd_down() {
  note "down 流程：删 PD 清单→恢复单池副本"
  command -v kubectl >/dev/null 2>&1 || die "缺 kubectl"
  if [ -f "$RENDERED" ]; then
    note "删除 PD 清单 $RENDERED"
    kubectl delete -f "$RENDERED" --ignore-not-found
  else
    note "$RENDERED 不存在，重新渲染后删除 PD 资源"
    render_pd
    kubectl delete -f "$RENDERED" --ignore-not-found
  fi
  scale_single_pool "$SINGLE_POOL_REPLICAS"
  note "PD 收摊完成"
}

# pd_status 打印 PD 两 Pod 所在节点、宿主机显存、引擎日志 connector 注册行。
cmd_status() {
  note "PD Pod 所在节点与状态："
  kubectl get pods -n "$NAMESPACE" -l app=kvferry-pd -o wide || true
  echo
  note "宿主机显存占用（nvidia-smi，单机一张物理卡反映 P+D 合计）："
  if command -v nvidia-smi >/dev/null 2>&1; then
    nvidia-smi --query-gpu=memory.used,memory.total,utilization.gpu --format=csv 2>/dev/null || true
    nvidia-smi --query-compute-apps=pid,used_memory --format=csv 2>/dev/null || true
  else
    note "  宿主机无 nvidia-smi，跳过显存查询"
  fi
  echo
  local role pod
  for role in prefill decode; do
    pod="$(kubectl get pods -n "$NAMESPACE" -l "app=kvferry-pd,kvferry.io/pd-role=$role" \
      -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
    [ -n "$pod" ] || { note "connector 注册日志（$role）：Pod 未找到"; continue; }
    note "connector 注册相关日志（$role / $pod）："
    kubectl logs -n "$NAMESPACE" "$pod" --tail=400 2>/dev/null \
      | grep -iE "connector|nixl|multiconnector|register|hybrid|kv.?transfer" \
      || note "  （近 400 行无匹配，或容器未起）"
    echo
  done
}

main() {
  [ $# -ge 1 ] || usage
  case "$1" in
    render) cmd_render ;;
    up)     cmd_up ;;
    down)   cmd_down ;;
    status) cmd_status ;;
    *)      usage ;;
  esac
}

main "$@"
