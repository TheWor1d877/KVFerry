#!/usr/bin/env bash
# 一键拉起脚本（D193、D194）：up 按环境前置检查、kind 集群创建、镜像构建与
# 导入、清单渲染、apply、就绪等待的顺序拉起四组件；down 删除目标集群；
# check 渲染 deploy/overlays/mock 并校验四类资源齐备与镜像标签一致，不访问
# 集群。退出码取三值：0 全部阶段成功，1 前置工具缺失或任一阶段失败，2 参数
# 非法（D193）。重复执行 up 按复用处理（D194）。
#
# 用法：bash scripts/kind_up.sh up|down|check [--cluster <名称>]
# 集群名缺省 kvferry-dev；kind 节点镜像可用环境变量 KIND_NODE_IMAGE 覆盖
# （拉取加速由 docker daemon 的 registry-mirrors 处理，脚本不写镜像站域名）。
set -euo pipefail

CLUSTER_NAME="kvferry-dev"
READY_TIMEOUT_S=300
NAMESPACE="kvferry"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# deploy/ 现状为平铺结构，overlay 引 root 外的 base 清单文件需要放行限制；
# 渲染产物为四组件叠加清单（D197、D202）。
RENDER_CMD=(kubectl kustomize --load-restrictor=LoadRestrictionsNone "$REPO_ROOT/deploy/overlays/mock")
IMAGE_PREFIX="ghcr.io/thewor1d877/kvferry"
# 四组件镜像名与构建入口文件一一对应（D193）。
COMPONENTS=(kvferry-gateway kvferry-decision kvferry-storage kvferry-replica-mock)

KIND_CONFIG_TMP=""
RENDER_TMP=""

cleanup() {
  [ -n "$KIND_CONFIG_TMP" ] && rm -f "$KIND_CONFIG_TMP"
  [ -n "$RENDER_TMP" ] && rm -f "$RENDER_TMP"
}
trap cleanup EXIT

die_stage() { # die_stage <阶段名> <信息>
  echo "kind_up: 阶段「$1」失败：$2" >&2
  exit 1
}

usage() {
  echo "用法: bash scripts/kind_up.sh up|down|check [--cluster <名称>]" >&2
}

usage_exit() { # usage_exit <退出码>
  usage
  exit "$1"
}

parse_args() { # parse_args <args...>；ACTION 设为子命令名
  ACTION=""
  while [ $# -gt 0 ]; do
    case "$1" in
      up | down | check)
        [ -z "$ACTION" ] || usage_exit 2
        ACTION="$1"
        shift
        ;;
      --cluster)
        [ $# -ge 2 ] || usage_exit 2
        CLUSTER_NAME="$2"
        shift 2
        ;;
      *)
        usage_exit 2
        ;;
    esac
  done
  [ -n "$ACTION" ] || usage_exit 2
}

# read_new_tag 从 kustomization.yaml 读指定镜像的 newTag（D193：tag 取 images
# 块的 newTag），读不到输出空串。
read_new_tag() { # read_new_tag <文件> <镜像全名>
  grep -A1 "name: $2\$" "$1" 2>/dev/null | awk '/newTag:/{print $2; exit}'
}

# stage_prereqs 检查 kind、kubectl、docker 可执行，任一缺失打印缺失工具名
# 并以退出码 1 结束（D193），集群与清单不发生任何变化。
stage_prereqs() {
  local missing=()
  local tool
  for tool in kind kubectl docker; do
    command -v "$tool" >/dev/null 2>&1 || missing+=("$tool")
  done
  if [ "${#missing[@]}" -gt 0 ]; then
    echo "kind_up: 缺失工具: ${missing[*]}" >&2
    exit 1
  fi
}

# stage_cluster 复用或创建集群（D193、D194）：kind get clusters 已列出目标
# 集群名时跳过创建；未列出时按 1 控制面加 2 worker 的多节点拓扑创建，创建
# 失败以退出码 1 结束，残留集群用 down 清理后重跑。
stage_cluster() {
  if kind get clusters | grep -qx "$CLUSTER_NAME"; then
    echo "kind_up: 复用现有集群 $CLUSTER_NAME（D194）"
    return 0
  fi
  KIND_CONFIG_TMP="$(mktemp)"
  cat > "$KIND_CONFIG_TMP" <<'EOF'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
  - role: worker
EOF
  if [ -n "${KIND_NODE_IMAGE:-}" ]; then
    kind create cluster --name "$CLUSTER_NAME" --config "$KIND_CONFIG_TMP" \
      --image "$KIND_NODE_IMAGE" >/dev/null \
      || die_stage "集群创建" "kind create cluster 失败，可用 down 子命令清理后重跑"
  else
    kind create cluster --name "$CLUSTER_NAME" --config "$KIND_CONFIG_TMP" >/dev/null \
      || die_stage "集群创建" "kind create cluster 失败，可用 down 子命令清理后重跑"
  fi
  prepare_data_dirs
}

# prepare_data_dirs 在每个 kind 节点建存储数据目录并属主改为容器内运行用户
# （uid 10001）：存储节点 hostPath 挂 /var/lib/kvferry（D55），kubelet 以 root
# 建 DirectoryOrCreate 目录后容器内非 root 用户不可写，kind 开发集群按此预备
# 运行时目录；mkdir 与 chown 都幂等，重复执行无害（D194）。目录预备后执行
# 表库种子（D208）。
prepare_data_dirs() {
  local node
  for node in $(kind get nodes --name "$CLUSTER_NAME"); do
    docker exec "$node" mkdir -p /var/lib/kvferry \
      || die_stage "集群创建" "节点 $node 数据目录创建失败"
    docker exec "$node" chown 10001:10001 /var/lib/kvferry \
      || die_stage "集群创建" "节点 $node 数据目录属主设置失败"
  done
  seed_cost_tables
}

# seed_cost_tables 把宿主机表库源的最新版本目录复制进每个 kind 节点的
# /var/lib/kvferry/tables，决策 Pod 经 hostPath 挂载（D208）：表源路径取环境
# 变量 KVFERRY_COST_TABLE_SRC，缺省 ~/kvferry-bench/data/tables；版本目录取
# 字典序最新，与决策装载口径一致（D30）。表源缺失时打印警告跳过，决策 Pod
# 因缺表启动退出属 D123 行为。复制前清空同名版本目录，重复执行幂等（D194）。
seed_cost_tables() {
  local src="${KVFERRY_COST_TABLE_SRC:-$HOME/kvferry-bench/data/tables}"
  local latest
  latest="$(ls -1 "$src" 2>/dev/null | sort | tail -1)"
  if [ -z "$latest" ] || [ ! -d "$src/$latest" ]; then
    echo "kind_up: 警告：表库源 $src 无可用版本目录，跳过表库种子，决策 Pod 将因缺表退出（D123）" >&2
    return 0
  fi
  local node
  for node in $(kind get nodes --name "$CLUSTER_NAME"); do
    docker exec "$node" mkdir -p /var/lib/kvferry/tables \
      || die_stage "集群创建" "节点 $node 表库目录创建失败"
    docker exec "$node" rm -rf "/var/lib/kvferry/tables/$latest" \
      || die_stage "集群创建" "节点 $node 旧表版本清理失败"
    docker cp "$src/$latest" "$node:/var/lib/kvferry/tables/" \
      || die_stage "集群创建" "节点 $node 表库复制失败"
  done
  echo "kind_up: 表库版本 $latest 已复制进节点（D208）"
}

# stage_images 按四个 Dockerfile 构建四组件镜像并导入目标集群（D193）：tag
# 取 kustomization images 块的 newTag，构建或导入失败以退出码 1 结束，已导入
# 的镜像保留；同名同标签重复导入按覆盖处理不报错（D194）。
stage_images() {
  local comp kfile tag image dockerfile
  for comp in "${COMPONENTS[@]}"; do
    if [ "$comp" = "kvferry-replica-mock" ]; then
      kfile="$REPO_ROOT/deploy/overlays/mock/kustomization.yaml"
    else
      kfile="$REPO_ROOT/deploy/kustomization.yaml"
    fi
    tag="$(read_new_tag "$kfile" "$IMAGE_PREFIX/$comp")"
    [ -n "$tag" ] || die_stage "镜像构建与导入" "$IMAGE_PREFIX/$comp 的 newTag 读取失败"
    image="$IMAGE_PREFIX/$comp:$tag"
    dockerfile="$REPO_ROOT/deploy/Dockerfile.${comp#kvferry-}"
    echo "kind_up: 构建镜像 $image"
    docker build -q -f "$dockerfile" -t "$image" "$REPO_ROOT" >/dev/null \
      || die_stage "镜像构建与导入" "docker build $dockerfile 失败"
    kind load docker-image "$image" --name "$CLUSTER_NAME" >/dev/null \
      || die_stage "镜像构建与导入" "kind load $image 失败"
  done
}

# stage_apply 渲染 overlay 并 apply（D193）：渲染失败（清单引用缺失、YAML
# 非法）以退出码 1 结束，apply 不产生变更；命名空间不存在时先幂等创建。
stage_apply() {
  RENDER_TMP="$(mktemp)"
  "${RENDER_CMD[@]}" > "$RENDER_TMP" \
    || die_stage "清单渲染与 apply" "kubectl kustomize 渲染失败"
  kubectl get namespace "$NAMESPACE" >/dev/null 2>&1 \
    || kubectl create namespace "$NAMESPACE" >/dev/null \
    || die_stage "清单渲染与 apply" "创建命名空间 $NAMESPACE 失败"
  kubectl apply -f "$RENDER_TMP" >/dev/null \
    || die_stage "清单渲染与 apply" "kubectl apply 失败"
}

# wait_http 就绪窗口内轮询容器内 HTTP 端点到 200（D193）：网关 GET /health
# （D23）、决策 GET /healthz（D87，经 -admin-listen :9201 注入的管理端点，
# D203）。超时以退出码 1 结束，已 apply 的资源保留现场（D194）。
wait_http() { # wait_http <deadline> <deployment> <容器端口> <路径>
  local deadline="$1" deploy="$2" port="$3" path="$4"
  while [ "$SECONDS" -lt "$deadline" ]; do
    if kubectl exec -n "$NAMESPACE" "deploy/$deploy" -- \
      wget -qO- "http://127.0.0.1:$port$path" >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  die_stage "就绪等待" "$deploy$path 未在 ${READY_TIMEOUT_S}s 内返回 200"
}

# stage_wait 等四类 Pod 全部 Ready，再轮询两个 HTTP 端点到 200（D193）；全部
# 就绪后打印各组件地址并以退出码 0 结束。
stage_wait() {
  local deadline=$((SECONDS + READY_TIMEOUT_S))
  local remain=$((deadline - SECONDS))
  kubectl wait --for=condition=Ready pods --all -n "$NAMESPACE" \
    --timeout="${remain}s" >/dev/null \
    || die_stage "就绪等待" "四类 Pod 未在 ${READY_TIMEOUT_S}s 内全部 Ready，已 apply 的资源保留现场"
  wait_http "$deadline" kvferry-gateway 9000 /health
  wait_http "$deadline" kvferry-decision 9201 /healthz
  echo "kind_up: 四组件就绪"
  kubectl get svc,pods -n "$NAMESPACE" -o wide
}

# stage_down 删除目标集群；对不存在的集群名直接以 0 返回（D194）。
stage_down() {
  if kind get clusters | grep -qx "$CLUSTER_NAME"; then
    kind delete cluster --name "$CLUSTER_NAME" >/dev/null \
      || die_stage "集群删除" "kind delete cluster 失败"
    echo "kind_up: 已删除集群 $CLUSTER_NAME"
  fi
}

# check_resource 判渲染产物里指定 kind 与 name 的资源齐备（D193）。
check_resource() { # check_resource <渲染文件> <kind> <name>
  awk -v kind="$2" -v name="$3" '
    BEGIN { ok = 0; ink = 0 }
    /^[[:space:]]*-?[[:space:]]*(apiVersion|kind):/ {
      if ($0 ~ /kind:/) { ink = ($0 ~ ("kind:[[:space:]]*" kind "$")) }
    }
    ink && /^[[:space:]]*name:[[:space:]]*/ {
      n = $0; sub(/^[[:space:]]*name:[[:space:]]*/, "", n)
      if (n == name) { ok = 1; exit }
    }
    END { exit !ok }
  ' "$1"
}

# stage_check 渲染 overlay 并校验四类资源齐备与镜像标签一致，不访问集群
# （D193）；校验失败以退出码 1 结束。
stage_check() {
  RENDER_TMP="$(mktemp)"
  "${RENDER_CMD[@]}" > "$RENDER_TMP" \
    || die_stage "check 渲染" "kubectl kustomize 渲染失败"
  local kind name
  while read -r kind name; do
    check_resource "$RENDER_TMP" "$kind" "$name" \
      || die_stage "check 渲染" "渲染产物缺资源 $kind/$name"
  done <<'EOF'
Deployment	kvferry-gateway
Deployment	kvferry-decision
StatefulSet	kvferry-replica-mock
DaemonSet	kvferry-storage
Service	kvferry-gateway
Service	kvferry-decision
Service	kvferry-replica-mock
ConfigMap	kvferry-gateway-config
ConfigMap	kvferry-storage-config
ConfigMap	kvferry-replica-mock-config
EOF
  # 镜像标签一致（D197）：渲染产物中四组件镜像的 tag 必须唯一。
  local tags
  tags="$(grep -o 'image: '"$IMAGE_PREFIX"'/[^[:space:]]*' "$RENDER_TMP" \
    | awk -F: '{print $NF}' | sort -u)"
  [ "$(printf '%s\n' "$tags" | grep -c .)" -eq 1 ] \
    || die_stage "check 渲染" "四组件镜像标签不一致: $tags"
  echo "kind_up: check 通过，四类资源齐备且镜像标签一致（$tags）"
}

main() {
  parse_args "$@"
  case "$ACTION" in
    up)
      stage_prereqs
      stage_cluster
      stage_images
      stage_apply
      stage_wait
      ;;
    down)
      stage_down
      ;;
    check)
      stage_check
      ;;
  esac
}

main "$@"