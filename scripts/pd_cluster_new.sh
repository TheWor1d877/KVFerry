#!/usr/bin/env bash
# PD 共存闸门专用集群脚本（新建，不改 scripts/cluster.sh 本体）。
#
# 与 cluster.sh 的差异：
#   - 集群名 kvferry-pd，命名空间 kvferry-pd（与旧集群 kvferry 隔离），
#     所有 kubectl 走 --context kind-kvferry-pd，避免双集群 context 混淆；
#   - extraMounts 把 /home/howardhe/models 整目录挂到节点 /models（引擎按需
#     选子目录）；
#   - 只导入 kvferry-storage / kvferry-decision / kvferry-replica 三个镜像，
#     initContainer 复用 kvferry-replica 镜像，不再灌 25.7GB 的 vllm 底座；
#   - 阶段拆分：up 建集群+灌镜像，apply 渲染并 apply deploy/pd，wait 等就绪，
#     delete 删集群。
#
# 用法：bash scripts/pd_cluster_new.sh up|apply|wait|status|delete
set -euo pipefail

CLUSTER_NAME="kvferry-pd"
NAMESPACE="kvferry-pd"
KCTX="kind-kvferry-pd"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE_PREFIX="ghcr.io/thewor1d877/kvferry"
KIND_NODE_GPU_IMAGE="kindest/node-gpu:v1.37.0"
DEVICE_PLUGIN_IMAGE="nvidia/k8s-device-plugin:v0.20.2"
# 镜像 tag 由 resolve_image_tags 在 die 定义之后从 kustomization images 块的
# newTag 取，与 scripts/cluster.sh 同源（D193），这里先留空。
REPLICA_IMAGE=""
STORAGE_IMAGE=""
DECISION_IMAGE=""
ENGINE_NODE="kvferry-pd-worker"        # P 引擎与本地存储同节点（storage=local）
DECODE_NODE="kvferry-pd-worker2"       # D 引擎节点
KIND_TMPDIR="${KVFERRY_CLUSTER_TMPDIR:-/var/tmp/kind-load}"
COST_TABLE_SRC="${KVFERRY_CLUSTER_COST_TABLE_SRC:-$HOME/kvferry-bench/data/tables}"
KIND_CONFIG_TMP=""
RENDER_TMP=""
export TMPDIR="$KIND_TMPDIR"
mkdir -p "$TMPDIR"

cleanup() {
  [ -n "$KIND_CONFIG_TMP" ] && rm -f "$KIND_CONFIG_TMP"
  [ -n "$RENDER_TMP" ] && rm -f "$RENDER_TMP"
}
trap cleanup EXIT

die() { echo "pd_cluster_new: $1" >&2; exit 1; }
note() { echo "pd_cluster_new: $1"; }

# read_new_tag 从 kustomization.yaml 的 images 块读指定镜像的 newTag（D193：
# tag 取 images 块的 newTag），读不到输出空串。
read_new_tag() { # read_new_tag <文件> <镜像全名>
  grep -A1 "name: $2\$" "$1" 2>/dev/null | awk '/newTag:/{print $2; exit}'
}

# resolve_image_tags 定镜像 tag：四组件取 deploy/kustomization.yaml，真副本
# 引擎镜像的 newTag 在 real overlay 块里，两处都读不到即退出。
resolve_image_tags() {
  local rtag stag dtag
  rtag="$(read_new_tag "$REPO_ROOT/deploy/overlays/real/kustomization.yaml" "$IMAGE_PREFIX/kvferry-replica")"
  stag="$(read_new_tag "$REPO_ROOT/deploy/kustomization.yaml" "$IMAGE_PREFIX/kvferry-storage")"
  dtag="$(read_new_tag "$REPO_ROOT/deploy/kustomization.yaml" "$IMAGE_PREFIX/kvferry-decision")"
  [ -n "$rtag" ] || die "real overlay 缺 $IMAGE_PREFIX/kvferry-replica 的 newTag"
  [ -n "$stag" ] || die "deploy/kustomization.yaml 缺 $IMAGE_PREFIX/kvferry-storage 的 newTag"
  [ -n "$dtag" ] || die "deploy/kustomization.yaml 缺 $IMAGE_PREFIX/kvferry-decision 的 newTag"
  REPLICA_IMAGE="$IMAGE_PREFIX/kvferry-replica:$rtag"
  STORAGE_IMAGE="$IMAGE_PREFIX/kvferry-storage:$stag"
  DECISION_IMAGE="$IMAGE_PREFIX/kvferry-decision:$dtag"
}

kc() { kubectl --context "$KCTX" "$@"; }

# ---- up：建集群 + GPU 装置 + 数据目录 + 镜像导入 --------------------------
stage_prereqs() {
  for tool in kind kubectl docker; do
    command -v "$tool" >/dev/null 2>&1 || die "缺失命令: $tool"
  done
  docker info >/dev/null 2>&1 || die "docker 守护进程不可用"
  local drtf; drtf="$(docker info -f '{{.DefaultRuntime}}')"
  [ "$drtf" = "nvidia" ] || die "docker 默认 runtime=${drtf:-未知}，GPU 口径要求 nvidia"
  docker image inspect "$KIND_NODE_GPU_IMAGE" >/dev/null 2>&1 \
    || die "缺节点镜像 $KIND_NODE_GPU_IMAGE（先跑 scripts/cluster.sh 的 ensure_gpu_node_image 或手工构建）"
  docker image inspect "$DEVICE_PLUGIN_IMAGE" >/dev/null 2>&1 \
    || die "缺 device plugin 镜像 $DEVICE_PLUGIN_IMAGE"
  [ -d "$HOME/models" ] || die "缺模型源目录 $HOME/models"
}

stage_cluster() {
  if kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
    note "集群 $CLUSTER_NAME 已存在，跳过创建（D194 复用）"
    return 0
  fi
  KIND_CONFIG_TMP="$(mktemp)"
  {
    cat <<'EOF'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
containerdConfigPatches:
- |-
  [plugins."io.containerd.grpc.v1.cri".containerd]
    default_runtime_name = "nvidia"
  [plugins."io.containerd.grpc.v1.cri".containerd.runtimes.nvidia]
    runtime_type = "io.containerd.runc.v2"
  [plugins."io.containerd.grpc.v1.cri".containerd.runtimes.nvidia.options]
    BinaryName = "/usr/bin/nvidia-container-runtime"
nodes:
EOF
    # GPU 驱动库挂载与旧集群一致：libnvidia-ml / libcuda 的 .so.1 与实文件都挂。
    local lib_dir="/usr/lib/x86_64-linux-gnu" lib link target gpu_mounts="" gds_mounts=""
    for lib in libnvidia-ml libcuda; do
      link="$lib_dir/${lib}.so.1"
      target="$(readlink -f "$link" 2>/dev/null || true)"
      [ -n "$target" ] && [ -e "$target" ] || die "GPU 口径缺宿主机驱动库 $link"
      gpu_mounts="$gpu_mounts      - hostPath: \"$link\"
        containerPath: \"$link\"
      - hostPath: \"$target\"
        containerPath: \"$target\"
"
    done
    local node_role
    # GDS 直读两项（D243）：设备节点与存储数据目录须对引擎容器可见。设备节点
    # 仅当宿主机存在时挂：无 GDS 的开发机上 docker 会把缺失的源路径建成目录，
    # 在宿主机 /dev 下留一个同名目录，真机验收时设备节点被占。数据目录缺失时
    # 由 docker 建同名目录，与节点内 prepare_data_dirs 的落点同源。
    gds_mounts=""
    if [ -e /dev/nvidia-fs0 ]; then
      gds_mounts="      - hostPath: \"/dev/nvidia-fs0\"
        containerPath: \"/dev/nvidia-fs0\"
"
    fi
    gds_mounts="$gds_mounts      - hostPath: \"/var/lib/kvferry\"
        containerPath: \"/var/lib/kvferry\"
"
    for node_role in control-plane worker worker; do
      echo "  - role: $node_role"
      cat <<EOF
    extraMounts:
      - hostPath: "$HOME/models"
        containerPath: /models
        readOnly: true
$gpu_mounts$gds_mounts
EOF
    done
  } > "$KIND_CONFIG_TMP"
  kind create cluster --name "$CLUSTER_NAME" --config "$KIND_CONFIG_TMP" \
    --image "$KIND_NODE_GPU_IMAGE" || die "kind create cluster 失败"
  note "集群 $CLUSTER_NAME 已创建"
}

label_storage_roles() {
  # 引擎节点（worker 排序第一个）打 local，其余打 remote，与 cluster.sh 同口径。
  local local_node
  local_node="$(kc get nodes -l '!node-role.kubernetes.io/control-plane' \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' | sort | head -1)"
  [ -n "$local_node" ] || die "未找到 worker 节点"
  local node
  for node in $(kc get nodes -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'); do
    if [ "$node" = "$local_node" ]; then
      kc label node --overwrite "$node" kvferry.io/storage=local >/dev/null
    else
      kc label node --overwrite "$node" kvferry.io/storage=remote >/dev/null
    fi
  done
  note "存储角色标签 local=$local_node，其余 remote"
}

stage_gpu() {
  kind load docker-image "$DEVICE_PLUGIN_IMAGE" --name "$CLUSTER_NAME" >/dev/null \
    || die "kind load device plugin 失败"
  kc apply -f "$REPO_ROOT/deploy/device-plugin-daemonset.yaml" >/dev/null \
    || die "apply device plugin 失败"
  local deadline=$((SECONDS + 180))
  while [ "$SECONDS" -lt "$deadline" ]; do
    if kc get nodes -o json 2>/dev/null | python3 -c '
import json, sys
items = json.load(sys.stdin)["items"]
workers = [n for n in items if "node-role.kubernetes.io/control-plane" not in n["metadata"].get("labels", {})]
sys.exit(0 if workers and all("nvidia.com/gpu" in n["status"].get("allocatable", {}) for n in workers) else 1)
'; then
      note "worker 节点 GPU 资源已上报"
      return 0
    fi
    sleep 5
  done
  die "worker 节点未在 180s 内上报 nvidia.com/gpu"
}

prepare_data_dirs() {
  local node latest
  for node in $(kind get nodes --name "$CLUSTER_NAME"); do
    docker exec "$node" mkdir -p /var/lib/kvferry || die "节点 $node 数据目录创建失败"
    docker exec "$node" chown 10001:10001 /var/lib/kvferry || die "节点 $node chown 失败"
  done
  latest="$(ls -1 "$COST_TABLE_SRC" 2>/dev/null | sort | tail -1)"
  [ -n "$latest" ] || { note "无表库源，跳过种子（决策按缺表兜底）"; return 0; }
  for node in $(kind get nodes --name "$CLUSTER_NAME"); do
    docker exec "$node" mkdir -p /var/lib/kvferry/tables || die "节点 $node 表目录失败"
    docker cp "$COST_TABLE_SRC/$latest" "$node:/var/lib/kvferry/tables/" \
      || die "节点 $node 表库复制失败"
  done
  note "表库版本 $latest 已复制进节点"
}

stage_images() {
  # 小镜像灌全节点，引擎镜像只灌 P/D 两个节点（initContainer 同用引擎镜像）。
  local image
  resolve_image_tags
  for image in "$STORAGE_IMAGE" "$DECISION_IMAGE"; do
    docker image inspect "$image" >/dev/null 2>&1 || die "缺镜像 $image"
    kind load docker-image "$image" --name "$CLUSTER_NAME" >/dev/null \
      || die "kind load $image 失败"
  done
  docker image inspect "$REPLICA_IMAGE" >/dev/null 2>&1 || die "缺镜像 $REPLICA_IMAGE"
  kind load docker-image "$REPLICA_IMAGE" --name "$CLUSTER_NAME" \
    --nodes "$ENGINE_NODE" --nodes "$DECODE_NODE" >/dev/null \
    || die "kind load $REPLICA_IMAGE 失败"
  note "镜像导入完成"
}

stage_up() {
  stage_prereqs
  stage_cluster
  label_storage_roles
  stage_gpu
  prepare_data_dirs
  stage_images
}

# ---- apply：渲染 deploy/pd 并 apply ---------------------------------------
stage_apply() {
  RENDER_TMP="$(mktemp)"
  kubectl kustomize --load-restrictor=LoadRestrictionsNone "$REPO_ROOT/deploy/pd" \
    > "$RENDER_TMP" || die "kubectl kustomize deploy/pd 渲染失败"
  kc get namespace "$NAMESPACE" >/dev/null 2>&1 || kc create namespace "$NAMESPACE"
  kc apply -f "$RENDER_TMP" || die "kubectl apply 失败"
  note "deploy/pd 已 apply（渲染产物保留于 /tmp/kvferry-pd-evidence/10-rendered.yaml）"
}

stage_wait() {
  kc -n "$NAMESPACE" rollout status deployment/kvferry-engine-p --timeout=1800s \
    || die "P 引擎未就绪"
  kc -n "$NAMESPACE" rollout status deployment/kvferry-engine-d --timeout=1800s \
    || die "D 引擎未就绪"
  note "PD 两引擎就绪"
}

stage_status() {
  kc get pods -n "$NAMESPACE" -o wide
  kc get nodes -o wide
}

main() {
  case "${1:-}" in
    up) stage_up ;;
    apply) stage_apply ;;
    wait) stage_wait ;;
    status) stage_status ;;
    delete) kind delete cluster --name "$CLUSTER_NAME" ;;
    *) echo "用法: bash scripts/pd_cluster_new.sh up|apply|wait|status|delete" >&2; exit 2 ;;
  esac
}
main "$@"
