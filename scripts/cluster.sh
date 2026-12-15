#!/usr/bin/env bash
# 一键拉起脚本（D193、D194）：up 按环境前置检查、集群创建、镜像构建与
# 导入、清单渲染、apply、就绪等待的顺序拉起四组件；down 删除目标集群；
# check 渲染 deploy/overlays/mock 与 deploy/overlays/real 并校验资源齐备与
# 镜像标签一致，不访问集群。GPU 机器（有 nvidia-smi）上，up 创建集群用带
# container toolkit 的 GPU 节点镜像并安装 device plugin（D223），镜像构建含
# 真副本引擎镜像（D222）。前置检查覆盖硬项：三个外部命令可执行、docker 守护
# 进程可用、目标端口空闲、docker 数据根所在盘余量达阈值、表库源存在，GPU
# 机器另查 docker 默认 runtime 为 nvidia（D223），任一不满足即非零退出并列出失败项，
# check 子命令同样先过这些检查。退出码取三值：0 全部阶段成功，1 前置检查或
# 任一阶段失败，2 参数非法（D193）。重复执行 up 按复用处理（D194）。
#
# 用法：bash scripts/cluster.sh up|down|check [--cluster <名称>]
# 集群名缺省 kvferry-dev；集群节点镜像可用环境变量 KVFERRY_CLUSTER_NODE_IMAGE 覆盖
# （拉取加速由 docker daemon 的 registry-mirrors 处理，脚本不写镜像站域名）；
# GPU 口径的节点镜像缺省 kindest/node-gpu:v1.37.0，KVFERRY_CLUSTER_NODE_IMAGE 仍优先；
# 导入镜像的临时目录可用 KVFERRY_CLUSTER_TMPDIR 覆盖，缺省 /var/tmp/kind-load。
set -euo pipefail

CLUSTER_NAME="kvferry-dev"
READY_TIMEOUT_S=300
NAMESPACE="kvferry"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE_PREFIX="ghcr.io/thewor1d877/kvferry"
# 四组件镜像名与构建入口文件一一对应（D193）。
COMPONENTS=(kvferry-gateway kvferry-decision kvferry-storage kvferry-replica-mock)
# GPU 口径的节点镜像与 device plugin 镜像（D223）；deb、源码与二进制缓存
# 一律落仓库外缓存目录（数据与产物不落仓库内）。
KIND_NODE_GPU_IMAGE="kindest/node-gpu:v1.37.0"
DEVICE_PLUGIN_IMAGE="nvidia/k8s-device-plugin:v0.20.2"
KVFERRY_CACHE_ROOT="$HOME/.cache/kvferry"
# GPU 资源上报等待窗口（秒）。
GPU_WAIT_TIMEOUT_S=120

# 预检目标端口：网关 HTTP :9000、存储业务 gRPC :9100、决策 gRPC :9200、
# 决策管理端点 :9201，与 deploy 清单、deploy/overlays/mock/decision-patch.yaml
# 及 4.4 手册的端口口径一致；拉起前确认宿主机无残留进程占用（D193）。存储
# 管理端点只绑 Pod 回环（D316），不占宿主机端口，不参与预检。
HOST_PORTS=(9000 9100 9200 9201)
# docker 数据根所在盘可用空间阈值（GiB），取 4.4 手册「建议可用量不低于
# 20 GiB」，可用 KVFERRY_CLUSTER_DOCKER_DISK_MIN_GIB 覆盖。
DOCKER_DISK_MIN_GIB="${KVFERRY_CLUSTER_DOCKER_DISK_MIN_GIB:-20}"
# 导入镜像的临时目录：kind load docker-image 先把镜像存成 tar，落点在
# TMPDIR。宿主机 /tmp 是 systemd tmp.mount 的 tmpfs，缺省 size=50% 内存，
# 大镜像装不下（实测 vLLM 底座 25.9 GiB）。缺省放 /var/tmp/kind-load，与根盘
# 同为持久盘，可用 KVFERRY_CLUSTER_TMPDIR 覆盖。
KIND_TMPDIR="${KVFERRY_CLUSTER_TMPDIR:-/var/tmp/kind-load}"
export TMPDIR="$KIND_TMPDIR"
mkdir -p "$TMPDIR" || true

KIND_CONFIG_TMP=""
RENDER_TMP=""

cleanup() {
  [ -n "$KIND_CONFIG_TMP" ] && rm -f "$KIND_CONFIG_TMP"
  [ -n "$RENDER_TMP" ] && rm -f "$RENDER_TMP"
}
trap cleanup EXIT

die_stage() { # die_stage <阶段名> <信息>
  echo "cluster: 阶段「$1」失败：$2" >&2
  exit 1
}

usage() {
  echo "用法: bash scripts/cluster.sh up|down|check [--cluster <名称>]" >&2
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

# render_overlay 渲染指定 overlay 到标准输出：deploy/ 为平铺结构，overlay
# 引 root 外的 base 清单文件需要放行限制；渲染产物为叠加清单（D197、D202）。
render_overlay() { # render_overlay <overlay 目录>
  kubectl kustomize --load-restrictor=LoadRestrictionsNone "$1"
}

# has_host_gpu 判断宿主机是否为 GPU 机器：以 nvidia-smi 可执行为准；无 GPU
# 机器完全走 mock 原路径，不受 GPU 口径影响（D223）。
has_host_gpu() {
  command -v nvidia-smi >/dev/null 2>&1
}

# cost_table_src_dir 输出表库源目录：取环境变量 KVFERRY_CLUSTER_COST_TABLE_SRC，
# 缺省 ~/kvferry-bench/data/tables，与 seed_cost_tables 及决策装载同源（D208）。
cost_table_src_dir() {
  echo "${KVFERRY_CLUSTER_COST_TABLE_SRC:-$HOME/kvferry-bench/data/tables}"
}

# latest_cost_table_version 输出表库源下字典序最新的版本目录名，无可用版本
# 输出空串（与决策装载取最新版本的字典序口径一致，D30）。
latest_cost_table_version() { # latest_cost_table_version <表库源目录>
  ls -1 "$1" 2>/dev/null | sort | tail -1 || true
}

# port_listening 判断本地端口是否已有监听：优先 ss 查 LISTEN 套接字，无 ss
# 时退回 /proc/net/tcp 与 tcp6 的状态 0A（LISTEN），返回 0 即占用。
port_listening() { # port_listening <端口>
  local port="$1"
  local hex
  if command -v ss >/dev/null 2>&1; then
    ss -ltn 2>/dev/null | awk -v p=":$port" 'NR > 1 && $4 ~ (p "$") {found = 1} END {exit !found}'
    return $?
  fi
  hex="$(printf '%04X' "$port")"
  awk -v h=":$hex" '$4 == "0A" && $2 ~ (h "$") {found = 1} END {exit !found}' \
    /proc/net/tcp /proc/net/tcp6 2>/dev/null
}

# docker_root_dir 输出 docker 数据根路径：优先读 docker info 的 DockerRootDir
# 字段，命令失败或输出为空时退回解析 docker info 文本的 Docker Root Dir 行，
# 两路都取不到输出空串。
docker_root_dir() {
  local root=""
  root="$(docker info -f '{{.DockerRootDir}}' 2>/dev/null || true)"
  if [ -z "$root" ]; then
    root="$(docker info 2>/dev/null | awk '/Docker Root Dir:/ {print $4; exit}' || true)"
  fi
  echo "$root"
}

# free_gib_at 输出指定路径所在磁盘的可用空间（整数 GiB）：路径不存在时向上
# 找到存在的祖先目录再取，读不到输出空串。
free_gib_at() { # free_gib_at <路径>
  local path="$1"
  while [ ! -e "$path" ] && [ "$path" != "/" ]; do
    path="$(dirname "$path")"
  done
  df -Pk "$path" 2>/dev/null | awk 'NR == 2 {printf "%d", $4 / 1024 / 1024}'
}

# target_cluster_exists 判断目标集群是否已存在，复用场景据此跳过端口
# 占用检查（集群自身的 hostNetwork 存储会持有目标端口，D194）。
target_cluster_exists() {
  kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"
}

# stage_prereqs 拉起前硬检查（D193），逐项收集全部失败后一次性列出并以退出
# 码 1 结束，集群与清单不发生任何变化。硬项：kubectl 与 docker 等外部命令可执行且
# docker 守护进程可用（docker info）；目标端口空闲（复用已有集群时端口由
# 集群自身持有，跳过占用检查，D194）；docker 数据根所在盘可用空间达 20 GiB
# 阈值（4.4 手册）；表库源目录及其版本目录存在——缺表在此阻断，不让决策
# Pod 因缺表事后退出（D123、D208）；GPU 机器另查 docker 默认 runtime 为
# nvidia（D223）。
stage_prereqs() {
  local failures=()
  local tool
  for tool in kind kubectl docker; do
    command -v "$tool" >/dev/null 2>&1 || failures+=("缺失命令: $tool")
  done
  if command -v docker >/dev/null 2>&1 && ! docker info >/dev/null 2>&1; then
    failures+=("docker 守护进程不可用（docker info 失败）")
  fi
  if command -v kind >/dev/null 2>&1 && target_cluster_exists; then
    echo "cluster: 目标集群 $CLUSTER_NAME 已存在，跳过端口占用检查（D194）" >&2
  else
    local port
    for port in "${HOST_PORTS[@]}"; do
      port_listening "$port" && failures+=("端口 :$port 已被占用")
    done
  fi
  local docker_root free_gib
  docker_root="$(docker_root_dir)"
  if [ -z "$docker_root" ]; then
    failures+=("无法读取 docker 数据根路径（docker info 失败）")
  else
    free_gib="$(free_gib_at "$docker_root")"
    if [ -z "$free_gib" ]; then
      failures+=("无法读取 docker 数据根 $docker_root 所在盘的可用空间")
    elif [ "$free_gib" -lt "$DOCKER_DISK_MIN_GIB" ]; then
      failures+=("docker 数据根 $docker_root 所在盘可用 ${free_gib} GiB，低于阈值 ${DOCKER_DISK_MIN_GIB} GiB")
    fi
  fi
  # GPU 口径前置（D223）挂到集群创建路径（stage_cluster）：新建 GPU 集群必须
  # docker 默认 runtime 为 nvidia，否则节点内 containerd 取不到 nvidia-container
  # runtime；复用集群跑 mock 不依赖 GPU，不在此拦截。节点镜像与 device plugin
  # 的可达性由 stage_cluster 内建构建兜底。
  local src latest
  src="$(cost_table_src_dir)"
  if [ ! -d "$src" ]; then
    failures+=("表库源目录不存在: $src")
  else
    latest="$(latest_cost_table_version "$src")"
    if [ -z "$latest" ] || [ ! -d "$src/$latest" ]; then
      failures+=("表库源无可用版本目录: $src")
    fi
  fi
  if [ "${#failures[@]}" -gt 0 ]; then
    echo "cluster: 前置检查失败：" >&2
    local item
    for item in "${failures[@]}"; do
      echo "  - $item" >&2
    done
    exit 1
  fi
}

# stage_cluster 复用或创建集群（D193、D194）：kind get clusters 已列出目标
# 集群名时跳过创建；未列出时按 1 控制面加 2 worker 的多节点拓扑创建，创建
# 失败以退出码 1 结束，残留集群用 down 清理后重跑。GPU 机器（D223）用带
# container toolkit 的节点镜像、集群配置加 containerdConfigPatches，创建成
# 功后安装 device plugin。
stage_cluster() {
  if kind get clusters | grep -qx "$CLUSTER_NAME"; then
    echo "cluster: 复用现有集群 $CLUSTER_NAME（D194）"
    label_storage_roles
    return 0
  fi
  # GPU 口径创建前置（D223）：宿主机一次性配置 docker 默认 runtime 为 nvidia，
  # 缺项即硬失败并列出修复命令；复用集群路径（上方 return 0）不经过此检查。
  if has_host_gpu && command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    local default_runtime
    default_runtime="$(docker info -f '{{.DefaultRuntime}}')"
    if [ "$default_runtime" != "nvidia" ]; then
      die_stage "集群创建" "docker 默认 runtime 为 ${default_runtime:-未知}，GPU 口径要求 nvidia（宿主机一次性前置：sudo nvidia-ctk runtime configure --runtime=docker；/etc/docker/daemon.json 加 \"default-runtime\": \"nvidia\"；sudo systemctl restart docker）"
    fi
  fi
  # 节点镜像选择（D223）：KVFERRY_CLUSTER_NODE_IMAGE 仍优先；GPU 机器缺省用带 container
  # toolkit 的节点镜像，本地缺失时经 deb 缓存目录构建。
  local node_image=""
  if [ -n "${KVFERRY_CLUSTER_NODE_IMAGE:-}" ]; then
    node_image="$KVFERRY_CLUSTER_NODE_IMAGE"
  elif has_host_gpu; then
    node_image="$KIND_NODE_GPU_IMAGE"
    ensure_gpu_node_image
  fi
  KIND_CONFIG_TMP="$(mktemp)"
  # 真副本模型目录（D219）：模型由部署前置步骤在宿主机预置（modelscope
  # 下载到 ~/models/qwen3-1.7b），创建集群时以 extraMounts 只读挂进每个
  # 集群节点，容器内路径 /models/qwen3-1.7b。源目录缺失时不写挂载并提示；
  # 节点内缺失由 StatefulSet 的 check-model initContainer 显式失败。
  local model_src="${KVFERRY_CLUSTER_MODEL_SRC:-$HOME/models}"
  local model_dir="$model_src/qwen3-1.7b"
  local node_role
  {
    cat <<'EOF'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
EOF
    if has_host_gpu; then
      # GPU 口径（D223）：节点容器 default runtime 指向节点镜像内预装的
      # nvidia-container-runtime，device plugin 与 GPU 工作负载经它取得设备。
      cat <<'EOF'
containerdConfigPatches:
- |-
  [plugins."io.containerd.grpc.v1.cri".containerd]
    default_runtime_name = "nvidia"
  [plugins."io.containerd.grpc.v1.cri".containerd.runtimes.nvidia]
    runtime_type = "io.containerd.runc.v2"
  [plugins."io.containerd.grpc.v1.cri".containerd.runtimes.nvidia.options]
    BinaryName = "/usr/bin/nvidia-container-runtime"
EOF
    fi
    cat <<'EOF'
nodes:
EOF
    # GPU 口径补驱动库挂载（D223）：节点镜像只装 nvidia-container-toolkit，
    # NVIDIA 驱动库（NVML 与 CUDA 驱动）随宿主机文件挂进节点，节点内
    # nvidia-container-runtime 的 CDI 修饰与 device plugin 的 NVML 初始化
    # 都依赖它们；CDI 发现器按 .so.1 解析版本后还要找带版本号的完整文件，
    # 两类都挂；挂载缺失即 device plugin 起不来。
    local gpu_mounts=""
    if has_host_gpu; then
      local lib_dir="/usr/lib/x86_64-linux-gnu"
      local gpu_libs=""
      local lib link target
      for lib in libnvidia-ml libcuda; do
        link="$lib_dir/${lib}.so.1"
        target="$(readlink -f "$link" 2>/dev/null || true)"
        if [ -n "$target" ] && [ -e "$target" ]; then
          gpu_libs="$gpu_libs      - hostPath: \"$link\"
        containerPath: \"$link\"
      - hostPath: \"$target\"
        containerPath: \"$target\"
"
        else
          die_stage "集群创建" "GPU 口径缺宿主机驱动库 $link"
        fi
      done
      gpu_mounts="$gpu_libs"
    fi
    local model_mount=""
    if [ -d "$model_dir" ]; then
      model_mount="      - hostPath: \"$model_dir\"
        containerPath: /models/qwen3-1.7b
        readOnly: true"
    fi
    for node_role in control-plane worker worker; do
      echo "  - role: $node_role"
      if [ -n "$model_mount" ] && [ -n "$gpu_mounts" ]; then
        cat <<EOF
    extraMounts:
$model_mount
$gpu_mounts
EOF
      elif [ -n "$model_mount" ]; then
        cat <<EOF
    extraMounts:
$model_mount
EOF
      elif [ -n "$gpu_mounts" ]; then
        cat <<EOF
    extraMounts:
$gpu_mounts
EOF
      fi
    done
  } > "$KIND_CONFIG_TMP"
  if [ ! -d "$model_dir" ]; then
    echo "cluster: 未找到模型目录 $model_dir，真副本 Pod 将由 check-model 显式失败（D219）" >&2
  fi
  if [ -n "$node_image" ]; then
    kind create cluster --name "$CLUSTER_NAME" --config "$KIND_CONFIG_TMP" \
      --image "$node_image" >/dev/null \
      || die_stage "集群创建" "kind create cluster 失败，可用 down 子命令清理后重跑"
  else
    kind create cluster --name "$CLUSTER_NAME" --config "$KIND_CONFIG_TMP" >/dev/null \
      || die_stage "集群创建" "kind create cluster 失败，可用 down 子命令清理后重跑"
  fi
  prepare_data_dirs
  label_storage_roles
  if has_host_gpu; then
    stage_gpu
  fi
}

# label_storage_roles 按存储角色给节点打标签（D281）：引擎副本跑在 worker
# 上，取 worker 列表第一个节点打 kvferry.io/storage=local，其余节点（控制面与
# 另一个 worker）打 kvferry.io/storage=remote。本地存储 DaemonSet 与真副本
# StatefulSet 的 nodeSelector 都取 local，二者因此同机；标签覆盖写，重复执行幂等。
label_storage_roles() {
  local local_node nodes node
  local_node="$(kubectl get nodes -l '!node-role.kubernetes.io/control-plane' \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null \
    | sort | head -1)"
  [ -n "$local_node" ] || die_stage "节点标签" "未找到可跑引擎副本的 worker 节点"
  nodes="$(kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')" \
    || die_stage "节点标签" "读取节点列表失败"
  for node in $nodes; do
    if [ "$node" = "$local_node" ]; then
      kubectl label node --overwrite "$node" kvferry.io/storage=local >/dev/null \
        || die_stage "节点标签" "节点 $node 打 local 标签失败"
    else
      kubectl label node --overwrite "$node" kvferry.io/storage=remote >/dev/null \
        || die_stage "节点标签" "节点 $node 打 remote 标签失败"
    fi
  done
  echo "cluster: 存储角色标签 local=$local_node，其余节点 remote"
}

# ensure_gpu_node_image 保证 GPU 节点镜像在本地（D223）：缺失时把 container
# toolkit 四件 deb 经 apt-get download 下到仓库外缓存目录（已有 deb 跳过下
# 载），再以缓存目录为构建上下文执行构建；下载或构建失败即 die_stage。
ensure_gpu_node_image() {
  docker image inspect "$KIND_NODE_GPU_IMAGE" >/dev/null 2>&1 && return 0
  local cache="$KVFERRY_CACHE_ROOT/kind-node-gpu"
  mkdir -p "$cache"
  local pkg
  for pkg in nvidia-container-toolkit nvidia-container-toolkit-base libnvidia-container-tools libnvidia-container1; do
    if ! compgen -G "$cache/${pkg}_*.deb" >/dev/null; then
      echo "cluster: 下载 $pkg deb 到 $cache"
      ( cd "$cache" && apt-get download "$pkg" ) >/dev/null \
        || die_stage "集群创建" "apt-get download $pkg 失败，检查 apt 源后重跑"
    fi
  done
  echo "cluster: 构建节点镜像 $KIND_NODE_GPU_IMAGE"
  docker build -f "$REPO_ROOT/deploy/Dockerfile.kind-node-gpu" -t "$KIND_NODE_GPU_IMAGE" "$cache" >/dev/null \
    || die_stage "集群创建" "docker build $REPO_ROOT/deploy/Dockerfile.kind-node-gpu 失败"
}

# gpu_allocatable_ready 判断全部 worker 节点的 allocatable 是否已含
# nvidia.com/gpu（D223）：读 kubectl get nodes -o json 判定，无 worker 或任
# 一节点缺失即否。
gpu_allocatable_ready() {
  kubectl get nodes -o json 2>/dev/null | python3 -c '
import json, sys
items = json.load(sys.stdin)["items"]
workers = [n for n in items if "node-role.kubernetes.io/control-plane" not in n["metadata"].get("labels", {})]
ok = bool(workers) and all("nvidia.com/gpu" in n["status"].get("allocatable", {}) for n in workers)
sys.exit(0 if ok else 1)
'
}

# stage_gpu 装备并安装 GPU device plugin（D223）：节点镜像已带 container
# toolkit（节点 default runtime 由集群 containerdConfigPatches 配为 nvidia），
# 这里补 device plugin 本体——镜像本地缺失时从上游源码构建，源码与二进制缓
# 存落仓库外缓存目录，go/gcc 缺失即失败。apply 后轮询等待 worker 节点上报
# nvidia.com/gpu。
stage_gpu() {
  if ! docker image inspect "$DEVICE_PLUGIN_IMAGE" >/dev/null 2>&1; then
    build_device_plugin_image
  fi
  echo "cluster: 安装 GPU device plugin（D223）"
  # 镜像先导入集群节点再 apply：nvidia/k8s-device-plugin:v0.20.2 是宿主机构建
  # 的非上游发布 tag，节点拉不到远端镜像，漏导入即 ImagePullBackOff。
  kind load docker-image "$DEVICE_PLUGIN_IMAGE" --name "$CLUSTER_NAME" \
    || die_stage "GPU 装置" "kind load device plugin 镜像失败"
  kubectl apply -f "$REPO_ROOT/deploy/device-plugin-daemonset.yaml" >/dev/null \
    || die_stage "GPU 装置" "kubectl apply device-plugin-daemonset 失败"
  local deadline=$((SECONDS + GPU_WAIT_TIMEOUT_S))
  while [ "$SECONDS" -lt "$deadline" ]; do
    if gpu_allocatable_ready; then
      echo "cluster: worker 节点 GPU 资源已上报（D223）"
      return 0
    fi
    sleep 5
  done
  die_stage "GPU 装置" "worker 节点未在 ${GPU_WAIT_TIMEOUT_S}s 内上报 nvidia.com/gpu，排查 device plugin Pod 日志：kubectl -n kube-system logs -l app=nvidia-device-plugin"
}

# build_device_plugin_image 从上游源码构建 device plugin 镜像（D223）：源码
# 缓存在 ~/.cache/kvferry/k8s-device-plugin（已存在且 tag 一致则跳过克隆，
# 用 git describe --tags 校验），静态编译的二进制与临时 Dockerfile 落
# ~/.cache/kvferry/kdp 作为构建上下文。
build_device_plugin_image() {
  command -v go >/dev/null 2>&1 || die_stage "GPU 装置" "构建 device plugin 需要安装 Go 与 gcc"
  command -v gcc >/dev/null 2>&1 || die_stage "GPU 装置" "构建 device plugin 需要安装 Go 与 gcc"
  local src="$KVFERRY_CACHE_ROOT/k8s-device-plugin"
  local bctx="$KVFERRY_CACHE_ROOT/kdp"
  if [ ! -d "$src" ] || [ "$(git -C "$src" describe --tags 2>/dev/null)" != "v0.20.2" ]; then
    rm -rf "$src"
    git clone --depth 1 --branch v0.20.2 https://github.com/NVIDIA/k8s-device-plugin "$src" >/dev/null \
      || die_stage "GPU 装置" "克隆 k8s-device-plugin v0.20.2 失败"
  fi
  mkdir -p "$bctx"
  echo "cluster: 编译 nvidia-device-plugin"
  ( cd "$src" && CGO_ENABLED=1 go build -mod=vendor -ldflags "-s -w" -o "$bctx/nvidia-device-plugin" ./cmd/nvidia-device-plugin ) \
    || die_stage "GPU 装置" "go build nvidia-device-plugin 失败"
  cat > "$bctx/Dockerfile" <<'EOF'
FROM debian:bookworm-slim
COPY nvidia-device-plugin /usr/bin/
ENTRYPOINT ["nvidia-device-plugin"]
EOF
  docker build -t "$DEVICE_PLUGIN_IMAGE" "$bctx" >/dev/null \
    || die_stage "GPU 装置" "docker build $DEVICE_PLUGIN_IMAGE 失败"
}

# prepare_data_dirs 在每个集群节点建存储数据目录并属主改为容器内运行用户
# （uid 10001）：存储节点 hostPath 挂 /var/lib/kvferry（D55），kubelet 以 root
# 建 DirectoryOrCreate 目录后容器内非 root 用户不可写，开发集群按此预备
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

# seed_cost_tables 把宿主机表库源的最新版本目录复制进每个集群节点的
# /var/lib/kvferry/tables，决策 Pod 经 hostPath 挂载（D208）：表源路径取环境
# 变量 KVFERRY_CLUSTER_COST_TABLE_SRC，缺省 ~/kvferry-bench/data/tables；版本目录取
# 字典序最新，与决策装载口径一致（D30）。表源存在性已在 stage_prereqs 拉起
# 前阻断，这里再取到空版本即按异常处理，不静默跳过。复制前清空同名版本目录，
# 重复执行幂等（D194）。
seed_cost_tables() {
  local src latest
  src="$(cost_table_src_dir)"
  latest="$(latest_cost_table_version "$src")"
  if [ -z "$latest" ] || [ ! -d "$src/$latest" ]; then
    die_stage "集群创建" "表库源 $src 无可用版本目录（应已在预检阶段阻断）"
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
  echo "cluster: 表库版本 $latest 已复制进节点（D208）"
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
    echo "cluster: 构建镜像 $image"
    docker build -q -f "$dockerfile" -t "$image" "$REPO_ROOT" >/dev/null \
      || die_stage "镜像构建与导入" "docker build $dockerfile 失败"
    kind load docker-image "$image" --name "$CLUSTER_NAME" >/dev/null \
      || die_stage "镜像构建与导入" "kind load $image 失败"
  done
  # 真副本引擎镜像（D222）：官方 vLLM 底座加 connector wheel 安装（R134），
  # tag 取 real overlay images 块的 newTag，与四组件同构建导入路径。底座与
  # initContainer（check-model、render-config）都引官方名，官方名本地缺失时
  # 经 KVFERRY_CLUSTER_VLLM_BASE 指定的镜像代理源 tag 补齐；底座镜像同样导入节点，
  # initContainer 不依赖外网拉取。
  local rtag rimage vllm_base
  vllm_base="vllm/vllm-openai:v0.34.0"
  if ! docker image inspect "$vllm_base" >/dev/null 2>&1; then
    [ -n "${KVFERRY_CLUSTER_VLLM_BASE:-}" ] \
      || die_stage "镜像构建与导入" "缺底座镜像 $vllm_base：宿主机先经镜像代理拉取后设 KVFERRY_CLUSTER_VLLM_BASE=<代理镜像名> 重跑，或自行 tag 为官方名"
    docker tag "$KVFERRY_CLUSTER_VLLM_BASE" "$vllm_base" \
      || die_stage "镜像构建与导入" "底座镜像 $KVFERRY_CLUSTER_VLLM_BASE tag 为 $vllm_base 失败"
  fi
  rtag="$(read_new_tag "$REPO_ROOT/deploy/overlays/real/kustomization.yaml" "$IMAGE_PREFIX/kvferry-replica")"
  [ -n "$rtag" ] || die_stage "镜像构建与导入" "real overlay 缺 $IMAGE_PREFIX/kvferry-replica 的 newTag"
  rimage="$IMAGE_PREFIX/kvferry-replica:$rtag"
  echo "cluster: 构建镜像 $rimage"
  docker build -q -f "$REPO_ROOT/deploy/Dockerfile.replica" -t "$rimage" "$REPO_ROOT" >/dev/null \
    || die_stage "镜像构建与导入" "docker build $REPO_ROOT/deploy/Dockerfile.replica 失败"
  # 真副本两个大镜像（各 25.9GB）只灌引擎节点：真副本 StatefulSet 只调度在
  # kvferry.io/storage=local 节点，三节点灌一轮浪费 ~100GB 磁盘与分钟级导入。
  local engine_node
  engine_node="$(kubectl get nodes -l kvferry.io/storage=local \
    -o jsonpath='{.items[0].metadata.name}')" \
    || die_stage "镜像构建与导入" "读取 storage=local 引擎节点失败"
  [ -n "$engine_node" ] || die_stage "镜像构建与导入" "未找到 storage=local 引擎节点"
  kind load docker-image "$rimage" --name "$CLUSTER_NAME" --nodes "$engine_node" >/dev/null \
    || die_stage "镜像构建与导入" "kind load $rimage 失败"
  kind load docker-image "$vllm_base" --name "$CLUSTER_NAME" --nodes "$engine_node" >/dev/null \
    || die_stage "镜像构建与导入" "kind load 底座 $vllm_base 失败"
}

# stage_apply 渲染 overlay 并 apply（D193）：渲染失败（清单引用缺失、YAML
# 非法）以退出码 1 结束，apply 不产生变更；命名空间不存在时先幂等创建。
stage_apply() {
  RENDER_TMP="$(mktemp)"
  render_overlay "$REPO_ROOT/deploy/overlays/mock" > "$RENDER_TMP" \
    || die_stage "清单渲染与 apply" "kubectl kustomize 渲染失败"
  kubectl get namespace "$NAMESPACE" >/dev/null 2>&1 \
    || kubectl create namespace "$NAMESPACE" >/dev/null \
    || die_stage "清单渲染与 apply" "创建命名空间 $NAMESPACE 失败"
  kubectl apply -f "$RENDER_TMP" >/dev/null \
    || die_stage "清单渲染与 apply" "kubectl apply 失败"
}

# wait_http 就绪窗口内轮询容器内 HTTP 端点到 200（D193）：网关 GET /health
# （D23）、决策 GET /healthz（D87、D317，经 -admin-listen :9201 的管理端点，
# D203；判据是进程装配与 gRPC 监听完成，重建窗口与失联状态不参与）。
# 超时以退出码 1 结束，已 apply 的资源保留现场（D194）。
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
  echo "cluster: 四组件就绪"
  kubectl get svc,pods -n "$NAMESPACE" -o wide
}

# stage_down 删除目标集群；对不存在的集群名直接以 0 返回（D194）。
stage_down() {
  if kind get clusters | grep -qx "$CLUSTER_NAME"; then
    kind delete cluster --name "$CLUSTER_NAME" >/dev/null \
      || die_stage "集群删除" "kind delete cluster 失败"
    echo "cluster: 已删除集群 $CLUSTER_NAME"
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

# check_resource_prefix 判渲染产物里指定 kind 与名字前缀的资源齐备（D193），
# 供 configMapGenerator 生成的内容哈希后缀名使用。
check_resource_prefix() { # check_resource_prefix <渲染文件> <kind> <name前缀>
  awk -v kind="$2" -v prefix="$3" '
    BEGIN { ok = 0; ink = 0 }
    /^[[:space:]]*-?[[:space:]]*(apiVersion|kind):/ {
      if ($0 ~ /kind:/) { ink = ($0 ~ ("kind:[[:space:]]*" kind "$")) }
    }
    ink && /^[[:space:]]*name:[[:space:]]*/ {
      n = $0; sub(/^[[:space:]]*name:[[:space:]]*/, "", n)
      if (n ~ ("^" prefix)) { ok = 1; exit }
    }
    END { exit !ok }
  ' "$1"
}

# stage_check 渲染 overlay 并校验资源齐备与镜像标签一致，不访问集群（D193、
# D222）：先校验 mock 四组件，再渲染 real overlay 校验真副本资源；校验失败
# 以退出码 1 结束。
stage_check() {
  RENDER_TMP="$(mktemp)"
  render_overlay "$REPO_ROOT/deploy/overlays/mock" > "$RENDER_TMP" \
    || die_stage "check 渲染" "kubectl kustomize 渲染失败"
  local kind name
  while read -r kind name; do
    check_resource "$RENDER_TMP" "$kind" "$name" \
      || die_stage "check 渲染" "渲染产物缺资源 $kind/$name"
  done <<'EOF'
Deployment	kvferry-gateway
Deployment	kvferry-decision
StatefulSet	kvferry-replica-mock
DaemonSet	kvferry-storage-local
DaemonSet	kvferry-storage-remote
Service	kvferry-gateway
Service	kvferry-decision
Service	kvferry-replica-mock
ConfigMap	kvferry-replica-mock-config
EOF
  # 集群段五段 ConfigMap（D193、D307）：configMapGenerator 名字带内容哈希
  # 后缀，按前缀校验齐备；storage 拆 env 段与 files 段，两段分别校验。
  local seg
  for seg in nodes storage storage-files decision gateway; do
    check_resource_prefix "$RENDER_TMP" ConfigMap "kvferry-cluster-$seg-" \
      || die_stage "check 渲染" "渲染产物缺集群段 ConfigMap kvferry-cluster-$seg"
  done
  # 镜像标签一致（D197）：渲染产物中四组件镜像的 tag 必须唯一。
  local tags
  tags="$(grep -o 'image: '"$IMAGE_PREFIX"'/[^[:space:]]*' "$RENDER_TMP" \
    | awk -F: '{print $NF}' | sort -u)"
  [ "$(printf '%s\n' "$tags" | grep -c .)" -eq 1 ] \
    || die_stage "check 渲染" "四组件镜像标签不一致: $tags"
  # 真副本渲染检查（D222、D223）：mock 校验全部跑完后再渲染 real 覆盖
  # RENDER_TMP；校验 StatefulSet/kvferry-replica 与 Service/kvferry-replica
  # 齐备，镜像引用 tag 与 real overlay 的 newTag 一致。
  render_overlay "$REPO_ROOT/deploy/overlays/real" > "$RENDER_TMP" \
    || die_stage "check 渲染" "kubectl kustomize 渲染 real overlay 失败"
  check_resource "$RENDER_TMP" StatefulSet kvferry-replica \
    || die_stage "check 渲染" "渲染产物缺资源 StatefulSet/kvferry-replica"
  check_resource "$RENDER_TMP" Service kvferry-replica \
    || die_stage "check 渲染" "渲染产物缺资源 Service/kvferry-replica"
  local rtag
  rtag="$(read_new_tag "$REPO_ROOT/deploy/overlays/real/kustomization.yaml" "$IMAGE_PREFIX/kvferry-replica")"
  [ -n "$rtag" ] || die_stage "check 渲染" "real overlay 缺 $IMAGE_PREFIX/kvferry-replica 的 newTag"
  grep -q "image: $IMAGE_PREFIX/kvferry-replica:$rtag\$" "$RENDER_TMP" \
    || die_stage "check 渲染" "渲染产物中 kvferry-replica 镜像引用与 real overlay newTag $rtag 不一致"
  echo "cluster: check 通过，mock 四组件资源齐备且镜像标签一致（$tags），real 真副本资源齐备且镜像 tag 为 $rtag"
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
      stage_prereqs
      stage_check
      ;;
  esac
}

main "$@"