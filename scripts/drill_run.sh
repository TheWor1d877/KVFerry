#!/usr/bin/env bash
# 演练动作脚本（D199）：kill-storage、kill-replica、cut-data-plane、
# resume-data-plane、collect、restart-loop 六个子命令。动作前向
# KVFERRY_DRILL_RECORD_PATH 指向的 JSONL 文件追加动作行（D209）：ts_ms、node、
# method、events 空数组。cut-data-plane 缺省在存储 Pod 所在节点容器的 INPUT
# 链丢弃外部到存储节点 :9100 的数据面流量（hostNetwork 下 Pod IP 即节点容器
# IP，跨节点访问必经该节点容器 INPUT），并在目标节点补 FORWARD 与 OUTPUT 覆盖
# 本节点内经转发与本节点内探测流量；--heartbeat 变体在目标节点 OUTPUT 链丢弃
# 存储 Pod 出向到决策服务 :9200 的心跳流量；--all 同断。演练规则带 kvferry-drill
# 注释，resume-data-plane 遍历全部 kind 节点按注释清除演练规则。
# restart-loop 按次数反复重启目标节点上指定组件的 Pod 并等待重新 Ready（M9
# 生命周期彩排），每次间隔与 Ready 超时可经 env 调整。退出码：0 成功，1 目标
# 节点不存在或动作失败或 Pod 未回 Ready，2 参数非法（含
# KVFERRY_DRILL_RECORD_PATH 未读取到）。
#
# 用法：
#   bash scripts/drill_run.sh kill-storage <节点名>
#   bash scripts/drill_run.sh kill-replica <节点名>
#   bash scripts/drill_run.sh cut-data-plane <节点名> [--heartbeat|--all]
#   bash scripts/drill_run.sh resume-data-plane <节点名>
#   bash scripts/drill_run.sh collect
#   bash scripts/drill_run.sh restart-loop <节点名> <组件> <次数> [间隔秒]
#     组件取 storage|replica|decision 短名，间隔秒缺省 5
set -euo pipefail

CLUSTER_NAME="${KVFERRY_CLUSTER_NAME:-kvferry-dev}"
NAMESPACE="kvferry"
DRILL_COMMENT="kvferry-drill"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# restart-loop 参数（M9）：每次重启间隔、组件回 Ready 超时与就绪轮询间隔，
# env 可调，间隔也可作 restart-loop 第 4 个位置参数显式传入。
RESTART_INTERVAL_S="${KVFERRY_DRILL_RESTART_INTERVAL_S:-5}"
RESTART_READY_TIMEOUT_S="${KVFERRY_DRILL_RESTART_READY_TIMEOUT_S:-150}"
RESTART_POLL_S="${KVFERRY_DRILL_RESTART_POLL_S:-3}"

usage_exit() { # usage_exit <退出码>
  cat >&2 <<'EOF'
用法: bash scripts/drill_run.sh kill-storage|kill-replica|cut-data-plane|resume-data-plane <节点名> [--heartbeat|--all]
      bash scripts/drill_run.sh collect
      bash scripts/drill_run.sh restart-loop <节点名> <组件> <次数> [间隔秒]
        组件取 storage|replica|decision 短名，间隔秒缺省 5
EOF
  exit "$1"
}

# require_record_path 校验演练记录路径（D209）：未读取到时以退出码 2 结束不落盘。
require_record_path() {
  [ -n "${KVFERRY_DRILL_RECORD_PATH:-}" ] || usage_exit 2
}

# append_action_line 追加动作行（D209）：ts_ms 毫秒时刻、node 节点名、method
# 动作名、events 空数组。
append_action_line() { # append_action_line <节点名> <method>
  local ts_ms node method
  ts_ms="$(date +%s%3N)"
  node="$1"
  method="$2"
  printf '{"ts_ms":%s,"node":"%s","method":"%s","events":[]}\n' \
    "$ts_ms" "$node" "$method" >> "$KVFERRY_DRILL_RECORD_PATH"
}

# check_node 校验目标节点属于目标 kind 集群（D199）：不存在以退出码 1 结束。
check_node() { # check_node <节点名>
  local node="$1"
  if ! kind get nodes --name "$CLUSTER_NAME" 2>/dev/null | grep -qx "$node"; then
    echo "drill_run: 节点 $node 不属于集群 $CLUSTER_NAME" >&2
    exit 1
  fi
}

# STORAGE_APP_SELECTOR 两个存储工作负载的 app 标签集合选择器（M5）：数据面
# 演练要覆盖本地与远端两种角色的存储 Pod。
STORAGE_APP_SELECTOR='app in (kvferry-storage-local,kvferry-storage-remote)'

# storage_pod_ips 输出全部存储 Pod 的 IP 列表（hostNetwork，空间分隔）。
storage_pod_ips() {
  kubectl get pods -n "$NAMESPACE" -l "$STORAGE_APP_SELECTOR" \
    -o jsonpath='{range .items[*]}{.status.podIP}{"\n"}{end}' | grep . || true
}

# storage_pod_node_pairs 输出「节点名 存储 Pod IP」对（hostNetwork 下 Pod IP
# 即所在节点容器 IP），cut_data_plane 按落点节点插 INPUT 链演练规则。
storage_pod_node_pairs() {
  kubectl get pods -n "$NAMESPACE" -l "$STORAGE_APP_SELECTOR" \
    -o jsonpath='{range .items[*]}{.spec.nodeName}{" "}{.status.podIP}{"\n"}{end}' | grep . || true
}

# decision_pod_ip 输出决策 Pod 的 IP。
decision_pod_ip() {
  kubectl get pods -n "$NAMESPACE" -l app=kvferry-decision \
    -o jsonpath='{range .items[*]}{.status.podIP}{"\n"}{end}' | grep . | head -1
}

# delete_pods_on_node 删除目标节点上指定 app 标签的 Pod，控制器在同节点
# （DaemonSet）或其余节点（Deployment）拉起替换。
delete_pods_on_node() { # delete_pods_on_node <节点名> <app 标签值>
  local node="$1" app="$2" pods
  pods="$(kubectl get pods -n "$NAMESPACE" -l "app=$app" \
    --field-selector "spec.nodeName=$node" -o name)"
  if [ -z "$pods" ]; then
    echo "drill_run: 节点 $node 上没有 app=$app 的 Pod" >&2
    exit 1
  fi
  # shellcheck disable=SC2086
  kubectl delete -n "$NAMESPACE" --force --grace-period=0 $pods >/dev/null
  echo "drill_run: 已删除节点 $node 上的 $app Pod: $pods"
}

# replica_app_label 副本组件 app 标签按部署形态取（D222）：真副本 StatefulSet
# kvferry-replica 存在且 spec.replicas 大于 0 即 real 形态；sts 存在但副本数为 0
#（腾卡缩容）时真副本无 Pod，按 mock 副本 kvferry-replica-mock 解析。
replica_app_label() {
  local replicas
  replicas="$(kubectl get sts -n "$NAMESPACE" kvferry-replica \
    -o jsonpath='{.spec.replicas}' 2>/dev/null)"
  if [ -n "$replicas" ] && [ "$replicas" -gt 0 ]; then
    echo "kvferry-replica"
  else
    echo "kvferry-replica-mock"
  fi
}

# storage_app_label 存储组件 app 标签按节点角色取（M5）：节点标签
# kvferry.io/storage=remote 取 kvferry-storage-remote，其余取
# kvferry-storage-local。
storage_app_label() { # storage_app_label <节点名>
  local role
  role="$(kubectl get node "$1" \
    -o jsonpath='{.metadata.labels.kvferry\.io/storage}' 2>/dev/null)"
  if [ "$role" = "remote" ]; then
    echo "kvferry-storage-remote"
  else
    echo "kvferry-storage-local"
  fi
}

# component_app_label 组件短名映射 Pod app 标签（M9 restart-loop）：storage、
# replica、decision 三个短名，其余值判参数非法；replica 随部署形态取，
# storage 随目标节点角色取。
component_app_label() { # component_app_label <组件短名> <节点名>
  case "$1" in
    storage) storage_app_label "$2" ;;
    replica) replica_app_label ;;
    decision) echo "kvferry-decision" ;;
    *) usage_exit 2 ;;
  esac
}

# wait_component_ready 等待指定 app 标签的 Pod 全部回 Ready：按 deadline 轮询
# kubectl wait，就绪返回 0，超时返回 1。
wait_component_ready() { # wait_component_ready <app 标签> <超时秒>
  local app="$1" timeout_s="$2"
  local deadline
  deadline=$(( $(date +%s) + timeout_s ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if kubectl wait --for=condition=Ready pods -n "$NAMESPACE" -l "app=$app" \
      --timeout=10s >/dev/null 2>&1; then
      return 0
    fi
    sleep "$RESTART_POLL_S"
  done
  return 1
}

# restart_loop 按次数反复重启目标节点上指定组件的 Pod（M9 生命周期彩排）：
# 每轮 delete_pods_on_node 后等待 Pod 重新 Ready，就绪后按配置间隔进入下一
# 轮；任一轮未在超时内回 Ready 以退出码 1 结束。每轮向演练记录追加动作行。
restart_loop() { # restart_loop <节点名> <组件短名> <次数> [间隔秒]
  local node="$1" component="$2" times="$3"
  local interval="${4:-$RESTART_INTERVAL_S}"
  local app i
  # 组件短名映射失败时 component_app_label 以退出码 2 结束，须在赋值语句上
  # 显式接住（命令替换子 shell 的退出不会被 local 声明吞掉）。
  app="$(component_app_label "$component" "$node")" || exit 2
  case "$times" in
    ''|*[!0-9]*|0) usage_exit 2 ;;
  esac
  case "$interval" in
    ''|*[!0-9]*) usage_exit 2 ;;
  esac
  for ((i = 1; i <= times; i++)); do
    append_action_line "$node" "restart-loop"
    delete_pods_on_node "$node" "$app"
    if ! wait_component_ready "$app" "$RESTART_READY_TIMEOUT_S"; then
      echo "drill_run: 第 $i 次重启后 $app 未在 ${RESTART_READY_TIMEOUT_S}s 内回 Ready" >&2
      return 1
    fi
    if [ "$i" -lt "$times" ]; then
      sleep "$interval"
    fi
  done
  echo "drill_run: 节点 $node 上的 $app 已重启 $times 次"
}

# iptables_rules_dump 输出目标节点带演练注释的全部规则（FORWARD 与 OUTPUT 链）。
iptables_rules_dump() { # iptables_rules_dump <节点名>
  docker exec "$1" iptables -S FORWARD 2>/dev/null || true
  docker exec "$1" iptables -S INPUT 2>/dev/null || true
  docker exec "$1" iptables -S OUTPUT 2>/dev/null || true
}

# cut_data_plane 插入演练规则（D199）：数据面 DROP 逐存储 Pod 落到该 Pod 所
# 在节点容器的 INPUT 链（跨节点访问存储必经），目标节点另插 FORWARD 与
# OUTPUT 覆盖本节点内经转发与节点内探测流量；--heartbeat 在目标节点 OUTPUT
# 链对决策 Pod IP 插心跳 DROP；--all 两者同插。规则只匹配目标端口，心跳通
# 道与数据面互不影响。规则节点集合记 DRILL_RULES_NODE（空格分隔）供恢复与
# 退出兜底遍历。
cut_data_plane() { # cut_data_plane <节点名> <--heartbeat|--all|无>
  local node="$1" variant="${2:-}"
  local ips ip dip
  ips="$(storage_pod_ips)"
  [ -n "$ips" ] || { echo "drill_run: 未发现存储 Pod IP" >&2; exit 1; }
  case "$variant" in
    ""|--heartbeat|--all) ;;
    *) usage_exit 2 ;;
  esac
  if [ -z "$variant" ] || [ "$variant" = "--all" ]; then
    DRILL_RULES_NODE=""
    while IFS=' ' read -r pod_node ip; do
      [ -n "$pod_node" ] || continue
      case " $DRILL_RULES_NODE " in
        *" $pod_node "*) ;;
        *) DRILL_RULES_NODE="$DRILL_RULES_NODE $pod_node" ;;
      esac
      docker exec "$pod_node" iptables -I INPUT 1 -p tcp -m tcp \
        -d "$ip" --dport 9100 -m comment --comment "$DRILL_COMMENT" -j DROP
    done <<EOF
$(storage_pod_node_pairs)
EOF
    for ip in $ips; do
      docker exec "$node" iptables -I FORWARD 1 -p tcp -m tcp \
        -d "$ip" --dport 9100 -m comment --comment "$DRILL_COMMENT" -j DROP
      docker exec "$node" iptables -I OUTPUT 1 -p tcp -m tcp \
        -d "$ip" --dport 9100 -m comment --comment "$DRILL_COMMENT" -j DROP
    done
    case " $DRILL_RULES_NODE " in
      *" $node "*) ;;
      *) DRILL_RULES_NODE="$DRILL_RULES_NODE $node" ;;
    esac
    echo "drill_run: 节点 $node 数据面规则已插入（存储 Pod 落点节点 INPUT + 目标节点 FORWARD/OUTPUT，存储节点 :9100）"
  fi
  if [ "$variant" = "--heartbeat" ] || [ "$variant" = "--all" ]; then
    dip="$(decision_pod_ip)"
    [ -n "$dip" ] || { echo "drill_run: 未发现决策 Pod IP" >&2; exit 1; }
    docker exec "$node" iptables -I OUTPUT 1 -p tcp -m tcp \
      -d "$dip" --dport 9200 -m comment --comment "$DRILL_COMMENT" -j DROP
    case " $DRILL_RULES_NODE " in
      *" $node "*) ;;
      *) DRILL_RULES_NODE="$DRILL_RULES_NODE $node" ;;
    esac
    echo "drill_run: 节点 $node 心跳规则已插入（决策服务 $dip:9200）"
  fi
}

# resume_data_plane 清除全部 kind 节点上的演练规则（D199）：规则节点集合跨
# drill_bench 的多次调用进程不可见，恢复与兜底一律按 kvferry-drill 注释遍历
# 全部节点反解删除，FORWARD、INPUT 与 OUTPUT 链都清理；无规则的节点跳过。
resume_data_plane() { # resume_data_plane <节点名>（参数保留兼容调用方，实际全节点清理）
  local node="${1:-}" target removed
  for target in $(kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null); do
    removed=0
    local rules
    rules="$(iptables_rules_dump "$target" | grep "$DRILL_COMMENT" || true)"
    if [ -z "$rules" ]; then
      continue
    fi
    while IFS= read -r rule; do
      rule="${rule#-A }"
      local chain
      chain="${rule%% *}"
      local spec
      spec="${rule#"$chain" }"
      if docker exec "$target" iptables -D "$chain" $spec 2>/dev/null; then
        removed=$((removed + 1))
      fi
    done <<EOF
$rules
EOF
    echo "drill_run: 节点 $target 已清除 $removed 条演练规则"
  done
  DRILL_RULES_NODE=""
}

main() {
  local action="${1:-}"
  [ -n "$action" ] || usage_exit 2
  shift
  case "$action" in
    kill-storage | kill-replica | cut-data-plane | resume-data-plane)
      require_record_path
      [ $# -ge 1 ] || usage_exit 2
      local node="$1"
      check_node "$node"
      append_action_line "$node" "$action"
      case "$action" in
        kill-storage) delete_pods_on_node "$node" "$(storage_app_label "$node")" ;;
        kill-replica) delete_pods_on_node "$node" "$(replica_app_label)" ;;
        cut-data-plane) cut_data_plane "$node" "${2:-}" ;;
        resume-data-plane) resume_data_plane "$node" ;;
      esac
      ;;
    collect)
      exec python3 "$SCRIPT_DIR/drill_collect.py" "$@"
      ;;
    restart-loop)
      require_record_path
      [ $# -ge 3 ] || usage_exit 2
      local node="$1" component="$2" times="$3"
      check_node "$node"
      restart_loop "$node" "$component" "$times" "${4:-}" || exit 1
      ;;
    *)
      usage_exit 2
      ;;
  esac
}

# 跑后兜底清理（M8）：仅异常退出（rc 非 0）时兜底清除演练规则；正常退出
# （cut 成功 rc=0）必须保留规则——drill_bench 的 cut 与 resume 是两次独立
# 调用进程，规则要活到后续 resume-data-plane 才清理，正常退出就清会让
# cut-data-plane 的故障注入从未生效。DRILL_RULES_NODE 记插过规则的节点集
# 合，HUP/INT/TERM 先转为 exit 走同一兜底。清理不改变原退出码。
DRILL_RULES_NODE=""
cleanup_on_exit() {
  local rc=$?
  if [ "$rc" -ne 0 ] && [ -n "$DRILL_RULES_NODE" ]; then
    resume_data_plane "$DRILL_RULES_NODE" >/dev/null 2>&1 || true
  fi
  exit "$rc"
}
trap cleanup_on_exit EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

main "$@"