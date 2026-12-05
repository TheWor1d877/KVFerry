#!/usr/bin/env bash
# 演练动作脚本（D199）：kill-storage、kill-replica、cut-data-plane、
# resume-data-plane、collect 五个子命令。动作前向 KVFERRY_DRILL_RECORD_PATH
# 指向的 JSONL 文件追加动作行（D209）：ts_ms、node、method、events 空数组。
# cut-data-plane 缺省在目标节点 FORWARD 链丢弃副本 Pod 出向到存储节点 :9100
# 的数据面流量；--heartbeat 变体在 OUTPUT 链丢弃该节点存储 Pod（hostNetwork）
# 出向到决策服务 :9200 的心跳流量；--all 同断。演练规则带 kvferry-drill 注释，
# resume-data-plane 按注释清除该节点全部演练规则。退出码：0 成功，1 目标节点
# 不存在或动作失败，2 参数非法（含 KVFERRY_DRILL_RECORD_PATH 未读取到）。
#
# 用法：
#   bash scripts/drill_run.sh kill-storage <节点名>
#   bash scripts/drill_run.sh kill-replica <节点名>
#   bash scripts/drill_run.sh cut-data-plane <节点名> [--heartbeat|--all]
#   bash scripts/drill_run.sh resume-data-plane <节点名>
#   bash scripts/drill_run.sh collect
set -euo pipefail

CLUSTER_NAME="${KVFERRY_CLUSTER_NAME:-kvferry-dev}"
NAMESPACE="kvferry"
DRILL_COMMENT="kvferry-drill"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

usage_exit() { # usage_exit <退出码>
  cat >&2 <<'EOF'
用法: bash scripts/drill_run.sh kill-storage|kill-replica|cut-data-plane|resume-data-plane <节点名> [--heartbeat|--all]
      bash scripts/drill_run.sh collect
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

# storage_pod_ips 输出全部存储 Pod 的 IP 列表（hostNetwork，空间分隔）。
storage_pod_ips() {
  kubectl get pods -n "$NAMESPACE" -l app=kvferry-storage \
    -o jsonpath='{range .items[*]}{.status.podIP}{"\n"}{end}' | grep . || true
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

# iptables_rules_dump 输出目标节点带演练注释的全部规则（FORWARD 与 OUTPUT 链）。
iptables_rules_dump() { # iptables_rules_dump <节点名>
  docker exec "$1" iptables -S FORWARD 2>/dev/null || true
  docker exec "$1" iptables -S OUTPUT 2>/dev/null || true
}

# cut_data_plane 插入演练规则（D199）：缺省按存储 Pod IP 逐条在 FORWARD 链插
# 数据面 DROP；--heartbeat 在 OUTPUT 链对决策 Pod IP 插心跳 DROP；--all 两者
# 同插。规则只匹配目标端口，心跳通道与数据面互不影响。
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
    for ip in $ips; do
      docker exec "$node" iptables -I FORWARD 1 -p tcp -m tcp \
        -d "$ip" --dport 9100 -m comment --comment "$DRILL_COMMENT" -j DROP
      docker exec "$node" iptables -I OUTPUT 1 -p tcp -m tcp \
        -d "$ip" --dport 9100 -m comment --comment "$DRILL_COMMENT" -j DROP
    done
    echo "drill_run: 节点 $node 数据面规则已插入（FORWARD 覆盖副本 Pod 流量、OUTPUT 覆盖节点内探测流量，存储节点 :9100）"
  fi
  if [ "$variant" = "--heartbeat" ] || [ "$variant" = "--all" ]; then
    dip="$(decision_pod_ip)"
    [ -n "$dip" ] || { echo "drill_run: 未发现决策 Pod IP" >&2; exit 1; }
    docker exec "$node" iptables -I OUTPUT 1 -p tcp -m tcp \
      -d "$dip" --dport 9200 -m comment --comment "$DRILL_COMMENT" -j DROP
    echo "drill_run: 节点 $node 心跳规则已插入（决策服务 $dip:9200）"
  fi
}

# resume_data_plane 清除目标节点全部演练规则（D199）：按 kvferry-drill 注释
# 从 iptables -S 输出反解删除，FORWARD 与 OUTPUT 链都清理。
resume_data_plane() { # resume_data_plane <节点名>
  local node="$1"
  local rules removed=0
  rules="$(iptables_rules_dump "$node" | grep "$DRILL_COMMENT" || true)"
  if [ -z "$rules" ]; then
    echo "drill_run: 节点 $node 无演练规则"
    return 0
  fi
  while IFS= read -r rule; do
    rule="${rule#-A }"
    local chain
    chain="${rule%% *}"
    local spec
    spec="${rule#"$chain" }"
    if docker exec "$node" iptables -D "$chain" $spec 2>/dev/null; then
      removed=$((removed + 1))
    fi
  done <<EOF
$rules
EOF
  echo "drill_run: 节点 $node 已清除 $removed 条演练规则"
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
        kill-storage) delete_pods_on_node "$node" kvferry-storage ;;
        kill-replica) delete_pods_on_node "$node" kvferry-replica-mock ;;
        cut-data-plane) cut_data_plane "$node" "${2:-}" ;;
        resume-data-plane) resume_data_plane "$node" ;;
      esac
      ;;
    collect)
      exec python3 "$SCRIPT_DIR/drill_collect.py" "$@"
      ;;
    *)
      usage_exit 2
      ;;
  esac
}

main "$@"