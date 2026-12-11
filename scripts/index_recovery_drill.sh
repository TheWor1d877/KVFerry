#!/usr/bin/env bash
# 决策进程崩溃恢复演练（D280）：删除决策 Pod，等重建窗口关闭后重复漂移检查，
# 直到索引与存储登记零差异或超时。路径按仓库根解析。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON="${PYTHON:-python3}"
NAMESPACE="kvferry"
NODE=""
TIMEOUT_S=300
STORAGE_ADMIN_PORT=9102
DECISION_ADMIN_PORT=9201
LOCAL_DECISION_PORT="${LOCAL_DECISION_PORT:-19201}"
PF_PID=""

usage() {
    printf 'usage: %s --node <node> [--namespace kvferry] [--timeout-s 300]\n' "$(basename "$0")" >&2
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --namespace) NAMESPACE="$2"; shift 2 ;;
        --node) NODE="$2"; shift 2 ;;
        --timeout-s) TIMEOUT_S="$2"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) usage; exit 2 ;;
    esac
done

if [[ -z "$NODE" ]]; then
    usage
    exit 2
fi

log() { printf '%s\n' "$*"; }
fail() { printf 'drill failed: %s\n' "$*" >&2; exit 1; }

stop_port_forward() {
    if [[ -n "$PF_PID" ]]; then
        kill "$PF_PID" 2>/dev/null || true
        wait "$PF_PID" 2>/dev/null || true
        PF_PID=""
    fi
}
trap stop_port_forward EXIT

start_port_forward() {
    local pod="$1"
    stop_port_forward
    kubectl -n "$NAMESPACE" port-forward "pod/$pod" "${LOCAL_DECISION_PORT}:${DECISION_ADMIN_PORT}" >/dev/null 2>&1 &
    PF_PID=$!
}

http_ready() {
    local url="$1"
    "$PYTHON" - "$url" <<'PY' >/dev/null 2>&1
import sys
import urllib.request

urllib.request.urlopen(sys.argv[1], timeout=2).read()
PY
}

wait_ready() {
    local deadline=$((SECONDS + TIMEOUT_S))
    while (( SECONDS < deadline )); do
        if http_ready "http://127.0.0.1:${LOCAL_DECISION_PORT}/healthz"; then
            return 0
        fi
        sleep 1
    done
    return 1
}

decision_pod() {
    kubectl -n "$NAMESPACE" get pods -l app=kvferry-decision \
        -o jsonpath='{.items[0].metadata.name}'
}

storage_addr() {
    local pod ip
    pod="$(kubectl -n "$NAMESPACE" get pods \
        -l 'app in (kvferry-storage-local,kvferry-storage-remote)' \
        --field-selector "spec.nodeName=${NODE}" -o jsonpath='{.items[0].metadata.name}')"
    [[ -n "$pod" ]] || fail "no storage pod on node ${NODE}"
    ip="$(kubectl -n "$NAMESPACE" get pod "$pod" -o jsonpath='{.status.podIP}')"
    [[ -n "$ip" ]] || fail "storage pod ${pod} has no podIP"
    printf '%s:%s' "$ip" "$STORAGE_ADMIN_PORT"
}

drift_once() {
    local out rc
    if out="$("$PYTHON" "$ROOT/scripts/check_index_drift.py" \
        --storage "$STORAGE_ADDR" \
        --decision "127.0.0.1:${LOCAL_DECISION_PORT}" \
        --node "$NODE" --timeout 5 2>&1)"; then
        rc=0
    else
        rc=$?
    fi
    printf '%s\n' "$out"
    return "$rc"
}

json_field() {
    "$PYTHON" -c 'import json,sys; print(json.load(sys.stdin).get(sys.argv[1], ""))' "$1" <<<"$2" 2>/dev/null || true
}

STORAGE_ADDR="$(storage_addr)"
log "storage=${STORAGE_ADDR} node=${NODE} namespace=${NAMESPACE}"

BEFORE_POD="$(decision_pod)"
[[ -n "$BEFORE_POD" ]] || fail "no decision pod in namespace ${NAMESPACE}"
start_port_forward "$BEFORE_POD"
wait_ready || fail "decision admin not ready before restart"

if BEFORE_OUT="$(drift_once)"; then
    :
else
    BEFORE_RC=$?
    log "pre-restart drift check exit=${BEFORE_RC}"
fi
BEFORE_COUNT="$(json_field storage_count "$BEFORE_OUT")"
BEFORE_DRIFT="$(json_field drift "$BEFORE_OUT")"
log "restart before count=${BEFORE_COUNT:-unknown} drift=${BEFORE_DRIFT:-unknown}"
stop_port_forward

START_TS=$SECONDS
kubectl -n "$NAMESPACE" delete pod "$BEFORE_POD" --wait=false
kubectl -n "$NAMESPACE" rollout status deployment/kvferry-decision --timeout="${TIMEOUT_S}s" || fail "decision rollout not ready"

AFTER_POD="$(decision_pod)"
[[ -n "$AFTER_POD" ]] || fail "decision pod missing after restart"
start_port_forward "$AFTER_POD"
wait_ready || fail "decision admin not ready after restart"

DEADLINE=$((SECONDS + TIMEOUT_S))
FINAL_OUT=""
while (( SECONDS < DEADLINE )); do
    if FINAL_OUT="$(drift_once)"; then
        FINAL_RC=0
    else
        FINAL_RC=$?
    fi
    FINAL_DRIFT="$(json_field drift "$FINAL_OUT")"
    if [[ "$FINAL_DRIFT" == "[]" ]]; then
        break
    fi
    log "drift not converged (exit=${FINAL_RC}), retrying"
    sleep 2
done

ELAPSED=$((SECONDS - START_TS))
AFTER_COUNT="$(json_field storage_count "$FINAL_OUT")"
AFTER_DRIFT="$(json_field drift "$FINAL_OUT")"
log "restart after count=${AFTER_COUNT:-unknown} drift=${AFTER_DRIFT:-unknown} elapsed=${ELAPSED}s"

if [[ "$AFTER_DRIFT" != "[]" ]]; then
    fail "index drift did not converge to zero within ${TIMEOUT_S}s"
fi
log "drill completed: drift=0"
