"""演练记录采集与对账（D209、D201）。

collect 读两路数据源并转写成事件行追加进 KVFERRY_DRILL_RECORD_PATH 指向的
JSONL 记录文件：网关 GET /drill-events 按查询参数 cursor 从 0 起逐批拉增量到
返回空数组，新游标取响应头 X-Drill-Cursor，不清空不消费（D22、R124）；决策侧
经 kubectl exec 读退回与降级事件表与违约事件清单文件（KVFERRY_DECISION_FALL
BACK_EVENT_PATH、KVFERRY_DECISION_PROMISE_EVENT_PATH 注入路径，D124、D126），
文件不存在按空表处理。events 数组元素取两形态：网关事件记
``{"source": "gateway", "event": <响应原文对象>}``，决策事件记
``{"source": "<事件表文件名>", "line": <行号>}``。两路数据源全程只读（R124）。

对账模式（--verify）重采数据源与记录文件中已转写的事件行逐条比对，输出一致
与差异条数；差异明细进 stderr。退出码：0 成功，1 采集或对账失败，2 参数非法。
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request

GATEWAY_ADDR_DEFAULT = "http://127.0.0.1:19000"
NAMESPACE_DEFAULT = "kvferry"
DECISION_FILES_DEFAULT = (
    "/tmp/kvferry-decision-fallback-events.jsonl,"
    "/tmp/kvferry-decision-promise-events.jsonl"
)
DRILL_DECISION_PATH_ENV = "KVFERRY_DRILL_DECISION_EVENT_FILES"


def load_env() -> dict[str, str]:
    """读环境变量：记录路径必填（D209），其余项带缺省。"""
    record_path = os.environ.get("KVFERRY_DRILL_RECORD_PATH", "")
    if not record_path:
        print("drill_collect: 未读取到 KVFERRY_DRILL_RECORD_PATH", file=sys.stderr)
        raise SystemExit(2)
    return {
        "record_path": record_path,
        "gateway_addr": os.environ.get("KVFERRY_GATEWAY_ADDR", GATEWAY_ADDR_DEFAULT),
        "namespace": os.environ.get("KVFERRY_NAMESPACE", NAMESPACE_DEFAULT),
        "decision_files": os.environ.get(DRILL_DECISION_PATH_ENV, DECISION_FILES_DEFAULT),
    }


def fetch_gateway_events(gateway_addr: str) -> list[dict]:
    """按游标逐批拉网关事件到空数组（D22）：每批携带 cursor 查询参数，新游标取
    X-Drill-Cursor 响应头，重复批次内容一致（R124 只读）。"""
    events: list[dict] = []
    cursor = 0
    while True:
        url = gateway_addr.rstrip("/") + f"/drill-events?cursor={cursor}"
        try:
            with urllib.request.urlopen(url, timeout=10) as resp:
                next_cursor = int(resp.headers.get("X-Drill-Cursor", cursor))
                batch = json.load(resp)
        except (urllib.error.URLError, ValueError, json.JSONDecodeError) as exc:
            print(f"drill_collect: 网关事件拉取失败: {exc}", file=sys.stderr)
            raise SystemExit(1) from exc
        if not isinstance(batch, list) or any(not isinstance(e, dict) for e in batch):
            print("drill_collect: 网关事件响应不是 JSON 对象数组", file=sys.stderr)
            raise SystemExit(1)
        events.extend(batch)
        if not batch or next_cursor <= cursor:
            return events
        cursor = next_cursor


def read_decision_events(namespace: str, files: str) -> list[dict]:
    """经 kubectl exec 读决策事件表文件逐行编号（D201）：文件缺失按空表处理，
    行号 1 起；文件内容只读不改（R124）。"""
    out: list[dict] = []
    for path in [p for p in files.split(",") if p]:
        name = os.path.basename(path)
        result = subprocess.run(
            ["kubectl", "exec", "-n", namespace, "deploy/kvferry-decision", "--",
             "cat", path],
            capture_output=True, text=True, timeout=30, check=False,
        )
        if result.returncode != 0:
            combined = (result.stderr or "") + (result.stdout or "")
            if "No such file" in combined or "does not exist" in combined:
                continue
            print(f"drill_collect: 读取 {name} 失败: {combined.strip()}", file=sys.stderr)
            raise SystemExit(1)
        for line_no, line in enumerate(result.stdout.splitlines(), start=1):
            line = line.strip()
            if not line:
                continue
            try:
                payload = json.loads(line)
            except json.JSONDecodeError as exc:
                print(f"drill_collect: {name} 第 {line_no} 行非法 JSON: {exc}", file=sys.stderr)
                raise SystemExit(1) from exc
            out.append({"name": name, "line": line_no, "payload": payload})
    return out


def _payload_of(item: dict) -> dict:
    """事件条目的原始载荷：决策事件条目包一层（name、line），载荷取 payload；
    网关事件条目本身就是载荷原文。"""
    payload = item.get("payload")
    if payload is None:
        return item
    return payload


def event_ts_ms(item: dict) -> int:
    """事件条目的毫秒时刻：网关事件取 ts_ms，决策事件行取 timestamp_ms（D86），
    违约事件行取 ts_ms（D126 行结构），缺失取 0 排序兜底。"""
    payload = _payload_of(item)
    value = payload.get("ts_ms")
    if value is None:
        value = payload.get("timestamp_ms")
    return int(value or 0)


def event_method(item: dict) -> str:
    """事件类型：网关事件取 action（remove、recover、reroute，D22）；决策事件
    取 kind（enter、recover、measurement_anomaly、table_switch，D86）或 promise
    （违约事件，D126）。"""
    payload = _payload_of(item)
    for key in ("action", "kind", "promise"):
        if payload.get(key):
            return str(payload[key])
    return "unknown"


def event_node(item: dict) -> str:
    """事件节点编号：网关事件取 node，决策事件行无节点编号记空串（D209）。"""
    payload = _payload_of(item)
    return str(payload.get("node") or "")


def transcribe(gateway_events: list[dict], decision_events: list[dict]) -> list[dict]:
    """两路事件按 ts_ms 升序转写成事件行（D209、D201）：ts_ms、node、method、
    events 引用数组；同毫秒事件按网关在前决策在后稳定排序。"""
    items: list[tuple[int, int, dict]] = []
    for event in gateway_events:
        items.append((event_ts_ms(event), 0, event))
    for event in decision_events:
        items.append((event_ts_ms(event), 1, event))
    items.sort(key=lambda item: (item[0], item[1]))
    rows: list[dict] = []
    for ts_ms, kind, event in items:
        if kind == 0:
            ref = {"source": "gateway", "event": event}
        else:
            ref = {"source": event["name"], "line": event["line"]}
        rows.append({
            "ts_ms": ts_ms,
            "node": event_node(event),
            "method": event_method(event),
            "events": [ref],
        })
    return rows


def append_rows(record_path: str, rows: list[dict]) -> int:
    """事件行追加写记录文件（D209 collect 口径），返回追加条数。"""
    if not rows:
        return 0
    with open(record_path, "a", encoding="utf-8", newline="\n") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
    return len(rows)



def verify_with_sources(
    record_path: str, gateway_events: list[dict], decision_events: list[dict]
) -> tuple[int, int, list[str]]:
    """用调用方已采的两路事件做对账（R126），避免重复拉取（D22 游标口径只读
    幂等）。决策事件表与网关事件落盘跨轮累积：对账范围截断到记录文件已引用
    的行号与时刻，后续轮次新增的源事件不计入本记录的差异。"""
    with open(record_path, encoding="utf-8") as handle:
        recorded = [json.loads(line) for line in handle if line.strip()]
    recorded = [row for row in recorded if row.get("events")]
    max_line: dict[str, int] = {}
    max_gateway_ts = 0
    for row in recorded:
        for ref in row.get("events", []):
            if ref.get("source") == "gateway":
                event_ts = int((ref.get("event") or {}).get("ts_ms") or 0)
                max_gateway_ts = max(max_gateway_ts, event_ts)
            else:
                line_no = int(ref.get("line") or 0)
                source = str(ref.get("source") or "")
                max_line[source] = max(max_line.get(source, 0), line_no)
    decision_events = [
        event for event in decision_events
        if event.get("line") is not None
        and int(event["line"]) <= max_line.get(str(event.get("name")), 0)
    ]
    gateway_events = [
        event for event in gateway_events
        if event_ts_ms(event) <= max_gateway_ts
    ] if max_gateway_ts else []
    transcribed = transcribe(gateway_events, decision_events)
    matched = sum(1 for row in recorded if row in transcribed)
    diffs: list[str] = []
    for row in recorded:
        if row not in transcribed:
            diffs.append("记录行无源: " + json.dumps(row, ensure_ascii=False))
    for row in transcribed:
        if row not in recorded:
            diffs.append("源事件未记录: " + json.dumps(row, ensure_ascii=False))
    return len(recorded), matched, diffs


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="drill_collect.py", description="演练记录采集与对账")
    parser.add_argument("--verify", action="store_true", help="对账模式：重采数据源与记录文件逐条比对")
    args = parser.parse_args(argv)

    env = load_env()
    gateway_events = fetch_gateway_events(env["gateway_addr"])
    decision_events = read_decision_events(env["namespace"], env["decision_files"])
    if args.verify:
        total, matched, diffs = verify_with_sources(
            env["record_path"], gateway_events, decision_events
        )
        print(f"对账: 记录事件行 {total}，一致 {matched}，差异 {len(diffs)}")
        for diff in diffs:
            print(diff, file=sys.stderr)
        return 0 if not diffs else 1
    rows = transcribe(gateway_events, decision_events)
    appended = append_rows(env["record_path"], rows)
    print(
        f"采集: 网关事件 {len(gateway_events)} 条，决策事件 {len(decision_events)} 条，"
        f"转写追加 {appended} 行"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())