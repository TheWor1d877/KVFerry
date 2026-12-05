"""演练记录采集与对账的单测（D209、D201）。

覆盖点：两路事件按 ts_ms 升序转写成事件行（D201）、events 元素网关记原文与
决策记文件名行号两形态（D201）、KVFERRY_DRILL_RECORD_PATH 未设置退出码 2
（D209）、采集后幂等重放与事件表无改动（D201、R124）、记录文件与事件源逐行
对得上（R126）。
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

_SCRIPTS = Path(__file__).resolve().parent


def _load_collect():
    spec = importlib.util.spec_from_file_location(
        "drill_collect_test_module", _SCRIPTS / "drill_collect.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("drill_collect_test_module", module)
    spec.loader.exec_module(module)
    return module


collect = _load_collect()


GATEWAY_EVENTS = [
    {"ts_ms": 100, "node": "10.0.0.1:8080", "action": "remove"},
    {"ts_ms": 300, "node": "10.0.0.1:8080", "action": "reroute", "request_id": "r1"},
    {"ts_ms": 500, "node": "10.0.0.1:8080", "action": "recover"},
]
DECISION_EVENTS = [
    {"name": "fallback-events.jsonl", "line": 1,
     "payload": {"timestamp_ms": 200, "kind": "enter", "reason": "probe_drift"}},
    {"name": "promise-events.jsonl", "line": 7,
     "payload": {"timestamp_ms": 400, "kind": "promise_missed",
                 "promise": "must_fetch", "reason": "storage_unreachable"}},
]


# ---- 转写：升序、事件行四字段、引用两形态（D209、D201）----


def test_transcribe_orders_by_ts_and_emits_both_refs():
    rows = collect.transcribe(GATEWAY_EVENTS, DECISION_EVENTS)
    assert [row["ts_ms"] for row in rows] == [100, 200, 300, 400, 500]
    # 网关事件引用记响应原文对象（D201）。
    assert rows[0]["events"] == [{"source": "gateway", "event": GATEWAY_EVENTS[0]}]
    assert rows[0]["method"] == "remove"
    assert rows[0]["node"] == "10.0.0.1:8080"
    # 决策事件引用记文件名与行号（D201）。
    assert rows[1]["events"] == [{"source": "fallback-events.jsonl", "line": 1}]
    assert rows[1]["method"] == "enter"
    assert rows[1]["node"] == ""
    assert rows[3]["method"] == "promise_missed"


def test_transcribe_same_ts_keeps_gateway_first():
    gateway = [{"ts_ms": 100, "node": "n", "action": "remove"}]
    decision = [{"name": "fallback-events.jsonl", "line": 1,
                 "payload": {"timestamp_ms": 100, "kind": "enter"}}]
    rows = collect.transcribe(gateway, decision)
    assert rows[0]["events"][0]["source"] == "gateway"
    assert rows[1]["events"][0]["source"] == "fallback-events.jsonl"


# ---- 追加写与对账（D209、R124、R126）----


def test_append_rows_and_verify_roundtrip(tmp_path):
    record_path = tmp_path / "drill_record.jsonl"
    rows = collect.transcribe(GATEWAY_EVENTS, DECISION_EVENTS)
    assert collect.append_rows(str(record_path), rows) == 5
    recorded = [
        json.loads(line)
        for line in record_path.read_text(encoding="utf-8").splitlines()
    ]
    # 记录文件与事件源逐行对得上（R126）：重采转写结果逐条出现在记录里。
    total, matched, diffs = collect.verify_with_sources(
        str(record_path), GATEWAY_EVENTS, DECISION_EVENTS
    )
    assert total == 5
    assert matched == 5
    assert diffs == []
    assert recorded == rows
    # 数据源只读：重放不改变两路事件内容（R124）。
    assert GATEWAY_EVENTS[0] == {"ts_ms": 100, "node": "10.0.0.1:8080", "action": "remove"}
    assert DECISION_EVENTS[0]["payload"]["timestamp_ms"] == 200


def test_verify_reports_source_without_record(tmp_path):
    record_path = tmp_path / "drill_record.jsonl"
    record_path.write_text(
        json.dumps({"ts_ms": 100, "node": "n", "method": "remove", "events": [
            {"source": "gateway", "event": {"ts_ms": 1, "node": "n", "action": "remove"}},
        ]}) + "\n",
        encoding="utf-8",
    )
    total, matched, diffs = collect.verify_with_sources(
        str(record_path), [GATEWAY_EVENTS[0]], []
    )
    assert total == 1
    assert matched == 0
    # 源事件 ts_ms=100 超出记录已覆盖的时刻（1），截断后不计入差异。
    assert len(diffs) == 1
    assert diffs[0].startswith("记录行无源")


def test_verify_skips_action_lines(tmp_path):
    record_path = tmp_path / "drill_record.jsonl"
    record_path.write_text(
        json.dumps({"ts_ms": 1, "node": "node", "method": "kill-replica",
                    "events": []}) + "\n",
        encoding="utf-8",
    )
    total, matched, diffs = collect.verify_with_sources(str(record_path), [], [])
    assert total == 0
    assert diffs == []


def test_verify_truncates_to_recorded_lines(tmp_path):
    # 跨轮共享事件表：记录文件只引用到行 2 与首条网关事件，源表后续新增的
    # 行与事件不计入差异（对账范围截断到记录已覆盖的范围，R126）。
    record_path = tmp_path / "drill_record.jsonl"
    rows = collect.transcribe(GATEWAY_EVENTS[:1], DECISION_EVENTS[:1])
    with open(record_path, "w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")
    later_gateway = GATEWAY_EVENTS + [
        {"ts_ms": 900, "node": "10.0.0.1:8080", "action": "reroute"}
    ]
    later_decision = DECISION_EVENTS + [
        {"name": "fallback-events.jsonl", "line": 9,
         "payload": {"timestamp_ms": 800, "kind": "recover"}}
    ]
    total, matched, diffs = collect.verify_with_sources(
        str(record_path), later_gateway, later_decision
    )
    assert total == len(rows)
    assert matched == total
    assert diffs == []


# ---- 入口行为：未设置记录路径退出码 2（D209）----


def test_missing_record_path_exits_2(tmp_path):
    import subprocess

    result = subprocess.run(
        [sys.executable, str(_SCRIPTS / "drill_collect.py")],
        capture_output=True, text=True, check=False,
        env={"PATH": "/usr/bin:/bin"},
    )
    assert result.returncode == 2
    assert "KVFERRY_DRILL_RECORD_PATH" in result.stderr


def test_collect_appends_transcribed_rows(tmp_path, monkeypatch):
    record_path = tmp_path / "drill_record.jsonl"
    monkeypatch.setenv("KVFERRY_DRILL_RECORD_PATH", str(record_path))
    monkeypatch.setenv("KVFERRY_GATEWAY_ADDR", "http://127.0.0.1:1")
    monkeypatch.setenv("KVFERRY_DRILL_DECISION_EVENT_FILES", str(tmp_path / "none.jsonl"))
    monkeypatch.setattr(
        collect, "fetch_gateway_events", lambda addr: list(GATEWAY_EVENTS)
    )
    monkeypatch.setattr(
        collect, "read_decision_events", lambda ns, files: list(DECISION_EVENTS)
    )
    assert collect.main([]) == 0
    recorded = [
        json.loads(line)
        for line in record_path.read_text(encoding="utf-8").splitlines()
    ]
    assert [row["ts_ms"] for row in recorded] == [100, 200, 300, 400, 500]
    # 重复采集幂等重放：数据源不消费，转写结果一致（R124）。
    assert collect.main([]) == 0
    again = [
        json.loads(line)
        for line in record_path.read_text(encoding="utf-8").splitlines()
    ]
    assert again == recorded * 2