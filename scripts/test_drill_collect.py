"""演练记录采集与交叉对账的单测（D209、D201、M6）。

覆盖点：两路事件按 ts_ms 升序转写成事件行（D201）、events 元素网关记原文与
决策记文件名行号两形态（D201）、KVFERRY_DRILL_RECORD_PATH 未设置退出码 2
（D209）、采集后幂等重放与事件表无改动（D201、R124）、负载读数与事件数交叉
对账三量一致判过、读数等式破与源事件差额判不过并列三量与差额（M6，R126）、
容忍阈值可配、count_hit_fail 命中限 ok 为真（M3 等式断言同一写点）。
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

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
    {
        "name": "fallback-events.jsonl",
        "line": 1,
        "payload": {"timestamp_ms": 200, "kind": "enter", "reason": "probe_drift"},
    },
    {
        "name": "promise-events.jsonl",
        "line": 7,
        "payload": {
            "timestamp_ms": 400,
            "kind": "promise_missed",
            "promise": "must_fetch",
            "reason": "storage_unreachable",
        },
    },
]
HITS_BALANCED = [
    {"ok": True, "cached_tokens": 8},
    {"ok": True, "cached_tokens": 8},
    {"ok": True, "cached_tokens": 8},
    {"ok": False, "cached_tokens": 0},
    {"ok": False, "cached_tokens": 0},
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
    decision = [
        {
            "name": "fallback-events.jsonl",
            "line": 1,
            "payload": {"timestamp_ms": 100, "kind": "enter"},
        }
    ]
    rows = collect.transcribe(gateway, decision)
    assert rows[0]["events"][0]["source"] == "gateway"
    assert rows[1]["events"][0]["source"] == "fallback-events.jsonl"


# ---- 等式断言计数唯一写点（M3 同一算法、M6 交叉对账共用）----


def test_count_hit_fail_limits_hits_to_ok_rows():
    # 命中限 ok 为真：fetch 口径「探测成功但决策查询失败」的行 ok 为假且
    # cached_tokens 大于零，单计失败；ok 为真但 cached_tokens 为零的行既非
    # 命中也非失败，单计旁路（kill-replica 改路修正置零的读数形态）。
    hits = [
        {"ok": True, "cached_tokens": 8},
        {"ok": False, "cached_tokens": 8},
        {"ok": True, "cached_tokens": 0},
        {"ok": False, "cached_tokens": 0},
    ]
    assert collect.count_hit_fail(hits) == {"hit": 1, "fail": 2, "bypassed": 1}


# ---- 追加写与交叉对账（D209、R124、M6）----


def test_reconcile_roundtrip_passes(tmp_path):
    record_path = tmp_path / "drill_record.jsonl"
    rows = collect.transcribe(GATEWAY_EVENTS, DECISION_EVENTS)
    assert collect.append_rows(str(record_path), rows) == 5
    # 三量一致判过：读数等式成立，源事件数与记录引用条数两路对得上。
    report = collect.verify_with_sources(
        str(record_path), GATEWAY_EVENTS, DECISION_EVENTS, hits=HITS_BALANCED
    )
    assert report["ok"] is True
    assert report["readings"] == {"total": 5, "hit": 3, "fail": 2}
    assert report["gateway_events"] == 3
    assert report["decision_events"] == 2
    assert report["recorded_rows"] == 5
    assert report["gateway_recorded"] == 3
    assert report["decision_recorded"] == 2
    assert report["diffs"] == []
    # 数据源只读：对账不改变两路事件内容（R124）。
    assert GATEWAY_EVENTS[0] == {
        "ts_ms": 100,
        "node": "10.0.0.1:8080",
        "action": "remove",
    }
    assert DECISION_EVENTS[0]["payload"]["timestamp_ms"] == 200


def test_reconcile_reports_reading_equation_break(tmp_path):
    record_path = tmp_path / "drill_record.jsonl"
    rows = collect.transcribe(GATEWAY_EVENTS[:1], DECISION_EVENTS[:1])
    collect.append_rows(str(record_path), rows)
    # ok 为真但 cached_tokens 为零的行既非命中也非失败，读数等式破并列三量。
    hits = [{"ok": True, "cached_tokens": 8}, {"ok": True, "cached_tokens": 0}]
    report = collect.verify_with_sources(
        str(record_path), GATEWAY_EVENTS[:1], DECISION_EVENTS[:1], hits=hits
    )
    assert report["ok"] is False
    assert report["readings"] == {"total": 2, "hit": 1, "fail": 0}
    assert any("读数差额 1" in diff for diff in report["diffs"])


def test_reconcile_reports_gateway_diff_without_source(tmp_path):
    record_path = tmp_path / "drill_record.jsonl"
    record_path.write_text(
        json.dumps(
            {
                "ts_ms": 100,
                "node": "n",
                "method": "remove",
                "events": [
                    {
                        "source": "gateway",
                        "event": {"ts_ms": 1, "node": "n", "action": "remove"},
                    },
                ],
            }
        )
        + "\n",
        encoding="utf-8",
    )
    # 记录引用无源：源事件 ts_ms=100 超出记录已覆盖的时刻（1），截断后源
    # 0 条、记录引用 1 条，网关差额 -1 判不过。
    report = collect.verify_with_sources(
        str(record_path), [GATEWAY_EVENTS[0]], [], hits=HITS_BALANCED[:1]
    )
    assert report["ok"] is False
    assert report["gateway_events"] == 0
    assert report["gateway_recorded"] == 1
    assert any("网关差额 -1" in diff for diff in report["diffs"])


def test_reconcile_reports_decision_diff_without_source(tmp_path):
    record_path = tmp_path / "drill_record.jsonl"
    rows = collect.transcribe([], DECISION_EVENTS[:1])
    collect.append_rows(str(record_path), rows)
    # 记录引用无源：源事件表为空（跨轮共享文件回卷），记录引用 1 条，决策
    # 差额 -1 判不过。
    report = collect.verify_with_sources(
        str(record_path), [], [], hits=HITS_BALANCED[:2]
    )
    assert report["ok"] is False
    assert report["decision_events"] == 0
    assert report["decision_recorded"] == 1
    assert any("决策差额 -1" in diff for diff in report["diffs"])


def test_reconcile_missing_hits_fails(tmp_path):
    record_path = tmp_path / "drill_record.jsonl"
    record_path.write_text("", encoding="utf-8")
    for hits in (None, []):
        report = collect.verify_with_sources(str(record_path), [], [], hits=hits)
        assert report["ok"] is False
        assert any("负载读数缺失" in diff for diff in report["diffs"])


def test_reconcile_skips_action_lines(tmp_path):
    record_path = tmp_path / "drill_record.jsonl"
    record_path.write_text(
        json.dumps({"ts_ms": 1, "node": "node", "method": "kill-replica", "events": []})
        + "\n",
        encoding="utf-8",
    )
    report = collect.verify_with_sources(
        str(record_path), [], [], hits=[{"ok": True, "cached_tokens": 8}]
    )
    assert report["recorded_rows"] == 0
    assert report["ok"] is True


def test_reconcile_truncates_to_recorded_lines(tmp_path):
    # 跨轮共享事件表：记录文件只引用首条网关事件与首条决策事件，源表后续新增
    # 的行与事件截断后不计入差额（对账范围截断到记录已覆盖的范围，R126）。
    record_path = tmp_path / "drill_record.jsonl"
    rows = collect.transcribe(GATEWAY_EVENTS[:1], DECISION_EVENTS[:1])
    with open(record_path, "w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")
    later_gateway = GATEWAY_EVENTS + [
        {"ts_ms": 900, "node": "10.0.0.1:8080", "action": "reroute"}
    ]
    later_decision = DECISION_EVENTS + [
        {
            "name": "fallback-events.jsonl",
            "line": 9,
            "payload": {"timestamp_ms": 800, "kind": "recover"},
        }
    ]
    report = collect.verify_with_sources(
        str(record_path), later_gateway, later_decision, hits=HITS_BALANCED
    )
    assert report["recorded_rows"] == 2
    assert report["gateway_events"] == 1
    assert report["decision_events"] == 1
    assert report["gateway_recorded"] == 1
    assert report["decision_recorded"] == 1
    assert report["ok"] is True


def test_reconcile_tolerance_absorbs_small_diff(tmp_path):
    record_path = tmp_path / "drill_record.jsonl"
    record_path.write_text(
        json.dumps(
            {
                "ts_ms": 100,
                "node": "n",
                "method": "remove",
                "events": [
                    {
                        "source": "gateway",
                        "event": {"ts_ms": 1, "node": "n", "action": "remove"},
                    },
                ],
            }
        )
        + "\n",
        encoding="utf-8",
    )
    # 差额 -1（源 0 条、记录引用 1 条）：容忍阈值 1 判过，缺省 0 判不过。
    report = collect.verify_with_sources(
        str(record_path), [], [], hits=HITS_BALANCED[:1], tolerance=1
    )
    assert report["ok"] is True
    assert report["diffs"] == []
    report = collect.verify_with_sources(
        str(record_path), [], [], hits=HITS_BALANCED[:1], tolerance=0
    )
    assert report["ok"] is False


# ---- 入口行为：未设置记录路径退出码 2（D209）、容忍阈值 env 可配（M6）----


def test_missing_record_path_exits_2(tmp_path):
    import subprocess

    result = subprocess.run(
        [sys.executable, str(_SCRIPTS / "drill_collect.py")],
        capture_output=True,
        text=True,
        check=False,
        env={"PATH": "/usr/bin:/bin"},
    )
    assert result.returncode == 2
    assert "KVFERRY_DRILL_RECORD_PATH" in result.stderr


def test_load_env_reads_tolerance_env(monkeypatch):
    monkeypatch.setenv("KVFERRY_DRILL_RECORD_PATH", "/tmp/r.jsonl")
    monkeypatch.setenv("KVFERRY_DRILL_RECONCILE_TOLERANCE", "2")
    assert collect.load_env()["reconcile_tolerance"] == 2
    monkeypatch.setenv("KVFERRY_DRILL_RECONCILE_TOLERANCE", "x")
    with pytest.raises(SystemExit) as excinfo:
        collect.load_env()
    assert excinfo.value.code == 2


def test_collect_appends_transcribed_rows(tmp_path, monkeypatch):
    record_path = tmp_path / "drill_record.jsonl"
    monkeypatch.setenv("KVFERRY_DRILL_RECORD_PATH", str(record_path))
    monkeypatch.setenv("KVFERRY_GATEWAY_ADDR", "http://127.0.0.1:1")
    monkeypatch.setenv(
        "KVFERRY_DRILL_DECISION_EVENT_FILES", str(tmp_path / "none.jsonl")
    )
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


def test_main_verify_cross_check_exit_codes(tmp_path, monkeypatch):
    record_path = tmp_path / "drill_record.jsonl"
    monkeypatch.setenv("KVFERRY_DRILL_RECORD_PATH", str(record_path))
    monkeypatch.setenv("KVFERRY_GATEWAY_ADDR", "http://127.0.0.1:1")
    monkeypatch.setenv(
        "KVFERRY_DRILL_DECISION_EVENT_FILES", str(tmp_path / "none.jsonl")
    )
    monkeypatch.setattr(
        collect, "fetch_gateway_events", lambda addr: list(GATEWAY_EVENTS)
    )
    monkeypatch.setattr(
        collect, "read_decision_events", lambda ns, files: list(DECISION_EVENTS)
    )
    assert collect.main([]) == 0
    hits_path = tmp_path / "hits.jsonl"
    hits_path.write_text(
        "".join(json.dumps(row) + "\n" for row in HITS_BALANCED), encoding="utf-8"
    )
    # 三量一致：交叉对账通过退出码 0。
    assert collect.main(["--verify"]) == 0
    # 人为使事件数与读数不等：塞一条记录里没有源的网关引用行，网关差额非零
    # 非零退出并列三量。
    with open(record_path, "a", encoding="utf-8") as handle:
        handle.write(
            json.dumps(
                {
                    "ts_ms": 99,
                    "node": "n",
                    "method": "remove",
                    "events": [
                        {
                            "source": "gateway",
                            "event": {"ts_ms": 99, "node": "n", "action": "remove"},
                        },
                    ],
                }
            )
            + "\n"
        )
    assert collect.main(["--verify"]) == 1
