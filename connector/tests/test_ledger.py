"""每请求观测账本（M1）：环境变量开关、单例与 JSONL 落盘。"""

from __future__ import annotations

import json
import logging

import kvferry_connector.ledger as ledger_mod
from kvferry_connector.ledger import get_ledger


def _lines(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_ledger_noop_without_env(monkeypatch):
    monkeypatch.delenv(ledger_mod.ENV_REQUEST_LEDGER, raising=False)
    ledger = get_ledger()
    assert ledger.path is None
    ledger.record("admission", request_id="r1", result="admit")


def test_ledger_appends_jsonl_and_reuses_singleton(tmp_path, monkeypatch):
    path = tmp_path / "connector_ledger.jsonl"
    monkeypatch.setenv(ledger_mod.ENV_REQUEST_LEDGER, str(path))
    first = get_ledger()
    second = get_ledger()
    assert first is second
    first.record("register", request_id="r1", blocks=2)
    second.record("done", request_id="r1", completed=2, failed=0)
    records = _lines(path)
    assert [record["event"] for record in records] == ["register", "done"]
    assert all(isinstance(record["t_ms"], int) for record in records)
    assert records[0]["request_id"] == "r1"
    assert records[1]["completed"] == 2


def test_ledger_path_change_creates_new_instance(tmp_path, monkeypatch):
    first_path = tmp_path / "a.jsonl"
    second_path = tmp_path / "b.jsonl"
    monkeypatch.setenv(ledger_mod.ENV_REQUEST_LEDGER, str(first_path))
    first = get_ledger()
    first.record("first_frame", request_id="r1", blocks=1)
    monkeypatch.setenv(ledger_mod.ENV_REQUEST_LEDGER, str(second_path))
    second = get_ledger()
    assert second is not first
    second.record("first_frame", request_id="r2", blocks=1)
    assert _lines(first_path)[0]["request_id"] == "r1"
    assert _lines(second_path)[0]["request_id"] == "r2"


def test_ledger_write_failure_degrades_once(tmp_path, monkeypatch, caplog):
    directory = tmp_path / "not-a-file"
    directory.mkdir()
    monkeypatch.setenv(ledger_mod.ENV_REQUEST_LEDGER, str(directory))
    ledger = get_ledger()
    with caplog.at_level(logging.WARNING, logger="kvferry_connector.ledger"):
        ledger.record("admission", request_id="r1")
        ledger.record("done", request_id="r1")
    warnings = [
        record
        for record in caplog.records
        if "request ledger disabled" in record.getMessage()
    ]
    assert len(warnings) == 1
    assert ledger._failed is True
