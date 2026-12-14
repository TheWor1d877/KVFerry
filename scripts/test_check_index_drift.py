"""漂移检查工具的单元测试（D280）。

覆盖点：空差集、缺项、多项差异、分页拉取、可注入 fetch 的比对汇总。
"""

from __future__ import annotations

import sys
from pathlib import Path
from urllib.parse import parse_qs, urlparse

_SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(_SCRIPTS))

import check_index_drift as cid


def _query(url):
    return parse_qs(urlparse(url).query)


def test_diff_sets_empty():
    result = cid.diff_sets(["aa", "bb"], ["bb", "aa"])
    assert result == {
        "missing_in_index": [],
        "extra_in_index": [],
        "drift": [],
        "storage_count": 2,
        "index_count": 2,
    }


def test_diff_sets_missing_in_index():
    result = cid.diff_sets(["aa", "bb"], ["bb"])
    assert result["missing_in_index"] == ["aa"]
    assert result["extra_in_index"] == []
    assert result["drift"] == ["aa"]
    assert result["storage_count"] == 2
    assert result["index_count"] == 1


def test_diff_sets_mixed_drift():
    result = cid.diff_sets(["aa", "bb", "cc"], ["bb", "dd"])
    assert result["missing_in_index"] == ["aa", "cc"]
    assert result["extra_in_index"] == ["dd"]
    assert result["drift"] == ["aa", "cc", "dd"]
    assert result["storage_count"] == 3
    assert result["index_count"] == 2


def test_fetch_storage_hashes_paginates():
    pages = {
        ("", "2"): {"blocks": [{"block_hash": "aa"}, {"block_hash": "bb"}], "count": 2},
        ("bb", "2"): {"blocks": [{"block_hash": "cc"}], "count": 1},
    }
    calls = []

    def fake(url, timeout):
        query = _query(url)
        after = (query.get("after") or [""])[0]
        limit = (query.get("limit") or [""])[0]
        calls.append((after, limit))
        return pages[(after, limit)]

    got = cid.fetch_storage_hashes("127.0.0.1:9102", fetch=fake, limit=2)
    assert got == ["aa", "bb", "cc"]
    assert calls == [("", "2"), ("bb", "2")]


def test_check_drift_uses_injected_fetch():
    def fake(url, timeout):
        parsed = urlparse(url)
        if parsed.path == "/admin/blocks":
            return {"blocks": [{"block_hash": "aa"}, {"block_hash": "bb"}], "count": 2}
        if parsed.path == "/admin/index":
            assert _query(url)["node"] == ["node-1"]
            return {"node": "node-1", "hashes": ["bb", "aa"], "count": 2}
        raise AssertionError(f"unexpected url {url}")

    result = cid.check_drift(
        ["127.0.0.1:9102"], "127.0.0.1:9201", node="node-1", fetch=fake
    )
    assert result["drift"] == []
    assert result["storage_count"] == 2
    assert result["index_count"] == 2


def test_check_drift_reports_missing_and_extra():
    def fake(url, timeout):
        parsed = urlparse(url)
        if parsed.path == "/admin/blocks":
            return {"blocks": [{"block_hash": "aa"}, {"block_hash": "bb"}], "count": 2}
        if parsed.path == "/admin/index":
            return {"node": "node-1", "hashes": ["bb", "cc"], "count": 2}
        raise AssertionError(f"unexpected url {url}")

    result = cid.check_drift(
        ["127.0.0.1:9102"], "127.0.0.1:9201", node="node-1", fetch=fake
    )
    assert result["missing_in_index"] == ["aa"]
    assert result["extra_in_index"] == ["cc"]
    assert result["drift"] == ["aa", "cc"]


def test_resolve_node_map_and_single_node():
    mapping = cid.parse_node_map("127.0.0.1:9102=node-a,127.0.0.1:9103=node-b")
    assert cid.resolve_node("127.0.0.1:9102", mapping) == "node-a"
    assert cid.resolve_node("127.0.0.1:9999", {}, node="node-x") == "node-x"
    assert cid.resolve_node("127.0.0.1:9999", {}) == "127.0.0.1:9999"


def test_fetch_storage_hashes_uses_bearer(monkeypatch):
    seen = []

    def fake_bearer(token):
        seen.append(token)
        return lambda url, timeout: {"blocks": [], "count": 0}

    monkeypatch.setattr(cid, "_bearer_fetch", fake_bearer)
    got = cid.fetch_storage_hashes("127.0.0.1:9102", token="storage-secret")
    assert got == []
    assert seen == ["storage-secret"]
