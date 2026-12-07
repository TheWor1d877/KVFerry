"""演练产物验收的单测（M7）：必填键缺失列清单、空值判不过、数值区间越界判
不过、读数行数不自洽判不过、条件必填（探针、心跳计数、改路修正）、CLI 退出
码与通过输出。"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

_SCRIPTS = Path(__file__).resolve().parent
_BENCH_DIR = _SCRIPTS.parent / "bench"


def _load_accept():
    # 加载链（accept_drill_run → drill_collect/record → config）经 sys.path 让
    # bench 顶层名进 sys.modules；不还原则同进程后续 calibrate 侧 `import config`
    # 命中 bench 版模块。按 bench/test_bench_run.py 同款快照还原。
    keys = ("config", "drill_collect", "record")
    saved = {key: sys.modules.get(key) for key in keys}
    path_before = list(sys.path)
    if str(_BENCH_DIR) not in sys.path:
        sys.path.insert(0, str(_BENCH_DIR))
    spec = importlib.util.spec_from_file_location(
        "accept_drill_run_test_module", _SCRIPTS / "accept_drill_run.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("accept_drill_run_test_module", module)
    spec.loader.exec_module(module)
    sys.path[:] = path_before
    for key, value in saved.items():
        if value is None:
            sys.modules.pop(key, None)
        else:
            sys.modules[key] = value
    return module


accept = _load_accept()

BASE_META = {
    "kind": "drill",
    "method": "kill-storage",
    "variant": "data-plane",
    "stage": "prod",
    "node": "node-a",
    "started_at": "2026-12-06T00:00:00Z",
    "finished_at": "2026-12-06T00:05:00Z",
    "hit_recovery_params": {
        "baseline_n": 200,
        "window_w": 50,
        "threshold": 0.95,
        "consecutive_windows": 2,
    },
    "hit_recovery": {
        "recovered": True,
        "recovered_at_index": 4,
        "recovery_requests": 2,
        "upgrade_index": 2,
        "baseline_hit_rate": 1.0,
        "required_hit_rate": 0.95,
        "windows": [
            {"window": 0, "start_index": 2, "end_index": 4, "hit_rate": 1.0}
        ],
    },
    "metrics": {
        "hit_recovery": {
            "recovered": True,
            "recovered_at_index": 4,
            "recovery_requests": 2,
        }
    },
    "reconciliation": {"verify_ok": True, "detail": "对账 ok"},
}


def _write_round(tmp_path, meta, hit_rows):
    run_dir = tmp_path / "round"
    run_dir.mkdir(parents=True)
    accept.record.write_run_meta(run_dir, meta)
    (run_dir / "hits.jsonl").write_text(
        "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in hit_rows),
        encoding="utf-8",
    )
    return run_dir


def _ok_hits():
    return [{"ok": True, "cached_tokens": 8, "n_input": 8} for _ in range(3)] + [
        {"ok": False, "cached_tokens": 0, "n_input": 8}
    ]


def test_accept_run_passes_on_complete_round(tmp_path):
    run_dir = _write_round(tmp_path, dict(BASE_META), _ok_hits())
    result = accept.accept_run(run_dir)
    assert result["ok"] is True
    assert result["problems"] == []
    assert result["total_requests"] == 4
    assert result["hit"] == 3
    assert result["fail"] == 1


def test_accept_run_lists_missing_required_keys(tmp_path):
    meta = dict(BASE_META)
    del meta["stage"], meta["variant"]
    run_dir = _write_round(tmp_path, meta, _ok_hits())
    result = accept.accept_run(run_dir)
    assert result["ok"] is False
    assert "必填键 stage 缺失或为空" in result["problems"]
    assert "必填键 variant 缺失或为空" in result["problems"]


def test_accept_run_rejects_empty_values(tmp_path):
    meta = dict(BASE_META)
    meta["node"] = ""
    meta["reconciliation"] = {}
    run_dir = _write_round(tmp_path, meta, _ok_hits())
    result = accept.accept_run(run_dir)
    assert "必填键 node 缺失或为空" in result["problems"]
    assert "必填键 reconciliation 缺失或为空" in result["problems"]


def test_accept_run_counts_reroute_bypass_rows(tmp_path):
    # ok 为真但 cached_tokens 为零的行是改路修正置零的旁路读数，单计旁路，
    # 等式命中 + 失败 + 旁路 = 总数自洽，验收通过。
    hits = [{"ok": True, "cached_tokens": 8, "n_input": 8} for _ in range(2)] + [
        {"ok": True, "cached_tokens": 0, "n_input": 8}
    ]
    meta = dict(BASE_META)
    meta["hit_recovery"] = dict(BASE_META["hit_recovery"], recovered_at_index=2)
    meta["metrics"] = dict(BASE_META["metrics"], hit_recovery=dict(
        BASE_META["metrics"]["hit_recovery"], recovered_at_index=2))
    run_dir = _write_round(tmp_path, meta, hits)
    result = accept.accept_run(run_dir)
    assert result["ok"] is True
    assert result["total_requests"] == 3
    assert result["hit"] == 2
    assert result["fail"] == 0
    assert result["bypassed"] == 1


def test_accept_run_rejects_missing_hits(tmp_path):
    run_dir = tmp_path / "round"
    run_dir.mkdir()
    accept.record.write_run_meta(run_dir, dict(BASE_META))
    result = accept.accept_run(run_dir)
    assert "hits.jsonl 无读数行，总请求数为零" in result["problems"]


def test_accept_run_rejects_out_of_range_values(tmp_path):
    meta = dict(BASE_META)
    meta["hit_recovery_params"] = dict(
        BASE_META["hit_recovery_params"], threshold=0
    )
    meta["hit_recovery"] = dict(
        BASE_META["hit_recovery"], baseline_hit_rate=1.5, recovery_requests=-1
    )
    meta["started_at"] = "2026-12-06T00:10:00Z"
    run_dir = _write_round(tmp_path, meta, _ok_hits())
    result = accept.accept_run(run_dir)
    assert "hit_recovery_params.threshold 不在 (0,1] 区间" in result["problems"]
    assert "hit_recovery.baseline_hit_rate 不在 [0,1] 区间" in result["problems"]
    assert (
        "hit_recovery.recovery_requests 为负数或超出总请求数 4"
        in result["problems"]
    )
    assert "finished_at 早于 started_at" in result["problems"]


def test_accept_run_rejects_unparseable_timestamps(tmp_path):
    meta = dict(BASE_META)
    meta["started_at"] = "not-a-time"
    run_dir = _write_round(tmp_path, meta, _ok_hits())
    result = accept.accept_run(run_dir)
    assert "started_at 不是可解析的 ISO 时刻" in result["problems"]


def test_accept_run_rejects_window_rate_out_of_range(tmp_path):
    meta = dict(BASE_META)
    meta["hit_recovery"] = dict(
        BASE_META["hit_recovery"],
        windows=[{"window": 0, "start_index": 2, "end_index": 4, "hit_rate": 1.5}],
    )
    run_dir = _write_round(tmp_path, meta, _ok_hits())
    result = accept.accept_run(run_dir)
    assert "hit_recovery 窗口 0 命中率不在 [0,1] 区间" in result["problems"]


def test_accept_run_requires_probe_when_seeded(tmp_path):
    run_dir = _write_round(tmp_path, dict(BASE_META), _ok_hits())
    accept.record.update_run_meta(run_dir, {"seed_hashes": "h0,h1,h2"})
    result = accept.accept_run(run_dir)
    assert any("probe_verification" in p for p in result["problems"])
    accept.record.update_run_meta(
        run_dir, {"probe_verification": {"ok": False, "detail": "1 块不一致"}}
    )
    result = accept.accept_run(run_dir)
    assert any("probe_verification" in p for p in result["problems"])
    accept.record.update_run_meta(
        run_dir, {"probe_verification": {"ok": True, "detail": "不一致 0"}}
    )
    assert accept.accept_run(run_dir)["ok"] is True


def test_accept_run_requires_heartbeat_counts(tmp_path):
    meta = dict(BASE_META)
    meta["variant"] = "heartbeat"
    run_dir = _write_round(tmp_path, meta, _ok_hits())
    result = accept.accept_run(run_dir)
    assert any("decision_log_counts" in p for p in result["problems"])
    accept.record.update_run_meta(
        run_dir, {"decision_log_counts": {"disconnected": 1, "dead": 0}}
    )
    assert accept.accept_run(run_dir)["ok"] is True


def test_accept_run_requires_reroute_correction_for_kill_replica(tmp_path):
    meta = dict(BASE_META)
    meta["method"] = "kill-replica"
    run_dir = _write_round(tmp_path, meta, _ok_hits())
    result = accept.accept_run(run_dir)
    assert "kill-replica 场景必填键 reroute_corrected 缺失" in result["problems"]
    accept.record.update_run_meta(run_dir, {"reroute_corrected": 2})
    assert accept.accept_run(run_dir)["ok"] is True


def test_accept_run_rejects_negative_counts(tmp_path):
    meta = dict(BASE_META)
    meta["transport_failure_violations"] = {"events": -1, "requests": 0}
    run_dir = _write_round(tmp_path, meta, _ok_hits())
    result = accept.accept_run(run_dir)
    assert "transport_failure_violations.events 缺失或为负数" in result["problems"]


def test_accept_run_rejects_reconciliation_not_ok(tmp_path):
    meta = dict(BASE_META)
    meta["reconciliation"] = {"verify_ok": False, "detail": "差额 3"}
    run_dir = _write_round(tmp_path, meta, _ok_hits())
    result = accept.accept_run(run_dir)
    assert "对账结论 reconciliation.verify_ok 不为真" in result["problems"]


def test_accept_run_reports_unreadable_meta(tmp_path):
    run_dir = tmp_path / "round"
    run_dir.mkdir()
    result = accept.accept_run(run_dir)
    assert result["ok"] is False
    assert any("run_meta.json 读取失败" in p for p in result["problems"])


def test_cli_returns_zero_on_pass_and_one_on_problems(tmp_path, capsys):
    run_dir = _write_round(tmp_path, dict(BASE_META), _ok_hits())
    assert accept.main([str(run_dir)]) == 0
    assert "验收: 通过" in capsys.readouterr().out
    broken = tmp_path / "broken"
    broken.mkdir()
    (broken / "hits.jsonl").touch()
    accept.record.write_run_meta(broken, {"kind": "drill"})
    assert accept.main([str(broken)]) == 1
    assert "验收不通过" in capsys.readouterr().out


def test_cli_returns_two_for_missing_dir(tmp_path):
    assert accept.main([str(tmp_path / "nope")]) == 2