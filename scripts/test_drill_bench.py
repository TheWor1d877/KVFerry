"""演练编排的单测（按 --stage 分根、逐段断言与即时终止、已知答案探针、
违约统计口径、收尾验收、清理归档、重启循环与资源回比、作废哨兵
接入）。

覆盖点：按行号回读违约事件清单原文统计 reason=storage_unreachable 的条数与
涉及请求数（D126）、行号越界与非法 JSON 行跳过、命中事件行 request_id 去重、
等式断言（命中限 ok 为真，命中数 + 失败数 = 总请求数，失败列出三量）、基线
段命中断言（D192 基线请求量与段命中率）、断窗段方向断言（命中率跌破基线
阈值，未跌破即故障未生效）、恢复判定门、--stage 分根建轮目录落 smoke/prod
各自根、基线不达即停后续段不执行、断窗未跌破即停恢复现场、动作退出码非零
即停、等式断言失败即停、前置条件（存储 Pod IP、seed 写块）失败即停、main
当段即停跳过采集、探针读回比对走 verify-read 子命令并把结果写 probe_verification
不一致进 blockers、无 seed 哈希的轮跳过探针、收尾自动验收接线（
acceptance 段落盘、验收失败写 blockers 非零退出）、跑后清理（/tmp/drillload
与 pf 日志删除、负载日志句柄关闭、SIGTERM 转 SystemExit）、轮目录归档与同名
避让（archive/registry.jsonl 用途登记）、restart-loop 子命令按次数删除
并等 Ready、未 Ready 即非零（stub kubectl 与集群命令假件）、显存与进程数采集
函数解析注入文本、快照比对容差内外与显存可用性翻转、生命周期
彩排经 restart-loop 后回比落 resource_reconcile 段、超容差即终止且不再跑验收；
哨兵拉起 argv 注入与拉起失败不阻断、哨兵命中退出码 2 即
DrillAbort、异常退出记 blocker 不终止、子进程按 pid terminate → wait
超时 kill 的清理与哨兵/负载登记表清空、drill_bench 日志同步落
bench_console.log、drill_run.sh 语法检查。
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

_BENCH_DIR = Path(__file__).resolve().parent.parent / "bench"
_SCRIPTS = Path(__file__).resolve().parent


def _load_bench():
    # 加载链（drill_bench → config/record/hit_recovery/accept_drill_run）经 sys.path
    # 让 bench 顶层名进 sys.modules；不还原则同进程后续 calibrate 侧 `import config`
    # 命中 bench 版模块。按 bench/test_bench_run.py 同款快照还原。
    keys = ("accept_drill_run", "config", "drill_collect", "hit_recovery", "record")
    saved = {key: sys.modules.get(key) for key in keys}
    path_before = list(sys.path)
    if str(_BENCH_DIR) not in sys.path:
        sys.path.insert(0, str(_BENCH_DIR))
    spec = importlib.util.spec_from_file_location(
        "drill_bench_test_module", _SCRIPTS / "drill_bench.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("drill_bench_test_module", module)
    spec.loader.exec_module(module)
    sys.path[:] = path_before
    for key, value in saved.items():
        if value is None:
            sys.modules.pop(key, None)
        else:
            sys.modules[key] = value
    return module


bench = _load_bench()


class FakeProc:
    """start_load 的替身：wait 立即返回，不拉真负载进程。"""

    def wait(self, timeout=None):
        return 0


class FakeSentinel:
    """start_sentinel 的替身：poll 返回预设退出码，terminate/kill/wait 只记调用。"""

    def __init__(self, rc=None, wait_raises=False):
        self._rc = rc
        self._wait_raises = wait_raises
        self.calls = []

    def poll(self):
        self.calls.append("poll")
        return self._rc

    def terminate(self):
        self.calls.append("terminate")

    def kill(self):
        self.calls.append("kill")

    def wait(self, timeout=None):
        self.calls.append(f"wait({timeout})")
        if self._wait_raises:
            raise subprocess.TimeoutExpired("cmd", timeout or 0)
        return 0


def test_counts_unreachable_events_and_dedupes_requests():
    file_lines = [
        json.dumps(
            {
                "timestamp_ms": 1,
                "kind": "promise_missed",
                "reason": "form_not_retrievable",
                "request_id": "r1",
            }
        ),
        json.dumps(
            {
                "timestamp_ms": 2,
                "kind": "promise_missed",
                "reason": "storage_unreachable",
                "request_id": "r2",
            }
        ),
        json.dumps(
            {
                "timestamp_ms": 3,
                "kind": "promise_missed",
                "reason": "storage_unreachable",
                "request_id": "r3",
            }
        ),
        json.dumps(
            {
                "timestamp_ms": 4,
                "kind": "promise_missed",
                "reason": "storage_unreachable",
                "request_id": "r2",
            }
        ),
        "不是 JSON 的行",
    ]
    assert bench._count_unreachable(file_lines, {2, 3, 4, 5}) == (3, 2)


def test_ignores_out_of_range_lines_and_other_reasons():
    file_lines = [
        json.dumps({"reason": "form_not_retrievable", "request_id": "r1"}),
        json.dumps({"reason": "storage_unreachable", "request_id": "r2"}),
    ]
    assert bench._count_unreachable(file_lines, {1, 3}) == (0, 0)
    assert bench._count_unreachable([], {1}) == (0, 0)
    assert bench._count_unreachable(file_lines, {2}) == (1, 1)


# ------stage 分根建轮目录 ----


def test_build_run_dir_lands_in_stage_roots(tmp_path, monkeypatch):
    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path))
    monkeypatch.delenv(bench.config.ENV_RECHECK_STAGE, raising=False)
    prod_dir = bench.build_run_dir("prod", "kill-storage", "", "node-a")
    smoke_dir = bench.build_run_dir("smoke", "cut-data-plane", "-heartbeat", "node-b")
    assert prod_dir.parent == tmp_path / "drills" / "prod"
    assert prod_dir.name.endswith("-kill-storage-node-a")
    assert prod_dir.is_dir()
    assert smoke_dir.parent == tmp_path / "drills" / "smoke"
    assert smoke_dir.name.endswith("-heartbeat-node-b")
    assert smoke_dir.is_dir()


# ----等式断言、基线断言与恢复判定门 ----


def test_assert_hit_equation_passes_on_hit_or_fail_rows():
    hits = [
        {"ok": True, "cached_tokens": 8},
        {"ok": False, "cached_tokens": 0},
    ]
    bench.assert_hit_equation(hits)


def test_assert_hit_equation_passes_reroute_bypass_rows():
    # ok 为真但 cached_tokens 为零的行单计旁路（改路修正置零），等式
    # 命中 + 失败 + 旁路 = 总数成立，不再触发 DrillAbort。
    hits = [
        {"ok": True, "cached_tokens": 8},
        {"ok": True, "cached_tokens": 0},
        {"ok": False, "cached_tokens": 0},
    ]
    bench.assert_hit_equation(hits)


def test_assert_hit_equation_fails_and_lists_counts(monkeypatch):
    # 防御路径：计数写点返回不自洽的三量时 DrillAbort 文案逐项列出。
    monkeypatch.setattr(
        bench.collect,
        "count_hit_fail",
        lambda hits: {"hit": 1, "fail": 1, "bypassed": 0},
    )
    hits = [{"ok": True, "cached_tokens": 8} for _ in range(3)]
    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.assert_hit_equation(hits)
    message = str(excinfo.value)
    assert "命中数 1" in message
    assert "失败数 1" in message
    assert "旁路数 0" in message
    assert "总请求数 3" in message


def test_assert_hit_equation_allows_failed_rows_with_cached_tokens():
    # 命中限 ok 为真：fetch 口径「探测成功但决策查询失败」的行 ok 为假且
    # cached_tokens 大于零，单计失败，等式不破。
    hits = [
        {"ok": True, "cached_tokens": 8},
        {"ok": False, "cached_tokens": 8},
    ]
    bench.assert_hit_equation(hits)


def test_assert_baseline_ready_rejects_short_or_zero_rate():
    # 请求数不足 D192 基线量与段命中率为零都判基线不达；达量非零判过并返回
    # 段命中率（供断窗段方向断言取阈值）。
    short = [{"n_input": 8, "cached_tokens": 8, "ok": True} for _ in range(199)]
    zero_rate = [{"n_input": 8, "cached_tokens": 0, "ok": True} for _ in range(200)]
    ready = [{"n_input": 8, "cached_tokens": 8, "ok": True} for _ in range(200)]
    with pytest.raises(bench.DrillAbort):
        bench.assert_baseline_ready(short)
    with pytest.raises(bench.DrillAbort):
        bench.assert_baseline_ready(zero_rate)
    assert bench.assert_baseline_ready(ready) == 1.0


def test_assert_segment_cut_effective_passes_when_rate_drops():
    # 基线率 1.0 × D192 threshold 0.95 = 阈值 0.95：断窗段率跌破判过。
    cut = [{"n_input": 8, "cached_tokens": 0, "ok": False} for _ in range(50)]
    bench.assert_segment_cut_effective(cut, 0, len(cut), 1.0, "断窗段")


def test_assert_segment_cut_effective_stops_when_rate_holds():
    # 断窗段率未跌破基线阈值即故障未生效，终止整轮并列出两率。
    holds = [{"n_input": 8, "cached_tokens": 8, "ok": True} for _ in range(50)]
    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.assert_segment_cut_effective(holds, 0, len(holds), 1.0, "断窗段")
    message = str(excinfo.value)
    assert "未跌破基线" in message
    assert "1.000" in message
    assert "0.950" in message


def test_assert_segment_cut_effective_stops_on_missing_readings():
    # 段内读数缺失（n_input 为 None）窗口率不可计算，终止整轮。
    missing = [{"n_input": None, "cached_tokens": 0, "ok": False} for _ in range(50)]
    with pytest.raises(bench.DrillAbort):
        bench.assert_segment_cut_effective(missing, 0, len(missing), 1.0, "断窗段")


def test_assert_recovered_gates_on_verdict():
    bench.assert_recovered({"recovered": True, "recovery_requests": 3})
    with pytest.raises(bench.DrillAbort):
        bench.assert_recovered({"recovered": False, "recovery_requests": None})


# ----基线不达即停（后续段不执行）----


def test_cut_data_plane_stops_on_baseline_miss(tmp_path, monkeypatch):
    calls = {"fetch": 0, "actions": 0}

    def count_fetch(*_args, **_kwargs):
        calls["fetch"] += 1

    def count_actions(_args, _record_path):
        calls["actions"] += 1
        return 0

    monkeypatch.setattr(bench, "pod_ip_on_node", lambda label, node: "10.0.0.2")
    monkeypatch.setattr(bench, "pod_ips", lambda label: ["10.0.0.1", "10.0.0.2"])
    monkeypatch.setattr(bench, "cluster_ip", lambda svc: "10.96.0.10")
    monkeypatch.setattr(bench, "run_fetch_segment", count_fetch)
    monkeypatch.setattr(bench, "drill_run", count_actions)
    monkeypatch.setattr(
        bench,
        "fetch_remote_hits",
        lambda node, remote: [
            {"ts_ms": i, "n_input": 8, "cached_tokens": 8, "ok": True}
            for i in range(199)
        ],
    )
    stub_bin = tmp_path / "drillload"
    stub_bin.write_bytes(b"stub")
    monkeypatch.setattr(bench, "DRILLLOAD_BIN", stub_bin)
    real_run = subprocess.run

    def fake_run(cmd, *args, **kwargs):
        # 只拦 docker exec（拷贝与删除节点内二进制），其余走真 subprocess。
        if cmd and cmd[0] == "docker":
            return subprocess.CompletedProcess(cmd, 0, "", "")
        return real_run(cmd, *args, **kwargs)

    monkeypatch.setattr(bench.subprocess, "run", fake_run)

    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.run_cut_data_plane(tmp_path, "node-a", tmp_path / "record.jsonl")
    assert "基线段命中不达" in str(excinfo.value)
    assert calls["fetch"] == 1
    assert calls["actions"] == 0


# ----断窗段未跌破基线即停（故障未生效）----


def test_cut_data_plane_stops_on_cut_not_effective(tmp_path, monkeypatch):
    calls = {"fetch": 0, "actions": []}

    def count_fetch(*_args, **_kwargs):
        calls["fetch"] += 1

    def count_actions(args, _record_path):
        calls["actions"].append(args[0])
        return 0

    # 首次回读基线段满命中达基线量；第二次回读节点内同一文件的累计行
    # （基线 + 断窗），断窗段 50 行命中率未跌破（故障未生效），方向断言即停。
    baseline_rows = [
        {"ts_ms": i, "n_input": 8, "cached_tokens": 8, "ok": True} for i in range(200)
    ]
    cut_rows = [
        {"ts_ms": 200 + i, "n_input": 8, "cached_tokens": 8, "ok": True}
        for i in range(50)
    ]
    readings = [baseline_rows, baseline_rows + cut_rows]

    def pop_readings(node, remote):
        return readings.pop(0)

    monkeypatch.setattr(bench, "pod_ip_on_node", lambda label, node: "10.0.0.2")
    monkeypatch.setattr(bench, "pod_ips", lambda label: ["10.0.0.1", "10.0.0.2"])
    monkeypatch.setattr(bench, "cluster_ip", lambda svc: "10.96.0.10")
    monkeypatch.setattr(bench, "run_fetch_segment", count_fetch)
    monkeypatch.setattr(bench, "drill_run", count_actions)
    monkeypatch.setattr(bench, "fetch_remote_hits", pop_readings)
    stub_bin = tmp_path / "drillload"
    stub_bin.write_bytes(b"stub")
    monkeypatch.setattr(bench, "DRILLLOAD_BIN", stub_bin)
    real_run = subprocess.run

    def fake_run(cmd, *args, **kwargs):
        if cmd and cmd[0] == "docker":
            return subprocess.CompletedProcess(cmd, 0, "", "")
        return real_run(cmd, *args, **kwargs)

    monkeypatch.setattr(bench.subprocess, "run", fake_run)

    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.run_cut_data_plane(tmp_path, "node-a", tmp_path / "record.jsonl")
    assert "未跌破基线" in str(excinfo.value)
    assert calls["fetch"] == 2
    # cut 动作已执行，先 resume 恢复数据面现场再终止，恢复段不跑。
    assert calls["actions"] == ["cut-data-plane", "resume-data-plane"]


# ---- D228：heartbeat 演练生效判定 ----


def _write_heartbeat_actions(record_path: Path) -> None:
    # cut 与 resume 两动作行（D209）：演练记录文件真实落盘，供动作时刻切段。
    record_path.write_text(
        json.dumps(
            {"ts_ms": 1000, "node": "node-a", "method": "cut-data-plane", "events": []}
        )
        + "\n"
        + json.dumps(
            {
                "ts_ms": 3000,
                "node": "node-a",
                "method": "resume-data-plane",
                "events": [],
            }
        )
        + "\n",
        encoding="utf-8",
    )


def _heartbeat_readings(all_hit: bool) -> list[dict]:
    # 基线段 200 行满命中达 D192 基线量（cut ts=1000 对齐索引 200）；断窗段
    # 50 行按 all_hit 取全命中或全失败（resume ts=3000 对齐索引 250）；恢复段
    # 150 行满命中走恢复判定门。
    baseline_rows = [
        {"ts_ms": i, "n_input": 8, "cached_tokens": 8, "ok": True} for i in range(200)
    ]
    cut_cached = 8 if all_hit else 0
    cut_rows = [
        {"ts_ms": 1000 + i, "n_input": 8, "cached_tokens": cut_cached, "ok": all_hit}
        for i in range(50)
    ]
    recover_rows = [
        {"ts_ms": 5000 + i, "n_input": 8, "cached_tokens": 8, "ok": True}
        for i in range(150)
    ]
    return baseline_rows + cut_rows + recover_rows


def test_read_action_ts_all_returns_all_action_stamps(tmp_path):
    record_path = tmp_path / "record.jsonl"
    _write_heartbeat_actions(record_path)
    assert bench.read_action_ts_all(record_path) == [1000, 3000]
    assert bench.read_action_ts_all(tmp_path / "missing.jsonl") == []


def test_cut_heartbeat_stops_on_baseline_miss(tmp_path, monkeypatch):
    calls = {"actions": [], "judge": 0}

    def count_actions(args, _record_path):
        calls["actions"].append(args[0])
        return 0

    def count_judge(run_dir, hits, upgrade_index):
        calls["judge"] += 1
        return {"recovered": True, "recovery_requests": 1}

    # cut 前基线段只剩 199 行，不足 D192 基线请求量：基线断言即停，此时
    # cut 动作已执行、心跳规则已插入，先补 resume 清理再终止，恢复判定
    # 不执行。
    readings = _heartbeat_readings(True)[1:]
    monkeypatch.setattr(
        bench, "seed_heartbeat_blocks", lambda run_dir, node: "h1,h2"
    )
    monkeypatch.setattr(bench, "start_load", lambda args, out_path: FakeProc())
    monkeypatch.setattr(bench, "drill_run", count_actions)
    monkeypatch.setattr(bench.collect, "read_hits", lambda path: readings)
    monkeypatch.setattr(bench, "judge_and_write", count_judge)
    monkeypatch.setattr(
        bench,
        "decision_log_counts",
        lambda start_iso, window_ts_ms, end_ts_ms: {
            "disconnected": 1,
            "dead": 1,
            "recovered": 1,
            "connected": 1,
        },
    )
    monkeypatch.setattr(bench.time, "sleep", lambda seconds: None)
    record_path = tmp_path / "record.jsonl"
    _write_heartbeat_actions(record_path)

    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.run_cut_heartbeat(tmp_path, "node-a", record_path, "2026-01-01T00:00:00Z")
    assert "基线段命中不达" in str(excinfo.value)
    assert calls["judge"] == 0
    # cut 已执行、心跳规则已插入：时间线 resume 先清一次，基线断言失败再补
    # resume 兜底，清理幂等，规则必清。
    assert calls["actions"] == [
        "cut-data-plane",
        "resume-data-plane",
        "resume-data-plane",
    ]


def test_cut_heartbeat_stops_when_rate_holds(tmp_path, monkeypatch):
    calls = {"actions": [], "judge": 0}

    def count_actions(args, _record_path):
        calls["actions"].append(args[0])
        return 0

    def count_judge(run_dir, hits, upgrade_index):
        calls["judge"] += 1
        return {"recovered": True, "recovery_requests": 1}

    monkeypatch.setattr(bench, "start_load", lambda args, out_path: FakeProc())
    monkeypatch.setattr(
        bench, "seed_heartbeat_blocks", lambda run_dir, node: "h1,h2"
    )
    monkeypatch.setattr(bench, "drill_run", count_actions)
    monkeypatch.setattr(
        bench.collect, "read_hits", lambda path: _heartbeat_readings(True)
    )
    monkeypatch.setattr(bench, "judge_and_write", count_judge)
    monkeypatch.setattr(
        bench,
        "decision_log_counts",
        lambda start_iso, window_ts_ms, end_ts_ms: {
            "disconnected": 1,
            "dead": 1,
            "recovered": 1,
            "connected": 1,
        },
    )
    monkeypatch.setattr(bench.time, "sleep", lambda seconds: None)
    record_path = tmp_path / "record.jsonl"
    _write_heartbeat_actions(record_path)

    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.run_cut_heartbeat(tmp_path, "node-a", record_path, "2026-01-01T00:00:00Z")
    assert "未跌破基线" in str(excinfo.value)
    assert calls["judge"] == 0
    # cut 与 resume 已执行，断窗生效断言失败先补 resume 恢复现场再终止。
    assert calls["actions"] == [
        "cut-data-plane",
        "resume-data-plane",
        "resume-data-plane",
    ]


def test_cut_heartbeat_passes_when_rate_drops(tmp_path, monkeypatch):
    calls = {"actions": [], "judge": [], "loads": [], "seed": []}

    def count_actions(args, _record_path):
        calls["actions"].append(args[0])
        return 0

    def count_judge(run_dir, hits, upgrade_index):
        calls["judge"].append(upgrade_index)
        return {"recovered": True, "recovery_requests": 100}

    def seed_blocks(run_dir, node):
        calls["seed"].append(node)
        return "h1,h2"

    def capture_load(args, out_path):
        calls["loads"].append(args)
        return FakeProc()

    monkeypatch.setattr(bench, "start_load", capture_load)
    monkeypatch.setattr(bench, "seed_heartbeat_blocks", seed_blocks)
    monkeypatch.setattr(bench, "drill_run", count_actions)
    monkeypatch.setattr(
        bench.collect, "read_hits", lambda path: _heartbeat_readings(False)
    )
    monkeypatch.setattr(bench, "judge_and_write", count_judge)
    monkeypatch.setattr(
        bench,
        "decision_log_counts",
        lambda start_iso, window_ts_ms, end_ts_ms: {
            "disconnected": 1,
            "dead": 1,
            "recovered": 1,
            "connected": 1,
        },
    )
    monkeypatch.setattr(bench.time, "sleep", lambda seconds: None)
    # decision_log_counts 收集后写回 run_meta：先落盘承载写回。
    bench.record.write_run_meta(tmp_path, {"kind": "drill"})
    record_path = tmp_path / "record.jsonl"
    _write_heartbeat_actions(record_path)

    verdict, blockers = bench.run_cut_heartbeat(
        tmp_path, "node-a", record_path, "2026-01-01T00:00:00Z"
    )
    assert verdict == {"recovered": True, "recovery_requests": 100}
    assert blockers == []
    assert calls["actions"] == ["cut-data-plane", "resume-data-plane"]
    # 恢复判定起点对齐 cut 动作时刻（基线段 200 行）。
    assert calls["judge"] == [200]
    # heartbeat 轮只起 decision 负载，携带 seed 哈希写 hits.jsonl（D228）。
    assert calls["seed"] == ["node-a"]
    assert len(calls["loads"]) == 1
    args = calls["loads"][0]
    assert args[args.index("-mode") + 1] == "decision"
    assert args[args.index("-hash") + 1] == "h1,h2"
    assert args[args.index("-out") + 1] == str(tmp_path / "hits.jsonl")
    assert "healthz" not in args


def test_cut_heartbeat_stops_on_zero_disconnected(tmp_path, monkeypatch):
    calls = {"actions": [], "judge": 0}

    def count_actions(args, _record_path):
        calls["actions"].append(args[0])
        return 0

    def count_judge(run_dir, hits, upgrade_index):
        calls["judge"] += 1
        return {"recovered": True, "recovery_requests": 100}

    monkeypatch.setattr(bench, "start_load", lambda args, out_path: FakeProc())
    monkeypatch.setattr(
        bench, "seed_heartbeat_blocks", lambda run_dir, node: "h1,h2"
    )
    monkeypatch.setattr(bench, "drill_run", count_actions)
    monkeypatch.setattr(
        bench.collect, "read_hits", lambda path: _heartbeat_readings(False)
    )
    monkeypatch.setattr(bench, "judge_and_write", count_judge)
    monkeypatch.setattr(
        bench,
        "decision_log_counts",
        lambda start_iso, window_ts_ms, end_ts_ms: {
            "disconnected": 0,
            "dead": 0,
            "recovered": 0,
            "connected": 0,
        },
    )
    monkeypatch.setattr(bench.time, "sleep", lambda seconds: None)
    # 断窗命中率跌破照常走到日志核对：run_meta 先落盘承载 decision_log_counts。
    bench.record.write_run_meta(tmp_path, {"kind": "drill"})
    record_path = tmp_path / "record.jsonl"
    _write_heartbeat_actions(record_path)

    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.run_cut_heartbeat(tmp_path, "node-a", record_path, "2026-01-01T00:00:00Z")
    assert "决策日志无失联打点" in str(excinfo.value)
    assert calls["judge"] == 1


def test_cut_heartbeat_stops_on_zero_recovered(tmp_path, monkeypatch):
    calls = {"actions": [], "judge": 0}

    def count_actions(args, _record_path):
        calls["actions"].append(args[0])
        return 0

    def count_judge(run_dir, hits, upgrade_index):
        calls["judge"] += 1
        return {"recovered": True, "recovery_requests": 100}

    monkeypatch.setattr(bench, "start_load", lambda args, out_path: FakeProc())
    monkeypatch.setattr(
        bench, "seed_heartbeat_blocks", lambda run_dir, node: "h1,h2"
    )
    monkeypatch.setattr(bench, "drill_run", count_actions)
    monkeypatch.setattr(
        bench.collect, "read_hits", lambda path: _heartbeat_readings(False)
    )
    monkeypatch.setattr(bench, "judge_and_write", count_judge)
    monkeypatch.setattr(
        bench,
        "decision_log_counts",
        lambda start_iso, window_ts_ms, end_ts_ms: {
            "disconnected": 1,
            "dead": 1,
            "recovered": 0,
            "connected": 1,
        },
    )
    monkeypatch.setattr(bench.time, "sleep", lambda seconds: None)
    bench.record.write_run_meta(tmp_path, {"kind": "drill"})
    record_path = tmp_path / "record.jsonl"
    _write_heartbeat_actions(record_path)

    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.run_cut_heartbeat(tmp_path, "node-a", record_path, "2026-01-01T00:00:00Z")
    assert "决策日志无恢复打点" in str(excinfo.value)
    assert calls["judge"] == 1


def test_seed_heartbeat_blocks_writes_hashes(tmp_path, monkeypatch):
    calls = {"cmd": []}

    def fake_run(cmd, *args, **kwargs):
        calls["cmd"].append(cmd)
        return subprocess.CompletedProcess(cmd, 0, "h1,h2\n", "")

    bench.record.write_run_meta(tmp_path, {"kind": "drill"})
    monkeypatch.setattr(bench, "storage_pod_ip_on_node", lambda node: "10.0.0.9")
    monkeypatch.setattr(bench, "drillload_env", lambda: {})
    monkeypatch.setattr(bench.subprocess, "run", fake_run)

    hashes = bench.seed_heartbeat_blocks(tmp_path, "node-a")
    assert hashes == "h1,h2"
    assert bench.record.read_run_meta(tmp_path)["seed_hashes"] == "h1,h2"
    cmd = calls["cmd"][0]
    assert "seed" in cmd
    assert cmd[cmd.index("-target") + 1] == "10.0.0.9:9100"
    assert cmd[cmd.index("-node-id") + 1] == "node-a"


def test_seed_heartbeat_blocks_stops_on_failure(tmp_path, monkeypatch):
    def fake_run(cmd, *args, **kwargs):
        return subprocess.CompletedProcess(cmd, 1, "", "boom")

    monkeypatch.setattr(bench, "storage_pod_ip_on_node", lambda node: "10.0.0.9")
    monkeypatch.setattr(bench, "drillload_env", lambda: {})
    monkeypatch.setattr(bench.subprocess, "run", fake_run)

    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.seed_heartbeat_blocks(tmp_path, "node-a")
    assert "seed 写块失败" in str(excinfo.value)
    assert "boom" in str(excinfo.value)


# ----前置条件失败即停 ----


def test_kill_storage_stops_on_missing_storage_ip(tmp_path, monkeypatch):
    calls = {"load": 0}

    def fake_run(cmd, *args, **kwargs):
        if cmd and cmd[0] == "kubectl":
            return subprocess.CompletedProcess(cmd, 0, json.dumps({"items": []}), "")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(bench.subprocess, "run", fake_run)
    monkeypatch.setattr(
        bench,
        "start_load",
        lambda args, out_path: (
            calls.__setitem__("load", calls["load"] + 1) or FakeProc()
        ),
    )
    monkeypatch.setattr(bench, "drill_run", lambda args, record_path: 0)
    monkeypatch.setattr(bench.time, "sleep", lambda seconds: None)

    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.run_kill_storage(tmp_path, "node-a", tmp_path / "record.jsonl")
    assert "没有存储 Pod IP" in str(excinfo.value)
    assert calls["load"] == 0


def test_kill_storage_stops_on_seed_failure(tmp_path, monkeypatch):
    calls = {"load": 0}
    monkeypatch.setattr(
        bench,
        "drillload_env",
        lambda: {
            "KVFERRY_KV_SPEC_BLOCK_BYTES": "7340032",
            "KVFERRY_KV_SPEC_PRECISION": "fp16",
        },
    )

    def fake_run(cmd, *args, **kwargs):
        if cmd and cmd[0] == "kubectl":
            pods = {"items": [{"status": {"podIP": "10.0.0.9"}}]}
            return subprocess.CompletedProcess(cmd, 0, json.dumps(pods), "")
        if cmd and cmd[0].endswith("drillload"):
            return subprocess.CompletedProcess(cmd, 1, "", "boom")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(bench.subprocess, "run", fake_run)
    stub_bin = tmp_path / "drillload"
    stub_bin.write_bytes(b"stub")
    monkeypatch.setattr(bench, "DRILLLOAD_BIN", stub_bin)
    monkeypatch.setattr(
        bench,
        "start_load",
        lambda args, out_path: (
            calls.__setitem__("load", calls["load"] + 1) or FakeProc()
        ),
    )
    monkeypatch.setattr(bench, "drill_run", lambda args, record_path: 0)
    monkeypatch.setattr(bench.time, "sleep", lambda seconds: None)

    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.run_kill_storage(tmp_path, "node-a", tmp_path / "record.jsonl")
    assert "seed 写块失败" in str(excinfo.value)
    assert "boom" in str(excinfo.value)
    assert calls["load"] == 0


def test_cut_data_plane_stops_on_missing_storage_ip(tmp_path, monkeypatch):
    calls = {"fetch": 0}

    def count_fetch(*_args, **_kwargs):
        calls["fetch"] += 1

    monkeypatch.setattr(bench, "pod_ip_on_node", lambda label, node: "10.0.0.2")
    monkeypatch.setattr(bench, "pod_ips", lambda label: ["10.0.0.2"])
    monkeypatch.setattr(bench, "run_fetch_segment", count_fetch)

    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.run_cut_data_plane(tmp_path, "node-a", tmp_path / "record.jsonl")
    assert "未找到目标存储 Pod IP" in str(excinfo.value)
    assert calls["fetch"] == 0


# ----动作失败即停 ----


def test_kill_storage_stops_on_action_failure(tmp_path, monkeypatch):
    calls = {"wait": 0, "judge": 0}
    monkeypatch.setattr(
        bench,
        "drillload_env",
        lambda: {
            "KVFERRY_KV_SPEC_BLOCK_BYTES": "7340032",
            "KVFERRY_KV_SPEC_PRECISION": "fp16",
        },
    )

    def count_wait(app, timeout_s=150):
        calls["wait"] += 1
        return True

    def count_judge(run_dir, hits, upgrade_index):
        calls["judge"] += 1
        return {}

    def fake_run(cmd, *args, **kwargs):
        if cmd and cmd[0] == "kubectl":
            pods = {"items": [{"status": {"podIP": "10.0.0.9"}}]}
            return subprocess.CompletedProcess(cmd, 0, json.dumps(pods), "")
        if cmd and cmd[0].endswith("drillload"):
            return subprocess.CompletedProcess(cmd, 0, "h1,h2", "")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    # 真实编排先写 run_meta 再进场景：seed 哈希落盘要读写 run_meta。
    bench.record.write_run_meta(tmp_path, {"kind": "drill"})
    monkeypatch.setattr(bench.subprocess, "run", fake_run)
    stub_bin = tmp_path / "drillload"
    stub_bin.write_bytes(b"stub")
    monkeypatch.setattr(bench, "DRILLLOAD_BIN", stub_bin)
    monkeypatch.setattr(bench, "start_load", lambda args, out_path: FakeProc())
    monkeypatch.setattr(bench, "drill_run", lambda args, record_path: 1)
    monkeypatch.setattr(bench, "wait_pod_ready", count_wait)
    monkeypatch.setattr(bench, "judge_and_write", count_judge)
    monkeypatch.setattr(bench.time, "sleep", lambda seconds: None)

    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.run_kill_storage(tmp_path, "node-a", tmp_path / "record.jsonl")
    assert "kill-storage 动作退出码 1" in str(excinfo.value)
    assert calls["wait"] == 0
    assert calls["judge"] == 0


# ----等式断言失败即停 ----


def test_kill_replica_counts_reroute_bypassed(tmp_path, monkeypatch):
    calls = {"judge": 0}

    def count_judge(run_dir, hits, upgrade_index):
        calls["judge"] += 1
        return {"recovered": True, "recovery_requests": 2}

    def fake_run(cmd, *args, **kwargs):
        # kubectl get sts 返回 readyReplicas=2，等待循环立即退出。
        if cmd and cmd[0] == "kubectl":
            return subprocess.CompletedProcess(cmd, 0, "2", "")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(bench.subprocess, "run", fake_run)
    monkeypatch.setattr(bench, "start_load", lambda args, out_path: FakeProc())
    monkeypatch.setattr(bench, "drill_run", lambda args, record_path: 0)
    monkeypatch.setattr(
        bench.collect,
        "read_hits",
        lambda path: [
            {"ok": True, "cached_tokens": 8, "n_input": 8},
            {"ok": True, "cached_tokens": 0, "n_input": 8},
        ],
    )
    monkeypatch.setattr(bench, "judge_and_write", count_judge)
    monkeypatch.setattr(bench.time, "sleep", lambda seconds: None)

    # 改路置零行走旁路口径，等式自洽，重判照常执行，整轮无 blockers。
    verdict, blockers = bench.run_kill_replica(
        tmp_path, "node-a", tmp_path / "record.jsonl"
    )
    assert verdict == {"recovered": True, "recovery_requests": 2}
    assert blockers == []
    assert calls["judge"] == 1


def test_kill_replica_load_targets_gateway_forwarded_path(tmp_path, monkeypatch):
    captured = {}

    def fake_start_load(args, out_path):
        captured["args"] = list(args)
        return FakeProc()

    def fake_run(cmd, *args, **kwargs):
        if cmd and cmd[0] == "kubectl":
            return subprocess.CompletedProcess(cmd, 0, "1", "")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(bench.subprocess, "run", fake_run)
    monkeypatch.setattr(bench, "start_load", fake_start_load)
    monkeypatch.setattr(bench, "drill_run", lambda args, record_path: 0)
    monkeypatch.setattr(bench.collect, "read_hits", lambda path: [])
    monkeypatch.setattr(
        bench,
        "judge_and_write",
        lambda run_dir, hits, idx: {"recovered": True, "recovery_requests": 0},
    )
    monkeypatch.setattr(bench.time, "sleep", lambda seconds: None)

    bench.run_kill_replica(tmp_path, "node-a", tmp_path / "record.jsonl")
    args = captured["args"]
    assert args[0] == "load" and args[1] == "-mode" and args[2] == "gateway"
    target = args[args.index("-target") + 1]
    assert target.endswith("/v1/models")


# ----main 当段即停跳过采集 + --stage 落位 ----


def test_main_aborts_skips_collect_and_lands_stage_root(tmp_path, monkeypatch):
    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path))
    monkeypatch.delenv(bench.config.ENV_RECHECK_STAGE, raising=False)
    monkeypatch.setattr(bench, "ensure_drillload", lambda: None)
    monkeypatch.setattr(bench, "ensure_port_forward", lambda port, target, remote: None)
    monkeypatch.setattr(bench, "start_sentinel", lambda run_dir: FakeSentinel())

    def abort_immediately(run_dir, node, record_path):
        raise bench.DrillAbort("动作失败即停")

    monkeypatch.setattr(bench, "run_kill_storage", abort_immediately)
    collect_calls = []

    def count_collect(record_path, verify):
        collect_calls.append(verify)
        return True, ""

    monkeypatch.setattr(bench, "drill_collect", count_collect)

    assert bench.main(["kill-storage", "node-a", "--stage", "smoke"]) == 1
    assert collect_calls == []
    archive_root = tmp_path / "archive"
    runs = [p for p in archive_root.iterdir() if p.is_dir()]
    assert len(runs) == 1
    meta = bench.record.read_run_meta(runs[0])
    assert meta["stage"] == "smoke"
    assert meta["blockers"] == ["动作失败即停"]
    registry = (archive_root / "registry.jsonl").read_text(encoding="utf-8")
    assert json.loads(registry)["stage"] == "smoke"

    assert bench.main(["kill-storage", "node-a"]) == 1
    runs = [p for p in archive_root.iterdir() if p.is_dir()]
    stages = sorted(bench.record.read_run_meta(p)["stage"] for p in runs)
    assert stages == ["prod", "smoke"]
    assert list((tmp_path / "drills" / "smoke").iterdir()) == []


# ----已知答案探针读回比对接入 verify 通路 ----


def test_verify_seed_blocks_invokes_verify_read_subcommand(tmp_path, monkeypatch):
    bench.record.write_run_meta(tmp_path, {"node": "node-a"})
    monkeypatch.setattr(bench, "pod_ip_on_node", lambda label, node: "10.0.0.9")
    monkeypatch.setattr(
        bench,
        "drillload_env",
        lambda: {
            "KVFERRY_KV_SPEC_BLOCK_BYTES": "7340032",
            "KVFERRY_KV_SPEC_PRECISION": "fp16",
        },
    )
    captured = {}

    def fake_run(cmd, *args, **kwargs):
        captured["cmd"] = cmd
        return subprocess.CompletedProcess(
            cmd, 0, "verify-read: 块数 3，不一致 0\n", ""
        )

    monkeypatch.setattr(bench.subprocess, "run", fake_run)
    ok, output = bench.verify_seed_blocks(tmp_path, "h0,h1,h2")
    assert ok is True
    assert "verify-read" in captured["cmd"]
    assert "-hash" in captured["cmd"] and "h0,h1,h2" in captured["cmd"]
    assert captured["cmd"][captured["cmd"].index("-sample") + 1] == str(
        bench.PROBE_SAMPLE_BLOCKS
    )


def test_verify_seed_blocks_fails_without_storage_ip(tmp_path, monkeypatch):
    bench.record.write_run_meta(tmp_path, {"node": "node-a"})
    monkeypatch.setattr(bench, "pod_ip_on_node", lambda label, node: "")
    ok, output = bench.verify_seed_blocks(tmp_path, "h0")
    assert ok is False
    assert "没有存储 Pod IP" in output


def _finish_round_with_hits(run_dir):
    """main 收尾用例的桩产物：写自洽读数行与恢复判定，供产物验收检查通过。"""
    (run_dir / "hits.jsonl").write_text(
        "".join(
            json.dumps({"ok": True, "cached_tokens": 8, "n_input": 8}) + "\n"
            for _ in range(2)
        ),
        encoding="utf-8",
    )
    verdict = {
        "recovered": True,
        "recovery_requests": 0,
        "windows": [],
        "upgrade_index": 2,
        "baseline_hit_rate": 1.0,
        "required_hit_rate": 0.95,
        "recovered_at_index": 2,
    }
    bench.record.update_run_meta(
        run_dir,
        {
            "hit_recovery": verdict,
            "metrics": {
                "hit_recovery": {
                    "recovered": True,
                    "recovered_at_index": 2,
                    "recovery_requests": 0,
                }
            },
        },
    )
    return verdict


def _seed_probe_main_env(tmp_path, monkeypatch, probe_result):
    """main 探针用例的公共桩：seed 写哈希、读数与恢复判定落盘、collect 通过、
    违约计数归零。"""
    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path))
    monkeypatch.delenv(bench.config.ENV_RECHECK_STAGE, raising=False)
    monkeypatch.setattr(bench, "ensure_drillload", lambda: None)
    monkeypatch.setattr(bench, "ensure_port_forward", lambda port, target, remote: None)
    monkeypatch.setattr(bench, "start_sentinel", lambda run_dir: FakeSentinel())

    def seed_and_finish(run_dir, node, record_path):
        bench.record.update_run_meta(run_dir, {"seed_hashes": "h0,h1,h2"})
        verdict = _finish_round_with_hits(run_dir)
        return verdict, []

    monkeypatch.setattr(bench, "run_kill_storage", seed_and_finish)
    monkeypatch.setattr(
        bench, "drill_collect", lambda record_path, verify: (True, "对账 ok")
    )
    monkeypatch.setattr(bench, "verify_seed_blocks", probe_result)
    monkeypatch.setattr(
        bench,
        "count_transport_violations",
        lambda record_path: {"events": 0, "requests": 0},
    )


def test_main_probe_mismatch_blocks_run(tmp_path, monkeypatch):
    _seed_probe_main_env(
        tmp_path,
        monkeypatch,
        lambda run_dir, hashes: (False, "1 块不一致"),
    )
    assert bench.main(["kill-storage", "node-a"]) == 1
    runs = [p for p in (tmp_path / "archive").iterdir() if p.is_dir()]
    meta = bench.record.read_run_meta(runs[0])
    assert meta["probe_verification"]["ok"] is False
    assert "探针读回比对失败: 1 块不一致" in meta["blockers"]


def test_main_probe_pass_keeps_run_clean(tmp_path, monkeypatch):
    _seed_probe_main_env(
        tmp_path,
        monkeypatch,
        lambda run_dir, hashes: (True, "verify-read: 块数 3，不一致 0"),
    )
    assert bench.main(["kill-storage", "node-a"]) == 0
    runs = [p for p in (tmp_path / "archive").iterdir() if p.is_dir()]
    meta = bench.record.read_run_meta(runs[0])
    assert meta["probe_verification"]["ok"] is True
    assert meta["acceptance"]["ok"] is True
    assert meta.get("blockers") is None


def test_main_without_seed_hashes_skips_probe(tmp_path, monkeypatch):
    probe_calls = []

    def count_probe(run_dir, hashes):
        probe_calls.append(hashes)
        return True, ""

    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path))
    monkeypatch.delenv(bench.config.ENV_RECHECK_STAGE, raising=False)
    monkeypatch.setattr(bench, "ensure_drillload", lambda: None)
    monkeypatch.setattr(bench, "ensure_port_forward", lambda port, target, remote: None)
    monkeypatch.setattr(bench, "start_sentinel", lambda run_dir: FakeSentinel())
    monkeypatch.setattr(
        bench,
        "run_kill_storage",
        lambda run_dir, node, record_path: (_finish_round_with_hits(run_dir), []),
    )
    monkeypatch.setattr(
        bench, "drill_collect", lambda record_path, verify: (True, "对账 ok")
    )
    monkeypatch.setattr(bench, "verify_seed_blocks", count_probe)
    monkeypatch.setattr(
        bench,
        "count_transport_violations",
        lambda record_path: {"events": 0, "requests": 0},
    )
    assert bench.main(["kill-storage", "node-a"]) == 0
    runs = [p for p in (tmp_path / "archive").iterdir() if p.is_dir()]
    meta = bench.record.read_run_meta(runs[0])
    assert probe_calls == []
    assert "probe_verification" not in meta
    assert meta["acceptance"]["ok"] is True


# ----收尾自动验收接线 ----


def test_main_acceptance_failure_blocks_run(tmp_path, monkeypatch):
    _seed_probe_main_env(
        tmp_path,
        monkeypatch,
        lambda run_dir, hashes: (True, "verify-read: 块数 3，不一致 0"),
    )
    monkeypatch.setattr(
        bench.accept_drill_run,
        "accept_run",
        lambda run_dir: {
            "ok": False,
            "problems": ["必填键 node 缺失或为空"],
            "total_requests": 0,
            "hit": 0,
            "fail": 0,
        },
    )
    assert bench.main(["kill-storage", "node-a"]) == 1
    runs = [p for p in (tmp_path / "archive").iterdir() if p.is_dir()]
    meta = bench.record.read_run_meta(runs[0])
    assert meta["acceptance"]["ok"] is False
    assert meta["acceptance"]["problems"] == ["必填键 node 缺失或为空"]
    assert "必填键 node 缺失或为空" in meta["blockers"]


# ----跑后清理 ----


def test_cleanup_removes_drillload_and_pf_logs(tmp_path, monkeypatch):
    stub_bin = tmp_path / "drillload"
    stub_bin.write_bytes(b"stub")
    monkeypatch.setattr(bench, "DRILLLOAD_BIN", stub_bin)
    monkeypatch.setattr(bench, "PF_GW_PORT", 19777)
    pf_log = Path("/tmp/kvferry-pf-19777.log")
    pf_log.write_text("pf", encoding="utf-8")
    bench.cleanup_run_artifacts([])
    assert not stub_bin.exists()
    assert not pf_log.exists()


def test_cleanup_closes_load_log_handles(tmp_path):
    handle_path = tmp_path / "load.log"
    handle = open(handle_path, "w", encoding="utf-8")
    bench._LOAD_LOG_HANDLES.append(handle)
    bench.cleanup_run_artifacts([])
    assert handle.closed
    assert bench._LOAD_LOG_HANDLES == []


def test_start_load_registers_log_handle(tmp_path, monkeypatch):
    created = []
    monkeypatch.setattr(
        bench, "drillload_env", lambda: {"KVFERRY_KV_SPEC_BLOCK_BYTES": "7340032"}
    )

    def fake_popen(*_args, **_kwargs):
        created.append(True)
        return FakeProc()

    monkeypatch.setattr(bench.subprocess, "Popen", fake_popen)
    bench.start_load(["load", "-mode", "lookup"], tmp_path / "hits.jsonl")
    assert created == [True]
    assert len(bench._LOAD_LOG_HANDLES) == 1
    assert not bench._LOAD_LOG_HANDLES[0].closed
    bench._LOAD_LOG_HANDLES[0].close()
    bench._LOAD_LOG_HANDLES.clear()


def test_sigterm_handler_raises_systemexit():
    with pytest.raises(SystemExit) as excinfo:
        bench._terminate_on_sigterm(15, None)
    assert excinfo.value.code == 143


# ----轮目录归档与同名避让 ----


def test_archive_run_dir_moves_and_registers(tmp_path, monkeypatch):
    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path))
    run_dir = tmp_path / "drills" / "prod" / "run-a"
    run_dir.mkdir(parents=True)
    bench.record.write_run_meta(
        run_dir,
        {
            "kind": "drill",
            "stage": "prod",
            "method": "kill-storage",
            "variant": "data-plane",
            "node": "node-a",
        },
    )
    target = bench.archive_run_dir(run_dir, ["kill-storage", "node-a"])
    assert target == tmp_path / "archive" / "run-a"
    assert not run_dir.exists()
    assert (target / "run_meta.json").is_file()
    registry = (tmp_path / "archive" / "registry.jsonl").read_text(encoding="utf-8")
    row = json.loads(registry)
    assert row["run"] == "run-a"
    assert row["stage"] == "prod"
    assert row["method"] == "kill-storage"
    assert row["command"] == "drill_bench.py kill-storage node-a"
    assert row["archived_at"]


def test_archive_run_dir_avoids_same_name(tmp_path, monkeypatch):
    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path))
    (tmp_path / "archive" / "run-a").mkdir(parents=True)
    run_dir = tmp_path / "drills" / "prod" / "run-a"
    run_dir.mkdir(parents=True)
    bench.record.write_run_meta(run_dir, {"kind": "drill"})
    target = bench.archive_run_dir(run_dir, ["kill-storage", "node-a"])
    assert target == tmp_path / "archive" / "run-a-1"
    assert (tmp_path / "archive" / "run-a").is_dir()


def test_drill_run_sh_syntax():
    result = subprocess.run(
        ["bash", "-n", str(_SCRIPTS / "drill_run.sh")],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


# ----restart-loop 子命令（shell 层，stub kubectl 与集群命令）----


def _write_stub(path: Path, content: str) -> Path:
    path.write_text(content, encoding="utf-8")
    path.chmod(0o755)
    return path


def _run_restart_loop(tmp_path, monkeypatch, args, wait_ready_at):
    """restart-loop 的 shell 假件环境：kubectl get 返回 Pod 名、delete 与
    wait 各记调用次数，wait 第 wait_ready_at 次起返回就绪；Ready 超时与轮询
    间隔压缩到秒级，避免用例拖长。"""
    stub_dir = tmp_path / "stub"
    state_dir = tmp_path / "state"
    stub_dir.mkdir(exist_ok=True)
    state_dir.mkdir(exist_ok=True)
    _write_stub(
        stub_dir / "kubectl",
        f"""#!/usr/bin/env bash
cmd="$1"
case "$cmd" in
  get)
    echo pod/kvferry-replica-mock-0
    ;;
  delete)
    n=$(( $(cat {state_dir}/delete_count 2>/dev/null || echo 0) + 1 ))
    echo "$n" > {state_dir}/delete_count
    ;;
  wait)
    n=$(( $(cat {state_dir}/wait_count 2>/dev/null || echo 0) + 1 ))
    echo "$n" > {state_dir}/wait_count
    [ "$n" -ge {wait_ready_at} ] && exit 0
    exit 1
    ;;
esac
""",
    )
    _write_stub(stub_dir / "kind", "#!/usr/bin/env bash\necho kvferry-dev-node-a\n")
    record_path = tmp_path / "drill_record.jsonl"
    record_path.write_text("", encoding="utf-8")
    monkeypatch.setenv("PATH", f"{stub_dir}:{os.environ['PATH']}")
    monkeypatch.setenv("KVFERRY_DRILL_RECORD_PATH", str(record_path))
    monkeypatch.setenv("KVFERRY_DRILL_RESTART_READY_TIMEOUT_S", "2")
    monkeypatch.setenv("KVFERRY_DRILL_RESTART_POLL_S", "0")
    monkeypatch.setenv("KVFERRY_DRILL_RESTART_INTERVAL_S", "0")
    result = subprocess.run(
        ["bash", str(_SCRIPTS / "drill_run.sh"), "restart-loop", *args],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    return result, state_dir, record_path


def test_restart_loop_repeats_deletes_and_waits(tmp_path, monkeypatch):
    result, state_dir, record_path = _run_restart_loop(
        tmp_path,
        monkeypatch,
        ["kvferry-dev-node-a", "replica", "2"],
        wait_ready_at=1,
    )
    assert result.returncode == 0, result.stderr
    deletes = int((state_dir / "delete_count").read_text())
    waits = int((state_dir / "wait_count").read_text())
    assert deletes == 2
    assert waits == 2
    rows = [
        json.loads(line)
        for line in record_path.read_text(encoding="utf-8").splitlines()
    ]
    assert [row["method"] for row in rows] == ["restart-loop", "restart-loop"]
    assert all(
        row["node"] == "kvferry-dev-node-a" and row["events"] == [] for row in rows
    )


def test_restart_loop_fails_when_pod_never_ready(tmp_path, monkeypatch):
    result, state_dir, record_path = _run_restart_loop(
        tmp_path,
        monkeypatch,
        ["kvferry-dev-node-a", "replica", "1"],
        wait_ready_at=999,
    )
    assert result.returncode == 1
    assert int((state_dir / "delete_count").read_text()) == 1
    assert "未在 2s 内回 Ready" in result.stderr


def test_restart_loop_rejects_bad_component_and_times(tmp_path, monkeypatch):
    bad_component, _, _ = _run_restart_loop(
        tmp_path,
        monkeypatch,
        ["kvferry-dev-node-a", "gateway", "1"],
        wait_ready_at=1,
    )
    assert bad_component.returncode == 2
    zero_times, _, _ = _run_restart_loop(
        tmp_path,
        monkeypatch,
        ["kvferry-dev-node-a", "replica", "0"],
        wait_ready_at=1,
    )
    assert zero_times.returncode == 2


# ----资源快照采集与回比比对 ----


def test_read_gpu_memory_sums_cards_and_marks_unavailable():
    gpu = bench.read_gpu_memory(output="1024, 81920\n512, 81920\n")
    assert gpu == {"used_mib": 1536, "total_mib": 163840, "available": True}
    assert bench.read_gpu_memory(output="") == {
        "used_mib": 0,
        "total_mib": 0,
        "available": False,
    }
    assert bench.read_gpu_memory(output="不是读数") == {
        "used_mib": 0,
        "total_mib": 0,
        "available": False,
    }


def test_count_processes_matches_component_patterns(monkeypatch):
    monkeypatch.setattr(bench, "_REPLICA_FORM", "mock")
    ps_output = "\n".join(
        [
            "vllm serve qwen3 --served-model-name kvferry-replica-mock --port 8000",
            "/usr/bin/python3 EngineCore_host kvferry-replica-mock",
            "kvferry-storage --config /etc/kvferry",
            "kvferry-decision serve",
            "bash scripts/drill_run.sh restart-loop",
        ]
    )
    counts = bench.count_processes(ps_output=ps_output)
    assert counts == {"storage": 1, "replica": 2, "decision": 1}
    assert bench.count_processes(ps_output="") == {
        "storage": 0,
        "replica": 0,
        "decision": 0,
    }


def test_process_patterns_follow_replica_form(monkeypatch):
    monkeypatch.setattr(bench, "_REPLICA_FORM", "real")
    assert bench.process_patterns()["replica"] == bench.REPLICA_PROC_PATTERN
    assert bench.component_label("replica") == "kvferry-replica"
    monkeypatch.setattr(bench, "_REPLICA_FORM", "mock")
    assert bench.process_patterns()["replica"] == "kvferry-replica-mock"
    assert bench.component_label("replica") == "kvferry-replica-mock"


def test_take_resource_snapshot_fields_without_empty_values():
    snapshot = bench.take_resource_snapshot(gpu_output="", ps_output="")
    assert snapshot["gpu_used_mib"] == 0
    assert snapshot["gpu_total_mib"] == 0
    assert snapshot["gpu_available"] is False
    assert snapshot["process_counts"] == {"storage": 0, "replica": 0, "decision": 0}
    assert snapshot["taken_at"]


def test_compare_resource_snapshots_within_and_beyond_tolerance():
    baseline = {
        "gpu_used_mib": 4096,
        "gpu_total_mib": 8192,
        "gpu_available": True,
        "process_counts": {"storage": 1, "replica": 2, "decision": 1},
    }
    within = {
        "gpu_used_mib": 4352,
        "gpu_total_mib": 8192,
        "gpu_available": True,
        "process_counts": {"storage": 1, "replica": 2, "decision": 2},
    }
    beyond = {
        "gpu_used_mib": 6144,
        "gpu_total_mib": 8192,
        "gpu_available": True,
        "process_counts": {"storage": 1, "replica": 5, "decision": 1},
    }
    ok, diffs = bench.compare_resource_snapshots(baseline, within, 512, 1)
    assert ok is True and diffs == []
    ok, diffs = bench.compare_resource_snapshots(baseline, beyond, 512, 1)
    assert ok is False
    assert any("显存" in item for item in diffs)
    assert any("组件 replica" in item for item in diffs)


def test_compare_resource_snapshots_gpu_availability_flip_fails():
    baseline = {
        "gpu_used_mib": 0,
        "gpu_total_mib": 0,
        "gpu_available": False,
        "process_counts": {"storage": 1, "replica": 2, "decision": 1},
    }
    current = {
        "gpu_used_mib": 4096,
        "gpu_total_mib": 8192,
        "gpu_available": True,
        "process_counts": {"storage": 1, "replica": 2, "decision": 1},
    }
    ok, diffs = bench.compare_resource_snapshots(baseline, current, 512, 1)
    assert ok is False
    assert "显存读数可用性翻转" in diffs[0]
    # 两侧都不可用时跳过显存比对，只比进程数。
    ok, diffs = bench.compare_resource_snapshots(baseline, {**baseline}, 512, 1)
    assert ok is True


def test_reconciliation_tolerances_env_override(monkeypatch):
    assert bench.reconciliation_tolerances() == (
        bench.VRAM_TOLERANCE_MIB_DEFAULT,
        bench.PROC_TOLERANCE_DEFAULT,
    )
    monkeypatch.setenv(bench.ENV_VRAM_TOLERANCE_MIB, "256")
    monkeypatch.setenv(bench.ENV_PROC_TOLERANCE, "2")
    assert bench.reconciliation_tolerances() == (256, 2)
    monkeypatch.setenv(bench.ENV_VRAM_TOLERANCE_MIB, "非数字")
    assert bench.reconciliation_tolerances() == (
        bench.VRAM_TOLERANCE_MIB_DEFAULT,
        2,
    )


# ----生命周期彩排函数与 main 接线 ----


def _rehearsal_baseline(counts):
    return {
        "gpu_used_mib": 1024,
        "gpu_total_mib": 8192,
        "gpu_available": True,
        "process_counts": dict(counts),
        "taken_at": "2026-01-01T00:00:00Z",
    }


def test_run_lifecycle_rehearsal_writes_reconcile_and_passes(tmp_path, monkeypatch):
    bench.record.write_run_meta(
        tmp_path,
        {
            "resource_baseline": _rehearsal_baseline(
                {"storage": 1, "replica": 2, "decision": 1}
            )
        },
    )
    monkeypatch.setattr(bench, "drill_run", lambda args, record_path: 0)
    monkeypatch.setattr(
        bench,
        "take_resource_snapshot",
        lambda: _rehearsal_baseline({"storage": 1, "replica": 3, "decision": 1}),
    )
    bench.run_lifecycle_rehearsal(
        tmp_path, "node-a", tmp_path / "r.jsonl", "replica", 3
    )
    reconcile = bench.record.read_run_meta(tmp_path)["resource_reconcile"]
    assert reconcile["within_tolerance"] is True
    assert reconcile["diffs"] == []
    assert reconcile["vram_tolerance_mib"] == bench.VRAM_TOLERANCE_MIB_DEFAULT
    assert reconcile["proc_tolerance"] == bench.PROC_TOLERANCE_DEFAULT


def test_run_lifecycle_rehearsal_blocks_beyond_tolerance(tmp_path, monkeypatch):
    bench.record.write_run_meta(
        tmp_path,
        {
            "resource_baseline": _rehearsal_baseline(
                {"storage": 1, "replica": 2, "decision": 1}
            )
        },
    )
    monkeypatch.setattr(bench, "drill_run", lambda args, record_path: 0)
    monkeypatch.setattr(
        bench,
        "take_resource_snapshot",
        lambda: _rehearsal_baseline({"storage": 1, "replica": 5, "decision": 1}),
    )
    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.run_lifecycle_rehearsal(
            tmp_path, "node-a", tmp_path / "r.jsonl", "replica", 3
        )
    assert "资源回比超容差" in str(excinfo.value)
    reconcile = bench.record.read_run_meta(tmp_path)["resource_reconcile"]
    assert reconcile["within_tolerance"] is False


def test_run_lifecycle_rehearsal_stops_on_restart_loop_failure(tmp_path, monkeypatch):
    monkeypatch.setattr(bench, "_REPLICA_FORM", "mock")
    bench.record.write_run_meta(
        tmp_path,
        {
            "resource_baseline": _rehearsal_baseline(
                {"storage": 1, "replica": 2, "decision": 1}
            )
        },
    )
    wait_calls = []
    monkeypatch.setattr(bench, "drill_run", lambda args, record_path: 1)
    monkeypatch.setattr(
        bench,
        "wait_pod_ready",
        lambda app, timeout_s=150: wait_calls.append(app) or True,
    )
    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.run_lifecycle_rehearsal(
            tmp_path, "node-a", tmp_path / "r.jsonl", "replica", 3
        )
    assert "restart-loop 动作退出码 1" in str(excinfo.value)
    assert wait_calls == ["kvferry-replica-mock"]


def test_run_lifecycle_rehearsal_requires_baseline(tmp_path, monkeypatch):
    bench.record.write_run_meta(tmp_path, {"kind": "drill"})
    monkeypatch.setattr(bench, "drill_run", lambda args, record_path: 0)
    with pytest.raises(bench.DrillAbort) as excinfo:
        bench.run_lifecycle_rehearsal(
            tmp_path, "node-a", tmp_path / "r.jsonl", "replica", 3
        )
    assert "跑前资源快照缺失" in str(excinfo.value)


def _seed_rehearsal_env(tmp_path, monkeypatch, baseline_counts, current_counts):
    """main 彩排用例的公共桩：主线成功收尾、restart-loop 返回 0、两次快照
    采集分别返回跑前与回比读数。"""
    _seed_probe_main_env(
        tmp_path, monkeypatch, lambda run_dir, hashes: (True, "对账 ok")
    )
    restart_calls = []
    snapshots = iter(
        [
            _rehearsal_baseline(baseline_counts),
            _rehearsal_baseline(current_counts),
        ]
    )
    monkeypatch.setattr(bench, "take_resource_snapshot", lambda: next(snapshots))
    monkeypatch.setattr(
        bench,
        "drill_run",
        lambda args, record_path: restart_calls.append(args) or 0,
    )
    return restart_calls


def test_main_rehearsal_passes_and_writes_both_segments(tmp_path, monkeypatch):
    counts = {"storage": 1, "replica": 2, "decision": 1}
    restart_calls = _seed_rehearsal_env(tmp_path, monkeypatch, counts, counts)
    assert (
        bench.main(
            [
                "kill-storage",
                "node-a",
                "--lifecycle-rehearsal",
                "--rehearsal-component",
                "replica",
                "--rehearsal-times",
                "3",
            ]
        )
        == 0
    )
    assert len(restart_calls) == 1
    assert restart_calls[0][:4] == ["restart-loop", "node-a", "replica", "3"]
    runs = [p for p in (tmp_path / "archive").iterdir() if p.is_dir()]
    meta = bench.record.read_run_meta(runs[0])
    assert meta["resource_baseline"]["process_counts"] == counts
    assert meta["resource_reconcile"]["within_tolerance"] is True
    assert meta["acceptance"]["ok"] is True


def test_main_rehearsal_reconcile_fail_blocks_before_acceptance(tmp_path, monkeypatch):
    restart_calls = _seed_rehearsal_env(
        tmp_path,
        monkeypatch,
        {"storage": 1, "replica": 2, "decision": 1},
        {"storage": 1, "replica": 5, "decision": 1},
    )
    assert bench.main(["kill-storage", "node-a", "--lifecycle-rehearsal"]) == 1
    assert restart_calls == [["restart-loop", "node-a", "replica", "3"]]
    runs = [p for p in (tmp_path / "archive").iterdir() if p.is_dir()]
    meta = bench.record.read_run_meta(runs[0])
    assert meta["resource_reconcile"]["within_tolerance"] is False
    assert "acceptance" not in meta
    assert any("资源回比超容差" in item for item in meta["blockers"])


def test_main_without_rehearsal_skips_resource_segments(tmp_path, monkeypatch):
    _seed_probe_main_env(
        tmp_path, monkeypatch, lambda run_dir, hashes: (True, "对账 ok")
    )
    assert bench.main(["kill-storage", "node-a"]) == 0
    runs = [p for p in (tmp_path / "archive").iterdir() if p.is_dir()]
    meta = bench.record.read_run_meta(runs[0])
    assert "resource_baseline" not in meta
    assert "resource_reconcile" not in meta


def test_main_rehearsal_rejects_nonpositive_times(tmp_path, monkeypatch):
    with pytest.raises(SystemExit) as excinfo:
        bench.main(
            [
                "kill-storage",
                "node-a",
                "--lifecycle-rehearsal",
                "--rehearsal-times",
                "0",
            ]
        )
    assert excinfo.value.code == 2


# ----作废哨兵接入 ----


def test_start_sentinel_injects_expected_argv(tmp_path, monkeypatch):
    captured = {}

    def fake_popen(argv, **_kwargs):
        captured["argv"] = argv
        return FakeSentinel()

    monkeypatch.setattr(bench.subprocess, "Popen", fake_popen)
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    proc = bench.start_sentinel(run_dir)
    argv = captured["argv"]
    assert argv[0] == sys.executable
    assert argv[1] == str(bench.SENTINEL_PATH)
    assert argv[argv.index("--run-dir") + 1] == str(run_dir)
    assert argv[argv.index("--run-pid") + 1] == str(os.getpid())
    assert argv[argv.index("--bench-console") + 1] == str(run_dir / "bench_console.log")
    assert argv[argv.index("--metrics-url") + 1] == ""
    assert "--no-kill" in argv
    assert argv[argv.index("--startup-grace-s") + 1] == str(
        bench.SENTINEL_STARTUP_GRACE_S
    )
    # 常驻轮询，无 --once；引擎日志在 Pod 内，宿主不传 --engine-log。
    assert "--once" not in argv
    assert "--engine-log" not in argv
    assert bench._SENTINEL_PROC == [proc]
    bench._SENTINEL_PROC.clear()


def test_start_sentinel_returns_none_on_oserror(tmp_path, monkeypatch):
    def raise_oserror(*_args, **_kwargs):
        raise OSError("spawn 失败")

    monkeypatch.setattr(bench.subprocess, "Popen", raise_oserror)
    assert bench.start_sentinel(tmp_path) is None
    assert bench._SENTINEL_PROC == []


def test_check_sentinel_hit_aborts_run():
    bench._SENTINEL_PROC.append(FakeSentinel(rc=2))
    try:
        with pytest.raises(bench.DrillAbort) as excinfo:
            bench.check_sentinel_once([])
        assert "退出码 2" in str(excinfo.value)
    finally:
        bench._SENTINEL_PROC.clear()


def test_check_sentinel_crash_appends_blocker_only():
    bench._SENTINEL_PROC.append(FakeSentinel(rc=1))
    try:
        blockers: list[str] = []
        bench.check_sentinel_once(blockers)
        assert blockers == ["哨兵异常退出（退出码 1），本轮继续编排"]
        assert bench._SENTINEL_PROC == []
    finally:
        bench._SENTINEL_PROC.clear()


def test_check_sentinel_running_is_noop():
    bench._SENTINEL_PROC.append(FakeSentinel(rc=None))
    try:
        blockers: list[str] = []
        bench.check_sentinel_once(blockers)
        assert blockers == []
        assert len(bench._SENTINEL_PROC) == 1
    finally:
        bench._SENTINEL_PROC.clear()


def test_stop_child_terminates_and_escallates_to_kill():
    gentle = FakeSentinel()
    bench.stop_child(gentle)
    assert gentle.calls == ["terminate", "wait(5)"]
    stubborn = FakeSentinel(wait_raises=True)
    bench.stop_child(stubborn)
    assert stubborn.calls == ["terminate", "wait(5)", "kill", "wait(5)"]


def test_stop_child_skips_stand_in_without_terminate():
    bench.stop_child(object())
    bench.stop_child(None)


def test_cleanup_stops_sentinel_and_load_procs(tmp_path, monkeypatch):
    stub_bin = tmp_path / "drillload"
    stub_bin.write_bytes(b"stub")
    monkeypatch.setattr(bench, "DRILLLOAD_BIN", stub_bin)
    sentinel = FakeSentinel()
    load = FakeSentinel()
    bench._SENTINEL_PROC.append(sentinel)
    bench._LOAD_PROCS.append(load)
    bench.cleanup_run_artifacts([])
    assert "terminate" in sentinel.calls
    assert "terminate" in load.calls
    assert bench._SENTINEL_PROC == []
    assert bench._LOAD_PROCS == []
    assert not stub_bin.exists()


def test_main_starts_and_cleans_sentinel(tmp_path, monkeypatch):
    started = []

    def fake_start_sentinel(run_dir):
        started.append(run_dir)
        return FakeSentinel()

    _seed_probe_main_env(
        tmp_path, monkeypatch, lambda run_dir, hashes: (True, "对账 ok")
    )
    monkeypatch.setattr(bench, "start_sentinel", fake_start_sentinel)
    assert bench.main(["kill-storage", "node-a"]) == 0
    assert len(started) == 1
    assert started[0].name.startswith("20")


def test_log_writes_console_file(tmp_path, monkeypatch):
    console = tmp_path / "bench_console.log"
    monkeypatch.setattr(bench, "_CONSOLE_PATH", console)
    bench.log("console 落盘用例行")
    text = console.read_text(encoding="utf-8")
    assert "console 落盘用例行" in text
    assert text.startswith("drill_bench: ")
