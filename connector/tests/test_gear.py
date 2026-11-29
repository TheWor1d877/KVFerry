"""档位与并发入口测试（M1，D96、D97、D98）。

时钟与发送回调注入，不 sleep、不连网络；decode 步时间按倍数抬高模拟干扰
（10.3 注入装置口径）。基线初值测试用 calibrate.tables 的写出接口构造表目录
（D26/D29/D94），档位场景覆盖 setter 生效、并发保护、只约束后续出队、步进
四分之一与最低八分之一（D96、D97）。
"""

import math
import threading
from pathlib import Path

import pytest

from kvferry_connector.baseline import (
    StepTimeBaseline,
    _tables_module,
    load_static_baseline,
)
from kvferry_connector.buffer import PinnedPool
from kvferry_connector.config import ConfigError, TransferConfig, validate_config
from kvferry_connector.scheduler import ScheduledBlock, Scheduler
from kvferry_connector.state import BlockTable


class FakeClock:
    """可手动推进的单调时钟，返回毫秒。"""

    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


def _make(
    cap: int = 8,
    slots: int = 8,
    block_bytes: int = 64,
    clock: FakeClock | None = None,
    cfg: TransferConfig | None = None,
):
    now = clock or FakeClock()
    buffer = PinnedPool(slots * block_bytes, block_bytes)
    table = BlockTable()
    sent: list[ScheduledBlock] = []
    sched = Scheduler(
        cfg or TransferConfig(),
        table,
        buffer,
        now,
        sent.append,
        lambda event: None,
        lambda event: None,
        cap,
    )
    return sched, table, buffer, sent, now


# ------------------------------------------------------------------ D97 契约


def test_d97_config_defaults():
    cfg = TransferConfig()
    assert cfg.decode_gate_pct == 5.0
    assert cfg.decode_recover_pct == 2.0
    assert cfg.control_window_steps == 20
    assert cfg.control_debounce_windows == 3
    assert cfg.concurrency_step_frac == 0.25
    assert cfg.concurrency_min_frac == 0.125
    assert cfg.gear_report_heartbeat_ms == 1000
    validate_config(cfg)


def test_d97_config_validation():
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(decode_gate_pct=0))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(decode_recover_pct=-1))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(control_window_steps=0))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(control_debounce_windows=0))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(concurrency_step_frac=1.5))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(concurrency_min_frac=0.5))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(gear_report_heartbeat_ms=0))
    validate_config(
        TransferConfig(concurrency_step_frac=0.5, concurrency_min_frac=0.25)
    )


# ------------------------------------------------------------------ 档位 setter


def test_set_gear_takes_effect_and_limits_future_dequeue():
    full = 8
    sched, table, buffer, sent, clock = _make(cap=full, slots=full)
    sched.enqueue("r0", [(f"a{i}", i, 1_000_000) for i in range(full)], "nodeA")
    sched.tick()
    assert len(sent) == full

    # 一次一档逐步降到 0.25：1.0 → 0.75 → 0.5 → 0.25（R67 步进收口）。
    blocks, frac = sched.set_gear_frac(0.25)
    assert (blocks, frac) == (6, 0.75)
    sched.set_gear_frac(0.25)
    sched.set_gear_frac(0.25)
    assert sched.gear() == (2, 0.25)

    # 档位只约束后续出队：在飞 8 块不受影响，r1 一块也不发（D96）。
    sched.enqueue("r1", [(f"b{i}", i, 1_000_000) for i in range(4)], "nodeA")
    sched.tick()
    assert len(sent) == full
    assert buffer.available() == 0

    # r0 全部完成后新额度生效：按 2 块出队。
    for i in range(full):
        sched.on_block_done(f"a{i}", 64)
    sched.tick()
    assert [b.block_id for b in sent[full:]] == ["b0", "b1"]
    sched.on_block_done("b0", 64)
    sched.tick()
    assert [b.block_id for b in sent[full:]] == ["b0", "b1", "b2"]


def test_set_gear_steps_quarter():
    sched, table, buffer, sent, clock = _make(cap=8, slots=8)
    # 一次调到 0.5：步进收口只走一档到 0.75（R67、D96）。
    assert sched.set_gear_frac(0.5) == (6, 0.75)
    assert sched.set_gear_frac(0.1) == (4, 0.5)
    # 升档同样一次一档。
    assert sched.set_gear_frac(1.5) == (6, 0.75)
    assert sched.set_gear_frac(1.5) == (8, 1.0)


def test_set_gear_floor_at_eighth_and_ceiling_at_full():
    sched, table, buffer, sent, clock = _make(cap=8, slots=8)
    assert sched.set_gear_frac(0.0) == (6, 0.75)
    assert sched.set_gear_frac(0.0) == (4, 0.5)
    assert sched.set_gear_frac(0.0) == (2, 0.25)
    assert sched.set_gear_frac(0.0) == (1, 0.125)
    # 最低档到底后不再降（D96：最低降到满额八分之一）。
    assert sched.set_gear_frac(0.0) == (1, 0.125)
    assert sched.set_gear_frac(10.0) == (3, 0.375)
    assert sched.set_gear_frac(10.0) == (5, 0.625)
    assert sched.set_gear_frac(10.0) == (7, 0.875)
    assert sched.set_gear_frac(10.0) == (8, 1.0)


def test_set_gear_uses_config_bounds():
    cfg = TransferConfig(concurrency_step_frac=0.5, concurrency_min_frac=0.25)
    sched, table, buffer, sent, clock = _make(cap=4, slots=4, cfg=cfg)
    assert sched.set_gear_frac(0.0) == (2, 0.5)
    assert sched.set_gear_frac(0.0) == (1, 0.25)
    assert sched.set_gear_frac(0.0) == (1, 0.25)


def test_set_gear_rejects_nonfinite_target():
    sched, table, buffer, sent, clock = _make(cap=8, slots=8)
    with pytest.raises(ValueError):
        sched.set_gear_frac(float("nan"))


def test_set_gear_thread_safety():
    # 调度线程（tick 出队）与四个调档线程并发调整，全程无异常、终态档位
    # 落在合法域（D96 并发保护）。
    sched, table, buffer, sent, clock = _make(cap=8, slots=8)
    sched.enqueue("r", [(f"b{i}", i, 10_000_000) for i in range(8)], "nodeA")
    errors: list[BaseException] = []
    targets = [0.0, 1.0, 0.5, 10.0]

    def adjust() -> None:
        try:
            for i in range(200):
                sched.set_gear_frac(targets[i % 4])
        except BaseException as exc:  # 线程内捕获后由主线程断言
            errors.append(exc)

    threads = [threading.Thread(target=adjust) for _ in range(4)]
    for thread in threads:
        thread.start()
    for _ in range(2000):
        sched.tick()
    for thread in threads:
        thread.join()
    assert not errors
    blocks, frac = sched.gear()
    assert 1 <= blocks <= 8
    assert 0.125 <= frac <= 1.0
    assert blocks == max(1, math.floor(8 * frac))


# ------------------------------------------------------------------ 静态基线


def _write_table_root(
    tmp_path: Path, baseline_s: float = 0.010, decode_batch: int = 1
) -> tuple[Path, str]:
    """经 calibrate.tables 写出一份含 0 行基线格的表版本目录（D29、D94）。"""
    tables = _tables_module()
    provenance = tables.config.Provenance(
        gpu_name="test",
        nic="test",
        pcie_topology="test",
        driver_version="test",
        engine_version="test",
        model="test",
        kv_precision="fp8",
        block_tokens=16,
    )
    cost = tables.CostTables(
        version="placeholder",
        provenance=provenance,
        calibrated_at="2026-01-01T00:00:00Z",
        t1={},
        t2={},
        t3_forward={},
        t3_reverse={0: {decode_batch: baseline_s}},
        t4={},
        tuned={},
    )
    version_dir = tables.write_version(tmp_path, cost)
    return tmp_path, version_dir.name


def test_static_baseline_matches_table_value(tmp_path):
    root, dirname = _write_table_root(tmp_path, baseline_s=0.010)
    assert (
        load_static_baseline(decode_batch=1, table_root=str(root), version=dirname)
        == 0.010
    )


def test_static_baseline_reads_version_env(tmp_path, monkeypatch):
    root, dirname = _write_table_root(tmp_path)
    monkeypatch.setenv("KVFERRY_COST_TABLE_VERSION", dirname)
    assert load_static_baseline(table_root=str(root)) == 0.010


def test_static_baseline_requires_root_env(monkeypatch):
    monkeypatch.delenv("KVFERRY_COST_TABLE_ROOT", raising=False)
    with pytest.raises(RuntimeError):
        load_static_baseline(table_root=None)


def test_static_baseline_missing_table_returns_none(tmp_path, caplog):
    with caplog.at_level("WARNING"):
        assert load_static_baseline(table_root=str(tmp_path / "absent")) is None
    assert any("table_missing" in message for message in caplog.messages)


def test_static_baseline_missing_cell_returns_none(tmp_path, caplog):
    root, dirname = _write_table_root(tmp_path, decode_batch=1)
    with caplog.at_level("WARNING"):
        assert (
            load_static_baseline(decode_batch=9, table_root=str(root), version=dirname)
            is None
        )
    assert any("cell_missing" in message for message in caplog.messages)


# ------------------------------------------------------------------ 基线状态机


def test_baseline_estimate_updates_when_idle_and_calm():
    b = StepTimeBaseline(0.010, recover_pct=2.0)
    verdict = b.observe_window(0.0101, inflight_blocks=0)
    assert verdict.updated and not verdict.frozen and not verdict.anomaly
    assert math.isclose(b.estimate_s, 0.01005)
    assert verdict.baseline_s == b.estimate_s
    assert math.isclose(verdict.increase_pct, 1.0)


def test_baseline_freezes_on_surge_and_holds():
    b = StepTimeBaseline(0.010, recover_pct=2.0)
    verdict = b.observe_window(0.050, inflight_blocks=0)
    assert verdict.frozen and not verdict.updated
    estimate = b.estimate_s
    verdict = b.observe_window(0.050, inflight_blocks=0)
    assert verdict.frozen and not verdict.updated
    assert b.estimate_s == estimate  # 冻结期不融进任何窗口读数（D98）


def test_baseline_unfreezes_when_idle_and_calm():
    b = StepTimeBaseline(0.010, recover_pct=2.0)
    b.observe_window(0.050, inflight_blocks=0)
    assert b.frozen
    verdict = b.observe_window(0.0101, inflight_blocks=0)
    assert not verdict.frozen and verdict.updated


def test_baseline_keeps_still_when_inflight_nonzero():
    b = StepTimeBaseline(0.010, recover_pct=2.0)
    verdict = b.observe_window(0.0101, inflight_blocks=3)
    assert not verdict.updated and not verdict.frozen
    assert b.estimate_s == 0.010


def test_baseline_anomaly_falls_back_to_static(caplog):
    b = StepTimeBaseline(0.010, recover_pct=2.0)
    verdict = None
    with caplog.at_level("WARNING"):
        for _ in range(2):
            verdict = b.observe_window(0.060, inflight_blocks=0)
        assert not verdict.anomaly  # 前两窗未达连续 3
        verdict = b.observe_window(0.060, inflight_blocks=0)
    assert verdict.anomaly
    assert verdict.baseline_s == 0.010  # 判定退静态值（D98）
    assert b.judgment_baseline() == 0.010
    assert b.estimate_s == 0.010  # 异常期窗口读数不融进
    assert any("measurement_anomaly" in message for message in caplog.messages)


def test_baseline_anomaly_recovers_to_estimate():
    b = StepTimeBaseline(0.010, recover_pct=2.0)
    for _ in range(3):
        b.observe_window(0.060, inflight_blocks=0)
    assert b.anomaly
    verdict = b.observe_window(0.011, inflight_blocks=0)
    assert not verdict.anomaly
    assert verdict.baseline_s == b.estimate_s


def test_baseline_anomaly_streak_resets_on_calm_window():
    b = StepTimeBaseline(0.010, recover_pct=2.0)
    b.observe_window(0.060, inflight_blocks=0)
    b.observe_window(0.011, inflight_blocks=0)  # 连击中断
    assert not b.observe_window(0.060, inflight_blocks=0).anomaly
    assert not b.observe_window(0.060, inflight_blocks=0).anomaly
    assert b.observe_window(0.060, inflight_blocks=0).anomaly  # 连续第 3 窗激活


def test_baseline_without_static_estimate_only():
    b = StepTimeBaseline(None, recover_pct=2.0)
    verdict = b.observe_window(0.010, inflight_blocks=0)
    assert verdict.updated and b.estimate_s == 0.010
    for _ in range(5):
        b.observe_window(0.060, inflight_blocks=0)
    assert not b.anomaly  # 无静态锚时兜底不激活（D98/R68）


def test_baseline_concurrent_observe():
    # 回路线程单点调用之外多线程并发推进也不出错（锁自护）。
    b = StepTimeBaseline(0.010, recover_pct=2.0)
    errors: list[BaseException] = []

    def run(offset: int) -> None:
        try:
            for i in range(200):
                mean = 0.010 + ((i + offset) % 3) * 0.0001
                b.observe_window(mean, inflight_blocks=(i + offset) % 2)
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=run, args=(n,)) for n in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not errors
    assert b.estimate_s is not None and b.estimate_s > 0