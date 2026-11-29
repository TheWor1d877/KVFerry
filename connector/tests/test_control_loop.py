"""干扰回路控制律测试（M2，D97、D98、R67）。

可控步时间源按用例给值（10.3 注入装置口径）：步时间经 record_step 逐窗
喂入，档位桩装置沿用 test_gear.py 的构造方式；基线自估与冻结、测量异常
退静态值场景由 test_gear.py 覆盖（M1），本文件不重复。
"""

import pytest

from kvferry_connector.baseline import StepTimeBaseline
from kvferry_connector.buffer import PinnedPool
from kvferry_connector.config import TransferConfig
from kvferry_connector.conn import StepStatsHub
from kvferry_connector.control import ControlLoop
from kvferry_connector.scheduler import Scheduler
from kvferry_connector.state import BlockTable


def _make_loop(
    cap: int = 8,
    static_baseline_s: float | None = 0.010,
    cfg: TransferConfig | None = None,
    inflight_blocks: int = 0,
    on_gear_change=None,
) -> tuple[Scheduler, ControlLoop]:
    cfg = cfg or TransferConfig()
    buffer = PinnedPool(cap * 64, 64)
    table = BlockTable()
    sched = Scheduler(
        cfg,
        table,

        buffer,
        lambda: 0,
        lambda block: None,
        lambda event: None,
        lambda event: None,
        cap,
    )
    baseline = StepTimeBaseline(static_baseline_s, recover_pct=cfg.decode_recover_pct)
    loop = ControlLoop(
        sched,
        baseline,
        cfg,
        inflight_provider=lambda: inflight_blocks,
        on_gear_change=on_gear_change,
    )
    return sched, loop


def _feed_window(loop: ControlLoop, step_time_s: float, steps: int = 20) -> None:
    for _ in range(steps):
        loop.record_step(step_time_s)


def _count(messages: list[str], marker: str) -> int:
    return sum(1 for message in messages if marker in message)


# ------------------------------------------------------------------ 窗口统计


def test_record_step_rejects_nonpositive():
    _, loop = _make_loop()
    with pytest.raises(ValueError):
        loop.record_step(0.0)
    with pytest.raises(ValueError):
        loop.record_step(float("nan"))


def test_window_mean_of_20_steps_decides_once(caplog):
    sched, loop = _make_loop()
    # 前 19 步不判定；窗口均值 0.01005 增幅 0.5% 落恢复区，若错按末步
    # 单值判定（增幅 10%）会落降档区，此用例同时区分两种口径。
    with caplog.at_level("INFO"):
        for _ in range(19):
            loop.record_step(0.010)
        assert not caplog.messages
        loop.record_step(0.011)
    assert _count(caplog.messages, "gear threshold zone=up") == 1
    assert sched.gear() == (8, 1.0)


# ------------------------------------------------------------------ 控制律


def test_three_consecutive_windows_downshift_once(caplog):
    sched, loop = _make_loop()
    with caplog.at_level("INFO"):
        _feed_window(loop, 0.020)
        _feed_window(loop, 0.020)
        # 前两窗只越阈不调档（连续 3 窗才动作，D97）。
        assert _count(caplog.messages, "gear threshold zone=down") == 2
        assert _count(caplog.messages, "gear change") == 0
        assert sched.gear() == (8, 1.0)
        _feed_window(loop, 0.020)
    assert _count(caplog.messages, "gear change direction=down") == 1
    assert sched.gear() == (6, 0.75)
    # 调档后连击重开：单独一窗越阈不再降（每调一格留一个窗口观察）。
    _feed_window(loop, 0.020)
    assert sched.gear() == (6, 0.75)


def test_recover_below_2pct_upshifts(caplog):
    sched, loop = _make_loop()
    for _ in range(3):
        _feed_window(loop, 0.020)
    assert sched.gear() == (6, 0.75)
    with caplog.at_level("INFO"):
        for _ in range(2):
            _feed_window(loop, 0.0101)
        assert sched.gear() == (6, 0.75)
        _feed_window(loop, 0.0101)
    assert _count(caplog.messages, "gear change direction=up") == 1
    assert sched.gear() == (8, 1.0)


def test_hysteresis_band_holds_gear(caplog):
    sched, loop = _make_loop()
    with caplog.at_level("INFO"):
        for _ in range(5):
            _feed_window(loop, 0.0103)  # 增幅 3%：2% 到 5% 之间为迟滞区
    assert not caplog.messages  # 迟滞区不越阈不打点，档位不变
    assert sched.gear() == (8, 1.0)


def test_hysteresis_resets_streak(caplog):
    sched, loop = _make_loop()
    with caplog.at_level("INFO"):
        _feed_window(loop, 0.020)
        _feed_window(loop, 0.020)
        _feed_window(loop, 0.0103)  # 迟滞窗中断连击
        _feed_window(loop, 0.020)
        _feed_window(loop, 0.020)
    assert _count(caplog.messages, "gear threshold") == 4
    assert _count(caplog.messages, "gear change") == 0
    assert sched.gear() == (8, 1.0)


# ------------------------------------------------- M2 验收：降半与恢复


def test_injection_to_half_then_recovers_full(caplog):
    """注入增幅档位降到满额一半后恢复满额，事件条数对得上（10.4 M2）。"""
    changes: list[tuple[str, int, int, float]] = []
    sched, loop = _make_loop(on_gear_change=lambda *args: changes.append(args))
    with caplog.at_level("INFO"):
        for _ in range(6):
            _feed_window(loop, 0.020)  # 连续 6 窗增幅 100%：第 3、6 窗降档
        assert sched.gear() == (4, 0.5)
        for _ in range(6):
            _feed_window(loop, 0.0101)  # 撤干扰 6 窗：第 9、12 窗升档
    assert sched.gear() == (8, 1.0)
    threshold = [m for m in caplog.messages if "gear threshold" in m]
    change = [m for m in caplog.messages if "gear change" in m]
    assert len(threshold) == 12
    assert len(change) == 4
    assert sum("direction=down" in m for m in change) == 2
    assert sum("direction=up" in m for m in change) == 2
    assert [c[0] for c in changes] == ["down", "down", "up", "up"]
    assert changes[1][1:] == (4, 8, 0.5)  # 满额一半：4 块，满额 8 块
    assert changes[3][1:] == (8, 8, 1.0)  # 恢复满额


def test_floor_gear_stops_downshift(caplog):
    sched, loop = _make_loop()
    with caplog.at_level("INFO"):
        for _ in range(12):
            _feed_window(loop, 0.020)  # 第 3、6、9、12 窗降到最低档
        assert sched.gear() == (1, 0.125)
        _feed_window(loop, 0.020)  # 到底后再越阈：档位不变，change 不增
    assert _count(caplog.messages, "gear change direction=down") == 4
    assert _count(caplog.messages, "gear threshold zone=down") == 13
    assert sched.gear() == (1, 0.125)


def test_no_verdict_before_baseline_established(caplog):
    sched, loop = _make_loop(static_baseline_s=None)
    with caplog.at_level("INFO"):
        _feed_window(loop, 0.010)
        # 纯自估首窗判定基线未建立（increase_pct 为 None）：不动档不打点。
        assert not caplog.messages
        _feed_window(loop, 0.010)
    assert _count(caplog.messages, "gear threshold zone=up") == 1
    assert sched.gear() == (8, 1.0)


# -------------------------------------------------------- stats 挂点


def test_stats_hub_feeds_loop_window(caplog):
    sched, loop = _make_loop()
    values = iter([0.010] * 19 + [0.011])
    hub = StepStatsHub(loop, lambda: next(values, None))
    with caplog.at_level("INFO"):
        for _ in range(19):
            assert hub.collect() == 0.010
        assert not caplog.messages
        assert hub.collect() == 0.011  # 第 20 步凑满窗口，判定一次
    assert _count(caplog.messages, "gear threshold zone=up") == 1
    assert hub.collect() is None  # 序列耗尽：无读数不喂窗口