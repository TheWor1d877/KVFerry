"""时间戳与占比测试（M5，D101、D102、R71）。

时钟注入、步时间序列按用例给值（10.3 注入装置口径），覆盖三时刻取点、
窗口与占比计算、轮级窗口时长加权聚合与串行占比为零（D101、D102），
另验重叠执行开关不进 connector 配置键（D102、M5 无新键）。
"""

import dataclasses

import pytest

from kvferry_connector.config import TransferConfig
from kvferry_connector.metrics import (
    MODE_OVERLAP,
    MODE_SERIAL,
    STAGING_PAGEABLE,
    STAGING_PINNED,
    OverlapMetrics,
    RequestTimestamps,
    overlap_ms_in_window,
    request_overlap_ratio,
    round_aggregate,
    round_aggregate_rows,
    step_spans_from_reports,
)


class FakeClock:
    """可手动推进的单调时钟，返回毫秒。"""

    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


# ---- 三时刻取点：请求到达、取回发起、装配完成放行（D101、R71） ----


def test_three_timestamps_recorded():
    # 三时刻各取各的注入时刻，窗口取发起至放行（D101）。
    clock = FakeClock(1000)
    metrics = OverlapMetrics(mode=MODE_OVERLAP, clock=clock)
    clock.advance(5)
    metrics.record_arrival("req-1")
    clock.advance(10)
    metrics.record_fetch_start("req-1")
    clock.advance(120)
    metrics.record_release("req-1")
    stamps = metrics.finalize("req-1")
    assert stamps.arrived_ms == 1005
    assert stamps.fetch_start_ms == 1015
    assert stamps.released_ms == 1135
    assert stamps.window_ms == 120
    assert stamps.mode == MODE_OVERLAP
    assert stamps.staging == STAGING_PINNED


def test_finalize_requires_all_three():
    # 三时刻缺任一不落快照（D101 每请求三时刻），放行前不产出半截行。
    clock = FakeClock()
    metrics = OverlapMetrics(clock=clock)
    metrics.record_arrival("req-1")
    metrics.record_fetch_start("req-1")
    with pytest.raises(KeyError):
        metrics.finalize("req-1")
    assert metrics.rows() == []
    metrics.record_release("req-1")
    assert len(metrics.rows()) == 1


def test_rows_fields_complete():
    # 落盘行字段齐（D101 逐请求落盘 + D102 staging 分报字段）。
    clock = FakeClock()
    metrics = OverlapMetrics(mode=MODE_SERIAL, clock=clock)
    metrics.record_arrival("req-1", now_ms=1)
    metrics.record_fetch_start("req-1", now_ms=2)
    metrics.record_release("req-1", now_ms=12, staging=STAGING_PAGEABLE)
    row = metrics.rows()[0]
    assert row["request_id"] == "req-1"
    assert row["mode"] == MODE_SERIAL
    assert row["staging"] == STAGING_PAGEABLE
    assert row["arrived_ms"] == 1
    assert row["fetch_start_ms"] == 2
    assert row["released_ms"] == 12
    assert row["window_ms"] == 10


def test_record_release_rejects_unknown_staging():
    metrics = OverlapMetrics()
    with pytest.raises(ValueError):
        metrics.record_release("req-1", now_ms=1, staging="swap")


def test_invalid_mode_rejected():
    with pytest.raises(ValueError):
        OverlapMetrics(mode="turbo")


def test_request_timestamps_window_never_negative():
    # 放行早于发起的异常行窗口钳零，窗口两端同源时钟直接相减（R71）。
    stamps = RequestTimestamps(
        request_id="r",
        mode=MODE_OVERLAP,
        arrived_ms=0,
        fetch_start_ms=100,
        released_ms=50,
    )
    assert stamps.window_ms == 0


# ---- 窗口与占比计算：窗口切分求和（D101、10.1） ----


def test_step_spans_from_reports():
    # (时刻, 步长) → [时刻-步长, 时刻) 半开区间；步长非正的样本跳过（D88）。
    spans = step_spans_from_reports([(140, 60), (220, 80), (0, 0)])
    assert spans == [(80, 140), (140, 220)]


def test_overlap_ms_in_window_intersects():
    # 窗口 [100, 300)：步区间 [80,140) 交 40，[140,220) 交 80，[280,360) 交 20，
    # 越窗部分不计（切分求和口径，D101）。
    spans = [(80, 140), (140, 220), (280, 360)]
    assert overlap_ms_in_window(100, 300, spans) == 140


def test_overlap_ms_in_window_empty_and_zero_window():
    assert overlap_ms_in_window(100, 100, [(0, 500)]) == 0
    assert overlap_ms_in_window(200, 100, [(0, 500)]) == 0
    assert overlap_ms_in_window(100, 300, []) == 0


def test_request_overlap_ratio():
    spans = [(80, 140), (140, 220), (280, 360)]
    row = {
        "request_id": "req-1",
        "mode": MODE_OVERLAP,
        "fetch_start_ms": 100,
        "released_ms": 300,
    }
    # 分子 140、窗口 200，占比 0.7（D101）。
    assert request_overlap_ratio(row, spans) == pytest.approx(0.7)


def test_request_overlap_ratio_zero_window():
    row = {"mode": MODE_OVERLAP, "fetch_start_ms": 300, "released_ms": 300}
    assert request_overlap_ratio(row, [(0, 500)]) == 0.0


def test_serial_ratio_is_zero_even_with_steps():
    # 串行口径（D102）：窗口内没有计算步，脏步数据落进窗口也不计，占比恒零。
    row = {
        "request_id": "req-1",
        "mode": MODE_SERIAL,
        "fetch_start_ms": 100,
        "released_ms": 300,
        "staging": STAGING_PINNED,
    }
    assert request_overlap_ratio(row, [(0, 500)]) == 0.0


def test_ratio_defaults_mode_to_overlap():
    # 缺 mode 字段的行按重叠口径计（引擎侧落盘行必带 mode，读回侧容错）。
    row = {"fetch_start_ms": 100, "released_ms": 300}
    assert request_overlap_ratio(row, [(100, 200)]) == pytest.approx(0.5)


# ---- 轮级聚合：按窗口时长加权（D101） ----


def test_round_aggregate_weighted_not_mean():
    # 请求 A：窗口 100、重叠 50；请求 B：窗口 300、重叠 60。
    # 加权轮值 = 110/400 = 0.275，不是占比均值 (0.5+0.2)/2 = 0.35（D101）。
    value = round_aggregate([(50, 100), (60, 300)])
    assert value == pytest.approx(0.275)


def test_round_aggregate_empty_or_zero_window_returns_none():
    assert round_aggregate([]) is None
    assert round_aggregate([(0, 0)]) is None


def test_round_aggregate_rows_filters_staging():
    # pinned 主口径与 pageable 降级口径分开聚合（D102 分报）。
    rows = [
        {"staging": STAGING_PINNED, "overlap_ms": 50, "window_ms": 100},
        {"staging": STAGING_PAGEABLE, "overlap_ms": 30, "window_ms": 300},
    ]
    assert round_aggregate_rows(rows, staging=STAGING_PINNED) == pytest.approx(0.5)
    assert round_aggregate_rows(rows, staging=STAGING_PAGEABLE) == pytest.approx(0.1)


def test_round_aggregate_rows_filters_mode():
    rows = [
        {"mode": MODE_OVERLAP, "overlap_ms": 50, "window_ms": 100},
        {"mode": MODE_SERIAL, "overlap_ms": 0, "window_ms": 100},
    ]
    assert round_aggregate_rows(rows, mode=MODE_OVERLAP) == pytest.approx(0.5)
    assert round_aggregate_rows(rows, mode=MODE_SERIAL) == 0.0


def test_round_aggregate_rows_skips_unannotated():
    # 未标注占比的三时刻原始行（无 overlap_ms）不进轮值。
    rows = [
        {"staging": STAGING_PINNED, "window_ms": 100},
        {"staging": STAGING_PINNED, "overlap_ms": 25, "window_ms": 100},
    ]
    assert round_aggregate_rows(rows) == pytest.approx(0.25)


def test_serial_round_aggregates_to_zero():
    # 串行轮（D102 对照点）：逐请求占比零，加权轮值零。
    rows = [
        {
            "request_id": f"req-{i}",
            "mode": MODE_SERIAL,
            "overlap_ms": 0,
            "window_ms": 100 + i,
        }
        for i in range(3)
    ]
    assert round_aggregate_rows(rows) == 0.0


# ---- D102：重叠执行开关不进 connector 配置键 ----


def test_connector_config_has_no_overlap_switch():
    # 开关承载在 bench 组配置（D102），connector 传输配置无重叠键（M5 无新键）。
    names = {field.name for field in dataclasses.fields(TransferConfig)}
    assert not any("overlap" in name for name in names)