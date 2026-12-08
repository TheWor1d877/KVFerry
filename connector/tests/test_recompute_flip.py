"""期限提前改判测试（D100、R69）。

注入装置按 10.3：把块期限压到按当前速率估算的完成时刻之下，观察改判与撤读
的先后。时钟与回调全部注入，不 sleep、不连网络；速率样本经 on_block_done
计入窗口，期限经 enqueue 的三元组注入（对应 decision.proto BlockEntry 的
deadline_ms，D56/D68）。
"""

import logging
import math

import pytest

from kvferry_connector.buffer import PinnedPool
from kvferry_connector.config import TransferConfig
from kvferry_connector.flip import RateWindow, estimate_finish_ms
from kvferry_connector.scheduler import ScheduledBlock, Scheduler
from kvferry_connector.state import BlockState, BlockTable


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
    rate_window_ms: int | None = None,
):
    now = clock or FakeClock()
    buffer = PinnedPool(slots * block_bytes, block_bytes)
    table = BlockTable()
    sent: list[ScheduledBlock] = []
    aborts: list = []
    dones: list = []
    kwargs = {} if rate_window_ms is None else {"rate_window_ms": rate_window_ms}
    sched = Scheduler(
        cfg or TransferConfig(),
        table,
        buffer,
        now,
        lambda batch: sent.extend(batch),
        aborts.append,
        dones.append,
        cap,
        **kwargs,
    )
    return sched, table, buffer, sent, aborts, dones, now


def _flip_setup(cfg=None, rate_window_ms=2000):
    """改判标准场景：r0 攒出速率 0.128 B/ms，r1 两块期限 2400，t=1500 改判 b1。

    时间线：t=1000 r1 估算完成时刻 2000 未超期限不改判，b0 出队后在飞；t=1500
    剩余字节 128（在飞 b0 + 未发起 b1），估算 2500 > 2400，改判先于期限发生。
    窗口给 2000ms：时间线跨 1500ms，默认 1000ms 窗口会把首样本裁出窗导致速率
    未知，改判不触发。窗口来源可经 cfg（契约键）或 rate_window_ms（构造注入）
    传入，用于验证配置优先于注入（D100 契约键）。
    """
    sched, table, buffer, sent, aborts, dones, clock = _make(
        cap=1, slots=4, cfg=cfg, rate_window_ms=rate_window_ms
    )
    sched.enqueue("r0", [("c0", 0, 100000), ("c1", 1, 100000)], "nodeA")
    sched.tick()
    sched.on_block_done("c0", 64)
    clock.advance(1000)
    sched.tick()
    sched.on_block_done("c1", 64)
    sched.enqueue("r1", [("b0", 0, 2400), ("b1", 1, 2400)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["c0", "c1", "b0"]
    clock.advance(500)
    sched.tick()
    return sched, table, buffer, sent, aborts, dones, clock


# ------------------------------------------------------------------ 速率估计


def test_rate_window_reconciles_bytes_with_rate():
    window = RateWindow(1000)
    window.record(0, 100)
    window.record(100, 200)
    window.record(300, 100)
    rate = window.rate_bytes_per_ms(300)
    assert rate == pytest.approx(400 / 300)
    # 对账：窗口速率乘时间跨度等于窗口实测完成字节（D100）。
    assert rate * (300 - 0) == pytest.approx(window.observed_bytes())
    assert window.observed_bytes() == 400


def test_rate_window_slides_and_reconciles_after_trim():
    window = RateWindow(1000)
    window.record(0, 100)
    window.record(100, 200)
    window.record(300, 100)
    window.record(1300, 50)
    # t=1300 时最早两个样本出窗，窗口只剩 (300,100) 与 (1300,50)。
    rate = window.rate_bytes_per_ms(1300)
    assert rate == pytest.approx(150 / 1000)
    assert rate * 1000 == pytest.approx(window.observed_bytes())
    assert window.observed_bytes() == 150


def test_rate_window_unknown_when_samples_insufficient():
    window = RateWindow(1000)
    assert window.rate_bytes_per_ms(0) is None
    window.record(0, 64)
    # 单样本没有时间跨度，速率未知。
    assert window.rate_bytes_per_ms(0) is None
    window.record(0, 64)
    # 同刻完成跨度为零，速率未知。
    assert window.rate_bytes_per_ms(0) is None
    zero = RateWindow(1000)
    zero.record(0, 0)
    zero.record(10, 0)
    # 字节合计为零不构成有效速率，避免按零速率误判。
    assert zero.rate_bytes_per_ms(10) is None


def test_estimate_finish_ms_formula():
    assert estimate_finish_ms(1000, 128, 0.064) == 3000
    # 剩余为零没有改判对象。
    assert estimate_finish_ms(1000, 0, 0.064) == 1000
    # 速率非正无法推进，估算必晚于任何有限期限。
    assert estimate_finish_ms(1000, 128, 0.0) == math.inf


# ------------------------------------------------------ 窗口契约键（D100）


def test_rate_window_cfg_overrides_injection():
    cfg = TransferConfig(rate_window_ms=2000)
    sched, table, buffer, sent, aborts, dones, clock = _flip_setup(
        cfg=cfg, rate_window_ms=1000
    )
    # 配置显式给了 rate_window_ms 时以配置为准（D100 契约键）：注入的 1000ms
    # 窗口会把首样本裁出窗导致速率未知、改判不触发，改判触发证明生效窗口是
    # 配置的 2000ms 而非注入值。
    assert clock.now == 1500 < 2400
    assert table.get("r1", "b1").state is BlockState.FAILED
    assert table.get("r1", "b0").state is BlockState.INFLIGHT


def test_rate_window_falls_back_to_module_default():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=1, slots=4)
    # _flip_setup 同款时间线：cfg 未显式给键且构造未注入时生效窗口是模块常量
    # 1000ms，首样本在 t=1500 已出窗，速率未知改判不触发，期限撤读兜底。
    sched.enqueue("r0", [("c0", 0, 100000), ("c1", 1, 100000)], "nodeA")
    sched.tick()
    sched.on_block_done("c0", 64)
    clock.advance(1000)
    sched.tick()
    sched.on_block_done("c1", 64)
    sched.enqueue("r1", [("b0", 0, 2400), ("b1", 1, 2400)], "nodeA")
    sched.tick()
    clock.advance(500)
    sched.tick()
    assert table.get("r1", "b1").state is not BlockState.FAILED
    clock.advance(2400 - clock.now)
    sched.tick()
    assert len(aborts) == 1
    assert aborts[0].request_id == "r1"


# ------------------------------------------------- 未发起块改判与不再入队


def test_unsent_blocks_flip_before_deadline_and_zero_bandwidth():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=1, slots=3)
    # 期限 1200：b2 按当前速率估算完成时刻为 1000 + ceil(64/0.128) = 1500，
    # 期限压到估算之下触发提前改判（10.3 注入装置口径）。
    sched.enqueue("r", [("b0", 0, 1200), ("b1", 1, 1200), ("b2", 2, 1200)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["b0"]
    sched.on_block_done("b0", 64)
    clock.advance(1000)
    sched.tick()
    assert [b.block_id for b in sent] == ["b0", "b1"]
    sched.on_block_done("b1", 64)
    sched.tick()
    # 改判先于撤读：时钟 1000 < 期限 1200，b2 已改判重算。
    assert clock.now < 1200
    assert table.get("r", "b2").state is BlockState.FAILED
    # 未发起块零带宽消耗：从未出队、从未占用槽。
    assert [b.block_id for b in sent] == ["b0", "b1"]
    # 全部块终态：按既有口径产请求级事件，撤读不触发。
    assert len(dones) == 1
    assert dones[0].completed_block_ids == frozenset({"b0", "b1"})
    assert dones[0].failed_block_ids == frozenset({"b2"})
    assert aborts == []
    # 改判块不再入队：期限到期后撤读不再触发，额度与槽全额空闲。
    clock.advance(1200 - clock.now)
    sched.tick()
    assert aborts == []
    assert len(dones) == 1
    assert buffer.available() == 3
    clock.advance(1000)
    sched.tick()
    assert [b.block_id for b in sent] == ["b0", "b1"]


# ------------------------------------------------------------ 在飞不撤（R69）


def test_flip_keeps_inflight_block_and_accepts_receipt():
    sched, table, buffer, sent, aborts, dones, clock = _flip_setup()
    # 改判只动未发起块：b1 改重算，在飞 b0 照常等待（R69）。
    assert table.get("r1", "b1").state is BlockState.FAILED
    assert table.get("r1", "b0").state is BlockState.INFLIGHT
    assert "b1" not in [b.block_id for b in sent]
    assert clock.now == 1500 < 2400
    # 改判不改请求级状态：请求仍取回中，在飞块回执照常接受。
    sched.on_block_done("b0", 64)
    assert table.get("r1", "b0").state is BlockState.ASSEMBLED
    # r0 完成时已产一条事件，r1 的事件按请求区分。
    flip_dones = [d for d in dones if d.request_id == "r1"]
    assert len(flip_dones) == 1
    assert flip_dones[0].completed_block_ids == frozenset({"b0"})
    assert flip_dones[0].failed_block_ids == frozenset({"b1"})
    assert flip_dones[0].prefix_depth == 1
    assert aborts == []


# ------------------------------------------------- 撤读兜底与迟到回执丢弃


def test_deadline_abort_fallback_after_flip_and_late_receipt_dropped():
    sched, table, buffer, sent, aborts, dones, clock = _flip_setup()
    # b0 完成回执不来：期限到期撤读兜底，口径与既有一致（D59/D61）。
    clock.advance(2400 - clock.now)
    sched.tick()
    assert len(aborts) == 1
    assert aborts[0].request_id == "r1"
    assert aborts[0].completed_block_ids == frozenset()
    assert aborts[0].prefix_depth == 0
    assert aborts[0].transferred_bytes == 0
    flip_dones = [d for d in dones if d.request_id == "r1"]
    assert len(flip_dones) == 1
    assert flip_dones[0].completed_block_ids == frozenset()
    # 在飞块与改判块并入失败集合，口径与 8.x 撤读一致。
    assert flip_dones[0].failed_block_ids == frozenset({"b0", "b1"})
    assert table.get("r1", "b0").state is BlockState.FAILED
    assert table.get("r1", "b1").state is BlockState.FAILED
    # 撤读后迟到回执按请求状态丢弃：不改状态、不计字节、不产事件。
    sched.on_block_done("b0", 64)
    assert table.get("r1", "b0").state is BlockState.FAILED
    assert table.get("r1", "b0").transferred_bytes == 0
    assert [d for d in dones if d.request_id == "r1"] == flip_dones
    assert len(aborts) == 1


# ------------------------------------------------------------------ 打点


def test_flip_logs_single_warn_with_flip_fields(caplog):
    caplog.set_level(logging.WARNING, logger="kvferry_connector.scheduler")
    sched, table, buffer, sent, aborts, dones, clock = _flip_setup()
    records = [r for r in caplog.records if "flip-ahead" in r.getMessage()]
    # 每次改判一条 warn 日志，字段即日志行自身字段。
    expected = 1500 + math.ceil(128 / 0.128)
    assert len(records) == 1
    assert records[0].levelno == logging.WARNING
    msg = records[0].getMessage()
    assert "request_id=r1" in msg
    assert "flipped=1" in msg
    assert "remaining=1" in msg
    assert f"est_finish_ms={expected}" in msg
    assert "deadline_ms=2400" in msg
    # 改判幂等：重复 tick 不重复改判、不重复打点。
    sched.tick()
    records = [r for r in caplog.records if "flip-ahead" in r.getMessage()]
    assert len(records) == 1


# ------------------------------------------------------------- 速率未知兜底


def test_no_rate_estimate_keeps_deadline_abort_fallback():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue("r", [("b0", 0, 500), ("b1", 1, 500)], "nodeA")
    sched.tick()
    # 无速率样本时改判不判定，块照常出队。
    assert table.get("r", "b0").state is BlockState.INFLIGHT
    assert table.get("r", "b1").state is BlockState.INFLIGHT
    assert aborts == []
    # 期限到期撤读兜底：改判缺失不影响兜底口径。
    clock.advance(500)
    sched.tick()
    assert len(aborts) == 1
    assert dones[0].failed_block_ids == frozenset({"b0", "b1"})
