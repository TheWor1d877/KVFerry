"""端到端干扰回路集成测试（控制律、上报、改判、度量串联，D96~D101）。

取回组件真实组装（10.3 注入装置口径）：基线、控制律与 stats 聚合点、
提前改判（tick 出队阶段内置）、三时刻度量、档位上报（进程内桩
替换网络）共用一套注入装置——可控步时间源（步时间序列按用例给值）、注入
时钟（手动推进）、桩 rpc（InProcessGearSink）。只桩网络与步时间源，其余
走真实组件，完整跑一轮从注入增幅到撤除恢复。

主链路串联（10.1 主链路）：步时间经 StepStatsHub 进观测窗口 → ControlLoop
三区判定调档 → 变化即报经 on_gear_change 入队 → 下发泵经桩下发（D99）；
降档额度约束后续出队（D96）；提前改判在 tick 出队阶段先于到期撤读
（D100、R69）；三时刻与重叠占比按 D101 落行。

口径备注：变化即报与心跳的满额块数读数沿用 ControlLoop 回调与
round(gear/frac) 换算（定稿口径），档位块数经 scheduler.set_gear_frac
收口（D96、R67）；基线自估的在飞读数按 0 注入（10.3 装置口径：主链路
断言依赖的是冻结与增幅判定，不依赖自估融合细节）。
"""

from collections import deque
from types import SimpleNamespace

import pytest

from kvferry_connector.baseline import StepTimeBaseline
from kvferry_connector.buffer import PinnedPool
from kvferry_connector.config import TransferConfig
from kvferry_connector.conn import StepStatsHub
from kvferry_connector.control import ControlLoop
from kvferry_connector.gear_reporter import GearReporter, InProcessGearSink
from kvferry_connector.metrics import (
    MODE_OVERLAP,
    OverlapMetrics,
    overlap_ms_in_window,
    request_overlap_ratio,
    round_aggregate,
    step_spans_from_reports,
)
from kvferry_connector.scheduler import (
    AbortEvent,
    RequestDoneEvent,
    ScheduledBlock,
    Scheduler,
)
from kvferry_connector.state import BlockState, BlockTable


class FakeClock:
    """可手动推进的单调时钟（毫秒），调度器、回路与上报共用同一时钟源。"""

    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


def _assemble(
    *,
    cap: int = 8,
    slots: int = 8,
    block_bytes: int = 64,
    heartbeat_ms: int = 1000,
    rate_window_ms: int = 1000,
    static_baseline_s: float | None = 0.010,
):
    """端到端组装（10.1 主链路）：真实组件加三处注入（10.3 装置口径）。

    返回 SimpleNamespace：sched、table、hub、reporter、sink、clock、metrics、
    sent、aborts、dones、steps、values、drive。steps 记录逐步
    (时刻毫秒, 步长毫秒) 供 D101 占比对账；values 是可控步时间源（秒），
    drive 按步数取值喂窗口并推进时钟。档位上报经 ControlLoop 的
    on_gear_change 参数注册进 reporter（接线点，回调注册不改判定）。
    """
    clock = FakeClock(1000)
    cfg = TransferConfig()
    buffer = PinnedPool(slots * block_bytes, block_bytes)
    table = BlockTable()
    sent: list[ScheduledBlock] = []
    aborts: list[AbortEvent] = []
    dones: list[RequestDoneEvent] = []
    metrics = OverlapMetrics(mode=MODE_OVERLAP, clock=clock)

    def send(batch) -> None:
        # 发送回调按批交付（R116）：逐块记账并保留首批取回发起取点。
        for block in batch:
            sent.append(block)
            # 取回发起取点（R71）：该请求首批块出队时刻（D101 接线口径）。
            if block.block_seq == 0:
                metrics.record_fetch_start(block.request_id)

    def on_done(event: RequestDoneEvent) -> None:
        dones.append(event)
        # 装配完成放行取点（R71）：请求级终态时刻（D101 接线口径）。
        metrics.record_release(event.request_id)

    def on_abort(event: AbortEvent) -> None:
        aborts.append(event)

    sched = Scheduler(
        cfg,
        table,
        buffer,
        clock,
        send,
        on_abort,
        on_done,
        cap,
        rate_window_ms=rate_window_ms,
    )
    baseline = StepTimeBaseline(static_baseline_s, recover_pct=cfg.decode_recover_pct)
    sink = InProcessGearSink()

    def gear_reader() -> tuple[int, int]:
        blocks, frac = sched.gear()
        return blocks, round(blocks / frac)

    reporter = GearReporter(
        sink,
        replica_id="replica-0",
        gear_reader=gear_reader,
        heartbeat_ms=heartbeat_ms,
        clock=clock,
    )
    loop = ControlLoop(
        sched,
        baseline,
        cfg,
        inflight_provider=lambda: 0,  # 10.3 装置口径：主链路断言不依赖自估细节
        on_gear_change=reporter.on_gear_change,
    )
    values: deque[float] = deque()
    hub = StepStatsHub(loop, lambda: values.popleft() if values else None)
    steps: list[tuple[int, int]] = []

    def drive(step_count: int, *, advance_ms: int = 20) -> None:
        """推进 step_count 步：可控步时间源取值喂窗口，时钟按步长推进。

        步长与推进间隔同值，步区间 [时刻-步长, 时刻) 相接不重叠（D101
        分子口径：计算步推进互斥，区间无重叠才可直接切分求和）。
        """
        for _ in range(step_count):
            value = hub.collect()
            if value is not None:
                steps.append((clock.now, round(value * 1000)))
            clock.advance(advance_ms)

    return SimpleNamespace(
        sched=sched,
        table=table,
        hub=hub,
        reporter=reporter,
        sink=sink,
        clock=clock,
        metrics=metrics,
        sent=sent,
        aborts=aborts,
        dones=dones,
        steps=steps,
        values=values,
        drive=drive,
    )


# ------------------------- 主链路：注入增幅、降档与上报、撤除恢复（D96~D99）


def test_full_loop_injection_downshift_report_recovery():
    h = _assemble(cap=8, slots=8, heartbeat_ms=1000)
    # 干扰 60 步（3 窗，增幅 100% 越降档阈）：第 3 窗降档 0.75，变化即报
    # 一条（D97 连击、D99 变化即报）。
    h.values.extend([0.020] * 120)
    h.drive(60)
    assert h.sched.gear() == (6, 0.75)
    h.reporter.run_pending()
    changed = h.sink.changed_messages()
    assert len(changed) == 1
    assert (changed[0].gear_blocks, changed[0].full_blocks) == (6, 8)
    assert changed[0].changed is True
    assert changed[0].ts_ms == 2180  # 第 3 窗末步判定时刻（调档后立即一条）

    # 档位生效（D96）：r0 入队 8 块，额度 6 只放 6 块（槽 8 空闲不受限）。
    h.sched.enqueue("r0", [(f"a{i}", i, 1_000_000) for i in range(8)], "nodeA")
    h.sched.tick()
    assert [b.block_id for b in h.sent] == [f"a{i}" for i in range(6)]

    # 继续干扰 60 步：降档 0.5，变化即报第二条。
    h.drive(60)
    h.reporter.run_pending()
    assert h.sched.gear() == (4, 0.5)
    assert len(h.sink.changed_messages()) == 2

    # r0 完成 6 块释放额度，剩余 2 块在新额度（4）下补出队：档位只约束
    # 后续出队（D96）。
    for i in range(6):
        h.clock.advance(50)
        h.sched.on_block_done(f"a{i}", 64)
    h.sched.tick()
    assert [b.block_id for b in h.sent[6:]] == ["a6", "a7"]

    # 心跳（D99 周期）：距上次上报到点补一条，档位读数取当前档位。
    assert len(h.sink.heartbeats()) == 0
    h.clock.advance(1000)
    h.reporter.run_pending()
    beats = h.sink.heartbeats()
    assert len(beats) == 1
    assert (beats[0].gear_blocks, beats[0].full_blocks) == (4, 8)
    assert beats[0].changed is False
    assert beats[0].ts_ms == 4700

    # 干扰撤除（回落 1% < 2% 恢复区）6 窗：升档两档恢复满额，各报一条。
    h.values.extend([0.0101] * 120)
    h.drive(120)
    h.reporter.run_pending()
    assert h.sched.gear() == (8, 1.0)
    changed = h.sink.changed_messages()
    assert [(m.gear_blocks, m.full_blocks) for m in changed] == [
        (6, 8),
        (4, 8),
        (6, 8),
        (8, 8),
    ]

    # r0 收尾：done 事件齐、撤读零触发；上报条数总账（10.4 桩版）：
    # 变化即报 4 条 + 心跳 1 条。
    for i in (6, 7):
        h.clock.advance(50)
        h.sched.on_block_done(f"a{i}", 64)
    assert len(h.dones) == 1
    assert h.dones[0].completed_block_ids == frozenset(f"a{i}" for i in range(8))
    assert h.aborts == []
    assert len(h.sink.messages) == 5
    assert len(h.sink.changed_messages()) == 4
    assert len(h.sink.heartbeats()) == 1


# ------------------- 降档后提前改判先于撤读（D100、R69、D96 串联）


def test_flip_ahead_precedes_abort_with_gear_report():
    h = _assemble(cap=2, slots=4, rate_window_ms=2000)
    # r0 攒速率：c0、c1 分两刻完成，窗口速率 128 B / 1000 ms = 0.128 B/ms。
    h.sched.enqueue("r0", [("c0", 0, 1_000_000), ("c1", 1, 1_000_000)], "nodeA")
    h.sched.tick()
    h.sched.on_block_done("c0", 64)  # t=1000
    h.clock.advance(1000)
    h.sched.on_block_done("c1", 64)  # t=2000，速率样本凑齐

    # 干扰 60 步（3 窗）：降档 0.75 → 额度 floor(2*0.75)=1（D96 进额度），
    # 变化即报一条。
    h.values.extend([0.020] * 60)
    h.drive(60, advance_ms=10)
    assert h.sched.gear() == (1, 0.75)
    h.reporter.run_pending()
    assert len(h.sink.changed_messages()) == 1

    # r1 期限 3700：入队时（t=2600）剩余 128 B 估算完成 3600 不超期限，
    # 不改判；额度 1 只放 b0 出队。
    h.sched.enqueue("r1", [("b0", 0, 3700), ("b1", 1, 3700)], "nodeA")
    h.sched.tick()
    assert [b.block_id for b in h.sent] == ["c0", "c1", "b0"]

    # t=3000：首样本 c0@1000 距今 2000 恰在速率窗内（trim 按 > 裁剪），
    # 剩余 128 B 估算完成 4000 > 3700，提前改判 b1（D100），改判先于到期
    # 撤读发生。
    h.clock.advance(400)
    h.sched.tick()
    assert h.clock.now < 3700
    assert h.aborts == []
    assert h.table.get("r1", "b1").state is BlockState.FAILED  # 未发起改判重算
    assert h.table.get("r1", "b0").state is BlockState.INFLIGHT  # 在飞不撤（R69）
    assert "b1" not in [b.block_id for b in h.sent]  # 改判块零带宽消耗

    # 改判期间心跳照常（D99 周期，t=3600 距变化即报 2590 已到 1000ms），
    # 档位读数取降档后当前值。
    h.clock.advance(600)
    h.reporter.run_pending()
    beats = h.sink.heartbeats()
    assert len(beats) == 1
    assert beats[0].changed is False
    assert beats[0].gear_blocks == 1

    # 期限到期撤读兜底（D100）：在飞 b0 并入失败集合，口径与既有一致；
    # 撤读后迟到回执按请求状态丢弃。
    h.clock.advance(200)  # t=3800 > 3700
    h.sched.tick()
    assert len(h.aborts) == 1
    assert h.aborts[0].request_id == "r1"
    assert h.aborts[0].completed_block_ids == frozenset()
    assert h.dones[-1].failed_block_ids == frozenset({"b0", "b1"})
    h.sched.on_block_done("b0", 64)
    assert h.table.get("r1", "b0").state is BlockState.FAILED


# --------------------- 三时刻与重叠占比进端到端（D101、R71，D99 上报共存）


def test_overlap_metrics_and_gear_report_in_full_loop():
    h = _assemble(cap=8, slots=8)
    h.metrics.record_arrival("r0")  # 请求到达取点（R71：引擎请求入口时刻）
    h.sched.enqueue("r0", [(f"a{i}", i, 1_000_000) for i in range(8)], "nodeA")
    h.sched.tick()  # t=1000 首批块出队：fetch_start 取点（send 回调接线）

    # 干扰 20 步（1 窗越阈，连击不足 3 不调档）：步长与推进间隔同为 20ms。
    h.values.extend([0.020] * 20)
    h.drive(20)

    # r0 八块完成（每块 10ms），终态放行即 release 取点（on_done 接线）。
    for i in range(8):
        h.clock.advance(10)
        h.sched.on_block_done(f"a{i}", 64)

    row = h.metrics.rows()[0]
    assert row["request_id"] == "r0"
    assert row["mode"] == MODE_OVERLAP
    assert row["arrived_ms"] == 1000
    assert row["fetch_start_ms"] == 1000
    assert row["released_ms"] == 1480
    assert row["window_ms"] == 480

    # 重叠占比（D101）：窗口切分求和，首步区间 [980, 1000) 在窗外不计，
    # 窗口内 19 步 × 20ms = 380ms。
    spans = step_spans_from_reports(h.steps)
    overlap = overlap_ms_in_window(1000, 1480, spans)
    assert overlap == 380
    ratio = request_overlap_ratio(row, spans)
    assert ratio == pytest.approx(380 / 480)
    assert round_aggregate([(overlap, row["window_ms"])]) == pytest.approx(
        380 / 480
    )

    # 无调档（连击不足）无心跳（周期未到且从未上报）：上报静默（D99）。
    assert h.sink.count == 0