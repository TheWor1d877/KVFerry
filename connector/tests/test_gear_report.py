"""档位上报测试（D99、R70）。

注入装置按 10.3：档位上报的 rpc 用进程内桩替换网络（InProcessGearSink），
时钟注入手动推进，不 sleep、不连网络；上报线程独立用例用真实线程与阻塞桩，
等待全部有界。决策侧接收落记录（10.4 第 2 条）归 decision 并行线，本
文件只验 connector 侧上报端；桩收到的变化即报条数与档位变化条数一致是
10.4 验收判据的桩版。
"""

import threading
import time
from collections.abc import Callable

import pytest

from kvferry_connector import decision_pb2
from kvferry_connector.baseline import StepTimeBaseline
from kvferry_connector.buffer import PinnedPool
from kvferry_connector.config import TransferConfig
from kvferry_connector.control import ControlLoop
from kvferry_connector.gear_reporter import (
    GearReporter,
    GearReportMessage,
    GrpcGearReportTransport,
    InProcessGearSink,
    serialize_report,
)
from kvferry_connector.scheduler import Scheduler
from kvferry_connector.state import BlockTable


class FakeClock:
    """可手动推进的单调时钟，返回毫秒。"""

    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


def _make_reporter(
    heartbeat_ms: int = 1000,
    clock: FakeClock | None = None,
    gear_reader: Callable[[], tuple[int, int]] | None = None,
    sink: InProcessGearSink | None = None,
) -> tuple[GearReporter, InProcessGearSink, FakeClock]:
    clock = clock or FakeClock(1000)
    sink = sink or InProcessGearSink()
    reporter = GearReporter(
        sink,
        replica_id="replica-0",
        gear_reader=gear_reader or (lambda: (6, 8)),
        heartbeat_ms=heartbeat_ms,
        clock=clock,
    )
    return reporter, sink, clock


def _make_loop_with_reporter(
    sink: InProcessGearSink, clock: FakeClock
) -> tuple[Scheduler, ControlLoop, GearReporter, list[tuple]]:
    """ControlLoop 与 GearReporter 按组装点接线（on_gear_change 注册）。"""
    cap = 8
    buffer = PinnedPool(cap * 64, 64)
    table = BlockTable()
    sched = Scheduler(
        TransferConfig(),
        table,
        buffer,
        lambda: 0,
        lambda block: None,
        lambda event: None,
        lambda event: None,
        cap,
    )
    baseline = StepTimeBaseline(0.010, recover_pct=2.0)
    reporter = GearReporter(
        sink,
        replica_id="replica-0",
        gear_reader=lambda: (6, 8),
        heartbeat_ms=1000,
        clock=clock,
    )
    changes: list[tuple] = []

    def on_change(action, gear_blocks, full_blocks, frac):
        changes.append((action, gear_blocks, full_blocks, frac))
        reporter.on_gear_change(action, gear_blocks, full_blocks, frac)

    loop = ControlLoop(sched, baseline, TransferConfig(), on_gear_change=on_change)
    return sched, loop, reporter, changes


def _feed_window(
    loop: ControlLoop, reporter: GearReporter, step_time_s: float, steps: int = 20
) -> None:
    """喂一窗步时间并下发泵一轮（变化即报经桩送达）。"""
    for _ in range(steps):
        loop.record_step(step_time_s)
    reporter.run_pending()


# ------------------------------------------------------- 启动即报（D99）


def test_emit_initial_reports_gear_once():
    """启动即报一条当前档位建立基准（D99）：changed 取假值，不受心跳周期约束。"""
    reporter, sink, clock = _make_reporter()

    reporter.emit_initial()
    assert sink.count == 0
    assert reporter.run_pending() == 1

    message = sink.messages[0]
    assert message.replica_id == "replica-0"
    assert message.gear_blocks == 6
    assert message.full_blocks == 8
    assert message.changed is False
    assert message.ts_ms == 1000

    # 幂等：重复调用不追加消息，泵也不再下发。
    reporter.emit_initial()
    assert reporter.run_pending() == 0
    assert sink.count == 1


def test_initial_report_establishes_heartbeat_baseline():
    """启动即报建立心跳基准：距上次上报超过周期时按当前档位补心跳（D99）。"""
    reporter, sink, clock = _make_reporter()
    reporter.emit_initial()
    reporter.run_pending()

    clock.advance(1000)
    assert reporter.run_pending() == 1

    heartbeats = sink.heartbeats()
    assert len(heartbeats) == 2
    assert heartbeats[1].gear_blocks == 6


# ------------------------------------------------------- 变化即报（D99）


def test_change_report_enqueued_without_network_wait():
    reporter, sink, clock = _make_reporter()
    # 调档路径只入队：桩未收到即返回，下发由泵单点执行（调档路径不等
    # 网络返回）。
    reporter.on_gear_change("down", 6, 8, 0.75)
    assert sink.count == 0
    reporter.run_pending()
    assert sink.count == 1
    message = sink.messages[0]
    assert message.replica_id == "replica-0"
    assert message.gear_blocks == 6
    assert message.full_blocks == 8
    assert message.changed is True
    assert message.ts_ms == 1000


def test_stub_changed_count_matches_gear_changes():
    """桩收到的变化即报条数与 ControlLoop 调档条数一致（10.4 桩版）。"""
    sink = InProcessGearSink()
    clock = FakeClock(1000)
    sched, loop, reporter, changes = _make_loop_with_reporter(sink, clock)
    for _ in range(6):
        _feed_window(loop, reporter, 0.020)  # 第 3、6 窗降档
    for _ in range(6):
        _feed_window(loop, reporter, 0.0101)  # 第 9、12 窗升档
    assert [c[0] for c in changes] == ["down", "down", "up", "up"]
    changed = sink.changed_messages()
    assert len(changed) == len(changes) == 4
    assert [m.gear_blocks for m in changed] == [6, 4, 6, 8]
    assert [m.full_blocks for m in changed] == [8, 8, 8, 8]
    assert all(m.changed for m in changed)
    assert sched.gear() == (8, 1.0)


# ------------------------------------------------------- 心跳（D99 周期）


def test_heartbeat_period_boundaries():
    reporter, sink, clock = _make_reporter()
    reporter.on_gear_change("down", 6, 8, 0.75)
    reporter.run_pending()  # t=1000 变化即报建立基准
    assert sink.count == 1
    clock.advance(999)
    reporter.run_pending()
    assert sink.count == 1  # 距上次上报 999 < 1000：不补心跳
    clock.advance(1)
    reporter.run_pending()
    assert sink.count == 2  # 到期补一条
    # 心跳重置基准：再过 999 不发，到 1000 再发。
    clock.advance(999)
    reporter.run_pending()
    assert sink.count == 2
    clock.advance(1)
    reporter.run_pending()
    assert sink.count == 3
    assert len(sink.heartbeats()) == 2


def test_heartbeat_message_five_fields():
    reporter, sink, clock = _make_reporter(gear_reader=lambda: (4, 8))
    reporter.on_gear_change("down", 6, 8, 0.75)
    reporter.run_pending()  # t=1000
    clock.advance(1000)
    reporter.run_pending()
    beats = sink.heartbeats()
    assert len(beats) == 1
    beat = beats[0]
    assert beat.replica_id == "replica-0"  # D99 五字段：副本标识
    assert beat.gear_blocks == 4  # 心跳取当前档位读数（gear_reader）
    assert beat.full_blocks == 8  # D99 五字段：满额块数
    assert beat.changed is False  # D99 五字段：变更触发标记
    assert beat.ts_ms == 2000  # D99 五字段：上报时刻（注入时钟）


def test_no_heartbeat_before_first_report():
    reporter, sink, clock = _make_reporter()
    clock.advance(5000)
    reporter.run_pending()
    # 无上次上报不判超期：首条消息由第一次变化即报建立基准（「距上次上报
    # 超过心跳间隔」须有上次上报参与判定）。
    assert sink.count == 0


def test_heartbeat_debug_log_fields(caplog):
    reporter, sink, clock = _make_reporter(gear_reader=lambda: (6, 8))
    reporter.on_gear_change("down", 6, 8, 0.75)
    reporter.run_pending()  # t=1000 变化即报（上次变化时刻 1000）
    clock.advance(1000)
    with caplog.at_level("DEBUG", logger="kvferry_connector.gear_reporter"):
        reporter.run_pending()
    records = [r for r in caplog.records if "changed=False" in r.getMessage()]
    assert len(records) == 1
    message = records[0].getMessage()
    # 心跳行打点字段：档位块数、距上次变化时长。
    assert "gear_blocks=6" in message
    assert "full_blocks=8" in message
    assert "since_change_ms=1000" in message


# --------------------------------------------- 失败不重试与心跳补发


def test_failure_dropped_and_next_heartbeat_covers(caplog):
    sink = InProcessGearSink()
    sink.fail_next = 1
    reporter, _, clock = _make_reporter(sink=sink)
    with caplog.at_level("WARNING", logger="kvferry_connector.gear_reporter"):
        reporter.on_gear_change("down", 6, 8, 0.75)
        reporter.run_pending()
    assert sink.count == 0  # 失败丢弃，不重试排队
    assert any("kvferry gear report failed" in m for m in caplog.messages)
    clock.advance(1000)
    reporter.run_pending()
    beats = sink.heartbeats()
    assert len(beats) == 1  # 下一条心跳自然补上
    assert beats[0].gear_blocks == 6


# --------------------------------------------- 上报线程独立


def test_report_thread_does_not_block_gear_path():
    sink = InProcessGearSink()
    gate = threading.Event()
    sink.gate = gate  # 桩 send 阻塞：模拟网络不返回
    reporter = GearReporter(
        sink,
        replica_id="replica-0",
        gear_reader=lambda: (6, 8),
        heartbeat_ms=1000,
    )
    reporter.start()
    try:
        t0 = time.monotonic()
        reporter.on_gear_change("down", 6, 8, 0.75)
        elapsed = time.monotonic() - t0
        # 桩阻塞中：调档路径不等网络返回。
        assert elapsed < 0.5
        gate.set()
        deadline = time.monotonic() + 5.0
        while sink.count < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        # 网络恢复后由上报线程送达：启动即报先出队，变化即报随后（D99）。
        assert sink.count == 2
        assert sink.messages[0].changed is False
        assert sink.messages[1].changed is True
    finally:
        reporter.stop()


def test_heartbeat_ms_must_be_positive():
    with pytest.raises(ValueError):
        GearReporter(
            InProcessGearSink(),
            replica_id="replica-0",
            gear_reader=lambda: (6, 8),
            heartbeat_ms=0,
        )


# --------------------------------------------- gRPC 通道（D99、R70）


def test_serialize_report_builds_five_field_request():
    """serialize_report 按 D99 五字段组装报文并序列化（D106 接线完成）。"""
    message = GearReportMessage("replica-0", 6, 8, True, 1000)
    payload = serialize_report(message)

    request = decision_pb2.ReportGearRequest.FromString(payload)
    assert request.replica_id == "replica-0"
    assert request.gear_blocks == 6
    assert request.full_blocks == 8
    assert request.changed is True
    assert request.ts_ms == 1000


class _RecordingGearChannel:
    """记录 unary_unary 注册与方法调用的假 channel。"""

    def __init__(self) -> None:
        self.methods: list[str] = []
        self.calls: list[tuple] = []
        self.metadatas: list = []

    def unary_unary(self, method, request_serializer=None, response_deserializer=None):
        self.methods.append(method)

        def invoke(request, timeout=None, metadata=None):
            self.calls.append((request, timeout))
            self.metadatas.append(metadata)
            return decision_pb2.ReportGearResponse(accepted=True)

        return invoke


def test_grpc_transport_carries_token():
    """档位上报附 Bearer metadata（D315）。"""
    channel = _RecordingGearChannel()
    transport = GrpcGearReportTransport(channel, token="rpc-token")

    transport.send(GearReportMessage("replica-0", 6, 8, True, 1000))

    assert channel.metadatas[0] == (("authorization", "Bearer rpc-token"),)


def test_grpc_transport_sends_via_unary_stub():
    """GrpcGearReportTransport 经独立一元方法下发（D99、R70）：方法名与
    超时口径对齐 decision_rpc_timeout_ms 缺省值（D69）。"""
    channel = _RecordingGearChannel()
    transport = GrpcGearReportTransport(channel)

    transport.send(GearReportMessage("replica-0", 6, 8, True, 1000))

    assert channel.methods == ["/kvferry.decision.v1.DecisionQuery/ReportGear"]
    request, timeout = channel.calls[0]
    assert request.replica_id == "replica-0"
    assert request.gear_blocks == 6
    assert request.full_blocks == 8
    assert request.changed is True
    assert request.ts_ms == 1000
    assert timeout == 0.1
