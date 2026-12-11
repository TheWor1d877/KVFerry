"""调度与撤读测试（D56/D59/D61/R41/R42）。

时钟与发送回调都注入，不 sleep、不连网络；断言直接读块状态表与事件对象。
"""

from dataclasses import fields
from types import SimpleNamespace

from kvferry_connector.buffer import PinnedPool
from kvferry_connector.config import TransferConfig
from kvferry_connector.scheduler import (
    AbortEvent,
    AdmissionReservation,
    RequestDoneEvent,
    ScheduledBlock,
    Scheduler,
    SegmentDoneEvent,
    segment_done_from_block,
)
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
    send_request=None,
    flush_sends=None,
):
    now = clock or FakeClock()
    buffer = PinnedPool(slots * block_bytes, block_bytes)
    table = BlockTable()
    sent: list[ScheduledBlock] = []
    aborts: list[AbortEvent] = []
    dones: list[RequestDoneEvent] = []
    # 发送回调按批交付（R129）：缺省实现把批内块展开进 sent，保持既有断言是
    # 一个扁平的已发块列表。
    sender = send_request or (lambda batch: sent.extend(batch))
    sched = Scheduler(
        cfg or TransferConfig(),
        table,
        buffer,
        now,
        sender,
        aborts.append,
        dones.append,
        cap,
        flush_sends=flush_sends,
    )
    return sched, table, buffer, sent, aborts, dones, now


def _abort_scenario():
    """已完成 1 块、在飞 1 块、未发起 1 块，再让期限到期触发撤读。"""
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=3)
    sched.enqueue(
        "r",
        [("b0", 0, 5000), ("b1", 1, 5000), ("b2", 2, 5000)],
        "nodeA",
    )
    sched.tick()
    assert [b.block_id for b in sent] == ["b0", "b1"]
    sched.on_block_done("b0", 64)
    clock.advance(5000)
    sched.tick()
    return sched, table, buffer, sent, aborts, dones, clock


def test_tick_flush_hook_runs_once_per_step():
    """调度步末发送钩子（M3/R130）：tick 的所有出口在 finally 调用一次，
    空队列也调用（无待发时由钩子实现零开销返回）。"""
    sent: list[ScheduledBlock] = []
    flushed: list[int] = []

    def sender(batch) -> None:
        sent.extend(batch)

    sched, table, buffer, _sent, aborts, dones, clock = _make(
        send_request=sender,
        flush_sends=lambda: flushed.append(len(sent)),
    )
    sched.tick()
    assert flushed == [0]
    sched.enqueue("r", [("b0", 5000), ("b1", 5000)], "nodeA")
    sched.tick()
    assert flushed == [0, 2]


def test_inflight_bytes_per_ms_reads_rate_window():
    """在途速率出口读速率窗口实测聚合值（D100）：窗口无样本返回 0（无数据
    口径），样本齐后返回窗口速率的整数值（字节/毫秒），随决策查询上报（D88
    快照随查询携带）。速率窗口记录全部请求的聚合搬运速率。"""
    sched, table, buffer, sent, aborts, dones, clock = _make()
    assert sched.inflight_bytes_per_ms() == 0

    sched.enqueue("r", [("b0", 5000), ("b1", 5000)], "nodeA")
    sched.tick()
    sched.on_block_done("b0", 64)
    clock.advance(100)
    sched.on_block_done("b1", 64)
    # 窗口速率 = 128 字节 / 100 毫秒 = 1.28，整数字节/毫秒取 1。
    assert sched.inflight_bytes_per_ms() == 1


def test_block_count_readings_track_pending_and_inflight():
    """在飞块数与待发块数读数（D212）：已出队与已收未装配都算在飞（D179），
    已登记未出队算待发，装配回执后从在飞集合释放；待发按块表状态过滤堆里
    的过期项，不把已出队或已失败的块算进队列长度代理。"""
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=3)
    sched.enqueue("r", [("b0", 5000), ("b1", 5000), ("b2", 5000)], "nodeA")
    assert sched.pending_block_count() == 3
    assert sched.inflight_block_count() == 0

    sched.tick()
    assert sched.inflight_block_count() == 2
    assert sched.pending_block_count() == 1

    # 已收未装配仍占额度与槽（D179），堆里 b0 的项已过期但按块表状态不计入待发
    sched.on_block_done("b0", 64, assembled=False)
    assert sched.inflight_block_count() == 2
    assert sched.pending_block_count() == 1

    sched.on_block_assembled("r", "b0")
    assert sched.inflight_block_count() == 1
    sched.tick()
    assert sched.inflight_block_count() == 2
    assert sched.pending_block_count() == 0


def test_remaining_time_orders_by_deadline_not_enqueue_time():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=1, slots=4)
    # 早下发但期限宽松的 a 先入队，晚下发但即将到期的 b 后入队。
    sched.enqueue("early", [("a", 1000)], "nodeA")
    sched.enqueue("late", [("b", 500)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["b"]
    sched.on_block_done("b", 64)
    sched.tick()
    assert [b.block_id for b in sent] == ["b", "a"]


def test_same_request_orders_by_block_seq():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    # 故意倒序入队，同期限时仍应按块序先出。
    sched.enqueue("r", [("b1", 1, 1000), ("b0", 0, 1000)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["b0", "b1"]
    assert [b.block_seq for b in sent] == [0, 1]


def test_quota_counts_blocks_not_requests():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=8)
    sched.enqueue(
        "r",
        [("b0", 0, 10000), ("b1", 1, 10000), ("b2", 2, 10000)],
        "nodeA",
    )
    sched.tick()
    # 单个请求的多块各占一个额度，cap=2 时只能同时发两块。
    assert [b.block_id for b in sent] == ["b0", "b1"]
    sched.on_block_done("b0", 64)
    sched.tick()
    assert [b.block_id for b in sent] == ["b0", "b1", "b2"]


def test_quota_limited_by_free_slots():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=5, slots=2)
    sched.enqueue(
        "r",
        [("b0", 0, 10000), ("b1", 1, 10000), ("b2", 2, 10000)],
        "nodeA",
    )
    sched.tick()
    # 额度足够但只有两个空闲槽，实际并发按槽数收敛到 2。
    assert [b.block_id for b in sent] == ["b0", "b1"]
    sched.on_block_done("b0", 64)
    sched.tick()
    assert [b.block_id for b in sent] == ["b0", "b1", "b2"]


def test_config_cap_overrides_injected_cap():
    cfg = TransferConfig(inflight_blocks_cap=1)
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=5, slots=8, cfg=cfg)
    sched.enqueue("r", [("b0", 0, 10000), ("b1", 1, 10000)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["b0"]


def test_abort_snapshot_records_completed_failed_and_prefix():
    sched, table, buffer, sent, aborts, dones, clock = _abort_scenario()

    assert len(aborts) == 1
    event = aborts[0]
    assert isinstance(event, AbortEvent)
    assert event.request_id == "r"
    assert event.completed_block_ids == frozenset({"b0"})
    assert event.failed_block_ids == frozenset({"b1", "b2"})
    assert event.prefix_depth == 1
    assert event.transferred_bytes == 64
    assert table.get("r", "b1").state is BlockState.FAILED
    assert table.get("r", "b2").state is BlockState.FAILED

    # D59 字段完整，不多不少；failed_block_ids 与 D61 同口径，供撤读槽释放
    # 与失败块同步上报驱动（transfer._handle_abort 按该集合释放槽）。
    assert {f.name for f in fields(AbortEvent)} == {
        "request_id",
        "completed_block_ids",
        "prefix_depth",
        "transferred_bytes",
        "failed_block_ids",
    }

    # 重复撤读幂等，不再产事件。
    sched.abort_request("r", "again")
    assert len(aborts) == 1


def test_late_completion_after_abort_is_dropped():
    sched, table, buffer, sent, aborts, dones, clock = _abort_scenario()
    before_dones = len(dones)
    assert table.get("r", "b1").state is BlockState.FAILED
    assert table.get("r", "b1").transferred_bytes == 0

    # 撤读后在飞块的完成事件迟到：不改状态、不计完成集合、不重复产事件。
    sched.on_block_done("b1", 64)
    assert table.get("r", "b1").state is BlockState.FAILED
    assert table.get("r", "b1").transferred_bytes == 0
    assert len(dones) == before_dones
    assert dones[0].completed_block_ids == frozenset({"b0"})
    # 迟到事件不占资源，三个槽都空闲。
    assert buffer.available() == 3


def test_request_done_event_when_all_blocks_complete():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue("r", [("b0", 0, 10000), ("b1", 1, 10000)], "nodeA")
    sched.tick()
    sched.on_block_done("b0", 64)
    sched.on_block_done("b1", 32)

    assert len(dones) == 1
    event = dones[0]
    assert isinstance(event, RequestDoneEvent)
    assert event.request_id == "r"
    assert event.completed_block_ids == frozenset({"b0", "b1"})
    assert event.failed_block_ids == frozenset()
    assert event.prefix_depth == 2
    assert event.transferred_bytes == 96
    assert sched.request_done("r") is True


def test_request_done_event_when_partial_failure():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=2, slots=2)
    sched.enqueue("r", [("b0", 0, 10000), ("b1", 1, 10000)], "nodeA")
    sched.tick()
    sched.on_block_done("b0", 64)
    assert dones == []

    sched.on_block_failed("b1", "crc_mismatch")
    assert len(dones) == 1
    event = dones[0]
    assert event.completed_block_ids == frozenset({"b0"})
    assert event.failed_block_ids == frozenset({"b1"})
    assert event.prefix_depth == 1
    assert event.transferred_bytes == 64
    # 同一块不能同时出现在完成与失败集合。
    assert event.completed_block_ids.isdisjoint(event.failed_block_ids)


def test_request_done_event_when_aborted_once():
    sched, table, buffer, sent, aborts, dones, clock = _abort_scenario()
    assert len(dones) == 1
    event = dones[0]
    assert event.request_id == "r"
    assert event.completed_block_ids == frozenset({"b0"})
    assert event.failed_block_ids == frozenset({"b1", "b2"})
    assert event.prefix_depth == 1
    assert event.transferred_bytes == 64
    assert event.completed_block_ids.isdisjoint(event.failed_block_ids)

    sched.abort_request("r", "again")
    assert len(dones) == 1

    # 请求级事件的字段与 D61 契约一致。
    assert {f.name for f in fields(RequestDoneEvent)} == {
        "request_id",
        "completed_block_ids",
        "failed_block_ids",
        "prefix_depth",
        "transferred_bytes",
    }


def test_request_done_is_false_until_all_blocks_terminal():
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=1, slots=2)
    sched.enqueue("r", [("b0", 0, 10000), ("b1", 1, 10000)], "nodeA")
    sched.tick()
    assert [b.block_id for b in sent] == ["b0"]
    assert sched.request_done("r") is False

    sched.on_block_done("b0", 64)
    assert sched.request_done("r") is False
    sched.tick()
    sched.on_block_done("b1", 64)
    assert sched.request_done("r") is True


def test_send_wait_past_deadline_aborts_block():
    clock = FakeClock()

    def slow_send(batch):
        # 模拟令牌不足等待跨过期限：用注入时钟推进，不真正 sleep。
        clock.advance(600)

    sched, table, buffer, sent, aborts, dones, _ = _make(
        cap=2, slots=2, clock=clock, send_request=slow_send
    )
    sched.enqueue("r", [("b0", 0, 500)], "nodeA")
    sched.tick()

    assert table.get("r", "b0").state is BlockState.FAILED
    assert len(aborts) == 1
    assert aborts[0].completed_block_ids == frozenset()
    assert aborts[0].prefix_depth == 0
    assert aborts[0].transferred_bytes == 0
    assert len(dones) == 1
    assert dones[0].failed_block_ids == frozenset({"b0"})


def test_inflight_deadline_expiry_aborts_even_with_empty_pending_queue():
    clock = FakeClock()
    sched, table, buffer, sent, aborts, dones, _ = _make(cap=1, slots=1, clock=clock)
    sched.enqueue("r", [("b0", 0, 500)], "nodeA")
    sched.tick()
    assert table.get("r", "b0").state is BlockState.INFLIGHT

    # 队列已空，但到期判定仍需盯住已在飞的块。
    clock.advance(500)
    sched.tick()
    assert table.get("r", "b0").state is BlockState.FAILED
    assert len(aborts) == 1


def test_received_unassembled_blocks_leave_on_deadline_without_receipt():
    """生产形态回归：部分块已收未装配且装配回执不再到来，期限到点必须收尾。

    对应 no-layered（D113 async 门禁）冻结现场：数据面把若干块置为 RECEIVED
    后，worker 侧装配回执因请求停在 WAITING_FOR_REMOTE_KVS 而不再推进，此时
    请求只能靠期限撤读产请求级终态。若期限扫描漏掉 RECEIVED，请求会永久停在
    取回中，deferred 不释放。
    """
    sched, table, buffer, sent, aborts, dones, clock = _make(cap=8, slots=8)
    sched.enqueue(
        "r",
        [
            ("b0", 0, 1000),
            ("b1", 1, 1000),
            ("b2", 2, 1000),
            ("b3", 3, 1000),
            ("b4", 4, 1000),
        ],
        "nodeA",
    )
    sched.tick()
    assert [b.block_id for b in sent] == ["b0", "b1", "b2", "b3", "b4"]

    # 五块数据全部到达，但只有前两块完成装配回执；其余三块停在已收未装配。
    for block_id in ("b0", "b1", "b2", "b3", "b4"):
        sched.on_block_done(block_id, 64, assembled=False)
    sched.on_block_assembled("r", "b0")
    sched.on_block_assembled("r", "b1")
    assert table.get("r", "b2").state is BlockState.RECEIVED
    assert sched.request_done("r") is False
    assert dones == []

    # 无后续回执，期限到点：必须撤读收尾，不能永久停在取回中。
    clock.advance(1000)
    sched.tick()
    assert len(aborts) == 1
    assert aborts[0].request_id == "r"
    assert len(dones) == 1
    assert dones[0].completed_block_ids == frozenset({"b0", "b1"})
    assert dones[0].failed_block_ids == frozenset({"b2", "b3", "b4"})
    assert sched.request_done("r") is True
    # 额度与槽全额归还，重复 tick 不重复产事件。
    assert buffer.available() == 8
    sched.tick()
    assert len(dones) == 1
    assert len(aborts) == 1


def test_tick_batches_same_request_and_flushes_before_abort():
    """tick 按请求攒批（R129）：同请求连续块只调一次发送回调，不同请求分开
    flush，遇到撤读动作先把已攒批 flush 再撤读，批内块不会停在未发出态。"""
    clock = FakeClock()

    class _Sender:
        def __init__(self) -> None:
            self.batches: list[list[str]] = []
            self.advance = 0

        def __call__(self, batch) -> None:
            self.batches.append([block.block_id for block in batch])
            clock.advance(self.advance)

    sender = _Sender()
    sched, table, buffer, _, aborts, dones, _ = _make(
        cap=8, slots=8, clock=clock, send_request=sender
    )
    # 先让 p0 在飞：下一次 tick 中途它到期，制造「攒批后遇到撤读动作」。
    sched.enqueue("p", [("p0", 0, 500)], "nodeA")
    sched.tick()
    assert sender.batches == [["p0"]]

    clock.advance(400)
    sched.enqueue("r1", [("a0", 0, 5000), ("a1", 1, 5000)], "nodeA")
    sched.enqueue("r2", [("b0", 0, 6000)], "nodeA")
    sender.batches.clear()
    # 每次 flush 推进 300ms：r1 批 flush 后 p0 期限被跨过，触发撤读动作。
    sender.advance = 300
    sched.tick()

    # 同请求 a0/a1 一次回调，r2 的 b0 单独一批；b0 在 p0 撤读前已 flush。
    assert sender.batches == [["a0", "a1"], ["b0"]]
    assert len(aborts) == 1
    assert aborts[0].request_id == "p"


def _segment_decisions():
    """两段取回、一段重算的段裁决，段期限不同。"""
    return [
        {
            "start_block": 0,
            "block_count": 2,
            "action": "retrieve",
            "deadline_ms": 900,
            "bitmap_version": 3,
        },
        {
            "start_block": 2,
            "block_count": 2,
            "action": "recompute",
            "deadline_ms": 0,
            "bitmap_version": 3,
        },
        {
            "start_block": 4,
            "block_count": 2,
            "action": "retrieve",
            "deadline_ms": 1200,
            "bitmap_version": 3,
        },
    ]


def test_reserve_segments_only_retrieve_and_earliest_deadline():
    """预留只登记取回段（D264、D265）：字节按段块数，期限取最早期限。"""
    sched, *_ = _make(block_bytes=64)
    res = sched.reserve_segments("r", _segment_decisions(), 64)
    assert isinstance(res, AdmissionReservation)
    assert res.state == "held"
    assert [(s.start_block, s.block_count) for s in res.segments] == [(0, 2), (4, 2)]
    assert res.reserved_bytes == 4 * 64
    assert res.deadline_ms == 900
    assert sched.reservation_of("r") == res


def test_reserve_segments_same_request_overrides_not_accumulates():
    """同请求重复登记覆盖不叠加（D265）。"""
    sched, *_ = _make(block_bytes=64)
    sched.reserve_segments("r", _segment_decisions(), 64)
    res = sched.reserve_segments(
        "r",
        [{"start_block": 8, "block_count": 1, "action": "retrieve", "deadline_ms": 50}],
        64,
    )
    assert len(res.segments) == 1
    assert res.segments[0].start_block == 8
    assert res.reserved_bytes == 64
    assert res.deadline_ms == 50
    assert sched.reservation_of("r") == res


def test_reserve_segments_without_retrieve_registers_nothing():
    """无取回段返回零值并清除同请求旧预留（D265）。"""
    sched, *_ = _make(block_bytes=64)
    sched.reserve_segments("r", _segment_decisions(), 64)
    res = sched.reserve_segments(
        "r",
        [{"start_block": 2, "block_count": 2, "action": "recompute"}],
        64,
    )
    assert res == AdmissionReservation()
    assert sched.reservation_of("r") is None


def test_release_segments_returns_blocks_and_is_idempotent():
    """释放返回释放块数，重复释放幂等（D265）。"""
    sched, *_ = _make(block_bytes=64)
    sched.reserve_segments("r", _segment_decisions(), 64)
    assert sched.release_segments("r", "abort") == 4
    assert sched.reservation_of("r") is None
    assert sched.release_segments("r", "abort") == 0


def test_on_segment_done_releases_each_segment_once():
    """段完成按段释放预留，重复事件幂等（D266）。"""
    sched, *_ = _make(block_bytes=64)
    sched.reserve_segments("r", _segment_decisions(), 64)
    event = SegmentDoneEvent(
        request_id="r",
        start_block=0,
        block_count=2,
        result="ok",
        completed_blocks=frozenset({0, 1}),
        transferred_bytes=128,
        bitmap_version=3,
        deadline_ms=900,
        completed_ms=950,
    )
    sched.on_segment_done(event)
    res = sched.reservation_of("r")
    assert res is not None
    assert [s.start_block for s in res.segments] == [4]
    assert res.reserved_bytes == 2 * 64
    assert res.deadline_ms == 1200
    assert res.state == "held"
    assert sched.segment_progress("r") == (frozenset({0, 1}), frozenset())

    sched.on_segment_done(event)
    res = sched.reservation_of("r")
    assert res is not None and res.reserved_bytes == 2 * 64


def test_on_segment_done_failed_blocks_go_to_recompute_and_keep_completed():
    """失败块并入重算集合，已完成块保留，完成与失败不相交（D266）。"""
    sched, *_ = _make(block_bytes=64)
    sched.reserve_segments("r", _segment_decisions(), 64)
    sched.on_segment_done(
        SegmentDoneEvent(
            request_id="r",
            start_block=0,
            block_count=2,
            result="ok",
            completed_blocks=frozenset({0, 1}),
        )
    )
    sched.on_segment_done(
        SegmentDoneEvent(
            request_id="r",
            start_block=4,
            block_count=2,
            result="partial",
            completed_blocks=frozenset({4}),
            failed_blocks=frozenset({5}),
            reason="transfer_failed",
        )
    )
    completed, failed = sched.segment_progress("r")
    assert completed == frozenset({0, 1, 4})
    assert failed == frozenset({5})
    assert completed.isdisjoint(failed)
    assert sched.recompute_blocks("r") == frozenset({5})
    res = sched.reservation_of("r")
    assert res is not None and res.state == "released"
    assert res.reserved_bytes == 0


def test_segment_done_from_block_maps_single_block_result():
    """块级完成折算段事件：成功记完成块号，失败记失败块号与原因（D266）。"""
    segment = {"start_block": 4, "block_count": 2, "bitmap_version": 7}
    ok = SimpleNamespace(
        request_id="r", block_seq=4, block_id="b4", nbytes=64, completed_ms=10
    )
    event = segment_done_from_block(ok, segment)
    assert event.start_block == 4 and event.block_count == 2
    assert event.completed_blocks == frozenset({4})
    assert event.failed_blocks == frozenset()
    assert event.transferred_bytes == 64
    assert event.bitmap_version == 7
    assert event.result == "ok"

    bad = SimpleNamespace(
        request_id="r", block_seq=5, block_id="b5", failed=True, completed_ms=20
    )
    event = segment_done_from_block(bad, segment)
    assert event.result == "failed"
    assert event.failed_blocks == frozenset({5})
    assert event.reason == "transfer_failed"
