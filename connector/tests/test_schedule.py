"""调度与撤读测试（D56/D59/D61/R41/R42）。

时钟与发送回调都注入，不 sleep、不连网络；断言直接读块状态表与事件对象。
"""

from dataclasses import fields

from kvferry_connector.buffer import PinnedPool
from kvferry_connector.config import TransferConfig
from kvferry_connector.scheduler import (
    AbortEvent,
    RequestDoneEvent,
    ScheduledBlock,
    Scheduler,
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
):
    now = clock or FakeClock()
    buffer = PinnedPool(slots * block_bytes, block_bytes)
    table = BlockTable()
    sent: list[ScheduledBlock] = []
    aborts: list[AbortEvent] = []
    dones: list[RequestDoneEvent] = []
    sender = send_request or sent.append
    sched = Scheduler(
        cfg or TransferConfig(),
        table,
        buffer,
        now,
        sender,
        aborts.append,
        dones.append,
        cap,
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
    sched, table, buffer, sent, aborts, dones, clock = _make(
        cap=5, slots=8, cfg=cfg
    )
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
    assert table.get("r","b1").state is BlockState.FAILED
    assert table.get("r","b2").state is BlockState.FAILED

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
    assert table.get("r","b1").state is BlockState.FAILED
    assert table.get("r","b1").transferred_bytes == 0

    # 撤读后在飞块的完成事件迟到：不改状态、不计完成集合、不重复产事件。
    sched.on_block_done("b1", 64)
    assert table.get("r","b1").state is BlockState.FAILED
    assert table.get("r","b1").transferred_bytes == 0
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

    def slow_send(block):
        # 模拟令牌不足等待跨过期限：用注入时钟推进，不真正 sleep。
        clock.advance(600)

    sched, table, buffer, sent, aborts, dones, _ = _make(
        cap=2, slots=2, clock=clock, send_request=slow_send
    )
    sched.enqueue("r", [("b0", 0, 500)], "nodeA")
    sched.tick()

    assert table.get("r","b0").state is BlockState.FAILED
    assert len(aborts) == 1
    assert aborts[0].completed_block_ids == frozenset()
    assert aborts[0].prefix_depth == 0
    assert aborts[0].transferred_bytes == 0
    assert len(dones) == 1
    assert dones[0].failed_block_ids == frozenset({"b0"})


def test_inflight_deadline_expiry_aborts_even_with_empty_pending_queue():
    clock = FakeClock()
    sched, table, buffer, sent, aborts, dones, _ = _make(
        cap=1, slots=1, clock=clock
    )
    sched.enqueue("r", [("b0", 0, 500)], "nodeA")
    sched.tick()
    assert table.get("r","b0").state is BlockState.INFLIGHT

    # 队列已空，但到期判定仍需盯住已在飞的块。
    clock.advance(500)
    sched.tick()
    assert table.get("r","b0").state is BlockState.FAILED
    assert len(aborts) == 1