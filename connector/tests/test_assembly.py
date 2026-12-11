"""数据帧接收装配的端到端测试（D56/D58）。"""

import socket
import time

import pytest

from kvferry_connector.assembly import Assembly
from kvferry_connector.buffer import PinnedPool
from kvferry_connector.conn import recv_frame
from kvferry_connector.frame import (
    FRAME_ACK,
    FRAME_DATA,
    FRAME_HEADER_SIZE,
    RESULT_FAILED,
    RESULT_OK,
    Frame,
    FrameTooLargeError,
    encode,
)

DATA = b"block-bytes-0123456789"
MAX_BLOCK_BYTES = 1 << 20
OFFSET = 8 << 20


class _Recorder:
    """收集 copy_to_hbm 调用与完成事件，替代真实 HBM 与上层上报。"""

    def __init__(self) -> None:
        self.copies: list[tuple[bytes, str, int]] = []
        self.events: list = []

    def copy_to_hbm(self, slot_view, block_id: str, offset: int) -> None:
        self.copies.append((bytes(slot_view), block_id, offset))

    def on_complete(self, event) -> None:
        self.events.append(event)


def _pair():
    a, b = socket.socketpair()
    a.settimeout(2.0)
    b.settimeout(2.0)
    return a, b


def _data_frame(data: bytes = DATA) -> Frame:
    return Frame(
        type=FRAME_DATA,
        block_id="blk1",
        segment_offset=OFFSET,
        length=len(data),
        data=data,
    )


def test_receive_data_assembles_and_acks_ok():
    pool = PinnedPool(MAX_BLOCK_BYTES, MAX_BLOCK_BYTES)
    rec = _Recorder()
    asm = Assembly(pool, rec.copy_to_hbm, rec.on_complete)
    a, b = _pair()
    try:
        a.sendall(encode(_data_frame()))
        before = time.monotonic_ns() // 1_000_000
        ok = asm.receive_data(b, request_id="r1", source_node="nodeA")
        after = time.monotonic_ns() // 1_000_000

        assert ok is True
        assert rec.copies == [(DATA, "blk1", OFFSET)]
        assert len(rec.events) == 1
        event = rec.events[0]
        assert event.block_id == "blk1"
        assert before <= event.completed_at_ms <= after
        # 完成事件时刻取单调时钟毫秒，字段为整数毫秒。
        assert isinstance(event.completed_at_ms, int)
        assert pool.free_count == 1

        ack = recv_frame(a, MAX_BLOCK_BYTES)
        assert ack.type == FRAME_ACK
        assert ack.result == RESULT_OK
        assert ack.block_id == "blk1"
    finally:
        a.close()
        b.close()


def test_tampered_crc_acks_failed_without_copy():
    pool = PinnedPool(MAX_BLOCK_BYTES, MAX_BLOCK_BYTES)
    rec = _Recorder()
    asm = Assembly(pool, rec.copy_to_hbm, rec.on_complete)
    a, b = _pair()
    try:
        buf = bytearray(encode(_data_frame()))
        buf[-1] ^= 0xFF
        a.sendall(bytes(buf))
        ok = asm.receive_data(b, request_id="r1", source_node="nodeA")

        assert ok is False
        assert rec.copies == []
        assert rec.events == []
        assert pool.free_count == 1

        ack = recv_frame(a, MAX_BLOCK_BYTES)
        assert ack.type == FRAME_ACK
        assert ack.result == RESULT_FAILED
        assert ack.block_id == "blk1"
    finally:
        a.close()
        b.close()


def test_half_block_acks_failed_without_copy():
    pool = PinnedPool(MAX_BLOCK_BYTES, MAX_BLOCK_BYTES)
    rec = _Recorder()
    asm = Assembly(pool, rec.copy_to_hbm, rec.on_complete)
    a, b = _pair()
    try:
        buf = encode(_data_frame())
        cut = FRAME_HEADER_SIZE + len(DATA) // 2
        a.sendall(buf[:cut])
        a.shutdown(socket.SHUT_WR)
        ok = asm.receive_data(b, request_id="r1", source_node="nodeA")

        assert ok is False
        assert rec.copies == []
        assert rec.events == []
        assert pool.free_count == 1

        ack = recv_frame(a, MAX_BLOCK_BYTES)
        assert ack.type == FRAME_ACK
        assert ack.result == RESULT_FAILED
    finally:
        a.close()
        b.close()


def test_length_over_block_bytes_closes_connection():
    # 池只有 8 字节，帧声明长度更大，无法安全丢弃未知大小数据，关闭连接并抛错。
    pool = PinnedPool(8, 8)
    rec = _Recorder()
    asm = Assembly(pool, rec.copy_to_hbm, rec.on_complete)
    a, b = _pair()
    try:
        a.sendall(encode(_data_frame()))
        with pytest.raises(FrameTooLargeError):
            asm.receive_data(b, request_id="r1", source_node="nodeA")

        assert rec.copies == []
        assert rec.events == []
        # 接收端已关闭连接，后续读取得到断线而不是把残留字节错位成下一帧。
        assert b.fileno() == -1
        with pytest.raises(ConnectionError):
            recv_frame(a, MAX_BLOCK_BYTES)
    finally:
        a.close()
        b.close()


def test_no_free_slot_discards_payload_and_keeps_stream_sync():
    pool = PinnedPool(64, 64)
    rec = _Recorder()
    asm = Assembly(pool, rec.copy_to_hbm, rec.on_complete)
    a, b = _pair()
    try:
        held = pool.acquire()
        assert held is not None
        assert pool.free_count == 0

        next_data = b"next-block"
        next_frame = Frame(
            type=FRAME_DATA,
            block_id="blk2",
            segment_offset=OFFSET + 64,
            length=len(next_data),
            data=next_data,
        )
        a.sendall(encode(_data_frame()) + encode(next_frame))

        ok1 = asm.receive_data(b, request_id="r1", source_node="nodeA")
        assert ok1 is False
        assert rec.copies == []
        assert rec.events == []
        ack1 = recv_frame(a, MAX_BLOCK_BYTES)
        assert ack1.type == FRAME_ACK
        assert ack1.result == RESULT_FAILED
        assert ack1.block_id == "blk1"

        # 数据区已被读掉丢弃，释放槽后下一帧仍能从正确边界解析。
        pool.release(held)
        ok2 = asm.receive_data(b, request_id="r1", source_node="nodeA")
        assert ok2 is True
        assert rec.copies == [(next_data, "blk2", OFFSET + 64)]
        ack2 = recv_frame(a, MAX_BLOCK_BYTES)
        assert ack2.type == FRAME_ACK
        assert ack2.result == RESULT_OK
        assert ack2.block_id == "blk2"
    finally:
        a.close()
        b.close()


def test_crc_failure_keeps_stream_sync():
    pool = PinnedPool(MAX_BLOCK_BYTES, MAX_BLOCK_BYTES)
    rec = _Recorder()
    asm = Assembly(pool, rec.copy_to_hbm, rec.on_complete)
    a, b = _pair()
    try:
        bad = bytearray(encode(_data_frame()))
        bad[-1] ^= 0xFF
        next_data = b"after-crc"
        next_frame = Frame(
            type=FRAME_DATA,
            block_id="blk2",
            segment_offset=OFFSET + 64,
            length=len(next_data),
            data=next_data,
        )
        a.sendall(bytes(bad) + encode(next_frame))

        ok1 = asm.receive_data(b, request_id="r1", source_node="nodeA")
        assert ok1 is False
        ack1 = recv_frame(a, MAX_BLOCK_BYTES)
        assert ack1.result == RESULT_FAILED
        assert ack1.block_id == "blk1"

        # CRC 失败时已读满数据区，下一帧仍按完整帧边界解析。
        ok2 = asm.receive_data(b, request_id="r1", source_node="nodeA")
        assert ok2 is True
        assert rec.copies == [(next_data, "blk2", OFFSET + 64)]
        ack2 = recv_frame(a, MAX_BLOCK_BYTES)
        assert ack2.result == RESULT_OK
        assert ack2.block_id == "blk2"
    finally:
        a.close()
        b.close()


def test_defer_slot_release_two_stage_completion():
    pool = PinnedPool(MAX_BLOCK_BYTES, MAX_BLOCK_BYTES)
    copies: list[tuple[bytes, str, int]] = []
    data_events: list = []
    assembly_events: list = []

    asm = Assembly(
        pool,
        lambda view, block_id, offset: copies.append((bytes(view), block_id, offset)),
        lambda event: None,
        on_data_complete=data_events.append,
        on_assembly_complete=assembly_events.append,
        defer_slot_release=True,
    )
    a, b = _pair()
    try:
        a.sendall(encode(_data_frame()))
        ok = asm.receive_data(b, request_id="r1", source_node="nodeA")

        assert ok is True
        # 两段式下接收端不拷贝，拷贝由 worker 从共享中转区完成。
        assert copies == []
        assert len(data_events) == 1
        assert data_events[0].stage == "data"
        assert data_events[0].block_id == "blk1"
        assert assembly_events == []
        assert pool.free_count == 0

        # 回执到达：释放槽并发出装配完成事件。
        assert asm.complete_assembly("r1", "blk1") is True
        assert pool.free_count == 1
        assert len(assembly_events) == 1
        assert assembly_events[0].stage == "assembled"
        # 迟到或重复回执不二次释放。
        assert asm.complete_assembly("r1", "blk1") is False
        assert pool.free_count == 1
    finally:
        a.close()
        b.close()


def test_receive_data_reuses_provided_slot_without_pool_acquire():
    """接收侧复用调度预占槽（D63/D64 槽账本单一来源）：slot_provider 注入时
    用该槽写入，不再向池二次取槽。同块双占会把有效槽数压到一半，块数超过池
    半量时首批 slot_unavailable（42 块取回实测根因）。"""
    pool = PinnedPool(MAX_BLOCK_BYTES, MAX_BLOCK_BYTES)  # 单槽：双占下必然失败
    rec = _Recorder()
    reserved = pool.acquire()  # 模拟调度出队预占
    assert pool.free_count == 0
    asm = Assembly(
        pool,
        rec.copy_to_hbm,
        rec.on_complete,
        slot_provider=lambda bid: reserved if bid == "blk1" else None,
    )
    a, b = _pair()
    try:
        a.sendall(encode(_data_frame()))
        ok = asm.receive_data(b, request_id="r1", source_node="nodeA")
        assert ok is True
        assert rec.copies == [(DATA, "blk1", OFFSET)]
        ack = recv_frame(a, MAX_BLOCK_BYTES)
        assert ack.type == FRAME_ACK
        assert ack.result == RESULT_OK
        # 预占槽归调度侧账本，装配中心拷完不归还（避免与调度侧双释放）。
        assert pool.free_count == 0
    finally:
        a.close()
        b.close()


def test_receive_data_without_reserved_slot_acks_failed_no_acquire():
    """slot_provider 返回 None（无预占槽，未出队或已撤读）时按失败回执，
    不回退向池二次取槽：回退会掩盖调度侧账本错位并引入双占。"""
    pool = PinnedPool(MAX_BLOCK_BYTES, MAX_BLOCK_BYTES)
    rec = _Recorder()
    asm = Assembly(
        pool, rec.copy_to_hbm, rec.on_complete, slot_provider=lambda bid: None
    )
    a, b = _pair()
    try:
        a.sendall(encode(_data_frame()))
        ok = asm.receive_data(b, request_id="r1", source_node="nodeA")
        assert ok is False
        assert rec.copies == []
        ack = recv_frame(a, MAX_BLOCK_BYTES)
        assert ack.type == FRAME_ACK
        assert ack.result == RESULT_FAILED
        # 未取槽，池空闲不变。
        assert pool.free_count == 1
    finally:
        a.close()
        b.close()


# ------------------------------------------------------- 段账本只读口（D149）


def _segment_frame(rel: int, data: bytes, block_id: str = "blk1") -> Frame:
    """层段数据帧：帧偏移即块内相对偏移（未注入 block_offset_of 口径）。"""
    return Frame(
        type=FRAME_DATA,
        block_id=block_id,
        segment_offset=rel,
        length=len(data),
        data=data,
    )


def test_segment_view_and_received_expose_ready_segments():
    # D149 段就绪查询与段数据切片：段就绪后等待侧读槽视图切片，未就绪段
    # 返回 False/None；段未收齐不产生块级完成事件。
    pool = PinnedPool(64, 64)
    rec = _Recorder()
    asm = Assembly(pool, rec.copy_to_hbm, rec.on_complete, num_layers=2)
    a, b = _pair()
    try:
        seg0 = bytes([0x11]) * 32
        a.sendall(encode(_segment_frame(0, seg0)))
        assert asm.receive_data(b, request_id="r1", source_node="nodeA") is True
        assert asm.segment_received("blk1", 0) is True
        assert asm.segment_received("blk1", 1) is False
        assert bytes(asm.segment_view("blk1", 0)) == seg0
        assert asm.segment_view("blk1", 1) is None
        assert rec.events == []
        ack = recv_frame(a, MAX_BLOCK_BYTES)
        assert ack.result == RESULT_OK
    finally:
        a.close()
        b.close()


def test_segment_view_blocked_after_block_discard():
    # R91 段失败按块级失败处理：discard 清段账本（调度侧槽形态标记放弃）
    # 后段就绪与切片关闭，等待侧经块状态表进失败出口。
    pool = PinnedPool(64, 64)
    rec = _Recorder()
    reserved = pool.acquire()
    asm = Assembly(
        pool,
        rec.copy_to_hbm,
        rec.on_complete,
        num_layers=2,
        slot_provider=lambda bid: reserved,
    )
    a, b = _pair()
    try:
        seg0 = bytes([0x22]) * 32
        a.sendall(encode(_segment_frame(0, seg0)))
        assert asm.receive_data(b, request_id="r1", source_node="nodeA") is True
        assert asm.segment_received("blk1", 0) is True
        assert asm.discard("r1", "blk1") is False
        assert asm.segment_received("blk1", 0) is False
        assert asm.segment_view("blk1", 0) is None
    finally:
        a.close()
        b.close()


def test_segment_queries_closed_after_block_completed():
    # 段收齐清账（块级数据面完成）：段查询返回未就绪，等待侧取数退块级
    # 状态与整块字节兜底；槽内整块字节经 copy_to_hbm 落位。
    pool = PinnedPool(64, 64)
    rec = _Recorder()
    asm = Assembly(pool, rec.copy_to_hbm, rec.on_complete, num_layers=2)
    a, b = _pair()
    try:
        seg0 = bytes([0x11]) * 32
        seg1 = bytes([0x22]) * 32
        a.sendall(encode(_segment_frame(0, seg0)) + encode(_segment_frame(32, seg1)))
        assert asm.receive_data(b, request_id="r1", source_node="nodeA") is True
        assert asm.receive_data(b, request_id="r1", source_node="nodeA") is True
        assert asm.segment_received("blk1", 0) is False
        assert asm.segment_view("blk1", 0) is None
        assert rec.copies == [(seg0 + seg1, "blk1", 0)]
        assert len(rec.events) == 1
    finally:
        a.close()
        b.close()


from kvferry_connector.assembly import (  # noqa: E402
    FailureReason,
    plan_non_contiguous_assembly,
)


def _seg(start, count, action="retrieve"):
    return {"start_block": start, "block_count": count, "action": action}


def test_plan_non_contiguous_keeps_ready_segment_and_recompute_segment():
    """齐段保留、重算段由本地 prefill 填充（D267）：无回退，retained 只含齐段。"""
    plan = plan_non_contiguous_assembly(
        [_seg(0, 2), _seg(2, 2, "recompute")],
        {0, 1},
        bitmap=b"\x0f",
        bitmap_blocks=4,
    )
    assert plan.fallback is None
    assert [(s.start_block, s.action, s.ready) for s in plan.segments] == [
        (0, "retrieve", True),
        (2, "recompute", True),
    ]
    assert [s.start_block for s in plan.retained] == [0]


def test_plan_non_contiguous_missing_segment_falls_back_per_segment():
    """缺段按段回退（D267）：失败段改重算，已取回段保留。"""
    plan = plan_non_contiguous_assembly(
        [_seg(0, 2), _seg(2, 2)],
        {0, 1, 2},
        bitmap=b"\x0f",
        bitmap_blocks=4,
    )
    assert plan.fallback is not None
    assert plan.fallback.scope == "segment"
    assert [(f.start_block, f.block_count) for f in plan.fallback.failed] == [(2, 2)]
    assert plan.fallback.failed[0].reason == FailureReason.ASSEMBLY_MISSING_SEGMENT
    assert [s.start_block for s in plan.fallback.retained] == [0]


def test_plan_non_contiguous_no_retrieved_block_falls_back_whole_request():
    """全部取回段一块未组装时整请求回退（D267）。"""
    plan = plan_non_contiguous_assembly(
        [_seg(0, 2), _seg(2, 2)],
        set(),
        bitmap=b"\x0f",
        bitmap_blocks=4,
    )
    assert plan.fallback is not None
    assert plan.fallback.scope == "request"
    assert len(plan.fallback.failed) == 2


def test_plan_non_contiguous_input_bitmap_mismatch_falls_back_request():
    """输入块集合与位图不一致时整请求回退（D267）。"""
    plan = plan_non_contiguous_assembly(
        [_seg(0, 2)],
        {0},
        bitmap=b"\x01",
        bitmap_blocks=2,
        input_blocks=[0, 1],
    )
    assert plan.fallback is not None
    assert plan.fallback.scope == "request"
    assert plan.fallback.failed[0].reason == FailureReason.INPUT_BITMAP_MISMATCH


def test_plan_non_contiguous_bitmap_length_mismatch_falls_back_request():
    """位图长度不等于 ceil(bitmap_blocks/8) 时整请求回退（D267）。"""
    plan = plan_non_contiguous_assembly(
        [_seg(0, 2)],
        {0, 1},
        bitmap=b"",
        bitmap_blocks=3,
    )
    assert plan.fallback is not None
    assert plan.fallback.scope == "request"


def test_mark_segment_failed_rejects_unknown_reason():
    """失败原因取 D267 九值，未知原因拒绝。"""
    from kvferry_connector.assembly import mark_segment_failed

    failed = mark_segment_failed(_seg(3, 2), FailureReason.TRANSFER_FAILED)
    assert (failed.start_block, failed.block_count) == (3, 2)
    with pytest.raises(ValueError):
        mark_segment_failed(_seg(0, 1), "not-a-reason")


# ------------------------------------------- 完成路径接入段装配计划（D267）


def _recv_block(sender, receiver, asm, block_id: str) -> None:
    """两段式收到一块：块槽进入装配回执账本，等 complete_assembly。"""
    frame = Frame(
        type=FRAME_DATA,
        block_id=block_id,
        segment_offset=OFFSET,
        length=len(DATA),
        data=DATA,
    )
    sender.sendall(encode(frame))
    assert asm.receive_data(receiver, request_id="r1", source_node="nodeA") is True


def _defer_assembly(pool):
    events: list = []
    failures: list = []
    asm = Assembly(
        pool,
        lambda view, block_id, offset: None,
        lambda event: None,
        on_assembly_complete=events.append,
        defer_slot_release=True,
        on_segment_failed=lambda *args: failures.append(args),
    )
    return asm, events, failures


def test_complete_assembly_ready_segment_keeps_existing_completion_path():
    """齐段保留（D267）：段内取回块齐时照常释放槽并发装配完成事件。"""
    pool = PinnedPool(MAX_BLOCK_BYTES * 4, MAX_BLOCK_BYTES)
    asm, events, failures = _defer_assembly(pool)
    a, b = _pair()
    try:
        _recv_block(a, b, asm, "blk0")
        _recv_block(a, b, asm, "blk1")
        kwargs = dict(
            segments=[_seg(0, 2)],
            assembled_blocks={0, 1},
            bitmap=b"\x03",
            bitmap_blocks=2,
            bitmap_version=3,
        )
        assert asm.complete_assembly("r1", "blk0", block_number=0, **kwargs) is True
        assert asm.complete_assembly("r1", "blk1", block_number=1, **kwargs) is True
        assert [event.block_id for event in events] == ["blk0", "blk1"]
        assert failures == []
        assert pool.free_count == 4
    finally:
        a.close()
        b.close()


def test_complete_assembly_missing_segment_falls_back_and_keeps_retrieved():
    """缺段按段回退（D267）：失败段槽回池并上报，已取回段保留。"""
    pool = PinnedPool(MAX_BLOCK_BYTES * 4, MAX_BLOCK_BYTES)
    asm, events, failures = _defer_assembly(pool)
    a, b = _pair()
    try:
        for block_id in ("blk0", "blk1", "blk2", "blk3"):
            _recv_block(a, b, asm, block_id)
        kwargs = dict(
            segments=[_seg(0, 2), _seg(2, 2)],
            assembled_blocks={0, 1},
            bitmap=b"\x0f",
            bitmap_blocks=4,
            bitmap_version=5,
        )
        # 齐段走既有完成路径。
        assert asm.complete_assembly("r1", "blk0", block_number=0, **kwargs) is True
        # 缺块段失败：当前块槽释放，失败经既有段上报回调通知。
        assert asm.complete_assembly("r1", "blk2", block_number=2, **kwargs) is False
        assert [event.block_id for event in events] == ["blk0"]
        assert failures == [("r1", "blk2", -1, FailureReason.ASSEMBLY_MISSING_SEGMENT)]
        # blk0 已装配回池、blk2 回退回池；blk1 与 blk3 未回退仍占槽。
        assert pool.free_count == 2
    finally:
        a.close()
        b.close()


def test_complete_assembly_no_retrieved_block_falls_back_whole_request():
    """整段不可组装时整请求回退（D267）：当前块释放槽，不产生装配完成事件。"""
    pool = PinnedPool(MAX_BLOCK_BYTES * 2, MAX_BLOCK_BYTES)
    asm, events, failures = _defer_assembly(pool)
    a, b = _pair()
    try:
        _recv_block(a, b, asm, "blk0")
        kwargs = dict(
            segments=[_seg(0, 2), _seg(2, 2)],
            assembled_blocks=set(),
            bitmap=b"\x0f",
            bitmap_blocks=4,
            bitmap_version=6,
        )
        assert asm.complete_assembly("r1", "blk0", block_number=0, **kwargs) is False
        assert events == []
        assert failures == [("r1", "blk0", -1, FailureReason.ASSEMBLY_MISSING_SEGMENT)]
        assert pool.free_count == 2
    finally:
        a.close()
        b.close()


def test_complete_assembly_without_segments_keeps_original_path():
    """无段信息时行为与既有完成路径一致：只释放槽并发装配完成事件。"""
    pool = PinnedPool(MAX_BLOCK_BYTES, MAX_BLOCK_BYTES)
    asm, events, failures = _defer_assembly(pool)
    a, b = _pair()
    try:
        _recv_block(a, b, asm, "blk0")
        assert asm.complete_assembly("r1", "blk0") is True
        assert [event.stage for event in events] == ["assembled"]
        assert failures == []
        assert pool.free_count == 1
    finally:
        a.close()
        b.close()


def test_complete_assembly_fallback_event_fields(caplog):
    """回退事件字段（D272）：按段回退时字段齐全。"""
    import logging

    pool = PinnedPool(MAX_BLOCK_BYTES * 4, MAX_BLOCK_BYTES)
    asm, events, _ = _defer_assembly(pool)
    a, b = _pair()
    try:
        for block_id in ("blk0", "blk1", "blk2", "blk3"):
            _recv_block(a, b, asm, block_id)
        with caplog.at_level(logging.WARNING):
            asm.complete_assembly(
                "r1",
                "blk2",
                block_number=2,
                segments=[_seg(0, 2), _seg(2, 2)],
                assembled_blocks={0, 1},
                bitmap=b"\x0f",
                bitmap_blocks=4,
                bitmap_version=9,
            )
        assert events == []
        text = caplog.text
        for field in (
            "event=non_contiguous_fallback",
            "request_id=r1",
            "reason=assembly_missing_segment",
            "bitmap_version=9",
            "start_block=2",
            "block_count=2",
            "action=recompute",
            "enabled=true",
            "scope=segment",
            "result=fallback",
        ):
            assert field in text
    finally:
        a.close()
        b.close()
