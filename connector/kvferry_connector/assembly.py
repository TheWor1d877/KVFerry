"""接收端装配：数据帧收进 pinned 槽、校验、拷入 HBM 并回结束确认。

对应 D56/D58 与 8.1 的「数据帧与缓冲」。只处理数据帧，不做调度与撤读；日志里
块状态前后值固定为 inflight→completed/failed，真实迁移由上层用 BlockTable 驱动。

完成事件分两级（D56）：数据面完成在数据帧收满校验通过、回 ok 之后；装配完成在
worker 把槽内数据拷进 HBM 之后。单进程同步拷贝两级同时发生，只发装配完成一级；
跨进程异步拷贝时以 defer_slot_release 打开两段式，装配完成由 worker 侧的拷贝
回调调用 complete_assembly 触发，槽在那一刻才回池（R48/D64）。
"""

from __future__ import annotations

import logging
import socket
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass

from .buffer import PinnedPool, SlotState
from .frame import (
    FRAME_ACK,
    FRAME_DATA,
    FRAME_HEADER_SIZE,
    RESULT_FAILED,
    RESULT_OK,
    Frame,
    FrameTooLargeError,
    _parse_header,
    crc32c,
    encode,
)

logger = logging.getLogger(__name__)


def _now_ms() -> int:
    return int(time.monotonic() * 1000)


@dataclass(frozen=True)
class BlockCompleteEvent:
    """块完成事件（D56）。时刻取传输引擎单调时钟毫秒。

    stage 取 data 表示数据面完成，assembled 表示 worker 已把数据拷进 HBM。
    两段式（D64）下 slot_index 携带数据落进的槽序号、nbytes 携带块字节，
    供接收端换算槽偏移并推进块状态；单段式两字段为缺省值。
    """

    block_id: str
    completed_at_ms: int
    stage: str = "assembled"
    slot_index: int | None = None
    nbytes: int = 0


class _SegmentLedger:
    """单块段账本（D149）：同块各层段复用同一装配槽位，段号记就绪集合。

    slot 是块槽（调度出队预占槽复用或池自取）；received 记已收段号；
    discarded 置位后（R91 段失败即块失败，块已并入失败集合）后续在飞段
    读掉丢弃不再记账。
    """

    __slots__ = ("slot", "received", "discarded")

    def __init__(self, slot: object) -> None:
        self.slot = slot
        self.received: set[int] = set()
        self.discarded = False


class FailureReason:
    """段与整请求回退原因（D267）：九个取值，失败段只取其中之一。"""

    LOOKUP_FAILED = "lookup_failed"
    LOOKUP_TIMEOUT = "lookup_timeout"
    BITMAP_VERSION_MISMATCH = "bitmap_version_mismatch"
    BITMAP_STALE = "bitmap_stale"
    TRANSFER_FAILED = "transfer_failed"
    DEADLINE_EXPIRED = "deadline_expired"
    ASSEMBLY_MISSING_SEGMENT = "assembly_missing_segment"
    INPUT_BITMAP_MISMATCH = "input_bitmap_mismatch"
    VERSION_MISMATCH = "version_mismatch"

    ALL = frozenset(
        {
            LOOKUP_FAILED,
            LOOKUP_TIMEOUT,
            BITMAP_VERSION_MISMATCH,
            BITMAP_STALE,
            TRANSFER_FAILED,
            DEADLINE_EXPIRED,
            ASSEMBLY_MISSING_SEGMENT,
            INPUT_BITMAP_MISMATCH,
            VERSION_MISMATCH,
        }
    )


@dataclass(frozen=True)
class FailedSegment:
    """失败段（D267）：段范围与原因，动作按重算处理，已取回块不回滚。"""

    start_block: int
    block_count: int
    reason: str


@dataclass(frozen=True)
class FallbackDecision:
    """回退决策（D267）：scope 取 segment 或 request，failed 为失败段集合，
    retained 为回退时保留的已取回段。"""

    scope: str
    failed: tuple[FailedSegment, ...] = ()
    retained: tuple[object, ...] = ()


@dataclass(frozen=True)
class SegmentAssembly:
    """一段的装配视图（D267）：动作、是否齐、缺失块号与是否已完整取回。"""

    start_block: int
    block_count: int
    action: str
    ready: bool
    missing_blocks: tuple[int, ...] = ()


@dataclass(frozen=True)
class NonContiguousAssemblyPlan:
    """非连续装配计划（D267）：逐段装配视图与回退决策。

    segments 与输入段同序；fallback 为空表示无回退；retained 是已完整取回
    且可保留的段。
    """

    segments: tuple[SegmentAssembly, ...] = ()
    fallback: FallbackDecision | None = None
    retained: tuple[SegmentAssembly, ...] = ()


def _segment_field(segment: object, name: str, default: object = None) -> object:
    """取段字段：接受映射、带属性对象或二元组。"""
    if isinstance(segment, Mapping):
        return segment.get(name, default)
    if hasattr(segment, name):
        return getattr(segment, name)
    if name == "start_block" and isinstance(segment, (tuple, list)) and segment:
        return segment[0]
    if name == "block_count" and isinstance(segment, (tuple, list)) and len(segment) > 1:
        return segment[1]
    return default


def _segment_action(segment: object) -> str:
    """归一化段动作（D264）：只输出 retrieve 或 recompute。"""
    action = _segment_field(segment, "action", "retrieve")
    if isinstance(action, str):
        return "retrieve" if action.strip().lower() in (
            "retrieve",
            "segment_action_retrieve",
            "1",
        ) else "recompute"
    try:
        return "retrieve" if int(action) == 1 else "recompute"
    except (TypeError, ValueError):
        return "recompute"


def _bitmap_resident(bitmap: bytes, block_no: int) -> bool:
    """读位图第 block_no 位，字节内低位在前（D262）。"""
    if block_no < 0:
        return False
    index = block_no // 8
    if index >= len(bitmap):
        return False
    return bitmap[index] & (1 << (block_no % 8)) != 0


def _log_fallback(
    scope: str,
    failed: tuple[FailedSegment, ...],
    bitmap_version: int,
    request_id: str,
) -> None:
    """回退事件（D272）：字段齐全，不改业务状态。"""
    first = failed[0] if failed else None
    logger.warning(
        "event=non_contiguous_fallback t_ms=%d request_id=%s reason=%s "
        "bitmap_version=%d start_block=%d block_count=%d action=recompute "
        "vllm_version=%s ext_version=%s enabled=true scope=%s result=fallback",
        _now_ms(),
        request_id or "",
        first.reason if first is not None else "assembly_missing_segment",
        int(bitmap_version),
        first.start_block if first is not None else 0,
        first.block_count if first is not None else 0,
        "",
        "",
        scope,
    )


def mark_segment_failed(segment: object, reason: str) -> FailedSegment:
    """把段标为失败（D267）：动作改重算，返回带原因与段范围的 FailedSegment。"""
    if reason not in FailureReason.ALL:
        raise ValueError(f"unknown failure reason: {reason!r}")
    return FailedSegment(
        start_block=int(_segment_field(segment, "start_block", 0)),
        block_count=int(_segment_field(segment, "block_count", 0)),
        reason=reason,
    )


def plan_non_contiguous_assembly(
    segments: Sequence[object],
    assembled_blocks: Sequence[int] | set[int],
    *,
    bitmap: bytes = b"",
    bitmap_blocks: int = 0,
    input_blocks: Sequence[int] | None = None,
    bitmap_version: int = 0,
    request_id: str = "",
) -> NonContiguousAssemblyPlan:
    """按段检查取回块是否齐（D267）：齐段保留，缺块段回退重算。

    输入与位图不一致（位图长度不符、输入块集合与位图驻留集合不符）时整请求
    回退；全部取回段都未组装出任何块时整请求回退；其余缺段按段回退。回退
    只改动作，不移除已取回块。重算段由本地 prefill 填充，计划里动作记
    recompute。本函数只做装配账本判定，不写 HBM。
    """
    assembled = {int(block) for block in assembled_blocks}
    if bitmap_blocks < 0 or len(bitmap) != (bitmap_blocks + 7) // 8:
        failed = tuple(mark_segment_failed(seg, FailureReason.INPUT_BITMAP_MISMATCH) for seg in segments)
        _log_fallback("request", failed, bitmap_version, request_id)
        return NonContiguousAssemblyPlan(
            fallback=FallbackDecision("request", failed)
        )
    if input_blocks is not None:
        expected = tuple(
            block for block in range(bitmap_blocks) if _bitmap_resident(bitmap, block)
        )
        if set(int(block) for block in input_blocks) != set(expected):
            failed = tuple(
                mark_segment_failed(seg, FailureReason.INPUT_BITMAP_MISMATCH)
                for seg in segments
            )
            _log_fallback("request", failed, bitmap_version, request_id)
            return NonContiguousAssemblyPlan(
                fallback=FallbackDecision("request", failed)
            )

    views: list[SegmentAssembly] = []
    retained: list[SegmentAssembly] = []
    retrieve_views: list[SegmentAssembly] = []
    for segment in segments:
        start = int(_segment_field(segment, "start_block", 0))
        count = int(_segment_field(segment, "block_count", 0))
        action = _segment_action(segment)
        if action != "retrieve":
            views.append(SegmentAssembly(start, count, "recompute", True))
            continue
        expected = tuple(range(start, start + max(count, 0)))
        missing = tuple(block for block in expected if block not in assembled)
        view = SegmentAssembly(start, count, "retrieve", not missing, missing)
        views.append(view)
        retrieve_views.append(view)
        if not missing:
            retained.append(view)

    if retrieve_views and not any(
        len(view.missing_blocks) < view.block_count for view in retrieve_views
    ):
        # 所有取回段一块都未组装：整请求回退（D267）。
        failed = tuple(
            mark_segment_failed(
                {
                    "start_block": view.start_block,
                    "block_count": view.block_count,
                },
                FailureReason.ASSEMBLY_MISSING_SEGMENT,
            )
            for view in retrieve_views
        )
        _log_fallback("request", failed, bitmap_version, request_id)
        return NonContiguousAssemblyPlan(
            tuple(views), FallbackDecision("request", failed, tuple(retained))
        )

    failed_views = [view for view in retrieve_views if view.missing_blocks]
    if not failed_views:
        return NonContiguousAssemblyPlan(tuple(views), None, tuple(retained))
    failed = tuple(
        mark_segment_failed(
            {"start_block": view.start_block, "block_count": view.block_count},
            FailureReason.ASSEMBLY_MISSING_SEGMENT,
        )
        for view in failed_views
    )
    _log_fallback("segment", failed, bitmap_version, request_id)
    return NonContiguousAssemblyPlan(
        tuple(views), FallbackDecision("segment", failed, tuple(retained))
    )


class Assembly:
    """数据帧接收装配器。

    copy_to_hbm(slot_view, block_id, offset) 由上层注入，负责把槽里的字节拷进
    HBM 装配区；on_complete(event) 接收块完成事件。装配器自身不持有 GPU 或网络
    资源，槽池与 socket 都由调用方提供。

    defer_slot_release 为 True 时进入两段式：收满校验后只发数据面完成并保留槽
    占用，等 worker 侧拷贝完成后调用 complete_assembly 释放槽并发装配完成事件。

    层段形态（num_layers > 1，D149）：请求帧按层段寻址（D146），数据帧载荷是
    块内单层段字节；同块各段按块内相对偏移写进同一槽位，段账本按（块，段号）
    记就绪，段收齐才构成块级数据面完成。段号由帧偏移本地推导：注入
    block_offset_of 时段内相对偏移 = 帧偏移 − 块 lookup 偏移，未注入时帧偏移
    即块内相对偏移（测试与单进程装置口径）。段失败经 on_segment_failed 上报
    （R91 段失败即块级失败），失败块的后续在飞段读掉丢弃。

    等待侧段提前写经 segment_received/segment_view 读段账本就绪集合与槽视图
    切片（D149）：段就绪即写段记账，不等块内全部段收齐；段收齐清账或块失败
    后段查询关闭，块级取数由调用方经块状态与整块字节兜底。
    """

    def __init__(
        self,
        pool: PinnedPool,
        copy_to_hbm: Callable[[memoryview, str, int], None],
        on_complete: Callable[[BlockCompleteEvent], None],
        *,
        on_data_complete: Callable[[BlockCompleteEvent], None] | None = None,
        on_assembly_complete: Callable[[BlockCompleteEvent], None] | None = None,
        defer_slot_release: bool = False,
        slot_provider: Callable[[str], object | None] | None = None,
        num_layers: int = 1,
        block_offset_of: Callable[[str], int] | None = None,
        block_bases_of: Callable[[str], Sequence[int]] | None = None,
        block_id_of_base: Callable[[str, int], str] | None = None,
        on_segment_failed: Callable[[str, int, str], None] | None = None,
        on_segment_assembled: Callable[[str, str, int], None] | None = None,
    ) -> None:
        self._pool = pool
        self._copy_to_hbm = copy_to_hbm
        self._on_complete = on_complete
        self._on_data_complete = on_data_complete
        self._on_assembly_complete = on_assembly_complete
        self._defer_slot_release = defer_slot_release
        # 槽位来源（D63/D64）：调度侧出队时已向池 acquire 预占块槽并记账本，
        # 接收侧取数据帧时经此回调复用同一槽。不注入时退回池 acquire（测试与
        # 单段式装置口径）。同块双占会把有效槽数压到一半：出队占一半、接收再
        # 占一半，块数超过池半量时首批就 slot_unavailable。
        self._slot_provider = slot_provider
        # 槽所有权：注入预占槽来源时槽由调度侧账本持有并统一归还，装配中心
        # 任何路径都不释放（否则与调度侧 _release_block_resources 双释放，
        # 实测 slot already idle）；未注入时装配中心自取自还。
        self._owns_slot = slot_provider is None
        # 两段式下已收未装配的块到槽的映射，装配回执按块 id 释放（D64）。
        self._pending_slots: dict[str, object] = {}
        # 层段形态（D149）：段账本只在多层启用，单层走整块既有路径。
        self._num_layers = max(int(num_layers), 1)
        self._layer_bytes = pool.block_bytes // self._num_layers
        self._block_offset_of = block_offset_of
        # 多分片布局的帧只带逻辑块哈希（分片两段不进帧），单值偏移查不到
        # 分片槽位；按块登记全部分片槽基址，接收时用时序区间反查。
        self._block_bases_of = block_bases_of
        # 槽基址到分片块 id 的反查：帧只带逻辑哈希，槽账本与调度记账要分片 id。
        self._block_id_of_base = block_id_of_base
        self._on_segment_failed = on_segment_failed
        self._on_segment_assembled = on_segment_assembled
        self._segments: dict[str, _SegmentLedger] = {}

    def set_slot_provider(
        self, provider: Callable[[str], object | None] | None
    ) -> None:
        """装配中心与调度器装配顺序解耦时后置注入槽来源（D63/D64）。"""
        self._slot_provider = provider
        self._owns_slot = provider is None

    def receive_data(
        self, sock: socket.socket, request_id: str, source_node: str
    ) -> bool:
        """接收并装配一条数据帧，成功返回 True，失败返回 False。

        越界长度无法安全丢弃未知大小的数据，关闭连接并抛 FrameTooLargeError；
        无空闲槽时数据帧已完整到达，读掉数据区丢弃后回 failed，连接仍可继续；
        半块与 CRC 不符读满后丢弃并回 failed。失败路径都不调用 copy_to_hbm，
        也不产生完成事件。层段形态下段收齐才产生块级完成事件。
        """
        head = _recv_exact(sock, FRAME_HEADER_SIZE)
        frame_type, _result, block_id, offset, length, crc = _parse_header(head)
        if frame_type != FRAME_DATA:
            raise ValueError(f"expected data frame, got type {frame_type}")

        if length > self._pool.block_bytes:
            # 长度越界时无法安全丢弃未知大小的数据，关闭连接并停止解析，
            # 避免残留字节把下一帧解析错位。
            self._log(request_id, block_id, source_node, 0, "failed", "too_large")
            sock.close()
            raise FrameTooLargeError(
                f"frame length {length} exceeds block_bytes {self._pool.block_bytes}"
            )

        if self._num_layers > 1:
            return self._receive_segment(
                sock, request_id, source_node, block_id, offset, length, crc
            )

        slot = (
            self._slot_provider(block_id)
            if self._slot_provider is not None
            else self._pool.acquire()
        )
        if slot is None:
            # 池满时数据帧已完整到达，读掉数据区丢弃，回 failed 后连接仍可继续；
            # 背压与等待由调度层负责。
            if length:
                _recv_exact(sock, length)
            self._send_ack(sock, block_id, RESULT_FAILED)
            self._log(
                request_id,
                block_id,
                source_node,
                length,
                "failed",
                "slot_unavailable",
            )
            return False

        got = self._pool.recv_into(slot, sock, length)
        if got != length:
            # 半块：槽里字节不完整，丢弃槽，绝不拷进装配区。
            if self._owns_slot:
                self._pool.release(slot)
            self._send_ack(sock, block_id, RESULT_FAILED)
            self._log(request_id, block_id, source_node, got, "failed", "short")
            return False

        payload = slot.view[:length]
        if crc32c(payload) != crc:
            # 帧解码已校验的 CRC 在 recv_into 路径上要重新算一遍，不符即丢弃。
            if self._owns_slot:
                self._pool.release(slot)
            self._send_ack(sock, block_id, RESULT_FAILED)
            self._log(request_id, block_id, source_node, got, "failed", "crc_mismatch")
            return False

        if self._defer_slot_release:
            # 两段式：拷贝由 worker 从共享中转区完成；接收端只记已收并保留槽。
            self._pending_slots[block_id] = slot
            self._send_ack(sock, block_id, RESULT_OK)
            now_ms = time.monotonic_ns() // 1_000_000
            if self._on_data_complete is not None:
                self._on_data_complete(
                    BlockCompleteEvent(
                        block_id=block_id,
                        completed_at_ms=now_ms,
                        stage="data",
                        slot_index=slot.index,
                        nbytes=length,
                    )
                )
            self._log(request_id, block_id, source_node, length, "completed", "ok")
            return True

        self._copy_to_hbm(payload, block_id, offset)
        if self._owns_slot:
            self._pool.mark_copied(slot)
        self._send_ack(sock, block_id, RESULT_OK)
        event = BlockCompleteEvent(
            block_id=block_id,
            completed_at_ms=time.monotonic_ns() // 1_000_000,
        )
        self._on_complete(event)
        self._log(request_id, block_id, source_node, length, "completed", "ok")
        return True

    def _receive_segment(
        self,
        sock: socket.socket,
        request_id: str,
        source_node: str,
        block_id: str,
        offset: int,
        length: int,
        crc: int,
    ) -> bool:
        """层段接收（D149）：段按块内相对偏移写进同块槽位，段收齐才算块完成。"""
        # 帧里的块 id 只带逻辑哈希（D58/D312）；多分片布局的槽账本、槽预占与
        # 调度记账都按分片块 id 登记，这里按槽基址解析回分片块 id，回执仍用
        # 帧里的原 id。
        wire_id = block_id
        # 段寻址本地推导（D146/D148）：帧偏移换算块内相对偏移再推段号。
        base = self._block_offset_of(block_id) if self._block_offset_of else None
        if base is None and self._block_bases_of is not None:
            # 多分片布局：按帧偏移落在哪个分片槽区间反查基址（同块两片
            # 基址不同，单值查表取不到；帧本身不带分片下标）。
            span = self._pool.block_bytes
            bases = [
                value
                for value in self._block_bases_of(block_id)
                if value <= offset < value + span
            ]
            if bases:
                base = max(bases)
        if base is not None and self._block_id_of_base is not None:
            block_id = self._block_id_of_base(wire_id, base) or wire_id
        rel = offset - base if base is not None else offset
        if (
            length == 0
            or length > self._layer_bytes
            or rel < 0
            or rel % self._layer_bytes != 0
            or rel + length > self._pool.block_bytes
        ):
            if length:
                _recv_exact(sock, length)
            self._send_ack(sock, wire_id, RESULT_FAILED)
            self._log(
                request_id, block_id, source_node, length, "failed", "bad_segment"
            )
            self._segment_failed(request_id, block_id, rel, "bad_segment")
            return False

        ledger = self._segments.get(block_id)
        if ledger is not None and ledger.discarded:
            # R91 块已失败即时上报，后续在飞段照常到达但不记账不拷贝。
            if length:
                _recv_exact(sock, length)
            self._send_ack(sock, wire_id, RESULT_FAILED)
            self._log(request_id, block_id, source_node, length, "failed", "discarded")
            return False

        if ledger is None:
            slot = (
                self._slot_provider(block_id)
                if self._slot_provider is not None
                else self._pool.acquire()
            )
            if slot is None:
                if length:
                    _recv_exact(sock, length)
                self._send_ack(sock, wire_id, RESULT_FAILED)
                self._log(
                    request_id,
                    block_id,
                    source_node,
                    length,
                    "failed",
                    "slot_unavailable",
                )
                self._segment_failed(request_id, block_id, rel, "slot_unavailable")
                return False
            ledger = _SegmentLedger(slot)
            self._segments[block_id] = ledger
        slot = ledger.slot

        layer_no = rel // self._layer_bytes
        got = self._pool.recv_into(slot, sock, length, offset=rel, mark_ready=False)
        if got != length:
            # 半段：字节不完整，段失败按块级失败上报（R91），槽随块级清账释放。
            self._send_ack(sock, wire_id, RESULT_FAILED)
            self._log(request_id, block_id, source_node, got, "failed", "short")
            self._segment_failed(request_id, block_id, rel, "short")
            return False

        payload = slot.view[rel : rel + length]
        if crc32c(payload) != crc:
            # 段 CRC 不符按块级失败上报（R91），槽随块级清账释放。
            self._send_ack(sock, wire_id, RESULT_FAILED)
            self._log(request_id, block_id, source_node, got, "failed", "crc_mismatch")
            self._segment_failed(request_id, block_id, rel, "crc_mismatch")
            return False

        if layer_no not in ledger.received:
            ledger.received.add(layer_no)
            if self._on_segment_assembled is not None:
                self._on_segment_assembled(request_id, block_id, layer_no)

        if len(ledger.received) < self._num_layers:
            # 段未收齐：不产生块级完成事件，等待剩余段。
            self._send_ack(sock, wire_id, RESULT_OK)
            self._log(request_id, block_id, source_node, length, "received", "ok")
            return True

        # 段收齐构成块级数据面完成（D149）：槽内已是整块字节，走既有两级
        # 完成事件链，槽生命周期与整块形态一致。
        self._segments.pop(block_id, None)
        slot.filled = self._pool.block_bytes
        slot.state = SlotState.READY_TO_COPY
        if self._defer_slot_release:
            self._pending_slots[block_id] = slot
            self._send_ack(sock, wire_id, RESULT_OK)
            now_ms = time.monotonic_ns() // 1_000_000
            if self._on_data_complete is not None:
                self._on_data_complete(
                    BlockCompleteEvent(
                        block_id=block_id,
                        completed_at_ms=now_ms,
                        stage="data",
                        slot_index=slot.index,
                        nbytes=self._pool.block_bytes,
                    )
                )
            self._log(
                request_id,
                block_id,
                source_node,
                self._pool.block_bytes,
                "completed",
                "ok",
            )
            return True

        self._copy_to_hbm(slot.view[: self._pool.block_bytes], block_id, 0)
        if self._owns_slot:
            self._pool.mark_copied(slot)
        self._send_ack(sock, wire_id, RESULT_OK)
        event = BlockCompleteEvent(
            block_id=block_id,
            completed_at_ms=time.monotonic_ns() // 1_000_000,
        )
        self._on_complete(event)
        self._log(
            request_id, block_id, source_node, self._pool.block_bytes, "completed", "ok"
        )
        return True

    def _segment_failed(
        self, request_id: str, block_id: str, rel: int, reason: str
    ) -> None:
        """段失败上报（R91 段失败即块级失败）：段号非法时按 -1 记。"""
        if self._on_segment_failed is None:
            return
        layer_no = rel // self._layer_bytes if rel >= 0 else -1
        self._on_segment_failed(request_id, block_id, layer_no, reason)

    def segment_received(self, block_id: str, layer_no: int) -> bool:
        """段就绪查询（D149）：读段账本就绪集合，供等待侧按段提前写。

        段账本不在映射（块未开始收或段收齐已清账）或已并入失败（R91）时
        返回 False，块级取数由调用方经块状态与整块字节兜底。
        """
        ledger = self._segments.get(block_id)
        if ledger is None or ledger.discarded:
            return False
        return layer_no in ledger.received

    def segment_view(self, block_id: str, layer_no: int) -> memoryview | None:
        """段数据切片（D149）：槽视图按块内相对偏移 × _layer_bytes 切出
        单层段字节。段未就绪、槽已随块级清账释放或块已失败时返回 None。
        """
        ledger = self._segments.get(block_id)
        if ledger is None or ledger.discarded or ledger.slot is None:
            return None
        if layer_no not in ledger.received:
            return None
        rel = layer_no * self._layer_bytes
        return ledger.slot.view[rel : rel + self._layer_bytes]

    def complete_assembly(
        self,
        request_id: str,
        block_id: str,
        *,
        segments: Sequence[object] | None = None,
        assembled_blocks: Sequence[int] | set[int] | None = None,
        block_number: int | None = None,
        bitmap: bytes = b"",
        bitmap_blocks: int = 0,
        input_blocks: Sequence[int] | None = None,
        bitmap_version: int = 0,
    ) -> bool:
        """worker 侧拷贝完成后按请求与块调用：释放槽并发装配完成事件（D64）。

        账本键取块 id；已并入失败或重复回执的块不在此映射里，返回 False 由
        调用方按迟到事件忽略。

        段信息（D267）由完成事件或 binding 提供时，先按段核账：取回块齐的段
        保留并走上面既有完成逻辑，当前块落在缺块段或整请求回退范围时改走
        既有失败出口（discard 释放槽，on_segment_failed 上报），已取回段不
        回滚。没有段信息（segments 为空或未提供已组装块集合）时行为与既有
        路径完全一致。
        """
        slot = self._pending_slots.get(block_id)
        if slot is None:
            return False
        if segments and assembled_blocks is not None:
            plan = plan_non_contiguous_assembly(
                segments,
                assembled_blocks,
                bitmap=bitmap,
                bitmap_blocks=bitmap_blocks,
                input_blocks=input_blocks,
                bitmap_version=bitmap_version,
                request_id=request_id,
            )
            if plan.fallback is not None:
                number = self._block_number_of(block_id, block_number)
                if self._in_fallback_scope(number, plan.fallback):
                    reason = self._fallback_reason(number, plan.fallback)
                    # 失败段改重算：槽按既有 discard 回池，失败按既有段上报回调
                    # 通知调度侧；已取回段的回执不受影响。
                    self.discard(request_id, block_id)
                    if self._on_segment_failed is not None:
                        self._on_segment_failed(request_id, block_id, -1, reason)
                    return False
        self._pending_slots.pop(block_id, None)
        if self._owns_slot:
            self._pool.mark_copied(slot)  # type: ignore[arg-type]
        if self._on_assembly_complete is not None:
            self._on_assembly_complete(
                BlockCompleteEvent(
                    block_id=block_id,
                    completed_at_ms=time.monotonic_ns() // 1_000_000,
                    stage="assembled",
                )
            )
        return True

    @staticmethod
    def _block_number_of(block_id: str, block_number: int | None) -> int | None:
        """块号来源：调用方显式给出优先，否则按纯数字块 id 兜底。"""
        if block_number is not None:
            return int(block_number)
        try:
            return int(block_id)
        except (TypeError, ValueError):
            return None

    @classmethod
    def _in_fallback_scope(
        cls, block_number: int | None, fallback: FallbackDecision
    ) -> bool:
        """当前块是否落在回退范围：整请求回退覆盖全部块，段回退只覆盖失败段。"""
        if fallback.scope == "request":
            return True
        number = block_number
        if number is None:
            return False
        return any(
            failed.start_block <= number < failed.start_block + failed.block_count
            for failed in fallback.failed
        )

    @classmethod
    def _fallback_reason(cls, block_number: int | None, fallback: FallbackDecision) -> str:
        """当前块所属失败段的原因；整请求回退取首个失败段原因。"""
        if block_number is not None:
            for failed in fallback.failed:
                if (
                    failed.start_block
                    <= block_number
                    < failed.start_block + failed.block_count
                ):
                    return failed.reason
        if fallback.failed:
            return fallback.failed[0].reason
        return FailureReason.ASSEMBLY_MISSING_SEGMENT

    def discard(self, request_id: str, block_id: str) -> bool:
        """失败或撤读路径释放已收块占用的槽（D64）。

        块并入失败集合后装配回执不会再到来，槽在登记映射里直接丢弃回池；
        不在映射里的块返回 False 由调用方按无槽占用忽略。层段形态下同时
        清段账本：槽归调度侧账本（slot_provider 形态）时只标记段放弃，后续
        在飞段读掉丢弃；装配中心自取槽（单段式装置）时释放回池。
        """
        slot = self._pending_slots.pop(block_id, None)
        released = False
        if slot is not None:
            if self._owns_slot:
                self._pool.release(slot)  # type: ignore[arg-type]
            released = True
        ledger = self._segments.pop(block_id, None)
        if ledger is not None:
            # 段账本的槽：调度侧形态槽由 _release_block_resources 统一释放，
            # 装配中心不重复释放；自有槽（acquire 路径）在此回池。
            if self._owns_slot:
                self._pool.release(ledger.slot)  # type: ignore[arg-type]
                released = True
            else:
                # 调度侧槽：标记放弃让后续在飞段读掉丢弃（R91 在飞段照常完成）。
                self._segments[block_id] = ledger
                ledger.discarded = True
                ledger.slot = None
        return released

    def plan_non_contiguous(
        self,
        segments: Sequence[object],
        assembled_blocks: Sequence[int] | set[int],
        *,
        bitmap: bytes = b"",
        bitmap_blocks: int = 0,
        input_blocks: Sequence[int] | None = None,
        bitmap_version: int = 0,
        request_id: str = "",
    ) -> NonContiguousAssemblyPlan:
        """按段装配计划（D267）：委托模块级判定，供 worker 侧装配前检查。

        取回段齐则保留，缺块段回退重算；重算段由本地 prefill 填充。HBM 写入
        仍走既有 copy_to_hbm 与装配回执，本方法只产出段级判定与回退决策。
        """
        return plan_non_contiguous_assembly(
            segments,
            assembled_blocks,
            bitmap=bitmap,
            bitmap_blocks=bitmap_blocks,
            input_blocks=input_blocks,
            bitmap_version=bitmap_version,
            request_id=request_id,
        )

    def _send_ack(self, sock: socket.socket, block_id: str, result: int) -> None:
        sock.sendall(encode(Frame(type=FRAME_ACK, result=result, block_id=block_id)))

    def _log(
        self,
        request_id: str,
        block_id: str,
        source_node: str,
        nbytes: int,
        state_to: str,
        result: str,
    ) -> None:
        log = logger.info if state_to == "completed" else logger.warning
        log(
            "assembly block request_id=%s block_id=%s source_node=%s "
            "state_from=%s state_to=%s bytes=%d result=%s",
            request_id,
            block_id,
            source_node,
            "inflight",
            state_to,
            nbytes,
            result,
        )


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    """读满 size 字节定长头，断线时抛 ConnectionError。"""
    chunks: list[bytes] = []
    got = 0
    while got < size:
        chunk = sock.recv(size - got)
        if not chunk:
            raise ConnectionError(f"connection closed after {got} of {size} bytes")
        chunks.append(chunk)
        got += len(chunk)
    return b"".join(chunks)
