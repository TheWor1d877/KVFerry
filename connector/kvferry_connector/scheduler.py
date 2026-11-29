"""传输调度与撤读（M6，D59/D61/R41/R42）。

期限队列跨请求按剩余时间出队，同请求按块序（前缀深度）；在飞额度按块数计，
并受 pinned 空闲槽数约束。撤读与完成事件可能同时到达，二者用请求级锁串行化：
撤读先改请求状态再扫块表，迟到完成按请求状态丢弃。计时与到期判定都在本模块
完成，不依赖上游调度器（R41）。
"""

from __future__ import annotations

import heapq
import logging
import math
import threading
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from .buffer import PinnedPool, Slot
from .config import TransferConfig
from .state import BlockRecord, BlockState, BlockTable, RequestState

logger = logging.getLogger(__name__)


@dataclass
class ScheduledBlock:
    """期限队列里的块。deadline_ms 是绝对单调时钟毫秒，None 表示不设期限。"""

    block_id: str
    request_id: str
    block_seq: int
    source_node: str
    deadline_ms: int | None
    state: BlockState = BlockState.NOT_SENT


@dataclass(frozen=True)
class AbortEvent:
    """撤读事件（D59），字段供决策记录逐条对账。"""

    request_id: str
    completed_block_ids: frozenset[str]
    prefix_depth: int
    transferred_bytes: int


@dataclass(frozen=True)
class RequestDoneEvent:
    """请求级完成与失败集合（D61），同一块不会同时出现在两个集合。"""

    request_id: str
    completed_block_ids: frozenset[str]
    failed_block_ids: frozenset[str]
    prefix_depth: int
    transferred_bytes: int


class _RequestTrack:
    """请求级状态与集合累计。锁只保护本请求的撤读与完成竞态。"""

    def __init__(self, request_id: str) -> None:
        self.request_id = request_id
        self.lock = threading.Lock()
        self.state = RequestState.REGISTERED
        self.seq_to_block: dict[int, str] = {}
        self.transferred_bytes = 0
        self.abort_emitted = False
        self.done_emitted = False

    def block_ids(self) -> list[str]:
        """按块序返回块 id，前缀深度扫描依赖这个顺序。"""
        return [self.seq_to_block[seq] for seq in sorted(self.seq_to_block)]


# 期限队列入队项：(绝对期限, 块序, 请求 id, 块 id)。块序作同请求内的次序键。
_HeapEntry = tuple[float, int, str, str]


class Scheduler:
    """期限队列、在飞额度与撤读状态的调度器。

    构造参数 cap 是标定产出的在飞块数上限；配置里显式给了 inflight_blocks_cap
    时以配置为准。tick 非阻塞：额度或空闲槽不足时直接返回，由调用方再次驱动。
    """

    def __init__(
        self,
        cfg: TransferConfig,
        table: BlockTable,
        buffer: PinnedPool,
        clock: Callable[[], int],
        send_request: Callable[[ScheduledBlock], None],
        on_abort: Callable[[AbortEvent], None],
        on_request_done: Callable[[RequestDoneEvent], None],
        cap: int,
    ) -> None:
        if cap <= 0:
            raise ValueError(f"cap must be positive, got {cap}")
        # 配置未标定时才用注入值，避免构造参数悄悄覆盖已标定的上限。
        self._cap = cfg.inflight_blocks_cap if cfg.inflight_blocks_cap is not None else cap
        if self._cap <= 0:
            raise ValueError(f"effective inflight cap must be positive, got {self._cap}")
        self._cfg = cfg
        self._table = table
        self._buffer = buffer
        self._clock = clock
        self._send_request = send_request
        self._on_abort = on_abort
        self._on_request_done = on_request_done

        # 队列与额度用一把锁，块状态与请求状态的竞态用各请求自己的锁；
        # 两把锁从不同时持有，避免撤读与调度互相等待。
        self._lock = threading.Lock()
        self._pending: list[_HeapEntry] = []
        self._inflight_heap: list[_HeapEntry] = []
        self._inflight_ids: set[str] = set()
        self._slots: dict[str, Slot] = {}
        self._requests: dict[str, _RequestTrack] = {}
        # 完成与失败回调只带块 id，用它反查所属请求再访问块表。
        self._block_request: dict[str, str] = {}

    # ------------------------------------------------------------------ 入队

    def enqueue(
        self,
        request_id: str,
        blocks: Sequence[ScheduledBlock | tuple],
        source_node: str,
    ) -> None:
        """登记请求的块并进期限队列。

        blocks 每项可以是 ScheduledBlock，也可以是 (block_id, deadline_ms) 或
        (block_id, block_seq, deadline_ms)。二元组的下标即块序，对应 D56 的
        block_ids 数组顺序；同一请求各块期限取同值，块分布在多个来源节点时
        按来源节点拆成多条指令，各条指令 request_id 不变（D56）。
        """
        specs = [
            self._coerce_block(request_id, source_node, item, index)
            for index, item in enumerate(blocks)
        ]
        if not specs:
            return
        seen: set[int] = set()
        for spec in specs:
            if spec.block_seq in seen:
                raise ValueError(
                    f"duplicate block_seq {spec.block_seq} in request {request_id!r}"
                )
            seen.add(spec.block_seq)

        track = self._requests.get(request_id)
        if track is None:
            track = _RequestTrack(request_id)
            self._requests[request_id] = track

        with track.lock:
            if track.state not in (RequestState.REGISTERED, RequestState.FETCHING):
                raise ValueError(
                    f"request {request_id!r} is {track.state.value}, cannot enqueue"
                )
            for spec in specs:
                if spec.block_seq in track.seq_to_block:
                    raise ValueError(
                        f"block_seq {spec.block_seq} already registered "
                        f"for request {request_id!r}"
                    )
                if self._table.get(spec.request_id, spec.block_id) is not None:
                    raise ValueError(
                        f"block {spec.block_id!r} already registered "
                        f"for request {request_id!r}"
                    )
            # 先校验后登记，避免一个坏块让表停在半登记状态。
            for spec in specs:
                self._table.register(
                    spec.request_id,
                    spec.block_id,
                    spec.block_seq,
                    spec.source_node,
                    spec.deadline_ms,
                )
                track.seq_to_block[spec.block_seq] = spec.block_id
                self._block_request[spec.block_id] = spec.request_id
            track.state = RequestState.FETCHING
            earliest = min(
                (spec.deadline_ms for spec in specs if spec.deadline_ms is not None),
                default=None,
            )

        with self._lock:
            for spec in specs:
                heapq.heappush(self._pending, self._entry(spec))

        logger.info(
            "transfer enqueue request_id=%s blocks=%d source_node=%s earliest_deadline_ms=%s",
            request_id,
            len(specs),
            source_node,
            earliest,
        )

    @staticmethod
    def _coerce_block(
        request_id: str,
        source_node: str,
        item: ScheduledBlock | tuple,
        index: int,
    ) -> ScheduledBlock:
        if isinstance(item, ScheduledBlock):
            if item.request_id != request_id:
                raise ValueError(
                    f"block {item.block_id!r} belongs to {item.request_id!r}, "
                    f"not {request_id!r}"
                )
            if item.source_node != source_node:
                raise ValueError(
                    f"block {item.block_id!r} source {item.source_node!r}, "
                    f"not {source_node!r}"
                )
            if item.block_seq < 0:
                raise ValueError(f"block_seq must be non-negative, got {item.block_seq}")
            return item
        if isinstance(item, (tuple, list)):
            if len(item) == 2:
                block_id, deadline_ms = item
                block_seq = index
            elif len(item) == 3:
                block_id, block_seq, deadline_ms = item
            else:
                raise TypeError(
                    "block spec must be (block_id, deadline_ms) or "
                    "(block_id, block_seq, deadline_ms)"
                )
            if not isinstance(block_id, str) or not block_id:
                raise ValueError(f"block id must be a non-empty string, got {block_id!r}")
            if not isinstance(block_seq, int) or block_seq < 0:
                raise ValueError(f"block_seq must be non-negative int, got {block_seq!r}")
            if deadline_ms is not None and not isinstance(deadline_ms, int):
                raise ValueError(f"deadline_ms must be int or None, got {deadline_ms!r}")
            return ScheduledBlock(
                block_id=block_id,
                request_id=request_id,
                block_seq=block_seq,
                source_node=source_node,
                deadline_ms=deadline_ms,
            )
        raise TypeError(f"unsupported block spec {type(item)!r}")

    @staticmethod
    def _entry(spec: ScheduledBlock) -> _HeapEntry:
        # 绝对期限是同一单调时钟下的值，堆顶就是剩余时间最短的块；None 视为
        # 永不到期。块序作次级键，保证同请求同期限时前缀深度小的先出。
        key = math.inf if spec.deadline_ms is None else float(spec.deadline_ms)
        return (key, spec.block_seq, spec.request_id, spec.block_id)

    # ------------------------------------------------------------------ 调度

    def tick(self) -> None:
        """推进一次调度。到期先撤读，再在额度与空闲槽允许时尽量多发块。

        不阻塞：额度或槽不足时返回，测试与调度线程可自行决定下一次驱动时机。
        """
        while True:
            action = self._next_action()
            if action is None:
                return
            kind, value = action
            if kind == "abort":
                self.abort_request(value, "deadline")
            # sent 与 retry 都表示本次已消耗一个队列项，继续看下一个。

    def _next_action(self) -> tuple[str, str] | None:
        with self._lock:
            now = self._clock()
            # 在飞块的期限也要盯：它已拿到额度，但仍可能到期撤读。
            inflight = self._peek_locked(self._inflight_heap, BlockState.INFLIGHT)
            if inflight is not None and self._expired(inflight[1], now):
                return ("abort", inflight[1].request_id)

            pending = self._peek_locked(self._pending, BlockState.NOT_SENT)
            if pending is None:
                return None
            record = pending[1]
            if self._expired(record, now):
                return ("abort", record.request_id)
            # 额度按在飞块数计，同时受空闲槽数约束，实际并发取两者较小值。
            if len(self._inflight_ids) >= self._cap or self._buffer.available() <= 0:
                return None
            slot = self._buffer.acquire()
            if slot is None:
                return None
            heapq.heappop(self._pending)
            heapq.heappush(self._inflight_heap, pending[0])
            self._slots[record.block_id] = slot
            self._inflight_ids.add(record.block_id)

        # 块状态迁移放到请求锁里做，与撤读扫描串行化；两把锁不嵌套。
        track = self._requests[record.request_id]
        sendable = False
        with track.lock:
            if track.state not in (RequestState.ABORTED, RequestState.ENDED):
                current = self._table.get(record.request_id, record.block_id)
                if current is not None and current.state is BlockState.NOT_SENT:
                    self._table.transition(
                        record.request_id, record.block_id, BlockState.INFLIGHT
                    )
                    sendable = True

        if not sendable:
            # 入队后请求已被撤读或结束：归还刚占的额度与槽，不发送。
            self._release_block_resources(record.block_id)
            return ("retry", record.block_id)

        scheduled = ScheduledBlock(
            block_id=record.block_id,
            request_id=record.request_id,
            block_seq=record.block_seq,
            source_node=record.source_node,
            deadline_ms=record.deadline_ms,
            state=BlockState.INFLIGHT,
        )
        logger.debug(
            "transfer dispatch block_id=%s request_id=%s source_node=%s "
            "state_from=%s state_to=%s inflight=%d",
            record.block_id,
            record.request_id,
            record.source_node,
            BlockState.NOT_SENT.value,
            BlockState.INFLIGHT.value,
            len(self._inflight_ids),
        )
        self._send_request(scheduled)
        # 令牌等待或发送阻塞可能跨过期限，发送返回后立刻复判并撤读；
        # 到期判定用注入的单调时钟，不靠睡眠赌时间。
        if record.deadline_ms is not None and self._clock() >= record.deadline_ms:
            self.abort_request(record.request_id, "deadline")
        return ("sent", record.block_id)

    def _peek_locked(
        self, heap: list[_HeapEntry], allowed: BlockState
    ) -> tuple[_HeapEntry, BlockRecord] | None:
        """弹掉已终态或已不在该状态的过期堆项，返回仍有效的堆顶。"""
        while heap:
            entry = heap[0]
            record = self._table.get(entry[2], entry[3])
            if record is None or record.state is not allowed:
                heapq.heappop(heap)
                continue
            return entry, record
        return None

    @staticmethod
    def _expired(record: BlockRecord, now: int) -> bool:
        return record.deadline_ms is not None and now >= record.deadline_ms

    # -------------------------------------------------------------- 完成与失败

    def on_block_done(self, block_id: str, nbytes: int, *, assembled: bool = True) -> None:
        """数据面完成回调：置已收并累计已传字节；同步模式下一并置已装配。

        跨进程异步装配时传 assembled=False：只置已收，槽与额度保留，等装配
        回执经 on_block_assembled 置已装配后才释放并产请求级终态（D56/D64）。
        请求已撤读或已结束时直接丢弃，不改块状态、不写装配区，也不计完成集合。
        """
        if nbytes < 0:
            raise ValueError(f"nbytes must be non-negative, got {nbytes}")
        request_id = self._block_request.get(block_id)
        if request_id is None:
            return
        record = self._table.get(request_id, block_id)
        if record is None:
            return
        track = self._requests.get(record.request_id)
        if track is None:
            return

        done_event: RequestDoneEvent | None = None
        with track.lock:
            if track.state in (RequestState.ABORTED, RequestState.ENDED):
                logger.info(
                    "transfer late completion dropped block_id=%s request_id=%s",
                    block_id,
                    track.request_id,
                )
                return
            current = self._table.get(request_id, block_id)
            if current is None:
                return
            if current.state is BlockState.ASSEMBLED:
                # 重复结束确认按 R42 只累计块字节，不重复计入请求级已传字节。
                self._table.transition(
                    request_id,
                    block_id,
                    BlockState.ASSEMBLED,
                    transferred_bytes=nbytes,
                )
                return
            if current.state not in (BlockState.INFLIGHT, BlockState.RECEIVED):
                return
            if current.state is BlockState.INFLIGHT:
                self._table.transition(
                    request_id,
                    block_id,
                    BlockState.RECEIVED,
                    transferred_bytes=nbytes,
                )
                track.transferred_bytes += nbytes
            else:
                self._table.transition(
                    request_id,
                    block_id,
                    BlockState.RECEIVED,
                    transferred_bytes=nbytes,
                )
            if assembled:
                self._table.transition(request_id, block_id, BlockState.ASSEMBLED)
                if self._all_terminal_locked(track):
                    done_event = self._build_done_locked(track)
                    track.state = RequestState.ENDED
                    track.done_emitted = True

        if assembled:
            self._release_block_resources(block_id)
        logger.info(
            "transfer block done block_id=%s request_id=%s state_from=%s "
            "state_to=%s bytes=%d",
            block_id,
            track.request_id,
            BlockState.INFLIGHT.value,
            BlockState.ASSEMBLED.value if assembled else BlockState.RECEIVED.value,
            nbytes,
        )
        if done_event is not None:
            self._on_request_done(done_event)

    def on_block_assembled(self, request_id: str, block_id: str) -> None:
        """装配完成回执：已收块置已装配，释放额度与槽，必要时产请求级终态。

        重复或迟到的回执不重复释放、不改状态（D64）。
        """
        record = self._table.get(request_id, block_id)
        if record is None:
            return
        track = self._requests.get(request_id)
        if track is None:
            return

        done_event: RequestDoneEvent | None = None
        with track.lock:
            if track.state in (RequestState.ABORTED, RequestState.ENDED):
                return
            current = self._table.get(request_id, block_id)
            if current is None or current.state is not BlockState.RECEIVED:
                return
            self._table.transition(request_id, block_id, BlockState.ASSEMBLED)
            if self._all_terminal_locked(track):
                done_event = self._build_done_locked(track)
                track.state = RequestState.ENDED
                track.done_emitted = True

        self._release_block_resources(block_id)
        logger.info(
            "transfer block assembled block_id=%s request_id=%s state_from=%s "
            "state_to=%s",
            block_id,
            request_id,
            BlockState.RECEIVED.value,
            BlockState.ASSEMBLED.value,
        )
        if done_event is not None:
            self._on_request_done(done_event)

    def on_block_failed(self, block_id: str, reason: str) -> None:
        """块失败回调：置失败、释放资源，必要时产请求级集合事件。"""
        request_id = self._block_request.get(block_id)
        if request_id is None:
            return
        record = self._table.get(request_id, block_id)
        if record is None:
            return
        track = self._requests.get(record.request_id)
        if track is None:
            return

        done_event: RequestDoneEvent | None = None
        with track.lock:
            if track.state in (RequestState.ABORTED, RequestState.ENDED):
                return
            current = self._table.get(request_id, block_id)
            if current is None or current.state in (
                BlockState.ASSEMBLED,
                BlockState.FAILED,
            ):
                return
            self._table.transition(request_id, block_id, BlockState.FAILED)
            if self._all_terminal_locked(track):
                done_event = self._build_done_locked(track)
                track.state = RequestState.ENDED
                track.done_emitted = True

        self._release_block_resources(block_id)
        logger.warning(
            "transfer block failed block_id=%s request_id=%s state_to=%s result=%s",
            block_id,
            track.request_id,
            BlockState.FAILED.value,
            reason,
        )
        if done_event is not None:
            self._on_request_done(done_event)

    # ------------------------------------------------------------------ 撤读

    def abort_request(self, request_id: str, reason: str = "deadline") -> None:
        """撤读整个请求，产出 D59 撤读事件与 D61 请求级集合。

        重复撤读幂等；请求已结束时不产事件。已装配块收进完成集合，未发起、已收
        未装配与在飞块置失败并归还额度与槽。
        """
        track = self._requests.get(request_id)
        if track is None:
            return

        abort_event: AbortEvent | None = None
        done_event: RequestDoneEvent | None = None
        to_release: list[str] = []
        with track.lock:
            if track.abort_emitted or track.state in (
                RequestState.ABORTED,
                RequestState.ENDED,
            ):
                return
            track.state = RequestState.ABORTED
            for block_id in track.block_ids():
                record = self._table.get(request_id, block_id)
                if record is None:
                    continue
                if record.state in (BlockState.ASSEMBLED, BlockState.FAILED):
                    continue
                if record.state in (BlockState.INFLIGHT, BlockState.RECEIVED):
                    to_release.append(block_id)
                self._table.transition(request_id, block_id, BlockState.FAILED)
            snapshot = self._table.snapshot(request_id)
            abort_event = AbortEvent(
                request_id=request_id,
                completed_block_ids=snapshot.completed_block_ids,
                prefix_depth=snapshot.prefix_depth,
                transferred_bytes=track.transferred_bytes,
            )
            done_event = RequestDoneEvent(
                request_id=request_id,
                completed_block_ids=snapshot.completed_block_ids,
                failed_block_ids=snapshot.failed_block_ids,
                prefix_depth=snapshot.prefix_depth,
                transferred_bytes=track.transferred_bytes,
            )
            track.abort_emitted = True
            track.done_emitted = True

        for block_id in to_release:
            self._release_block_resources(block_id)

        logger.warning(
            "transfer abort request_id=%s reason=%s completed=%d failed=%d "
            "prefix_depth=%d bytes=%d",
            request_id,
            reason,
            len(abort_event.completed_block_ids),
            len(done_event.failed_block_ids),
            abort_event.prefix_depth,
            abort_event.transferred_bytes,
        )
        self._on_abort(abort_event)
        self._on_request_done(done_event)

    # ------------------------------------------------------------------ 判定

    def request_done(self, request_id: str) -> bool:
        """请求是否可上报：全部块终态且未撤读，或已撤读且撤读事件已产出。"""
        track = self._requests.get(request_id)
        if track is None:
            return False
        with track.lock:
            if track.state is RequestState.ABORTED:
                return track.abort_emitted
            if track.state is RequestState.ENDED:
                return True
            return self._all_terminal_locked(track)

    # ------------------------------------------------------------------ 内部

    def _all_terminal_locked(self, track: _RequestTrack) -> bool:
        for block_id in track.block_ids():
            record = self._table.get(track.request_id, block_id)
            if record is None or record.state not in (
                BlockState.ASSEMBLED,
                BlockState.FAILED,
            ):
                return False
        return True

    def _build_done_locked(self, track: _RequestTrack) -> RequestDoneEvent:
        snapshot = self._table.snapshot(track.request_id)
        return RequestDoneEvent(
            request_id=track.request_id,
            completed_block_ids=snapshot.completed_block_ids,
            failed_block_ids=snapshot.failed_block_ids,
            prefix_depth=snapshot.prefix_depth,
            transferred_bytes=track.transferred_bytes,
        )

    def _release_block_resources(self, block_id: str) -> None:
        """归还一个块的额度与槽。重复调用安全，槽只释放一次。"""
        with self._lock:
            self._inflight_ids.discard(block_id)
            self._block_request.pop(block_id, None)
            slot = self._slots.pop(block_id, None)
            if slot is not None:
                self._buffer.release(slot)