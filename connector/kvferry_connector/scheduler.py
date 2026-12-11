"""传输调度与撤读（D59/D61/R41/R42）。

期限队列跨请求按剩余时间出队，同请求按块序（前缀深度）；在飞额度按块数计，
并受 pinned 空闲槽数约束。撤读与完成事件可能同时到达，二者用请求级锁串行化：
撤读先改请求状态再扫块表，迟到完成按请求状态丢弃。计时与到期判定都在本模块
完成，不依赖上游调度器（R41）。

期限提前改判（D100、R69）：tick 出队阶段按窗口速率估算剩余块完成时刻，
估算晚于块期限的请求把未发起块改判重算，改判先于到期撤读发生，撤读兜底口径
不变；改判后迟到回执按请求状态丢弃。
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
from .flip import RateWindow, estimate_finish_ms
from .layer import LayerAggregator, LayerEvent
from .state import BlockRecord, BlockState, BlockTable, RequestState

logger = logging.getLogger(__name__)


@dataclass
class ScheduledBlock:
    """期限队列里的块。deadline_ms 是绝对单调时钟毫秒，None 表示不设期限。

    层段化后块粒度调度不持层号（指令层序字段已作废），块内层段由传输寻址本地推导。
    """

    block_id: str
    request_id: str
    block_seq: int
    source_node: str
    deadline_ms: int | None
    state: BlockState = BlockState.NOT_SENT


@dataclass(frozen=True)
class AbortEvent:
    """撤读事件（D59），字段供决策记录逐条对账。

    failed_block_ids 是撤读时置失败的块集合（未装配、在飞与未发起块），
    与 RequestDoneEvent.failed_block_ids 同口径；默认空保持既有构造兼容，
    撤读槽释放与失败块同步上报按该集合驱动。"""

    request_id: str
    completed_block_ids: frozenset[str]
    prefix_depth: int
    transferred_bytes: int
    failed_block_ids: frozenset[str] = frozenset()


@dataclass(frozen=True)
class RequestDoneEvent:
    """请求级完成与失败集合（D61），同一块不会同时出现在两个集合。"""

    request_id: str
    completed_block_ids: frozenset[str]
    failed_block_ids: frozenset[str]
    prefix_depth: int
    transferred_bytes: int


@dataclass(frozen=True)
class ReservedSegment:
    """准入预留的单段（D265）：段范围与按块字节折算的预留字节。"""

    start_block: int
    block_count: int
    bytes: int = 0


@dataclass(frozen=True)
class AdmissionReservation:
    """段级准入预留（D265）：只登记取回段，字节与期限随段汇总。

    segments 为预留中的取回段；reserved_bytes 是剩余段的预留字节；deadline_ms
    是剩余段的最早绝对期限，零表示无期限；state 取 held 或 released。
    重复登记同一请求覆盖不叠加，释放幂等。
    """

    request_id: str = ""
    segments: tuple[ReservedSegment, ...] = ()
    reserved_bytes: int = 0
    deadline_ms: int = 0
    created_ms: int = 0
    state: str = "released"

    @property
    def reserved_blocks(self) -> int:
        """剩余段预留块数（D265）。"""
        return sum(seg.block_count for seg in self.segments)


@dataclass(frozen=True)
class SegmentDoneEvent:
    """段完成事件（D266）：段范围、结果与已完成/失败块号集合。

    result 取 ok、partial、failed；completed_blocks 与 failed_blocks 是段内
    块号集合，二者不相交；transferred_bytes 是段传输字节，deadline_ms 是段
    绝对期限，completed_ms 是完成时刻；reason 记失败原因。重复事件幂等，
    不重复释放预留。
    """

    request_id: str
    start_block: int
    block_count: int
    result: str = "ok"
    completed_blocks: frozenset[int] = frozenset()
    failed_blocks: frozenset[int] = frozenset()
    transferred_bytes: int = 0
    bitmap_version: int = 0
    deadline_ms: int = 0
    completed_ms: int = 0
    reason: str = ""


def _segment_field(segment: object, name: str, default: object = None) -> object:
    """取段字段（D264）：接受映射、带属性对象或二元组。"""
    if isinstance(segment, dict):
        return segment.get(name, default)
    if hasattr(segment, name):
        return getattr(segment, name)
    if name == "start_block" and isinstance(segment, (tuple, list)) and len(segment) >= 1:
        return segment[0]
    if name == "block_count" and isinstance(segment, (tuple, list)) and len(segment) >= 2:
        return segment[1]
    return default


def _is_retrieve_action(action: object) -> bool:
    """段动作是否为取回（D264）：接受字符串或枚举值。"""
    if isinstance(action, str):
        return action.strip().lower() in ("retrieve", "segment_action_retrieve", "1")
    try:
        return int(action) == 1
    except (TypeError, ValueError):
        return False


def segment_done_from_block(block_done: object, segment: object) -> SegmentDoneEvent:
    """把块级完成事件折算成段内单块完成事件（D266）。

    block_done 取块 id、请求 id、段内块号、成功与否与字节；segment 取段范围
    与位图版本。成功记 completed_blocks，失败记 failed_blocks，二者不相交。
    """
    request_id = str(getattr(block_done, "request_id", _segment_field(block_done, "request_id", "")))
    block_seq = int(
        getattr(block_done, "block_seq", _segment_field(block_done, "block_seq", _segment_field(block_done, "block_number", 0)))
    )
    failed = bool(getattr(block_done, "failed", False))
    if hasattr(block_done, "ok"):
        failed = failed or not bool(getattr(block_done, "ok"))
    state = getattr(block_done, "state", None)
    if getattr(state, "value", None) == BlockState.FAILED.value:
        failed = True
    nbytes = int(
        getattr(block_done, "transferred_bytes", getattr(block_done, "nbytes", 0))
    )
    start_block = int(_segment_field(segment, "start_block", 0))
    block_count = int(_segment_field(segment, "block_count", 1))
    return SegmentDoneEvent(
        request_id=request_id,
        start_block=start_block,
        block_count=block_count,
        result="failed" if failed else "ok",
        completed_blocks=frozenset() if failed else frozenset({block_seq}),
        failed_blocks=frozenset({block_seq}) if failed else frozenset(),
        transferred_bytes=0 if failed else nbytes,
        bitmap_version=int(_segment_field(segment, "bitmap_version", 0)),
        deadline_ms=int(_segment_field(segment, "deadline_ms", 0)),
        completed_ms=int(getattr(block_done, "completed_ms", 0)),
        reason="transfer_failed" if failed else "",
    )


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


# 期限队列入队项：键为 (绝对期限, 块序, 请求 id, 块 id)（D152 出队排序统一退化）。
# 层段化后块粒度调度不按层排序（R73 层序在块内段寻址上承接），跨块出队按块
# 期限升序，同请求同期限时块序作次级键。
_HeapEntry = tuple[float, int, str, str]

# 搬运速率滑动窗口缺省时长（D100）：配置键 rate_window_ms 未显式指定时，
# 生效值回落构造注入，注入缺省取本常量；速率乘窗口时间跨度即窗口实测完成
# 字节，供对账。
_RATE_WINDOW_MS = 1000


class Scheduler:
    """期限队列、在飞额度与撤读状态的调度器。

    构造参数 cap 是标定产出的在飞块数上限；配置里显式给了 inflight_blocks_cap
    时以配置为准。该值即满额（D96）：构造后档位为满额，运行期经 set_gear_frac
    按满额比例调整，只约束后续出队。tick 非阻塞：额度或空闲槽不足时直接返回，
    由调用方再次驱动。tick 先做提前改判判定再做到期撤读，改判先于撤读发生
    （D100）；rate_window_ms 是搬运速率滑动窗口时长（D100），配置里显式给了
    rate_window_ms 时以配置为准，与 inflight_blocks_cap 同为配置优先于注入。
    """

    def __init__(
        self,
        cfg: TransferConfig,
        table: BlockTable,
        buffer: PinnedPool,
        clock: Callable[[], int],
        send_request: Callable[[Sequence[ScheduledBlock]], None],
        on_abort: Callable[[AbortEvent], None],
        on_request_done: Callable[[RequestDoneEvent], None],
        cap: int,
        *,
        rate_window_ms: int = _RATE_WINDOW_MS,
        num_layers: int = 1,
        layer_aggregator: LayerAggregator | None = None,
        flush_sends: Callable[[], None] | None = None,
    ) -> None:
        if cap <= 0:
            raise ValueError(f"cap must be positive, got {cap}")
        # 配置未标定时才用注入值，避免构造参数悄悄覆盖已标定的上限。
        self._cap = (
            cfg.inflight_blocks_cap if cfg.inflight_blocks_cap is not None else cap
        )
        if self._cap <= 0:
            raise ValueError(
                f"effective inflight cap must be positive, got {self._cap}"
            )
        self._cfg = cfg
        # 满额与档位（D96）：满额取构造期生效上限，档位比例满额起步；运行期
        # 经 set_gear_frac 调整，_cap 与 _gear_frac 只在本类互斥锁内读写。
        self._full_cap = self._cap
        self._gear_frac = 1.0
        self._table = table
        self._buffer = buffer
        self._clock = clock
        self._send_request = send_request
        self._on_abort = on_abort
        self._on_request_done = on_request_done

        # 队列与额度用一把锁，块状态与请求状态的竞态用各请求自己的锁；
        # 两把锁从不同时持有，避免撤读与调度互相等待。档位 setter 与 tick
        # 出队共用本锁：调度线程读额度与调档线程写额度经同一把锁串行（D96）。
        self._lock = threading.Lock()
        self._pending: list[_HeapEntry] = []
        self._inflight_heap: list[_HeapEntry] = []
        self._inflight_ids: set[str] = set()
        self._slots: dict[str, Slot] = {}
        self._requests: dict[str, _RequestTrack] = {}
        # 完成与失败回调只带块 id，用它反查所属请求再访问块表。
        self._block_request: dict[str, str] = {}
        # 搬运速率滑动窗口（D100）：每完成一个块计入完成时刻与字节，提前
        # 改判判定按窗口速率估算剩余块完成时刻。配置显式给了 rate_window_ms
        # 时以配置为准，否则用构造注入值，注入缺省落模块常量。
        self._rate = RateWindow(
            cfg.rate_window_ms if cfg.rate_window_ms is not None else rate_window_ms
        )
        # 层事件聚合器（D109）：段回执经 on_segment_assembled 喂入，层事件供
        # 等待回调消费（D111）。num_layers 是请求的层段数（D148 层数本地推导，
        # 接收端统一层数），enqueue 按它给每层登记层块数；单层（主干/降级整块）
        # 退层 0 单层账本，层事件语义不变。_layer_registered 记各请求已登记的
        # 层块数：登记按请求总块数增量对齐（跨节点拆条分批 enqueue 只补差额，
        # 不重复累加放大层账本阈值）。
        self._num_layers = max(int(num_layers), 1)
        self._layers = (
            layer_aggregator if layer_aggregator is not None else LayerAggregator()
        )
        self._layer_registered: dict[str, int] = {}
        # 调度步末发送钩子（M3/R130）：发送回调只登记待发批次，tick 的所有
        # 出口在 finally 里调用一次，把同一 tick 内多请求的批次按层交错发出。
        self._flush_sends = flush_sends
        # 段级准入预留与完成账（D265、D266）：只登记取回段，同请求覆盖不叠加；
        # 完成/失败块号集合不相交，失败块并入重算集合。与既有在飞额度账并行，
        # 不改变块级在飞计数口径。
        self._segment_reservations: dict[str, AdmissionReservation] = {}
        self._segment_deadlines: dict[str, dict[int, int]] = {}
        self._segment_released: dict[str, set[int]] = {}
        self._segment_completed: dict[str, set[int]] = {}
        self._segment_failed: dict[str, set[int]] = {}
        self._segment_recompute: dict[str, set[int]] = {}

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
        block_ids 数组顺序；同一请求各块期限取同值，块分布在多个来源节点时按
        来源节点拆成多条指令，各条指令 request_id 不变（D56）。层段化后块粒度
        指令不带层号（指令层序字段已作废），段寻址在传输侧本地推导（D146）。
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
            # 层块数按请求总块数增量对齐（D109/D149）：每块参与全部层段，层 l
            # 的层块数即请求块总数；跨节点拆条分批 enqueue 只补新增块差额。
            layer_delta = len(track.seq_to_block) - self._layer_registered.get(
                request_id, 0
            )
            self._layer_registered[request_id] = len(track.seq_to_block)

        with self._lock:
            for spec in specs:
                heapq.heappush(self._pending, self._entry(spec))

        if layer_delta > 0:
            for layer_no in range(self._num_layers):
                self._layers.register(request_id, layer_no, layer_delta)

        logger.info(
            "transfer enqueue request_id=%s blocks=%d source_node=%s "
            "earliest_deadline_ms=%s remaining_ms=%s",
            request_id,
            len(specs),
            source_node,
            earliest,
            None if earliest is None else max(0, earliest - self._clock()),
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
                raise ValueError(
                    f"block_seq must be non-negative, got {item.block_seq}"
                )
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
                raise ValueError(
                    f"block id must be a non-empty string, got {block_id!r}"
                )
            if not isinstance(block_seq, int) or block_seq < 0:
                raise ValueError(
                    f"block_seq must be non-negative int, got {block_seq!r}"
                )
            if deadline_ms is not None and not isinstance(deadline_ms, int):
                raise ValueError(
                    f"deadline_ms must be int or None, got {deadline_ms!r}"
                )
            return ScheduledBlock(
                block_id=block_id,
                request_id=request_id,
                block_seq=block_seq,
                source_node=source_node,
                deadline_ms=deadline_ms,
            )
        raise TypeError(f"unsupported block spec {type(item)!r}")

    @staticmethod
    def _entry_key(
        *,
        deadline_ms: int | None,
        block_seq: int,
        request_id: str,
        block_id: str,
    ) -> _HeapEntry:
        # D152 出队排序统一退化 (deadline, block_seq)：绝对期限是同一单调时钟
        # 下的值，堆顶就是剩余时间最短的块；None 视为永不到期。层段化后块内
        # 层段按层序连发（R73），跨块出队按块期限排序（R76），不再设层号桶与
        # 指令级层号基线机制已作废。块序作次级键，保证同请求同期限时前缀
        # 深度小的先出。
        deadline = math.inf if deadline_ms is None else float(deadline_ms)
        return (deadline, block_seq, request_id, block_id)

    @classmethod
    def _entry(cls, spec: ScheduledBlock) -> _HeapEntry:
        return cls._entry_key(
            deadline_ms=spec.deadline_ms,
            block_seq=spec.block_seq,
            request_id=spec.request_id,
            block_id=spec.block_id,
        )

    # ------------------------------------------------------------------ 调度

    def tick(self) -> None:
        """推进一次调度。先提前改判，再到期撤读，再在额度允许时尽量多发块。

        提前改判（D100）挂在出队阶段最前：估算赶不上块期限的请求先把未发起
        块改判重算，改判先于到期撤读发生，撤读兜底口径不变。不阻塞：额度或槽
        不足时返回，测试与调度线程可自行决定下一次驱动时机。

        层段发送按请求批层优先（R129）：同请求连续出队项攒成一个发送批，
        攒到队列取空、额度/槽不足、请求切换或遇到撤读/重试动作时才一次交给
        发送回调。遇到撤读动作先把已攒批 flush 再撤读，避免批内块只迁了
        在飞态却没发出。发送回调只登记批次；tick 的所有出口在 finally 里
        调用一次 flush_sends 钩子（M3/R130），同一 tick 内多请求按层交错。
        """
        self._flip_ahead()
        batch: list[ScheduledBlock] = []
        try:
            while True:
                action = self._next_action()
                if action is None:
                    self._flush_batch(batch)
                    return
                kind, value = action
                if kind == "send":
                    if batch and batch[0].request_id != value.request_id:
                        # 请求切换：先把上一个请求的批 flush，再开新批。
                        self._flush_batch(batch)
                        batch = []
                    batch.append(value)
                    continue
                # 撤读与重试都要先落盘已攒批：批内块已迁在飞态并占着额度与槽，
                # 不先发送就撤读会让它们停在未发出状态。
                self._flush_batch(batch)
                batch = []
                if kind == "abort":
                    self.abort_request(value, "deadline")
                # retry 表示本次已消耗一个队列项，继续看下一个。
        finally:
            if self._flush_sends is not None:
                self._flush_sends()

    def _flush_batch(self, batch: Sequence[ScheduledBlock]) -> None:
        """发送一批块，发送返回后逐块复判期限，到期按撤读收尾。

        令牌等待或发送阻塞可能跨过期限，复判用注入的单调时钟，不靠睡眠赌
        时间（原单块口径在发送返回后立即复判，此处逐块保持）。
        """
        if not batch:
            return
        self._send_request(batch)
        for block in batch:
            if block.deadline_ms is not None and self._clock() >= block.deadline_ms:
                self.abort_request(block.request_id, "deadline")

    def _next_action(self) -> tuple[str, str | ScheduledBlock] | None:
        with self._lock:
            now = self._clock()
            # 在飞块的期限也要盯：它已拿到额度，但仍可能到期撤读。已收未
            # 装配块同样占着额度与槽，且装配回执可能永不到来（worker 不再为
            # WAITING_FOR_REMOTE_KVS 请求推进装配，见 D113 async 门禁），
            # 必须一并纳入期限扫描，否则请求永远等不到请求级终态。
            inflight = self._peek_locked(
                self._inflight_heap,
                (BlockState.INFLIGHT, BlockState.RECEIVED),
            )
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
        # 交给 tick 攒批（R129）：本函数只取额度、迁状态并返回待发块，不再
        # 单块直发；期限复判在 flush 发送返回后逐块做（_flush_batch）。
        return ("send", scheduled)

    def _peek_locked(
        self, heap: list[_HeapEntry], allowed: BlockState | tuple[BlockState, ...]
    ) -> tuple[_HeapEntry, BlockRecord] | None:
        """弹掉已终态或已不在允许状态的过期堆项，返回仍有效的堆顶。

        在飞堆同时承载 INFLIGHT 与 RECEIVED 两种非终态，期限扫描需一并
        放行（见 _next_action），其余调用点传单状态保持原语义。
        """
        allowed_states = (allowed,) if isinstance(allowed, BlockState) else allowed
        while heap:
            entry = heap[0]
            # 堆键以 (请求 id, 块 id) 结尾，负索引反查块表。
            record = self._table.get(entry[-2], entry[-1])
            if record is None or record.state not in allowed_states:
                heapq.heappop(heap)
                continue
            return entry, record
        return None

    @staticmethod
    def _expired(record: BlockRecord, now: int) -> bool:
        return record.deadline_ms is not None and now >= record.deadline_ms

    # -------------------------------------------------------------- 完成与失败

    def on_block_done(
        self, block_id: str, nbytes: int, *, assembled: bool = True
    ) -> None:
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
                # 首次收满即一次有效搬运：完成时刻与字节进速率窗口（D100）。
                # 重复确认（已收或已装配再收）不进窗口，避免虚增速率。
                self._rate.record(self._clock(), nbytes)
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

    def on_segment_assembled(
        self, request_id: str, block_id: str, layer_no: int
    ) -> None:
        """段装配入口（D149）：单层段数据面完成喂层聚合（D109 段回执语义）。

        层段化后每个块都参与全部层段（D148 层数统一），第 l 层全部命中块的
        第 l 段装配齐才产生层 l 事件（D109）。重复段回执由聚合器按块去重。
        """
        self._log_layer_events(
            self._layers.record(request_id, block_id, layer_no, self._clock())
        )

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
                failed_block_ids=snapshot.failed_block_ids,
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
        # 撤读释放该请求的段预留（D265）：已完成块保留，重复撤读幂等。
        self.release_segments(request_id, reason)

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
        # D112 撤读收尾清账：撤读事件到达时清空该请求的层事件账本；撤读后
        # 剩余段重算、计算层号重新从 0 推进，清空滞后会让重新 prefill 的
        # 等待回调等一个永不聚合齐的旧账本（11.1 层号回退分支）。层号读数
        # 清零由 connector 侧 on_request_abort 落（D110 零值语义）。
        self._layers.clear_request(request_id)
        self._layer_registered.pop(request_id, None)
        self._on_abort(abort_event)
        self._on_request_done(done_event)

    # ------------------------------------------------------------------ 提前改判

    def _flip_ahead(self) -> None:
        """期限提前改判（D100）：估算赶不上块期限的请求把未发起块改判重算。

        按当前窗口速率估算请求剩余未完成块（在飞与未发起）的完成时刻，估算
        晚于块期限即触发改判。只迁移未发起块（R69）：未发起块置失败即改判
        重算，改判块不再回期限队列、不再获得额度与槽，零带宽消耗；在飞块与
        已收未装配块照常等待完成。改判不改请求级状态：仍有非终态块时请求
        保持取回中，期限到期撤读兜底；改判后全部块终态时按既有口径产请求级
        事件。速率未知（窗口样本不足）时不判定，等样本积累，撤读兜底不受
        影响。改判与撤读共用请求级锁串行化：撤读先到时请求已非取回中，改判
        跳过；改判先到时撤读按既有口径扫块表，改判块已在失败态不重复迁移。
        改判后迟到回执按请求状态丢弃（8.x 口径）：请求取回中在飞回执照常
        接受，请求已撤读回执丢弃。
        """
        with self._lock:
            now = self._clock()
            rate = self._rate.rate_bytes_per_ms(now)
        if rate is None:
            return
        block_bytes = self._buffer.block_bytes
        for request_id, track in list(self._requests.items()):
            flipped: list[str] = []
            remaining_bytes = 0
            deadline: int | None = None
            remaining_blocks = 0
            est_finish: int | float = now
            done_event: RequestDoneEvent | None = None
            with track.lock:
                if track.state is not RequestState.FETCHING:
                    continue
                for block_id in track.block_ids():
                    record = self._table.get(request_id, block_id)
                    if record is None:
                        continue
                    if record.deadline_ms is not None and (
                        deadline is None or record.deadline_ms < deadline
                    ):
                        # 同请求各块期限同值（D56），取最早期限保守判定。
                        deadline = record.deadline_ms
                    if record.state is BlockState.NOT_SENT:
                        flipped.append(block_id)
                        remaining_bytes += block_bytes
                    elif record.state is BlockState.INFLIGHT:
                        remaining_bytes += block_bytes
                if not flipped or deadline is None:
                    continue
                est_finish = estimate_finish_ms(now, remaining_bytes, rate)
                if est_finish <= deadline:
                    continue
                for block_id in flipped:
                    self._table.transition(request_id, block_id, BlockState.FAILED)
                remaining_blocks = 0
                for block_id in track.block_ids():
                    record = self._table.get(request_id, block_id)
                    if record is not None and record.state not in (
                        BlockState.ASSEMBLED,
                        BlockState.FAILED,
                    ):
                        remaining_blocks += 1
                if self._all_terminal_locked(track):
                    done_event = self._build_done_locked(track)
                    track.state = RequestState.ENDED
                    track.done_emitted = True
            # 提前改判打点（D100）：每次改判一条 warn，字段即下方日志行字段。
            logger.warning(
                "transfer flip-ahead request_id=%s flipped=%d remaining=%d "
                "est_finish_ms=%d deadline_ms=%d rate_bytes_per_ms=%.6f",
                request_id,
                len(flipped),
                remaining_blocks,
                est_finish,
                deadline,
                rate,
            )
            if done_event is not None:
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

    # ------------------------------------------------------------------ 段账

    def reserve_segments(
        self, request_id: str, segments: Sequence[object], block_bytes: int
    ) -> AdmissionReservation:
        """登记取回段的准入预留（D265）：只收 retrieve 段，同请求覆盖不叠加。

        预留字节按段块数乘单块字节；期限取剩余段的最早非零段期限；状态 held。
        无取回段时不登记并返回零值。块级在飞额度与 pinned 槽仍由既有入队/出队
        账承担，本账只做段级字节与期限的登记视图。
        """
        if block_bytes < 0:
            raise ValueError(f"block_bytes must be non-negative, got {block_bytes}")
        reserved: list[ReservedSegment] = []
        deadlines: dict[int, int] = {}
        for segment in segments:
            if not _is_retrieve_action(_segment_field(segment, "action", "retrieve")):
                continue
            start_block = int(_segment_field(segment, "start_block", 0))
            block_count = int(_segment_field(segment, "block_count", 0))
            if block_count <= 0:
                continue
            reserved.append(
                ReservedSegment(
                    start_block=start_block,
                    block_count=block_count,
                    bytes=block_count * block_bytes,
                )
            )
            deadlines[start_block] = int(
                _segment_field(segment, "deadline_ms", 0)
            )
        with self._lock:
            if not reserved:
                self._segment_reservations.pop(request_id, None)
                self._segment_deadlines.pop(request_id, None)
                self._segment_released.pop(request_id, None)
                self._segment_completed.pop(request_id, None)
                self._segment_failed.pop(request_id, None)
                self._segment_recompute.pop(request_id, None)
                return AdmissionReservation()
            now = self._clock()
            nonzero = [value for value in deadlines.values() if value > 0]
            reservation = AdmissionReservation(
                request_id=request_id,
                segments=tuple(reserved),
                reserved_bytes=sum(seg.bytes for seg in reserved),
                deadline_ms=min(nonzero) if nonzero else 0,
                created_ms=now,
                state="held",
            )
            self._segment_reservations[request_id] = reservation
            self._segment_deadlines[request_id] = deadlines
            self._segment_released[request_id] = set()
            self._segment_completed[request_id] = set()
            self._segment_failed[request_id] = set()
            self._segment_recompute[request_id] = set()
        logger.info(
            "transfer admission reserve request_id=%s segments=%d blocks=%d "
            "bytes=%d deadline_ms=%d result=%s",
            request_id,
            len(reserved),
            reservation.reserved_blocks,
            reservation.reserved_bytes,
            reservation.deadline_ms,
            "held",
        )
        return reservation

    def release_segments(self, request_id: str, reason: str) -> int:
        """释放请求的全部段预留（D265）：返回释放块数，重复释放幂等。

        已取回块与完成集合保留，不因释放预留回滚。
        """
        with self._lock:
            reservation = self._segment_reservations.pop(request_id, None)
            self._segment_deadlines.pop(request_id, None)
            self._segment_released.pop(request_id, None)
        if reservation is None:
            return 0
        logger.info(
            "transfer admission release request_id=%s reason=%s blocks=%d "
            "bytes=%d result=%s",
            request_id,
            reason,
            reservation.reserved_blocks,
            reservation.reserved_bytes,
            "released",
        )
        return reservation.reserved_blocks

    def reservation_of(self, request_id: str) -> AdmissionReservation | None:
        """读取请求的段预留（D265）：未登记返回 None。"""
        with self._lock:
            return self._segment_reservations.get(request_id)

    def on_segment_done(self, event: SegmentDoneEvent) -> None:
        """段完成入口（D266）：释放该段预留，累计完成/失败/重算块号。

        重复事件按段起始块号幂等，不重复释放；completed 与 failed 集合不相交，
        失败块并入重算集合；已取回块保留在完成集合。结果与对账字段按 D270 记日志。
        """
        if event.block_count <= 0:
            return
        with self._lock:
            reservation = self._segment_reservations.get(event.request_id)
            if reservation is None:
                return
            if not any(
                seg.start_block == event.start_block for seg in reservation.segments
            ):
                return
            released = self._segment_released.setdefault(event.request_id, set())
            if event.start_block in released:
                return
            released.add(event.start_block)
            completed = self._segment_completed.setdefault(event.request_id, set())
            failed = self._segment_failed.setdefault(event.request_id, set())
            recompute = self._segment_recompute.setdefault(event.request_id, set())
            for block_no in event.completed_blocks:
                if block_no not in failed:
                    completed.add(block_no)
            for block_no in event.failed_blocks:
                if block_no not in completed:
                    failed.add(block_no)
                    recompute.add(block_no)
            remaining = tuple(
                seg
                for seg in reservation.segments
                if seg.start_block not in released
            )
            deadline_map = self._segment_deadlines.setdefault(
                event.request_id, {}
            )
            deadlines = [
                deadline
                for start, deadline in deadline_map.items()
                if start not in released and deadline > 0
            ]
            self._segment_reservations[event.request_id] = AdmissionReservation(
                request_id=event.request_id,
                segments=remaining,
                reserved_bytes=sum(seg.bytes for seg in remaining),
                deadline_ms=min(deadlines) if deadlines else 0,
                created_ms=reservation.created_ms,
                state="held" if remaining else "released",
            )
            state = self._segment_reservations[event.request_id].state
        logger.info(
            "transfer segment done request_id=%s start_block=%d block_count=%d "
            "result=%s completed=%d failed=%d bytes=%d bitmap_version=%d "
            "deadline_ms=%d completed_ms=%d reason=%s state=%s",
            event.request_id,
            event.start_block,
            event.block_count,
            event.result,
            len(event.completed_blocks),
            len(event.failed_blocks),
            event.transferred_bytes,
            event.bitmap_version,
            event.deadline_ms,
            event.completed_ms,
            event.reason or "none",
            state,
        )

    def segment_progress(self, request_id: str) -> tuple[frozenset[int], frozenset[int]]:
        """读取请求的段完成与失败块号（D266）：两个集合不相交。"""
        with self._lock:
            return (
                frozenset(self._segment_completed.get(request_id, set())),
                frozenset(self._segment_failed.get(request_id, set())),
            )

    def recompute_blocks(self, request_id: str) -> frozenset[int]:
        """读取请求因段失败并入重算的块号（D266）。"""
        with self._lock:
            return frozenset(self._segment_recompute.get(request_id, set()))

    @property
    def layer_aggregator(self) -> LayerAggregator:
        """层事件聚合器读数（D109）：快照与回调注册供等待回调消费（D111）。"""
        return self._layers

    @property
    def block_table(self) -> BlockTable:
        """块表读数（D112）：等待回调块状态视图的生产数据源。"""
        return self._table

    # ------------------------------------------------------------------ 档位

    def set_gear_frac(self, target_frac: float) -> tuple[int, float]:
        """运行时调整并发档位（D96）：target_frac 为满额比例的档位目标。

        单次调整幅度收口到一个档位步进 concurrency_step_frac，档位下限取
        concurrency_min_frac（R67 逐级、D97 参数组）；块数按满额乘比例向下
        取整且至少 1 块。调整只写后续出队额度，在飞块不撤销不减额度（D96）。
        并发保护复用调度器互斥锁：调度线程在 tick 内读额度、调档线程经本方法
        写额度，同一把锁串行，避免读到半写入值（D96）。返回 (块数, 生效比例)。
        """
        if not math.isfinite(target_frac):
            raise ValueError(f"gear frac must be finite, got {target_frac}")
        step = self._cfg.concurrency_step_frac
        lowest = self._cfg.concurrency_min_frac
        with self._lock:
            delta = target_frac - self._gear_frac
            if abs(delta) > step:
                target_frac = self._gear_frac + (step if delta > 0 else -step)
            target_frac = min(1.0, max(lowest, target_frac))
            self._gear_frac = target_frac
            self._cap = max(1, math.floor(self._full_cap * target_frac))
            return self._cap, self._gear_frac

    def gear(self) -> tuple[int, float]:
        """当前档位读数：生效块数与满额比例（D96）。"""
        with self._lock:
            return self._cap, self._gear_frac

    def full_cap(self) -> int:
        """满额块数读数：档位与上报消息的满额字段直读此值（D99）。"""
        with self._lock:
            return self._full_cap

    def inflight_block_count(self) -> int:
        """在飞块数读数（D98、D212）：占用额度与接收槽、尚未释放的块数。

        在飞集合同时覆盖已出队与已收未装配两种非终态（D179），两者都占着
        额度与槽，档位回路的基线融进判定按它取负载口径；调度器未就绪时由
        调用方按 0 处理。
        """
        with self._lock:
            return len(self._inflight_ids)

    def pending_block_count(self) -> int:
        """待发块数读数（D212）：已登记、尚未出队的块数。

        生产装配下引擎等待队列长度没有直接来源（vLLM 的 connector 回调不
        携带该读数），取本调度器待发块数作期限等待项的队列长度代理：块已
        登记但拿不到额度或槽，就在等前面请求的搬运完成，等待时长与队列长度
        同向。堆里含已出队、已失败等过期项，按块表当前状态只数 NOT_SENT。
        """
        with self._lock:
            count = 0
            for entry in self._pending:
                record = self._table.get(entry[-2], entry[-1])
                if record is not None and record.state is BlockState.NOT_SENT:
                    count += 1
            return count

    def inflight_bytes_per_ms(self) -> int:
        """在途取回的窗口聚合搬运速率读数，字节/毫秒（D100 窗口实测口径）。

        速率窗口记录全部请求的聚合搬运速率，即「在途占用」分母口径，不做按
        请求拆分；读数随决策查询上报（D88 快照随查询携带），决策侧按表行稳态
        带宽换算成在途占用比例进取回账（D62 eff 口径）。窗口样本不足或速率
        未知返回 0，表示无数据，决策侧保持现状口径。
        """
        rate = self._rate.rate_bytes_per_ms(self._clock())
        if rate is None:
            return 0
        return int(rate)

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

    def _log_layer_events(self, events: list[LayerEvent]) -> None:
        """D109 层事件聚合完成打点：字段为请求 id、层号、层块数、聚合完成
        时刻与档位块数，打点不改变业务行为。"""
        if not events:
            return
        gear_blocks = self.gear()[0]
        for event in events:
            logger.debug(
                "kvferry layer event request_id=%s layer_no=%d block_count=%d "
                "assembled_ms=%d gear_blocks=%d",
                event.request_id,
                event.layer_no,
                event.block_count,
                event.last_assembled_ms,
                gear_blocks,
            )

    def take_inflight_slot(self, block_id: str):
        """返回出队时预占的槽供接收侧复用（D63/D64 槽账本单一来源）。

        出队 acquire 的槽登记在块账本，接收侧取数据帧时复用该槽写入，不再向
        池二次取槽；同块双占会把有效槽数压到一半。返回 None 表示该块无预占槽
        （未出队或已撤读归还额度），接收侧按失败回执。释放仍由
        _release_block_resources 统一 pop 并归还池，本方法只读，不转移所有权。
        """
        with self._lock:
            return self._slots.get(block_id)

    def _release_block_resources(self, block_id: str) -> None:
        """归还一个块的额度与槽。重复调用安全，槽只释放一次。"""
        with self._lock:
            self._inflight_ids.discard(block_id)
            self._block_request.pop(block_id, None)
            slot = self._slots.pop(block_id, None)
            if slot is not None:
                self._buffer.release(slot)
