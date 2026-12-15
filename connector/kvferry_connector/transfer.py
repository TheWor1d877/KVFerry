"""运输引擎接收端（生产装配，D56/D57/D58/D59/D61/D63/R41/R42）。

把批量查询、调度器、pinned 中转池与装配器接成一条进程内取回链路，并向
connector 提供 FetchView 只读视图与命中登记入口。装配在 connector 的调度角色
构造期完成；worker 角色不装配。

数据面按配置的存储节点建立一条 TCP 连接（D58）：登记时先向存储节点批量查询
段偏移（D57），调度器每次出队经该连接发送请求帧；接收线程把数据帧收进中转槽，
校验通过后记下块字节并驱动调度器的完成回调。块状态表、期限队列与撤读判定全部
复用调度器，本模块只负责把网络帧与调度器、视图接起来。
"""

from __future__ import annotations

import logging
import os
import socket
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from typing import Any

from .assembly import Assembly
from .buffer import PinnedPool, SharedPinnedAllocator
from .config import TransferConfig
from .conn import DEFAULT_TIMEOUT_S, connect, send_auth, send_frame
from .cufile import CuFileError
from .direct import DirectError
from .frame import FRAME_REQUEST, Frame, crc_impl
from .hit_bitmap import resident_block_numbers
from .layout import BlockKeyScope
from .ledger import get_ledger
from .lookup import ShardLookup
from .scheduler import (
    AbortEvent,
    RequestDoneEvent,
    Scheduler,
    SegmentDoneEvent,
)
from .state import BlockState, BlockTable

logger = logging.getLogger(__name__)

# 数据面不可达冷却窗口：一次建连失败后这段时间内的准入直接判不可达，
# 避免每个请求各付一次建连超时。
_UNREACHABLE_COOLDOWN_NS = 1_000_000_000


@dataclass(frozen=True)
class _DirectAccount:
    """直连命中块记账（D247）：段路径、现算整块 CRC 与段内偏移。

    直连模式下替代段偏移账本不发请求帧；段内偏移供层段寻址（段内偏移加
    层序乘层段字节，D146 既有本地推导口径）。"""

    segment_path: str
    source_crc: int
    segment_offset: int


@dataclass
class _SegmentScope:
    """一个取回段的完成账（D266）：块 id 到段内块号与已完成/失败集合。

    每块终态上报一次，段内块全部终态后产一条 SegmentDoneEvent 交调度器；
    emitted 置位后迟到事件忽略，避免重复释放预留。分片布局下 block_seq_by_id
    的键是分片块 id，completed 与 failed 记逻辑块号：一个逻辑块的全部分片
    都成功才进 completed，任一分片失败即进 failed。
    """

    request_id: str
    start_block: int
    block_count: int
    bitmap_version: int
    deadline_ms: int
    block_seq_by_id: dict[str, int]
    completed: set[int] = field(default_factory=set)
    failed: set[int] = field(default_factory=set)
    transferred_bytes: int = 0
    emitted: bool = False
    shard_count: int = 1
    shards_done: dict[int, set[int]] = field(default_factory=dict)

    def note(self, block_id: str, shard_index: int, ok: bool) -> int:
        """记一个分片终态，返回这次上报是否让逻辑块首次进入终态（1 是，0 否）。

        逻辑块在最后一个分片成功时进 completed；任一分片失败立即使整块进
        failed 并从 completed 移除。
        """
        seq = self.block_seq_by_id.get(block_id)
        if seq is None:
            return 0
        if seq in self.completed or seq in self.failed:
            return 0
        if not ok:
            self.failed.add(seq)
            return 1
        done = self.shards_done.setdefault(seq, set())
        done.add(shard_index)
        if len(done) < self.shard_count:
            return 0
        self.completed.add(seq)
        return 1


@dataclass(frozen=True)
class _ShardPlan:
    """一个分片块的登记结果：块 id、段偏移或直连记账、来源节点。"""

    block_hash: str
    shard_index: int
    shard_id: str
    offset: int
    direct: _DirectAccount | None
    node: str


@dataclass(frozen=True)
class _RequestAssemblyPlan:
    """请求的段装配账（D267）：段范围、位图与版本。

    装配回执到达时据此按段核账：段内块是否全部取回。segments 只含取回段，
    与绑定裁决同源；bitmap 为绝对块号位图，长度 ceil(bitmap_blocks/8)。
    """

    segments: tuple[dict[str, object], ...]
    bitmap: bytes
    bitmap_blocks: int
    bitmap_version: int


def _binding_segments(binding: Any) -> tuple[Any, ...]:
    """读取绑定上的段裁决（D264）：兼容属性名，无段时返回空按连续前缀。"""
    for name in ("segments", "segment_decisions", "non_contiguous_segments"):
        segments = getattr(binding, name, None)
        if segments:
            return tuple(segments)
    return ()


def _segment_field(segment: Any, name: str, default: Any = None) -> Any:
    """取段字段（D264）：接受映射、带属性对象或二元组。"""
    if isinstance(segment, dict):
        return segment.get(name, default)
    if hasattr(segment, name):
        return getattr(segment, name)
    if name == "start_block" and isinstance(segment, (tuple, list)) and segment:
        return segment[0]
    if name == "block_count" and isinstance(segment, (tuple, list)) and len(segment) > 1:
        return segment[1]
    return default


def _is_retrieve_segment(segment: Any) -> bool:
    """段动作是否为取回（D264）：接受字符串或枚举值。"""
    action = _segment_field(segment, "action", "retrieve")
    if isinstance(action, str):
        return action.strip().lower() in ("retrieve", "segment_action_retrieve", "1")
    try:
        return int(action) == 1
    except (TypeError, ValueError):
        return False


# 取回分段计时开关（KVFERRY_CONNECTOR_TRANSFER_TIMING=1）：每块收齐层段后记一条# INFO，给出请求帧发完到首段装配、首段到末段、发完到末段的毫秒数，供
# 每块耗时口径排查；缺省关闭，不改变生产日志体积与行为。
_TRANSFER_TIMING = os.environ.get("KVFERRY_CONNECTOR_TRANSFER_TIMING", "0") not in ("", "0")


def _monotonic_ms() -> int:
    return time.monotonic_ns() // 1_000_000


class TransferEngine:
    """进程内运输引擎接收端：FetchView 视图 + 命中登记 + 数据面收发。

    构造不建立数据连接：连接在首个请求帧发送时惰性建立，存储节点未起时不挡
    connector 加载，失败按块登记与期限语义回收。块字节数未知（配置与缓存布局
    都读不到）时保持未初始化，登记回调按未就绪拒绝，不伪造命中。
    """

    def __init__(
        self,
        *,
        storage_addr: str,
        transfer_addr: str,
        lookup: Any,
        cfg: TransferConfig,
        block_bytes: int,
        num_layers: int = 1,
        clock: Callable[[], int] | None = None,
        on_abort: Callable[[AbortEvent], None] | None = None,
        on_request_done: Callable[[RequestDoneEvent], None] | None = None,
        on_fetch_start: Callable[[str], None] | None = None,
        tick_interval_s: float | None = None,
        direct: Any | None = None,
        datapath: Any | None = None,
        scope: BlockKeyScope | None = None,
    ) -> None:
        self._storage_addr = storage_addr
        self._transfer_addr = transfer_addr
        self._lookup = lookup
        # 块键三段（D312）：布局分片集决定一个逻辑块展开成几个分片块，登记、
        # 出队与装配都以分片块为单位；未装配时按单一分片处理。
        self._scope = scope
        self._shards = tuple(scope.shard_set) if scope is not None else ((0, 0, 0),)
        self._shard_count = len(self._shards)
        self._own_index = scope.own_index if scope is not None else 0
        # 跨机段块数据面回源（D303）：duck type refetch_all(hashes) -> bool，
        # 登记期对本机无段的块经本地 storage 自动转远端取回并回写段层；未
        # 注入时本机无段块按既有失败口径登记拒绝。
        self._datapath = datapath
        self._cfg = cfg
        self._clock = clock or _monotonic_ms
        self._on_abort = on_abort
        self._on_request_done = on_request_done
        # 出队首发回调（D101 取回发起取点）：调度器出队 send_request 触点
        # 逐块转发，未注入时为 None，下发路径零开销直通。
        self._on_fetch_start = on_fetch_start
        self._block_bytes = int(block_bytes)
        # 层段寻址（D146/D148）：块内按层数等分出层段字节，层数由构造注入，
        # 层数推导接入前缺省 1；非整除降级整块交付（D113），段循环退化为单帧。
        self._num_layers = max(int(num_layers), 1)
        if self._block_bytes <= 0 or self._block_bytes % self._num_layers != 0:
            self._num_layers = 1
        self._layer_bytes = self._block_bytes // self._num_layers
        self._lock = threading.Lock()
        self._send_lock = threading.Lock()
        # 待发队列与每请求层游标（R130）：_send_request 只登记批次，
        # 调度步末尾 flush_sends 按层轮转发送，同一 tick 内多请求按层交错。
        self._pending_lock = threading.Lock()
        self._pending_sends: dict[str, list[Any]] = {}
        self._layer_cursor: dict[str, int] = {}
        # 已撤读或已失败的块：flush 前从待发队列移除，发送过程中按块跳过，
        # 避免向已撤读的块继续发剩余层段。
        self._cancelled_blocks: set[str] = set()
        self._closed = threading.Event()
        self._sock: socket.socket | None = None
        # 最近一次建连失败时刻（单调时钟纳秒）：准入在放行取回前探测可达性，
        # 窗口内直接判不可达，请求改走整请求重算。
        self._connect_failed_ns = 0
        self._recv_thread: threading.Thread | None = None
        self._payloads: dict[str, bytes] = {}
        self._offsets: dict[str, int] = {}
        # 逻辑块到全部分片槽基址：多分片帧只带逻辑哈希，接收侧按区间反查。
        self._shard_bases: dict[str, list[int]] = {}
        # 槽基址到分片块 id：帧只带逻辑哈希，接收侧按基址解析回分片 id。
        self._base_to_shard: dict[int, str] = {}
        # 请求级键登记与引用计数（D323）：分片相关映射按块共享，请求终态按
        # 计数释放，长跑不随请求数增长。
        self._request_keys: dict[str, tuple[set[str], set[str], set[int]]] = {}
        self._hash_refs: dict[str, int] = {}
        self._shard_refs: dict[str, int] = {}
        self._base_refs: dict[int, int] = {}
        # 共享中转区账本（D63）：block_requests 记块哈希到请求 id，received
        # 记已收块的请求 id 与槽字节偏移，供 meta 下发与装配回执释放槽。
        self._block_requests: dict[str, str] = {}
        self._received: dict[str, tuple[str, int]] = {}
        # 分片账（D312）：分片块 id 到逻辑块哈希与分片下标，逻辑块到分片块
        # id 序列，分片块到来源节点，分片块到逻辑块序号。一个逻辑块的全部分片
        # 都送达才算该块完成，取回字节按分片累加。
        self._shard_logical: dict[str, str] = {}
        self._shard_index_of: dict[str, int] = {}
        self._logical_shards: dict[str, tuple[str, ...]] = {}
        self._shard_nodes: dict[str, str] = {}
        self._shard_seq: dict[str, int] = {}
        # 每个存储节点一条连接与一个接收线程：同块不同分片可落不同节点，
        # 帧按分片各自发往其来源节点。
        self._socks: dict[str, socket.socket] = {}
        self._recv_threads: dict[str, threading.Thread] = {}
        self._shared_alloc: SharedPinnedAllocator | None = None
        # 取回批次起点：register 成功时登记 request_id 的单调时钟读数，
        # 完成打点取差值后清除。dict 读写受 GIL 保证原子，不引入同步点。
        self._starts: dict[str, int] = {}
        # 首帧账本：同一请求只记一次 first_frame，请求终态时清理。
        self._first_frame_seen: set[str] = set()
        # 分段计时账本：请求帧发完时刻、首段与末段装配时刻、已装配段数。
        # 只在开关打开时写入，块收齐层段后记一条并清除。
        self._timing = _TRANSFER_TIMING
        self._send_ns: dict[str, int] = {}
        self._seg_first_ns: dict[str, int] = {}
        self._seg_last_ns: dict[str, int] = {}
        self._seg_counts: dict[str, int] = {}
        # 直连读通道（D247）：None 表示未装配，取回落既有 pinned 通路；
        # 装配产物由 assemble_direct_reader 组装后注入。
        self._direct = direct
        # 直连记账（D247）：块哈希到段路径与块长度（含现算 CRC 与段内偏移），
        # 直连模式下替代段偏移账本；请求到直连块列表与块到池槽账本供撤读
        # 逐槽回池与段 pin 释放。
        self._direct_segments: dict[str, _DirectAccount] = {}
        self._direct_request_blocks: dict[str, list[str]] = {}
        self._direct_slots: dict[str, Any] = {}
        # 段完成账（D266）：请求到段账列表、块 id 到段账。只登记取回段，
        # 同请求重复登记覆盖；段内块全部终态后产 SegmentDoneEvent。
        self._segment_lock = threading.Lock()
        self._request_segments: dict[str, list[_SegmentScope]] = {}
        self._block_scope: dict[str, _SegmentScope] = {}
        # 段装配账（D267）：请求到取回段、绝对块号位图与版本；请求到块序到
        # 块 id 的映射，供装配回执按段核账。请求终态时一并清理。
        self._request_plans: dict[str, _RequestAssemblyPlan] = {}
        self._request_seqs: dict[str, dict[int, str]] = {}

        self._table = BlockTable()
        self._buffer: PinnedPool | None = None
        self._scheduler: Scheduler | None = None
        self._registrar: Callable[[Any], None] | None = None
        self._ensure_ready()

        # 周期 tick 驱动（R41 生产口径 5ms）：vLLM 调度进程的 connector 钩子
        # （get_num_new_matched_tokens 查询口、get_finished）都不是每步必达，
        # 引擎空转（唯一请求停门禁、无批次执行）时全部不调用，tick 无驱动者则
        # 出队与期限判定在首拍后静止（传输静止根因，生产路径核实）。线程按
        # tick_interval_s 周期调 tick，调度器未就绪或 interval 未注入时不起；
        # 与钩子驱动幂等（tick 持调度互斥锁），close() 停止。测试构造不注入，
        # 驱动时机由用例自控。
        self._tick_stop = threading.Event()
        self._tick_thread: threading.Thread | None = None
        if tick_interval_s is not None and self._scheduler is not None:
            self._tick_thread = threading.Thread(
                target=self._tick_loop,
                kwargs={"interval_s": tick_interval_s},
                name="kvferry-tick",
                daemon=True,
            )
            self._tick_thread.start()

    def _tick_loop(self, *, interval_s: float) -> None:
        while not self._tick_stop.wait(interval_s):
            self.tick()

    # ------------------------------------------------------------- 分片

    def _shard_id(self, block_hash: str, index: int) -> str:
        """分片块 id：单分片布局沿用块哈希，多分片布局加下标后缀区分槽与段。"""
        if self._shard_count == 1:
            return block_hash
        return f"{block_hash}#{index}"

    def _logical_hash(self, block_id: str) -> str:
        """分片块 id 回到逻辑块哈希；单分片布局原样返回。"""
        if self._shard_count == 1:
            return block_id
        return block_id.rsplit("#", 1)[0]

    def _frame_block_id(self, block_id: str) -> str:
        """帧里只放三段键的块哈希段（D58/D312），分片两段不进帧。"""
        return self._logical_hash(block_id)

    def _block_id_of_base(self, block_hash: str, base: int) -> str:
        """槽基址回到分片块 id；未登记时沿用帧里的逻辑哈希。"""
        return self._base_to_shard.get(base, block_hash)

    def _shard_ids_of(self, block_hash: str) -> tuple[str, ...]:
        """逻辑块的全部分片块 id，未登记时按布局宽度补齐。"""
        known = self._logical_shards.get(block_hash)
        if known is not None:
            return known
        return tuple(self._shard_id(block_hash, index) for index in range(self._shard_count))

    def received_offsets(self, block_hash: str) -> tuple[int, ...]:
        """逻辑块各分片的共享区槽偏移，按分片集顺序；未收分片记 -1。"""
        offsets = []
        for block_id in self._shard_ids_of(block_hash):
            received = self._received.get(block_id)
            offsets.append(received[1] if received is not None else -1)
        return tuple(offsets)

    def received_offset_for(self, block_hash: str, index: int) -> int:
        """指定分片的共享区槽偏移；未送达返回零。"""
        received = self._received.get(self._shard_id(block_hash, index))
        return received[1] if received is not None else 0

    # ------------------------------------------------------------- 视图

    @property
    def ready(self) -> bool:
        """运输引擎是否就绪：调度器与登记入口都已建立。"""
        return self._scheduler is not None and self._registrar is not None

    @property
    def scheduler(self) -> Scheduler | None:
        return self._scheduler

    def inflight_bytes_per_ms(self) -> int:
        """在途取回的窗口聚合搬运速率，字节/毫秒（D100 窗口实测口径）：透传
        调度器速率窗口读数，随决策查询上报（D88 快照随查询携带）。调度器未
        就绪返回 0，表示无数据，决策侧保持现状口径。"""
        scheduler = self._scheduler
        if scheduler is None:
            return 0
        return scheduler.inflight_bytes_per_ms()

    @property
    def shared_region_name(self) -> str | None:
        """共享 pinned 中转区名（D63）；降级形态未建共享区时为 None。"""
        alloc = self._shared_alloc
        return alloc.name if alloc is not None else None

    def received_offset(self, block_hash: str) -> int | None:
        """已收块在共享中转区的槽字节偏移；未收或降级形态返回 None。

        多分片布局取本实例分片的槽：worker 只搬自己那一份。
        """
        entry = self._received.get(self._shard_id(block_hash, self._own_index))
        return entry[1] if entry is not None else None

    def segment_received(self, block_hash: str, layer_no: int) -> bool:
        """段就绪查询（D149）：读装配中心段账本就绪集合，供等待侧按段
        提前写；装配中心未建时返回 False。多分片布局查本实例分片。"""
        assembly = getattr(self, "_assembly", None)
        if assembly is None:
            return False
        return assembly.segment_received(
            self._shard_id(block_hash, self._own_index), layer_no
        )

    def segment_data(self, block_hash: str, layer_no: int) -> memoryview | None:
        """段数据切片（D149）：装配槽视图按块内相对偏移 × 层段字节切段；
        段收齐清账后返回 None，取数由等待侧经块级整块字节兜底。"""
        assembly = getattr(self, "_assembly", None)
        if assembly is None:
            return None
        return assembly.segment_view(
            self._shard_id(block_hash, self._own_index), layer_no
        )

    def block_bytes(self) -> int:
        return self._block_bytes

    def state(self, request_id: str, block_hash: str) -> str:
        """逻辑块状态：全部分片接通才算 done，任一分片失败即 failed。"""
        states = [
            self._shard_state(request_id, block_id)
            for block_id in self._shard_ids_of(block_hash)
        ]
        if any(state == "failed" for state in states):
            return "failed"
        if all(state == "done" for state in states):
            return "done"
        return "pending"

    def _shard_state(self, request_id: str, block_id: str) -> str:
        record = self._table.get(request_id, block_id)
        if record is None:
            return "pending"
        if record.state in (BlockState.RECEIVED, BlockState.ASSEMBLED):
            return "done"
        if record.state is BlockState.FAILED:
            return "failed"
        return "pending"

    def data(self, block_hash: str) -> memoryview | None:
        """降级形态块字节；多分片布局返回本实例分片的字节。"""
        payload = self._payloads.get(self._shard_id(block_hash, self._own_index))
        return memoryview(payload) if payload is not None else None

    def tick(self) -> None:
        scheduler = self._scheduler
        if scheduler is not None:
            scheduler.tick()

    def close(self) -> None:
        self._closed.set()
        if self._tick_thread is not None:
            self._tick_stop.set()
            self._tick_thread.join(timeout=1.0)
            self._tick_thread = None
        direct = self._direct
        self._direct = None
        self._direct_slots.clear()
        self._direct_segments.clear()
        self._direct_request_blocks.clear()
        if direct is not None and hasattr(direct, "close"):
            direct.close()
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        alloc = self._shared_alloc
        if alloc is not None:
            self._shared_alloc = None
            alloc.close()
            try:
                # 销毁共享对象；worker 进程的既有映射随读停止，由各进程退出回收。
                alloc.unlink()
            except (FileNotFoundError, ProcessLookupError):
                pass

    # ------------------------------------------------------------- 登记

    def register(self, binding: Any) -> None:
        """命中登记：先查段偏移，再按分片登记入队。

        直连装配且命中项携段路径与现算 CRC 的块按段路径记账（D247），不发
        请求帧；其余块走既有段偏移账本。单分片布局交 SchedulerRegistrar
        入队；多分片布局由本引擎按驻留块展开全部分片入队，块序与驻留顺序
        一致。
        """
        if not self._ensure_ready() or self._registrar is None:
            raise RuntimeError("transfer engine is not initialized")
        segments = _binding_segments(binding)
        if segments:
            self._register_segments(binding, segments)
            return
        start = binding.start_block
        end = start + binding.matched_blocks
        hashes = binding.block_hashes[start:end]
        results = self._lookup.lookup(hashes)
        if len(results) != len(hashes):
            raise RuntimeError(
                f"lookup returned {len(results)} entries for {len(hashes)} blocks"
            )
        plans = self._plan_shards(
            binding, hashes, results, range(start, end)
        )
        self._apply_shards(binding, hashes, plans)

        if self._shard_count == 1:
            self._registrar(binding)
            return
        self._enqueue_shards(binding, self._resident_entries(binding))

    def _resident_entries(self, binding: Any) -> list[tuple[str, int, int]]:
        """驻留块的分片入队项（D263、D312）：块哈希、绝对块号与期限。

        有位图按位图取驻留块号，无位图按连续匹配范围；期限按驻留块在驻留
        序列内的下标取，与 SchedulerRegistrar 同口径。
        """
        bitmap = getattr(binding, "bitmap", None)
        start = int(binding.start_block)
        if int(getattr(bitmap, "n_blocks", 0) or 0) > 0:
            resident = tuple(
                block
                for block in resident_block_numbers(bitmap)
                if block >= start
            )
        else:
            resident = tuple(range(start, start + int(binding.matched_blocks)))
        deadlines = binding.block_deadlines
        entries: list[tuple[str, int, int]] = []
        for offset, seq in enumerate(resident):
            deadline = (
                deadlines[offset] if offset < len(deadlines) else binding.deadline_ms
            )
            entries.append((binding.block_hashes[seq], seq, deadline))
        return entries

    def _shard_nodes_at(self, binding: Any, seq: int) -> tuple[str, ...]:
        """逻辑块的逐分片来源节点：优先绑定上的分片节点矩阵，缺省用块节点。"""
        matrix = getattr(binding, "block_shard_nodes", ()) or ()
        if 0 <= seq < len(matrix) and matrix[seq]:
            nodes = tuple(matrix[seq])
            if len(nodes) != self._shard_count:
                raise RuntimeError(
                    f"block {seq} shard nodes {len(nodes)} != shard count "
                    f"{self._shard_count}"
                )
            return nodes
        nodes = getattr(binding, "block_nodes", ()) or ()
        node = nodes[seq] if 0 <= seq < len(nodes) and nodes[seq] else getattr(
            binding, "source_node", ""
        )
        return tuple([node or ""] * self._shard_count)

    def _plan_shards(
        self,
        binding: Any,
        hashes: Sequence[str],
        results: Sequence[Any],
        seqs: Sequence[int],
    ) -> list[_ShardPlan]:
        """把逐块查询结果展开成逐分片登记项，逐分片校验字节与来源。

        分片字节必须与引擎块字节一致：分片块只覆盖一个引擎秩持有的部分，
        不等的分片按错误拒绝，避免把错长度的字节写进 KV 槽。
        """
        plans: list[_ShardPlan] = []
        for index, (block_hash, result) in enumerate(zip(hashes, results, strict=True)):
            if not result.found:
                raise RuntimeError(
                    f"block {block_hash!r} not found on storage {self._storage_addr}"
                )
            shards = tuple(getattr(result, "shards", ()) or ()) or (
                # 单分片布局的查询结果不带分片明细，按标量字段补一项。
                ShardLookup(
                    shard_id=self._shards[0],
                    found=bool(result.found),
                    segment_offset=int(getattr(result, "segment_offset", 0) or 0),
                    block_bytes=int(getattr(result, "block_bytes", 0) or 0),
                    source_crc=getattr(result, "source_crc", None),
                    segment_path=str(getattr(result, "segment_path", "") or ""),
                ),
            )
            if len(shards) != self._shard_count:
                raise RuntimeError(
                    f"block {block_hash!r} shards {len(shards)} != shard count "
                    f"{self._shard_count}"
                )
            nodes = self._shard_nodes_at(binding, seqs[index])
            for shard_index, shard in enumerate(shards):
                if not shard.found:
                    raise RuntimeError(
                        f"block {block_hash!r} shard {shard.shard_id} not found "
                        f"on storage {self._storage_addr}"
                    )
                size = int(getattr(shard, "block_bytes", 0) or 0)
                if size and size != self._block_bytes:
                    raise RuntimeError(
                        f"block {block_hash!r} shard {shard.shard_id} size {size} "
                        f"!= engine block bytes {self._block_bytes}"
                    )
                seg_path = str(getattr(shard, "segment_path", "") or "")
                source_crc = getattr(shard, "source_crc", None)
                shard_id = self._shard_id(block_hash, shard_index)
                direct: _DirectAccount | None = None
                if self._direct is not None and seg_path and source_crc:
                    # 直连命中分片按段路径与块长度记账（D247）：跨面按分片各自
                    # 选面，缺段路径或缺现算 CRC 的分片保守走既有帧面。
                    direct = _DirectAccount(
                        segment_path=seg_path,
                        source_crc=int(source_crc),
                        segment_offset=int(getattr(shard, "segment_offset", 0)),
                    )
                plans.append(
                    _ShardPlan(
                        block_hash=block_hash,
                        shard_index=shard_index,
                        shard_id=shard_id,
                        offset=int(getattr(shard, "segment_offset", 0)),
                        direct=direct,
                        node=nodes[shard_index] if shard_index < len(nodes) else "",
                    )
                )
        return plans

    def _apply_shards(
        self, binding: Any, hashes: Sequence[str], plans: Sequence[_ShardPlan]
    ) -> None:
        """记分片登记结果：偏移或直连记账、块到请求映射、逻辑块分片序列。"""
        with self._lock:
            direct_ids: list[str] = []
            hash_keys, shard_keys, base_keys = self._request_keys.setdefault(
                binding.request_id, (set(), set(), set())
            )
            for plan in plans:
                # 分片基址全量登记：多分片帧只带逻辑哈希，接收侧按区间反查。
                # 同一块被多次请求命中时不重复追加基址（D323）。
                if plan.block_hash not in hash_keys:
                    hash_keys.add(plan.block_hash)
                    self._hash_refs[plan.block_hash] = (
                        self._hash_refs.get(plan.block_hash, 0) + 1
                    )
                    bases = self._shard_bases.setdefault(plan.block_hash, [])
                    if plan.offset not in bases:
                        bases.append(plan.offset)
                if plan.shard_id not in shard_keys:
                    shard_keys.add(plan.shard_id)
                    self._shard_refs[plan.shard_id] = (
                        self._shard_refs.get(plan.shard_id, 0) + 1
                    )
                if plan.offset not in base_keys:
                    base_keys.add(plan.offset)
                    self._base_refs[plan.offset] = (
                        self._base_refs.get(plan.offset, 0) + 1
                    )
                    self._base_to_shard.setdefault(plan.offset, plan.shard_id)
                if plan.direct is not None:
                    self._direct_segments[plan.shard_id] = plan.direct
                    direct_ids.append(plan.shard_id)
                else:
                    self._offsets[plan.shard_id] = plan.offset
                self._shard_logical[plan.shard_id] = plan.block_hash
                self._shard_index_of[plan.shard_id] = plan.shard_index
                self._shard_nodes[plan.shard_id] = plan.node
                self._block_requests[plan.shard_id] = binding.request_id
            if direct_ids:
                self._direct_request_blocks.setdefault(
                    binding.request_id, []
                ).extend(direct_ids)
            for block_hash in hashes:
                self._logical_shards[block_hash] = tuple(
                    self._shard_id(block_hash, index)
                    for index in range(self._shard_count)
                )
            self._starts[binding.request_id] = time.monotonic_ns()

    def _enqueue_shards(
        self,
        binding: Any,
        entries: Sequence[tuple[str, int, int]],
    ) -> None:
        """按分片入队：每个逻辑块展开全部分片，按来源节点分组下发。

        分片序号取 ``逻辑块号 × 分片数 + 分片下标``，请求内唯一；调度器的
        块表、槽与期限按分片块记，逻辑块全部 shard 终态才算完成。
        """
        scheduler = self._scheduler
        assert scheduler is not None
        groups: dict[str, list[tuple[str, int, int]]] = {}
        for block_hash, seq, deadline in entries:
            for shard_index in range(self._shard_count):
                shard_id = self._shard_id(block_hash, shard_index)
                node = self._shard_nodes.get(shard_id, binding.source_node) or ""
                shard_seq = seq * self._shard_count + shard_index
                self._shard_seq[shard_id] = seq
                groups.setdefault(node, []).append((shard_id, shard_seq, deadline))
        for node, blocks in groups.items():
            scheduler.enqueue(binding.request_id, blocks, node)
        scheduler.tick()

    @staticmethod
    def _shift_deadlines(
        retrieve: list[Any], elapsed_ms: int
    ) -> list[dict[str, Any]]:
        """把 retrieve 段期限整体平移 elapsed_ms（D303）：回源耗时补偿。

        段重建为字典形态（_segment_field 兼容读取），保留起始块号、块数、
        位图版本与动作；期限非正的段照原样转字典。"""
        shifted: list[dict[str, Any]] = []
        for segment in retrieve:
            start = int(_segment_field(segment, "start_block", 0))
            count = int(_segment_field(segment, "block_count", 0))
            deadline = int(_segment_field(segment, "deadline_ms", 0))
            shifted.append(
                {
                    "start_block": start,
                    "block_count": count,
                    "action": "retrieve",
                    "deadline_ms": deadline + elapsed_ms if deadline > 0 else 0,
                    "bitmap_version": int(
                        _segment_field(segment, "bitmap_version", 0)
                    ),
                }
            )
        return shifted

    def _register_segments(self, binding: Any, segments: Sequence[Any]) -> None:
        """段模式登记（D263、D264、D265）：只登记取回段，期限取段期限。

        段块号为前缀内绝对块号，直接索引 binding.block_hashes；缺失段不进
        传输，由本地重算。查询偏移、直连记账与块到请求映射只覆盖取回段；
        段完成账同步建立，供终态折算 SegmentDoneEvent。
        """
        retrieve = [seg for seg in segments if _is_retrieve_segment(seg)]
        scheduler = self._scheduler
        assert scheduler is not None
        if not retrieve:
            scheduler.reserve_segments(binding.request_id, (), self._block_bytes)
            return
        scopes: list[_SegmentScope] = []
        entries: list[tuple[str, int, int, int]] = []

        hashes: list[str] = []
        for segment in retrieve:
            start = int(_segment_field(segment, "start_block", 0))
            count = int(_segment_field(segment, "block_count", 0))
            if count <= 0:
                continue
            if start < 0 or start + count > len(binding.block_hashes):
                raise RuntimeError(
                    f"segment {start}+{count} exceeds block hashes "
                    f"{len(binding.block_hashes)}"
                )
            hashes.extend(binding.block_hashes[start : start + count])
        if not hashes:
            scheduler.reserve_segments(binding.request_id, (), self._block_bytes)
            return

        results = self._lookup.lookup(hashes)
        if len(results) != len(hashes):
            raise RuntimeError(
                f"lookup returned {len(results)} entries for {len(hashes)} blocks"
            )
        # 跨机段块本机无段时先经数据面回源（D303）：GetBlock 本地 miss 自动
        # 转远端环取回，回写段层后重新查询，登记与帧面校验复用既有通路
        # （D200 CRC 不绕过）；回源后仍 miss 的块按既有失败口径拒绝。
        # 回源与期限平移都在段账构造之前，scope 与入队块期限取平移后口径。
        missing = [
            hash for hash, result in zip(hashes, results, strict=True) if not result.found
        ]
        if missing and self._datapath is not None:
            refetch_start = time.monotonic_ns()
            refetched = self._datapath.refetch_all(missing)
            if refetched:
                # 回源耗时补偿进段期限（D303）：回源是跨机取回链路的一段，
                # D71 期限覆盖整条取回路径——把实测回源耗时平移进各 retrieve
                # 段期限，避免回源先吃掉期限预算导致装配被期限撤读。
                elapsed_ms = (time.monotonic_ns() - refetch_start) // 1_000_000
                if elapsed_ms > 0:
                    retrieve = self._shift_deadlines(retrieve, elapsed_ms)
                results = self._lookup.lookup(hashes)
                if len(results) != len(hashes):
                    raise RuntimeError(
                        f"lookup returned {len(results)} entries "
                        f"for {len(hashes)} blocks"
                    )
        for index, result in enumerate(results):
            if not result.found:
                raise RuntimeError(
                    f"block {hashes[index]!r} not found on storage {self._storage_addr}"
                )

        for segment in retrieve:
            start = int(_segment_field(segment, "start_block", 0))
            count = int(_segment_field(segment, "block_count", 0))
            if count <= 0:
                continue
            deadline = int(_segment_field(segment, "deadline_ms", 0))
            shard_seq_by_id: dict[str, int] = {}
            for seq in range(start, start + count):
                for shard_index in range(self._shard_count):
                    shard_id = self._shard_id(binding.block_hashes[seq], shard_index)
                    shard_seq_by_id[shard_id] = seq
            scope = _SegmentScope(
                request_id=binding.request_id,
                start_block=start,
                block_count=count,
                bitmap_version=int(_segment_field(segment, "bitmap_version", 0)),
                deadline_ms=deadline,
                block_seq_by_id=shard_seq_by_id,
                shard_count=self._shard_count,
            )
            scopes.append(scope)
            for seq in range(start, start + count):
                entries.append((binding.block_hashes[seq], seq, start, count))
        hash_seqs: list[int] = []
        for segment in retrieve:
            start = int(_segment_field(segment, "start_block", 0))
            count = int(_segment_field(segment, "block_count", 0))
            for seq in range(start, start + count):
                hash_seqs.append(seq)
        plans = self._plan_shards(binding, hashes, results, hash_seqs)
        self._apply_shards(binding, hashes, plans)
        with self._segment_lock:
            previous = self._request_segments.pop(binding.request_id, ())
            for scope in previous:
                for block_hash in scope.block_seq_by_id:
                    self._block_scope.pop(block_hash, None)
            self._request_segments[binding.request_id] = list(scopes)
            for scope in scopes:
                for block_hash in scope.block_seq_by_id:
                    self._block_scope[block_hash] = scope
            bitmap = getattr(binding, "bitmap", None)
            self._request_plans[binding.request_id] = _RequestAssemblyPlan(
                segments=tuple(
                    {
                        "start_block": scope.start_block,
                        "block_count": scope.block_count,
                        "action": "retrieve",
                        "deadline_ms": scope.deadline_ms,
                        "bitmap_version": scope.bitmap_version,
                    }
                    for scope in scopes
                ),
                bitmap=bytes(getattr(bitmap, "words", b"") or b""),
                bitmap_blocks=int(getattr(bitmap, "n_blocks", 0) or 0),
                bitmap_version=int(getattr(binding, "bitmap_version", 0) or 0),
            )
            self._request_seqs[binding.request_id] = {
                seq: block_hash for block_hash, seq, _, _ in entries
            }

        scheduler.reserve_segments(
            binding.request_id, retrieve, self._block_bytes * self._shard_count
        )
        enqueue_entries: list[tuple[str, int, int]] = []
        for block_hash, seq, seg_start, _ in entries:
            scope = next(s for s in scopes if s.start_block == seg_start)
            offset = seq - int(binding.start_block)
            deadlines = binding.block_deadlines
            if scope.deadline_ms > 0:
                deadline = scope.deadline_ms
            elif 0 <= offset < len(deadlines):
                deadline = deadlines[offset]
            else:
                deadline = binding.deadline_ms
            enqueue_entries.append((block_hash, seq, deadline))
        self._enqueue_shards(binding, enqueue_entries)

    # ------------------------------------------------------------- 内部

    def _note_segment_block(self, block_id: str, ok: bool, nbytes: int = 0) -> None:
        """累计段内分片块终态（D266）：段内逻辑块全部终态后产一条段完成事件。

        分片只计一次，重复完成或迟到事件忽略；一个逻辑块的全部分片都成功
        才进完成集合，任一分片失败即进失败集合，二者不相交。段事件交调度器
        释放该段预留。
        """
        scope = self._block_scope.get(block_id)
        if scope is None:
            return
        scheduler = self._scheduler
        event: SegmentDoneEvent | None = None
        shard_index = self._shard_index_of.get(block_id, 0)
        with self._segment_lock:
            if scope.emitted:
                return
            seq = scope.block_seq_by_id.get(block_id)
            if seq is None:
                return
            if not ok and seq not in scope.failed:
                # 失败分片立即把整块记失败：同块其余分片不必再等。
                scope.note(block_id, shard_index, False)
            elif ok:
                scope.note(block_id, shard_index, True)
            if ok:
                scope.transferred_bytes += nbytes or self._block_bytes
            if len(scope.completed) + len(scope.failed) < scope.block_count:
                return
            scope.emitted = True
            completed_seqs = frozenset(scope.completed)
            failed_seqs = frozenset(scope.failed)
            if not failed_seqs:
                result = "ok"
            elif not completed_seqs:
                result = "failed"
            else:
                result = "partial"
            event = SegmentDoneEvent(
                request_id=scope.request_id,
                start_block=scope.start_block,
                block_count=scope.block_count,
                result=result,
                completed_blocks=completed_seqs,
                failed_blocks=failed_seqs,
                transferred_bytes=scope.transferred_bytes,
                bitmap_version=scope.bitmap_version,
                deadline_ms=scope.deadline_ms,
                completed_ms=self._clock(),
                reason="transfer_failed" if failed_seqs else "",
            )
            # 段完成与回退日志（D270/D272）：字段与段事件同源，可按请求编号回查。
            logger.info(
                "kvferry transfer segment request_id=%s start_block=%d "
                "block_count=%d action=retrieve completed=%d failed=%d "
                "bytes=%d deadline_ms=%d bitmap_version=%d result=%s",
                scope.request_id,
                scope.start_block,
                scope.block_count,
                len(completed_seqs),
                len(failed_seqs),
                scope.transferred_bytes,
                scope.deadline_ms,
                scope.bitmap_version,
                result,
            )
            for block_hash in scope.block_seq_by_id:
                self._block_scope.pop(block_hash, None)
            scopes = self._request_segments.get(scope.request_id)
            if scopes is not None:
                scopes = [item for item in scopes if item is not scope]
                if scopes:
                    self._request_segments[scope.request_id] = scopes
                else:
                    self._request_segments.pop(scope.request_id, None)
        if event is not None and scheduler is not None:
            scheduler.on_segment_done(event)

    def _drop_request_segments(self, request_id: str) -> None:
        """请求终态清理段完成账（D266）：未完成段的块映射一并移除。"""
        with self._segment_lock:
            scopes = self._request_segments.pop(request_id, ())
            for scope in scopes:
                for block_hash in scope.block_seq_by_id:
                    self._block_scope.pop(block_hash, None)
            self._request_plans.pop(request_id, None)
            self._request_seqs.pop(request_id, None)

    def _build_buffer(self) -> tuple[PinnedPool, SharedPinnedAllocator | None]:
        """构造接收落点缓冲（D63）：共享 pinned 中转区优先，建不起来退进程内池。

        返回 (池, 共享分配器)；分配器为 None 表示降级形态（R52 同口径的降级
        面），调用方据返回接线两段式或单段式装配。池完全建不起来时抛错，
        由 _ensure_ready 按未就绪收口。
        """
        total_bytes = int(self._cfg.recv_buffer_mib) * 1024 * 1024
        shared_alloc: SharedPinnedAllocator | None = None
        try:
            shared_alloc = SharedPinnedAllocator(
                total_bytes, pinned_fallback=self._cfg.pinned_fallback
            )
            buffer = PinnedPool(
                total_bytes, self._block_bytes, allocator=shared_alloc.allocate
            )
        except (RuntimeError, ValueError) as exc:
            if shared_alloc is not None:
                shared_alloc.close()
                shared_alloc.unlink()
            # 共享区建不起来时退进程内缓冲：接收与装配照常，数据面不下沉，
            # 多进程命中由装配守卫拒绝。
            logger.warning(
                "kvferry transfer shared region unassembled reason=%s "
                "result=fallback_inprocess",
                exc,
            )
            # 降级池构造失败时异常向上抛，由 _ensure_ready 按未就绪收口。
            buffer = PinnedPool(total_bytes, self._block_bytes)
        return buffer, shared_alloc

    def _ensure_ready(self) -> bool:
        if self._scheduler is not None:
            return True
        if self._block_bytes <= 0:
            logger.warning(
                "kvferry transfer engine uninitialized reason=block_bytes_unknown "
                "result=unassembled"
            )
            return False
        from .upstream import SchedulerRegistrar

        try:
            buffer, shared_alloc = self._build_buffer()
        except (RuntimeError, ValueError) as exc:
            logger.warning(
                "kvferry transfer buffer unassembled reason=%s result=unassembled",
                exc,
            )
            return False
        self._buffer = buffer
        self._shared_alloc = shared_alloc
        if shared_alloc is not None:
            # 共享中转区形态走两段式（D63/D64）：收满只置已收并保留槽，等
            # worker 从共享区拷走后经装配回执释放槽。
            self._assembly = Assembly(
                self._buffer,
                self._copy_to_hbm,
                self._on_assembly_single_stage,
                on_data_complete=self._on_block_received,
                on_assembly_complete=self._on_block_assembled,
                defer_slot_release=True,
                num_layers=self._num_layers,
                block_offset_of=self._offsets.get,
                block_bases_of=self._shard_bases.get,
                block_id_of_base=self._block_id_of_base,
                on_segment_failed=self._on_segment_failed,
                on_segment_assembled=self._on_segment_assembled,
            )
        else:
            self._assembly = Assembly(
                self._buffer,
                self._copy_to_hbm,
                self._on_assembly_single_stage,
                num_layers=self._num_layers,
                block_offset_of=self._offsets.get,
                block_bases_of=self._shard_bases.get,
                block_id_of_base=self._block_id_of_base,
                on_segment_failed=self._on_segment_failed,
                on_segment_assembled=self._on_segment_assembled,
            )
        self._scheduler = Scheduler(
            self._cfg,
            self._table,
            self._buffer,
            self._clock,
            self._send_request,
            self._handle_abort,
            self._handle_request_done,
            cap=self._buffer.slot_count,
            num_layers=self._num_layers,
            flush_sends=self.flush_sends,
        )
        # 接收侧复用调度出队预占的槽（D63/D64 槽账本单一来源）：装配中心在
        # Scheduler 之前构造，此处后置注入。
        self._assembly.set_slot_provider(self._scheduler.take_inflight_slot)
        # 层就绪账本：层事件既有订阅回调处落一条 layer_ready。
        self._scheduler.layer_aggregator.subscribe(self._on_layer_event)
        self._registrar = SchedulerRegistrar(self._scheduler)
        logger.info(
            "kvferry transfer engine assembled storage_addr=%s transfer_addr=%s "
            "block_bytes=%d slots=%d crc_impl=%s result=ready",
            self._storage_addr,
            self._transfer_addr,
            self._block_bytes,
            self._buffer.slot_count,
            crc_impl(),
        )
        return True

    def _copy_to_hbm(self, payload: memoryview, block_id: str, _offset: int) -> None:
        # 降级形态没有共享中转区，视图侧留一份块字节快照；worker 从 data()
        # 取走后同步写进块槽位。快照在槽回池前完成，避免槽复用改字节。
        self._payloads[block_id] = bytes(payload)

    def _on_assembly_single_stage(self, event: Any) -> None:
        payload = self._payloads.get(event.block_id)
        if payload is None:
            return
        self._note_segment_block(event.block_id, True, len(payload))
        scheduler = self._scheduler
        if scheduler is not None:
            scheduler.on_block_done(event.block_id, len(payload))

    def _on_block_received(self, event: Any) -> None:
        # 两段式数据面完成（D64）：只置已收，槽与额度保留，等装配回执。
        request_id = self._block_requests.get(event.block_id, "")
        if event.slot_index is not None and request_id:
            self._received[event.block_id] = (
                request_id,
                event.slot_index * self._block_bytes,
            )
        scheduler = self._scheduler
        if scheduler is not None and event.nbytes:
            scheduler.on_block_done(event.block_id, event.nbytes, assembled=False)

    def _on_block_assembled(self, event: Any) -> None:
        # 两段式装配完成：worker 已把槽内数据拷进 HBM，块置已装配并释放槽。
        self._received.pop(event.block_id, None)
        scheduler = self._scheduler
        if scheduler is None:
            return
        request_id = self._block_requests.get(event.block_id)
        self._note_segment_block(event.block_id, True, self._block_bytes)
        if request_id:
            scheduler.on_block_assembled(request_id, event.block_id)

    def _on_segment_failed(
        self, request_id: str, block_id: str, layer_no: int, reason: str
    ) -> None:
        # R91 段失败按块级失败即时上报：不再静默等待期限兜底，缩短撤读到
        # 重算的时延；在飞其余层段由段账本按 discarded 读掉丢弃。
        self._drop_pending_block(block_id)
        self._discard_failed_slots(request_id, (block_id,))
        self._note_segment_block(block_id, False)
        scheduler = self._scheduler
        if scheduler is None:
            return
        scheduler.on_block_failed(block_id, f"segment_{layer_no}:{reason}")

    def _on_segment_assembled(
        self, request_id: str, block_id: str, layer_no: int
    ) -> None:
        # D109 段回执喂层聚合：第 l 层全部命中块的第 l 段装配齐才产生层 l
        # 事件（D149 段账本记账口径）。数据帧不带请求号（接收循环传空），
        # 按块到请求的登记映射补全，否则层账本按空请求号记账永不聚合，
        # 等待回调只能等期限出口（实测取回块到期限失败后重算）。
        if not request_id:
            request_id = self._block_requests.get(block_id, "")
        if self._timing:
            self._record_segment_timing(block_id)
        scheduler = self._scheduler
        if scheduler is None:
            return
        scheduler.on_segment_assembled(request_id, block_id, layer_no)

    def _record_segment_timing(self, block_id: str) -> None:
        """记录一块的分段耗时，末段装配齐后记一条并清账。"""
        now_ns = time.monotonic_ns()
        first_ns = self._seg_first_ns.setdefault(block_id, now_ns)
        self._seg_last_ns[block_id] = now_ns
        count = self._seg_counts.get(block_id, 0) + 1
        self._seg_counts[block_id] = count
        if count < self._num_layers:
            return
        send_ns = self._send_ns.pop(block_id, None)
        last_ns = self._seg_last_ns.pop(block_id, now_ns)
        self._seg_first_ns.pop(block_id, None)
        self._seg_counts.pop(block_id, None)
        if send_ns is None:
            return
        logger.info(
            "kvferry transfer block timing block_id=%s layers=%d bytes=%d "
            "send_to_first_ms=%.3f first_to_last_ms=%.3f send_to_last_ms=%.3f",
            block_id,
            self._num_layers,
            self._block_bytes,
            max(0, first_ns - send_ns) / 1e6,
            (last_ns - first_ns) / 1e6,
            (last_ns - send_ns) / 1e6,
        )

    def _handle_abort(self, event: AbortEvent) -> None:
        # 撤读先清待发批次：已撤读请求的剩余层段不再发送。
        self._drop_pending(event.request_id, event.failed_block_ids)
        # 直连撤读（D246）：未完成直连块逐槽回池，撤读事件同步发给存储节点
        # 释放段 pin。
        self._release_direct_blocks(event.request_id, event.failed_block_ids)
        self._first_frame_seen.discard(event.request_id)
        start_ns = self._starts.get(event.request_id)
        duration_ms = 0
        if start_ns is not None:
            duration_ms = (time.monotonic_ns() - start_ns) // 1_000_000
        get_ledger().record(
            "abort",
            request_id=event.request_id,
            completed=len(event.completed_block_ids),
            failed=len(event.failed_block_ids),
            bytes=event.transferred_bytes,
            duration_ms=duration_ms,
            reason=getattr(event, "reason", "") or None,
        )
        self._discard_failed_slots(event.request_id, event.failed_block_ids)
        self._drop_request_segments(event.request_id)
        if self._on_abort is not None:
            self._on_abort(self._translate_event(event))

    def _translate_event(self, event: Any) -> Any:
        """分片块终态事件回到逻辑块口径（D61）。

        调度器按分片块记账；上游按逻辑块判断失败与重算。一个逻辑块的全部
        分片都在完成集合里才算完成，任一分片在失败集合里且未完成即失败；
        前缀深度按逻辑块重算，缺一个分片的逻辑块不进前缀。单分片布局原样
        返回，不复制事件。
        """
        if self._shard_count == 1:
            return event
        completed = frozenset(event.completed_block_ids)
        failed = frozenset(event.failed_block_ids)
        completed_logical: list[str] = []
        failed_logical: list[str] = []
        completed_seqs: set[int] = set()
        seen: set[str] = set()
        for block_id in sorted(completed):
            block_hash = self._logical_hash(block_id)
            if block_hash in seen:
                continue
            shard_ids = self._shard_ids_of(block_hash)
            if not all(shard_id in completed for shard_id in shard_ids):
                continue
            seen.add(block_hash)
            completed_logical.append(block_hash)
            seq = self._shard_seq.get(shard_ids[0], -1)
            if seq >= 0:
                completed_seqs.add(seq)
        for block_id in sorted(failed):
            block_hash = self._logical_hash(block_id)
            if block_hash in seen:
                continue
            seen.add(block_hash)
            failed_logical.append(block_hash)
        prefix_depth = 0
        while prefix_depth in completed_seqs:
            prefix_depth += 1
        return replace(
            event,
            completed_block_ids=frozenset(completed_logical),
            failed_block_ids=frozenset(failed_logical),
            prefix_depth=prefix_depth,
        )

    def _handle_request_done(self, event: RequestDoneEvent) -> None:
        self._drop_pending(event.request_id, event.failed_block_ids)
        # 请求终态（D246）：剩余直连块槽回池；失败直连块的段 pin 经 failed
        # 回执释放，成功块已逐块回执，不重复通知。
        blocks = self._direct_request_blocks.pop(event.request_id, None)
        if blocks is not None:
            for block_id in blocks:
                self._drop_direct_slot(block_id)
            failed_blocks = [
                block_id for block_id in blocks if block_id in event.failed_block_ids
            ]
            if failed_blocks:
                self._notify_pin_receipt(event.request_id, failed_blocks, "failed")
        self._first_frame_seen.discard(event.request_id)
        self._discard_failed_slots(event.request_id, event.failed_block_ids)
        self._drop_request_segments(event.request_id)
        self._log_request_done(event)
        if self._on_request_done is not None:
            self._on_request_done(self._translate_event(event))
        self._release_request_keys(event.request_id)

    def _release_request_keys(self, request_id: str) -> None:
        """请求终态释放按块登记的映射（D323）。

        同一块可被多个在飞请求引用，按引用计数删除；计数归零才移除，
        避免并发请求取回路径查不到基址。
        """
        with self._lock:
            entry = self._request_keys.pop(request_id, None)
            if entry is None:
                return
            hash_keys, shard_keys, base_keys = entry
            for key in hash_keys:
                if self._dec_ref(self._hash_refs, key):
                    self._shard_bases.pop(key, None)
                    self._logical_shards.pop(key, None)
            for key in shard_keys:
                if self._dec_ref(self._shard_refs, key):
                    self._offsets.pop(key, None)
                    self._direct_segments.pop(key, None)
                    self._shard_logical.pop(key, None)
                    self._shard_index_of.pop(key, None)
                    self._shard_nodes.pop(key, None)
                    self._shard_seq.pop(key, None)
                    self._block_requests.pop(key, None)
            for key in base_keys:
                if self._dec_ref(self._base_refs, key):
                    self._base_to_shard.pop(key, None)

    @staticmethod
    def _dec_ref(refs: dict[Any, int], key: Any) -> bool:
        left = refs.get(key, 0) - 1
        if left > 0:
            refs[key] = left
            return False
        refs.pop(key, None)
        return True

    def _on_layer_event(self, event: Any) -> None:
        """层事件订阅回调：层 l 全部块装配齐时落一条 layer_ready。"""
        get_ledger().record(
            "layer_ready",
            request_id=event.request_id,
            layer_no=event.layer_no,
        )

    def _discard_failed_slots(self, request_id: str, failed_block_ids: Any) -> None:
        # 两段式下失败块占用的槽由终态事件驱动回池（D64）：撤读与期限把块置
        # 失败后装配回执不会到来，槽在此释放；不在映射里的块无槽占用。
        for block_id in failed_block_ids or ():
            self._received.pop(block_id, None)
            # 直连槽兜底回池（D247）：pop 幂等，失败块槽已在直连分支释放时
            # 无槽可取。
            self._drop_direct_slot(block_id)
            if self._timing:
                self._send_ns.pop(block_id, None)
                self._seg_first_ns.pop(block_id, None)
                self._seg_last_ns.pop(block_id, None)
                self._seg_counts.pop(block_id, None)
            if self._assembly is not None:
                self._assembly.discard(request_id, block_id)

    def complete_assembly_receipt(self, request_id: str, block_id: str) -> bool:
        """worker 侧装配回执入口（D64）：释放槽并推进块状态。

        回执经 stats 通道从 worker 进程回流，scheduler 侧消费点调用本方法。
        已释放、已失败或迟到的回执返回 False，按迟到事件忽略。

        段信息（D267）：请求登记过段裁决时按段核账。同段内先到的块不参与
        核账（其余块仍在途），等请求内全部取回块终态后才判定缺段，避免把
        正常在途块误判成缺块回退；缺段块按既有失败出口回退，已取回段保留。
        """
        if self._assembly is None:
            return False
        with self._segment_lock:
            plan = self._request_plans.get(request_id)
            seqs = self._request_seqs.get(request_id) if plan is not None else None
        if plan is None or not plan.segments or not seqs:
            return self._assembly.complete_assembly(request_id, block_id)
        states = {
            seq: self.state(request_id, block_hash)
            for seq, block_hash in seqs.items()
        }
        if any(state == "pending" for state in states.values()):
            # 还有取回块在途：先按单块既有口径推进，段核账等终态齐后再做。
            return self._assembly.complete_assembly(request_id, block_id)
        assembled = {seq for seq, state in states.items() if state == "done"}
        number = next(
            (seq for seq, block_hash in seqs.items() if block_hash == block_id),
            None,
        )
        if number is not None:
            assembled.add(number)
        return self._assembly.complete_assembly(
            request_id,
            block_id,
            segments=plan.segments,
            assembled_blocks=assembled,
            block_number=number,
            bitmap=plan.bitmap,
            bitmap_blocks=plan.bitmap_blocks,
            bitmap_version=plan.bitmap_version,
        )

    def _log_request_done(self, event: RequestDoneEvent) -> None:
        """取回批次完成打点（批级聚合）：blocks、bytes、耗时与结果。

        一次取回的块集合终态记一条 INFO，不逐块刷屏；打点纯旁路，先于上游
        完成回调执行，不改变行为与性能语义。
        """
        start_ns = self._starts.pop(event.request_id, None)
        duration_ms = 0
        if start_ns is not None:
            duration_ms = (time.monotonic_ns() - start_ns) // 1_000_000
        completed = len(event.completed_block_ids)
        failed = len(event.failed_block_ids)
        if failed == 0:
            result = "ok"
        elif completed == 0:
            result = "failed"
        else:
            result = "partial"
        logger.info(
            "kvferry transfer request done request_id=%s blocks=%d bytes=%d "
            "duration_ms=%d result=%s",
            event.request_id,
            completed + failed,
            event.transferred_bytes,
            duration_ms,
            result,
        )
        get_ledger().record(
            "done",
            request_id=event.request_id,
            blocks=completed + failed,
            completed=completed,
            failed=failed,
            bytes=event.transferred_bytes,
            duration_ms=duration_ms,
            result=result,
        )

    def _send_request(self, batch: Sequence[Any]) -> None:
        """登记一批待发块（R130）：发送推迟到调度步末尾的 flush_sends。"""
        if self._on_fetch_start is not None:
            # 出队首发回调（D101 取回发起取点）：逐块触发，首发块判重在
            # 回调侧；发送失败不影响取点（出队即发起，R71）。
            for block in batch:
                self._on_fetch_start(block.request_id)
        if not batch:
            return
        with self._pending_lock:
            for block in batch:
                if block.block_id in self._cancelled_blocks:
                    continue
                request_id = getattr(block, "request_id", "") or ""
                self._pending_sends.setdefault(request_id, []).append(block)

    def flush_sends(self) -> None:
        """按层轮转发送全部待发批次（R130）。

        同一 tick 内多个请求的批次按层交错：先发全部请求的 layer 0，再发
        全部请求的 layer 1，直到各自的层游标推进到全部层；每层按批内块序
        发该块的段帧。一次调用发完所有层，不把单批拆到多个 tick。无待发时
        直接返回。
        """
        with self._pending_lock:
            if not self._pending_sends:
                return
            pending = list(self._pending_sends.items())
            self._pending_sends.clear()
            cancelled = set(self._cancelled_blocks)
            live: list[tuple[str, list[Any]]] = []
            snapshot_ids: list[str] = []
            for request_id, blocks in pending:
                snapshot_ids.extend(block.block_id for block in blocks)
                remaining = [
                    block for block in blocks if block.block_id not in cancelled
                ]
                if remaining:
                    live.append((request_id, remaining))

        if not live:
            with self._pending_lock:
                for request_id, _ in pending:
                    self._layer_cursor.pop(request_id, None)
                for block_id in snapshot_ids:
                    self._cancelled_blocks.discard(block_id)
            return
        # 按块分面（D247）：直连记账里的块不发请求帧，批次交 DirectReader
        # 直落池槽位；其余块走既有帧面，混合来源按块各自选面。
        direct = self._direct
        direct_live: list[tuple[str, list[Any]]] = []
        frame_live: list[tuple[str, list[Any]]] = []
        for request_id, blocks in live:
            direct_blocks = [
                block for block in blocks if block.block_id in self._direct_segments
            ]
            frame_blocks = [
                block for block in blocks if block.block_id not in self._direct_segments
            ]
            if direct_blocks:
                direct_live.append((request_id, direct_blocks))
            if frame_blocks:
                frame_live.append((request_id, frame_blocks))
        if direct is not None and direct_live:
            self._flush_direct(direct, direct_live)
        cursors = {
            request_id: self._layer_cursor.get(request_id, 0)
            for request_id, _ in frame_live
        }
        if not frame_live:
            with self._pending_lock:
                for request_id, _ in direct_live:
                    self._layer_cursor.pop(request_id, None)
                for block_id in snapshot_ids:
                    self._cancelled_blocks.discard(block_id)
            return
        with self._send_lock:
            self._flush_live(frame_live, cursors, snapshot_ids)

    def _flush_direct(
        self,
        direct: Any,
        pending: list[tuple[str, list[Any]]],
    ) -> None:
        """直连分支（D247）：同主机块不发请求帧，批次交 DirectReader 按层段
        偏移调 read_into 直落池槽位。

        cuFileRead 短读或非零按该块失败，槽回池、原因记 short_read（D247）；
        读满后设备内算 CRC32C 与 source_crc 比对（D247、R145），不符槽回池按
        块失败；通过后经读后校验回执通知存储节点释放段 pin（D246），传输
        stream 设备内拷进 KV 块，完成事件按既有口径产生。池满不发起直读，
        批次放回待发队列，背压与既有接收暂停一致（D247）。"""
        pool = direct.pool
        for request_id, blocks in pending:
            back: list[Any] = []
            for block in blocks:
                with self._pending_lock:
                    if block.block_id in self._cancelled_blocks:
                        continue
                slot = pool.acquire()
                if slot is None:
                    back.append(block)
                    continue
                account = self._direct_segments.get(block.block_id)
                if account is None:
                    pool.release(slot)
                    scheduler = self._scheduler
                    if scheduler is not None:
                        scheduler.on_block_failed(
                            block.block_id, "segment_unregistered"
                        )
                    continue
                self._direct_slots[block.block_id] = slot
                self._read_direct_block(direct, request_id, block, account, slot)
            if back:
                with self._pending_lock:
                    self._pending_sends.setdefault(request_id, []).extend(back)

    def _read_direct_block(
        self,
        direct: Any,
        request_id: str,
        block: Any,
        account: _DirectAccount,
        slot: Any,
    ) -> None:
        """一块的直连读执行：逐层段 read_into、设备内校验、完成与回执。"""
        scheduler = self._scheduler
        start_ns = time.monotonic_ns()
        crc_result = "ok"
        try:
            handle = direct.reader.open_segment(account.segment_path)
        except OSError:
            self._drop_direct_slot(block.block_id)
            self._direct_fail(request_id, block.block_id, "open_failed")
            self._log_direct_read(
                direct, block.block_id, request_id, account, "open_failed", start_ns
            )
            return
        failed_reason: str | None = None
        for layer_no in range(self._num_layers):
            file_offset = account.segment_offset + layer_no * self._layer_bytes
            dev_ptr = slot.dev_ptr + layer_no * self._layer_bytes
            try:
                got = direct.reader.read_into(
                    handle, dev_ptr, self._layer_bytes, file_offset
                )
            except (CuFileError, OSError):
                failed_reason = "short_read"
                break
            if got != self._layer_bytes:
                failed_reason = "short_read"
                break
        try:
            direct.reader.close_handle(handle)
        except (CuFileError, OSError):
            pass
        # 读后校验（D247、R145）：设备内算 CRC32C 与 source_crc 比对，不符
        # 槽回池、块并入失败集合；设备内校验入口运行期失败同按块失败收口
        # （crc_error），不沿 flush_sends 向调度驱动传播。
        if failed_reason is None:
            try:
                got_crc = direct.pool.crc(slot, self._block_bytes)
            except DirectError:
                failed_reason = "crc_error"
            else:
                if got_crc != account.source_crc:
                    failed_reason = "crc_mismatch"
        if failed_reason is not None:
            crc_result = failed_reason
            self._drop_direct_slot(block.block_id)
            self._direct_fail(request_id, block.block_id, failed_reason)
        else:
            pool = direct.pool
            pool.mark_ready(slot)
            if direct.device_copy is not None:
                try:
                    direct.device_copy(slot, block.block_id)
                except Exception:
                    # 设备内拷贝失败按该块失败处理：槽回池、块并入失败集合。
                    self._drop_direct_slot(block.block_id)
                    self._direct_fail(request_id, block.block_id, "copy_failed")
                    self._log_direct_read(
                        direct,
                        block.block_id,
                        request_id,
                        account,
                        "copy_failed",
                        start_ns,
                    )
                    return
            pool.mark_copied(slot)
            self._direct_slots.pop(block.block_id, None)
            self._note_segment_block(block.block_id, True, self._block_bytes)
            if scheduler is not None:
                for layer_no in range(self._num_layers):
                    scheduler.on_segment_assembled(request_id, block.block_id, layer_no)
                scheduler.on_block_done(
                    block.block_id, self._block_bytes, assembled=True
                )
            self._notify_pin_receipt(request_id, [block.block_id], "ok")
        self._log_direct_read(
            direct, block.block_id, request_id, account, crc_result, start_ns
        )

    def _log_direct_read(
        self,
        direct: Any,
        block_id: str,
        request_id: str,
        account: _DirectAccount,
        crc_result: str,
        start_ns: int,
    ) -> None:
        """直连读打点（logging.md 传输引擎节）：segment 记段文件名，路径不落
        日志（D246 既有规定），打点不改变业务行为。"""
        duration_ms = (time.monotonic_ns() - start_ns) // 1_000_000
        logger.info(
            "kvferry transfer direct read block_id=%s request_id=%s mode=%s "
            "segment=%s crc_result=%s duration_ms=%d",
            block_id,
            request_id,
            direct.mode,
            os.path.basename(account.segment_path),
            crc_result,
            duration_ms,
        )

    def _direct_fail(self, request_id: str, block_id: str, reason: str) -> None:
        self._note_segment_block(block_id, False)
        scheduler = self._scheduler
        if scheduler is not None:
            scheduler.on_block_failed(block_id, reason)

    def _drop_direct_slot(self, block_id: str) -> None:
        """直连槽回池（pop 幂等）：失败、撤读与终态三条路径共用。"""
        slot = self._direct_slots.pop(block_id, None)
        if slot is None or self._direct is None:
            return
        try:
            self._direct.pool.release(slot)
        except ValueError:
            pass

    def _release_direct_blocks(self, request_id: str, failed_block_ids: Any) -> None:
        """撤读收尾（D246）：未完成直连块逐槽回池，撤读事件同步发给存储
        节点释放段 pin。"""
        blocks = self._direct_request_blocks.get(request_id)
        if blocks is None:
            return
        for block_id in blocks:
            self._drop_direct_slot(block_id)
        self._direct_request_blocks.pop(request_id, None)
        self._notify_pin_abort(request_id, list(blocks))

    def _notify_pin_receipt(
        self, request_id: str, block_ids: list[str], status: str
    ) -> None:
        """读后校验回执发送（D246）：失败打点不重试，段 pin 由存储节点按
        超期兜底释放（D254），打点形态对齐 RDMA 回执失败口径。"""
        receipt = self._direct.receipt if self._direct is not None else None
        if receipt is None:
            return
        try:
            receipt.complete_read(request_id, block_ids, status)
        except Exception as exc:
            logger.warning(
                "kvferry transfer direct receipt failed request_id=%s blocks=%d "
                "reason=%s result=fallback_pin_overdue",
                request_id,
                len(block_ids),
                type(exc).__name__,
            )

    def _notify_pin_abort(self, request_id: str, block_ids: list[str]) -> None:
        """撤读通知发送（D246）：失败打点不重试，段 pin 由存储节点按超期
        兜底释放（D254）。"""
        receipt = self._direct.receipt if self._direct is not None else None
        if receipt is None:
            return
        try:
            receipt.abort_read(request_id, block_ids)
        except Exception as exc:
            logger.warning(
                "kvferry transfer direct receipt failed request_id=%s blocks=%d "
                "reason=%s result=fallback_pin_overdue",
                request_id,
                len(block_ids),
                type(exc).__name__,
            )

    def _flush_live(
        self,
        pending: list[tuple[str, list[Any]]],
        cursors: dict[str, int],
        snapshot_ids: list[str],
    ) -> None:
        try:
            # 分片可落不同存储节点：按分片来源节点各建一条连接，缺失节点
            # 只让该节点上的分片失败，其余分片继续发送。
            nodes = {
                self._shard_nodes.get(block.block_id, "")
                for _, blocks in pending
                for block in blocks
            }
            socks: dict[str, socket.socket] = {}
            failed: dict[str, list[Any]] = {}
            for node in nodes:
                sock = self._connection_for(node)
                if sock is None:
                    failed.setdefault(node, [])
                else:
                    socks[node] = sock
            if failed:
                fail_pending: list[tuple[str, list[Any]]] = []
                for request_id, blocks in pending:
                    bad = [
                        block
                        for block in blocks
                        if self._shard_nodes.get(block.block_id, "") in failed
                    ]
                    if bad:
                        fail_pending.append((request_id, bad))
                        blocks = [block for block in blocks if block not in bad]
                self._fail_pending(fail_pending, "connect_failed")
                pending = [
                    (request_id, blocks)
                    for request_id, blocks in pending
                    if blocks
                ]
                if not pending:
                    return
            # 段寻址 = lookup 偏移 + l×层段字节（D146）。
            offsets = {
                block.block_id: self._offsets.get(block.block_id, 0)
                for _, blocks in pending
                for block in blocks
            }
            # 首帧账本：发首帧前按请求去重记一条。
            for request_id, blocks in pending:
                if not request_id or request_id in self._first_frame_seen:
                    continue
                self._first_frame_seen.add(request_id)
                get_ledger().record(
                    "first_frame", request_id=request_id, blocks=len(blocks)
                )
            if self._timing:
                # 发送时刻在发首帧前记录（P10）：同一 flush 内取同一个时钟
                # 读数，首段回执早于发送完成时读数仍非负。
                send_ns = time.monotonic_ns()
                for _, blocks in pending:
                    for block in blocks:
                        self._send_ns[block.block_id] = send_ns
            for layer_no in range(self._num_layers):
                for request_id, blocks in pending:
                    if layer_no < cursors.get(request_id, 0):
                        continue
                    sent = 0
                    for block in blocks:
                        with self._pending_lock:
                            if block.block_id in self._cancelled_blocks:
                                continue
                        sock = socks.get(self._shard_nodes.get(block.block_id, ""))
                        if sock is None:
                            continue
                        # 帧块 id 槽定长 64 字节、与 Go 侧逐字节一致（D58），只放
                        # 三段键的块哈希段（D312）：布局与分片两段在装载/保存计划
                        # 与出网请求面校验，字节与 CRC 不含这两段。
                        send_frame(
                            sock,
                            Frame(
                                type=FRAME_REQUEST,
                                block_id=self._frame_block_id(block.block_id),
                                segment_offset=offsets[block.block_id]
                                + layer_no * self._layer_bytes,
                                length=self._layer_bytes,
                            ),
                        )
                        sent += 1
                    if sent:
                        with self._pending_lock:
                            self._layer_cursor[request_id] = layer_no + 1
                        # 发送进度账本：每发完一个请求的一层记一条，
                        # 不逐帧记。
                        get_ledger().record(
                            "send_layer",
                            request_id=request_id,
                            layer_no=layer_no,
                            blocks=sent,
                        )
        except (ConnectionError, OSError) as exc:
            self._close_socket()
            self._fail_pending(pending, f"send_error:{type(exc).__name__}")
        finally:
            with self._pending_lock:
                for request_id, _ in pending:
                    self._layer_cursor.pop(request_id, None)
                for block_id in snapshot_ids:
                    self._cancelled_blocks.discard(block_id)

    def _fail_pending(self, pending: list[tuple[str, list[Any]]], reason: str) -> None:
        """按既有块失败语义上报一批待发块（连接或发送失败）。"""
        scheduler = self._scheduler
        if scheduler is None:
            return
        for _, blocks in pending:
            for block in blocks:
                self._note_segment_block(block.block_id, False)
                scheduler.on_block_failed(block.block_id, reason)

    def _drop_pending(
        self, request_id: str, block_ids: Sequence[str] | frozenset[str] = ()
    ) -> None:
        """请求终态时清掉待发批次与层游标，并标记其失败块不再发送。"""
        with self._pending_lock:
            self._pending_sends.pop(request_id, None)
            self._layer_cursor.pop(request_id, None)
            if block_ids:
                self._cancelled_blocks.update(block_ids)

    def _drop_pending_block(self, block_id: str) -> None:
        """块失败时把它从待发批次里摘掉，剩余层段不再发送。"""
        with self._pending_lock:
            self._cancelled_blocks.add(block_id)
            for request_id, blocks in list(self._pending_sends.items()):
                remaining = [block for block in blocks if block.block_id != block_id]
                if remaining:
                    self._pending_sends[request_id] = remaining
                else:
                    self._pending_sends.pop(request_id, None)

    def probe(self) -> bool:
        """数据面当前可达性（准入用）：已建连直接为真，未建连尝试一次建连。

        不可达时准入拒绝放行本请求，调用方按未命中处理、整请求重算，不再
        带着空块放行后在取回失败时补齐。建连失败记时刻，冷却窗口内后续
        请求直接判不可达。
        """
        if self._sock is not None:
            return True
        failed_ns = self._connect_failed_ns
        if failed_ns and time.monotonic_ns() - failed_ns <= _UNREACHABLE_COOLDOWN_NS:
            return False
        return self._ensure_connection() is not None

    def _transfer_addr_of(self, node: str) -> str:
        """分片来源节点的传输地址：存储 gRPC 端口加一（D58）。

        节点为空或就是配置的存储节点时用引擎建好的传输地址。
        """
        if not node or node == self._storage_addr:
            return self._transfer_addr
        host, sep, port = node.rpartition(":")
        if not sep:
            return self._transfer_addr
        try:
            return f"{host}:{int(port) + 1}"
        except ValueError:
            return self._transfer_addr

    def _connection_for(self, node: str) -> socket.socket | None:
        """按分片来源节点取连接，缺失时建连并起该节点的接收线程。

        配置的存储节点走 `_ensure_connection`：该路径承载可达性探测与建连
        冷却，连接复用同一条；其它节点按传输地址各自建连。
        """
        addr = self._transfer_addr_of(node)
        if addr == self._transfer_addr:
            return self._ensure_connection()
        sock = self._socks.get(addr)
        if sock is not None:
            return sock
        return self._connect_to(addr)

    def _ensure_connection(self) -> socket.socket | None:
        if self._sock is not None:
            return self._sock
        return self._connect_to(self._transfer_addr)

    def _connect_to(self, addr: str) -> socket.socket | None:
        if addr == self._transfer_addr and self._sock is not None:
            return self._sock
        try:
            sock = connect(addr, timeout_s=DEFAULT_TIMEOUT_S)
        except (OSError, ValueError) as exc:
            self._connect_failed_ns = time.monotonic_ns()
            logger.warning(
                "kvferry transfer connect failed addr=%s reason=%s result=unreachable",
                addr,
                type(exc).__name__,
            )
            return None
        # 数据通道鉴权首帧（D316）：配置了存储 token 时先发鉴权帧，存储端
        # 校验通过后才读 88 字节业务帧；发送失败按建立失败关闭连接。
        token = self._cfg.storage_token
        if token:
            try:
                send_auth(sock, token)
            except ConnectionError as exc:
                self._connect_failed_ns = time.monotonic_ns()
                logger.warning(
                    "kvferry transfer auth send failed addr=%s reason=%s "
                    "result=unauthenticated",
                    self._transfer_addr,
                    type(exc).__name__,
                )
                sock.close()
                return None
        self._connect_failed_ns = 0
        self._socks[addr] = sock
        if addr == self._transfer_addr:
            self._sock = sock
        thread = threading.Thread(
            target=self._receive_loop,
            args=(sock,),
            name=f"kvferry-transfer-recv-{addr}",
            daemon=True,
        )
        if addr == self._transfer_addr:
            self._recv_thread = thread
        self._recv_threads[addr] = thread
        thread.start()
        return sock

    def _receive_loop(self, sock: socket.socket) -> None:
        while not self._closed.is_set():
            try:
                ok = self._assembly.receive_data(sock, "", "")
            except (ConnectionError, OSError):
                break
            except Exception as exc:  # 帧异常关闭连接，块由期限撤读兜底。
                logger.warning(
                    "kvferry transfer receive failed reason=%s result=closed",
                    type(exc).__name__,
                    exc_info=True,
                )
                break
            if not ok:
                # 单帧校验失败已丢弃并回 failed，连接仍可继续；块由期限兜底。
                continue
        self._close_socket(sock)

    def _close_socket(self, sock: socket.socket | None = None) -> None:
        if sock is None:
            socks = list(self._socks.items())
            self._socks.clear()
            self._sock = None
        else:
            socks = [
                (addr, item) for addr, item in self._socks.items() if item is sock
            ]
            for addr, _ in socks:
                self._socks.pop(addr, None)
            if self._sock is sock:
                self._sock = None
        for _, item in socks:
            try:
                item.close()
            except OSError:
                pass
