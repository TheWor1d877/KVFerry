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
from typing import Any

from .assembly import Assembly
from .buffer import PinnedPool, SharedPinnedAllocator
from .config import TransferConfig
from .conn import DEFAULT_TIMEOUT_S, connect, send_frame
from .frame import FRAME_REQUEST, Frame
from .ledger import get_ledger
from .scheduler import AbortEvent, RequestDoneEvent, Scheduler
from .state import BlockState, BlockTable

logger = logging.getLogger(__name__)

# 取回分段计时开关（KVFERRY_TRANSFER_TIMING=1）：每块收齐层段后记一条
# INFO，给出请求帧发完到首段装配、首段到末段、发完到末段的毫秒数，供
# 每块耗时口径排查；缺省关闭，不改变生产日志体积与行为。
_TRANSFER_TIMING = os.environ.get("KVFERRY_TRANSFER_TIMING", "0") not in ("", "0")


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
    ) -> None:
        self._storage_addr = storage_addr
        self._transfer_addr = transfer_addr
        self._lookup = lookup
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
        # 待发队列与每请求层游标（M3/R130）：_send_request 只登记批次，
        # 调度步末尾 flush_sends 按层轮转发送，同一 tick 内多请求按层交错。
        self._pending_lock = threading.Lock()
        self._pending_sends: dict[str, list[Any]] = {}
        self._layer_cursor: dict[str, int] = {}
        # 已撤读或已失败的块：flush 前从待发队列移除，发送过程中按块跳过，
        # 避免向已撤读的块继续发剩余层段。
        self._cancelled_blocks: set[str] = set()
        self._closed = threading.Event()
        self._sock: socket.socket | None = None
        self._recv_thread: threading.Thread | None = None
        self._payloads: dict[str, bytes] = {}
        self._offsets: dict[str, int] = {}
        # 共享中转区账本（D63）：block_requests 记块哈希到请求 id，received
        # 记已收块的请求 id 与槽字节偏移，供 meta 下发与装配回执释放槽。
        self._block_requests: dict[str, str] = {}
        self._received: dict[str, tuple[str, int]] = {}
        self._shared_alloc: SharedPinnedAllocator | None = None
        # 取回批次起点：register 成功时登记 request_id 的单调时钟读数，
        # 完成打点取差值后清除。dict 读写受 GIL 保证原子，不引入同步点。
        self._starts: dict[str, int] = {}
        # 首帧账本（M1）：同一请求只记一次 first_frame，请求终态时清理。
        self._first_frame_seen: set[str] = set()
        # 分段计时账本：请求帧发完时刻、首段与末段装配时刻、已装配段数。
        # 只在开关打开时写入，块收齐层段后记一条并清除。
        self._timing = _TRANSFER_TIMING
        self._send_ns: dict[str, int] = {}
        self._seg_first_ns: dict[str, int] = {}
        self._seg_last_ns: dict[str, int] = {}
        self._seg_counts: dict[str, int] = {}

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
        """已收块在共享中转区的槽字节偏移；未收或降级形态返回 None。"""
        entry = self._received.get(block_hash)
        return entry[1] if entry is not None else None

    def segment_received(self, block_hash: str, layer_no: int) -> bool:
        """段就绪查询（D149）：读装配中心段账本就绪集合，供等待侧按段
        提前写；装配中心未建时返回 False。"""
        assembly = getattr(self, "_assembly", None)
        if assembly is None:
            return False
        return assembly.segment_received(block_hash, layer_no)

    def segment_data(self, block_hash: str, layer_no: int) -> memoryview | None:
        """段数据切片（D149）：装配槽视图按块内相对偏移 × 层段字节切段；
        段收齐清账后返回 None，取数由等待侧经块级整块字节兜底。"""
        assembly = getattr(self, "_assembly", None)
        if assembly is None:
            return None
        return assembly.segment_view(block_hash, layer_no)

    def block_bytes(self) -> int:
        return self._block_bytes

    def state(self, request_id: str, block_hash: str) -> str:
        record = self._table.get(request_id, block_hash)
        if record is None:
            return "pending"
        if record.state in (BlockState.RECEIVED, BlockState.ASSEMBLED):
            return "done"
        if record.state is BlockState.FAILED:
            return "failed"
        return "pending"

    def data(self, block_hash: str) -> memoryview | None:
        payload = self._payloads.get(block_hash)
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
        """命中登记：先查段偏移，再交给 SchedulerRegistrar 入队。"""
        if not self._ensure_ready() or self._registrar is None:
            raise RuntimeError("transfer engine is not initialized")
        start = binding.start_block
        end = start + binding.matched_blocks
        hashes = binding.block_hashes[start:end]
        results = self._lookup.lookup(hashes)
        if len(results) != len(hashes):
            raise RuntimeError(
                f"lookup returned {len(results)} entries for {len(hashes)} blocks"
            )
        offsets: list[int] = []
        for index, result in enumerate(results):
            if not result.found:
                raise RuntimeError(
                    f"block {hashes[index]!r} not found on storage {self._storage_addr}"
                )
            size = int(getattr(result, "block_bytes", 0) or 0)
            if size and size != self._block_bytes:
                raise RuntimeError(
                    f"block {hashes[index]!r} size {size} != engine block "
                    f"bytes {self._block_bytes}"
                )
            offsets.append(int(result.segment_offset))
        with self._lock:
            for block_hash, offset in zip(hashes, offsets, strict=True):
                self._offsets[block_hash] = offset
                self._block_requests[block_hash] = binding.request_id
            self._starts[binding.request_id] = time.monotonic_ns()

        self._registrar(binding)

    # ------------------------------------------------------------- 内部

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
        # 层就绪账本（M1）：层事件既有订阅回调处落一条 layer_ready。
        self._scheduler.layer_aggregator.subscribe(self._on_layer_event)
        self._registrar = SchedulerRegistrar(self._scheduler)
        logger.info(
            "kvferry transfer engine assembled storage_addr=%s transfer_addr=%s "
            "block_bytes=%d slots=%d result=ready",
            self._storage_addr,
            self._transfer_addr,
            self._block_bytes,
            self._buffer.slot_count,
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
        if request_id:
            scheduler.on_block_assembled(request_id, event.block_id)

    def _on_segment_failed(
        self, request_id: str, block_id: str, layer_no: int, reason: str
    ) -> None:
        # R91 段失败按块级失败即时上报：不再静默等待期限兜底，缩短撤读到
        # 重算的时延；在飞其余层段由段账本按 discarded 读掉丢弃。
        self._drop_pending_block(block_id)
        self._discard_failed_slots(request_id, (block_id,))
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
        # 撤读先清待发批次（M3）：已撤读请求的剩余层段不再发送。
        self._drop_pending(event.request_id, event.failed_block_ids)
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
        if self._on_abort is not None:
            self._on_abort(event)

    def _handle_request_done(self, event: RequestDoneEvent) -> None:
        self._drop_pending(event.request_id, event.failed_block_ids)
        self._first_frame_seen.discard(event.request_id)
        self._discard_failed_slots(event.request_id, event.failed_block_ids)
        self._log_request_done(event)
        if self._on_request_done is not None:
            self._on_request_done(event)

    def _on_layer_event(self, event: Any) -> None:
        """层事件订阅回调（M1）：层 l 全部块装配齐时落一条 layer_ready。"""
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
        """
        if self._assembly is None:
            return False
        return self._assembly.complete_assembly(request_id, block_id)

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
        """登记一批待发块（M3/R130）：发送推迟到调度步末尾的 flush_sends。"""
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
        """按层轮转发送全部待发批次（M3/R130）。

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
            cursors = {
                request_id: self._layer_cursor.get(request_id, 0)
                for request_id, _ in live
            }
        if not live:
            with self._pending_lock:
                for request_id, _ in pending:
                    self._layer_cursor.pop(request_id, None)
                for block_id in snapshot_ids:
                    self._cancelled_blocks.discard(block_id)
            return
        with self._send_lock:
            self._flush_live(live, cursors, snapshot_ids)

    def _flush_live(
        self,
        pending: list[tuple[str, list[Any]]],
        cursors: dict[str, int],
        snapshot_ids: list[str],
    ) -> None:
        try:
            sock = self._ensure_connection()
            if sock is None:
                self._fail_pending(pending, "connect_failed")
                return
            # 段寻址 = lookup 偏移 + l×层段字节（D146）。
            offsets = {
                block.block_id: self._offsets.get(block.block_id, 0)
                for _, blocks in pending
                for block in blocks
            }
            # 首帧账本（M1）：发首帧前按请求去重记一条。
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
                        send_frame(
                            sock,
                            Frame(
                                type=FRAME_REQUEST,
                                block_id=block.block_id,
                                segment_offset=offsets[block.block_id]
                                + layer_no * self._layer_bytes,
                                length=self._layer_bytes,
                            ),
                        )
                        sent += 1
                    if sent:
                        with self._pending_lock:
                            self._layer_cursor[request_id] = layer_no + 1
                        # 发送进度账本（M3）：每发完一个请求的一层记一条，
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

    def _fail_pending(
        self, pending: list[tuple[str, list[Any]]], reason: str
    ) -> None:
        """按既有块失败语义上报一批待发块（连接或发送失败）。"""
        scheduler = self._scheduler
        if scheduler is None:
            return
        for _, blocks in pending:
            for block in blocks:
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
                remaining = [
                    block for block in blocks if block.block_id != block_id
                ]
                if remaining:
                    self._pending_sends[request_id] = remaining
                else:
                    self._pending_sends.pop(request_id, None)

    def _ensure_connection(self) -> socket.socket | None:
        if self._sock is not None:
            return self._sock
        try:
            sock = connect(self._transfer_addr, timeout_s=DEFAULT_TIMEOUT_S)
        except (OSError, ValueError) as exc:
            logger.warning(
                "kvferry transfer connect failed addr=%s reason=%s result=unreachable",
                self._transfer_addr,
                type(exc).__name__,
            )
            return None
        self._sock = sock
        thread = threading.Thread(
            target=self._receive_loop,
            args=(sock,),
            name="kvferry-transfer-recv",
            daemon=True,
        )
        self._recv_thread = thread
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
                )
                break
            if not ok:
                # 单帧校验失败已丢弃并回 failed，连接仍可继续；块由期限兜底。
                continue
        self._close_socket()

    def _close_socket(self) -> None:
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
