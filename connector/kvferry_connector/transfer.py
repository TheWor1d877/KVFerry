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
import socket
import threading
import time
from collections.abc import Callable
from typing import Any

from .assembly import Assembly
from .buffer import PinnedPool
from .config import TransferConfig
from .conn import DEFAULT_TIMEOUT_S, connect, send_frame
from .frame import FRAME_REQUEST, Frame
from .scheduler import AbortEvent, RequestDoneEvent, Scheduler
from .state import BlockState, BlockTable

logger = logging.getLogger(__name__)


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
        clock: Callable[[], int] | None = None,
        on_abort: Callable[[AbortEvent], None] | None = None,
        on_request_done: Callable[[RequestDoneEvent], None] | None = None,
    ) -> None:
        self._storage_addr = storage_addr
        self._transfer_addr = transfer_addr
        self._lookup = lookup
        self._cfg = cfg
        self._clock = clock or _monotonic_ms
        self._on_abort = on_abort
        self._on_request_done = on_request_done
        self._block_bytes = int(block_bytes)
        self._lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._closed = threading.Event()
        self._sock: socket.socket | None = None
        self._recv_thread: threading.Thread | None = None
        self._payloads: dict[str, bytes] = {}
        self._offsets: dict[str, int] = {}
        # 取回批次起点：register 成功时登记 request_id 的单调时钟读数，
        # 完成打点取差值后清除。dict 读写受 GIL 保证原子，不引入同步点。
        self._starts: dict[str, int] = {}

        self._table = BlockTable()
        self._buffer: PinnedPool | None = None
        self._scheduler: Scheduler | None = None
        self._registrar: Callable[[Any], None] | None = None
        self._ensure_ready()

    # ------------------------------------------------------------- 视图

    @property
    def ready(self) -> bool:
        """运输引擎是否就绪：调度器与登记入口都已建立。"""
        return self._scheduler is not None and self._registrar is not None

    @property
    def scheduler(self) -> Scheduler | None:
        return self._scheduler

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
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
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
            self._starts[binding.request_id] = time.monotonic_ns()

        self._registrar(binding)

    # ------------------------------------------------------------- 内部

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

        total_bytes = int(self._cfg.recv_buffer_mib) * 1024 * 1024
        try:
            self._buffer = PinnedPool(total_bytes, self._block_bytes)
        except (RuntimeError, ValueError) as exc:
            logger.warning(
                "kvferry transfer buffer unassembled reason=%s result=unassembled",
                exc,
            )
            return False
        self._assembly = Assembly(
            self._buffer,
            self._copy_to_hbm,
            self._on_data_complete,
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
        )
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
        # 单进程引擎没有独立 HBM 装配区，视图侧留一份块字节快照；worker 从
        # data() 取走后同步写进块槽位。快照在槽回池前完成，避免槽复用改字节。
        self._payloads[block_id] = bytes(payload)

    def _on_data_complete(self, event: Any) -> None:
        payload = self._payloads.get(event.block_id)
        if payload is None:
            return
        scheduler = self._scheduler
        if scheduler is not None:
            scheduler.on_block_done(event.block_id, len(payload))

    def _handle_abort(self, event: AbortEvent) -> None:
        if self._on_abort is not None:
            self._on_abort(event)

    def _handle_request_done(self, event: RequestDoneEvent) -> None:
        self._log_request_done(event)
        if self._on_request_done is not None:
            self._on_request_done(event)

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

    def _send_request(self, block: Any) -> None:
        with self._send_lock:
            sock = self._ensure_connection()
            if sock is None:
                scheduler = self._scheduler
                if scheduler is not None:
                    scheduler.on_block_failed(block.block_id, "connect_failed")
                return
            offset = self._offsets.get(block.block_id, 0)
            try:
                send_frame(
                    sock,
                    Frame(
                        type=FRAME_REQUEST,
                        block_id=block.block_id,
                        segment_offset=offset,
                    ),
                )
            except (ConnectionError, OSError) as exc:
                self._close_socket()
                scheduler = self._scheduler
                if scheduler is not None:
                    scheduler.on_block_failed(
                        block.block_id, f"send_error:{type(exc).__name__}"
                    )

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
