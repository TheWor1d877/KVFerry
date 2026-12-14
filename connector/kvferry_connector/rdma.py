"""RDMA 数据通道接收端（D185、D184、R118、R119）。

传输路径用 verbs 的 RDMA READ 替代 TCP 帧收发：QP 按对端 exchange 地址在装配期建立、
数量取 rdma_qp_count；MR 对接收落点各注册一次并按缓冲区复用，传输路径不再
注册；CQ 完成事件由单独轮询线程取。单块超过 rdma_stripe_threshold_mib 时按
QP 数拆段，段长不超过单 WR 载荷上限 2 GiB（R140，单 QP 也拆），每段独立 post，
完成按段聚合回块，任一段失败整块失败（D185）。

接收落点分两档，装配期按拓扑与 ACS 状态确定：主机中转复用共享 pinned 中转区，
直落显存用连接器自管的显存中转池，读进池槽位后设备内拷进 KV 块（R119）。

请求结束后接收端向来源存储节点发读完成回执，撤读时逐 QP 撤未完成的段并同步
通知存储节点，暂存由存储节点按回执、撤读、rkey 超期三源任一到达释放（D184）。
数据面完成按随地址交换捎带的源端 CRC 比对，接收端不在数据路径上重算整块 CRC；
直落显存档 CPU 不接触落点数据，完成不走 CRC 比对，链路层 CRC 兜底传输误码
（R118）。

verbs 做成可注入抽象：VerbsDevice 定义通道最小契约，生产装配注入 pyverbs
设备；LoopbackVerbs 用进程内拷贝模拟 READ 语义供回环装置集成；系统探测失败按
装配失败处理，不回退 TCP（D121）。
"""

from __future__ import annotations

import logging
import threading
import time
from abc import ABC, abstractmethod
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

import grpc

from . import storage_pb2
from .buffer import PinnedPool, Slot, _load_cudart
from .config import (
    TransferConfig,
    build_storage_channel,
    storage_metadata,
)
from .frame import crc32c
from .layout import BlockKeyScope, require_scope
from .path import select_path
from .transfer import TransferEngine

logger = logging.getLogger(__name__)

# 单 WR 载荷上限（R140）：Soft-RoCE 内核限单 WR 载荷 2 GiB，真实网卡上限各异，
# 统一按该上限保守取值，段长不按设备分支。
_MAX_WR_PAYLOAD_BYTES = 2 * 1024**3

# 完成事件的成功状态值；其余取值均按段失败处理（D185）。
RDMA_OK = "ok"
# 接收落点两档（D185、R119）：直落显存与主机中转。
LANDING_HBM = "hbm"
LANDING_HOST = "host"

# 标定产出前的回环形态生效值（D60 缺省取标定值）：条带 QP 数与读完成回执
# 超时；超时口径取块期限加宽限，与存储节点 rkey 有效期同源（D60、D184）。
# QP 数缺省与存储侧 DefaultRDMAQPCount 同为 1：交换前导要求两端 QP 数相等，
# 一侧取 2 一侧取 1 时缺省交换必然失败（R142）。
_LOOPBACK_QP_COUNT = 1
_LOOPBACK_ACK_TIMEOUT_MS = 75_000


class RdmaError(RuntimeError):
    """verbs 通道操作失败。"""


@dataclass(frozen=True)
class RdmaCompletion:
    """CQ 完成事件：段粒度，status 非 RDMA_OK 表示该段 READ 失败（D185）。"""

    block_id: str
    request_id: str
    qp_index: int
    offset: int
    length: int
    status: str = RDMA_OK


class MrHandle:
    """注册内存区句柄：view 是注册区可写字节视图（D185）。

    真实 verbs 通道另带注册基址、本地键与远端键：post READ 按 addr 加段偏移
    写本地 SGE、按 lkey 取本地键；未注册内存的替身只需 view。
    """

    def __init__(
        self,
        view: memoryview,
        *,
        addr: int = 0,
        lkey: int = 0,
        rkey: int = 0,
        handle: Any | None = None,
    ) -> None:
        self.view = view
        self.addr = addr
        self.lkey = lkey
        self.rkey = rkey
        self.handle = handle


class QpHandle:
    """RC QP 句柄：post_read 提交一段远端 READ（D185）。"""

    def __init__(self, index: int, device: VerbsDevice) -> None:
        self._index = index
        self._device = device

    @property
    def index(self) -> int:
        return self._index

    def post_read(
        self,
        *,
        request_id: str,
        block_id: str,
        remote_addr: int,
        rkey: int,
        mr: MrHandle,
        offset: int,
        length: int,
    ) -> None:
        """提交一段 RDMA READ：远端注册内存字节直读进本地 MR 的 offset 偏移处。"""
        self._device.submit_read(
            qp_index=self._index,
            request_id=request_id,
            block_id=block_id,
            remote_addr=remote_addr,
            rkey=rkey,
            mr=mr,
            offset=offset,
            length=length,
        )

    def abort_pending(self, request_id: str) -> list[RdmaCompletion]:
        """撤该 QP 上指定请求未完成的段，返回被撤的完成事件（D184）。"""
        return self._device._abort_qp(self._index, request_id)  # noqa: SLF001


class VerbsDevice(ABC):
    """verbs 通道最小契约（D185）：实现可注入。

    装配期建立 QP 组并对接收落点注册 MR；运行期 poll 取完成事件，abort_pending
    逐 QP 撤指定请求未完成的段（D184）。
    """

    @abstractmethod
    def create_qp(self) -> QpHandle:
        """建立一个 RC QP。"""

    def start_group(
        self, source_node: str, exchange_addr: str, qp_count: int
    ) -> list[QpHandle]:
        """建立一组按对端 exchange 地址键控的 RC QP（D184、D185）。

        缺省实现循环 create_qp 供无参数交换的替身使用；真实通道按 exchange_addr
        与对端交换 QP 参数并迁 RTR、RTS。返回值与 qp_count 等长。
        """
        return [self.create_qp() for _ in range(qp_count)]

    @abstractmethod
    def register_memory(self, view: memoryview) -> MrHandle:
        """注册一段内存区，返回 MR 句柄；装配期对接收落点各调用一次（D185）。"""

    @abstractmethod
    def close_group(self, qps: list[QpHandle]) -> None:
        """销毁一组 QP（D185）：撤读重建与通道关闭时回收旧组，MR 依调用方释放。"""

    @abstractmethod
    def poll(self, batch: int, timeout_s: float) -> list[RdmaCompletion]:
        """从 CQ 取一批完成事件，无事件时最多等待 timeout_s。"""

    @abstractmethod
    def _abort_qp(self, qp_index: int, request_id: str) -> list[RdmaCompletion]:
        """撤指定 QP 上该请求未完成的段，返回被撤的完成事件（D184）。"""

    @abstractmethod
    def close(self) -> None:
        """释放 QP、MR 与通道资源。"""

    def submit_read(
        self,
        *,
        qp_index: int,
        request_id: str,
        block_id: str,
        remote_addr: int,
        rkey: int,
        mr: MrHandle,
        offset: int,
        length: int,
    ) -> None:
        """READ 提交统一入口：QpHandle.post_read 转发到实现方（D185）。"""
        self._execute_read(
            qp_index=qp_index,
            request_id=request_id,
            block_id=block_id,
            remote_addr=remote_addr,
            rkey=rkey,
            mr=mr,
            offset=offset,
            length=length,
        )

    @abstractmethod
    def _execute_read(
        self,
        *,
        qp_index: int,
        request_id: str,
        block_id: str,
        remote_addr: int,
        rkey: int,
        mr: MrHandle,
        offset: int,
        length: int,
    ) -> None:
        """实现方承接 READ 提交：拷贝或 DMA 由实现决定。"""


class LoopbackVerbs(VerbsDevice):
    """回环桩：READ 语义用进程内拷贝模拟，供回环装置集成与测试注入。

    remote_reader(remote_addr, rkey, length) 读远端注册内存，返回 None 或抛
    异常按段读失败产出完成事件；rkey 不符视为远端拒绝。post 的字节拷贝在
    提交时同步完成，完成事件按序进入 CQ 队列，由 poll 线程取出（D185）。
    """

    def __init__(
        self,
        remote_reader: Callable[[int, int, int], bytes | None] | None = None,
    ) -> None:
        self._reader = remote_reader
        self._cond = threading.Condition()
        self._completions: deque[RdmaCompletion] = deque()
        self._mrs: list[MrHandle] = []
        self._qp_count = 0
        self.mr_registrations = 0
        # READ 提交日志：(qp_index, remote_addr, offset, length, status)，供
        # 测试断言条带化拆段与 QP 轮转（D185）。
        self.read_log: list[tuple[int, int, int, int, str]] = []
        self.closed_groups: list[list[int]] = []
        self._closed = False

    def create_qp(self) -> QpHandle:
        with self._cond:
            if self._closed:
                raise RdmaError("verbs device is closed")
            self._qp_count += 1
            return QpHandle(self._qp_count - 1, self)

    def close_group(self, qps: list[QpHandle]) -> None:
        """回环替身无 QP 资源，记录回收的组索引供测试断言（D185）。"""
        with self._cond:
            self.closed_groups.append([qp.index for qp in qps])

    def start_group(
        self, source_node: str, exchange_addr: str, qp_count: int
    ) -> list[QpHandle]:
        """回环替身按 QP 数建组，不做参数交换（D184、D185）。"""
        return [self.create_qp() for _ in range(qp_count)]

    def register_memory(self, view: memoryview) -> MrHandle:
        with self._cond:
            if self._closed:
                raise RdmaError("verbs device is closed")
            self.mr_registrations += 1
            handle = MrHandle(view)
            self._mrs.append(handle)
            return handle

    def _execute_read(
        self,
        *,
        qp_index: int,
        request_id: str,
        block_id: str,
        remote_addr: int,
        rkey: int,
        mr: MrHandle,
        offset: int,
        length: int,
    ) -> None:
        status = RDMA_OK
        try:
            data = self._reader(remote_addr, rkey, length) if self._reader else None
            if data is None or len(data) != length:
                status = "read_error"
            else:
                mr.view[offset : offset + length] = data
        except Exception:
            status = "read_error"
        self.read_log.append((qp_index, remote_addr, offset, length, status))
        with self._cond:
            if self._closed:
                raise RdmaError("verbs device is closed")
            self._completions.append(
                RdmaCompletion(
                    block_id=block_id,
                    request_id=request_id,
                    qp_index=qp_index,
                    offset=offset,
                    length=length,
                    status=status,
                )
            )
            self._cond.notify()

    def poll(self, batch: int, timeout_s: float) -> list[RdmaCompletion]:
        with self._cond:
            if not self._completions and not self._closed:
                self._cond.wait(timeout_s)
            if not self._completions:
                return []
            count = min(batch, len(self._completions))
            return [self._completions.popleft() for _ in range(count)]

    def _abort_qp(self, qp_index: int, request_id: str) -> list[RdmaCompletion]:
        """撤该 QP 上指定请求未完成的段：完成队列中未取走的完成事件移除（D184）。"""
        with self._cond:
            kept: deque[RdmaCompletion] = deque()
            withdrawn: list[RdmaCompletion] = []
            for completion in self._completions:
                if (
                    completion.qp_index == qp_index
                    and completion.request_id == request_id
                ):
                    withdrawn.append(completion)
                else:
                    kept.append(completion)
            self._completions = kept
        return withdrawn

    def close(self) -> None:
        with self._cond:
            self._closed = True
            self._completions.clear()
            self._mrs.clear()
            self._cond.notify_all()


@dataclass
class _AggState:
    """一个在飞块的段聚合账目（D185）：完成按段聚合回块。"""

    request_id: str
    slot: Slot
    total_segments: int
    crc: int | None
    arrived: int = 0
    failed: bool = False


class RdmaQpGroup:
    """一个对端的 RC QP 组（D184、D185）：接收端按对端交换地址各建一组。

    组内 QP 数取 rdma_qp_count，进程生命周期内复用，不按请求重建；MR 对
    接收落点各槽注册一次并随组归属；READ 在组内 QP 上轮转 post，撤读逐 QP
    撤该组未完成的段（D184）。
    """

    def __init__(
        self,
        source_node: str,
        exchange_addr: str,
        device: VerbsDevice,
        qp_count: int,
        slot_views: list[memoryview],
    ) -> None:
        if qp_count <= 0:
            raise ValueError(f"qp_count must be positive, got {qp_count}")
        self.source_node = source_node
        self.exchange_addr = exchange_addr
        self._device = device
        self._qp_count = qp_count
        self._stale = False
        # 装配衔接期经 start_group 对该组建 QP：真实通道在此与对端交换参数并
        # 迁 RTR、RTS（D184、D185）；随后对接收落点各槽注册一次 MR，注册顺序
        # 与槽序一致；传输路径只 post READ，无注册调用。
        self.qps = device.start_group(source_node, exchange_addr, qp_count)
        self.mrs = [device.register_memory(view) for view in slot_views]

    @property
    def qp_count(self) -> int:
        return len(self.qps)

    @property
    def mr_count(self) -> int:
        return len(self.mrs)

    def post_read(
        self,
        *,
        segment_index: int,
        request_id: str,
        block_id: str,
        remote_addr: int,
        rkey: int,
        slot_index: int,
        offset: int,
        length: int,
    ) -> None:
        if slot_index >= self.mr_count:
            raise RdmaError(
                f"slot index {slot_index} exceeds registered MRs {self.mr_count}"
            )
        self.qps[segment_index % self.qp_count].post_read(
            request_id=request_id,
            block_id=block_id,
            remote_addr=remote_addr,
            rkey=rkey,
            mr=self.mrs[slot_index],
            offset=offset,
            length=length,
        )

    @property
    def stale(self) -> bool:
        """组内 QP 已在撤读中迁 ERROR，需重建并重新交换后才能再用。"""
        return self._stale

    def abort_request(self, request_id: str) -> set[str]:
        """撤读该组上该请求的段：逐 QP 撤未完成的段（D184）。

        撤读会把 QP 迁 ERROR，两端 PSN 不再可靠；整组标记 stale，由通道下次
        ensure_group 重建并重走 start_group 交换。
        """
        withdrawn: set[str] = set()
        for qp in self.qps:
            for completion in qp.abort_pending(request_id):
                withdrawn.add(completion.block_id)
        self._stale = True
        return withdrawn

    def reestablish(self) -> None:
        """销毁旧 QP 组，重建并重走 start_group 交换（D184、D185）。"""
        old = self.qps
        self._device.close_group(old)
        self.qps = []
        self.qps = self._device.start_group(
            self.source_node, self.exchange_addr, self._qp_count
        )
        self._stale = False

    def close(self) -> None:
        """销毁组内 QP（D185）：通道关闭或组被丢弃时回收，MR 由设备统一释放。"""
        qps = self.qps
        self.qps = []
        self._stale = True
        self._device.close_group(qps)


class RdmaChannel:
    """RDMA 数据通道（D184、D185）：按对端的 QP 组、MR 一次注册、CQ 轮询线程。

    QP 按对端交换地址各建一组，由 ensure_group 在装配衔接期建立并在进程生命
    周期内复用；接收落点槽由 slot_provider 提供（调度器出队预占的槽，D63 槽账本
    单一来源）；read_block 只 post READ，传输路径无注册调用；完成事件由单独
    轮询线程取，按段聚合回块。
    """

    def __init__(
        self,
        *,
        device: VerbsDevice,
        qp_count: int,
        exchange_addr: str | Callable[[str], str],
        stripe_threshold_bytes: int,
        poll_batch: int,
        block_bytes: int,
        slot_views: list[memoryview],
        slot_provider: Callable[[str], Slot | None],
        on_complete: Callable[[str, str, Slot, int], None],
        on_failed: Callable[[str, str, str], None],
        verify_crc: bool,
    ) -> None:
        if qp_count <= 0:
            raise ValueError(f"qp_count must be positive, got {qp_count}")
        if block_bytes <= 0:
            raise ValueError(f"block_bytes must be positive, got {block_bytes}")
        self._device = device
        self._qp_count = qp_count
        # 对端交换地址：QP 组按对端键控，同一对端的多个来源节点共用一组，
        # 避免多组对同一 storage QP 重复改写（D184、D185）。
        self._exchange_addr = (
            exchange_addr
            if callable(exchange_addr)
            else (lambda _source, addr=str(exchange_addr): addr)
        )
        self._stripe_threshold = stripe_threshold_bytes
        self._poll_batch = poll_batch
        self._block_bytes = block_bytes
        self._slot_views = slot_views
        self._slot_provider = slot_provider
        self._on_complete = on_complete
        self._on_failed = on_failed
        self._verify_crc = verify_crc
        self._groups: dict[str, RdmaQpGroup] = {}
        # 组字典与 stale 判定用独立通道锁；不并入 _agg_lock，避免交换期长持锁
        # 阻塞完成聚合。
        self._group_lock = threading.Lock()
        self._group_errors: dict[str, str] = {}
        self._agg_lock = threading.Lock()
        self._pending: dict[str, _AggState] = {}
        self._closing = threading.Event()
        self._poll_thread: threading.Thread | None = None

    def ensure_group(self, source_node: str) -> RdmaQpGroup:
        """按对端交换地址取 QP 组，缺失时装配一组（D184、D185）。

        组按对端 transfer_addr 键控，进程生命周期内复用；指向同一对端的多个
        来源节点共用一组，不重复建 QP 与 MR，也不对同一 storage QP 重复改写。
        撤读后组标记 stale，下次取用时重建 QP 组并重走 start_group 交换。
        """
        peer = self._exchange_addr(source_node)
        with self._group_lock:
            if peer in self._group_errors:
                raise RdmaError(
                    f"rdma group {peer} unavailable: {self._group_errors[peer]}"
                )
            group = self._groups.get(peer)
            if group is None:
                try:
                    group = RdmaQpGroup(
                        source_node, peer, self._device, self._qp_count, self._slot_views
                    )
                except Exception as exc:
                    # 组装配失败按不可用标记，后续块快速走 RDMA 失败路径。
                    self._group_errors[peer] = str(exc)
                    raise RdmaError(f"assemble rdma group {peer}: {exc}") from exc
                self._groups[peer] = group
            elif group.stale:
                try:
                    group.reestablish()
                except Exception as exc:
                    # 重交换失败只标记一次，不再反复建组。
                    self._group_errors[peer] = str(exc)
                    raise RdmaError(f"reestablish rdma group {peer}: {exc}") from exc
            return group

    def group_of(self, source_node: str) -> RdmaQpGroup | None:
        """读该来源节点对端已装配的组；未建组返回 None。"""
        peer = self._exchange_addr(source_node)
        with self._group_lock:
            return self._groups.get(peer)

    @property
    def qp_count(self) -> int:
        """每组 QP 数（D60 配置口径），组内复用。"""
        return self._qp_count

    @property
    def group_count(self) -> int:
        """已装配的对端 exchange 地址组数（D185 按对端 exchange 地址各建一组）。"""
        with self._group_lock:
            return len(self._groups)

    @property
    def mr_count(self) -> int:
        """每组对接收落点注册的 MR 数（每槽一次）。"""
        return len(self._slot_views)

    def start(self) -> None:
        """启动 CQ 轮询线程（D185）：完成事件由单独轮询线程取。"""
        if self._poll_thread is not None:
            return
        self._poll_thread = threading.Thread(
            target=self._poll_loop, name="kvferry-rdma-cq-poll", daemon=True
        )
        self._poll_thread.start()

    def read_block(
        self,
        *,
        request_id: str,
        block_id: str,
        source_node: str,
        remote_addr: int,
        rkey: int,
        crc: int | None,
    ) -> None:
        """按地址与 rkey 发起整块 READ，超阈值按 QP 数拆段（D185）。

        段在该来源节点的 QP 组上轮转 post，落点写该组注册的 MR；落点槽取
        调度器出队预占的槽，槽缺席（撤读竞态归还）按块失败上报。
        """
        slot = self._slot_provider(block_id)
        if slot is None:
            self._on_failed(block_id, request_id, "no_slot")
            return
        try:
            group = self.ensure_group(source_node)
        except Exception as exc:
            # 建组/重交换失败在该块按 RDMA 失败返回，绝不冒泡到调度 tick，
            # 也不回退 TCP。
            with self._agg_lock:
                self._pending.pop(block_id, None)
            self._on_failed(block_id, request_id, f"group_failed:{exc}")
            return
        segments = self._split_segments(self._block_bytes)
        with self._agg_lock:
            self._pending[block_id] = _AggState(
                request_id=request_id,
                slot=slot,
                total_segments=len(segments),
                crc=crc,
            )
        try:
            for index, (offset, length) in enumerate(segments):
                group.post_read(
                    segment_index=index,
                    request_id=request_id,
                    block_id=block_id,
                    remote_addr=remote_addr,
                    rkey=rkey,
                    slot_index=slot.index,
                    offset=offset,
                    length=length,
                )
        except RdmaError as exc:
            with self._agg_lock:
                self._pending.pop(block_id, None)
            self._on_failed(block_id, request_id, f"post_failed:{exc}")

    def abort_request(self, request_id: str, source_node: str) -> set[str]:
        """撤读该请求：撤该来源节点组上未完成的段，返回受影响的块 id（D184）。"""
        with self._agg_lock:
            cancelled = [
                block_id
                for block_id, state in self._pending.items()
                if state.request_id == request_id
            ]
            for block_id in cancelled:
                self._pending.pop(block_id, None)
        group = self.group_of(source_node)
        withdrawn = group.abort_request(request_id) if group is not None else set()
        return set(cancelled) | withdrawn

    def close(self) -> None:
        """停轮询线程、清在飞账目并释放通道资源。

        在飞账目先清：聚合账目持有落点槽视图，晚于共享中转区关闭会阻碍
        其释放（D63）。
        """
        self._closing.set()
        thread = self._poll_thread
        self._poll_thread = None
        if thread is not None:
            thread.join(timeout=2.0)
        with self._agg_lock:
            self._pending.clear()
        with self._group_lock:
            groups = list(self._groups.values())
            self._groups.clear()
            self._group_errors.clear()
        for group in groups:
            group.close()
        self._device.close()

    def _poll_loop(self) -> None:
        while not self._closing.is_set():
            completions = self._device.poll(self._poll_batch, timeout_s=0.05)
            if completions:
                self._dispatch(completions)

    def _split_segments(self, total: int) -> list[tuple[int, int]]:
        """条带化拆段（D185、R140）：超过阈值时段长取 QP 均分与单 WR 上限较小值。

        块大于单 WR 上限时即使单 QP 也必须拆；阈值判断取条带化阈值与单 WR
        上限的较小值，块不超过两者才整段 post。
        """
        if total <= min(self._stripe_threshold, _MAX_WR_PAYLOAD_BYTES):
            return [(0, total)]
        per = min(-(-total // self._qp_count), _MAX_WR_PAYLOAD_BYTES)
        segments: list[tuple[int, int]] = []
        offset = 0
        while offset < total:
            segments.append((offset, min(per, total - offset)))
            offset += per
        return segments

    def _dispatch(self, completions: list[RdmaCompletion]) -> None:
        for completion in completions:
            with self._agg_lock:
                state = self._pending.get(completion.block_id)
                if state is None:
                    # 段失败撤读或终态后的迟到完成，整块已定，丢弃（D185）。
                    continue
                state.arrived += 1
                if completion.status != RDMA_OK:
                    state.failed = True
                finished = state.failed or state.arrived >= state.total_segments
                if finished:
                    self._pending.pop(completion.block_id, None)
            if not finished:
                continue
            if state.failed:
                reason = (
                    completion.status
                    if completion.status != RDMA_OK
                    else "segment_failed"
                )
                self._on_failed(completion.block_id, state.request_id, reason)
            else:
                self._finish_block(completion.block_id, state)

    def _finish_block(self, block_id: str, state: _AggState) -> None:
        """收齐全部段后按源端 CRC 比对（R118）：不符整块失败，通过则完成。"""
        if (
            self._verify_crc
            and state.crc is not None
            and crc32c(bytes(state.slot.view[: self._block_bytes])) != state.crc
        ):
            self._on_failed(block_id, state.request_id, "crc_mismatch")
            return
        self._on_complete(block_id, state.request_id, state.slot, self._block_bytes)


class HbmStagingPool(PinnedPool):
    """直落显存中转池（R119）：连接器自管的预注册显存区，按块槽位划分。

    槽视图在装配期由通道统一注册 MR，READ 直写槽位；收齐后由传输 stream
    设备内拷进 KV 块，不把 vLLM 的 KV 池注册成 MR。回环装置无 CUDA 时槽位
    用普通内存模拟，生产注入显存分配器。
    """


class TopologyProbe:
    """拓扑与 ACS 探针（D185、R119）：装配期判定接收落点档位。

    direct_hbm_allowed 取设备能力探测：运行时能加载 cudart 即视为具备
    GPUDirect RDMA 条件，加载失败为 False；该结果与显存中转池是否装配共同
    决定接收落点。acs_intercepts 取 ACS 重路由状态，探测缺失时按 False 缺省，
    直落判定由拓扑支持主导。
    """

    def direct_hbm_allowed(self) -> bool:
        return _load_cudart() is not None

    def acs_intercepts(self) -> bool:
        return False


def select_landing(
    topology: TopologyProbe | None, hbm_pool: HbmStagingPool | None
) -> str:
    """接收落点两档判定（D185、R119），装配期一次确定。

    直落显存要求拓扑允许 GPUDirect RDMA、ACS 不拦截且显存中转池已装配；
    否则主机中转，复用共享 pinned 中转区。
    """
    probe = topology if topology is not None else TopologyProbe()
    if (
        hbm_pool is not None
        and probe.direct_hbm_allowed()
        and not probe.acs_intercepts()
    ):
        return LANDING_HBM
    return LANDING_HOST


class StagingReceiptClient:
    """读完成回执与撤读通知客户端（D184）：connector 作为客户端对接存储节点。

    回执与撤读是暂存三源释放的前两源；调用失败记日志返回 False，不重试，
    存储节点按 rkey 超期兜底回收（D60）。scope 是本实例的块键两段（D312），
    回执与撤读的 block_keys 按它与 block_ids 同序同行数携带。
    """

    _COMPLETE_METHOD = "/kvferry.storage.v1.BlockStore/CompleteRead"
    _ABORT_METHOD = "/kvferry.storage.v1.BlockStore/AbortRead"

    def __init__(
        self,
        channel: grpc.Channel | None = None,
        *,
        timeout_ms: int = 500,
        complete_call: Callable[..., Any] | None = None,
        abort_call: Callable[..., Any] | None = None,
        metadata: Sequence[tuple[str, str]] | None = None,
        scope: BlockKeyScope | None = None,
    ) -> None:
        self._timeout = timeout_ms / 1000.0
        self._metadata = tuple(metadata or ())
        self._channel = channel
        self._scope = scope
        if complete_call is None or abort_call is None:
            if channel is None:
                raise ValueError("channel is required without injected calls")
            complete_call = complete_call or channel.unary_unary(
                self._COMPLETE_METHOD,
                request_serializer=storage_pb2.CompleteReadRequest.SerializeToString,
                response_deserializer=storage_pb2.CompleteReadResponse.FromString,
            )
            abort_call = abort_call or channel.unary_unary(
                self._ABORT_METHOD,
                request_serializer=storage_pb2.AbortReadRequest.SerializeToString,
                response_deserializer=storage_pb2.AbortReadResponse.FromString,
            )
        self._complete_call = complete_call
        self._abort_call = abort_call

    @classmethod
    def with_addr(
        cls,
        addr: str,
        *,
        timeout_ms: int = 500,
        cfg: TransferConfig | None = None,
        scope: BlockKeyScope | None = None,
    ) -> StagingReceiptClient:
        """按存储节点地址建回执客户端，channel 生命周期由本类持有；cfg 非空时
        按存储安全三项建 mTLS 通道并附 token metadata（D283）。"""
        return cls(
            build_storage_channel(addr, cfg),
            timeout_ms=timeout_ms,
            metadata=storage_metadata(cfg),
            scope=scope,
        )

    def complete_read(self, request_id: str, block_ids: list[str], status: str) -> bool:
        """发读完成回执：存储节点据此释放该请求全部块的暂存 pin（D184）。"""
        request = storage_pb2.CompleteReadRequest(
            request_id=request_id,
            status=status,
            # 块标识只带三段键（D312），逐块展开，缺段直接拒绝出网。
            block_keys=require_scope(self._scope, "complete_read").protos(block_ids),
        )
        try:
            if self._metadata:
                self._complete_call(
                    request, timeout=self._timeout, metadata=self._metadata
                )
            else:
                self._complete_call(request, timeout=self._timeout)
        except (grpc.RpcError, TimeoutError) as exc:
            logger.warning(
                "rdma complete read failed request_id=%s blocks=%d reason=%s "
                "result=fallback_rkey_overdue",
                request_id,
                len(block_ids),
                type(exc).__name__,
            )
            return False
        return True

    def abort_read(self, request_id: str, block_ids: list[str]) -> bool:
        """发撤读通知：与回执、rkey 超期并列的暂存释放来源（D184）。"""
        request = storage_pb2.AbortReadRequest(
            request_id=request_id,
            # 块标识只带三段键（D312），逐块展开。
            block_keys=require_scope(self._scope, "abort_read").protos(block_ids),
        )
        try:
            if self._metadata:
                self._abort_call(
                    request, timeout=self._timeout, metadata=self._metadata
                )
            else:
                self._abort_call(request, timeout=self._timeout)
        except (grpc.RpcError, TimeoutError) as exc:
            logger.warning(
                "rdma abort read failed request_id=%s blocks=%d reason=%s "
                "result=fallback_rkey_overdue",
                request_id,
                len(block_ids),
                type(exc).__name__,
            )
            return False
        return True

    def close(self) -> None:
        if self._channel is not None:
            self._channel.close()
            self._channel = None


class RdmaTransferEngine(TransferEngine):
    """RDMA 路径运输引擎接收端（D185）：复用调度器、块状态表与接收落点缓冲。

    数据面换成 verbs RDMA READ：登记时从批量查询拿地址与 rkey（D184），出队
    后按地址与 rkey post READ，完成按段聚合并按源端 CRC 比对（R118）；请求
    结束发读完成回执，撤读逐 QP 撤并同步通知存储节点（D184）。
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
        on_abort: Callable[[Any], None] | None = None,
        on_request_done: Callable[[Any], None] | None = None,
        on_fetch_start: Callable[[str], None] | None = None,
        tick_interval_s: float | None = None,
        device: VerbsDevice | None = None,
        topology: TopologyProbe | None = None,
        receipt: StagingReceiptClient | None = None,
        hbm_device_copy: Callable[[memoryview, str], None] | None = None,
        datapath: Any | None = None,
        scope: BlockKeyScope | None = None,
    ) -> None:
        # 落点与通道状态在父类装配（_ensure_ready → _build_buffer）前就位。
        self._landing_mode = LANDING_HOST
        self._hbm_pool: HbmStagingPool | None = None
        self._device = device
        self._topology = topology
        self._hbm_device_copy = hbm_device_copy
        self._channel: RdmaChannel | None = None
        self._receipt: StagingReceiptClient | None = None
        # 块键两段（D312）：回执与撤读的 block_keys 由此展开。
        self._scope = scope
        # 地址交换账本（D184）：块哈希到注册地址、rkey 与源端 CRC，请求到
        # 暂存块集合与来源节点，供 READ 寻址、按对端 exchange 地址选 QP 组与回执、
        # 撤读通知携带块列表。
        self._rdma_addrs: dict[str, int] = {}
        self._rdma_rkeys: dict[str, int] = {}
        self._rdma_crcs: dict[str, int | None] = {}
        self._rdma_request_blocks: dict[str, list[str]] = {}
        self._rdma_request_nodes: dict[str, str] = {}
        # 父类构造不起 tick 线程，通道装配完成后由本类启动。
        super().__init__(
            storage_addr=storage_addr,
            transfer_addr=transfer_addr,
            lookup=lookup,
            cfg=cfg,
            block_bytes=block_bytes,
            num_layers=num_layers,
            clock=clock,
            on_abort=on_abort,
            on_request_done=on_request_done,
            on_fetch_start=on_fetch_start,
            tick_interval_s=None,
            datapath=datapath,
        )
        try:
            self._setup_rdma(receipt)
        except BaseException:
            # 装配失败自清理共享区与落点缓冲，不留 GC 尾巴（D121）。
            self.close()
            raise
        if tick_interval_s is not None and self._scheduler is not None:
            self._tick_thread = threading.Thread(
                target=self._tick_loop,
                kwargs={"interval_s": tick_interval_s},
                name="kvferry-tick",
                daemon=True,
            )
            self._tick_thread.start()

    # ------------------------------------------------------------- 装配

    def _build_buffer(self) -> tuple[PinnedPool, Any | None]:
        """接收落点缓冲（D185、R119）：两档装配期按拓扑与 ACS 判定。

        直落显存档建显存中转池；主机中转档复用共享 pinned 中转区（父类装配）。
        """
        pool_mib = self._cfg.rdma_hbm_pool_mib
        hbm_pool: HbmStagingPool | None = None
        if pool_mib is not None and int(pool_mib) > 0:
            hbm_pool = HbmStagingPool(int(pool_mib) * 1024 * 1024, self._block_bytes)
        if select_landing(self._topology, hbm_pool) == LANDING_HBM:
            self._landing_mode = LANDING_HBM
            self._hbm_pool = hbm_pool
            return hbm_pool, None
        self._landing_mode = LANDING_HOST
        self._hbm_pool = None
        return super()._build_buffer()

    def _setup_rdma(self, receipt: StagingReceiptClient | None) -> None:
        """装配期建立 verbs 通道（D185）：QP 组、MR 注册与轮询线程。

        设备未注入抛 RdmaError，注册或组装配失败按同口径上抛，不回退 TCP
        （D121）。引擎未就绪（块字节缺失）时跳过，登记入口按未就绪拒绝。
        """
        if self._scheduler is None:
            return
        # 路径开关只做校验；真实设备已由装配方注入，未注入即抛 RdmaError
        # （D121）：不回退 TCP，也不在此探测系统 verbs。
        device = self._require_device()
        select_path(self._cfg, verbs_available=lambda: True)
        cfg = self._cfg
        qp_count = (
            cfg.rdma_qp_count if cfg.rdma_qp_count is not None else _LOOPBACK_QP_COUNT
        )
        threshold_bytes = int(cfg.rdma_stripe_threshold_mib) * 1024 * 1024
        # 交换地址缺省取数据面 transfer_addr：QP 组按对端键控，多个来源节点
        # 指向同一对端时共用一组（D184、D185）。
        exchange_addr = cfg.rdma_exchange_addr or self._transfer_addr
        self._channel = RdmaChannel(
            device=device,
            qp_count=qp_count,
            exchange_addr=exchange_addr,
            stripe_threshold_bytes=threshold_bytes,
            poll_batch=cfg.rdma_cq_poll_batch,
            block_bytes=self._block_bytes,
            slot_views=self._buffer.slot_views(),
            slot_provider=self._scheduler.take_inflight_slot,
            on_complete=self._on_rdma_complete,
            on_failed=self._on_rdma_failed,
            # 直落显存档 CPU 不接触落点数据，完成不走 CRC 比对（R118）。
            verify_crc=(self._landing_mode == LANDING_HOST),
        )
        self._channel.start()
        ack_timeout_ms = (
            cfg.rdma_ack_timeout_ms
            if cfg.rdma_ack_timeout_ms is not None
            else _LOOPBACK_ACK_TIMEOUT_MS
        )
        self._receipt = (
            receipt
            if receipt is not None
            else StagingReceiptClient.with_addr(
                self._storage_addr,
                timeout_ms=ack_timeout_ms,
                cfg=cfg,
                scope=self._scope,
            )
        )
        logger.info(
            "kvferry rdma channel assembled path=rdma qp_count=%d gid_index=%d "
            "mtu=%d landing=%s result=ready",
            self._channel.qp_count,
            int(getattr(device, "gid_index", 0)),
            int(getattr(device, "mtu", 0)),
            self._landing_mode,
        )

    def _require_device(self) -> VerbsDevice:
        """取注入的 verbs 设备；未注入时装配失败抛 RdmaError（D121）。"""
        if self._device is None:
            raise RdmaError("verbs device is required for rdma path")
        return self._device

    @property
    def landing_mode(self) -> str:
        """接收落点档位读数（D185、R119）：直落显存或主机中转。"""
        return self._landing_mode

    @property
    def rdma_channel(self) -> RdmaChannel | None:
        return self._channel

    # ------------------------------------------------------------- 登记

    def register(self, binding: Any) -> None:
        """命中登记（D57、D184）：RDMA 路径按地址与 rkey 读，不用段偏移。

        暂存完成才回地址：命中项缺地址或 rkey 按登记失败上报，不发起 READ。
        """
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
        addrs: dict[str, int] = {}
        rkeys: dict[str, int] = {}
        crcs: dict[str, int | None] = {}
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
            addr = int(getattr(result, "mem_addr", 0) or 0)
            rkey = int(getattr(result, "rkey", 0) or 0)
            if addr == 0 or rkey == 0:
                raise RuntimeError(
                    f"block {hashes[index]!r} has no rdma address: "
                    f"staging incomplete, address withheld"
                )
            addrs[hashes[index]] = addr
            rkeys[hashes[index]] = rkey
            # 源端 CRC 随地址交换捎带，未携带时为 None，完成不走整块比对（D200、R118）。
            source_crc = result.source_crc
            crcs[hashes[index]] = int(source_crc) if source_crc is not None else None

        with self._lock:
            for block_hash in hashes:
                self._block_requests[block_hash] = binding.request_id
            self._starts[binding.request_id] = time.monotonic_ns()
            self._rdma_addrs.update(addrs)
            self._rdma_rkeys.update(rkeys)
            self._rdma_crcs.update(crcs)
            self._rdma_request_blocks.setdefault(binding.request_id, []).extend(hashes)
            self._rdma_request_nodes.setdefault(binding.request_id, binding.source_node)
        # 装配衔接期按对端 exchange 地址建 QP 组并复用，传输路径不重建（D185）。
        if self._channel is not None:
            self._channel.ensure_group(binding.source_node)

        self._registrar(binding)

    # ------------------------------------------------------------- 数据面

    def _send_request(self, batch: Sequence[Any]) -> None:
        """出队下发（D185、R129）：逐块在空闲 QP 上按地址与 rkey post RDMA READ。

        调度侧按请求攒批后整批交来，RDMA 读以块为单位，批内按块序逐块
        下发；某块缺地址或通道未就绪按块级失败上报，不影响同批其余块。
        """
        channel = self._channel
        for block in batch:
            if self._on_fetch_start is not None:
                self._on_fetch_start(block.request_id)
            addr = self._rdma_addrs.get(block.block_id)
            if channel is None or addr is None:
                scheduler = self._scheduler
                if scheduler is not None:
                    scheduler.on_block_failed(block.block_id, "rdma_channel_unready")
                continue
            channel.read_block(
                request_id=block.request_id,
                block_id=block.block_id,
                source_node=block.source_node,
                remote_addr=addr,
                rkey=self._rdma_rkeys.get(block.block_id, 0),
                crc=self._rdma_crcs.get(block.block_id),
            )

    def _on_rdma_complete(
        self, block_id: str, request_id: str, slot: Slot, nbytes: int
    ) -> None:
        """段聚合完成回调：落点按档位处理，块置已装配并释放槽。

        主机中转档数据在共享 pinned 槽，视图侧留快照供 data() 查询；直落
        显存档由传输 stream 设备内拷进 KV 块，CPU 不读落点数据（R119）。
        """
        if self._landing_mode == LANDING_HBM:
            if self._hbm_device_copy is not None:
                self._hbm_device_copy(slot.view[:nbytes], block_id)
        else:
            self._payloads[block_id] = bytes(slot.view[:nbytes])
        scheduler = self._scheduler
        if scheduler is not None:
            scheduler.on_block_done(block_id, nbytes, assembled=True)

    def _on_rdma_failed(self, block_id: str, request_id: str, reason: str) -> None:
        """段失败或 CRC 不符整块失败（D185、R118）。"""
        scheduler = self._scheduler
        if scheduler is not None:
            scheduler.on_block_failed(block_id, reason)

    # ------------------------------------------------------------- 撤读与终态

    def _handle_abort(self, event: Any) -> None:
        """撤读（D184）：撤该来源节点 QP 组上未完成的段，同步通知存储节点释放暂存。"""
        channel = self._channel
        if channel is not None:
            channel.abort_request(
                event.request_id,
                self._rdma_request_nodes.get(event.request_id, ""),
            )
        receipt = self._receipt
        if receipt is not None:
            receipt.abort_read(
                event.request_id,
                self._rdma_request_blocks.get(event.request_id, []),
            )
        super()._handle_abort(event)

    def _handle_request_done(self, event: Any) -> None:
        """请求结束（D184）：发读完成回执，存储节点据此释放暂存。"""
        receipt = self._receipt
        if receipt is not None:
            status = "ok" if not event.failed_block_ids else "failed"
            receipt.complete_read(
                event.request_id,
                self._rdma_request_blocks.get(event.request_id, []),
                status,
            )
        super()._handle_request_done(event)

    # ------------------------------------------------------------- 生命周期

    def close(self) -> None:
        """停通道与回执客户端，释放落点槽视图后再走父类收尾。

        槽视图先释放：共享中转区的共享内存对象在导出指针清零前无法关闭
        （D63），MR 与在飞账目对视图的引用已随通道关闭清空。
        """
        channel = self._channel
        self._channel = None
        if channel is not None:
            channel.close()
        receipt = self._receipt
        self._receipt = None
        if receipt is not None:
            receipt.close()
        buffer = self._buffer
        if buffer is not None and hasattr(buffer, "close"):
            buffer.close()
        super().close()
