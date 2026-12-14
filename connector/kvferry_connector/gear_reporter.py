"""档位上报客户端：变化即报与心跳（D99、R70）。

上报调用方在取回组件调度进程侧（10.1 档位上报通道节）：ControlLoop 调档后
经 on_gear_change 回调触发变化即报，心跳按 gear_report_heartbeat_ms（D97）
周期由 reporter 自身驱动，超期判定与周期推进用注入的单调毫秒时钟。两类消息
共用同一条内部队列与同一个下发触点（_dispatch），按变更触发标记 changed 区
分（D99）。上报线程独立于调度线程：变化即报只组装入队即返回，调档路径不等
网络返回；下发单点在 run_pending（手动泵，测试注入时钟推进后调用）或 start
启动的上报线程（生产模式）。

消息字段按 D99 五字段：副本标识、当前档位块数、满额块数、变更触发标记、
上报时刻（传输引擎单调时钟毫秒）。上报失败不重试排队，消息丢弃记 warning，
下一条心跳自然补上（10.1 档位上报通道节）。

决策侧接收落记录（D106）：决策服务收到消息更新当前档位读数并在日志落档位
记录。真实 gRPC 通道为 GrpcGearReportTransport：proto 侧 ReportGear 消息与
独立一元方法已落 decision/api/decision.proto（D99、R70），serialize_report
组装报文，send 经 unary_unary 下发，失败由 _dispatch 兜底丢弃。
"""

from __future__ import annotations

import logging
import queue
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

from . import decision_pb2
from .decision import DEFAULT_DECISION_RPC_TIMEOUT_MS

logger = logging.getLogger(__name__)

# 上报线程单次等待的上限（秒）：get 按到下次心跳的剩余时间等待，封顶保证
# stop 能及时回收线程；变化即报入队会立即唤醒 get，不受封顶影响。
_THREAD_POLL_S = 0.1


def _monotonic_ms() -> int:
    """传输引擎单调时钟毫秒（D99 上报时刻口径，R71 同源）。"""
    return time.monotonic_ns() // 1_000_000


@dataclass(frozen=True)
class GearReportMessage:
    """档位上报消息（D99 五字段）。

    changed 取真值即变化即报（调档后立即一条），取假值即心跳；ts_ms 取
    传输引擎单调时钟毫秒（D99）。
    """

    replica_id: str
    gear_blocks: int
    full_blocks: int
    changed: bool
    ts_ms: int


class GearReportTransport(Protocol):
    """上报通道抽象（R70 独立一元方法口径）：桩实现记录消息序列替换网络，
    真实实现经决策服务独立一元方法下发。"""

    def send(self, message: GearReportMessage) -> None: ...


class InProcessGearSink:
    """进程内桩（10.3 注入装置口径）：记录收到的消息序列替换网络。

    fail_next 置正数时 send 依次抛 RuntimeError（上报失败演练）；gate 置
    Event 时 send 阻塞到置位（上报线程独立演练）。阻塞发生在锁外、失败
    发生在记录之前，两类注入都不污染已收消息序列。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._messages: list[GearReportMessage] = []
        self.fail_next = 0
        self.gate: threading.Event | None = None

    def send(self, message: GearReportMessage) -> None:
        gate = self.gate
        if gate is not None:
            gate.wait()
        with self._lock:
            if self.fail_next > 0:
                self.fail_next -= 1
                raise RuntimeError("stub transport failure")
            self._messages.append(message)

    @property
    def messages(self) -> list[GearReportMessage]:
        with self._lock:
            return list(self._messages)

    @property
    def count(self) -> int:
        with self._lock:
            return len(self._messages)

    def changed_messages(self) -> list[GearReportMessage]:
        """变化即报消息序列（D99 changed 取真值的条目）。"""
        return [m for m in self.messages if m.changed]

    def heartbeats(self) -> list[GearReportMessage]:
        """心跳消息序列（D99 changed 取假值的条目）。"""
        return [m for m in self.messages if not m.changed]


def serialize_report(message: GearReportMessage) -> bytes:
    """按 D99 五字段序列化上报消息（真实通道专用）。

    报文组装进 decision_pb2.ReportGearRequest（D106），序列化字节流经
    unary_unary 的 request_serializer 下发（D99、R70）。
    """
    return decision_pb2.ReportGearRequest(
        replica_id=message.replica_id,
        gear_blocks=message.gear_blocks,
        full_blocks=message.full_blocks,
        changed=message.changed,
        ts_ms=message.ts_ms,
    ).SerializeToString()


class GrpcGearReportTransport:
    """真实 gRPC 通道（D99、R70）。

    先例是存储节点 StorageReporter：独立 proto 服务与独立消息，与决策查询
    方法并存于同一 server（storage/api/reporter.proto，只读参考）。档位
    上报走决策服务独立一元方法 ReportGear，不搭请求级完成事件的捎带车
    （R70：完成事件按请求节奏触发与档位不同步，心跳需要独立周期）。

    超时沿用 decision_rpc_timeout_ms 缺省值（D69）；send 失败直接抛出，
    由 GearReporter._dispatch 兜底记 warning 丢弃，不重试不排队。
    """

    DEFAULT_METHOD = "/kvferry.decision.v1.DecisionQuery/ReportGear"

    def __init__(self, channel, method: str = DEFAULT_METHOD, token: str = "") -> None:
        self._channel = channel
        # 决策 RPC 鉴权（D315）：token 非空时每次调用附 Bearer metadata。
        self._metadata = (
            (("authorization", f"Bearer {token}"),) if token else ()
        )
        self._stub = channel.unary_unary(
            method,
            request_serializer=serialize_report,
            response_deserializer=decision_pb2.ReportGearResponse.FromString,
        )

    def send(self, message: GearReportMessage) -> None:
        """经独立一元方法下发（D99、R70）。"""
        request = decision_pb2.ReportGearRequest(
            replica_id=message.replica_id,
            gear_blocks=message.gear_blocks,
            full_blocks=message.full_blocks,
            changed=message.changed,
            ts_ms=message.ts_ms,
        )
        if self._metadata:
            self._stub(
                request,
                timeout=DEFAULT_DECISION_RPC_TIMEOUT_MS / 1000.0,
                metadata=self._metadata,
            )
            return
        self._stub(request, timeout=DEFAULT_DECISION_RPC_TIMEOUT_MS / 1000.0)


class GearReporter:
    """档位上报客户端（D99、R70）：变化即报与心跳共用一条下发路径。

    transport 即上报通道；replica_id 是副本标识（D99）；gear_reader 返回
    (当前档位块数, 满额块数) 供心跳消息取当前读数，组装处经 scheduler.gear
    的换算包装注入；heartbeat_ms 取配置键 gear_report_heartbeat_ms（D97）；
    clock 注入单调毫秒时钟，测试手动推进（10.3 注入装置），缺省真实单调
    时钟。启动即报（D99）：emit_initial 在启动时组装一条当前档位建立基准，
    start 启动的线程模式在 start 内调用，手动泵模式由调用方在构造后显式
    调用；心跳补发判定：距上次上报超过 heartbeat_ms
    时补一条。

    线程模型：变化即报（on_gear_change）只组装入队即返回；网络触点单点在
    run_pending（手动泵）或 start 启动的上报线程，调度线程与调档线程都不做
    网络 IO。last_report 在消息组装（入队）时推进：心跳按固定周期走，下发
    失败不加速下一条（D99 周期语义，下发失败不重试）。
    """

    def __init__(
        self,
        transport: GearReportTransport,
        *,
        replica_id: str,
        gear_reader: Callable[[], tuple[int, int]],
        heartbeat_ms: int,
        clock: Callable[[], int] | None = None,
    ) -> None:
        if heartbeat_ms <= 0:
            raise ValueError(f"heartbeat_ms must be positive, got {heartbeat_ms}")
        self._transport = transport
        self._replica_id = replica_id
        self._gear = gear_reader
        self._heartbeat_ms = heartbeat_ms
        self._clock = clock or _monotonic_ms
        self._queue: queue.Queue[GearReportMessage] = queue.Queue()
        # 上次上报与上次变化即报时刻：跨线程读写经状态锁串行（心跳判定在
        # 上报线程，变化即报组装在调档线程）。
        self._state_lock = threading.Lock()
        self._last_report_ms: int | None = None
        self._last_change_ms: int | None = None
        self._initial_sent = False
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    # -------------------------------------------------- 接线：变化即报

    def on_gear_change(
        self, action: str, gear_blocks: int, full_blocks: int, frac: float
    ) -> None:
        """ControlLoop.on_gear_change 回调适配（组装点，D96）：变化即报。

        按回调签名（变化方向、档位块数、满额块数、生效比例）组装 changed
        取真值的消息（D99）入队即返回；action 与 frac 是调档方向与生效比例
        读数，消息字段不携带（D99 五字段之外不扩展）。调档路径不等网络
        返回（10.1 档位上报通道节）。
        """
        self._enqueue(
            self._build(changed=True, gear_blocks=gear_blocks, full_blocks=full_blocks)
        )

    # --------------------------------------------------------- 下发路径

    def run_pending(self) -> int:
        """下发泵：清空队列逐条下发，再按注入时钟判心跳补发。

        手动泵模式（测试）：注入时钟推进后调用；线程模式下由上报线程每轮
        调用。返回本轮下发条数。心跳补发：距上次
        上报超过 heartbeat_ms 时按当前档位读数组装 changed 取假值的心跳，
        与变化即报走同一个 _dispatch 触点（D99 共用方法口径）。
        """
        now = self._clock()
        sent = 0
        while True:
            try:
                message = self._queue.get_nowait()
            except queue.Empty:
                break
            self._dispatch(message)
            sent += 1
        with self._state_lock:
            last = self._last_report_ms
        if last is not None and now - last >= self._heartbeat_ms:
            self._dispatch(self._build(changed=False))
            sent += 1
        return sent

    def _build(
        self,
        *,
        changed: bool,
        gear_blocks: int | None = None,
        full_blocks: int | None = None,
    ) -> GearReportMessage:
        """按 D99 五字段组装消息，上报时刻取注入时钟当前值。

        last_report 在组装时推进：心跳周期按消息产出节奏走，下发失败不
        加速下一条（下发失败不重试）。
        """
        if gear_blocks is None or full_blocks is None:
            gear_blocks, full_blocks = self._gear()
        ts_ms = self._clock()
        with self._state_lock:
            self._last_report_ms = ts_ms
            if changed:
                self._last_change_ms = ts_ms
        return GearReportMessage(
            replica_id=self._replica_id,
            gear_blocks=int(gear_blocks),
            full_blocks=int(full_blocks),
            changed=changed,
            ts_ms=ts_ms,
        )

    def _enqueue(self, message: GearReportMessage) -> None:
        self._queue.put(message)

    def _dispatch(self, message: GearReportMessage) -> None:
        """统一下发触点：失败不重试排队，记 warning 丢弃。

        下发成功按 connector 既有 logging 组件打 debug（档位块数、距上次
        变化时长）。
        """
        try:
            self._transport.send(message)
        except Exception as exc:
            logger.warning(
                "kvferry gear report failed changed=%s gear_blocks=%d reason=%s",
                message.changed,
                message.gear_blocks,
                exc,
            )
            return
        with self._state_lock:
            last_change = self._last_change_ms
        since_change = 0 if last_change is None else max(0, message.ts_ms - last_change)
        logger.debug(
            "kvferry gear report changed=%s gear_blocks=%d full_blocks=%d "
            "since_change_ms=%d",
            message.changed,
            message.gear_blocks,
            message.full_blocks,
            since_change,
        )

    # --------------------------------------------------------- 启动即报

    def emit_initial(self) -> None:
        """启动即报（D99）：组装一条当前档位消息入队，不受心跳周期约束。

        幂等：只组装一次，重复调用不追加消息。手动泵模式（测试）在构造后
        显式调用，start 启动的线程模式在 start 内调用。
        """
        with self._state_lock:
            if self._initial_sent:
                return
            self._initial_sent = True
        self._enqueue(self._build(changed=False))

    # --------------------------------------------------------- 线程模式

    def start(self) -> None:
        """启动上报线程（生产模式）：启动即报后由线程驱动下发与心跳，重复调用幂等。"""
        if self._thread is not None:
            return
        self.emit_initial()
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="kvferry-gear-reporter", daemon=True
        )
        self._thread.start()

    def stop(self, timeout_s: float = 2.0) -> None:
        """停止上报线程并回收；未下发的队列消息随线程退出丢弃。"""
        self._stop.set()
        thread = self._thread
        self._thread = None
        if thread is not None:
            thread.join(timeout_s)

    def _next_wait_s(self) -> float:
        """到下次心跳判定点的等待秒数（按注入时钟）；无基准按整周期等。"""
        with self._state_lock:
            last = self._last_report_ms
        if last is None:
            return self._heartbeat_ms / 1000.0
        now = self._clock()
        return max(0.0, (last + self._heartbeat_ms - now) / 1000.0)

    def _run(self) -> None:
        while not self._stop.is_set():
            wait_s = min(self._next_wait_s(), _THREAD_POLL_S)
            try:
                message = self._queue.get(timeout=wait_s)
            except queue.Empty:
                message = None
            if message is not None:
                # 变化即报入队即唤醒 get：立即下发，不等心跳判定点。
                self._dispatch(message)
            # 到点补心跳顺带清空期间入队的消息：先清队列后判心跳，与
            # run_pending 语义一致（D99 两类共用同一下发路径）。
            self.run_pending()
