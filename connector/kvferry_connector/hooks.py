"""非核心钩子上报通路与聚合器（D88）。

引擎在 prefill chunk 边界与 step 推进时打点上报进度，供期限估计与干扰标定
使用（D88）。通道是聚合随查询携带（D88）：本模块在 connector 侧打点并聚合，
聚合器把近期钩子数据收敛为四项——近期平均 decode 步时间、最近 decode 批、
最近 prefill 段量与最近层号读数（D110），决策客户端组装请求时把四项随决策
查询请求携带（D67），不建独立上报通道。打点与投递只做进程内构造，sink 异常
吞掉记一条 warning，请求路径不被钩子拖垮（R58）。

开关 hook_report_enabled 布尔缺省 true（D88），关闭后不构造也不投递上报，
聚合器无数据，期限估计退回只用等待队列长度口径（D88）。干扰标定对钩子数据
的消费归 calibrate 侧后续（D88）。
"""

from __future__ import annotations

import logging
import threading
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)

# 开关配置键与缺省值（D88）：布尔，缺省 true。
HOOK_REPORT_ENABLED_KEY = "hook_report_enabled"
DEFAULT_HOOK_REPORT_ENABLED = True

# 上报类别（D88）：prefill chunk 边界与 step 推进各打一条；层号读数打点
# 挂等待回调（D110）。
HOOK_KIND_STEP = "step"
HOOK_KIND_CHUNK = "chunk"
HOOK_KIND_LAYER = "layer"


def _monotonic_ms() -> int:
    """与决策记录、传输引擎同用一台机器的单调时钟毫秒（R54）。"""
    return time.monotonic_ns() // 1_000_000


@dataclass(frozen=True)
class HookReport:
    """一条钩子上报（D88）：期限估计与干扰标定所需字段。

    kind 取 step、chunk 两值；step_ms 是相邻两次 step 推进的间隔毫秒，
    首次推进无前序间隔记 0；decode_batch 与 prefill_tokens 是本 step 的
    批组成，供期限估计的 T3 坐标与步时间消费（D71、D88）；chunk 上报另带
    request_id、chunk_tokens 与 final_chunk，标定消费归 calibrate 侧后续
    （D88）。
    """

    kind: str
    monotonic_ms: int
    step_ms: int = 0
    decode_batch: int = 0
    prefill_tokens: int = 0
    request_id: str = ""
    chunk_tokens: int = 0
    final_chunk: bool = False
    # D110 层号读数：本条上报携带的最近层号，None 表示不携带；层号从 0 起
    # 计数，零值表示 prefill 未推进。
    layer_no: int | None = None


class HookReporter:
    """钩子上报器：开关、打点入口与非阻塞投递（D88）。

    enabled 取配置键 hook_report_enabled，缺省 true（D88）；关闭后所有
    打点入口直接返回，不构造报文不调用 sink。sink 为 None 时报文丢弃，
    打点本身不报错。
    """

    def __init__(
        self,
        sink: Callable[[HookReport], None] | None = None,
        enabled: bool = DEFAULT_HOOK_REPORT_ENABLED,
        clock: Callable[[], int] | None = None,
    ) -> None:
        self._sink = sink
        self._enabled = enabled
        self._clock = clock or _monotonic_ms
        self._last_step_ms: int | None = None
        self._last_layer_ms: int | None = None

    @property
    def enabled(self) -> bool:
        """开关读数（D88）。"""
        return self._enabled

    def on_step(
        self,
        *,
        decode_batch: int = 0,
        prefill_tokens: int = 0,
        now_ms: int | None = None,
    ) -> None:
        """step 推进打点（D88）：与上一次推进的间隔计为步时间。

        关闭时不构造不投递（D88）；sink 异常吞掉记 warning，不阻塞调用方
        （R58）。
        """
        if not self._enabled:
            return
        now = self._clock() if now_ms is None else now_ms
        step_ms = 0
        if self._last_step_ms is not None:
            step_ms = max(0, now - self._last_step_ms)
        self._last_step_ms = now
        self._emit(
            HookReport(
                kind=HOOK_KIND_STEP,
                monotonic_ms=now,
                step_ms=step_ms,
                decode_batch=decode_batch,
                prefill_tokens=prefill_tokens,
            )
        )

    def on_chunk(
        self,
        *,
        request_id: str,
        chunk_tokens: int,
        final_chunk: bool,
        decode_batch: int = 0,
        prefill_tokens: int = 0,
        now_ms: int | None = None,
    ) -> None:
        """prefill chunk 边界打点（D88）：chunk_tokens 是本次调度的段量，
        final_chunk 为真表示本次覆盖到该请求 prefill 末端。关闭时不构造
        不投递（D88）；sink 异常吞掉记 warning（R58）。"""
        if not self._enabled:
            return
        now = self._clock() if now_ms is None else now_ms
        self._emit(
            HookReport(
                kind=HOOK_KIND_CHUNK,
                monotonic_ms=now,
                decode_batch=decode_batch,
                prefill_tokens=prefill_tokens,
                request_id=request_id,
                chunk_tokens=chunk_tokens,
                final_chunk=final_chunk,
            )
        )

    def on_layer_advance(
        self,
        *,
        layer_no: int,
        request_id: str = "",
        now_ms: int | None = None,
    ) -> None:
        """层号读数打点（D110）：prefill 每层推进时在等待回调处记最近通过的
        层序号，读数经聚合随决策查询上报（D110）。层号从 0 起计数，零值表示
        prefill 未推进（D110）；距上层推进时长毫秒进层号读数打点行。关闭时
        不构造不投递（D88）；sink 异常吞掉记 warning（R58）。"""
        if not self._enabled:
            return
        now = self._clock() if now_ms is None else now_ms
        delta_ms = 0
        if self._last_layer_ms is not None:
            delta_ms = max(0, now - self._last_layer_ms)
        self._last_layer_ms = now
        logger.debug(
            "kvferry layer advance request_id=%s layer_no=%d delta_ms=%d",
            request_id or "none",
            layer_no,
            delta_ms,
        )
        self._emit(
            HookReport(
                kind=HOOK_KIND_LAYER,
                monotonic_ms=now,
                request_id=request_id,
                layer_no=layer_no,
            )
        )

    def _emit(self, report: HookReport) -> None:
        if self._sink is None:
            return
        try:
            self._sink(report)
        except Exception as exc:
            logger.warning(
                "kvferry hooks report kind=%s reason=sink_failed result=failed error=%s",
                report.kind,
                exc,
            )


# 聚合窗口：近期平均 decode 步时间取最近 N 条样本平均（D88）。
HOOK_STEP_WINDOW = 16


class HookAggregator:
    """进程内钩子聚合器（D88）：滑窗平均步时间、最近 decode 批、最近 prefill
    段量与最近层号读数（D110）。

    作为 HookReporter 的 sink 经 feed 接线，四项读数由决策客户端组装请求时
    携带（D67）；零值表示无数据，期限估计退回等待队列长度口径（D88）。非正
    样本忽略：零值与负值不是实测读数，不进窗口。层号读数例外（D110）：层号
    从 0 起计数，0 是合法读数，按上报原值记录。
    """

    def __init__(self, window: int = HOOK_STEP_WINDOW) -> None:
        self._lock = threading.Lock()
        self._steps: deque[int] = deque(maxlen=window)
        self._batch = 0
        self._prefill = 0
        self._step_decode = False
        self._layer_no = 0

    def feed(self, report: HookReport) -> None:
        """接收一条上报（D88）：步时间进滑窗，批组成与 prefill 段量取最近，
        层号取最近携带值（D110）。

        step 上报每步一条，另记本步是否为纯 decode（D212）：批组成与
        prefill 段量的对外读数只保留最近非零值，不能用来判定本步含不含
        prefill，故在这里按本步实值单独记一个布尔。
        """
        with self._lock:
            if report.kind == HOOK_KIND_STEP:
                self._step_decode = (
                    report.decode_batch > 0 and report.prefill_tokens == 0
                )
            if report.kind == HOOK_KIND_STEP and report.step_ms > 0:
                self._steps.append(report.step_ms)
            if report.decode_batch > 0:
                self._batch = report.decode_batch
            if report.prefill_tokens > 0:
                self._prefill = report.prefill_tokens
            if report.layer_no is not None:
                self._layer_no = report.layer_no

    def step_is_decode(self) -> bool:
        """最近一次 step 上报是否为纯 decode 步（D212）：无 step 上报返回
        false。步时间只在连续两个纯 decode 步之间取，避免把 prefill 计算
        时间算成 decode 变慢。"""
        with self._lock:
            return self._step_decode

    def avg_step_ms(self) -> int:
        """近期平均 decode 步时间，毫秒；无样本返回 0（D88）。"""
        with self._lock:
            if not self._steps:
                return 0
            return round(sum(self._steps) / len(self._steps))

    def p50_step_ms(self) -> float:
        """近期 decode 步时间 p50，毫秒小数；无样本返回 0（D136）。

        窗口内样本排序后取中位：奇数个取中间样本，偶数个取中间两值均值，
        亚毫秒粒度不被整毫秒截断（D136）。开销判据以它优先于平均口径（D136）。
        """
        with self._lock:
            if not self._steps:
                return 0.0
            samples = sorted(self._steps)
            mid = len(samples) // 2
            if len(samples) % 2 == 1:
                return float(samples[mid])
            return (samples[mid - 1] + samples[mid]) / 2.0

    def decode_batch(self) -> int:
        """最近一次上报的 decode 批；无样本返回 0（D88）。"""
        with self._lock:
            return self._batch

    def prefill_tokens(self) -> int:
        """最近一次上报的 prefill 段量；无样本返回 0（D88）。"""
        with self._lock:
            return self._prefill

    def last_layer_no(self) -> int:
        """最近通过的计算层号读数（D110）：层号从 0 起计数，零值表示 prefill
        未推进（D110）。"""
        with self._lock:
            return self._layer_no

    def set_layer_no(self, layer_no: int) -> None:
        """层号读数外部回填（D135 回流消费、D112 撤读收尾清零）：读数按
        注入值记录，零值语义同 D110（prefill 未推进）。worker 侧读数经
        stats 通道回流后由调度侧 connector 回填（D135），撤读收尾清零经
        connector 的 on_request_abort 落（D112）。"""
        with self._lock:
            self._layer_no = int(layer_no)


@dataclass(frozen=True)
class ChunkBoundary:
    """一次 prefill chunk 边界观察（D88）：request_id、本次段量与是否
    覆盖到该请求 prefill 末端。"""

    request_id: str
    chunk_tokens: int
    final_chunk: bool


@dataclass(frozen=True)
class BatchComposition:
    """本 step 的批组成（D88）：decode 请求数与 prefill 段量，进期限估计
    的 T3 坐标与干扰标定（D71、D88）。"""

    decode_batch: int
    prefill_tokens: int


def _prefill_len(new_req: Any) -> int:
    tokens = getattr(new_req, "prefill_token_ids", None)
    if tokens is None:
        tokens = getattr(new_req, "prompt_token_ids", None)
    return len(tokens) if tokens is not None else 0


def chunk_boundaries(scheduler_output: Any) -> tuple[ChunkBoundary, ...]:
    """从 vLLM 调度输出提取本 step 的 prefill chunk 边界（D88）。

    判定：新调度请求的已算 token 数加本次调度 token 数覆盖到 prefill 末端
    时，本次调度即该请求的最后一个 chunk。缺字段的调度输出按空处理。
    """
    scheduled = getattr(scheduler_output, "num_scheduled_tokens", None) or {}
    boundaries: list[ChunkBoundary] = []
    for new_req in getattr(scheduler_output, "scheduled_new_reqs", None) or ():
        request_id = str(getattr(new_req, "req_id", ""))
        tokens = int(scheduled.get(request_id, 0))
        if tokens <= 0:
            continue
        computed = int(getattr(new_req, "num_computed_tokens", 0) or 0)
        final = computed + tokens >= _prefill_len(new_req)
        boundaries.append(ChunkBoundary(request_id, tokens, final))
    return tuple(boundaries)


def batch_composition(scheduler_output: Any) -> BatchComposition:
    """从 vLLM 调度输出提取本 step 的批组成（D88）。

    decode 请求数取调度集合中非首调度请求的个数（每请求每步一个 token 的
    基本口径），prefill 段量取总调度 token 数扣除 decode 部分。
    """
    scheduled = getattr(scheduler_output, "num_scheduled_tokens", None) or {}
    total = int(getattr(scheduler_output, "total_num_scheduled_tokens", 0) or 0)
    new_reqs = getattr(scheduler_output, "scheduled_new_reqs", None) or ()
    new_ids = {str(getattr(req, "req_id", "")) for req in new_reqs}
    decode_batch = sum(1 for req_id in scheduled if req_id not in new_ids)
    prefill_tokens = max(0, total - decode_batch)
    return BatchComposition(decode_batch, prefill_tokens)



def report_enabled(extra: dict[str, Any] | None) -> bool:
    """从 connector extra_config 解析开关键（D88）：缺省 true（D88）。"""
    if not extra:
        return DEFAULT_HOOK_REPORT_ENABLED
    value = extra.get(HOOK_REPORT_ENABLED_KEY, DEFAULT_HOOK_REPORT_ENABLED)
    return bool(value)


def emit_step(
    reporter: HookReporter,
    scheduler_output: Any,
    *,
    now_ms: int | None = None,
) -> None:
    """step 推进的组合入口（D88）：一次提取批组成并打 step 上报。"""
    batch = batch_composition(scheduler_output)
    reporter.on_step(
        decode_batch=batch.decode_batch,
        prefill_tokens=batch.prefill_tokens,
        now_ms=now_ms,
    )


def emit_chunk_boundaries(
    reporter: HookReporter,
    scheduler_output: Any,
    *,
    now_ms: int | None = None,
) -> None:
    """chunk 边界的组合入口（D88）：逐边界打 chunk 上报。"""
    batch = batch_composition(scheduler_output)
    for boundary in chunk_boundaries(scheduler_output):
        reporter.on_chunk(
            request_id=boundary.request_id,
            chunk_tokens=boundary.chunk_tokens,
            final_chunk=boundary.final_chunk,
            decode_batch=batch.decode_batch,
            prefill_tokens=batch.prefill_tokens,
            now_ms=now_ms,
        )