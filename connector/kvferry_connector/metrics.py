"""重叠执行度量：三时刻取点、窗口与占比计算（D101、D102、R71）。

每请求记录三个时刻（D101）：请求到达、取回发起、装配完成放行，均取传输引擎
单调时钟毫秒；取点按 R71，到达取引擎请求入口时刻，取回发起取该请求首批块
出队时刻，装配完成放行取请求级终态时刻，三点同源单调时钟可直接相减，跨机
时钟不参与。

重叠窗口取取回发起至装配完成放行；窗口内计算步推进的累计时长为重叠时长，
重叠占比为重叠时长除以窗口时长（D101）。分子由引擎逐步落盘的步时间聚合而
来，按每请求窗口切分求和；占比逐请求落盘，轮级
按窗口时长加权聚合成轮值进 bench 报告（D101）。

接线落点在 upstream.py：请求到达挂引擎请求入口（upstream 的请求首次命中
查询），取回发起挂调度出队 send_request 回调（首批块出队即首发块，回调由
传输引擎的出队下发触点转发），装配完成放行挂请求级终态事件 RequestDoneEvent
（D61）。三取点都经本模块记录器落点，采集经 upstream 的 overlap_metrics_
enabled 开关装配，未装配时取点直通零开销。

串行口径（D102）：bench 串行组关闭重叠执行，等待窗口内不推进其他请求的
计算步；本模块对 mode=serial 的行占比恒返回零，防脏步数据混进对照点。
中转区口径随放行落行：pinned 或降级 pageable（D102 pinned 与 pageable 分报）。
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

# 组模式与中转区口径取值（D101 三时刻、D102 组口径与分报口径）。
MODE_OVERLAP = "overlap"
MODE_SERIAL = "serial"
STAGING_PINNED = "pinned"
STAGING_PAGEABLE = "pageable"

VALID_MODES = (MODE_OVERLAP, MODE_SERIAL)
VALID_STAGING = (STAGING_PINNED, STAGING_PAGEABLE)


def _monotonic_ms() -> int:
    """传输引擎单调时钟毫秒（R71），与 hooks 上报同口径（R54）。"""
    return time.monotonic_ns() // 1_000_000


@dataclass(frozen=True)
class RequestTimestamps:
    """单请求三时刻与重叠窗口（D101）。

    window_ms 为重叠窗口时长（取回发起至装配完成放行）；staging 是该请求
    放行时的中转区口径，pinned 为主口径，pageable 为降级口径（D102 分报）。
    """

    request_id: str
    mode: str
    arrived_ms: int
    fetch_start_ms: int
    released_ms: int
    staging: str = STAGING_PINNED

    @property
    def window_ms(self) -> int:
        return max(0, self.released_ms - self.fetch_start_ms)

    def to_row(self) -> dict[str, Any]:
        """落盘行字段（D101 逐请求落盘）。"""
        return {
            "request_id": self.request_id,
            "mode": self.mode,
            "staging": self.staging,
            "arrived_ms": self.arrived_ms,
            "fetch_start_ms": self.fetch_start_ms,
            "released_ms": self.released_ms,
            "window_ms": self.window_ms,
        }


class OverlapMetrics:
    """三时刻记录器（D101）：三个取点入口、快照与落盘行。

    mode 取 overlap 或 serial（D102 组口径），serial 产出的行在占比计算时
    恒为零。clock 注入毫秒时钟，缺省传输引擎单调时钟（R71）。三取点来自
    不同线程（请求入口、调度出队、终态回调），内部一把锁保护记录表。
    """

    def __init__(
        self,
        mode: str = MODE_OVERLAP,
        clock: Callable[[], int] | None = None,
    ) -> None:
        if mode not in VALID_MODES:
            raise ValueError(f"mode must be one of {VALID_MODES}, got {mode!r}")
        self._mode = mode
        self._clock = clock or _monotonic_ms
        self._lock = threading.Lock()
        self._records: dict[str, dict[str, Any]] = {}

    def record_arrival(self, request_id: str, *, now_ms: int | None = None) -> int:
        """请求到达取点（R71：引擎请求入口时刻）；重复调用不覆盖（调度器
        每步重复查询同请求，首次落点为准）。"""
        return self._record(request_id, "arrived_ms", now_ms)

    def record_fetch_start(self, request_id: str, *, now_ms: int | None = None) -> int:
        """取回发起取点（R71：该请求首批块出队时刻）；回调逐块触发，重复
        调用不覆盖（首发块落点为准）。"""
        return self._record(request_id, "fetch_start_ms", now_ms)

    def record_release(
        self,
        request_id: str,
        *,
        now_ms: int | None = None,
        staging: str = STAGING_PINNED,
    ) -> int:
        """装配完成放行取点（R71：请求级终态时刻），staging 记中转区口径。

        staging 取 pinned 或 pageable（D102 分报字段），pinned 为主口径；
        时刻重复调用不覆盖（终态回调幂等）。staging 取最后一次放行调用的
        口径（D61 与 worker 回执终态互斥，不构成重复放行）。
        """
        if staging not in VALID_STAGING:
            raise ValueError(f"staging must be one of {VALID_STAGING}, got {staging!r}")
        now = self._record(request_id, "released_ms", now_ms)
        with self._lock:
            self._records[request_id]["staging"] = staging
        return now

    def _record(self, request_id: str, field: str, now_ms: int | None) -> int:
        now = self._clock() if now_ms is None else int(now_ms)
        with self._lock:
            record = self._records.setdefault(request_id, {"staging": STAGING_PINNED})
            if field not in record:
                record[field] = now
        return int(record[field])

    def timestamps(self, request_id: str) -> RequestTimestamps | None:
        """三时刻快照；该请求没有任何取点时返回 None。"""
        with self._lock:
            record = self._records.get(request_id)
            if record is None:
                return None
            return RequestTimestamps(
                request_id=request_id,
                mode=self._mode,
                arrived_ms=int(record.get("arrived_ms", 0)),
                fetch_start_ms=int(record.get("fetch_start_ms", 0)),
                released_ms=int(record.get("released_ms", 0)),
                staging=str(record.get("staging", STAGING_PINNED)),
            )

    def finalize(self, request_id: str) -> RequestTimestamps:
        """三时刻齐备后产出落盘快照；缺任一取点报 KeyError。"""
        with self._lock:
            record = self._records.get(request_id)
            missing = [
                field
                for field in ("arrived_ms", "fetch_start_ms", "released_ms")
                if record is None or field not in record
            ]
        if missing:
            raise KeyError(
                f"request {request_id!r} missing timestamps: {', '.join(missing)}"
            )
        return self.timestamps(request_id)  # 上面已校验齐备，必非 None

    def rows(self) -> list[dict[str, Any]]:
        """全部三时刻齐备请求的落盘行（D101 逐请求落盘）。

        未齐备（尚未放行）的请求不落行，避免半截窗口进占比。
        """
        with self._lock:
            request_ids = sorted(self._records)
        rows: list[dict[str, Any]] = []
        for request_id in request_ids:
            try:
                rows.append(self.finalize(request_id).to_row())
            except KeyError:
                continue
        return rows


# 步区间：半开区间 [start_ms, end_ms)，由逐步落盘的步时间换算（D88）。
StepSpan = tuple[int, int]


def step_spans_from_reports(steps: Iterable[tuple[int, int]]) -> list[StepSpan]:
    """把逐步落盘的步时间行换算成步区间。

    每项 (monotonic_ms, step_ms) 与钩子 step 上报同构（D88）：时刻是步推进
    完成时刻，步长是相邻两次推进的间隔，即该步推进占据的时长；区间取
    [时刻-步长, 时刻)。步长非正的样本不是实测读数（D88 同口径），跳过。
    """
    spans: list[StepSpan] = []
    for moment_ms, step_ms in steps:
        step = int(step_ms)
        if step <= 0:
            continue
        end = int(moment_ms)
        spans.append((end - step, end))
    spans.sort()
    return spans


def overlap_ms_in_window(
    window_start_ms: int, window_end_ms: int, step_spans: Iterable[StepSpan]
) -> int:
    """窗口内计算步推进的累计时长（D101 分子）：窗口与步区间交集求和。

    窗口取 [取回发起, 装配完成放行)，越出窗口的步推进不计（切分求和口径）。
    """
    if window_end_ms <= window_start_ms:
        return 0
    total = 0
    for start, end in step_spans:
        low = max(int(start), window_start_ms)
        high = min(int(end), window_end_ms)
        if high > low:
            total += high - low
    return total


def request_overlap_ratio(
    row: Mapping[str, Any], step_spans: Iterable[StepSpan]
) -> float:
    """单请求重叠占比（D101），row 为落盘行（to_row 产物或 jsonl 读回）。

    串行口径（D102）：mode=serial 的行占比恒为零——串行组窗口内没有计算步，
    脏步数据落进窗口也不计。窗口非正（放行不晚于发起）记零。
    """
    if str(row.get("mode", MODE_OVERLAP)) == MODE_SERIAL:
        return 0.0
    start = int(row.get("fetch_start_ms", 0))
    end = int(row.get("released_ms", 0))
    if end <= start:
        return 0.0
    return overlap_ms_in_window(start, end, step_spans) / float(end - start)


def round_aggregate(values: Iterable[tuple[int, int]]) -> float | None:
    """轮级聚合（D101）：按窗口时长加权，总重叠时长除以总窗口时长。

    空集或总窗口非正返回 None（该轮无可计窗口）。
    """
    pairs = list(values)
    total_overlap = sum(int(overlap) for overlap, _ in pairs)
    total_window = sum(int(window) for _, window in pairs)
    if total_window <= 0:
        return None
    return total_overlap / float(total_window)


def round_aggregate_rows(
    rows: Iterable[Mapping[str, Any]],
    *,
    mode: str | None = None,
    staging: str | None = None,
) -> float | None:
    """落盘行集合的轮级聚合（D101）；mode 与 staging 过滤供分报消费。

    未标注占比的行（无 overlap_ms 的三时刻原始行）不计入。
    """
    values: list[tuple[int, int]] = []
    for row in rows:
        if mode is not None and str(row.get("mode", MODE_OVERLAP)) != mode:
            continue
        if staging is not None and str(row.get("staging", STAGING_PINNED)) != staging:
            continue
        overlap = row.get("overlap_ms")
        window = row.get("window_ms")
        if overlap is None or window is None:
            continue
        values.append((int(overlap), int(window)))
    return round_aggregate(values)
