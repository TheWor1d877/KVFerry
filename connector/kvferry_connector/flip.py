"""期限提前改判的速率估计与判定（M4，D100、R69）。

速率按时间滑动窗口估计（D100）：每完成一个块把完成时刻与字节计入窗口，窗口内
完成字节合计除以窗口内最早到最新完成时刻的跨度即当前搬运速率，速率乘跨度等于
窗口实测完成字节，可直接对账。改判判定按当前速率估算请求剩余未完成块的完成
时刻，估算晚于块期限的请求触发提前改判；在飞块与已收未装配块不进改判（R69）。
窗口时长承载在契约键 rate_window_ms（D100）：配置未显式指定时由构造参数
注入，注入缺省为 scheduler 模块常量。
"""

from __future__ import annotations

import math
import threading
from collections import deque


class RateWindow:
    """搬运速率滑动窗口（D100）。

    窗口按时间滑动：保留最近 window_ms 内的 (完成时刻, 字节) 样本，速率取窗口
    内完成字节合计除以窗口内最早到最新完成时刻的跨度。样本不足两个、跨度为零
    或字节合计为零时速率未知（返回 None），改判判定按不触发处理，避免单点样本
    与零速率误判，撤读兜底不受影响。record 与速率读取可能来自不同线程，窗口
    内部用独立互斥锁串行。
    """

    def __init__(self, window_ms: int) -> None:
        if window_ms <= 0:
            raise ValueError(f"window_ms must be positive, got {window_ms}")
        self._window_ms = window_ms
        self._events: deque[tuple[int, int]] = deque()
        self._lock = threading.Lock()

    def record(self, now_ms: int, nbytes: int) -> None:
        """把一次块完成计入窗口（D100），越窗旧样本按当前时刻裁剪。"""
        if nbytes < 0:
            raise ValueError(f"nbytes must be non-negative, got {nbytes}")
        with self._lock:
            self._events.append((now_ms, nbytes))
            self._trim_locked(now_ms)

    def observed_bytes(self) -> int:
        """窗口内实测完成字节合计，与窗口速率对账（速率乘跨度）。"""
        with self._lock:
            return sum(n for _, n in self._events)

    def rate_bytes_per_ms(self, now_ms: int) -> float | None:
        """当前窗口速率（字节/毫秒）；样本不足、跨度为零或字节为零返回 None。"""
        with self._lock:
            self._trim_locked(now_ms)
            if len(self._events) < 2:
                return None
            span = self._events[-1][0] - self._events[0][0]
            total = sum(n for _, n in self._events)
            if span <= 0 or total <= 0:
                return None
            return total / span

    def _trim_locked(self, now_ms: int) -> None:
        while self._events and now_ms - self._events[0][0] > self._window_ms:
            self._events.popleft()


def estimate_finish_ms(
    now_ms: int,
    remaining_bytes: int,
    rate_bytes_per_ms: float,
) -> int | float:
    """按当前速率估算剩余字节的完成时刻（D100）。

    剩余为零没有改判对象，返回当前时刻；速率非正无法推进，返回无穷大（必晚于
    任何有限期限）。速率为 None（窗口样本不足）由调用方先判，不进本函数。
    """
    if remaining_bytes <= 0:
        return now_ms
    if rate_bytes_per_ms <= 0:
        return math.inf
    return now_ms + math.ceil(remaining_bytes / rate_bytes_per_ms)