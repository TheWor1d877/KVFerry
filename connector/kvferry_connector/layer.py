"""层事件聚合（D109）。

层段化后喂入语义改段回执（D149）：每块参与全部层段（D148 层数统一），第 l 层
全部命中块的第 l 段装配齐才产生层 l 事件。层事件经订阅回调即时送出，也可按
请求读快照；清账接口供撤读收尾使用（D112）。
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from dataclasses import dataclass


@dataclass(frozen=True)
class LayerEvent:
    """层事件（D109）：请求 id、层序号、层块数与层内末块装配完成时刻。"""

    request_id: str
    layer_no: int
    block_count: int
    last_assembled_ms: int


class _LayerLedger:
    """单层账本：层块数、已装配块集合与层内最晚装配时刻。"""

    __slots__ = ("block_count", "assembled", "last_ms")

    def __init__(self) -> None:
        self.block_count = 0
        self.assembled: set[str] = set()
        self.last_ms = 0


class LayerAggregator:
    """逐块装配回执按层聚合（D109）。

    register 先按层登记块数（跨指令批次累加），record 逐块喂装配回执；层内
    全部块装配齐才产生层事件（D109），同一块重复回执只记一次。层事件经订阅
    回调即时送出，snapshot 按请求返回已产生事件的只读快照。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._ledger: dict[tuple[str, int], _LayerLedger] = {}
        self._events: dict[str, list[LayerEvent]] = {}
        self._listeners: list[Callable[[LayerEvent], None]] = []

    def subscribe(self, callback: Callable[[LayerEvent], None]) -> None:
        """注册层事件回调；回调不得重入本聚合器。"""
        with self._lock:
            self._listeners.append(callback)

    def register(self, request_id: str, layer_no: int, block_count: int) -> None:
        """登记层块数（D109）：同层多次登记累加，覆盖跨节点拆条与分批入队。"""
        with self._lock:
            entry = self._ledger.setdefault((request_id, layer_no), _LayerLedger())
            entry.block_count += block_count

    def record(
        self, request_id: str, block_id: str, layer_no: int | None, assembled_ms: int
    ) -> list[LayerEvent]:
        """喂入一个层段的装配回执，返回本次新产生的层事件（至多一条）。

        层号缺席的段不聚合（主干形态）；层内全部块的第 l 段装配齐才产生
        层 l 事件（D109/D149），层内末段装配完成时刻取层内最晚的段回执时刻。
        """
        produced: list[LayerEvent] = []
        with self._lock:
            entry = self._ledger.get((request_id, layer_no))
            if entry is None or block_id in entry.assembled:
                return produced
            entry.assembled.add(block_id)
            entry.last_ms = max(entry.last_ms, assembled_ms)
            if len(entry.assembled) >= entry.block_count:
                event = LayerEvent(
                    request_id=request_id,
                    layer_no=layer_no,
                    block_count=entry.block_count,
                    last_assembled_ms=entry.last_ms,
                )
                produced.append(event)
                self._events.setdefault(request_id, []).append(event)
        for callback in tuple(self._listeners):
            for event in produced:
                callback(event)
        return produced

    def snapshot(self, request_id: str) -> tuple[LayerEvent, ...]:
        """按请求返回已产生的层事件快照，按产生顺序排列（D109）。"""
        with self._lock:
            return tuple(self._events.get(request_id, ()))

    def clear_request(self, request_id: str) -> None:
        """清空单请求的层账本与事件快照（D112 撤读收尾清账口径）。"""
        with self._lock:
            for key in [key for key in self._ledger if key[0] == request_id]:
                del self._ledger[key]
            self._events.pop(request_id, None)
