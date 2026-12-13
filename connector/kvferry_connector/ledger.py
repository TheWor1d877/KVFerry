"""每请求观测账本（M1）：环境变量注入路径，追加写 JSONL。

账本只做旁路观测，不参与控制判定。KVFERRY_CONNECTOR_REQUEST_LEDGER 未设置时返回
无操作单例，主链路零开销；设置时为进程内单例，按行追加写账本文件，线程
安全。写失败只告警一次并降级为无操作，不影响取回主链路。
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from typing import Any

logger = logging.getLogger(__name__)

ENV_REQUEST_LEDGER = "KVFERRY_CONNECTOR_REQUEST_LEDGER"

_init_lock = threading.Lock()
_ledger: Ledger | _NoOpLedger | None = None
_ledger_path: str | None = None


class _NoOpLedger:
    """未配置账本路径时的空实现（零开销）。"""

    path: str | None = None

    def record(self, event: str, **fields: Any) -> None:
        return None


_NOOP = _NoOpLedger()


class Ledger:
    """单进程追加写账本：每行一条事件，含单调毫秒时间戳。"""

    def __init__(self, path: str) -> None:
        self.path = path
        self._lock = threading.Lock()
        self._failed = False
        self._warned = False

    def record(self, event: str, **fields: Any) -> None:
        if self._failed:
            return
        payload: dict[str, Any] = {
            "t_ms": time.monotonic_ns() // 1_000_000,
            "event": event,
        }
        payload.update(fields)
        try:
            line = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        except (TypeError, ValueError):
            line = json.dumps(
                {key: str(value) for key, value in payload.items()},
                ensure_ascii=False,
                separators=(",", ":"),
            )
        with self._lock:
            if self._failed:
                return
            try:
                with open(self.path, "a", encoding="utf-8", newline="\n") as handle:
                    handle.write(line + "\n")
            except OSError as exc:
                self._failed = True
                if not self._warned:
                    self._warned = True
                    logger.warning(
                        "kvferry request ledger disabled path=%s reason=%s",
                        self.path,
                        type(exc).__name__,
                    )


def get_ledger() -> Ledger | _NoOpLedger:
    """返回进程内账本单例；未配置路径或路径变化时按当前环境变量取。"""
    global _ledger, _ledger_path
    path = os.environ.get(ENV_REQUEST_LEDGER, "").strip()
    if not path:
        return _NOOP
    with _init_lock:
        if _ledger is None or _ledger_path != path:
            _ledger = Ledger(path)
            _ledger_path = path
        return _ledger
