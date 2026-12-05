"""演练编排的传输失败违约统计单测（transport_failure_violations 口径）。

覆盖点：按行号回读违约事件清单原文统计 reason=storage_unreachable 的条数与
涉及请求数（D126）、行号越界与非法 JSON 行跳过、命中事件行 request_id 去重。
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

_BENCH_DIR = Path(__file__).resolve().parent.parent / "bench"
if str(_BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(_BENCH_DIR))
_SCRIPTS = Path(__file__).resolve().parent


def _load_bench():
    spec = importlib.util.spec_from_file_location(
        "drill_bench_test_module", _SCRIPTS / "drill_bench.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("drill_bench_test_module", module)
    spec.loader.exec_module(module)
    return module


bench = _load_bench()


def test_counts_unreachable_events_and_dedupes_requests():
    file_lines = [
        json.dumps({"timestamp_ms": 1, "kind": "promise_missed",
                    "reason": "form_not_retrievable", "request_id": "r1"}),
        json.dumps({"timestamp_ms": 2, "kind": "promise_missed",
                    "reason": "storage_unreachable", "request_id": "r2"}),
        json.dumps({"timestamp_ms": 3, "kind": "promise_missed",
                    "reason": "storage_unreachable", "request_id": "r3"}),
        json.dumps({"timestamp_ms": 4, "kind": "promise_missed",
                    "reason": "storage_unreachable", "request_id": "r2"}),
        "不是 JSON 的行",
    ]
    assert bench._count_unreachable(file_lines, {2, 3, 4, 5}) == (3, 2)


def test_ignores_out_of_range_lines_and_other_reasons():
    file_lines = [
        json.dumps({"reason": "form_not_retrievable", "request_id": "r1"}),
        json.dumps({"reason": "storage_unreachable", "request_id": "r2"}),
    ]
    assert bench._count_unreachable(file_lines, {1, 3}) == (0, 0)
    assert bench._count_unreachable([], {1}) == (0, 0)
    assert bench._count_unreachable(file_lines, {2}) == (1, 1)