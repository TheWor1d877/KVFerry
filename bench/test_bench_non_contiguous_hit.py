"""非连续命中的报表列自测（M6）：首 token P99、取回字节与重算 token。

模块加载口径同 test_bench_loadgen.py：config/record/overlap_groups 以别名进
sys.modules，运行阶段临时覆盖原名，fixture 退出即还原。
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

_BENCH_DIR = Path(__file__).resolve().parent
_BENCH_ALIASES = (
    "bench_nc_config",
    "bench_nc_record",
    "bench_nc_overlap_groups",
    "bench_nc_loadgen",
)


def _load_bench_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _BENCH_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def loadgen():
    saved = {
        name: sys.modules.get(name) for name in ("config", "record", "overlap_groups")
    }
    bench_config = _load_bench_module("bench_nc_config", "config.py")
    sys.modules["config"] = bench_config
    try:
        bench_record = _load_bench_module("bench_nc_record", "record.py")
        sys.modules["record"] = bench_record
        bench_overlap = _load_bench_module(
            "bench_nc_overlap_groups", "overlap_groups.py"
        )
        sys.modules["overlap_groups"] = bench_overlap
        yield _load_bench_module("bench_nc_loadgen", "loadgen.py")
    finally:
        for name in _BENCH_ALIASES:
            sys.modules.pop(name, None)
        for name, module in saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


def _requests(count: int) -> list[dict]:
    return [{"n_input": 10} for _ in range(count)]


def _results(*ttfts: float) -> list[dict]:
    return [
        {
            "request_id": f"req-{index}",
            "completed": True,
            "n_input": 10,
            "ttft_ms": ttft,
        }
        for index, ttft in enumerate(ttfts)
    ]


def _write_decisions(path: Path, rows: list[dict]) -> Path:
    path.write_text(
        "\n".join(json.dumps(row) for row in rows) + "\n", encoding="utf-8"
    )
    return path


def test_summarize_reports_ttft_p99_and_recompute_tokens(loadgen, tmp_path):
    decisions = _write_decisions(
        tmp_path / "decision.jsonl",
        [
            # 引擎内部 id 归一化到负载台 id 空间后取末行动作。
            {
                "request_id": "cmpl-req-0-0-1234abcd",
                "action": "retrieve",
            },
            {
                "request_id": "cmpl-req-1-0-1234abcd",
                "action": "recompute",
            },
            {
                "request_id": "cmpl-req-2-0-1234abcd",
                "action": "not_retrievable",
            },
        ],
    )
    metrics = loadgen._summarize(
        {},
        _requests(3),
        _results(10.0, 20.0, 30.0),
        "kvferry",
        decision_path=decisions,
    )
    assert metrics["ttft_p99_ms"] == pytest.approx(29.8)
    # 非 retrieve 动作的请求输入 token 计入重算量。
    assert metrics["recompute_tokens"] == 20
    assert metrics["recompute_note"] is None


def test_summarize_without_decision_records_marks_recompute_uncollected(
    loadgen, tmp_path
):
    metrics = loadgen._summarize(
        {},
        _requests(1),
        _results(10.0),
        "kvferry",
        decision_path=tmp_path / "missing.jsonl",
    )
    assert metrics["recompute_tokens"] is None
    assert metrics["recompute_note"] == "决策记录缺失或为空"
    assert metrics["ttft_p99_ms"] == 10.0
