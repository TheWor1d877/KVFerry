"""bench/record.py 的建表与升温事件写入通路单测（D13、D8、D86）。

record.py 内部 `import config` 指向 bench/config.py。测试把 bench/config.py 以
"bench_config" 名按路径加载，运行阶段临时覆盖 sys.modules["config"]，fixture 退出
即还原：与 calibrate/conftest.py 同进程联合收集时，calibrate 侧 `import config`
拿到的模块对象在收集阶段已定，不受运行期覆盖影响；单独跑 bench 时还原即删，
不常驻 "config" 名。
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

_BENCH_DIR = Path(__file__).resolve().parent


def _load_bench_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _BENCH_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def record():
    saved = sys.modules.get("config")
    bench_config = _load_bench_module("bench_config", "config.py")
    sys.modules["config"] = bench_config
    try:
        yield _load_bench_module("bench_record", "record.py")
    finally:
        if saved is None:
            sys.modules.pop("config", None)
        else:
            sys.modules["config"] = saved


# ---- 每轮目录建表：七张表一次建齐（D13） ----


def test_init_round_tables_creates_warmup(record, tmp_path):
    paths = record.init_round_tables(tmp_path)
    assert set(paths) == set(record.config.TABLES)
    assert "warmup.jsonl" in record.config.TABLES
    for name in record.config.TABLES:
        assert (tmp_path / name).is_file()
    assert paths["warmup.jsonl"] == tmp_path / "warmup.jsonl"


# ---- 升温事件表：每块一条，行字段对齐 D8、D86 口径 ----


def test_append_warmup_fields(record, tmp_path):
    run_dir = tmp_path / "cold-1"
    record.init_round_tables(run_dir)
    record.append_warmup(
        run_dir,
        {
            "session": "s-1",
            "block_hash": "hash-a",
            "restored_bytes": 4096,
            "duration_ms": 12,
            "wasted_bytes": 2048,
            "misjudged": True,
        },
    )
    lines = (run_dir / "warmup.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    row = json.loads(lines[0])
    assert row["session"] == "s-1"
    assert row["block_hash"] == "hash-a"
    assert row["restored_bytes"] == 4096
    assert row["duration_ms"] == 12
    assert row["wasted_bytes"] == 2048
    assert row["misjudged"] is True


def test_append_warmup_appends_per_block(record, tmp_path):
    # 每块一条（D8）：逐块追加成多行，行序与写入序一致。
    record.init_round_tables(tmp_path)
    for index, hash_value in enumerate(("hash-a", "hash-b")):
        record.append_warmup(
            tmp_path,
            {
                "session": "s-1",
                "block_hash": hash_value,
                "restored_bytes": 1024 * (index + 1),
                "duration_ms": index + 1,
                "wasted_bytes": 0,
                "misjudged": False,
            },
        )
    lines = (tmp_path / "warmup.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    assert [json.loads(line)["block_hash"] for line in lines] == ["hash-a", "hash-b"]
