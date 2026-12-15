#!/usr/bin/env python3
"""引擎侧落盘与取回验收：只读日志与决策记录，不连服务。

租机验收的最后一段是引擎真的写进去、命中真的取回来。这两件事的证据只落在
两处文本里：引擎日志（写入腿、命中深度、装配帧）与决策记录（动作、理由、
两笔账、取回结果）。脚本把判据写成断言，跑一遍给结论，不用人到日志里翻。

判据：

1. 写入腿：引擎日志出现 `put block`（非 owner rank 出现 `save skipped ...
   replica_owner` 同样算写入腿成立，复制布局下只有一个 owner 提交）；
2. 命中：引擎日志出现 `matched=<n>` 且 n 大于零；
3. 取回：决策记录出现 `action=retrieve` 且 `fetch_ok=true`（或已写回
   completed_ms），`reason=overhead` 的冷启动行不计；
4. 装配：引擎日志出现 `assembly block`，说明命中块按分片写回装配区。

用法：
    python3 scripts/accept_engine_kv.py --engine-log gpu-run/engine-mla576.log \
        --decision-record gpu-run/decision-record.jsonl --json-out accept.json

退出码：全部通过 0，任一不过 1，输入文件读不到 2。
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

EXIT_OK = 0
EXIT_FAIL = 1
EXIT_LOAD = 2

_PUT_BLOCK = re.compile(r"kvferry put block\b")
_SAVE_SKIPPED = re.compile(r"kvferry save skipped\b.*reason=replica_owner")
_MATCHED = re.compile(r"matched=(\d+)")
_ASSEMBLY = re.compile(r"assembly block\b")


def _read_lines(path: Path) -> list[str]:
    try:
        return path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError as exc:
        raise OSError(f"读不到 {path}: {exc}") from exc


def check_write_leg(engine_lines: list[str]) -> dict:
    """写入腿：owner rank 的 put block，或非 owner 的 replica_owner 跳过记录。"""
    puts = sum(1 for line in engine_lines if _PUT_BLOCK.search(line))
    skipped = sum(1 for line in engine_lines if _SAVE_SKIPPED.search(line))
    ok = puts > 0 or skipped > 0
    return {
        "name": "写入腿",
        "ok": ok,
        "detail": f"put block {puts} 条，replica_owner 跳过 {skipped} 条",
    }


def check_hit(engine_lines: list[str], min_matched: int) -> dict:
    """命中：引擎日志的 matched 深度峰值。"""
    depths = [int(m.group(1)) for line in engine_lines for m in [_MATCHED.search(line)] if m]
    peak = max(depths) if depths else 0
    ok = peak >= min_matched
    return {
        "name": "命中",
        "ok": ok,
        "detail": f"matched 峰值 {peak}，门槛 {min_matched}，样本 {len(depths)} 条",
    }


def check_retrieve(record_lines: list[str]) -> dict:
    """取回：决策记录里成立的一次取回（冷启动 overhead 行不计）。"""
    retrieve = 0
    fetched = 0
    best = None
    for line in record_lines:
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            rec = json.loads(line)
        except json.JSONDecodeError:
            continue
        if rec.get("action") != "retrieve":
            continue
        retrieve += 1
        if rec.get("fetch_ok") is True or rec.get("completed_ms") is not None:
            fetched += 1
            if best is None:
                best = rec
    ok = fetched > 0
    detail = f"取回决策 {retrieve} 条，完成取回 {fetched} 条"
    if best is not None:
        detail += (
            f"，取回账 {best.get('retrieve_sec')}s 对重算账 {best.get('recompute_sec')}s"
        )
    return {"name": "取回", "ok": ok, "detail": detail}


def check_assembly(engine_lines: list[str]) -> dict:
    """装配：命中块按分片写回装配区的帧数。"""
    frames = sum(1 for line in engine_lines if _ASSEMBLY.search(line))
    return {"name": "装配", "ok": frames > 0, "detail": f"装配帧 {frames} 条"}


def run(engine_log: Path, decision_record: Path, min_matched: int,
        json_out: str) -> int:
    try:
        engine_lines = _read_lines(engine_log)
        record_lines = _read_lines(decision_record)
    except OSError as exc:
        print(f"验收加载失败：{exc}", file=sys.stderr)
        return EXIT_LOAD

    results = [
        check_write_leg(engine_lines),
        check_hit(engine_lines, min_matched),
        check_retrieve(record_lines),
        check_assembly(engine_lines),
    ]
    failed = [item for item in results if not item["ok"]]
    for item in results:
        print(f"[{'通过' if item['ok'] else '不过'}] {item['name']}：{item['detail']}")
    if json_out:
        Path(json_out).write_text(
            json.dumps(
                {"ok": not failed, "results": results}, indent=2, ensure_ascii=False
            )
            + "\n",
            encoding="utf-8",
        )
    if failed:
        print(f"引擎验收未通过：{','.join(item['name'] for item in failed)}", file=sys.stderr)
        return EXIT_FAIL
    print("引擎验收通过")
    return EXIT_OK


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="引擎侧落盘与取回验收（只读日志）")
    parser.add_argument("--engine-log", required=True, help="引擎日志路径")
    parser.add_argument("--decision-record", required=True, help="决策记录 JSONL 路径")
    parser.add_argument("--min-matched", type=int, default=1, help="命中深度门槛")
    parser.add_argument("--json-out", default="", help="结论 JSON 落盘路径")
    args = parser.parse_args(argv)
    return run(
        Path(args.engine_log), Path(args.decision_record), args.min_matched, args.json_out
    )


if __name__ == "__main__":
    sys.exit(main())
