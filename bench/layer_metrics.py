"""层等待读数解析与每层分布聚合（D114、11.4 M4）。

数据通路：等待出口打点（11.1 日志节）落引擎日志，行形如

    (EngineCore pid=...) INFO 12-01 10:47:36 [upstream.py:NNN] kvferry layer wait \
        request_id=... layer_no=... wait_ms=... exit=... gear_blocks=...

引擎日志跨组跨轮追加（追加式日志坑），解析必须带轮时间窗过滤：窗口取轮
run_meta 的 started_at/finished_at，首尾各放宽 WINDOW_SLACK_S 秒覆盖行时间
戳的秒级舍入；行时间戳无年份，年份取窗口起点所属年（单轮时长分钟级，不跨
年）。request id 归一沿 recheck 同口径：剥 cmpl 包装与 {mode}{rep}- 轮前缀
（D125 对齐键空间），归一函数本模块单点，recheck.py 从这里引用。

每层分布聚合按层序号分桶：零等待的层不产生记录（D114，connector 侧出口
不计），桶只收非零等待层；分布读法分类（11.1 对照与分布读法）分
front_concentrated（等待集中在前几层，交付起步慢）、uniform（等待均匀分布
在所有层，带宽不够）与 insufficient（有效层数不足，不给读法）三值。
"""

from __future__ import annotations

import math
import re
import statistics
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any

# request id 归一（D125 对齐键空间）：vLLM 对带 X-Request-Id 的请求生成
# cmpl-<外部id>-<序号>-<哈希> 形式的内部 id，剥去包装还原为负载台 id；负载
# 台 id 形态为 {mode}{rep}-{六位序号}，剥掉轮前缀归一到轨迹请求空间。非该
# 形态 id 原样返回，不误伤其他命名。
_CMPL_TAIL_RE = re.compile(r"-\d+-[0-9a-f]{8,}$")

# 等待出口打点行（11.1 日志节）：请求 id、层号、等待时长毫秒、出口类型。
LAYER_WAIT_LINE_RE = re.compile(
    r"kvferry layer wait request_id=(\S+) layer_no=(\d+) "
    r"wait_ms=(\d+) exit=(assembled|failed|deadline)"
)

# 引擎日志行时间戳（vLLM formatter）：`INFO 12-01 10:47:36 [upstream.py:NNN]`。
_LOG_TIME_RE = re.compile(r" (\d{2})-(\d{2}) (\d{2}):(\d{2}):(\d{2}) ")

# 时间窗放宽秒数：覆盖轮起止时刻与日志行秒级时间戳之间的舍入差。
WINDOW_SLACK_S = 1.0

EXIT_TYPES = ("assembled", "failed", "deadline")

# 分布读法分类参数：观察层号范围的前四分之一（至少 1 层）为「前几层」，
# 其等待总时长占比达到该阈值判前几层集中；有非零等待的层数低于下限判样本
# 不足，不给读法。
FRONT_SHARE_THRESHOLD = 0.6
FRONT_LAYER_FRACTION = 0.25
MIN_LAYERS_FOR_READING = 4


def external_request_id(request_id: str) -> str:
    """把引擎内部请求 id 归一化到负载台 id 空间；非 cmpl 前缀原样返回。"""
    if not request_id.startswith("cmpl-"):
        return request_id
    return _CMPL_TAIL_RE.sub("", request_id[len("cmpl-"):]).strip()


def strip_round_prefix(request_id: str, mode: str, rep: int) -> str:
    """剥掉负载台轮内 id 的 {mode}{rep}- 前缀，归一到轨迹请求空间（D125）。

    精确前缀匹配加纯数字尾校验，非该形态 id 原样返回。"""
    prefix = f"{mode}{rep}-"
    if not request_id.startswith(prefix):
        return request_id
    stripped = request_id[len(prefix):]
    return stripped if stripped.isdigit() else request_id


def _line_epoch_s(line: str, year: int) -> float | None:
    """从引擎日志行提取 MM-DD HH:MM:SS 并按本地时区换算 epoch 秒；无时间戳
    的行返回 None（不打点行与续行不进窗口判定）。"""
    m = _LOG_TIME_RE.search(line)
    if m is None:
        return None
    month, day, hour, minute, second = (int(part) for part in m.groups())
    try:
        return datetime(year, month, day, hour, minute, second).timestamp()
    except ValueError:
        return None


def parse_layer_waits(
    log_path: Path,
    started_at: str,
    finished_at: str,
    *,
    mode: str,
    rep: int,
) -> list[dict[str, Any]]:
    """按轮时间窗解析引擎日志的等待出口打点（D114）。

    started_at/finished_at 是轮 run_meta 的 ISO 时刻（_iso 口径，含时区偏
    移）；行时间戳为本地时间无年份，年份取起点所属年。窗口首尾各放宽
    WINDOW_SLACK_S 秒。request id 剥 cmpl 包装与当轮轮前缀（D125）。日志文
    件缺失按空表处理（引擎未落盘不打断对照）。"""
    start = datetime.fromisoformat(started_at).timestamp() - WINDOW_SLACK_S
    end = datetime.fromisoformat(finished_at).timestamp() + WINDOW_SLACK_S
    year = datetime.fromisoformat(started_at).year
    rows: list[dict[str, Any]] = []
    if not log_path.is_file():
        return rows
    with open(log_path, encoding="utf-8", errors="ignore") as handle:
        for line in handle:
            m = LAYER_WAIT_LINE_RE.search(line)
            if m is None:
                continue
            epoch = _line_epoch_s(line, year)
            if epoch is None or not (start <= epoch <= end):
                continue
            raw = external_request_id(m.group(1))
            rows.append(
                {
                    "request_id": strip_round_prefix(raw, mode, rep),
                    "layer_no": int(m.group(2)),
                    "wait_ms": int(m.group(3)),
                    "exit_type": m.group(4),
                }
            )
    return rows


def bucket_layer_waits(rows: list[dict[str, Any]]) -> dict[int, dict[str, Any]]:
    """按层序号分桶（D114 bench 报告按层聚合出分布）。

    每桶收记录数、总时长、均值与 P50/P99，出口类型计数按三值分列；桶键是
    有非零等待记录的层号（零等待层在 connector 出口已不计，D114）。"""
    grouped: dict[int, list[int]] = {}
    exits: dict[int, Counter] = {}
    for row in rows:
        layer_no = int(row["layer_no"])
        grouped.setdefault(layer_no, []).append(int(row["wait_ms"]))
        exits.setdefault(layer_no, Counter())[str(row["exit_type"])] += 1
    buckets: dict[int, dict[str, Any]] = {}
    for layer_no, values in sorted(grouped.items()):
        buckets[layer_no] = {
            "layer_no": layer_no,
            "n": len(values),
            "total_ms": sum(values),
            "mean_ms": round(statistics.mean(values), 3),
            "p50_ms": statistics.median(values),
            "exits": {
                exit_type: int(exits[layer_no].get(exit_type, 0))
                for exit_type in EXIT_TYPES
            },
        }
    return buckets


def per_request_wait_totals(rows: list[dict[str, Any]]) -> dict[str, int]:
    """逐请求层等待时长总和（D114 prefill 等待时间读数）：层间流水形态下
    请求进 prefill 后逐层等待的累计毫秒。"""
    totals: dict[str, int] = {}
    for row in rows:
        request_id = str(row["request_id"])
        totals[request_id] = totals.get(request_id, 0) + int(row["wait_ms"])
    return totals


def classify_layer_distribution(
    buckets: dict[int, dict[str, Any]],
    *,
    front_share_threshold: float = FRONT_SHARE_THRESHOLD,
    front_layer_fraction: float = FRONT_LAYER_FRACTION,
    min_layers: int = MIN_LAYERS_FOR_READING,
) -> str:
    """分布读法分类（11.1 对照与分布读法）：两种读法的修法不同，报告分开
    标注。

    判据：观察层号范围的最低四分之一层（至少 1 层）的等待总时长占比达到
    front_share_threshold 判 front_concentrated（等待集中在前几层，交付起
    步慢，控制通道或首块延迟大）；有效层数低于 min_layers 判 insufficient
    （样本不足不给读法）；其余判 uniform（等待均匀分布在所有层，带宽不够，
    层 KV 字节数除以单层计算时间超过可用带宽）。"""
    if len(buckets) < min_layers:
        return "insufficient"
    total_ms = sum(bucket["total_ms"] for bucket in buckets.values())
    if total_ms <= 0:
        return "insufficient"
    front_n = max(1, math.ceil((max(buckets) + 1) * front_layer_fraction))
    front_ms = sum(
        bucket["total_ms"] for layer_no, bucket in buckets.items() if layer_no < front_n
    )
    if front_ms / total_ms >= front_share_threshold:
        return "front_concentrated"
    return "uniform"