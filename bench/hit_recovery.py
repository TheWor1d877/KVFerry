"""命中率恢复窗口出数（D192）：基线、逐窗命中率与恢复点判定。

判定口径与 4.3 命中率恢复窗口节一致：升级前取 baseline_n 个请求的命中率作
基线，升级完成后每 window_w 个请求算一次窗口命中率，达到基线的 threshold 且
连续 consecutive_windows 个窗口满足即判恢复，恢复请求数等于升级完成到首个
满足时刻的请求数。命中率按 token 加权（命中 token 数合计除以输入 token 数
合计），与轮级 prefix_hit_rate 同一口径。
"""

from __future__ import annotations

from typing import Any

import config


def _window_rate(
    hits: list[dict[str, Any]], start: int, end: int
) -> float | None:
    """窗口命中率：命中 token 数合计除以输入 token 数合计。窗口内任一请求
    缺 n_input 或 cached_tokens 读数记 None（未采集），不做部分均值。"""
    input_total = 0
    cached_total = 0
    for item in hits[start:end]:
        n_input = item.get("n_input")
        cached_tokens = item.get("cached_tokens")
        if n_input is None or cached_tokens is None:
            return None
        input_total += int(n_input)
        cached_total += int(cached_tokens)
    if input_total <= 0:
        return None
    return cached_total / input_total


def judge_hit_recovery(
    hits: list[dict[str, Any]],
    upgrade_index: int,
    params: dict[str, int | float] | None = None,
) -> dict[str, Any]:
    """按 D192 参数判定滚动升级后的命中率恢复。

    hits 是按轨迹顺序的逐请求命中序列，每项 {n_input, cached_tokens}；
    upgrade_index 是升级完成时点对应的请求序号。基线取 upgrade_index 前
    baseline_n 个请求（upgrade_index 不足 baseline_n 时基线不成立，恢复不
    判定，窗口命中率照记）；从 upgrade_index 起每 window_w 个请求算一个窗口，
    窗口命中率达到基线的 threshold 且连续 consecutive_windows 个窗口满足判
    恢复，恢复点取满足条件的最后一个窗口的末请求序号，恢复请求数为该序号减
    upgrade_index。中间窗口不满足时连续计数清零重算。
    """
    resolved = dict(params) if params is not None else config.hit_recovery_params()
    baseline_n = int(resolved["baseline_n"])
    window_w = int(resolved["window_w"])
    threshold = float(resolved["threshold"])
    consecutive = int(resolved["consecutive_windows"])
    baseline_complete = 0 <= upgrade_index <= len(hits) and upgrade_index >= baseline_n
    baseline = (
        _window_rate(hits, upgrade_index - baseline_n, upgrade_index)
        if baseline_complete
        else None
    )
    required = threshold * baseline if baseline is not None else None
    windows: list[dict[str, Any]] = []
    recovered_at: int | None = None
    streak = 0
    start = upgrade_index
    index = 0
    while start < len(hits):
        end = min(start + window_w, len(hits))
        rate = _window_rate(hits, start, end)
        windows.append(
            {
                "window": index,
                "start_index": start,
                "end_index": end,
                "hit_rate": rate,
            }
        )
        if required is not None and rate is not None and rate >= required:
            streak += 1
            if streak >= consecutive and recovered_at is None:
                recovered_at = end
        else:
            streak = 0
        start = end
        index += 1
    return {
        "params": resolved,
        "upgrade_index": upgrade_index,
        "baseline_hit_rate": baseline,
        "required_hit_rate": required,
        "windows": windows,
        "recovered": recovered_at is not None,
        "recovered_at_index": recovered_at,
        "recovery_requests": (
            recovered_at - upgrade_index if recovered_at is not None else None
        ),
    }