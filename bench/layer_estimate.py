"""固定开销账推算（11.4 M5、R77）：标定表值复算，推算值进对照报告。

推算口径沿 11.0 算例：块为 64 token 全层 KV，层 KV 字节按块内层段计。
单层交付 = 层 KV 字节 / t1 带宽 + t1 固定开销；单层计算 = prefix_tokens ×
t2 prefill-only per_token ÷ 层数。层间流水与主干的交付总量同量（同 KV 总
量），差异在主干门禁整段等待、层间流水把交付摊进逐层周期。

层数经 env KVFERRY_KV_SPEC_NUM_LAYERS 注入（引擎层名表口径），缺省未注入
时推算跳过（estimate 节记 skipped 与原因），不给拍脑袋层数的推算值。表值
取 cost_table_version 的 t1 tcp-remote 节与 t2 prefill-only 档（档位取与
prefix_tokens 最接近的一档），median 口径。
"""

from __future__ import annotations

import json
import os
import statistics
from pathlib import Path
from typing import Any

import config

T1_TABLE_NAME = "t1_fetch.json"
T2_TABLE_NAME = "t2_recompute.json"
T1_MEDIA = "tcp-remote"
T2_MODE = "prefill-only"


def kv_spec_num_layers() -> int | None:
    """引擎层数读数：env 缺省未注入返回 None（推算跳过），非正数报错。"""
    raw = os.environ.get(config.ENV_KV_SPEC_NUM_LAYERS, "").strip()
    if not raw:
        return None
    value = int(raw)
    if value <= 0:
        raise ValueError(f"{config.ENV_KV_SPEC_NUM_LAYERS} 取正整数，got {raw!r}")
    return value


def kv_spec_bytes_per_token() -> int | None:
    """每 token 全 KV 字节读数：装配必设键，未设返回 None（推算跳过）。"""
    raw = os.environ.get(config.ENV_KV_SPEC_BYTES_PER_TOKEN, "").strip()
    if not raw:
        return None
    value = int(raw)
    if value <= 0:
        raise ValueError(f"{config.ENV_KV_SPEC_BYTES_PER_TOKEN} 取正整数，got {raw!r}")
    return value


def cost_table_dir() -> Path:
    """标定表版本目录：表根 env 与版本读数拼路径；版本 unknown 报错不猜。"""
    version = config.cost_table_version()
    if version == "unknown":
        raise FileNotFoundError("代价表版本 unknown：表根未设或表库无版本目录")
    return Path(os.environ.get(config.ENV_COST_TABLE_ROOT, "")).expanduser() / version


def _median_per_token(tiers: dict[str, Any], prefix_tokens: int) -> float:
    """t2 prefill-only 档位取与 prefix_tokens 最接近的一档（per_token_s_median）。

    tiers 是 load_table_values 的 t2_tiers 节（档位 token 数到时长映射）。"""
    closest = min(tiers, key=lambda k: abs(int(k) - prefix_tokens))
    return float(tiers[closest]["per_token_s_median"])


def load_table_values(cost_table_dir: Path) -> dict[str, Any]:
    """读标定表值：t1 tcp-remote 节与 t2 prefill-only 全档。"""
    with open(cost_table_dir / T1_TABLE_NAME, encoding="utf-8") as handle:
        t1 = json.load(handle)["t1"][T1_MEDIA]
    with open(cost_table_dir / T2_TABLE_NAME, encoding="utf-8") as handle:
        t2 = json.load(handle)["t2"][T2_MODE]
    return {"t1": t1, "t2_tiers": t2}


def estimate_account(
    n_layers: int,
    bytes_per_token: int,
    prefix_tokens: int,
    *,
    bandwidth_bps: float,
    fixed_cost_s: float,
    t2_per_token_s: float,
) -> dict[str, Any]:
    """固定开销账核心算式（11.0 口径）：全量推算值与主干对照。

    bandwidth_bps 是 t1 带宽（字节/秒），fixed_cost_s 是 t1 固定开销，
    t2_per_token_s 是 t2 prefill-only 全层 per_token 时长。"""
    layer_kv_bytes = prefix_tokens * (bytes_per_token / n_layers)
    layer_compute_s = prefix_tokens * t2_per_token_s / n_layers
    layer_xfer_s = layer_kv_bytes / bandwidth_bps
    total_xfer_s = prefix_tokens * bytes_per_token / bandwidth_bps
    backbone_s = total_xfer_s + prefix_tokens * t2_per_token_s
    layered_s = total_xfer_s
    gain_s = backbone_s - layered_s
    amplified_fixed_s = n_layers * fixed_cost_s
    return {
        "n_layers": n_layers,
        "bytes_per_token": bytes_per_token,
        "prefix_tokens": prefix_tokens,
        "layer_kv_mib": round(layer_kv_bytes / 1024**2, 2),
        "layer_compute_ms": round(layer_compute_s * 1000, 3),
        "layer_xfer_ms": round((layer_xfer_s + fixed_cost_s) * 1000, 3),
        "layer_exposed_wait_ms": round(
            max(0.0, layer_xfer_s + fixed_cost_s - layer_compute_s) * 1000, 3
        ),
        "total_xfer_ms": round(total_xfer_s * 1000, 2),
        "backbone_ms": round(backbone_s * 1000, 2),
        "layered_ms": round(layered_s * 1000, 2),
        "gain_ms": round(gain_s * 1000, 2),
        "gain_pct": round(gain_s / backbone_s * 100, 1) if backbone_s > 0 else 0.0,
        "layer_amplified_fixed_ms": round(amplified_fixed_s * 1000, 3),
        "fixed_share_pct": round(
            fixed_cost_s / (layer_xfer_s + fixed_cost_s) * 100, 2
        ),
    }


def median_prefix_tokens(requests: list[dict[str, Any]]) -> int:
    """轨迹请求 n_input 中位数作推算前缀口径（逐请求变长，取中位代表档位）。"""
    return int(statistics.median(int(r["n_input"]) for r in requests))


def build_estimate_section(requests_by_cell: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    """对照报告的 estimate 节：按档算推算账。

    层数未注入（kv_spec_num_layers 为 None）时整节记 skipped 不算；表或轨
    迹缺失按 skipped 记原因，不静默产缺输入的推算值。"""
    n_layers = kv_spec_num_layers()
    section: dict[str, Any] = {
        "cost_table_version": config.cost_table_version(),
        "cells": {},
    }
    if n_layers is None:
        section["skipped"] = (
            f"层数未注入：设 {config.ENV_KV_SPEC_NUM_LAYERS} 后重跑，"
            "不给拍脑袋层数的推算值"
        )
        return section
    bytes_per_token = kv_spec_bytes_per_token()
    if bytes_per_token is None:
        section["skipped"] = (
            f"每 token 全 KV 字节未注入：设 {config.ENV_KV_SPEC_BYTES_PER_TOKEN} 后重跑"
        )
        return section
    values = load_table_values(cost_table_dir())
    section["n_layers"] = n_layers
    section["bytes_per_token"] = bytes_per_token
    for cell_id, requests in requests_by_cell.items():
        prefix_tokens = median_prefix_tokens(requests)
        bandwidth = float(values["t1"]["bandwidth_gib_s_median"]) * 1024**3
        fixed_cost = float(values["t1"]["fixed_cost_s_median"])
        t2_per_token = _median_per_token(values["t2_tiers"], prefix_tokens)
        section["cells"][cell_id] = estimate_account(
            n_layers,
            bytes_per_token,
            prefix_tokens,
            bandwidth_bps=bandwidth,
            fixed_cost_s=fixed_cost,
            t2_per_token_s=t2_per_token,
        )
        section["cells"][cell_id]["t2_tier_tokens"] = min(
            (int(k) for k in values["t2_tiers"]),
            key=lambda k: abs(k - prefix_tokens),
        )
    return section