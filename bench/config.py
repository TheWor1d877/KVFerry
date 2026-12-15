"""装置参数唯一来源：默认值、常量、格定义与路径推导。"""

from __future__ import annotations

import hashlib
import os
import re
import socket
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ENV_DATA_ROOT = "KVFERRY_BENCH_DATA_ROOT"
ENV_GATEWAY_ENDPOINT = "KVFERRY_GATEWAY_ENDPOINT"
ENV_STORAGE_ENDPOINT = "KVFERRY_STORAGE_ENDPOINT"
ENV_STORAGE_ADMIN_ENDPOINT = "KVFERRY_STORAGE_ADMIN_ENDPOINT"
ENV_DECISION_ENDPOINT = "KVFERRY_DECISION_ENDPOINT"
# 装置侧鉴权 token（D314、D315、D316）：gateway 入口与 /drill-events 用
# gateway token；存储管理复位用 storage token；决策 gRPC 与 /healthz 分别用
# rpc token 与 admin token。与部署 Secret 同键名，由操作者环境注入。
ENV_GATEWAY_TOKEN = "KVFERRY_GATEWAY_TOKEN"
ENV_STORAGE_TOKEN = "KVFERRY_STORAGE_TOKEN"
ENV_DECISION_TOKEN = "KVFERRY_DECISION_TOKEN"
ENV_DECISION_RPC_TOKEN = "KVFERRY_DECISION_RPC_TOKEN"
ENV_DECISION_ADMIN_TOKEN = "KVFERRY_DECISION_ADMIN_TOKEN"
ENV_FETCH_BUDGET = "KVFERRY_FETCH_BUDGET_BYTES"
ENV_CONNECTOR_BUDGET = "KVFERRY_CONNECTOR_BUDGET_BYTES"

# 写块通路七键注入（D143）：键名与 connector 的 kv_connector_extra_config 七键
# 一一对应。口径四项由部署侧按 storage 节点 spec 口径注入实际值（D44 的
# PutBlock 校验拒收不一致口径），bench 只透传不改写。
ENV_PUT_KV_ENABLED = "KVFERRY_PUT_KV_ENABLED"
ENV_KV_SPEC_BLOCK_BYTES = "KVFERRY_KV_SPEC_BLOCK_BYTES"
ENV_KV_SPEC_PRECISION = "KVFERRY_KV_SPEC_PRECISION"
ENV_KV_SPEC_BYTES_PER_TOKEN = "KVFERRY_KV_SPEC_BYTES_PER_TOKEN"
ENV_KV_SPEC_ALIGNMENT_PAD = "KVFERRY_KV_SPEC_ALIGNMENT_PAD"
ENV_KV_SPEC_NUM_LAYERS = "KVFERRY_KV_SPEC_NUM_LAYERS"
ENV_PUT_KV_CONCURRENCY = "KVFERRY_PUT_KV_CONCURRENCY"
ENV_PUT_KV_TIMEOUT_MS = "KVFERRY_PUT_KV_TIMEOUT_MS"
ENV_COST_TABLE_VERSION = "KVFERRY_COST_TABLE_VERSION"
ENV_COST_TABLE_ROOT = "KVFERRY_COST_TABLE_ROOT"
ENV_PIN_FULL_GEAR = "KVFERRY_PIN_FULL_GEAR"
ENV_DECISION_BIN = "KVFERRY_DECISION_BIN"
ENV_DECISION_RECORD_PATH = "KVFERRY_DECISION_RECORD_PATH"
ENV_DECISION_FALLBACK_EVENT_PATH = "KVFERRY_DECISION_FALLBACK_EVENT_PATH"
ENV_DECISION_RETENTION_EVENT_PATH = "KVFERRY_DECISION_RETENTION_EVENT_PATH"
# 决策 FORM 形态两键（D122 必填项）：缺省值唯一来源是 KV_SPEC_BY_TIER 档位表，
# 显式 env 只作覆盖口（decision_form_defaults 与 loadgen 决策启动注入同一口径）。
ENV_DECISION_FORM_BLOCK_BYTES = "KVFERRY_DECISION_FORM_BLOCK_BYTES"
ENV_DECISION_FORM_BYTES_PER_TOKEN = "KVFERRY_DECISION_FORM_BYTES_PER_TOKEN"
# 每请求观测账本：connector 进程内账本文件路径，按轮注入。
ENV_REQUEST_LEDGER = "KVFERRY_CONNECTOR_REQUEST_LEDGER"

# 表版本目录命名与 calibrate/tables.py 的 _DIR_NAME_RE 同口径：UTC 时刻目录名，
# 消费方按目录名字典序取最新（D29）。
_VERSION_DIR_RE = re.compile(r"^\d{8}T\d{6}Z$")
GRPC_PROBE_TIMEOUT_S = 5.0

# 决策服务按轮生命周期管理（D93 装置接线）：bench 在 recheck 编排中按轮启动
# 与停止决策服务实例，监听地址与实验部署口径一致（:9200，单节点 node-1）；
# 端口占用探测走 TCP 拨号，就绪等待分两道：轮询 admin 端口 /healthz 确认进程
# 装配与 gRPC 监听完成（D87、D317），并等当轮决策日志出现 rebuild completed
# 打点确认索引重建窗口关闭。重建窗口期查询全降级重算，kvferry 组会整组落空。
# 窗口关闭耗时上界受节点重连（D318）与清单上报周期影响（实测 45-70 秒），
# 就绪超时按该上界放大取 180 秒。
DECISION_LISTEN_ADDR = ":9200"
DECISION_PORT = 9200
DECISION_ADMIN_LISTEN_ADDR = "127.0.0.1:9202"
DECISION_ADMIN_PORT = 9202
DECISION_READY_TIMEOUT_S = 180.0
DECISION_PROBE_TIMEOUT_S = 1.0


DEFAULT_DATA_ROOT = "~/kvferry-bench/data"

REPO_ROOT = Path(__file__).resolve().parents[1]

TIERS = ("S", "M", "L")
MODEL_NAME_BY_TIER = {
    "S": "Qwen/Qwen3-1.7B",
    "M": "Qwen/Qwen3-4B",
    "L": "Qwen/Qwen3-8B",
}
# 模型身份（D322）：块 ID 按该名与修订号命名空间，基准组统一使用 S 档模型。
MODEL_IDENTITY = "Qwen/Qwen3-1.7B@r20261213"
MODEL_DIR_BY_TIER = {
    "S": "qwen3-1.7b",
    "M": "qwen3-4b",
    "L": "qwen3-8b",
}
MODEL_ROOT = Path.home() / "models"
TOKEN_LIMIT_BY_TIER = {"S": 16 * 1024, "M": 30 * 1024, "L": 16 * 1024}
MIN_GPU_GIB_BY_TIER = {"S": 7, "M": 22, "L": 18}


@dataclass(frozen=True)
class KVSpecTier:
    """单档 KV 口径五参数：层数、每 token 字节数、块 token 数、块字节、KV 精度。

    bytes_per_token 算式：num_key_value_heads × head_dim × dtype 字节数 × 2
    （K 与 V 各一份），block_bytes = bytes_per_token × block_tokens。本表是
    写块通路七键、决策 FORM 两键与 spec-file 口径数字的唯一来源，显式 env 只
    作覆盖口。
    """

    layers: int
    bytes_per_token: int
    block_tokens: int
    block_bytes: int
    precision: str


# KV 口径档位表：S 档按 Qwen3-1.7B 定案数字（28 层、fp16、114688 B/token、
# 64 token 块 = 7340032 块字节）。M/L 档按同一算式自 Qwen3-4B 与 Qwen3-8B 的
# 结构参数推算：num_key_value_heads=8、head_dim=128、fp16 每值 2 字节，
# 8 × 128 × 2 × 2 = 4096 B/token/层，乘 36 层得 147456；两档层数与 KV 头数
# 相同，口径同值。M/L 档数字为结构推算值，未经真引擎实测核对。
KV_SPEC_BY_TIER: dict[str, KVSpecTier] = {
    "S": KVSpecTier(
        layers=28,
        bytes_per_token=114688,
        block_tokens=64,
        block_bytes=7340032,
        precision="fp16",
    ),
    "M": KVSpecTier(
        layers=36,
        bytes_per_token=147456,
        block_tokens=64,
        block_bytes=9437184,
        precision="fp16",
    ),
    "L": KVSpecTier(
        layers=36,
        bytes_per_token=147456,
        block_tokens=64,
        block_bytes=9437184,
        precision="fp16",
    ),
}

# 表自洽检查：块字节必须等于每 token 字节乘块 token 数，手工改表破自洽在
# import 期即失败，不留到跑批。
for _tier_name, _kv_spec in KV_SPEC_BY_TIER.items():
    if _kv_spec.block_bytes != _kv_spec.bytes_per_token * _kv_spec.block_tokens:
        raise ValueError(
            f"档位 {_tier_name} 的 KV 口径不自洽：block_bytes 必须等于 "
            f"bytes_per_token × block_tokens，got {_kv_spec.block_bytes} 与 "
            f"{_kv_spec.bytes_per_token} × {_kv_spec.block_tokens}"
        )

LENGTH_SHORT_RANGE = (512, 2048)
LENGTH_MID_RANGE = (2048, 8192)
LENGTH_LONG_MAIN_RANGE = (12288, 16384)
LENGTH_LONG_TAIL_RANGE = (8192, 12288)
LENGTH_LONG_MAIN_SHARE = 0.9
LENGTH_TIERS = ("short", "mid", "long")

PREFIX_TAGS = ("p0", "p50", "p80")
PREFIX_RATIO_BY_TAG = {"p0": 0.0, "p50": 0.5, "p80": 0.8}
LOAD_TIERS = ("low", "high")

SESSION_MULTI_TURN_SHARE = 0.7  # D25、R14
SESSION_ROUNDS_RANGE = (2, 4)  # D25：多轮会话轮数采样范围（含端点）
SESSION_ROUND_GROWTH = (256, 1024)  # D25：轮间增量 token 数范围

# 命中率恢复窗口四参数（D192）：滚动升级演练的命中率恢复判定，随
# run_meta.json 入库（D192），判定口径与 4.3 命中率恢复窗口节一致。缺省值经
# kind 集群三类演练实测回填：200ms 请求间隔下基线 200 请求约 40 秒、窗口 50
# 请求约 10 秒，回落窗与恢复判定按 0.95 阈值连续 2 窗收敛（实测恢复请求数
# 100 到 550 请求）。
HIT_RECOVERY_BASELINE_N = 200
HIT_RECOVERY_WINDOW_W = 50
HIT_RECOVERY_THRESHOLD = 0.95
HIT_RECOVERY_CONSECUTIVE_WINDOWS = 2

LOW_LOAD_SCALE = 0.5
HIGH_LOAD_SCALE = 1.5
MEASURE_WINDOW_S = 300
# 固定窗口完成请求数的窗口时长（D259）：自轮内首个请求到达起算，窗口内
# 收到末个 token 的请求计入，超时与改路后仍失败的请求不计。
GOODPUT_WINDOW_S = 300
SAT_SAMPLE_INTERVAL_S = 1
HIGH_LOAD_MIN_BACKLOG_S = 30
HIGH_LOAD_MIN_BUSY_RATIO = 0.95
LOW_LOAD_MAX_BUSY_RATIO = 0.20

LOADGEN_CPU_SAT_PCT = 90.0
LOADGEN_CONNECTION_SAT = 1024

KV_BYTES_PER_GIB = 1024**3
DEFAULT_PORT = 8000
DEFAULT_HEALTH_TIMEOUT_S = 180.0
DEFAULT_REQUEST_TIMEOUT_S = 3600.0
DEFAULT_MAX_OUTPUT_TOKENS = 128
DEFAULT_REPS = 2
DEFAULT_SEED = 0
DEFAULT_CELL = "all"
DEFAULT_MODE = "all"
DEFAULT_GROUP = "native-cold"
# warmup 与紧随其后的对照轮之间的清单同步窗（秒）：warmup 尾批写块的
# manifest 事件还在向决策服务传播，立即开轮会命中未就绪的块，装配
# load_error 打崩引擎（冒烟实测）。
WARMUP_SETTLE_S = 5.0

# 决策误差复核对照驱动（步骤 7）与逐轮产物按 stage 分根：bench 根取 data_root
# 的父目录，其下 prod 与 smoke 两个产物根目录树同构（runs/recheck/logs/
# summary/procs），与 data_root 下的共享数据层（轨迹、底稿语料）互不重叠；
# 冒烟与正式跑同 cell/mode/rep 的轮目录落各自根下，不共用不覆盖。
ENV_RECHECK_STAGE = "KVFERRY_BENCH_RECHECK_STAGE"
RECHECK_STAGE_SMOKE = "smoke"
RECHECK_STAGE_PROD = "prod"
DEFAULT_RECHECK_STAGE = RECHECK_STAGE_PROD
DEFAULT_RECHECK_REPS = 3

# 重叠执行两表（D101/D102）：overlap.jsonl 是每请求三时刻与占比的逐请求
# 表，steps.jsonl 是引擎逐步落盘的步时间表（占比分子来源，与钩子 step 上报
# 同构）；既有组两表保持空表。
TABLES = (
    "decision.jsonl",
    "fallback.jsonl",
    "evict.jsonl",
    "warmup.jsonl",
    "drill.jsonl",
    "overlap.jsonl",
    "steps.jsonl",
)

GROUPS = (
    "native",
    "fetch-all",
    "recompute-all",
    "sticky-static",
    "connector",
    "kvferry",
    "overlap",
    "serial",
    "layered",
    "no-layered",
    "nc-on",
    "nc-off",
    # PD 族与 TP 族各组两臂（D326）：组态由各自执行装置跑，run 族编排路径
    # 按 runtime 键拒绝。
    "pd-split",
    "pd-pool",
    "tp-replicated",
    "tp-sharded",
)

GROUP_SPEC: dict[str, dict[str, Any]] = {
    "native": {
        "storage": None,
        "fetch_policy": None,
        "needs_fetch_budget": False,
        "needs_connector_budget": False,
        "offload": None,
    },
    "fetch-all": {
        "storage": "kvferry",
        "fetch_policy": "force-fetch",
        "needs_fetch_budget": False,
        "needs_connector_budget": False,
        "offload": None,
    },
    "recompute-all": {
        "storage": "kvferry",
        "fetch_policy": "force-recompute",
        "needs_fetch_budget": False,
        "needs_connector_budget": False,
        "offload": None,
    },
    "sticky-static": {
        "storage": "layered",
        "fetch_policy": "static",
        "needs_fetch_budget": True,
        "needs_connector_budget": False,
        "offload": None,
    },
    "connector": {
        "storage": "vllm-cpu-offload",
        "fetch_policy": None,
        "needs_fetch_budget": False,
        "needs_connector_budget": True,
        "offload": "vllm-offloading-connector",
    },
    "kvferry": {
        "storage": "kvferry",
        "fetch_policy": "online",
        "needs_fetch_budget": False,
        "needs_connector_budget": False,
        "offload": None,
    },
    # 重叠与串行两组（D102）：组配置与 kvferry 组一致，共用同一批轨迹与格子；
    # 重叠执行开关承载在组配置 overlap_mode，不进 connector 配置键。串行组
    # 关闭重叠执行：等待取回的请求占住调度器，窗口内不推进其他请求的计算步，
    # 占比作口径对照点。
    "overlap": {
        "storage": "kvferry",
        "fetch_policy": "online",
        "needs_fetch_budget": False,
        "needs_connector_budget": False,
        "offload": None,
        "overlap_mode": "on",
    },
    "serial": {
        "storage": "kvferry",
        "fetch_policy": "online",
        "needs_fetch_budget": False,
        "needs_connector_budget": False,
        "offload": None,
        "overlap_mode": "off",
    },
    # 层间流水与主干两组（D113）：组配置与 kvferry 组一致，共用同一
    # 批轨迹与格子；层间流水开关承载在 connector 配置键（D113），bench 按组
    # 装配注入 layered_prefill_enabled，layered 组开、no-layered 组关（关即
    # 主干整请求预取，命中回 async 口径）。开关读数经 group_layered_prefill
    # 读出，无开关语义的组返回 None 不注入键，connector 缺省 true。
    "layered": {
        "storage": "kvferry",
        "fetch_policy": "online",
        "needs_fetch_budget": False,
        "needs_connector_budget": False,
        "offload": None,
        "layered_prefill": "on",
    },
    "no-layered": {
        "storage": "kvferry",
        "fetch_policy": "online",
        "needs_fetch_budget": False,
        "needs_connector_budget": False,
        "offload": None,
        "layered_prefill": "off",
    },
    # 非连续命中开关两组（D275）：组配置与 kvferry 组一致，共用同一批轨迹
    # 与格子；开关承载在组配置（GROUP_SPEC 的 non_contiguous_hit），bench 按
    # 组装配注入 kv_connector_extra_config.non_contiguous_hit_enabled 与
    # 引擎环境变量 KVFERRY_NON_CONTIGUOUS_HIT_ENABLED（双键同值，D268）。
    "nc-on": {
        "storage": "kvferry",
        "fetch_policy": "online",
        "needs_fetch_budget": False,
        "needs_connector_budget": False,
        "offload": None,
        "non_contiguous_hit": "on",
    },
    "nc-off": {
        "storage": "kvferry",
        "fetch_policy": "online",
        "needs_fetch_budget": False,
        "needs_connector_budget": False,
        "offload": None,
        "non_contiguous_hit": "off",
    },
    # 族外执行装置两组（D326）：组配置与 kvferry 组同口径，runtime 键指向
    # 该组的执行装置——PD 族两臂由 PD 闸门脚本跑，TP 族两臂由租机验收脚本跑；
    # 未登记 runtime 键的组按 bench 解释，即 run 的族编排路径。
    "pd-split": {
        "storage": "kvferry",
        "fetch_policy": "online",
        "needs_fetch_budget": False,
        "needs_connector_budget": False,
        "offload": None,
        "runtime": "pd_gate",
    },
    "pd-pool": {
        "storage": "kvferry",
        "fetch_policy": "online",
        "needs_fetch_budget": False,
        "needs_connector_budget": False,
        "offload": None,
        "runtime": "pd_gate",
    },
    "tp-replicated": {
        "storage": "kvferry",
        "fetch_policy": "online",
        "needs_fetch_budget": False,
        "needs_connector_budget": False,
        "offload": None,
        "runtime": "rental",
    },
    "tp-sharded": {
        "storage": "kvferry",
        "fetch_policy": "online",
        "needs_fetch_budget": False,
        "needs_connector_budget": False,
        "offload": None,
        "runtime": "rental",
    },
}

# 族外执行装置入口（D326）：runtime 取值到执行装置脚本的映射，run、recheck
# 与 layered_check 三个入口按此给出拒绝信息。
GROUP_RUNTIME_ENTRIES = {
    "pd_gate": "scripts/pd_gate_run.sh",
    "rental": "scripts/rental_run.py",
}


def group_runtime(group: str) -> str:
    """组执行装置读数（D326）：组配置未登记 runtime 键时返回 "bench"，即 run
    的族编排路径；组不存在按组名合法集合报错。"""
    spec = GROUP_SPEC.get(group)
    if spec is None:
        raise ValueError(f"未知组: {group}（取值 {'/'.join(GROUPS)}）")
    return str(spec.get("runtime", "bench"))


def group_runtime_error(group: str) -> str | None:
    """族外装置组的入口拒绝信息（D326）：bench 组返回 None，其余组返回带
    组名、runtime 值与执行装置入口的错误文案，供三个族入口统一报错。"""
    runtime = group_runtime(group)
    if runtime == "bench":
        return None
    entry = GROUP_RUNTIME_ENTRIES.get(runtime, runtime)
    return (
        f"组 {group} 的执行装置为 {runtime}（{entry}），"
        "不经 bench 族编排执行"
    )


# force_action 旁路动作枚举值（D125）：与 decision/api/decision.proto 的
# ForceAction 枚举对齐（RETRIEVE=1、RECOMPUTE=2），0 即不旁路。bench 不依赖
# connector 侧 proto 生成物，数值以这里为基准，connector 原样透传。
FORCE_ACTION_RETRIEVE = 1
FORCE_ACTION_RECOMPUTE = 2

COMPONENT_LABELS = {
    "kvferry-storage": "KVFerry 存储",
    "layered-storage": "分层存储",
    "fetch-engine": "取回组件",
    "decision-service": "决策服务",
    "vllm-offloading-connector": "vLLM CPU offload 连接器",
}

GROUP_DEPENDENCIES = {
    "native": (),
    "fetch-all": ("kvferry-storage", "fetch-engine"),
    "recompute-all": ("kvferry-storage", "fetch-engine"),
    "sticky-static": ("layered-storage", "fetch-engine"),
    "connector": ("vllm-offloading-connector",),
    "kvferry": ("kvferry-storage", "decision-service", "fetch-engine"),
    # 两组依赖与 kvferry 一致（D102）。
    "overlap": ("kvferry-storage", "decision-service", "fetch-engine"),
    "serial": ("kvferry-storage", "decision-service", "fetch-engine"),
    # 层间流水与主干两组依赖与 kvferry 一致（D113）。
    "layered": ("kvferry-storage", "decision-service", "fetch-engine"),
    "no-layered": ("kvferry-storage", "decision-service", "fetch-engine"),
    # 非连续命中开关两组依赖与 kvferry 一致（D275）。
    "nc-on": ("kvferry-storage", "decision-service", "fetch-engine"),
    "nc-off": ("kvferry-storage", "decision-service", "fetch-engine"),
}

# 挂分层存储的组：两组与 kvferry 同配置同依赖（D102），一并入列；非连续
# 命中开关两组与 kvferry 同存储（D275）。
STORAGE_GROUPS = (
    "fetch-all",
    "recompute-all",
    "sticky-static",
    "kvferry",
    "overlap",
    "serial",
    "layered",
    "no-layered",
    "nc-on",
    "nc-off",
)

# 族定义（D231）：族 ID 到组态集与格集的映射，组态取组态名（D232）、格取格
# ID；每格每态默认跑 DEFAULT_REPS 轮。调试臂 fetch-all 与 recompute-all 不进
# 族跑法（D234），归因时经 run 的 --group 按需单跑。
FAMILIES: dict[str, dict[str, tuple[str, ...]]] = {
    "baseline": {
        "configs": ("native-cold", "native-warm"),
        "cells": (
            "p50-lenmid-low",
            "p50-lenmid-high",
            "p50-lenlong-low",
            "p50-lenlong-high",
        ),
    },
    "compare": {
        "configs": (
            "sticky-static-cold",
            "sticky-static-warm",
            "connector-cold",
            "connector-warm",
            "kvferry-cold",
            "kvferry-warm",
        ),
        "cells": (
            "p50-lenmid-low",
            "p50-lenmid-high",
            "p50-lenlong-low",
            "p50-lenlong-high",
        ),
    },
    "overlap": {
        "configs": (
            "overlap-cold",
            "overlap-warm",
            "serial-cold",
            "serial-warm",
        ),
        "cells": ("p50-lenlong-low",),
    },
    "layered": {
        "configs": (
            "layered-cold",
            "layered-warm",
            "no-layered-cold",
            "no-layered-warm",
        ),
        "cells": ("p50-lenmid-low", "p50-lenmid-high"),
    },
    # 非连续命中开关族（D275）：两臂组配置与 kvferry 一致，差异只在开关双键
    # 同值下发；格取 p50 高压与 p80 低压两格，覆盖两类中间缺失形态（R158）。
    "noncontig": {
        "configs": (
            "nc-on-cold",
            "nc-on-warm",
            "nc-off-cold",
            "nc-off-warm",
        ),
        "cells": ("p50-lenmid-high", "p80-lenmid-low"),
    },
    # PD 族（D326）：两臂是 P/D 两段部署与单池部署，读数取自两阶段请求——
    # prefill 段返回的 kv_transfer_params 交给 decode 段接续，段耗时、
    # prefill_tokens 与首 token id 落 PD 闸门产物。
    "pd": {
        "configs": ("pd-split-warm", "pd-pool-warm"),
        "cells": ("p50-lenmid-low", "p50-lenlong-low"),
    },
    # TP 族（D326）：两臂是租机两种布局，replicated 为 MLA 单片复制、
    # sharded 为两片非复制，两臂模型不同；读数是分片落点与逐片取回验收，
    # 不作 TTFT 对照。
    "tp": {
        "configs": ("tp-replicated-warm", "tp-sharded-warm"),
        "cells": ("p50-lenmid-low",),
    },
}

# 族级 reps（D261）：对照族每格每态跑 5 轮，三基组对称取同轮数；其余族保持
# DEFAULT_REPS。族编排未显式传 --reps 时按此表取值。
FAMILY_REPS: dict[str, int] = {
    "baseline": DEFAULT_REPS,
    "compare": 5,
    "overlap": DEFAULT_REPS,
    "layered": DEFAULT_REPS,
    "noncontig": DEFAULT_REPS,
    "pd": DEFAULT_REPS,
    "tp": DEFAULT_REPS,
}

SUMMARY_COLUMNS = (
    "tier",
    "group",
    "cell",
    "mode",
    "valid_reps",
    "ttft_p50_ms",
    "ttft_p90_ms",
    "prefix_hit_rate",
    "prompt_tokens",
    "cached_tokens",
    "fetch_bytes",
    # 命中率恢复窗口（D192）：恢复请求数取各有效轮恢复判定结果的均值，
    # 非演练轮无该判定，列留空。
    "hit_recovery_requests",
    # 重叠执行列（D101/D102）：占比为各轮轮值（窗口时长加权）的均值，
    # pinned 主口径与 pageable 降级口径分列，首 token 时间同口径分列。
    "overlap_ratio",
    "overlap_ratio_pageable",
    "ttft_p50_pinned_ms",
    "ttft_p50_pageable_ms",
    # 新列一律追加尾部（既有列位置被列序断言锁定）。TTFT P99 进主报口径
    # （4.3 TTFT 节）。
    "ttft_p99_ms",
    # 重算 token 数（4.3）：决策动作非取回的请求的输入 token 总和，从
    # decision.jsonl 与负载台 n_input 关联求和；无决策记录的组态留空。
    "recompute_tokens",
    # 固定窗口完成请求数（D259）：自轮内首个请求到达起算 GOODPUT_WINDOW_S
    # 秒，窗口内收到末个 token 的请求计入；与轨迹回放口径完成数分开报。
    "goodput_window_completed",
    # 对照族区间三列（D261）：轮级 TTFT P50 序列的中位数与 P25、P75，样本
    # 是各轮的 P50；非对照族行留空。
    "ttft_p50_median_ms",
    "ttft_p50_p25_ms",
    "ttft_p50_p75_ms",
)

# 对照族基组集合（D261）：summary 行的 group 解析出基组名后按此集合判定
# 区间三列是否填值。
COMPARE_BASE_GROUPS = ("sticky-static", "connector", "kvferry")

# 带决策记录的组态（D258）：决策服务经真实仲裁写决策记录的基组；调试臂
# fetch-all 与 recompute-all 走 force 旁路（D125），动作分布是设计使然，不判。
DECISION_ARBITER_GROUPS = (
    "sticky-static",
    "kvferry",
    "overlap",
    "serial",
    "layered",
    "no-layered",
)


@dataclass(frozen=True)
class Cell:
    cell_id: str
    prefix_tag: str
    prefix_ratio: float
    length_tier: str
    load_tier: str


def _build_cells() -> tuple[Cell, ...]:
    cells: list[Cell] = []
    for prefix_tag in PREFIX_TAGS:
        for length_tier in LENGTH_TIERS:
            for load_tier in LOAD_TIERS:
                cell_id = f"{prefix_tag}-len{length_tier}-{load_tier}"
                cells.append(
                    Cell(
                        cell_id=cell_id,
                        prefix_tag=prefix_tag,
                        prefix_ratio=PREFIX_RATIO_BY_TAG[prefix_tag],
                        length_tier=length_tier,
                        load_tier=load_tier,
                    )
                )
    return tuple(cells)


CELLS = _build_cells()
CELL_IDS = tuple(cell.cell_id for cell in CELLS)
CELL_BY_ID = {cell.cell_id: cell for cell in CELLS}
CELL_RE = re.compile(r"^(p0|p50|p80)-len(short|mid|long)-(low|high)$")


def normalize_tier(tier: str) -> str:
    value = tier.strip().upper()
    if value not in TIERS:
        raise ValueError(f"未知模型档: {tier}（取值 {'/'.join(TIERS)}）")
    return value


def kv_spec_for_tier(tier: str) -> KVSpecTier:
    """读单档 KV 口径：未知档按 normalize_tier 报错，合法档返回表行。"""
    return KV_SPEC_BY_TIER[normalize_tier(tier)]


def decision_form_defaults(tier: str) -> dict[str, str]:
    """决策 FORM 形态两键缺省值（D122 必填项）：块字节与每 token 字节取当档
    表值，字符串形态供决策按轮启动注入进程环境。操作者显式声明的同名 env
    优先于缺省（覆盖口语义，注入侧按 setdefault 合并）。"""
    spec = kv_spec_for_tier(tier)
    return {
        ENV_DECISION_FORM_BLOCK_BYTES: str(spec.block_bytes),
        ENV_DECISION_FORM_BYTES_PER_TOKEN: str(spec.bytes_per_token),
    }


def parse_cell(cell_id: str) -> Cell:
    cell_id = cell_id.strip()
    if cell_id == "all":
        raise ValueError(
            "--cell all 不适用：本入口按单格组织产物与报告（一次对照或一次单格"
            "重生成只对应一个格），必须显式给单个格 ID；正确用法示例："
            "--cell p50-lenmid-high（格 ID 形如 "
            "p<0|50|80>-len<short|mid|long>-<low|high>；全族批量见 run.py 的 "
            "--cell all）"
        )
    if not CELL_RE.match(cell_id) or cell_id not in CELL_BY_ID:
        raise ValueError(
            f"未知格 ID: {cell_id}（形如 p<0|50|80>-len<short|mid|long>-<low|high>）"
        )
    return CELL_BY_ID[cell_id]


def resolve_cells(cell: str) -> tuple[Cell, ...]:
    cell = cell.strip()
    if cell == "all":
        return CELLS
    return (parse_cell(cell),)


def resolve_modes(mode: str) -> tuple[str, ...]:
    mode = mode.strip()
    if mode == "all":
        return ("cold", "hot")
    if mode not in ("cold", "hot"):
        raise ValueError(f"未知跑法: {mode}（取值 cold/hot/all）")
    return (mode,)


def resolve_group(group: str) -> str:
    group = group.strip()
    if group == "all":
        return "all"
    if group not in GROUPS:
        raise ValueError(f"未知组: {group}（取值 {'/'.join(GROUPS)}/all）")
    return group


def parse_group_config(config_name: str) -> tuple[str, str]:
    """组态名解析（D232）：`<基组名>-cold` 或 `<基组名>-warm` 解析出
    (基组名, 态)。基组名本身可含连字符（如 sticky-static），从尾部切
    `-cold` / `-warm` 后缀；基组不存在、态缺失或态非 cold/warm 抛
    ValueError。副本装配按基组名执行，与冷热无关。"""
    name = config_name.strip()
    base, sep, mode = name.rpartition("-")
    if sep and mode in ("cold", "warm") and base in GROUPS:
        return base, mode
    raise ValueError(
        f"未知组态名: {config_name!r}（格式 <基组名>-cold 或 "
        f"<基组名>-warm，合法基组 {'/'.join(GROUPS)}）"
    )


# 族表自检：组态名须解析出合法基组与态、格 ID 须在格表内，手工改族表破
# 自洽在 import 期即失败，不留到跑批。
for _family_id, _family_spec in FAMILIES.items():
    for _config_name in _family_spec["configs"]:
        parse_group_config(_config_name)
    for _cell_id in _family_spec["cells"]:
        if _cell_id not in CELL_BY_ID:
            raise ValueError(f"族 {_family_id} 含未知格: {_cell_id}")


def load_scale_for(load_tier: str) -> float:
    if load_tier == "low":
        return LOW_LOAD_SCALE
    if load_tier == "high":
        return HIGH_LOAD_SCALE
    raise ValueError(f"未知压力档: {load_tier}")


def data_root() -> Path:
    raw = os.environ.get(ENV_DATA_ROOT, DEFAULT_DATA_ROOT)
    return Path(raw).expanduser()


def ensure_data_root() -> Path:
    root = data_root()
    root.mkdir(parents=True, exist_ok=True)
    return root


def bench_root() -> Path:
    """bench 根：data_root 的父目录，prod 与 smoke 两个 stage 根的父目录。"""
    return data_root().parent


def _resolved_stage(stage: str | None) -> str:
    """stage 取值解析：显式参数优先，缺省读 KVFERRY_BENCH_RECHECK_STAGE，
    未声明按 prod；空白与非法取值报错。"""
    resolved = (
        stage
        if stage is not None
        else os.environ.get(ENV_RECHECK_STAGE, DEFAULT_RECHECK_STAGE)
    )
    resolved = resolved.strip().lower()
    if resolved not in (RECHECK_STAGE_SMOKE, RECHECK_STAGE_PROD):
        raise ValueError(
            f"未知对照阶段: {resolved!r}（取值 {RECHECK_STAGE_SMOKE}/{RECHECK_STAGE_PROD}）"
        )
    return resolved


def stage_root(stage: str | None = None) -> Path:
    """stage 产物根（prod/smoke 分根唯一入口）：prod = bench根/prod，
    smoke = bench根/smoke，与 data_root 下的共享数据层互不重叠。
    stage 缺省读 KVFERRY_BENCH_RECHECK_STAGE，未声明按 prod（正式实验是
    装置服务对象，冒烟走显式声明隔离）。
    """
    return bench_root() / _resolved_stage(stage)


def drill_root(stage: str | None = None) -> Path:
    """演练产物根（prod/smoke 分根唯一入口）：prod = 数据根 drills/prod，
    smoke = 数据根 drills/smoke。stage 取值口径与 stage_root 一致
    （KVFERRY_BENCH_RECHECK_STAGE，缺省 prod）。演练轮目录落各自根下，
    与 bench 对照轮产物根（bench根/prod、bench根/smoke）互不重叠。"""
    return data_root() / "drills" / _resolved_stage(stage)


def traces_dir(tier: str) -> Path:
    # 轨迹是跨 run 复用的共享数据，恒落 data_root（data 层），不随 stage 分根。
    return data_root() / "traces" / tier


def trace_path(tier: str, cell_id: str) -> Path:
    return traces_dir(tier) / f"trace-{cell_id}.jsonl"


def runs_root(tier: str, stage: str | None = None) -> Path:
    return stage_root(stage) / "runs" / tier


def cell_dir(tier: str, group: str, cell_id: str, stage: str | None = None) -> Path:
    return runs_root(tier, stage) / group / cell_id


def round_dir(
    tier: str,
    group: str,
    cell_id: str,
    mode: str,
    rep: int,
    stage: str | None = None,
) -> Path:
    return cell_dir(tier, group, cell_id, stage) / f"{mode}-{rep}"


def quarantine_dir(
    tier: str, group: str, cell_id: str, stage: str | None = None
) -> Path:
    return cell_dir(tier, group, cell_id, stage) / "quarantine"


def summary_path(tier: str, stage: str | None = None) -> Path:
    return stage_root(stage) / "summary" / tier / "summary.csv"


def procs_path(tier: str, stage: str | None = None) -> Path:
    return stage_root(stage) / "procs" / f"{tier}.json"


def logs_dir(tier: str, stage: str | None = None) -> Path:
    # 引擎日志与预热日志按 stage 分根：冒烟拉起的副本与正式跑的副本日志分开，
    # 与副本登记（procs_path）同根。
    return stage_root(stage) / "logs" / tier


def default_model_path(tier: str) -> Path:
    return MODEL_ROOT / MODEL_DIR_BY_TIER[tier]


def gateway_endpoint() -> str | None:
    value = os.environ.get(ENV_GATEWAY_ENDPOINT, "").strip()
    return value or None


def storage_endpoint() -> str | None:
    value = os.environ.get(ENV_STORAGE_ENDPOINT, "").strip()
    return value or None


def storage_admin_endpoint() -> str | None:
    # 存储层复位管理端点（HTTP，kvferry-storage -admin-listen 开启），与业务
    # gRPC 端点分开；bench 依赖 kvferry 存储的组每 rep 清态经此端点复位。
    value = os.environ.get(ENV_STORAGE_ADMIN_ENDPOINT, "").strip()
    return value or None


def decision_endpoint() -> str | None:
    value = os.environ.get(ENV_DECISION_ENDPOINT, "").strip()
    return value or None


def _token_env(name: str) -> str:
    return os.environ.get(name, "").strip()


def gateway_token() -> str:
    return _token_env(ENV_GATEWAY_TOKEN)


def storage_token() -> str:
    return _token_env(ENV_STORAGE_TOKEN)


def decision_token() -> str:
    return _token_env(ENV_DECISION_TOKEN)


def decision_rpc_token() -> str:
    return _token_env(ENV_DECISION_RPC_TOKEN)


def decision_admin_token() -> str:
    return _token_env(ENV_DECISION_ADMIN_TOKEN)


def decision_bin() -> Path:
    """决策服务二进制路径（D93 装置接线）：经 KVFERRY_DECISION_BIN 注入，缺失
    报错不猜——路径错误若到运行时才暴露，排障会被指向组件而非装置。"""
    raw = os.environ.get(ENV_DECISION_BIN, "").strip()
    if not raw:
        raise ValueError(
            f"未配置 {ENV_DECISION_BIN}；装置按轮管理决策服务生命周期（D93），"
            "需要 kvferry-decision 二进制的完整路径"
        )
    return Path(raw).expanduser()


def group_needs_kvferry_storage(group: str) -> bool:
    # 依赖表是唯一口径：kvferry-storage 组件依赖即需 KVFERRY_STORAGE_ENDPOINT，
    # layered-storage 组（sticky-static）不在此列。
    return "kvferry-storage" in GROUP_DEPENDENCIES[group]


def group_needs_decision_service(group: str) -> bool:
    return "decision-service" in GROUP_DEPENDENCIES[group]


def _split_grpc_endpoint(endpoint: str) -> tuple[str, int]:
    # gRPC 端点格式：host:port；IPv6 写 [host]:port；监听通配 ":port" 与 "0.0.0.0"
    # 统一按 127.0.0.1 探活。带 scheme 或缺端口属配置错误，直接报错不猜。
    text = endpoint.strip()
    if "://" in text:
        raise ValueError(f"gRPC 端点不接受 URL scheme: {endpoint}")
    if text.startswith("["):
        host, sep, rest = text[1:].partition("]")
        port_text = rest.lstrip(":") if sep else ""
        if not sep or not port_text or ":" in port_text:
            raise ValueError(f"gRPC 端点 IPv6 形式须为 [host]:port: {endpoint}")
    else:
        host, sep, port_text = text.rpartition(":")
        if not sep or ":" in port_text or not port_text:
            raise ValueError(f"gRPC 端点须为 host:port: {endpoint}")
    try:
        port = int(port_text)
    except ValueError:
        raise ValueError(f"gRPC 端点端口不是整数: {endpoint}") from None
    if not 0 < port < 65536:
        raise ValueError(f"gRPC 端点端口越界: {endpoint}")
    if host in ("", "0.0.0.0"):
        host = "127.0.0.1"
    return host, port


def probe_grpc_endpoint(endpoint: str | None, env_name: str, label: str) -> str:
    """gRPC 组件端点连接前探活：读地址、TCP 拨号验证可达，就绪才继续。

    协议选型（TODO B 类条目一）：存储与决策的就绪判定协议统一为 gRPC 标准健康
    检查（grpc.health.v1），服务端实现见 storage/internal/server/health.go 与
    decision/internal/health/grpc.go，探活复用业务 gRPC 端口，不另开 HTTP 健康端口。
    bench 不引入 grpcio（不新增第三方依赖），消费侧探活取 TCP 拨号口径，验证端口
    监听与进程可达；完整 health.v1 Check 由 Go 侧挂载路径（取回组件）执行。
    """
    if not endpoint:
        raise ValueError(
            f"未配置 {env_name}；{label} 不降级为无地址轮次（与网关端点不降级口径一致）"
        )
    host, port = _split_grpc_endpoint(endpoint)
    try:
        with socket.create_connection((host, port), timeout=GRPC_PROBE_TIMEOUT_S):
            pass
    except OSError as exc:
        raise ValueError(
            f"{label} 端点探活失败: {endpoint}（{type(exc).__name__}: {exc}）"
        ) from None
    return endpoint


def _int_env(name: str) -> int | None:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return None
    return int(raw)


def fetch_budget_bytes() -> int | None:
    return _int_env(ENV_FETCH_BUDGET)


def connector_budget_bytes() -> int | None:
    return _int_env(ENV_CONNECTOR_BUDGET)


def _int_env_or(name: str, default: int) -> int:
    # 显式 0 与负值原样透传（connector 装配期报 ConfigError），不用 or 兜底
    # 静默改写缺省。
    value = _int_env(name)
    return default if value is None else value


def _bool_env(name: str, default: bool) -> bool:
    # 布尔取值口径与决策形态键一致（1 或 true 为真，0 或 false 为假）。
    raw = os.environ.get(name, "").strip().lower()
    if not raw:
        return default
    if raw in ("1", "true"):
        return True
    if raw in ("0", "false"):
        return False
    raise ValueError(f"{name} 取布尔（1/true 或 0/false），got {raw!r}")


def pin_full_gear() -> bool:
    """档位钉满额（临时冒烟开关，跑完恢复）：注入 step=min=1.0 让控制回路
    无法降档，用于先把「档位输入不可信」与「取回并发不足」两件事分开确认。
    未设该变量时返回 False，connector 走标定与回路默认口径。"""
    return _bool_env(ENV_PIN_FULL_GEAR, False)


def put_kv_extra_config(tier: str) -> dict[str, Any]:
    """写块通路七键的 bench 注入（D143），供 connector 装配层合进
    kv_connector_extra_config。取值口径：口径四项须与 storage 节点 spec
    逐项一致（D44 的 PutBlock 校验拒收不一致口径）；kv_spec_block_bytes、
    kv_spec_bytes_per_token 与 kv_spec_precision 的缺省值唯一来源是
    KV_SPEC_BY_TIER 档位表（按当档表值注入），显式 env 只作覆盖口，同名
    env 已设置时优先于表值，显式非正值仍报错不透传；其余键按 D143 缺省：
    put_kv_enabled true、kv_spec_alignment_pad 0、put_kv_concurrency 2、
    put_kv_timeout_ms 5000。
    """
    spec = kv_spec_for_tier(tier)
    block_bytes = _int_env(ENV_KV_SPEC_BLOCK_BYTES)
    if block_bytes is None:
        block_bytes = spec.block_bytes
    if block_bytes <= 0:
        raise ValueError(f"{ENV_KV_SPEC_BLOCK_BYTES} 必须为正整数，got {block_bytes}")
    bytes_per_token = _int_env(ENV_KV_SPEC_BYTES_PER_TOKEN)
    if bytes_per_token is None:
        bytes_per_token = spec.bytes_per_token
    if bytes_per_token <= 0:
        raise ValueError(
            f"{ENV_KV_SPEC_BYTES_PER_TOKEN} 必须为正整数，got {bytes_per_token}"
        )
    return {
        "put_kv_enabled": _bool_env(ENV_PUT_KV_ENABLED, True),
        "kv_spec_block_bytes": block_bytes,
        "kv_spec_precision": (
            os.environ.get(ENV_KV_SPEC_PRECISION, "").strip() or spec.precision
        ),
        "kv_spec_bytes_per_token": bytes_per_token,
        "kv_spec_alignment_pad": _int_env_or(ENV_KV_SPEC_ALIGNMENT_PAD, 0),
        "put_kv_concurrency": _int_env_or(ENV_PUT_KV_CONCURRENCY, 2),
        "put_kv_timeout_ms": _int_env_or(ENV_PUT_KV_TIMEOUT_MS, 5000),
    }


def cost_table_version() -> str:
    # 代价表版本注入链（TODO B 类条目二）：calibrate write_version 在
    # KVFERRY_COST_TABLE_ROOT 下落版本目录（UTC 时刻目录名，D29）→ 本函数读取 →
    # run_meta.json 的 cost_table_version 记真实版本。优先级：显式
    # KVFERRY_COST_TABLE_VERSION 最高（校准复跑指定历史版本）；未声明时按
    # calibrate/tables.py 同口径扫描表库根取字典序最新版本目录名。
    # 版本目录缺失（根未设、根不可读、根下无版本目录）一律记 unknown，不报错、
    # 不猜测：unknown 正是决策侧「表缺失退回」的语义基础（D30、D36），掩盖缺失
    # 会让退回链路失去触发条件。
    explicit = os.environ.get(ENV_COST_TABLE_VERSION, "").strip()
    if explicit:
        return explicit
    return _latest_table_version(os.environ.get(ENV_COST_TABLE_ROOT, ""))


def _latest_table_version(root_text: str) -> str:
    candidates = table_version_dirs(root_text)
    return candidates[-1] if candidates else "unknown"


def table_version_dirs(root_text: str) -> list[str]:
    """表库根下全部版本目录名（D29 目录命名口径），字典序升序。根未配置、
    不可读或无版本目录返回空列表。"""
    if not root_text:
        return []
    root = Path(root_text).expanduser()
    try:
        return sorted(
            p.name
            for p in root.iterdir()
            if p.is_dir() and _VERSION_DIR_RE.fullmatch(p.name)
        )
    except OSError:
        return []


def hit_recovery_params() -> dict[str, Any]:
    """命中率恢复窗口四参数（D192）：进 run_meta.json 与恢复窗口判定。"""
    return {
        "baseline_n": HIT_RECOVERY_BASELINE_N,
        "window_w": HIT_RECOVERY_WINDOW_W,
        "threshold": HIT_RECOVERY_THRESHOLD,
        "consecutive_windows": HIT_RECOVERY_CONSECUTIVE_WINDOWS,
    }


def group_force_action(group: str) -> int | None:
    """强制对照组的决策旁路动作（D125）：fetch-all 强制取回、recompute-all
    强制重算，经引擎装配的 kv_connector_extra_config 注入 connector 构造，随
    决策查询携带，决策侧跳过仲裁直接输出指定动作（决策记录标 bypass）。其余组
    返回 None 不带旁路动作，kvferry 组决策走真实仲裁。
    """
    if group == "fetch-all":
        return FORCE_ACTION_RETRIEVE
    if group == "recompute-all":
        return FORCE_ACTION_RECOMPUTE
    return None


def group_layered_prefill(group: str) -> bool | None:
    """层间流水开关读数（D113）：layered 组开、no-layered 组关，开关承载在
    bench 组配置（GROUP_SPEC 的 layered_prefill），经引擎装配注入 connector
    配置键 layered_prefill_enabled。其余组无开关语义返回 None，不注入键，
    connector 按 D113 缺省 true 走层间流水形态。"""
    spec = GROUP_SPEC.get(group)
    if spec is None or "layered_prefill" not in spec:
        return None
    value = str(spec["layered_prefill"])
    if value == "on":
        return True
    if value == "off":
        return False
    raise ValueError(f"组 {group} 的 layered_prefill 取 on/off，got {value!r}")


def group_non_contiguous_hit(group: str) -> bool:
    """非连续命中开关读数（D275）：nc-on 组开、nc-off 组关，开关承载在
    bench 组配置（GROUP_SPEC 的 non_contiguous_hit），经引擎装配双键同值
    下发（D268）：kv_connector_extra_config.non_contiguous_hit_enabled 与
    引擎环境变量 KVFERRY_NON_CONTIGUOUS_HIT_ENABLED。挂 connector 的其余组
    一律显式关（装扩展包后 connector 缺省会静默翻转主干口径），未挂
    connector 的组无开关语义。关闭态按连续前缀截断取回，命中查询与决策
    查询照常发起。"""
    spec = GROUP_SPEC.get(group)
    if spec is None:
        return False
    if "non_contiguous_hit" not in spec:
        return False
    value = str(spec["non_contiguous_hit"])
    if value == "on":
        return True
    if value == "off":
        return False
    raise ValueError(f"组 {group} 的 non_contiguous_hit 取 on/off，got {value!r}")


def group_launch_params(group: str) -> dict[str, Any]:
    # route 是组启动参数的登记名，保留以对齐既有产物；现行网关按会话标识、
    # X-Request-Id、远端地址的优先级构造路由键做 rendezvous 选择，不读该键。
    spec = GROUP_SPEC[group]
    params: dict[str, Any] = {"route": "sticky"}
    if spec["fetch_policy"] is not None:
        params["fetch-policy"] = spec["fetch_policy"]
    if spec["needs_fetch_budget"]:
        params["fetch-budget"] = fetch_budget_bytes()
    if spec["needs_connector_budget"]:
        params["connector-budget"] = connector_budget_bytes()
    if spec["storage"] is not None:
        params["storage"] = spec["storage"]
    if spec["offload"] is not None:
        params["offload"] = spec["offload"]
    overlap_mode = spec.get("overlap_mode")
    if overlap_mode is not None:
        # 重叠执行开关经组启动参数传引擎副本（D102：开关承载在 bench 组配置）。
        params["overlap-mode"] = overlap_mode
    return params


def group_dependency_error(group: str) -> str | None:
    dependencies = GROUP_DEPENDENCIES[group]
    if not dependencies:
        return None
    labels = "、".join(COMPONENT_LABELS.get(item, item) for item in dependencies)
    params = group_launch_params(group)
    rendered = ", ".join(f"{key}={value}" for key, value in params.items())
    return (
        f"依赖组件未就绪：组 {group} 需要 {labels}"
        f"（装置阶段未实现，D14/D15；已解析配置: {rendered}）"
    )


def seed_for_cell(seed: int, cell_id: str) -> int:
    digest = hashlib.sha256(f"{seed}:{cell_id}".encode()).digest()
    return int.from_bytes(digest[:8], "big")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def bench_code_version() -> str:
    try:
        result = subprocess.run(
            ["git", "-C", str(REPO_ROOT), "rev-parse", "--short", "HEAD"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode == 0:
            return result.stdout.strip() or "unknown"
    except (OSError, subprocess.SubprocessError):
        pass
    return "unknown"


# 传输路径三声明键（D260）：生效值随决策服务装配期定档由部署下发，bench
# 只记操作者环境的声明值，不回读决策进程；缺省镜像 decision 侧
# KVFERRY_DECISION_TRANSFER_PATH / KVFERRY_DECISION_RDMA_TOPOLOGY /
# KVFERRY_DECISION_DIRECT_MODE 的缺省（tcp / pinned / disabled）。
DECISION_TRANSFER_PATH_DEFAULT = "tcp"
DECISION_RDMA_TOPOLOGY_DEFAULT = "pinned"
DECISION_DIRECT_MODE_DEFAULT = "disabled"


def _vllm_engine_version() -> str:
    """引擎版本（D260）：取 vllm 包的安装版本，不可得记 unknown。"""
    try:
        from importlib.metadata import version

        return version("vllm")
    except Exception:  # noqa: BLE001 - 包缺失或元数据损坏都按 unknown 降级
        return "unknown"


def _nic_model() -> str:
    """网卡型号（D260）：取 lspci 输出的第一条网络控制器描述行，lspci
    不可得或无网络控制器记 unknown。"""
    try:
        result = subprocess.run(
            ["lspci"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode == 0:
            for line in result.stdout.splitlines():
                lowered = line.lower()
                if "ethernet controller" in lowered or "network controller" in lowered or "infiniband" in lowered:
                    return line.split(":", 2)[-1].strip() if ":" in line else line.strip()
    except (OSError, subprocess.SubprocessError):
        pass
    return "unknown"


def machine_info(tier: str | None = None) -> dict[str, str]:
    """机器口径（D260）：GPU 型号、驱动版本、网卡型号、传输路径三声明键
    生效值、引擎版本、量化精度。字段保证无空值，采集不到记 unknown；量化
    精度按模型档取 KV_SPEC_BY_TIER 的 precision，档位不可得记 unknown。"""
    info = {
        "gpu_name": "unknown",
        "driver_version": "unknown",
        "nic_model": _nic_model(),
        "transfer_path": os.environ.get(
            "KVFERRY_DECISION_TRANSFER_PATH", DECISION_TRANSFER_PATH_DEFAULT
        ),
        "rdma_topology": os.environ.get(
            "KVFERRY_DECISION_RDMA_TOPOLOGY", DECISION_RDMA_TOPOLOGY_DEFAULT
        ),
        "direct_mode": os.environ.get(
            "KVFERRY_DECISION_DIRECT_MODE", DECISION_DIRECT_MODE_DEFAULT
        ),
        "engine_version": _vllm_engine_version(),
        "kv_precision": "unknown",
    }
    if tier is not None:
        try:
            info["kv_precision"] = kv_spec_for_tier(tier).precision
        except (KeyError, ValueError):
            info["kv_precision"] = "unknown"
    try:
        result = subprocess.run(
            [
                "nvidia-smi",
                "--query-gpu=name,driver_version",
                "--format=csv,noheader",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode == 0 and result.stdout.strip():
            first = result.stdout.strip().splitlines()[0]
            parts = [part.strip() for part in first.split(",")]
            if parts:
                info["gpu_name"] = parts[0]
            if len(parts) > 1:
                info["driver_version"] = parts[1]
    except (OSError, subprocess.SubprocessError):
        pass
    return info


def _mem_total_gib() -> float:
    """物理内存总量（GiB）：取 sysconf 的页大小乘页数，失败退回 /proc/meminfo
    的 MemTotal，都读不到记 0.0。"""
    try:
        page_size = int(os.sysconf("SC_PAGE_SIZE"))
        pages = int(os.sysconf("SC_PHYS_PAGES"))
        total = page_size * pages
        if total > 0:
            return round(total / KV_BYTES_PER_GIB, 1)
    except (ValueError, OSError):
        pass
    try:
        with open("/proc/meminfo", encoding="ascii") as handle:
            for line in handle:
                if line.startswith("MemTotal:"):
                    return round(int(line.split()[1]) * 1024 / KV_BYTES_PER_GIB, 1)
    except (OSError, ValueError, IndexError):
        pass
    return 0.0


def _gpu_memory_total_gib() -> float:
    """GPU 显存总量（GiB）：取 nvidia-smi memory.total 的最大卡值，单位 MiB
    换算为 GiB，采集不到记 0.0。"""
    try:
        result = subprocess.run(
            [
                "nvidia-smi",
                "--query-gpu=memory.total",
                "--format=csv,noheader,nounits",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode == 0 and result.stdout.strip():
            values: list[float] = []
            for line in result.stdout.strip().splitlines():
                try:
                    values.append(float(line.split()[0]))
                except (ValueError, IndexError):
                    continue
            if values:
                return round(max(values) / 1024.0, 1)
    except (OSError, subprocess.SubprocessError):
        pass
    return 0.0


def baseline_snapshot(kv_pool_gib: int | None = None) -> dict[str, Any]:
    """跑前资源快照：CPU 核数、内存总量、GPU 名与显存、KV 池容量，随
    run_meta.json 的 baseline 段落盘，供跑前基线与当轮机器的同档对照。

    字段保证无空值：采集不到时数值记 0（整型或浮点），字符串记 "unknown"，
    不返回 None，避免 run_meta 缺键让事后对照断链。GPU 名与驱动版本复用
    machine_info，显存取 nvidia-smi memory.total 的最大卡值。KV 池容量由调用
    侧传入当轮 kv_pool_gib，未传时记 0。
    """
    machine = machine_info()
    pool = int(kv_pool_gib) if kv_pool_gib is not None else 0
    return {
        "cpu_cores": os.cpu_count() or 0,
        "mem_total_gib": _mem_total_gib(),
        "gpu_name": machine["gpu_name"] or "unknown",
        "gpu_memory_gib": _gpu_memory_total_gib(),
        "driver_version": machine["driver_version"] or "unknown",
        "kv_pool_gib": pool,
    }
