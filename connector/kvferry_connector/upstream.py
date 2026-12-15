"""上游适配与命中装配（D56/D59/D61/D85/R41/R42/R37）。

scheduler 侧（SCHEDULER 角色）做四件事：查询外部命中并登记候选、确认块槽位
映射后把传输登记进调度器、把装配计划经 build_connector_meta 下发给
worker、把 D61 请求级事件翻译成上游的完成与失败集合。

worker 侧（WORKER 角色）做三件事：register_kv_caches 把 vLLM 的 KV 张量绑定
进本进程装配中心、start_load_kv 按 meta 计划从传输引擎接收缓冲把块数据写进
HBM 块槽位、经 get_transfer_results 与 get_block_ids_with_load_errors 回流
完成、失败请求与失败块。

跨进程状态一律走 KVConnectorMetadata（vLLM 原生 pickle 通道），不建模块级
全局事件表。同进程装配接线（HBM 张量、接收缓冲、登记入口）由 AssemblyHub
承载：多进程引擎下 worker 的绑定发生在 worker 进程，scheduler 进程内的
hub 永远缺 worker 一侧，命中守卫按未装配拒绝命中，不再静默失效；单进程
引擎下两侧接线齐备，命中路径完整可用。

多 KV cache 组（HMA）不支持：本类不声明 SupportsHMA，命中守卫对多组模型
拒绝命中；块级失败上报路径（invalid_block_ids）在 vLLM 调度器里也只支持
单组（scheduler.py 的 _handle_invalid_blocks 对多组直接报错）。单组注意力
模型明确支持。

一次请求生命周期只给一次外部取回机会：取回失败（撤读或装配前置失败）后
上游按 kv_load_failure_policy 重算，重算请求不再外部命中，避免取回失败
循环。
"""

from __future__ import annotations

import hashlib
import logging
import os
import threading
import time
import weakref
from collections import OrderedDict
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from enum import StrEnum
from pathlib import Path
from typing import Any, Protocol

import grpc
import torch
from vllm.config.compilation import CompilationMode, CUDAGraphMode
from vllm.distributed.kv_transfer.kv_connector.factory import KVConnectorFactory
from vllm.distributed.kv_transfer.kv_connector.v1.base import (
    KVConnectorBase_V1,
    KVConnectorMetadata,
    KVConnectorRole,
    KVConnectorTransferResults,
)
from vllm.distributed.kv_transfer.kv_connector.v1.metrics import KVConnectorStats
from vllm.v1.kv_cache_interface import KVCacheConfig
from vllm.v1.outputs import KVConnectorOutput

from .baseline import (
    StepTimeBaseline,
    load_fetch_capacity_bytes_per_ms,
    load_static_baseline,
)
from .buffer import AttachedPinnedRegion, SharedPinnedAllocator
from .config import (
    DIRECT_CFG_KEYS,
    ConfigError,
    ModelIdentity,
    NonContiguousHitConfig,
    TransferConfig,
    decision_token_from_extra,
    direct_config_from_extra,
    merge_save_env,
    model_identity_from_extra,
    non_contiguous_hit_from_extra,
    storage_metadata,
    storage_security_config_from_extra,
    storage_security_from_extra,
    validate_config,
)
from .conn import StepStatsHub
from .control import ControlLoop
from .cufile import MODE_COMPAT, MODE_GDS, detect_mode
from .decision import (
    ACTION_RETRIEVE,
    DEFAULT_DECISION_RPC_TIMEOUT_MS,
    FORCE_ACTION_UNSPECIFIED,
    DecisionClient,
    GrpcDecisionClient,
)
from .direct import (
    DirectChannel,
    assemble_direct_reader,
    load_gate_rows,
    performance_gate,
)
from .hit_bitmap import (
    BitmapVersionCounter,
    HitBitmap,
    ResidentSegment,
    all_miss_bitmap,
    build_resident_segments,
    contiguous_prefix_bitmap,
    missing_segments,
    resident_block_numbers,
    scan_hit_bitmap,
    sum_resident_tokens,
)
from .hooks import (
    HookAggregator,
    HookReporter,
    emit_chunk_boundaries,
    emit_step,
    report_enabled,
)
from .layer import LayerAggregator
from .layout import (
    BlockKey,
    BlockKeyScope,
    LayoutError,
    LayoutMismatchError,
    RuntimeLayout,
    describe_runtime,
    worker_rank,
)
from .ledger import get_ledger
from . import storage_pb2
from .lookup import GrpcLookupClient, LookupResult
from .metrics import (
    MODE_OVERLAP,
    STAGING_PAGEABLE,
    STAGING_PINNED,
    OverlapMetrics,
)
from .path import RdmaUnavailable, select_path
from .config import build_storage_channel
from .putblock import GrpcPutBlockClient, KVSpec, SaveUploader
from .rdma import RdmaError
from .report import (
    FETCH_FAILURE_KIND_BINDING_FAILED,
    FETCH_FAILURE_KIND_DEADLINE_MISSED,
    FETCH_FAILURE_KIND_OTHER,
    FETCH_FAILURE_KIND_WORKER_REPORT_FAILED,
    FETCH_STATUS_FAILED,
    GrpcReportClient,
    ReportClient,
)
from .scheduler import AbortEvent, RequestDoneEvent, Scheduler
from .state import BlockState
from .transfer import TransferEngine

logger = logging.getLogger(__name__)

# 默认期限是占位值，真实值由决策层随指令下发（D56）。适配器只做联通，不改上游。
DEFAULT_DEADLINE_MS = 5000
# 读不到 vLLM 配置时的兜底块大小；vLLM 正常路径总会提供 cache_config.block_size。
DEFAULT_BLOCK_SIZE = 16
# no_block 追踪集合上限：每请求首次 no_block 查询升 warning 用，超出挤掉最旧
# request_id（LRU 口径），防长会话内存泄漏。
_NO_BLOCK_TRACE_LIMIT = 8192
# 决策结论为不可取回（重算、缺行、形态不支持、超时）时按请求登记一次，后续
# 调度步不再查询决策服务（D67 命中查询只在该请求首次进入查询口时发生）。
_DECISION_SETTLED_LIMIT = 8192

# 准入预留账上限（D212、P15）：决策已放行未完成的请求占住传输能力，准入按请求
# 预留块数；预留覆盖到完成、失败或撤读，登记只刷新块数与期限、不释放，上限防
# 长会话内存泄漏。
_ADMISSION_RESERVED_LIMIT = 8192
# 准入核算安全系数（分子/分母）：实测聚合速率有窗口抖动，排空时间留四分之一
# 余量，宁可少取回也不让请求卡在期限出口。
_ADMISSION_SAFETY_NUM = 5
_ADMISSION_SAFETY_DEN = 4
# 速率未知（字节/毫秒）：代价表不可用且窗口也没有样本时，准入没有可用的
# 静态能力读数，按未知处理并不判排空超期（历史按 15MiB/s 兜底会把 loopback
# 取回误判成 queue_overrun，然后静默改走重算，比不判更差）。
# 在途占用比例上限（P13，对齐决策侧 inflightRatioCap）：剩余能力保留至少
# 一成，避免实测聚合速率瞬时超过表值 p25 时 1−ratio 归零或为负，把准入
# 除数压到零。
_ADMISSION_OCCUPANCY_RATIO_CAP = 0.9
# 期限重锚后的绝对预算上限（D214）：登记时以查询锚点取出相对预算再重锚到
# 登记时刻，重锚会拉长总等待；上限约束单次取回的预算，超出按失败处理，
# 避免把期限推到分钟级。
_MAX_DEADLINE_BUDGET_MS = 30_000

# 策略随请求携带在 kv_transfer_params 的 kvferry_policy 键，网关只透传不解释（5.0）；
# 取值 pin、must_fetch、release 三值（2 架构），语义三值不变。connector 三值都消费：
# must_fetch 随决策查询携带承诺标记（D126），pin 与 release 是会话策略（D295），
# release 在查询入口短路发解除信号（D296），pin 随命中查询携带进登记判定（D255）。
POLICY_KEY = "kvferry_policy"
POLICY_MUST_FETCH = "must_fetch"
POLICY_PIN = "pin"
POLICY_RELEASE = "release"

# stats 装配开关键（10.1 引擎内接线）：布尔，缺省 true，与 hook_report_enabled
# 同模式（D88）。关闭时调度进程侧不装配 StepStatsHub，get_kv_connector_stats
# 返回 None，引擎按空 stats 跳过聚合。
STEP_STATS_ENABLED_KEY = "step_stats_enabled"
DEFAULT_STEP_STATS_ENABLED = True

# worker 侧异步拷贝传输 stream 数（D115）：connector 自有配置键，整数缺省 1，
# 取 0 时按同步拷贝执行（不注入执行器），负数与非整数在解析期报错（配置错误
# 早失败）。缺省单条 stream 逐块拷贝，多条按块槽位取模分摊。
WORKER_COPY_STREAMS_KEY = "worker_copy_streams"
DEFAULT_WORKER_COPY_STREAMS = 1

# 三时刻采集开关键（D101 三时刻取点接线）：布尔，缺省 false。开启时调度角色
# 构造期装配 OverlapMetrics，三个取点（请求入口查询、出队首发回调、D61 终态
# 回调）开始记录；关闭时记录器不装配，取点调用直通零开销，无行为差异。重叠
# 执行开关本身（组模式 overlap/serial）承载在 bench 组配置，不进 connector
# 配置键（D102），本键只控采集旁路。
OVERLAP_METRICS_ENABLED_KEY = "overlap_metrics_enabled"
DEFAULT_OVERLAP_METRICS_ENABLED = False


def _worker_copy_streams(extra: dict[str, Any]) -> int:
    """从 connector extra_config 解析 worker_copy_streams（D115）。"""
    raw = extra.get(WORKER_COPY_STREAMS_KEY, DEFAULT_WORKER_COPY_STREAMS)
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise ValueError(f"{WORKER_COPY_STREAMS_KEY} 必须为整数，got {raw!r}")
    if raw < 0:
        raise ValueError(
            f"{WORKER_COPY_STREAMS_KEY} 不能为负（0 表示同步拷贝），got {raw}"
        )
    return raw


def _overlap_metrics_enabled(extra: dict[str, Any]) -> bool:
    """从 connector extra_config 解析三时刻采集开关（D101）：缺省 false。

    显式配置非布尔按配置错误早失败，避免字符串真值误开采集。
    """
    raw = extra.get(OVERLAP_METRICS_ENABLED_KEY, DEFAULT_OVERLAP_METRICS_ENABLED)
    if not isinstance(raw, bool):
        raise ConfigError(f"{OVERLAP_METRICS_ENABLED_KEY} must be a bool, got {raw!r}")
    return raw


# 回路口径七键（D97、10.2）：kv_connector_extra_config 解析，值类型按表转换，
# 缺省按 TransferConfig 默认值；非法组合由 validate_config 在装配期报错。
_CONTROL_CFG_KEYS: dict[str, type] = {
    "decode_gate_pct": float,
    "decode_recover_pct": float,
    "control_window_steps": int,
    "control_debounce_windows": int,
    "concurrency_step_frac": float,
    "concurrency_min_frac": float,
    "gear_report_heartbeat_ms": int,
}

# 运输引擎配置键（D60）：与回路口径七键分开解析，生产装配失败不牵连 stats
# 旁路；非法值在装配期报错，由装配方按依赖未就绪拒绝命中。RDMA 五键缺省
# 取标定值，标定产出前 None 表示未标定，生效值回落 rdma 模块常量。RDMA
# 设备与交换五键（D184、D185）从 extra 读取，取值校验在 validate_config。
# GDS 直连两键（D244、D245）经 config.direct_config_from_extra 解析。
_TRANSFER_CFG_KEYS: dict[str, type] = {
    "transfer_path": str,
    "inflight_blocks_cap": int,
    "rate_limit_mbps": int,
    "lookup_timeout_ms": int,
    "recv_buffer_mib": int,
    "pinned_fallback": bool,
    "rate_window_ms": int,
    "rdma_qp_count": int,
    "rdma_stripe_threshold_mib": int,
    "rdma_cq_poll_batch": int,
    "rdma_hbm_pool_mib": int,
    "rdma_ack_timeout_ms": int,
    "rdma_device": str,
    "rdma_port_num": int,
    "rdma_gid_index": int,
    "rdma_mtu_bytes": int,
    "rdma_exchange_addr": str,
    "direct_read_enabled": bool,
    "direct_hbm_pool_mib": int,
    "non_contiguous_hit_enabled": bool,
}

# 写块通路配置键（D143）：与回路口径、运输引擎键分开解析；非法值装配期报
# ConfigError，未配置存储地址或开关关闭时写块通路不装配。
_SAVE_CFG_KEYS: dict[str, type] = {
    "put_kv_enabled": bool,
    "kv_spec_block_bytes": int,
    "kv_spec_precision": str,
    "kv_spec_bytes_per_token": int,
    "kv_spec_alignment_pad": int,
    "put_kv_concurrency": int,
    "put_kv_timeout_ms": int,
}


def _monotonic_ms() -> int:
    """传输引擎与决策记录共用同一台机器的单调时钟毫秒，避免墙钟跳变。"""
    return time.monotonic_ns() // 1_000_000


def _hash_to_text(block_hash: object) -> str:
    """vLLM 的块哈希是 bytes，存储侧块 id 是字符串，默认取十六进制。

    长度按 32 字节哈希算正好 64 个字符，与数据帧的块 id 定长槽上限一致（D58）。
    """
    if isinstance(block_hash, (bytes, bytearray, memoryview)):
        return bytes(block_hash).hex()
    return str(block_hash)


def _namespaced_hash_to_id(
    identity: ModelIdentity,
) -> Callable[[object], str]:
    """按模型身份派生块 ID（D322）：SHA-256(身份 + 0x00 + 原始块哈希)。

    返回 64 个小写十六进制字符，与数据帧块 id 定长槽上限一致（D58）。
    """
    prefix = str(identity).encode("utf-8") + b"\x00"

    def convert(block_hash: object) -> str:
        if isinstance(block_hash, (bytes, bytearray, memoryview)):
            raw = bytes(block_hash)
        else:
            raw = str(block_hash).encode("utf-8")
        return hashlib.sha256(prefix + raw).hexdigest()

    return convert


def _step_stats_enabled(extra: dict[str, Any]) -> bool:
    """从 connector extra_config 解析 stats 装配开关（10.1）：缺省 true。"""
    return bool(extra.get(STEP_STATS_ENABLED_KEY, DEFAULT_STEP_STATS_ENABLED))


def _build_control_config(extra: dict[str, Any]) -> TransferConfig:
    """从 extra_config 解析回路口径七键（D97），缺省按 TransferConfig 默认值。

    配置非法在装配期报错（配置错误早失败）：引擎加载期即暴露写错的口径键，
    不留到运行期窗口判定才失败。
    """
    values = {
        key: convert(extra[key])
        for key, convert in _CONTROL_CFG_KEYS.items()
        if key in extra
    }
    cfg = TransferConfig(**values)
    validate_config(cfg)
    return cfg


def _derive_recv_buffer_mib(extra: dict[str, Any], kv_cache_config: Any) -> int | None:
    """按引擎 KV 池容量推导接收中转区缺省容量（P14）。

    中转区槽数必须覆盖单请求可能的最深前缀：层间流水要等一层在全部块上收齐
    才放行，接收槽少一个块就有一批块进不了接收区，层等待到期后整请求 abort
    （P14 冒烟：缺省 64MiB 对 7MiB 块只有 9 槽，前缀超过 9 块的请求 layer 0
    等到期限）。单请求前缀块数上界就是引擎 KV 池块数，按 num_blocks × 块字节
    折算 MiB 即所需容量；推导不出（无缓存布局、无块字节）时返回 None，保持
    TransferConfig 既有缺省。
    """
    block_bytes = _transfer_block_bytes(extra, kv_cache_config)
    num_blocks = int(getattr(kv_cache_config, "num_blocks", 0) or 0)
    if block_bytes <= 0 or num_blocks <= 0:
        return None
    total_bytes = block_bytes * num_blocks
    mib = -(-total_bytes // (1024 * 1024))
    # 不把缺省压到旧缺省以下：小块模型（池容量小于 64MiB）仍保留旧容量。
    return mib if mib > 64 else 64


def _build_transfer_config(
    extra: dict[str, Any], kv_cache_config: Any = None
) -> TransferConfig:
    """从 extra_config 解析运输引擎六键、回路口径七键与直连两键（D60、D97、
    D244、D245）。

    运输引擎与回路口径共用 TransferConfig，但解析分开：运输键非法只让运输
    装配失败，不影响 stats 旁路的既有装配口径。recv_buffer_mib 未显式配置时
    按引擎 KV 池容量推导（P14），显式配置以显式值为准。直连两键经
    direct_config_from_extra 解析（D244、D245），非法值装配期报 ConfigError。
    """
    values: dict[str, Any] = {
        key: convert(extra[key])
        for key, convert in _CONTROL_CFG_KEYS.items()
        if key in extra
    }
    for key, convert in _TRANSFER_CFG_KEYS.items():
        if key in DIRECT_CFG_KEYS or key not in extra:
            continue
        raw = extra[key]
        if convert is bool:
            if not isinstance(raw, bool):
                raise ConfigError(f"{key} must be a bool, got {raw!r}")
            values[key] = raw
        else:
            values[key] = convert(raw)
    values.update(direct_config_from_extra(extra))
    # 存储安全四项（D283）：token 与 TLS 文件路径随传输配置携带，供直连与
    # RDMA 回执通道共用。
    values.update(storage_security_from_extra(extra))
    # 模型身份（D322）：必填，缺失或非法在装配期抛 ConfigError。
    values["model_identity"] = model_identity_from_extra(extra)
    # 非连续命中开关（D268）：env 优先于 extra_config，缺省 true。
    values["non_contiguous_hit_enabled"] = non_contiguous_hit_from_extra(extra)
    if "recv_buffer_mib" not in extra:
        derived_mib = _derive_recv_buffer_mib(extra, kv_cache_config)
        if derived_mib is not None:
            values["recv_buffer_mib"] = derived_mib
    cfg = TransferConfig(**values)
    validate_config(cfg)
    return cfg


def _assemble_direct_channel(
    extra: dict[str, Any],
    cfg: TransferConfig,
    storage_addr: str,
    block_bytes: int,
    num_blocks: int,
    scope: BlockKeyScope | None = None,
) -> Any | None:
    """装配直连读通道与段 pin 回执客户端（D245、D246、D247、D251）。

    装配顺序按取回组件装配期口径：开关与定档判定（D244、D243）、性能判据
    （D251，T1 产物路径取 extra_config 的 direct_t1_table_path 键，未配置或
    装载失败按缺行跳过口径处理并记原因）、读通道与显存中转池构造（D245、
    D247）、段 pin 回执客户端对接存储节点（D246）。任一步失败返回 None，取
    回落既有 pinned 通路并记原因；通道的设备内拷贝回调由生产装配另行接线，
    完成先走调度账本。直连装配失败不牵连运输引擎装配。
    """
    try:
        if not cfg.direct_read_enabled:
            return None
        mode = detect_mode()
        if mode not in (MODE_GDS, MODE_COMPAT):
            logger.info(
                "kvferry direct channel unassembled reason=mode_%s "
                "result=fallback_pinned",
                mode,
            )
            return None
        gate_rows = load_gate_rows(extra.get("direct_t1_table_path"))
        if gate_rows is not None and not performance_gate(gate_rows, block_bytes):
            logger.warning(
                "kvferry direct channel unassembled reason=performance_gate "
                "block_bytes=%d result=fallback_pinned",
                block_bytes,
            )
            return None
        assembled = assemble_direct_reader(cfg, block_bytes, num_blocks, mode=mode)
        if assembled is None:
            return None
        reader, pool = assembled
        from .rdma import StagingReceiptClient

        receipt = StagingReceiptClient.with_addr(storage_addr, cfg=cfg, scope=scope)
        return DirectChannel(mode=mode, reader=reader, pool=pool, receipt=receipt)
    except Exception as exc:
        logger.warning(
            "kvferry direct channel unassembled reason=%s result=fallback_pinned",
            exc,
        )
        return None


def _assembly_transfer_config(vllm_config: Any) -> Any:
    """运行时模式判定用的连接项配置（D312）。

    MultiConnector 的子项只拿到自身配置（vLLM 复制父配置后替换
    kv_transfer_config），同装的 Nixl 角色留在父配置里。装配期能取到同进程当前
    vllm_config 时按父配置判定，否则用自身配置：看不到父项时 PD 形态会退成
    单池档。
    """
    own = getattr(vllm_config, "kv_transfer_config", None)
    if str(getattr(own, "kv_connector", "") or "") != "KVFerryConnector":
        return own
    try:
        from vllm.config import get_current_vllm_config_or_none
    except ImportError:  # pragma: no cover - 旧版 vLLM 无该入口
        return own
    current = get_current_vllm_config_or_none()
    parent = getattr(current, "kv_transfer_config", None)
    if str(getattr(parent, "kv_connector", "") or "") == "MultiConnector":
        return parent
    return own


def _cache_block_bytes(kv_cache_config: Any) -> int:
    """从 vLLM 缓存布局读一个完整块的字节数。

    口径与 AssemblyHub._resolve_regions 一致：层主导布局每条记录按层数累加
    block_stride，打包布局一条记录就是整块；多条记录按序累加。
    """
    tensors = getattr(kv_cache_config, "kv_cache_tensors", None)
    num_blocks = int(getattr(kv_cache_config, "num_blocks", 0) or 0)
    if not tensors or num_blocks <= 0:
        return 0
    total = 0
    for record in tensors:
        block_stride = int(record.block_stride)
        blocks_span = num_blocks * block_stride
        num_layers = len(record.layers)
        if int(record.layer_stride) >= blocks_span:
            total += num_layers * block_stride
        else:
            total += block_stride
    return total


def _transfer_block_bytes(extra: dict[str, Any], kv_cache_config: Any) -> int:
    configured = extra.get("block_bytes")
    if configured is not None:
        return int(configured)
    return _cache_block_bytes(kv_cache_config)


def _transfer_addr(extra: dict[str, Any], storage_addr: str) -> str | None:
    """数据面地址：显式 transfer_addr 优先，否则取存储 gRPC 端口的下一个端口。

    存储节点默认 gRPC 监听 :9100、数据通道监听 :9101（D60），生产部署保持相邻
    端口；换端口时由 extra_config 显式给 transfer_addr。
    """
    configured = extra.get("transfer_addr")
    if configured:
        return str(configured)
    host, sep, port = storage_addr.rpartition(":")
    if not sep or not port:
        return None
    try:
        value = int(port)
    except ValueError:
        return None
    if not 0 < value < 65535:
        return None
    return f"{host}:{value + 1}"


@dataclass(frozen=True)
class _SaveConfig:
    """写块通路装配参数（D143）：口径四项、上传并发与超时。"""

    spec: KVSpec
    concurrency: int
    timeout_ms: int


def _build_save_config(
    extra: dict[str, Any], block_size: int, kv_cache_config: Any
) -> _SaveConfig | None:
    """从 extra_config 解析写块通路七键（D143），开关关闭时返回 None。

    非法值在装配期报 ConfigError（配置错误早失败），与回路口径七键同一
    处理方式；口径四项缺省按 D143：block_bytes 从引擎缓存布局推导，
    bytes_per_token 按调度块大小换算，precision 取 fp16，对齐修正取 0。
    """
    enabled = extra.get("put_kv_enabled", True)
    if not isinstance(enabled, bool):
        raise ConfigError(f"put_kv_enabled must be a bool, got {enabled!r}")
    if not enabled:
        return None
    configured_bytes = extra.get("kv_spec_block_bytes")
    if configured_bytes is not None:
        # 显式配置非法值装配期报错（配置错误早失败）。
        block_bytes = int(configured_bytes)
        if block_bytes <= 0:
            raise ConfigError(
                f"kv_spec_block_bytes must be positive, got {block_bytes}"
            )
    else:
        block_bytes = _cache_block_bytes(kv_cache_config)
        if block_bytes <= 0:
            # 缓存布局推导不出块字节（配置缺席）：写块通路不装配，与未配置
            # 存储地址同口径（依赖未就绪不装配），不在构造期硬报错。
            return None
    precision = str(extra.get("kv_spec_precision", "fp16"))
    bytes_per_token = extra.get("kv_spec_bytes_per_token")
    if bytes_per_token is None:
        bytes_per_token = block_bytes // block_size
    bytes_per_token = int(bytes_per_token)
    if bytes_per_token <= 0:
        raise ConfigError(
            f"kv_spec_bytes_per_token must be positive, got {bytes_per_token}"
        )
    alignment_pad = int(extra.get("kv_spec_alignment_pad", 0))
    if alignment_pad < 0:
        raise ConfigError(
            f"kv_spec_alignment_pad must be non-negative, got {alignment_pad}"
        )
    concurrency = int(extra.get("put_kv_concurrency", 2))
    if concurrency <= 0:
        raise ConfigError(f"put_kv_concurrency must be positive, got {concurrency}")
    timeout_ms = int(extra.get("put_kv_timeout_ms", 5000))
    if timeout_ms <= 0:
        raise ConfigError(f"put_kv_timeout_ms must be positive, got {timeout_ms}")
    return _SaveConfig(
        spec=KVSpec(
            block_bytes=block_bytes,
            kv_precision=precision,
            bytes_per_token=bytes_per_token,
            alignment_pad=alignment_pad,
        ),
        concurrency=concurrency,
        timeout_ms=timeout_ms,
    )


class LookupProtocol(Protocol):
    """批量查询的最小接口，便于测试注入，不绑定 gRPC 实现。"""

    def lookup(self, block_hashes: Sequence[str]) -> list[LookupResult]: ...


class _MissLookup:
    """未配置 storage 地址时的降级实现：一律未命中，不取回、不发起传输。

    calls 记录每次查询的块哈希，供测试断言 connector 确实被调用。
    """

    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def lookup(self, block_hashes: Sequence[str]) -> list[LookupResult]:
        hashes = list(block_hashes)
        self.calls.append(hashes)
        return [LookupResult(block_hash=h, found=False) for h in hashes]


class _DataPathRefetch:
    """跨机段块数据面回源（D303）：GetBlock 经本地 storage 按哈希寻址，本地
    miss 时存储节点自动转远端环取回并落读缓存（D50/D51）；PutBlock 把回源
    字节写回本机段层，登记与帧面校验复用既有通路（D200 CRC 不绕过）。回源
    失败的块记 warn 留给登记失败口径拒绝，不抛错不重试。"""

    def __init__(
        self,
        client: Any,
        spec: Any,
        node_id: str,
        block_bytes: int,
        timeout_ms: int = 5000,
    ) -> None:
        self._client = client
        self._spec = spec
        self._node_id = node_id
        self._block_bytes = int(block_bytes)
        self._timeout_ms = int(timeout_ms)

    def refetch_all(self, block_hashes: Sequence[str]) -> bool:
        """回源一组块到本机段层：任一块成功即返回 True，最终登记面由调用
        方重新查询决定；全部失败返回 False，调用方按既有失败口径拒绝。"""
        fetched = False
        for block_hash in block_hashes:
            # GetBlock 随请求携带节点同源 spec（D44）：节点按请求口径等值
            # 校验，空 spec 一律拒绝，转远端通路走不到。
            data = self._client.get_block(
                block_hash, self._timeout_ms, spec=self._spec
            )
            if data is None or len(data) != self._block_bytes:
                logger.warning(
                    "kvferry transfer datapath refetch block_id=%s bytes=%d "
                    "want=%d result=fetch_failed",
                    block_hash,
                    0 if data is None else len(data),
                    self._block_bytes,
                )
                continue
            if not self._client.put_block(
                self._node_id, block_hash, data, self._spec, self._timeout_ms
            ):
                logger.warning(
                    "kvferry transfer datapath refetch block_id=%s bytes=%d "
                    "result=put_failed",
                    block_hash,
                    len(data),
                )
                continue
            fetched = True
            logger.info(
                "kvferry transfer datapath refetch block_id=%s bytes=%d "
                "result=ok",
                block_hash,
                len(data),
            )
        return fetched


@dataclass(frozen=True)
class BlockMapping:
    """一个外部命中块与 vLLM 分配块槽位的对应关系。"""

    block_hash: str
    vllm_block_id: int
    block_seq: int


class BindingPhase(StrEnum):
    """一次命中登记的生命周期。

    PENDING：已返回命中数，等 update_state_after_alloc 确认块槽位；
    TRANSFERRING：映射已建立、传输已登记进调度器；
    DONE：请求级终态（全完成或撤读），含 D61 事件或 worker 回流结论；
    FAILED：装配前置失败（映射校验不符或登记异常），无传输或传输未发起。
    """

    PENDING = "pending"
    TRANSFERRING = "transferring"
    DONE = "done"
    FAILED = "failed"


@dataclass(frozen=True)
class BindingSegment:
    """绑定上的段裁决（D263、D264）：transfer 按字段名读取。

    start_block 为前缀内绝对块号，action 取 retrieve 或 recompute；期限为
    绝对单调毫秒，bitmap_version 与绑定位图同源（R151）。
    """

    start_block: int
    block_count: int
    action: str = "retrieve"
    deadline_ms: int = 0
    bitmap_version: int = 0
    layer: str = ""


@dataclass
class Binding:
    """一次命中登记（scheduler 侧状态，留在 connector 实例内）。

    block_hashes 是完整请求块序的哈希文本；外部命中块从 start_block 起连续
    matched_blocks 个。external_tokens 是幂等返回值，重复查询直接回放。
    """

    request_id: str
    block_hashes: tuple[str, ...]
    block_size: int
    start_block: int
    matched_blocks: int
    source_node: str
    deadline_ms: int
    num_computed_tokens: int
    external_tokens: int
    # 期限锚点（D214）：决策查询发起时刻的自钟读数（毫秒）。传输登记推迟到
    # update_state_after_alloc，登记时以锚点取出相对预算再重锚到登记时刻，
    # 决策与登记之间的调度等待不进取回预算。
    deadline_anchor_ms: int = 0
    # 决策输出的逐块期限（D68）；空时统一用 deadline_ms（D56 同请求各块同值）。
    block_deadlines: tuple[int, ...] = ()
    # 决策输出的逐块来源节点（D68）；空串回退统一来源节点，跨节点拆条以此分组（D56）。
    block_nodes: tuple[str, ...] = ()
    # 决策输出的逐块逐分片来源节点（D312）：与 block_hashes 对齐，每项按布局
    # 分片集顺序给出该逻辑块各分片所在存储节点。分片可落不同节点，传输按
    # 此逐分片下发；空项回退 block_nodes 与统一来源节点。
    block_shard_nodes: tuple[tuple[str, ...], ...] = ()

    phase: BindingPhase = BindingPhase.PENDING
    mappings: list[BlockMapping] = field(default_factory=list)
    done_event: RequestDoneEvent | None = None
    # 非连续命中位图与版本（D262、D263）：位图覆盖 start_block 到前缀末尾，
    # bitmap_version 与 bitmap.version 同源；直构登记未带位图时按连续前缀
    # 回退（_resident_blocks_of）。
    bitmap: HitBitmap = field(
        default_factory=lambda: HitBitmap(words=b"", n_blocks=0, version=0)
    )
    bitmap_version: int = 0
    # 段裁决（D264）：transfer 只登记 retrieve 段；开关关闭时为空，回连续前缀。
    segments: tuple[object, ...] = ()


def _resident_blocks_of(binding: Binding) -> tuple[int, ...]:
    """绑定的驻留块绝对块号（升序）；无位图时按连续前缀回退。"""
    bitmap = getattr(binding, "bitmap", None)
    if isinstance(bitmap, HitBitmap) and bitmap.n_blocks > 0:
        return tuple(
            block
            for block in resident_block_numbers(bitmap)
            if block >= binding.start_block
        )
    return tuple(range(binding.start_block, binding.start_block + binding.matched_blocks))


def _limit_resident_tail(bitmap: HitBitmap, limit: int) -> HitBitmap:
    """只保留块号最低的 limit 个驻留块，其余位清零（留尾与截断同口径）。"""
    resident = resident_block_numbers(bitmap)
    if len(resident) <= max(0, limit):
        return bitmap
    words = bytearray(bitmap.words)
    for block in resident[max(0, limit) :]:
        words[block // 8] &= ~(1 << (block % 8)) & 0xFF
    return HitBitmap(words=bytes(words), n_blocks=bitmap.n_blocks, version=bitmap.version)


def _shift_bitmap(bitmap: HitBitmap, start_block: int) -> HitBitmap:
    """把 start_block 之前的位清零，版本与块数不变（本地前缀推进裁剪）。"""
    if start_block <= 0:
        return bitmap
    words = bytearray(bitmap.words)
    for block in range(min(start_block, bitmap.n_blocks)):
        words[block // 8] &= ~(1 << (block % 8)) & 0xFF
    return HitBitmap(words=bytes(words), n_blocks=bitmap.n_blocks, version=bitmap.version)


def _segment_dict(segment: ResidentSegment) -> dict[str, object]:
    return {
        "start_block": segment.start_block,
        "block_count": segment.block_count,
        "action": segment.action,
        "deadline_ms": segment.deadline_ms,
    }


def _prefix_view(
    bitmap: HitBitmap, start_block: int
) -> tuple[bytes, int, tuple[tuple[int, int], ...]]:
    """把绝对块号位图切成决策查询的前缀视图（D262、D264）。

    决策查询只收剩余前缀，位图与段范围按前缀内偏移（起点 0）发送：位图右移
    start_block 位并截到前缀块数，段起始块号同减。返回 (位图字节, 块数, 段范围)。
    """
    prefix_blocks = max(0, bitmap.n_blocks - max(0, start_block))
    words = bytearray((prefix_blocks + 7) // 8)
    for block in resident_block_numbers(bitmap):
        index = block - start_block
        if 0 <= index < prefix_blocks:
            words[index // 8] |= 1 << (index % 8)
    segments: list[tuple[int, int]] = []
    for segment in build_resident_segments(bitmap, start_block):
        segments.append(
            (segment.start_block - start_block, segment.block_count)
        )
    return bytes(words), prefix_blocks, tuple(segments)


def _clear_outside(bitmap: HitBitmap, keep: set[int]) -> HitBitmap:
    """清掉 keep 之外的驻留位，块数与版本不变（重算段退位）。"""
    words = bytearray(bitmap.words)
    for block in resident_block_numbers(bitmap):
        if block not in keep:
            words[block // 8] &= ~(1 << (block % 8)) & 0xFF
    return HitBitmap(words=bytes(words), n_blocks=bitmap.n_blocks, version=bitmap.version)


def _set_retrieve_segments(
    bitmap: HitBitmap, segments: tuple[BindingSegment, ...]
) -> HitBitmap:
    """决策 retrieve 段的块置位进位图（D303）：块被 sink 下沉远端后本机副本
    已驱逐，扫描位图不含跨机段块，置位后取回、映射与 external_tokens 按绑定
    驻留口径走。越界段块忽略；版本与块数不变（R151 与绑定同源）。"""
    words = bytearray(bitmap.words)
    for segment in segments:
        if segment.action != ACTION_RETRIEVE:
            continue
        for block in range(
            segment.start_block, segment.start_block + segment.block_count
        ):
            if 0 <= block < bitmap.n_blocks:
                words[block // 8] |= 1 << (block % 8)
    return HitBitmap(words=bytes(words), n_blocks=bitmap.n_blocks, version=bitmap.version)


def _resident_binding_segments(
    bitmap: HitBitmap, start_block: int, deadline_ms: int
) -> tuple[BindingSegment, ...]:
    """驻留段按 retrieve 登记，统一期限（无段决策时的回退口径）。"""
    return tuple(
        BindingSegment(
            start_block=segment.start_block,
            block_count=segment.block_count,
            action="retrieve",
            deadline_ms=deadline_ms,
            bitmap_version=bitmap.version,
        )
        for segment in build_resident_segments(bitmap, start_block)
    )


def _clip_binding_segments(
    segments: tuple[BindingSegment, ...], resident: set[int]
) -> tuple[BindingSegment, ...]:
    """把取回段裁到驻留块集合：留尾截断后段与 external_tokens 保持一致。

    resident 是位图驻留与决策 retrieve 段覆盖块的并集（D303），决策显式
    retrieve 段的块都在集合内，段原样保留，不被位图裁掉。
    """
    clipped: list[BindingSegment] = []
    for segment in segments:
        if segment.action != "retrieve":
            clipped.append(segment)
            continue
        kept = sum(
            1
            for block in range(
                segment.start_block, segment.start_block + segment.block_count
            )
            if block in resident
        )
        if kept <= 0:
            continue
        clipped.append(
            segment
            if kept == segment.block_count
            else replace(segment, block_count=kept)
        )
    return tuple(clipped)


@dataclass(frozen=True)
class LoadPlan:
    """一个请求的装配计划，scheduler 侧经 meta 下发给 worker。

    done 为 False 时 worker 从传输引擎接收缓冲逐块查状态装配；done 为 True
    时 scheduler 侧已知请求级终态（D61 已到或装配前置失败），worker 不再查
    缓冲，直接上报完成与失败。
    """

    request_id: str
    block_hashes: tuple[str, ...]
    vllm_block_ids: tuple[int, ...]
    block_seq_start: int
    block_size: int
    done: bool = False
    failed_hashes: tuple[str, ...] = ()
    # 层段数（D148 层数本地推导）：0 表示主干形态（层间流水关闭），正数时
    # 等待回调按层段等待（D112），每块参与全部层段。
    num_layers: int = 0
    # D68 逐块期限毫秒，与 block_hashes 对齐，供等待回调判层期限（D112）。
    block_deadlines: tuple[int, ...] = ()
    # D63 逐块槽字节偏移，与 block_hashes 对齐；-1 表示该块未收进共享中转区
    # （在途或失败），worker 据此判定块状态并从共享区取数据。空表示调度侧
    # 未走共享区形态（降级或单进程快照），worker 按既有接收视图路径装配。
    block_offsets: tuple[int, ...] = ()
    # 逐块逐分片槽偏移（D312）：与 block_hashes 对齐，每项按布局分片集顺序给出
    # 该逻辑块各分片在共享中转区的槽字节偏移。worker 取本实例分片那一个偏移，
    # 多分片布局下分片落不同槽；空表示单分片形态，按 block_offsets 取偏移。
    block_shard_offsets: tuple[tuple[int, ...], ...] = ()
    # 非连续命中位图（D262、D273）：绝对块号位图、块数与版本随计划下发，worker
    # 侧补丁据此按缺失段重写 prefill 输入。空位图表示该请求未走非连续命中，
    # worker 维持原生连续前缀路径。
    bitmap: bytes = b""
    bitmap_blocks: int = 0
    bitmap_version: int = 0
    # 块键三段（D312）：与 block_hashes 同序同长，块哈希段与 block_hashes 一致；
    # 布局与分片两段在一次请求内相同。空表示调度侧未推导出布局（离线装配），
    # worker 侧布局不符闸门跳过该计划，按既有装配路径挂载。
    block_keys: tuple[BlockKey, ...] = ()


@dataclass(frozen=True)
class SavePlan:
    """一个请求的保存计划（D141），scheduler 侧经 meta 下发给 worker。

    block_hashes 是请求满块的哈希文本，按块序排列；vllm_block_ids 与哈希
    同序同长，是请求终局时调度器给出的块槽位；两列按序一一对应，长度取
    两者中的较小值截断。worker 按计划逐块读整块字节上传（D141）。
    """

    request_id: str
    block_hashes: tuple[str, ...]
    vllm_block_ids: tuple[int, ...]
    # 块键三段（D312）：与 block_hashes 同序同长，写块请求按它展开 block_key；
    # 空表示调度侧未推导出布局（离线装配），worker 侧保存前的布局不符闸门
    # 跳过该计划。
    block_keys: tuple[BlockKey, ...] = ()


@dataclass
class _AsyncLoad:
    """一个请求的异步装配在飞状态（worker 侧）。

    submitted 记录已提交拷贝的块槽位，避免每 step 重复提交；remaining 是尚未
    回调的拷贝数；waiting 为真表示还有块没到终态、本 step 先等下一 step。
    """

    plan: LoadPlan
    submitted: set[int] = field(default_factory=set)
    remaining: int = 0
    failed: list[str] = field(default_factory=list)
    waiting: bool = True
    index: dict[int, str] = field(default_factory=dict)


@dataclass
class KVFerryConnectorMetadata(KVConnectorMetadata):
    """scheduler 到 worker 的 meta：本 step 的装配计划集合。

    结构对齐 simple_cpu_offload_connector 的做法：纯数据 dataclass，随
    SchedulerOutput 经 vLLM 的 pickle 通道跨进程传递。
    """

    loads: tuple[LoadPlan, ...] = ()
    # 写块通路的保存计划集合（D141）：与装配计划同一条 pickle 通道，下发
    # 即从调度器侧待下发表移除。
    saves: tuple[SavePlan, ...] = ()
    # D63 共享 pinned 中转区名：worker 进程据此 mmap 同一共享对象只读消费
    # 块数据。None 表示调度侧未建共享区（降级形态），worker 维持既有路径。
    shared_region: str | None = None


# KVFerryConnectorStats 的层号读数键（D135）：层号从 0 起计数，零值表示
# prefill 未推进（D110）。
LAYER_NO_STAT_KEY = "layer_no"


class KVFerryConnectorStats(KVConnectorStats):
    """decode 步时间与层号读数容器（10.1 引擎内接线与 decode 步时间挂点、
    D135 层号读数回流）。

    每步一个实例携带一步读数，引擎在调度器侧把 worker 与调度器两侧实例
    aggregate 出区间累计，reduce 出区间均值。decode 步时间两键：
    decode_step_time_seconds_sum 与 decode_step_count，单位秒，与反向子表
    基线行同口径（D94）。层号读数键 layer_no 由 worker 角色实例每步随
    get_kv_connector_stats 回流（D135），TP 聚合链先到的读数保留（主
    worker 值为准，D135）；层号是 gauge 读数，reset 不清。
    """

    def __init__(
        self,
        step_time_s: float | None = None,
        layer_no: int | None = None,
        assembly_receipts: tuple[tuple[str, str], ...] = (),
    ) -> None:
        # D64 装配回执：worker 拷进 HBM 的 (request_id, block_hash) 列表，
        # 随 stats 通道回流调度进程释放共享区槽；不进 data 字典，聚合链按
        # 实例属性拼接。
        self.assembly_receipts: tuple[tuple[str, str], ...] = tuple(assembly_receipts)
        data: dict[str, int | float] = {}
        if step_time_s is not None:
            data["decode_step_time_seconds_sum"] = float(step_time_s)
            data["decode_step_count"] = 1
        if layer_no is not None:
            data[LAYER_NO_STAT_KEY] = int(layer_no)
        super().__init__(data=data)

    def reset(self) -> None:
        # decode 步时间计数清零、键保留（区间累计口径）；层号读数是 gauge
        # 型读数，跨区间保留（D135）。
        data: dict[str, int | float] = {
            "decode_step_time_seconds_sum": 0.0,
            "decode_step_count": 0,
        }
        if LAYER_NO_STAT_KEY in self.data:
            data[LAYER_NO_STAT_KEY] = self.data[LAYER_NO_STAT_KEY]
        self.data = data

    def aggregate(self, other: KVConnectorStats) -> KVConnectorStats:
        merged = KVFerryConnectorStats.__new__(KVFerryConnectorStats)
        merged.data = {
            "decode_step_time_seconds_sum": self.data.get(
                "decode_step_time_seconds_sum", 0.0
            )
            + other.data.get("decode_step_time_seconds_sum", 0.0),
            "decode_step_count": self.data.get("decode_step_count", 0)
            + other.data.get("decode_step_count", 0),
        }
        # D135 层号读数主 worker 值为准：聚合链先到的读数保留，后到的
        # （TP 从 worker）不覆盖。
        if LAYER_NO_STAT_KEY in self.data:
            merged.data[LAYER_NO_STAT_KEY] = self.data[LAYER_NO_STAT_KEY]
        elif LAYER_NO_STAT_KEY in other.data:
            merged.data[LAYER_NO_STAT_KEY] = other.data[LAYER_NO_STAT_KEY]
        merged.assembly_receipts = self.assembly_receipts + tuple(
            getattr(other, "assembly_receipts", ()) or ()
        )
        return merged

    def reduce(self) -> dict[str, int | float]:
        count = self.data.get("decode_step_count", 0)
        total = self.data.get("decode_step_time_seconds_sum", 0.0)
        reduced: dict[str, int | float] = {
            "decode_step_time_seconds_avg": total / count if count else 0.0
        }
        # 层号读数是 gauge，随 reduce 透传供日志侧观察（D135）。
        if LAYER_NO_STAT_KEY in self.data:
            reduced[LAYER_NO_STAT_KEY] = self.data[LAYER_NO_STAT_KEY]
        return reduced

    def is_empty(self) -> bool:
        if self.data.get("decode_step_count", 0):
            return False
        return LAYER_NO_STAT_KEY not in self.data


# 等待出口类型（D112、D114）：装配齐（蕴含数据已写 HBM，D64 装配回执
# 语义）、等待集合内块失败（提前改判块置失败同口径，D100）、层期限到期。
# 撤读无独立出口：回调先判请求状态（D112）与循环内块失败态出口承接
# （撤读把全部非终态块置失败）。
WAIT_EXIT_ASSEMBLED = "assembled"
WAIT_EXIT_FAILED = "failed"
WAIT_EXIT_DEADLINE = "deadline"

# 等待轮询间隔：等待回调是 host 侧阻塞，按毫秒粒度轮询层事件快照与块状态。
LAYER_WAIT_POLL_S = 0.0005

# 期限出口收敛轮数（撤读时序闭合）：期限到期后先轮询固定轮数等待撤读置
# 失败态，再按期限出口返回。撤读由传输调度器 tick 驱动（生产 tick 粒度约
# 5ms），期限判定早于 tick 撤读至多一个 tick 粒度；轮数按轮询间隔折算取
# 20（20 × LAYER_WAIT_POLL_S = 10ms ≥ tick 粒度）覆盖相位差，超时仍按
# 期限出口返回，不挂死。
_DEADLINE_CONVERGE_POLLS = 20


@dataclass(frozen=True)
class LayerWaitRecord:
    """单层等待读数（D114）：指标名 layer_wait_ms，单位毫秒，按层序号逐条
    记录；等待时长为零的层不计（D114）。connector 侧只落记录与打点。
    """

    request_id: str
    layer_no: int
    wait_ms: int
    exit_type: str


class BlockStateView(Protocol):
    """等待回调的调度侧块状态视图（D112）：按 (request_id, block_id) 查块
    状态，返回 BlockState 值字符串（state.py），块未登记返回 None。

    等待集合内块进失败态（提前改判块置失败同口径，D100）时等待回调提前
    返回（D112），撤读兜底（R41）照常触发。生产装配包传输调度器的块表，
    demo 与测试注入替身。
    """

    def state(self, request_id: str, block_id: str) -> str | None: ...


class _SchedulerBlockStates:
    """传输调度器块表的等待侧视图（D112）：生产装配把调度器块表包成
    BlockStateView 接进装配中心，等待回调读块状态与档位块数读数。"""

    def __init__(self, scheduler: Scheduler) -> None:
        self._scheduler = scheduler

    def state(self, request_id: str, block_id: str) -> str | None:
        record = self._scheduler.block_table.get(request_id, block_id)
        return None if record is None else record.state.value

    def gear_blocks(self) -> int:
        return self._scheduler.gear()[0]


class FetchView(Protocol):
    """传输引擎接收侧视图：worker 按 request_id 与块哈希查状态与数据。

    state 取 pending、done、failed；data 只在 done 时返回块字节。可选
    tick()：worker 每 step 驱动一次，供传输引擎做期限判定与撤读（R41，
    上游只有每 step 轮询的请求级快照）。可选段粒度访问口（D149）：
    segment_received(block_hash, layer_no) 查段就绪、segment_data(
    block_hash, layer_no) 取段字节切片，两者齐备且计划层数大于 1 时等待
    侧按段提前写，缺席时退整块路径。
    """

    def block_bytes(self) -> int: ...

    def state(self, request_id: str, block_hash: str) -> str: ...

    def data(self, block_hash: str) -> memoryview | None: ...


class SharedRegionFetchView:
    """worker 侧共享 pinned 中转区只读视图（D63/R48）。

    账本由每步 meta 的装配计划喂入：block_offsets 记已收块的槽字节偏移，
    failed_hashes 记终态失败集合；state 按「偏移已登记」判 done。data 从
    附着视图按偏移切片返回只读块字节，拷进 HBM 后记装配回执，回执随 stats
    通道回流调度进程释放槽并推进块状态（D64）。

    段粒度访问口（D149）：段字节数按块字节与层数本地推导（D148），层数随
    计划喂入；偏移按块级数据面完成登记（段收齐才有偏移），段就绪查询等价
    块级 done 判定，段数据按块内相对偏移 × 段字节切段。
    """

    def __init__(
        self,
        region: AttachedPinnedRegion,
        block_bytes: int,
        offset_provider: Callable[[str], int | None] | None = None,
        segment_received_provider: Callable[[str, int], bool] | None = None,
        segment_data_provider: Callable[[str, int], memoryview | None] | None = None,
        shard_index: int = 0,
        shard_count: int = 1,
    ) -> None:
        self._region = region
        self._block_bytes = block_bytes
        # 本实例分片与布局分片数（D312）：worker 只搬自己那一份，槽偏移按
        # 自身分片取，回执按分片块 id 回流，调度侧据此释放该分片的槽。
        self._shard_index = shard_index
        self._shard_count = shard_count
        # 同进程引擎的实时槽偏移来源：单进程形态下块在 forward 等待期间到达，
        # 计划账本要等下一步 meta 才刷新，实时来源让等待侧当场看到已收块。
        self._offset_provider = offset_provider
        # 同进程段账本来源：单进程下 worker 与调度侧共享装配中心，段就绪可
        # 按层提前查；多进程 worker 侧无段账本，调用方不传，保持块级兜底。
        self._segment_received_provider = segment_received_provider
        self._segment_data_provider = segment_data_provider
        self._num_layers = 1
        self._offsets: dict[str, int] = {}
        self._failed: set[str] = set()
        self._receipts: list[tuple[str, str]] = []
        self._receipt_seen: set[tuple[str, str]] = set()

    def _block_id(self, block_hash: str) -> str:
        """逻辑块到本实例分片块 id；单分片布局就是块哈希。"""
        if self._shard_count == 1:
            return block_hash
        return f"{block_hash}#{self._shard_index}"

    def block_bytes(self) -> int:
        return self._block_bytes

    def update_plan(self, plan: LoadPlan) -> None:
        """喂入本步装配计划：登记已收块偏移、终态失败集合与层数（D148）。

        多分片布局按计划的逐分片偏移矩阵取本实例分片那一个偏移。
        """
        if plan.num_layers > 1:
            self._num_layers = plan.num_layers
        if plan.block_shard_offsets:
            for index, block_hash in enumerate(plan.block_hashes):
                if index >= len(plan.block_shard_offsets):
                    break
                offsets = plan.block_shard_offsets[index]
                if self._shard_index < len(offsets) and offsets[self._shard_index] >= 0:
                    self._offsets[self._block_id(block_hash)] = offsets[
                        self._shard_index
                    ]
        elif plan.block_offsets:
            for index, block_hash in enumerate(plan.block_hashes):
                offset = (
                    plan.block_offsets[index]
                    if index < len(plan.block_offsets)
                    else -1
                )
                if offset >= 0:
                    self._offsets[self._block_id(block_hash)] = offset
        self._failed.update(plan.failed_hashes)

    def _offset_of(self, block_hash: str) -> int | None:
        """块在共享区的槽偏移：实时来源优先，其次计划账本。"""
        block_id = self._block_id(block_hash)
        if self._offset_provider is not None:
            offset = self._offset_provider(block_id)
            if offset is not None:
                return offset
        return self._offsets.get(block_id)

    def state(self, request_id: str, block_hash: str) -> str:
        if block_hash in self._failed:
            return "failed"
        if self._offset_of(block_hash) is not None:
            return "done"
        return "pending"

    def data(self, block_hash: str) -> memoryview | None:
        offset = self._offset_of(block_hash)
        if offset is None:
            return None
        return self._region.view[offset : offset + self._block_bytes]

    def segment_received(self, block_hash: str, layer_no: int) -> bool:
        """段就绪查询（D149）：同进程段账本优先，块级 done 蕴含全部段就绪。"""
        if self._segment_received_provider is not None and (
            self._segment_received_provider(self._block_id(block_hash), layer_no)
        ):
            return True
        return self._offset_of(block_hash) is not None

    def segment_data(self, block_hash: str, layer_no: int) -> memoryview | None:
        """段数据切片（D149）：段账本槽视图优先，其次按块内相对偏移切段。"""
        if self._segment_data_provider is not None:
            data = self._segment_data_provider(self._block_id(block_hash), layer_no)
            if data is not None:
                return data
        offset = self._offset_of(block_hash)
        if offset is None:
            return None
        segment_bytes = self._block_bytes // self._num_layers
        lo = offset + layer_no * segment_bytes
        return self._region.view[lo : lo + segment_bytes]

    def note_assembled(self, request_id: str, block_hash: str) -> None:
        """拷进 HBM 后记装配回执（D64），随 stats 通道回流调度进程。

        回执按分片块 id 记：调度侧分片各自释放自己的槽，一个逻辑块的全部
        分片回执齐才算装配完成。
        """
        key = (request_id, self._block_id(block_hash))
        if key not in self._receipt_seen:
            self._receipt_seen.add(key)
            self._receipts.append(key)

    def take_receipts(self) -> tuple[tuple[str, str], ...]:
        receipts = tuple(self._receipts)
        self._receipts.clear()
        return receipts

    def tick(self) -> None:
        # 期限判定与撤读在调度进程的传输引擎内驱动，worker 侧无动作。
        pass

    def close(self) -> None:
        self._region.close()


class _Region:
    """一段 HBM 区域视图。tensor 形状 [num_blocks, span]，base 是本区域在
    块数据内的字节基偏移。"""

    __slots__ = ("tensor", "base")

    def __init__(self, tensor: torch.Tensor, base: int) -> None:
        self.tensor = tensor
        self.base = base


class StreamCopyExecutor:
    """worker 侧传输 stream 异步拷贝执行器（D115、R49）。

    拷贝提交在按块槽位取模选中的传输 stream 上执行，不占用计算 stream；
    每次提交记 CUDA event，poll 轮询 event 完成后回调装配中心（CPU 侧非阻
    塞感知完成，R48 槽位记账单点在取回组件的装配回调）。stream 与 event 对
    象经工厂注入，生产装配用 torch.cuda.Stream/Event，测试注入 fake 驱动
    回调时序，不依赖 CUDA 设备。
    """

    def __init__(
        self,
        regions_provider: Callable[[], list[Any]],
        n_streams: int,
        stream_factory: Callable[[], Any],
        event_factory: Callable[[], Any],
    ) -> None:
        self._regions_provider = regions_provider
        self._streams = [stream_factory() for _ in range(n_streams)]
        self._event_factory = event_factory
        self._inflight: list[tuple[Any, int, Callable[[int, bool], None]]] = []
        self._submitted = 0

    @property
    def n_streams(self) -> int:
        return len(self._streams)

    @property
    def pending(self) -> int:
        return len(self._inflight)

    def __call__(
        self,
        vllm_block_id: int,
        data: memoryview | bytes,
        on_done: Callable[[int, bool], None],
    ) -> Any:
        """把一块数据提交进传输 stream，返回在途句柄（无在途追踪需求时 None）。

        提交前同步校验区域布局与载荷长度，不符直接回调失败不占 stream；校验
        过的块按区域切片在选中 stream 上非阻塞拷贝，随后记 event 入在途表，
        完成感知统一由 poll 驱动。"""
        self.poll()
        regions = self._regions_provider()
        if not regions:
            on_done(vllm_block_id, False)
            return None
        payload = memoryview(data)
        span_total = max(region.base + region.tensor.shape[1] for region in regions)
        if len(payload) != span_total:
            on_done(vllm_block_id, False)
            return None
        stream = self._streams[self._submitted % len(self._streams)]
        self._submitted += 1
        with torch.cuda.stream(stream):
            for region in regions:
                segment = payload[region.base : region.base + region.tensor.shape[1]]
                src = torch.frombuffer(bytearray(segment), dtype=torch.int8)
                region.tensor[vllm_block_id].copy_(src, non_blocking=True)
        event = self._event_factory()
        event.record(stream)
        self._inflight.append((event, vllm_block_id, on_done))
        return event

    def poll(self) -> None:
        """轮询在途 event，已完成项回调装配中心（成功口径，R49）。

        event 查询异常按拷贝失败回调，不中断其余在途项。"""
        remaining: list[tuple[Any, int, Callable[[int, bool], None]]] = []
        for event, vllm_block_id, on_done in self._inflight:
            try:
                done = event.query()
            except Exception:
                done = True
                on_done(vllm_block_id, False)
                continue
            if done:
                on_done(vllm_block_id, True)
            else:
                remaining.append((event, vllm_block_id, on_done))
        self._inflight = remaining


def _cuda_streams_available() -> bool:
    """worker 进程 CUDA stream 可用性（D115 注入前置）：无 CUDA 设备时装配
    维持同步拷贝并告警，不在无 GPU 环境构造执行器。"""
    return bool(torch.cuda.is_available())


def _make_stream_executor(
    regions_provider: Callable[[], list[Any]], n_streams: int
) -> StreamCopyExecutor:
    """生产装配的执行器工厂（D115）：torch.cuda.Stream 与 Event 工厂注入
    执行器，测试经 monkeypatch 本函数或 StreamCopyExecutor 驱动 fake 时序。"""
    return StreamCopyExecutor(
        regions_provider,
        n_streams,
        stream_factory=torch.cuda.Stream,
        event_factory=torch.cuda.Event,
    )


class AssemblyHub:
    """进程内装配接线点（单例）。

    只承载同进程对象引用：worker 侧 connector 绑定 HBM 张量区域，传输引擎
    装配方绑定登记入口、接收侧视图与 lookup 实现。scheduler 侧 connector
    以「worker 与传输引擎两侧接线是否齐备」作为命中守卫。本类不做 IPC：
    不跨进程传对象；跨进程状态全部走 KVConnectorMetadata。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._regions: list[_Region] = []
        self._registrar: Callable[[Binding], None] | None = None
        self._fetch: FetchView | None = None
        self._lookup: LookupProtocol | None = None
        # D111 等待回调的调度侧读数接线：层事件聚合器、块状态视图与层号
        # 注入源经 bind_transfer 装配（demo 与测试装置），connector 构造时
        # 回落读取，调度器、聚合器与等待回调同实例贯通。
        self._layer_aggregator: LayerAggregator | None = None
        self._block_states: BlockStateView | None = None

        self._scheduler_connector: weakref.ref | None = None
        self._worker_connector: weakref.ref | None = None
        self._copy_executor: Callable[..., Any] | None = None
        self._shared_region_name: str | None = None
        self._transfer_scheduler: Scheduler | None = None

    # ------------------------------------------------------------- 绑定

    def bind_transfer(
        self,
        *,
        registrar: Callable[[Binding], None] | None = None,
        fetch: FetchView | None = None,
        lookup: LookupProtocol | None = None,
        layer_aggregator: LayerAggregator | None = None,
        block_states: BlockStateView | None = None,
    ) -> None:
        """传输引擎装配方接线（demo 与测试装置使用）。"""
        with self._lock:
            if registrar is not None:
                self._registrar = registrar
            if fetch is not None:
                self._fetch = fetch
            if lookup is not None:
                self._lookup = lookup
            if layer_aggregator is not None:
                self._layer_aggregator = layer_aggregator
            if block_states is not None:
                self._block_states = block_states

    def unbind_transfer(self) -> None:
        with self._lock:
            self._registrar = None
            self._fetch = None
            self._lookup = None
            self._layer_aggregator = None
            self._block_states = None

    def bind_worker(
        self, kv_caches: dict[str, torch.Tensor], kv_cache_config: Any
    ) -> None:
        """worker 侧 HBM 绑定：把 kv_caches 切成 [num_blocks, span] 区域视图。

        解析失败时保持未绑定状态，命中守卫继续拒绝命中。
        """
        regions = self._resolve_regions(kv_caches, kv_cache_config)
        with self._lock:
            self._regions = regions
        if not regions:
            logger.warning("kvferry assembly hub bind_worker resolved no regions")

    def unbind_worker(self) -> None:
        with self._lock:
            self._regions = []

    def reset(self) -> None:
        with self._lock:
            self._regions = []
            self._registrar = None
            self._fetch = None
            self._lookup = None
            self._layer_aggregator = None
            self._block_states = None

            self._scheduler_connector = None
            self._worker_connector = None
            self._copy_executor = None
            self._shared_region_name = None
            self._transfer_scheduler = None

    def note_scheduler_connector(self, connector: KVFerryConnector) -> None:
        with self._lock:
            self._scheduler_connector = weakref.ref(connector)

    def note_worker_connector(self, connector: KVFerryConnector) -> None:
        with self._lock:
            self._worker_connector = weakref.ref(connector)

    # ------------------------------------------------------------- 查询

    @property
    def worker_ready(self) -> bool:
        """worker 侧 HBM 是否已绑定本进程。

        多进程引擎下 scheduler 进程内的本实例永远缺这一侧，命中守卫据此
        拒绝命中；单进程引擎下 worker 初始化后即就绪。
        """
        with self._lock:
            return bool(self._regions)

    @property
    def transfer_ready(self) -> bool:
        with self._lock:
            return self._registrar is not None and self._fetch is not None

    @property
    def shared_ready(self) -> bool:
        """共享 pinned 中转区是否已就绪（跨进程装配前置，D63）。"""
        with self._lock:
            return self._shared_region_name is not None

    @property
    def shared_region_name(self) -> str | None:
        """共享 pinned 中转区名（D63）；未登记时为 None。"""
        with self._lock:
            return self._shared_region_name

    def note_shared_region(self, name: str) -> None:
        """登记共享 pinned 中转区名，供命中守卫判定装配前置就绪。"""
        with self._lock:
            self._shared_region_name = name

    def note_transfer_scheduler(self, scheduler: Scheduler) -> None:
        """登记传输调度器实例，档位回路延迟解析用（生产装配接线点）。

        调度器由传输装配方在命中登记时惰性创建，scheduler 角色构造期
        通常不存在：stats 装配先建回路，档位判定经 _DeferredGearScheduler
        在调度器登记后再解析真实实例。
        """
        with self._lock:
            self._transfer_scheduler = scheduler

    @property
    def transfer_scheduler(self) -> Scheduler | None:
        with self._lock:
            return self._transfer_scheduler

    def set_copy_executor(self, executor: Callable[..., Any] | None) -> None:
        """注入 worker 侧异步拷贝执行器（签名见 write_block_async）。

        执行器为 None 时装配走同步拷贝；注入后装配走传输 stream 异步拷贝，
        回调驱动装配完成（R49）。
        """
        with self._lock:
            self._copy_executor = executor

    @property
    def copy_executor(self) -> Callable[..., Any] | None:
        with self._lock:
            return self._copy_executor

    def poll_copy_executor(self) -> None:
        """驱动异步拷贝执行器的事件轮询（D115）：执行器未注入或无 poll 出口
        时为空操作，装配路径每 step 调用一次。"""
        executor = self._copy_executor
        poll = getattr(executor, "poll", None)
        if callable(poll):
            poll()

    @property
    def registrar(self) -> Callable[[Binding], None] | None:
        with self._lock:
            return self._registrar

    @property
    def fetch(self) -> FetchView | None:
        with self._lock:
            return self._fetch

    @property
    def lookup(self) -> LookupProtocol | None:
        with self._lock:
            return self._lookup

    @property
    def layer_aggregator(self) -> LayerAggregator | None:
        """层事件聚合器读数（D109）：等待回调经装配中心回落读取（D111）。"""
        with self._lock:
            return self._layer_aggregator

    @property
    def block_states(self) -> BlockStateView | None:
        """块状态视图读数（D112）：等待出口改判与失败判定读装配中心回落。"""
        with self._lock:
            return self._block_states

    @property
    def scheduler_connector(self) -> KVFerryConnector | None:
        ref = self._scheduler_connector
        return ref() if ref is not None else None

    @property
    def worker_connector(self) -> KVFerryConnector | None:
        ref = self._worker_connector
        return ref() if ref is not None else None

    @property
    def block_bytes(self) -> int | None:
        """一个 vLLM 块的全部 KV 字节数；未绑定时为 None。"""
        with self._lock:
            return self._block_span()

    # ------------------------------------------------------------- 装配

    def write_block(self, vllm_block_id: int, data: memoryview | bytes) -> bool:
        """把一个 vLLM 块的全部 KV 字节写进 HBM 块槽位。

        区域按层序或打包布局覆盖块数据的字节区间；长度不符拒绝写入。
        copy_to_hbm 装配回调与 worker 装配路径共用本方法（index_copy_ 的
        逐块等价实现）。
        """
        with self._lock:
            regions = list(self._regions)
        if not regions:
            return False
        payload = memoryview(data)
        span_total = max(region.base + region.tensor.shape[1] for region in regions)
        if len(payload) != span_total:
            logger.warning(
                "assembly write_block block_id=%d bytes=%d want=%d result=length_mismatch",
                vllm_block_id,
                len(payload),
                span_total,
            )
            return False
        for region in regions:
            segment = payload[region.base : region.base + region.tensor.shape[1]]
            src = torch.frombuffer(bytearray(segment), dtype=torch.int8)
            region.tensor[vllm_block_id].copy_(src)
        return True

    def write_block_async(
        self,
        vllm_block_id: int,
        data: memoryview | bytes,
        on_done: Callable[[int, bool], None],
    ) -> Any:
        """异步写入一个块，拷贝完成后回调 on_done(块槽位, 是否成功)。

        没有注入执行器时退回同步 write_block 并立即回调，行为与同步路径一致；
        注入执行器时由执行器在传输 stream 上拷贝并按 CUDA event 完成回调（R49）。
        """
        executor = self._copy_executor
        if executor is None:
            ok = self.write_block(vllm_block_id, data)
            on_done(vllm_block_id, ok)
            return None
        return executor(vllm_block_id, memoryview(data), on_done)

    def write_segment(
        self, vllm_block_id: int, offset: int, data: memoryview | bytes
    ) -> bool:
        """把一个层段字节按块内相对偏移写进 HBM 块槽位（D149）。

        段号 l 的块内相对偏移 = l × 段字节数（块字节整除层数，D148）；区域
        解析与长度校验口径与 write_block 同一解析链，越界或空段拒绝写入，
        段区间与各区域区间取交集逐区域落位。异步执行器版（R49 传输 stream
        提交）后续接入时复用本解析链，等待回调路径当前同步写。
        """
        with self._lock:
            regions = list(self._regions)
        if not regions:
            return False
        payload = memoryview(data)
        span_total = max(region.base + region.tensor.shape[1] for region in regions)
        if offset < 0 or not len(payload) or offset + len(payload) > span_total:
            logger.warning(
                "assembly write_segment block_id=%d offset=%d bytes=%d want=%d "
                "result=length_mismatch",
                vllm_block_id,
                offset,
                len(payload),
                span_total,
            )
            return False
        seg_end = offset + len(payload)
        for region in regions:
            lo = max(offset, region.base)
            hi = min(seg_end, region.base + region.tensor.shape[1])
            if lo >= hi:
                # 段区间与本区域无交集，跳过。
                continue
            src = torch.frombuffer(
                bytearray(payload[lo - offset : hi - offset]), dtype=torch.int8
            )
            region.tensor[vllm_block_id][lo - region.base : hi - region.base].copy_(src)
        return True

    def read_block(self, vllm_block_id: int) -> bytes | None:
        """读一个 vLLM 块的全部 KV 字节，布局与 write_block 同一解析链。

        层主导布局每层一个区域，整块字节按区域 base 偏移拼接；打包布局单
        区域整读。区域未绑定或槽位越界返回 None；拷贝在调用线程执行，写块
        通路上传池在上传线程调用本方法（R104），GPU 张量在拷贝时转主存。
        """
        with self._lock:
            regions = list(self._regions)
        if not regions:
            return None
        span_total = max(region.base + region.tensor.shape[1] for region in regions)
        num_blocks = regions[0].tensor.shape[0]
        if vllm_block_id < 0 or vllm_block_id >= num_blocks:
            return None
        payload = bytearray(span_total)
        for region in regions:
            segment = region.tensor[vllm_block_id]
            if segment.is_cuda:
                segment = segment.cpu()
            payload[region.base : region.base + region.tensor.shape[1]] = (
                segment.numpy().tobytes()
            )
        return bytes(payload)

    def _block_span(self) -> int | None:
        if not self._regions:
            return None
        return max(region.base + region.tensor.shape[1] for region in self._regions)

    @staticmethod
    def _resolve_regions(
        kv_caches: dict[str, torch.Tensor], kv_cache_config: Any
    ) -> list[_Region]:
        """按 kv_cache_tensors 的布局把 KV 张量切成块区域视图。

        解析逻辑与 simple_kv_offload worker 的做法一致：每层的块 b 起点在
        offset + l * layer_stride + b * block_stride。层主导布局每层一个
        区域；打包布局一个块的全部层页连续，整块一次写入。只支持单组
        模型（一条记录覆盖多层或多条单层记录按序拼接）。
        """
        if not kv_caches or kv_cache_config is None:
            return []
        num_blocks = int(getattr(kv_cache_config, "num_blocks", 0) or 0)
        tensors = getattr(kv_cache_config, "kv_cache_tensors", None)
        if num_blocks <= 0 or not tensors:
            return []
        regions: list[_Region] = []
        seen: set[tuple] = set()
        # 层主导布局的块内层段偏移：多条 record 按序拼接时（每层一条独立
        # record），record 内 layer_index 恒为 0，块内第 l 层的字节段在
        # l * block_bytes 处，偏移按 record 顺序跨条累计。
        layer_offset = 0
        for record in tensors:
            name = next((n for n in record.layers if n in kv_caches), None)
            if name is None:
                continue
            cache = kv_caches[name]
            block_bytes = int(record.block_stride)
            blocks_span = num_blocks * block_bytes
            num_layers = len(record.layers)
            layer_outermost = int(record.layer_stride) >= blocks_span
            raw = torch.empty(0, dtype=torch.int8, device=cache.device).set_(
                cache.untyped_storage()
            )
            start = int(record.offset)
            if layer_outermost:
                # 每层一个独立区域，层序对应块数据内的字节区间。
                for layer_index in range(num_layers):
                    layer_start = start + layer_index * int(record.layer_stride)
                    key = (str(raw.device), raw.data_ptr(), layer_start, blocks_span)
                    if key in seen:
                        continue
                    seen.add(key)
                    region = raw[layer_start : layer_start + blocks_span].view(
                        num_blocks, block_bytes
                    )
                    regions.append(
                        _Region(region, (layer_offset + layer_index) * block_bytes)
                    )
                layer_offset += num_layers
            else:
                # 打包布局：一个块的全部层页连续，整块一次写入。
                key = (str(raw.device), raw.data_ptr(), start, blocks_span)
                if key in seen:
                    continue
                seen.add(key)
                region = raw[start : start + blocks_span].view(num_blocks, block_bytes)
                regions.append(_Region(region, 0))
        return regions


# 进程内装配中心。跨进程不共享：每个进程一个实例，多进程引擎下 scheduler
# 进程内的实例缺 worker 一侧，命中守卫按未装配拒绝。
_ASSEMBLY_HUB = AssemblyHub()


def reset_assembly_hub() -> None:
    """清空进程内装配接线，测试隔离用。"""
    _ASSEMBLY_HUB.reset()


class _DeferredGearScheduler:
    """档位回路对调度器的延迟解析套件（生产装配降级口径）。

    ControlLoop 判定窗口均值时经 gear/set_gear_frac/full_cap 调整并发档位，
    而 调度器由传输装配方在命中登记时惰性创建，scheduler 角色构造期通常
    不存在。本类实现回路的最小调度器接口：经装配中心的登记点解析真实调度器，
    解析不到时按档位不变降级——窗口判定照常推进（threshold 日志与连击计数
    不缺），只不实际调档，stats 旁路绝不抛异常影响引擎调度循环。
    """

    def __init__(self, hub: AssemblyHub) -> None:
        self._hub = hub

    def gear(self) -> tuple[int, float]:
        scheduler = self._hub.transfer_scheduler
        if scheduler is None:
            return 0, 1.0
        return scheduler.gear()

    def set_gear_frac(self, target_frac: float) -> tuple[int, float]:
        scheduler = self._hub.transfer_scheduler
        if scheduler is None:
            # 档位不变口径：返回值与 gear() 同值，回路判定 frac_after 等于
            # frac_before，不打 change 日志也不触发档位上报回调。
            return 0, 1.0
        return scheduler.set_gear_frac(target_frac)

    def full_cap(self) -> int:
        scheduler = self._hub.transfer_scheduler
        return scheduler.full_cap() if scheduler is not None else 0

    def inflight_blocks(self) -> int:
        """在飞块数读数（D98、D212）：调度器未登记时按 0 处理。

        档位回路的基线融进判定只在在飞为零时融进窗口均值，读数缺失会把
        所有窗口都当成无负载，基线跟随负载的口径失效；本方法把调度器的
        在飞块数经延迟解析接到回路。
        """
        scheduler = self._hub.transfer_scheduler
        return scheduler.inflight_block_count() if scheduler is not None else 0


class SchedulerRegistrar:
    """把外部命中块登记进调度器，作为 connector 的登记回调。

    只登记命中块：未命中块不发起传输，由 vLLM 按 external_tokens 之后重算。
    块序沿用完整请求的块序，保证 D61 的前缀深度与上游截断点同一口径。
    """

    def __init__(self, scheduler: Scheduler, source_node: str | None = None) -> None:
        self._scheduler = scheduler
        self._source_node = source_node

    def __call__(self, binding: Binding) -> None:
        # 只登记驻留块（D263）：缺失段由本地重算，不发传输；位图缺省时按
        # 连续前缀回退，与既有占位路径同口径。
        resident = _resident_blocks_of(binding)
        deadlines = binding.block_deadlines
        nodes = binding.block_nodes
        source_node = self._source_node or binding.source_node
        if not nodes:
            # 未配置决策地址的占位路径：单来源节点一条指令（D56）。
            blocks = []
            for offset, seq in enumerate(resident):
                deadline = (
                    deadlines[offset]
                    if offset < len(deadlines)
                    else binding.deadline_ms
                )
                # 块序即前缀深度顺序，逐块期限随块下发（D56、D68）。
                blocks.append((binding.block_hashes[seq], seq, deadline))
            self._scheduler.enqueue(binding.request_id, blocks, source_node)
            self._scheduler.tick()
            return
        # 决策输出逐块带来源节点（D68）：按节点拆成多条指令，request_id 与各块
        # 期限取同值，组内块序保持前缀深度顺序（D56、D71、D68）。
        groups: dict[str, list] = {}
        for offset, seq in enumerate(resident):
            node = nodes[offset] or source_node
            deadline = (
                deadlines[offset] if offset < len(deadlines) else binding.deadline_ms
            )
            groups.setdefault(node, []).append(
                (binding.block_hashes[seq], seq, deadline)
            )
        for node, blocks in groups.items():
            self._scheduler.enqueue(binding.request_id, blocks, node)
        self._scheduler.tick()


class KVFerryConnector(KVConnectorBase_V1):
    """KVFerry 的 vLLM v1 适配器（meta 通道 + 命中装配）。

    构造签名必须接受 kv_cache_config 并传给 super().__init__，这是外部模块
    connector 的加载要求（factory.py 的 supports_kw 检查）。额外依赖全部以
    关键字参数注入，vLLM 只传前三个位置参数，不影响生产加载；demo 与测试
    装置经 AssemblyHub 接线，不需要在构造参数里传传输引擎。
    """

    @property
    def requires_kv_delivery(self) -> bool:
        # 仅消费远端块，不做保存；丢一次取回只是回退重算，不算必须送达。
        return False

    def may_load_async(self, request: Any) -> bool:
        # get_num_new_matched_tokens 命中时返回异步标记，让调度器先放行后续步骤。
        return True

    def __init__(
        self,
        vllm_config: Any,
        role: KVConnectorRole,
        kv_cache_config: Any = None,
        *,
        lookup: LookupProtocol | None = None,
        decision: DecisionClient | None = None,
        force_action: int | None = None,
        report: ReportClient | None = None,
        hooks: HookAggregator | None = None,
        queue_length_provider: Callable[[], int] | None = None,
        decide: Callable[[Any, int], int] | None = None,
        deadline_provider: Callable[[int], int] | None = None,
        registrar: Callable[[Binding], None] | None = None,
        fetch: FetchView | None = None,
        clock: Callable[[], int] | None = None,
        block_size: int | None = None,
        hash_to_id: Callable[[object], str] | None = None,
        stats: StepStatsHub | None = None,
        layer_aggregator: LayerAggregator | None = None,
        block_states: BlockStateView | None = None,
        layer_wait_poll: Callable[[], None] | None = None,
        put_client: GrpcPutBlockClient | None = None,
    ) -> None:
        super().__init__(vllm_config, role, kv_cache_config)

        self._hub = _ASSEMBLY_HUB
        # 写块通路七键（D143、D221）：KVFERRY_* 环境变量在装配期合并进
        # extra_config，同名键 env 优先；未设置的键保留 extra_config 原值。
        extra: dict[str, Any] = merge_save_env(
            getattr(self._kv_transfer_config, "kv_connector_extra_config", None) or {}
        )
        # 模型身份（D322）：必填，两个角色都在构造期解析，缺失或非法即失败。
        self._model_identity = model_identity_from_extra(extra)
        self._clock = clock or _monotonic_ms
        # stats 聚合点（10.1 引擎内接线与 decode 步时间挂点）：显式注入
        # 优先（demo 与测试注入口径）；未注入时调度进程侧按 extra_config 开关
        # （step_stats_enabled，缺省启用）在构造期生产装配，worker 角色实例
        # 不装配，get_kv_connector_stats 返回 None。
        self._stats_call_ms: int | None = None
        # 上一拍是否为纯 decode 步（D212）：步时间只取连续两个 decode 步的间隔，
        # prefill 步或混批步会拉长墙钟差，不能当作 decode 步时间喂档位回路。
        self._stats_call_decode = False
        if stats is not None:
            self._stats = stats
        elif role == KVConnectorRole.SCHEDULER and _step_stats_enabled(extra):
            self._stats = self._build_step_stats_hub(extra)
        else:
            self._stats = None
        # 三时刻记录器（D101）：采集开关开启且调度角色时构造，时钟与传输
        # 引擎同源（self._clock，R71 三点同源单调时钟可直接相减）；行 mode
        # 按重叠口径落（组模式开关承载在 bench 组配置不进 connector 配置键，
        # D102）。未开启保持 None，三处取点调用按 None 直通，无行为差异。
        if role == KVConnectorRole.SCHEDULER and _overlap_metrics_enabled(extra):
            self._overlap = OverlapMetrics(mode=MODE_OVERLAP, clock=self._clock)
        else:
            self._overlap = None
        self._hash_to_id = hash_to_id or _namespaced_hash_to_id(self._model_identity)
        self._deadline_ms = int(extra.get("deadline_ms", DEFAULT_DEADLINE_MS))
        self._source_node = str(extra.get("source_node", ""))
        # D113 层间流水降级开关，connector 自有配置键，缺省 true；关闭时指令
        # 不带层序号字段，按整请求交付。
        layered_prefill = extra.get("layered_prefill_enabled", True)
        if not isinstance(layered_prefill, bool):
            raise ConfigError(
                f"layered_prefill_enabled must be a bool, got {layered_prefill!r}"
            )
        self._layered_prefill = layered_prefill
        # 数据通道路径装配（D60）：装配期调用路径选择；rdma 路径按设备可用性
        # 判定，设备缺失抛 RdmaUnavailable，取回组件装配失败，不留到运行期。
        self._transfer_path = select_path(
            TransferConfig(transfer_path=str(extra.get("transfer_path", "tcp")))
        )
        self._block_size = self._resolve_block_size(block_size, extra, vllm_config)
        self._hash_block_size = self._resolve_hash_block_size()
        self._num_groups = self._resolve_num_groups()
        # D148 层数本地推导（D148 裁决）：配置键 kv_spec_num_layers 显式声明
        # 优先，未声明时按 kv_cache_tensors 的层名记录累计推导；推导不出或
        # 块字节与层数非整除时层间流水降级整块交付（D113，层数按 1 处理）。
        derived = self._derive_num_layers(extra)
        self._num_layers = derived if derived is not None else 1
        # 单块字节本地留存（D212 准入排队校验）：调度进程内的装配中心没有
        # worker 侧绑定，hub.block_bytes 在多进程形态恒为空；块字节按配置键
        # 或缓存布局在构造期推导，供准入折算队列排空时间。
        self._block_bytes = _transfer_block_bytes(extra, self._kv_cache_config)
        # 准入静态能力上限（P13）：取代价表 T1 tcp-loopback p25 带宽，与决策
        # 侧期限同一行（local 映射 tcp-loopback，D91）。表不可用时为 None，
        # 准入退回窗口实测；窗口也无样本时不判排空超期并在此显式告警，避免
        # 表库根漏配时准入悄悄按编造速率拒绝取回。
        self._fetch_capacity_bytes_per_ms = self._load_fetch_capacity()
        if self._fetch_capacity_bytes_per_ms is None:
            logger.error(
                "kvferry admission capacity root=%s result=unknown_overrun_disabled",
                os.environ.get("KVFERRY_CONNECTOR_COST_TABLE_ROOT", ""),
            )
        # 布局指纹与分片接线（D312）：块键 (layout_id, shard_id, block_hash) 的
        # 前两段在构造期推导一次，出网请求、装载与保存计划共用同一个 scope。
        # 调度侧不持分片取 (0, 0, 0)，worker 侧按引擎全局秩折算真实分片；
        # LayoutError 直接上抛，算不出指纹就拒绝启动，不猜、不回退裸哈希。
        self._runtime = self._resolve_runtime_layout(vllm_config, role)
        self._scope: BlockKeyScope | None = (
            None if self._runtime is None else self._runtime.scope
        )
        # 复制布局的保存归属（D312）：同分片的多个 rank 字节相同，只由组内
        # 首个 rank 落储；非 owner 仍回报完成，调度侧 delay_free 照常释放。
        self._save_owner = True if self._runtime is None else self._runtime.owns_save
        self._lookup = lookup or self._hub.lookup or self._build_lookup(extra)

        # force_action 旁路动作（D125）：强制对照组由 bench 装配层经
        # kv_connector_extra_config 的 force_action 键下发，vLLM 加载路径与显式
        # 参数两通道，显式参数优先；0（UNSPECIFIED）即不旁路，决策查询走真实
        # 仲裁。非法值由决策服务拒绝（D125），本侧原样透传。
        if force_action is None:
            configured = extra.get("force_action")
            force_action = (
                int(configured) if configured is not None else FORCE_ACTION_UNSPECIFIED
            )
        self._force_action = int(force_action)
        # 配置 decision_addr 时建决策客户端；未配置保持直查存储节点的既有行为。
        self._decision = (
            decision if decision is not None else self._build_decision(extra)
        )
        # 完成上报客户端（D85）：与决策查询同地址同监听（D73）。
        self._report = report if report is not None else self._build_report(extra)
        # 钩子聚合与打点（D88）：聚合随查询携带，聚合器作为打点器的 sink，
        # 开关按 extra_config 的 hook_report_enabled 解析（缺省 true）。
        self._hooks = hooks if hooks is not None else HookAggregator()
        self._hook_reporter = HookReporter(
            sink=self._hooks.feed, enabled=report_enabled(extra), clock=self._clock
        )
        # 期限等待项的队列长度（D67、D212）：显式注入优先；生产装配取本进程
        # 调度器的待发块数代理——connector 回调不携带引擎等待队列读数。
        self._queue_length = queue_length_provider or self._scheduler_queue_length
        self._decide = decide or self._default_decide
        # D111 等待回调的调度侧读数注入：层事件聚合器（LayerAggregator，
        # D109）与块状态视图（D112 改判与失败出口判定）经构造注入，生产
        # 装配接传输调度器，demo 与测试注入替身；未注入时等待回调无等待量
        # 直接返回。轮询间隔注入供测试推进时钟，缺省微秒级 sleep。
        # D111 等待回调的调度侧读数注入：构造参数缺省时回落装配中心接线
        # （vLLM 经模块路径构造 connector，无构造注入机会；demo 与测试装置
        # 经 bind_transfer 接线，调度器、聚合器与块状态视图同实例贯通）；
        # 未注入时等待回调无等待量直接返回。轮询推进注入供测试驱动时钟，
        # 缺省毫秒级 sleep。
        self._layer_aggregator = (
            layer_aggregator
            if layer_aggregator is not None
            else self._hub.layer_aggregator
        )
        self._block_states = (
            block_states if block_states is not None else self._hub.block_states
        )
        self._layer_wait_poll = layer_wait_poll
        # D114 每层等待读数（layer_wait_ms）：等待出口逐条落记录，零等待
        # 不计（D114），drain_layer_waits 供 bench 侧聚合消费。
        self._layer_waits: list[LayerWaitRecord] = []
        # 防静默失效缺口去重标志（D111）：gap warning 每实例至多一条。
        self._wait_gap_logged = False
        # 注册期层名表（D111）：register_kv_caches 按 kv_caches 键序登记，键序
        # 即层序，等待回调经它换算层号（D111），供等待接入复用。
        self._layer_names: tuple[str, ...] = ()
        self._deadline_provider = deadline_provider or (
            lambda now_ms: now_ms + self._deadline_ms
        )
        self._registrar = registrar
        self._fetch = fetch
        # 生产装载路径（vLLM 只传三个位置参数）在调度角色构造期装配运输引擎：
        # 构造参数显式注入与装配中心既有接线优先，缺存储地址或装配失败时保持
        # 未装配，由命中守卫按原语义拒绝（依赖未就绪拒绝拉起口径）。
        self._transfer_engine = self._assemble_transfer(extra, role, registrar, fetch)

        # 写块通路装配（D143）：口径七键解析，开关关闭或口径非法在此报错或
        # 降级。客户端与上传池只在 worker 角色装配（上传在 worker 进程执行，
        # R104）；未配置存储地址时两侧都保持未装配，request_finished 不接管
        # 块释放（D142），行为与未启用一致。
        self._save_cfg = _build_save_config(
            extra, self._block_size, self._kv_cache_config
        )
        save_storage_addr = str(extra.get("storage_addr", "") or "")
        self._save_ready = bool(self._save_cfg is not None and save_storage_addr)
        self._put_client: GrpcPutBlockClient | None = None
        self._uploader: SaveUploader | None = None
        if self._save_ready and role == KVConnectorRole.WORKER:
            # put 客户端注入口供测试替身使用；生产装配按 storage_addr 建通道。
            storage_cfg = storage_security_config_from_extra(extra)
            self._put_client = put_client or GrpcPutBlockClient(
                build_storage_channel(save_storage_addr, storage_cfg),
                timeout_ms=self._save_cfg.timeout_ms,
                metadata=storage_metadata(storage_cfg),
                # 写块请求的块键两段（D312），worker 侧填真实分片。
                scope=self._scope,
            )
            self._uploader = self._build_uploader(self._save_cfg)
        # 保存计划登记（D141）：scheduler 角色在 request_finished 登记，
        # build_connector_meta 下发即移除；_delay_freed 记已声明接管的请求，
        # 防重复调用二次接管（D142）。
        self._save_plans: dict[str, SavePlan] = {}
        self._delay_freed: set[str] = set()

        # scheduler 侧状态：一次命中登记的生命周期，全部留在本实例内。
        self._bindings: dict[str, Binding] = {}
        self._bindings_lock = threading.Lock()
        # 位图版本计数（D262）：成功扫描递增，失败扫描不推进。
        # 当前按缺省开启运行。
        self._bitmap_counter = BitmapVersionCounter()
        self._non_contiguous_hit_enabled = NonContiguousHitConfig.from_extra(
            extra
        ).enabled
        # 已回填的请求 id：每请求一次回填调用（计划条目，D85）。
        self._completion_reported: set[str] = set()
        # no_block 查询追踪：每请求首次查询升 warning，有界集合防内存泄漏。
        self._no_block_seen: OrderedDict[str, None] = OrderedDict()
        # 已给出不可取回结论的请求：chunked prefill 每步都会进查询口，同请求
        # 重复查询只会重复得到同一结论，登记后直接按重算放行。
        self._decision_settled: OrderedDict[str, None] = OrderedDict()
        # 准入预留账（D212、P15）：request_id → (预留块数, 刷新时刻, 块期限)。
        # 预留覆盖放行到完成、失败或撤读的整个生命周期，其他请求的准入核算
        # 按它扣减能力占用；传输登记只刷新块数与期限，不释放。块期限用于把
        # 预留块折算成速率份额（P15）。
        self._admission_reserved: OrderedDict[str, tuple[int, int, int]] = OrderedDict()
        # worker 侧状态：装配结果与上报集合。
        self._reported: set[str] = set()
        self._finished_recving: set[str] = set()
        self._failed_reqs: set[str] = set()
        self._failed_blocks: set[int] = set()
        # D61 撤读失败块已同步上报的请求（撤读时序闭合）：终态计划
        # _finalize 据此跳过同批槽位的重复收集，重复 invalid_block_ids
        # 会把重算请求再次截断。
        self._retract_sync_reported: set[str] = set()
        self._async: dict[str, _AsyncLoad] = {}
        # 等待侧已按段写齐的块（D149 段粒度提前写防双写）：键 (请求 id,
        # 块哈希)，请求级完成路径据此跳过整块重写，请求级终态落定时清理。
        self._segment_written_blocks: set[tuple[str, str]] = set()
        # worker 侧共享中转区接线（D63）：attached 视图与区名，首条带区名
        # 的 meta 触发映射，视图挂进接收视图位供装配路径消费。
        self._shared_region: str | None = None
        self._shared_view: SharedRegionFetchView | None = None

        if role == KVConnectorRole.SCHEDULER:
            self._hub.note_scheduler_connector(self)

        # R74 分段捕获声明：等待回调是 host 侧阻塞，进图会在捕获期挂起或
        # 重放时丢失，挂载组件在引擎配置声明分段捕获把等待点固定在段间。
        self._declare_piecewise_capture(vllm_config)

        logger.info(
            "kvferry upstream init role=%s block_size=%d hash_block_size=%s "
            "kv_groups=%s deadline_ms=%d source_node=%s transfer_path=%s "
            "model_identity=%s",
            role.name,
            self._block_size,
            self._hash_block_size,
            self._num_groups,
            self._deadline_ms,
            self._source_node or "none",
            self._transfer_path,
            self._model_identity,
        )

    # ---------------------------------------------------------- 配置解析

    def _resolve_runtime_layout(
        self, vllm_config: Any, role: KVConnectorRole
    ) -> RuntimeLayout | None:
        """构造期推导布局指纹、分片号与运行时模式（D312）。

        kv_cache_config 必须是引擎解析后的 KVCacheConfig：逐层规格、块粒度与
        哈希粒度都在其中，取不到即抛 LayoutError 拒绝启动，不猜指纹。非引擎
        对象（离线装配与测试替身）不含布局字段，无从推导，返回 None，出网请求
        按缺三段键拒绝。推导时机即此处——vLLM 把解析后的 KVCacheConfig 随构造
        函数交下，是两侧第一个拿到逐层规格的时刻。

        调度侧按整请求口径统计，分片取 (0, 0, 0)；worker 侧按引擎全局秩折算
        真实分片，两者布局指纹相同、分片不同。
        """
        if not isinstance(self._kv_cache_config, KVCacheConfig):
            logger.warning(
                "kvferry runtime layout unavailable reason=kv_cache_config_not_engine "
                "result=reject_requests"
            )
            return None
        rank = None
        if role != KVConnectorRole.SCHEDULER:
            parallel_config = getattr(vllm_config, "parallel_config", None)
            if parallel_config is None:
                raise LayoutError("布局指纹字段缺失：parallel_config")
            rank = worker_rank(parallel_config)
        runtime = describe_runtime(
            vllm_config,
            self._kv_cache_config,
            rank=rank,
            transfer_config=_assembly_transfer_config(vllm_config),
        )
        logger.info(
            "kvferry runtime layout mode=%s layout_id=%s shard=%s tp=%d pp=%d "
            "dcp=%d replicas=%d",
            runtime.mode,
            runtime.layout_id,
            runtime.shard_id,
            runtime.tp_size,
            runtime.pp_size,
            runtime.dcp_size,
            runtime.replicas,
        )
        return runtime

    def _keys_of(self, hashes: tuple[str, ...]) -> tuple[BlockKey, ...]:
        """按本实例 scope 展开同序块键（D312），条数与入参一致。

        布局未推导（离线装配）时返回空：调用点据空列判缺三段键，按拒绝处理，
        不回退裸块哈希。
        """
        if self._scope is None:
            return ()
        return self._scope.keys(hashes)

    @staticmethod
    def _resolve_block_size(
        block_size: int | None, extra: dict[str, Any], vllm_config: Any
    ) -> int:
        """块大小优先取注入值，其次 extra_config，最后 vLLM 的缓存配置。"""
        if block_size is not None:
            return block_size
        configured = extra.get("block_size")
        if configured is not None:
            return int(configured)
        cache_config = getattr(vllm_config, "cache_config", None)
        resolved = getattr(cache_config, "block_size", None)
        if isinstance(resolved, int) and resolved > 0:
            return resolved
        return DEFAULT_BLOCK_SIZE

    def _resolve_hash_block_size(self) -> int:
        """从 vLLM 配置读 hash_block_size（Request.block_hashes 的粒度）。

        engine 解析后的 kv_cache_config.hash_block_size 是权威值；测试注入
        未带该字段时回退调度块大小。换算口径：命中块数乘 hash_block_size。
        """
        resolved = getattr(self._kv_cache_config, "hash_block_size", None)
        if isinstance(resolved, int) and resolved > 0:
            return resolved
        return self._block_size

    def _resolve_num_groups(self) -> int | None:
        groups = getattr(self._kv_cache_config, "kv_cache_groups", None)
        if groups is None:
            # 测试注入的 kv_cache_config 不带组信息，按单组处理。
            return None
        return len(groups)

    @staticmethod
    def _resolve_num_layers(
        extra: dict[str, Any], layout_layers: int | None
    ) -> int | None:
        """层数本地推导（D148）：显式配置键优先，缓存布局推导兜底。

        kv_spec_num_layers 显式声明直接采用；未声明时用布局推导值。推导不出
        返回 None；层数与块字节非整除同样返回 None，调用方降级整块交付（D113）。
        """
        configured = extra.get("kv_spec_num_layers")
        if configured is not None:
            try:
                num_layers = int(configured)
            except (TypeError, ValueError):
                return None
            if num_layers <= 0:
                return None
            return num_layers
        return layout_layers

    def _derive_num_layers(self, extra: dict[str, Any]) -> int | None:
        """构造期层数推导（D148）：显式键优先、布局兜底、非整除降级。"""
        layout_layers = self._derive_num_layers_from_layout()
        num_layers = self._resolve_num_layers(extra, layout_layers)
        if num_layers is None:
            return None
        # 段寻址按块字节切层段（D146/D148）：整除判据必须用块字节，hash_block_size
        # 是命中粒度（令牌数），用它判定会在层数不整除令牌数时误降级整块交付。
        block_bytes = _transfer_block_bytes(extra, self._kv_cache_config)
        if block_bytes <= 0 or block_bytes % num_layers != 0:
            return None
        return num_layers

    def _derive_num_layers_from_layout(self) -> int | None:
        """按 kv_cache_tensors 布局推导层数（D148 兜底路径）。"""
        kv_cache_config = self._kv_cache_config
        tensors = getattr(kv_cache_config, "kv_cache_tensors", None)
        if not tensors:
            return None
        total = 0
        for record in tensors:
            layers = getattr(record, "layers", None)
            if not layers:
                return None
            total += len(layers)
        if total <= 0:
            return None
        return total

    def _declare_piecewise_capture(self, vllm_config: Any) -> None:
        """R74 分段捕获声明：挂载组件在引擎捕获配置声明分段捕获，把等待
        点固定在段间。

        构造晚于引擎配置解析：显式空 splitting_ops 的形态在解析期已被折叠
        （引擎对 PIECEWISE 折 NONE、FULL_AND_PIECEWISE 折 FULL 后保持空
        splitting_ops），只补 splitting_ops 不回改捕获模式时，FULL 整图下
        eager_break_during_capture 对 runtime mode 为 FULL 的段直接放行进
        图（捕获期挂起、重放时不执行等待而产出错误输出，11.1 等待接入
        节）。逐形态处理：

        - VLLM_COMPILE 且 FULL：补 attention 算子后回改
          FULL_AND_PIECEWISE（decode 段整图、prefill 段分段，等待点落在
          prefill 段间，11.1 混合模式口径）。
        - 非 VLLM_COMPILE 且 FULL：fx 分段结构不存在，回改 NONE（全 eager，
          等待点图外成立）。
        - NONE（无图）与 FULL_DECODE_ONLY（prefill 全 eager）：等待点均在
          图外，只补 splitting_ops 不回改捕获模式。
        - 其余未知形态无法保证等待点图外：warning 并降级关闭层间流水回
          主干 async（D113）。

        改动只落在本进程引擎配置对象上，不改引擎本体文件。
        """
        compilation = getattr(vllm_config, "compilation_config", None)
        if compilation is None or compilation.splitting_ops != []:
            return
        compilation.splitting_ops = list(compilation._attention_ops)
        capture_mode = getattr(compilation, "cudagraph_mode", None)
        compile_mode = getattr(compilation, "mode", None)
        if capture_mode == CUDAGraphMode.FULL:
            if compile_mode == CompilationMode.VLLM_COMPILE:
                compilation.cudagraph_mode = CUDAGraphMode.FULL_AND_PIECEWISE
            else:
                compilation.cudagraph_mode = CUDAGraphMode.NONE
            logger.info(
                "kvferry upstream piecewise capture declared "
                "cudagraph_mode=%s splitting_ops=%d",
                compilation.cudagraph_mode,
                len(compilation.splitting_ops),
            )
            return
        if capture_mode in (CUDAGraphMode.NONE, CUDAGraphMode.FULL_DECODE_ONLY):
            logger.info(
                "kvferry upstream piecewise capture declared "
                "cudagraph_mode=%s splitting_ops=%d",
                capture_mode,
                len(compilation.splitting_ops),
            )
            return
        logger.warning(
            "kvferry upstream piecewise capture unsupported "
            "cudagraph_mode=%s, layered prefill disabled (D113)",
            capture_mode,
        )
        self._layered_prefill = False

    def _build_lookup(self, extra: dict[str, Any]) -> LookupProtocol:
        """有 storage 地址时走 gRPC 批量查询，否则降级为全未命中。"""
        address = extra.get("storage_addr")
        if not address:
            logger.warning(
                "kvferry upstream storage_addr not configured, every lookup misses"
            )
            return _MissLookup()
        timeout_ms = int(extra.get("lookup_timeout_ms", 500))
        storage_cfg = storage_security_config_from_extra(extra)
        return GrpcLookupClient(
            build_storage_channel(str(address), storage_cfg),
            timeout_ms=timeout_ms,
            metadata=storage_metadata(storage_cfg),
            # 查询、回源与回写三条请求的块键两段（D312）。
            scope=self._scope,
        )

    def _build_datapath(self, extra: dict[str, Any]) -> Any:
        """跨机段块数据面回源客户端装配（D303）：GetBlock 经本地 storage 自动
        转远端环取回（D50/D51），PutBlock 回写本机段层，登记与帧面校验复用
        既有通路（D200 CRC 不绕过）。spec 与超时取保存通路同源口径（D143），
        node_id 与写侧同源（self._source_node）；lookup 客户端无数据面方法
        （测试桩）或保存口径不可得时返回 None，登记按既有失败口径拒绝。"""
        client = self._lookup
        if not (hasattr(client, "get_block") and hasattr(client, "put_block")):
            return None
        try:
            save_cfg = _build_save_config(
                extra, self._block_size, self._kv_cache_config
            )
        except ConfigError:
            return None
        spec = storage_pb2.KVSpec(
            block_bytes=save_cfg.spec.block_bytes,
            kv_precision=save_cfg.spec.kv_precision,
            bytes_per_token=save_cfg.spec.bytes_per_token,
            alignment_pad=save_cfg.spec.alignment_pad,
        )
        return _DataPathRefetch(
            client,
            spec,
            self._source_node,
            save_cfg.spec.block_bytes,
            timeout_ms=save_cfg.timeout_ms,
        )

    def _build_decision(self, extra: dict[str, Any]) -> DecisionClient | None:
        """配置 decision_addr 时建决策客户端；未配置返回 None。

        decision_rpc_timeout_ms 缺省 100（D69），键与地址同在 extra_config。
        replica_id 是本副本标识（D67、D117），键与 gear_reporter 的装配处同源
        （D99），档位读数按它取槽（D116）；未配置传空串按满额缺省口径，不
        新造缺省值。
        """
        address = extra.get("decision_addr")
        if not address:
            return None
        timeout_ms = int(
            extra.get("decision_rpc_timeout_ms", DEFAULT_DECISION_RPC_TIMEOUT_MS)
        )
        replica_id = str(extra.get("replica_id", ""))
        return GrpcDecisionClient(
            grpc.insecure_channel(str(address)),
            timeout_ms=timeout_ms,
            replica_id=replica_id,
            token=decision_token_from_extra(extra),
            # 决策查询与保留查询的块键两段（D312）。
            scope=self._scope,
        )

    @staticmethod
    def _build_report(extra: dict[str, Any]) -> ReportClient | None:
        """配置 decision_addr 时建完成上报客户端，与决策查询同监听（D73）。

        未配置决策地址时没有决策服务也就没有决策记录可回填（D93），返回
        None 不上报。
        """
        address = extra.get("decision_addr")
        if not address:
            return None
        timeout_ms = int(
            extra.get("decision_rpc_timeout_ms", DEFAULT_DECISION_RPC_TIMEOUT_MS)
        )
        return GrpcReportClient(
            grpc.insecure_channel(str(address)),
            timeout_ms=timeout_ms,
            token=decision_token_from_extra(extra),
        )

    def _build_step_stats_hub(self, extra: dict[str, Any]) -> StepStatsHub:
        """生产装配 StepStatsHub（10.1 引擎内接线、10.3 缺口表 stats 挂点）。

        vLLM 加载路径只传三个位置参数，stats 显式参数为 None：调度进程侧在
        构造期建基线、档位回路与引擎步时间读数三件套，经 get_kv_connector_stats
        每步转发。静态基线经表库读取，表库根未设置或表不可用时退纯自估模式
        （D92、R68），可观测旁路不挡引擎加载；回路口径七键按 extra_config
        解析（D97）；档位回路对调度器的依赖经装配中心延迟解析
        （_DeferredGearScheduler），调度器登记前窗口判定按档位不动降级。
        在飞块数经同一延迟解析接调度器读数（D212）：缺读数时基线把所有窗口
        当无负载，自估会跟随任意窗口漂移。
        """
        cfg = _build_control_config(extra)
        static_s = self._load_baseline_static_s()
        gear_scheduler = _DeferredGearScheduler(self._hub)
        loop = ControlLoop(
            gear_scheduler,
            StepTimeBaseline(static_s, cfg.decode_recover_pct),
            cfg,
            inflight_provider=gear_scheduler.inflight_blocks,
        )
        if static_s is None:
            # 0 行缺行或表不可用时静态初值缺席（D94/D98）：启动期显式告警，
            # 退纯自估不是静默降级，运维需能看到基线锚点缺失。
            logger.warning(
                "kvferry stats hub baseline unavailable root=%s version=%s "
                "result=self_estimate_only",
                os.environ.get("KVFERRY_CONNECTOR_COST_TABLE_ROOT", ""),
                os.environ.get("KVFERRY_CONNECTOR_COST_TABLE_VERSION", "unknown"),
            )
        logger.info(
            "kvferry stats hub assembled window_steps=%d debounce=%d baseline=%s "
            "result=ready",
            cfg.control_window_steps,
            cfg.control_debounce_windows,
            "static" if static_s is not None else "self_estimate",
        )
        return StepStatsHub(loop, self._step_interval_s)

    @staticmethod
    def _load_baseline_static_s() -> float | None:
        """读表库反向子表 0 行静态基线（D94）；表库根未配置退纯自估（D92）。

        KVFERRY_CONNECTOR_COST_TABLE_ROOT 未设置时 load_static_baseline 按表库必填报错
        （D36）：stats 聚合点是可观测旁路，按纯自估模式继续（R68），不挡
        引擎加载；表库根已设置但表不可用时 load_static_baseline 内部已退
        None 并记缺行日志。
        """
        try:
            return load_static_baseline()
        except RuntimeError:
            logger.warning(
                "kvferry stats hub baseline root_unconfigured result=self_estimate_only"
            )
            return None

    @staticmethod
    def _load_fetch_capacity() -> int | None:
        """读准入静态能力上限（P13）：T1 tcp-loopback p25 带宽，字节/毫秒。

        表库根未配置或表不可用时返回 None，准入退回运行时窗口与低端兜底；
        该接口只服务准入估算，不挡引擎加载。
        """
        return load_fetch_capacity_bytes_per_ms()

    def _step_interval_s(self) -> float | None:
        """引擎 decode 计时的 connector 侧读数：相邻两个纯 decode 步的时钟差。

        vLLM 调度循环每步恰好调用一次 get_kv_connector_stats（stats 汇总点，
        在 connector 状态更新之后），步间隔与引擎 step 推进同频同相；首步无
        前值返回 None，时钟未推进的非正间隔同样返回 None——0 不是实测读数，
        本步不喂窗不上报，引擎按空 stats 跳过聚合。

        步时间只取 decode 步（D212）：钩子聚合按每步上报的批构成记「本步是否
        纯 decode」，prefill 段量非零即该步含 prefill，墙钟差里混着 prefill 计算
        时间，喂进档位回路会把负载抬升误判成 decode 变慢。要求本拍与上一拍都
        是纯 decode（decode_batch 非 0 且 prefill_tokens 为 0），中间夹了任何
        非 decode 步就重开基准，不跨步累加。
        """
        now = self._clock()
        last = self._stats_call_ms
        decode_step = self._hooks.step_is_decode()
        was_decode = self._stats_call_decode
        self._stats_call_ms = now
        self._stats_call_decode = decode_step
        if last is None or not (decode_step and was_decode):
            return None
        interval_s = (now - last) / 1000.0
        return interval_s if interval_s > 0 else None

    def set_registrar(self, registrar: Callable[[Binding], None] | None) -> None:
        """构造后接入调度器，避免 connector 与 scheduler 的构造顺序成环。"""
        self._registrar = registrar

    def _note_fetch_start(self, request_id: str) -> None:
        """出队首发回调取点（R71 取回发起）：该请求首批块出队时刻。

        回调经传输引擎出队下发触点逐块触发，该请求首个取点落点为准，后续
        块不覆盖（D101，记录器首次落点为准）。记录器未装配时直通返回（生产
        装配经 _assemble_transfer 的 None 注入跳过回调）。"""
        if self._overlap is None:
            return
        self._overlap.record_fetch_start(request_id)

    def overlap_rows(self) -> tuple[dict[str, Any], ...]:
        """三时刻落盘行读数（D101 逐请求落盘）：未启用采集返回空元组。

        三时刻齐备的请求才落行（未放行请求不落行，metrics.rows 口径），供
        落盘通路与 bench 侧解析消费。
        """
        if self._overlap is None:
            return ()
        return tuple(self._overlap.rows())

    def _assemble_transfer(
        self,
        extra: dict[str, Any],
        role: KVConnectorRole,
        registrar: Callable[[Binding], None] | None,
        fetch: FetchView | None,
    ) -> TransferEngine | None:
        """调度角色构造期装配运输引擎（registrar + fetch 视图）。

        只在两个要素都未显式注入、装配中心也未被外部接线占用时装配，显式注入
        优先于生产装配。缺存储地址或装配失败时保持未装配并留日志；不在 worker
        角色装配调度侧对象（多进程引擎下调度进程的装配只在调度侧成立）。
        """
        if role != KVConnectorRole.SCHEDULER:
            return None
        if registrar is not None or fetch is not None:
            logger.info(
                "kvferry transfer assembly skipped reason=explicit_injection "
                "result=unassembled"
            )
            return None
        if self._hub.registrar is not None or self._hub.fetch is not None:
            logger.info(
                "kvferry transfer assembly skipped reason=hub_present "
                "result=unassembled"
            )
            return None
        storage_addr = extra.get("storage_addr")
        if not storage_addr:
            logger.warning(
                "kvferry transfer assembly skipped reason=storage_addr_missing "
                "result=unassembled"
            )
            return None
        transfer_addr = _transfer_addr(extra, str(storage_addr))
        if not transfer_addr:
            logger.warning(
                "kvferry transfer assembly skipped reason=transfer_addr_invalid "
                "storage_addr=%s result=unassembled",
                storage_addr,
            )
            return None
        try:
            cfg = _build_transfer_config(extra, self._kv_cache_config)
            block_bytes = _transfer_block_bytes(extra, self._kv_cache_config)
            # 直连读通道装配（D245、D247、D251）：任一步失败返回 None 落
            # pinned，不牵连运输引擎装配。
            direct_channel = _assemble_direct_channel(
                extra,
                cfg,
                str(storage_addr),
                block_bytes,
                int(getattr(self._kv_cache_config, "num_blocks", 0) or 0),
                scope=self._scope,
            )
            engine_cls: Any = TransferEngine
            engine_kwargs: dict[str, Any] = {}
            if cfg.transfer_path == "rdma":
                # RDMA 路径装配独立引擎并注入真实 pyverbs 通道（D185）：数据面
                # 换成 RDMA READ，调度与落点缓冲复用。import 与设备缺失转
                # RdmaUnavailable，装配失败上抛退出，不回退 TCP（D121）。
                from .rdma import RdmaTransferEngine
                from .rdma_pyverbs import PyverbsDevice

                try:
                    engine_kwargs["device"] = PyverbsDevice(
                        device_name=cfg.rdma_device,
                        port_num=cfg.rdma_port_num,
                        gid_index=cfg.rdma_gid_index,
                        mtu_bytes=cfg.rdma_mtu_bytes,
                        cq_depth=max(int(cfg.rdma_cq_poll_batch) * 8, 256),
                        auth_token=cfg.storage_token,
                    )
                except RdmaUnavailable:
                    raise
                except Exception as exc:
                    raise RdmaUnavailable(
                        f"rdma device assembly failed: {exc}"
                    ) from exc
                engine_cls = RdmaTransferEngine
            engine = engine_cls(
                storage_addr=str(storage_addr),
                transfer_addr=transfer_addr,
                lookup=self._lookup,
                cfg=cfg,
                block_bytes=block_bytes,
                num_layers=self._num_layers if self._layered_prefill else 1,
                clock=self._clock,
                on_abort=self.on_request_abort,
                on_request_done=self.on_request_done,
                on_fetch_start=(
                    self._note_fetch_start if self._overlap is not None else None
                ),
                tick_interval_s=0.005,
                direct=direct_channel,
                # 跨机段块数据面回源（D303）：登记期对本机无段的块经 GetBlock
                # 自动转远端取回并回写段层，帧面装配复用既有通路。
                datapath=self._build_datapath(extra),
                # 布局分片集（D312）：登记与出队按分片块展开，来源节点逐分片。
                scope=self._scope,
                **engine_kwargs,
            )
        except (RdmaUnavailable, RdmaError):
            # rdma 装配失败上抛退出：verbs 不可用与注册失败同一待遇，不回退
            # TCP（D121）。
            raise
        except Exception as exc:
            logger.warning(
                "kvferry transfer assembly failed storage_addr=%s reason=%s "
                "result=unassembled",
                storage_addr,
                type(exc).__name__,
            )
            return None
        if not engine.ready:
            # 块字节不可就绪或中转池构造失败时构造器不抛错，但引擎没有调度器
            # 与登记入口：此时不能接线，否则守卫只看非空会放行命中，登记期才
            # 抛未初始化错。保持装配中心未接线，守卫按原语义拒绝。
            logger.warning(
                "kvferry transfer assembly skipped reason=engine_not_ready "
                "storage_addr=%s result=unassembled",
                storage_addr,
            )
            engine.close()
            return None
        scheduler = engine.scheduler
        self._hub.bind_transfer(
            registrar=engine.register,
            fetch=engine,
            # D111 等待回调读数接线：层事件聚合器与块状态视图随生产装配
            # 接进装配中心，等待回调消费点经装配中心回落读取（构造期快照
            # 缺席不短路等待）。
            layer_aggregator=(
                None if scheduler is None else scheduler.layer_aggregator
            ),
            block_states=(
                None if scheduler is None else _SchedulerBlockStates(scheduler)
            ),
        )
        if scheduler is not None:
            # 档位回路延迟解析经装配中心读取真实调度器（D96/D97）。
            self._hub.note_transfer_scheduler(scheduler)
        region_name = engine.shared_region_name
        if region_name:
            # D63 共享中转区登记：命中守卫按 shared_ready 放行跨进程装配，
            # 区名随每步 meta 下发，worker 进程据此映射同一共享对象。
            self._hub.note_shared_region(region_name)
        return engine

    # ---------------------------------------------------------- scheduler 侧

    @staticmethod
    def _default_decide(request: Any, matched_blocks: int) -> int:
        """默认决策：命中多少块就取回多少块。当前未接入决策算术。"""
        return matched_blocks

    @staticmethod
    def _session_of(request: Any) -> str:
        return str(getattr(request, "session_id", "") or "")

    @staticmethod
    def _must_fetch_of(request: Any) -> bool:
        """must_fetch 策略解析（D126）：kv_transfer_params 的 kvferry_policy 键取 must_fetch。

        pin 与 release 不构成承诺（D126），键缺省与未知取值同样按非承诺处理；
        策略三值语义不变（2 架构），承诺标记只由 must_fetch 触发。
        """
        params = getattr(request, "kv_transfer_params", None)
        if not isinstance(params, dict):
            return False
        return params.get(POLICY_KEY) == POLICY_MUST_FETCH

    @staticmethod
    def _session_policy_of(request: Any) -> str:
        """会话策略解析（D295）：kv_transfer_params 的 kvferry_policy 键原值返回。

        键缺省与非法取值返回空串，随查询按无策略处理（D295）。
        """
        params = getattr(request, "kv_transfer_params", None)
        if not isinstance(params, dict):
            return ""
        return str(params.get(POLICY_KEY) or "")

    @staticmethod
    def _trace_id_of(request: Any, request_id: str) -> str:
        return str(getattr(request, "trace_id", "") or "") or request_id

    def _release_signal(self, request: Any, request_id: str) -> None:
        """release 解除信号查询（D296）：空前缀决策查询携带 release 策略，决策
        服务到达即解除该会话 pin 并随心跳下发撤除（D296、R25）。查询失败与超
        时静默放过，不重试不阻塞，解除由闲置清扫与节点侧 pin TTL 兜底（D256）。
        """
        if self._decision is None:
            return
        try:
            self._decision.query(
                prefix_hashes=[],
                queue_length=int(self._queue_length()),
                request_id=request_id,
                session=self._session_of(request),
                trace_id=self._trace_id_of(request, request_id),
                session_policy=POLICY_RELEASE,
            )
        except Exception as exc:
            logger.warning(
                "kvferry upstream release request_id=%s result=signal_failed reason=%s",
                request_id,
                str(exc),
            )

    def _lookup_plan(
        self,
        request: Any,
        request_id: str,
        hashes: tuple[str, ...],
        start_block: int,
        block_size: int,
        num_computed_tokens: int,
    ) -> (
        tuple[int, tuple[int, ...], tuple[str, ...], int, HitBitmap, tuple[object, ...]]
        | None
    ):
        """未配置决策地址的既有路径：直查存储节点，按位图登记驻留块（占位）。

        扫描越过缺失块直到前缀末尾（D262），位图覆盖 [start_block, 末尾)；
        查询失败、超时或异常产出全零位图且版本为 0，计数器不推进。
        """
        if self._force_action == 0 and self._transfer_unreachable():
            # 数据面不可达（与决策路径同口径）：不放行取回，按未命中整请求重算。
            get_ledger().record(
                "admission",
                request_id=request_id,
                result="reject",
                blocks=len(hashes),
                rate_source=self._admission_rate_source(),
                reason="transfer_unreachable",
            )
            logger.warning(
                "kvferry upstream decision request_id=%s blocks=%d "
                "prefix_depth=%d result=transfer_unreachable",
                request_id,
                len(hashes),
                start_block,
            )
            return None
        try:
            results = list(self._lookup.lookup(hashes))
        except Exception as exc:  # 查询失败按全未命中处理（D262）。
            self._log_bitmap_scan(
                request_id,
                len(hashes),
                all_miss_bitmap(len(hashes)),
                "failed",
                start_block=start_block,
                reason=str(exc),
            )
            return None
        if len(results) < len(hashes):
            # 结果短于前缀：缺的块按未命中处理，不截断位图覆盖。
            results.extend(
                LookupResult(block_hash="", found=False)
                for _ in range(len(hashes) - len(results))
            )
        bitmap = scan_hit_bitmap(results, start_block, self._bitmap_counter.next())

        num_tokens = getattr(request, "num_tokens", None)
        if isinstance(num_tokens, int) and num_tokens > 0:
            remaining = max(0, num_tokens - num_computed_tokens)
            # 外部命中留尾（D139）：与决策路径同口径，按 remaining-1 截断，
            # 尾块交本地 prefill；全量命中会把请求顶进 vLLM 调度的
            # num_new_tokens>0 断言。
            bitmap = _limit_resident_tail(
                bitmap, max(0, (remaining - 1) // block_size)
            )
        matched = len(
            tuple(
                block
                for block in resident_block_numbers(bitmap)
                if block >= start_block
            )
        )
        self._log_bitmap_scan(
            request_id,
            len(hashes),
            bitmap,
            "hit" if matched > 0 else "miss",
            start_block=start_block,
        )

        if matched <= 0:
            logger.info(
                "kvferry upstream lookup request_id=%s blocks=%d matched=0 "
                "external_tokens=0 prefix_depth=%d bitmap_version=%d result=miss",
                request_id,
                len(hashes),
                start_block,
                bitmap.version,
            )
            return None

        decided = int(self._decide(request, matched))
        decided = min(max(decided, 0), matched)
        if decided <= 0:
            logger.info(
                "kvferry upstream lookup request_id=%s blocks=%d matched=%d "
                "external_tokens=0 prefix_depth=%d bitmap_version=%d "
                "result=decision_zero",
                request_id,
                len(hashes),
                matched,
                start_block,
                bitmap.version,
            )
            return None
        if decided < matched:
            bitmap = _limit_resident_tail(bitmap, decided)

        deadline_ms = int(self._deadline_provider(self._clock()))
        return (
            decided,
            (),
            (),
            deadline_ms,
            bitmap,
            _resident_binding_segments(bitmap, start_block, deadline_ms),
            (),
        )

    @staticmethod
    def _log_bitmap_scan(
        request_id: str,
        blocks: int,
        bitmap: HitBitmap,
        result: str,
        *,
        start_block: int = 0,
        reason: str = "",
    ) -> None:
        """命中扫描收尾日志（D270）：块数、命中块数、缺失块数与位图版本。"""
        hit_blocks = len(resident_block_numbers(bitmap))
        logger.info(
            "kvferry upstream scan request_id=%s blocks=%d hit_blocks=%d "
            "miss_blocks=%d bitmap_version=%d start_block=%d result=%s%s",
            request_id,
            blocks,
            hit_blocks,
            max(0, blocks - hit_blocks),
            bitmap.version,
            start_block,
            result,
            f" reason={reason}" if reason else "",
        )

    def _decision_plan(
        self,
        request: Any,
        request_id: str,
        hashes: tuple[str, ...],
        start_block: int,
        block_size: int,
        num_computed_tokens: int,
        *,
        must_fetch: bool = False,
        session_policy: str = "",
    ) -> (
        tuple[int, tuple[int, ...], tuple[str, ...], int, HitBitmap, tuple[object, ...]]
        | None
    ):
        """决策查询路径：先扫描存储建位图，再让决策按段裁决（D262、D264）。

        lookup 可用时先对剩余前缀扫一遍，位图与驻留段随查询发出；决策返回的
        recompute 驻留段从位图清掉，retrieve 段保留。lookup 不可用或扫描失败
        时保持“响应后建位图”的回退，空位图不作为已扫描结果发送。
        must_fetch 是请求策略的承诺标记（D126），随查询携带进决策记录（D84）。
        session_policy 是会话策略（D295），pin 随查询携带进 pin 变更登记判定
        （D255），release 不走本路径、在查询入口短路发解除信号（D296）。
        force_action 是组级旁路动作（D125）：强制对照组随每次查询携带，决策
        跳过仲裁直接输出指定动作并标 bypass；0 即不旁路走真实仲裁（kvferry 组）。
        """
        prefix = hashes[start_block:]
        if not prefix:
            return None
        self._dump_lookup_hashes(request_id, prefix)

        scanned: HitBitmap | None = None
        if self._lookup is not None:
            try:
                results = list(self._lookup.lookup(hashes))
            except Exception as exc:  # 扫描失败退回响应后建位图。
                self._log_bitmap_scan(
                    request_id,
                    len(hashes),
                    all_miss_bitmap(len(hashes)),
                    "failed",
                    start_block=start_block,
                    reason=str(exc),
                )
            else:
                if len(results) < len(hashes):
                    results.extend(
                        LookupResult(block_hash="", found=False)
                        for _ in range(len(hashes) - len(results))
                    )
                scanned = scan_hit_bitmap(
                    results, start_block, self._bitmap_counter.next()
                )
                # 留尾截断前抓驻留块号（D303）：截断块是交本地 prefill 的故意
                # 不取语义（D139），截断后 miss 但不随 miss 段进决策查询。
                tail_cut_blocks: set[int] = set()
                num_tokens = getattr(request, "num_tokens", None)
                if isinstance(num_tokens, int) and num_tokens > 0:
                    remaining = max(0, num_tokens - num_computed_tokens)
                    tail_cut_blocks = set(resident_block_numbers(scanned))
                    scanned = _limit_resident_tail(
                        scanned, max(0, (remaining - 1) // block_size)
                    )
                if not any(
                    block >= start_block
                    for block in resident_block_numbers(scanned)
                ):
                    self._log_bitmap_scan(
                        request_id,
                        len(hashes),
                        scanned,
                        "miss",
                        start_block=start_block,
                    )
                    logger.info(
                        "kvferry upstream lookup request_id=%s blocks=%d "
                        "matched=0 external_tokens=0 prefix_depth=%d "
                        "bitmap_version=%d result=miss",
                        request_id,
                        len(hashes),
                        start_block,
                        scanned.version,
                    )
                    return None

        request_bitmap: bytes = b""
        request_blocks = 0
        request_segments: tuple[tuple[int, int], ...] = ()
        if scanned is not None:
            request_bitmap, request_blocks, request_segments = _prefix_view(
                scanned, start_block
            )
            # 位图 miss 块以单块段随查询发出（D303）：块被 sink 下沉远端后本机
            # 副本已驱逐，本机位图不含它们，决策按跨机候选裁决进段。留尾截断
            # 块排除（D139 故意不取），miss 段按块号升序追加在驻留段之后。
            resident_now = set(resident_block_numbers(scanned))
            miss_segments = tuple(
                (block - start_block, 1)
                for block in range(start_block, scanned.n_blocks)
                if block not in resident_now and block not in tail_cut_blocks
            )
            if miss_segments:
                request_segments = request_segments + miss_segments
        try:
            outcome = self._decision.query(
                prefix_hashes=prefix,
                queue_length=int(self._queue_length()),
                request_id=request_id,
                session=self._session_of(request),
                trace_id=self._trace_id_of(request, request_id),
                # 钩子聚合读数随查询携带（D88、D110、D136）：零值表示无数据（D88），
                # 层号零值表示 prefill 未推进（D110），步时间 p50 零值表示无样本（D136）。
                last_avg_step_ms=self._hooks.avg_step_ms(),
                last_step_p50_ms=self._hooks.p50_step_ms(),
                last_decode_batch=self._hooks.decode_batch(),
                last_prefill_tokens=self._hooks.prefill_tokens(),
                force_action=self._force_action,
                must_fetch=must_fetch,
                session_policy=session_policy,
                last_layer_no=self._hooks.last_layer_no(),
                # 在途取回的窗口聚合速率随查询携带（D88 快照随查询携带、D100 窗口
                # 实测口径）：零值表示无数据，决策侧保持现状口径。
                inflight_bytes_per_ms=self._inflight_bytes_per_ms(),
                # 命中位图与驻留段随查询发出（D262、D263、D264）：扫描可用时
                # 按前缀视图发送，不可用时保持空值，不伪造已扫描结果。
                hit_bitmap=request_bitmap,
                bitmap_blocks=request_blocks,
                bitmap_version=scanned.version if scanned is not None else 0,
                segments=request_segments,
            )
        except Exception as exc:  # 查询异常按全未命中处理（D262）。
            self._log_bitmap_scan(
                request_id,
                len(hashes),
                all_miss_bitmap(len(hashes)),
                "failed",
                start_block=start_block,
                reason=str(exc),
            )
            return None
        if outcome.action != ACTION_RETRIEVE:
            logger.info(
                "kvferry upstream lookup request_id=%s blocks=%d matched=0 "
                "external_tokens=0 prefix_depth=%d result=decision_%s reason=%s",
                request_id,
                len(hashes),
                start_block,
                outcome.action,
                outcome.reason or "none",
            )
            return None

        # 决策响应块列表可能带空洞（决策侧逐块查索引、遇缺失 continue）：
        # 按块哈希在前缀内的绝对块号定位，缺失位置保持 0（D262）。响应块
        # 哈希不在前缀内或与绝对块号不符时仍按 hash_mismatch 处理。
        position_of = {
            block_hash: index for index, block_hash in enumerate(prefix)
        }
        positions: list[int] = []
        deadline_of: dict[int, int] = {}
        node_of: dict[int, str] = {}
        shard_of: dict[int, dict[tuple[int, int, int], str]] = {}
        for block in outcome.blocks:
            position = position_of.get(block.block_hash)
            if position is None:
                logger.warning(
                    "kvferry upstream decision request_id=%s blocks=%d "
                    "prefix_depth=%d result=decision_hash_mismatch",
                    request_id,
                    len(outcome.blocks),
                    start_block,
                )
                return None
            absolute = start_block + position
            positions.append(absolute)
            deadline_of[absolute] = block.deadline_ms
            node_of[absolute] = block.node_id
            if block.shard_nodes:
                shard_of[absolute] = dict(block.shard_nodes)

        # 段动作换回绝对块号：请求按前缀内偏移发送，响应同口径返回（D264）。
        decision_segments = tuple(
            BindingSegment(
                start_block=segment.start_block + start_block,
                block_count=segment.block_count,
                action=segment.action,
                deadline_ms=segment.deadline_ms,
                bitmap_version=segment.bitmap_version,
                layer=segment.layer,
            )
            for segment in outcome.segments
        )
        uniform_ms = int(self._deadline_provider(self._clock()))
        if scanned is not None:
            bitmap = scanned
            if decision_segments:
                # 重算段是驻留但不取回：从位图清位，external_tokens 与映射不计。
                keep = {
                    block
                    for segment in decision_segments
                    if segment.action == ACTION_RETRIEVE
                    for block in range(
                        segment.start_block,
                        segment.start_block + segment.block_count,
                    )
                }
                bitmap = _clear_outside(bitmap, keep)
            elif positions:
                # 无段决策时决策的块列表仍是取回白名单：扫描结果与响应块取交集，
                # 缺失位置保持未命中（D262）。段期限随后统一。
                bitmap = _clear_outside(bitmap, set(positions))
        else:
            # 回退：按决策响应块或取回段重建位图，空位图不作为扫描结果；段是
            # 权威时只信段，避免块列表与段范围互相扩大驻留集。
            words = bytearray((len(hashes) + 7) // 8)
            if not decision_segments:
                for absolute in positions:
                    words[absolute // 8] |= 1 << (absolute % 8)
            for segment in decision_segments:
                if segment.action != ACTION_RETRIEVE:
                    continue
                for block in range(
                    segment.start_block, segment.start_block + segment.block_count
                ):
                    if 0 <= block < len(hashes):
                        words[block // 8] |= 1 << (block % 8)
            bitmap = HitBitmap(
                words=bytes(words),
                n_blocks=len(hashes),
                version=self._bitmap_counter.next(),
            )
            num_tokens = getattr(request, "num_tokens", None)
            if isinstance(num_tokens, int) and num_tokens > 0:
                remaining = max(0, num_tokens - num_computed_tokens)
                # 外部命中留尾：vLLM 调度要求本地至少有 1 个新 token 可算
                # （scheduler 的 num_new_tokens>0 断言），全量命中会把请求顶进
                # 零计算断言；驻留块按 remaining-1 截断，尾块交给本地 prefill。
                bitmap = _limit_resident_tail(
                    bitmap, max(0, (remaining - 1) // block_size)
                )
        # D303：决策显式 retrieve 段的块置位进绑定位图——块被 sink 下沉远端后
        # 本机副本已驱逐，扫描位图不含跨机段块，置位后取回、映射与
        # external_tokens 按绑定驻留口径走，准入块数、期限与节点组装随之覆盖
        # 跨机块；scan 日志仍按本机位图报 hit_blocks（口径不变）。回退分支位图
        # 从段重建、缺失只来自留尾截断（D139），不置位，留尾语义不动。
        binding_bitmap = bitmap
        if scanned is not None and decision_segments:
            binding_bitmap = _set_retrieve_segments(bitmap, decision_segments)
        resident_set = {
            block
            for block in resident_block_numbers(binding_bitmap)
            if block >= start_block
        }
        resident = tuple(sorted(resident_set))
        if not resident:
            logger.info(
                "kvferry upstream lookup request_id=%s blocks=%d matched=0 "
                "external_tokens=0 prefix_depth=%d bitmap_version=%d "
                "result=decision_zero",
                request_id,
                len(hashes),
                start_block,
                bitmap.version,
            )
            return None
        segment_deadline_of: dict[int, int] = {}
        for segment in decision_segments:
            if segment.action != ACTION_RETRIEVE:
                continue
            for block in range(
                segment.start_block, segment.start_block + segment.block_count
            ):
                segment_deadline_of[block] = segment.deadline_ms
        if decision_segments:
            deadlines = tuple(
                segment_deadline_of.get(block)
                or deadline_of.get(block)
                or uniform_ms
                for block in resident
            )
        else:
            deadlines = tuple(
                deadline_of.get(block) or uniform_ms for block in resident
            )
        nodes = tuple(node_of.get(block, self._source_node) for block in resident)
        shard_nodes = self._shard_nodes_matrix(resident, node_of, shard_of)
        count = len(resident)
        self._log_bitmap_scan(
            request_id, len(hashes), bitmap, "hit", start_block=start_block
        )
        if decision_segments:
            # 版本以绑定为准（R151）：响应回显的版本与本地位图取同一值。
            binding_segments: tuple[object, ...] = tuple(
                BindingSegment(
                    start_block=segment.start_block,
                    block_count=segment.block_count,
                    action=segment.action,
                    deadline_ms=segment.deadline_ms,
                    bitmap_version=bitmap.version,
                    layer=segment.layer,
                )
                for segment in decision_segments
            )
        else:
            # 没有段决策时，驻留段按 retrieve 加统一期限。
            binding_segments = _resident_binding_segments(
                bitmap, start_block, uniform_ms
            )
        # 留尾截断后取回段与驻留口径对齐，binding.segments 与 external_tokens
        # 同源；决策显式 retrieve 段的块在 resident 并集内（D303），段不被位
        # 图裁掉。
        binding_segments = _clip_binding_segments(binding_segments, resident_set)
        # 准入排队校验（D100 速率窗口、D215 队列口径）：决策按表行稳态带宽
        # 估的取回成本不含并发积压，批量请求同时放行时后到请求排在已有块流
        # 之后，期限到点仍收不齐。用调度器积压块数、其他请求的已放行未登记
        # 预留与本请求块字节折算排空时间，超过期限即改走重算，避免层间等待
        # 被超期取回拖住。强制动作与承诺取回不受此限（D125、D126）。
        if self._force_action == 0 and not must_fetch:
            if self._transfer_unreachable():
                get_ledger().record(
                    "admission",
                    request_id=request_id,
                    result="reject",
                    blocks=count,
                    rate_source=self._admission_rate_source(),
                    reason="transfer_unreachable",
                )
                logger.warning(
                    "kvferry upstream decision request_id=%s blocks=%d "
                    "prefix_depth=%d result=transfer_unreachable",
                    request_id,
                    count,
                    start_block,
                )
                return None
            overrun = self._admission_overrun(count, deadlines)
            if overrun is not None:
                queue_blocks, est_ms, remaining_ms, rate_bytes_per_ms = overrun
                get_ledger().record(
                    "admission",
                    request_id=request_id,
                    result="reject",
                    blocks=count,
                    queue_blocks=queue_blocks,
                    rate_bytes_per_ms=rate_bytes_per_ms,
                    est_ms=est_ms,
                    remaining_ms=remaining_ms,
                    rate_source=self._admission_rate_source(),
                    reason="queue_overrun",
                )
                logger.info(
                    "kvferry upstream decision request_id=%s blocks=%d "
                    "prefix_depth=%d queue_blocks=%d est_ms=%d remaining_ms=%d "
                    "rate_bytes_per_ms=%d result=queue_overrun",
                    request_id,
                    count,
                    start_block,
                    queue_blocks,
                    est_ms,
                    remaining_ms,
                    rate_bytes_per_ms,
                )
                return None
            # 放行分支同样落账：est_ms/remaining_ms 按拒绝分支同一口径，
            # 速率或块字节不可算时记空值，速率与队列块数仍照常写。
            (
                queue_blocks,
                est_ms,
                remaining_ms,
                rate_bytes_per_ms,
            ) = self._admission_reading(count, deadlines)
            get_ledger().record(
                "admission",
                request_id=request_id,
                result="admit",
                blocks=count,
                queue_blocks=queue_blocks,
                rate_bytes_per_ms=rate_bytes_per_ms,
                est_ms=est_ms,
                remaining_ms=remaining_ms,
                rate_source=self._admission_rate_source(),
                reason=None,
            )
        # 放行即预留：加上本请求块数，覆盖到请求完成、失败或撤读（D212）。
        # 传输登记只刷新块数与期限，不释放；否则预留只在 PENDING 的几毫秒内
        # 存在，后续请求的准入核算读不到任何在途请求（P15）。
        self._note_admission_grant(request_id, count, min(deadlines))
        return (
            count,
            deadlines,
            nodes,
            min(deadlines),
            binding_bitmap,
            binding_segments,
            shard_nodes,
        )

    def _admission_overrun(
        self, blocks: int, deadlines: tuple[int, ...]
    ) -> tuple[int, int, int, int] | None:
        """取回准入的排队排空校验：返回 (积压块数, 预估毫秒, 剩余毫秒,
        速率读数)。

        积压块数只作观测与账本口径，分子只按本请求 `blocks` 折算排空时间；
        其他请求的能力占用（含已放行到完成整个生命周期的预留请求）统一走
        `_admission_rate` 的分母预留需求，不再计这里的分母块数。同一批块
        若既压分母又进分子，估算会被放大两次（P15）。
        期限已过期时不看速率样本直接拒绝：拥塞期窗口常读零，放过过期取回只会
        把层等待拖到分钟级。排空时间乘安全系数后向上取整；期限缺失时不拦截。
        """
        if not deadlines:
            return None
        queue_blocks = int(self._queue_length())
        remaining_ms = min(deadlines) - self._clock()
        if remaining_ms <= 0:
            # 过期不看速率样本，日志侧速率读数记 0。
            return queue_blocks, 0, remaining_ms, 0
        rate = self._admission_rate()
        if rate <= 0:
            # 能力未知（表库与窗口都无样本）不判排空超期：用编造的速率拒绝
            # 取回会把正常路径误判成拥塞。
            return None
        block_bytes = self._admission_block_bytes()
        if block_bytes <= 0:
            return None
        scaled = blocks * block_bytes * _ADMISSION_SAFETY_NUM
        transfer_ms = -(-scaled // (rate * _ADMISSION_SAFETY_DEN))
        if transfer_ms <= remaining_ms:
            return None
        return queue_blocks, transfer_ms, remaining_ms, rate

    def _admission_reading(
        self, blocks: int, deadlines: tuple[int, ...]
    ) -> tuple[int, int | None, int | None, int]:
        """准入放行分支的观测读数：不参与放行判定，口径与
        _admission_overrun 一致。

        积压块数只作观测值写入返回元组与账本；分子只按本请求 `blocks`
        折算，其他请求的能力占用走 `_admission_rate` 的分母预留需求。
        返回 (积压块数, 预估毫秒, 剩余毫秒, 速率读数)；速率或块字节不可算时
        预估毫秒记 None，期限缺失时剩余毫秒记 None。
        """
        queue_blocks = int(self._queue_length())
        rate = self._admission_rate()
        if not deadlines:
            return queue_blocks, None, None, rate
        remaining_ms = min(deadlines) - self._clock()
        if remaining_ms <= 0:
            return queue_blocks, 0, remaining_ms, rate
        block_bytes = self._admission_block_bytes()
        if block_bytes <= 0 or rate <= 0:
            return queue_blocks, None, remaining_ms, rate
        scaled = blocks * block_bytes * _ADMISSION_SAFETY_NUM
        transfer_ms = -(-scaled // (rate * _ADMISSION_SAFETY_DEN))
        return queue_blocks, transfer_ms, remaining_ms, rate

    @staticmethod
    def _dump_lookup_hashes(request_id: str, prefix: tuple[str, ...]) -> None:
        """观测开关（实验用）：KVFERRY_CONNECTOR_HASH_DUMP_DIR 非空时把查询哈希逐行落盘。

        文件名 <request_id>.hashes，内容即决策查询的 prefix_hashes 全列表；写
        失败静默，不影响查询主链路。缺省关闭，正常轮次零开销。
        """
        dump_dir = os.environ.get("KVFERRY_CONNECTOR_HASH_DUMP_DIR")
        if not dump_dir or not prefix:
            return
        try:
            path = Path(dump_dir) / f"{request_id}.hashes"
            path.write_text("\n".join(prefix) + "\n", encoding="utf-8")
        except OSError:
            pass

    @staticmethod
    def _request_id(request: Any) -> str:
        request_id = getattr(request, "request_id", None)
        return str(request_id) if request_id is not None else ""

    def _hit_guard_reason(self) -> str | None:
        """返回拒绝命中的原因；None 表示装配链路就绪。

        registrar、装配回调与进程模式三者任一未就绪都不返回命中：返回
        命中却无法装配会让调度器在 WAITING_FOR_REMOTE_KVS 永久等待。
        多进程引擎的进程模式由 worker 绑定检查覆盖：worker 绑定发生在
        worker 进程，scheduler 进程内的 hub 缺这一侧。
        """
        if self._num_groups is not None and self._num_groups > 1:
            return "multi_group"
        if self._registrar is None and self._hub.registrar is None:
            return "registrar"
        if self._fetch is None and self._hub.fetch is None:
            return "fetch"
        if not (self._hub.worker_ready or self._hub.shared_ready):
            return "assembly"
        return None

    def _fetch_view(self) -> FetchView | None:
        """接收侧视图读数：显式注入优先，其次装配中心接线（D111 同口径）。"""
        return self._fetch if self._fetch is not None else self._hub.fetch

    def _inflight_bytes_per_ms(self) -> int:
        """在途取回的窗口聚合速率读数，字节/毫秒（D100 窗口实测口径）：经接收
        视图持有链读传输引擎的速率窗口出口（D88 快照随查询携带），传输引擎与
        决策查询同进程，窗口可直接读。速率窗口记录全部请求的聚合搬运速率，即
        「在途占用」分母口径，不做按请求拆分。视图无该出口（测试替身或降级
        形态）、调度器未就绪或窗口无数据返回 0，决策侧保持现状口径。

        读 0 的实际成因（P15 核实）：生产调度进程里装配中心 fetch 位挂的就是
        TransferEngine，出口链路完整（TransferEngine.inflight_bytes_per_ms →
        Scheduler.inflight_bytes_per_ms → RateWindow）；worker 侧把 `_fetch`
        换成 SharedRegionFetchView 只影响 worker 实例，调度侧读的是装配中心
        位。RateWindow 只在块首次收满时记样本（scheduler._handle_block_done），
        且要求窗口内至少两个样本、跨度非零；突发批次在前几秒没有任何块完成，
        准入口读到的必然是 None→0。因此 0 值表示「还没有完成样本」，不是速率
        出口缺失；跨进程回传窗口读数没有必要性（窗口在调度进程内）。
        """
        view = self._fetch_view()
        reader = getattr(view, "inflight_bytes_per_ms", None)
        if not callable(reader):
            # 单进程引擎里接收视图换成共享区视图后没有速率出口，传输引擎
            # 仍在同进程，窗口读数从引擎读，避免决策侧恒收 0。
            reader = getattr(
                getattr(self, "_transfer_engine", None), "inflight_bytes_per_ms", None
            )
        if not callable(reader):
            return 0
        return reader()

    def _admission_block_bytes(self) -> int:
        """准入折算用的单块字节：单分片字节乘布局分片数（D312）。

        准入按实际要搬运的分片字节计量：一个逻辑块的全部 shard 都要取回，
        只按单分片字节算会把传输时间低估成 1/分片数。
        """
        block_bytes = int(self._block_bytes or 0)
        if block_bytes <= 0:
            raw_bytes = self._hub.block_bytes
            block_bytes = int(raw_bytes) if raw_bytes else 0
        if block_bytes <= 0:
            return 0
        runtime = getattr(self, "_runtime", None)
        shard_count = runtime.shard_count if runtime is not None else 1
        return block_bytes * shard_count

    def _reserved_rate_demand(self) -> int:
        """已放行未完成请求按剩余期限折算的速率需求份额，字节/毫秒（P15）。

        预留从决策放行持续到请求完成、失败或撤读，传输登记只刷新块数与
        期限，不释放，因此在途请求同样计入。每个预留请求的块字节除以它的
        剩余期限，即该请求按期交付至少需要的速率；加总得到路径必须留出的
        能力。剩余期限按预留账的块期限算，已过期的按 1ms 计（需求顶上能力
        上限，由比例钳位兜住）。这部分只进 `_admission_rate` 的分母占用，
        不进 `_admission_overrun` 的排队分子，同一批块不会既压分母又进分子。
        """
        block_bytes = self._admission_block_bytes()
        if block_bytes <= 0:
            return 0
        now = self._clock()
        demand = 0
        for blocks, _, deadline_ms in self._admission_reserved.values():
            remaining_ms = deadline_ms - now
            if remaining_ms <= 0:
                remaining_ms = 1
            nbytes = int(blocks) * block_bytes
            demand += -(-nbytes // remaining_ms)
        return demand

    def _admission_rate(self) -> int:
        """准入排空估算的剩余能力，字节/毫秒（P13、P15）。

        口径：静态能力上限（T1 该路径 p25 带宽）减去占用比例，占用比例按决策
        侧同一上限钳到 0.9，剩余至少保留一成。占用由两项相加（P15）：
        1. 窗口实测聚合速率（已登记在飞请求的完成吞吐）；
        2. 已放行未完成请求按剩余期限折算的速率需求（`_reserved_rate_demand`）。
        两项覆盖不同口径（窗口是在飞请求的完成吞吐读数，预留账是按剩余
        期限折算的全部已放行未完成请求），相加不重复；A 轮突发起点窗口无
        完成样本，只看窗口会把路径当空载，准入按 0.9GiB/s 估，实际共享
        速率约 0.44GiB/s（P15 根因）。

        其他请求的能力占用全部在这里按速率份额扣减：`_admission_overrun`
        与 `_admission_reading` 的分子只算本请求块数，同一块只算一次。
        表不可用时退回窗口实测（有预留需求按同一比例扣减）；窗口也无样本
        时返回 0 表示能力未知，调用方不判排空超期。
        """
        capacity = self._fetch_capacity_bytes_per_ms
        window = int(self._inflight_bytes_per_ms())
        demand = self._reserved_rate_demand()
        if capacity and capacity > 0:
            occupancy = window + demand
            ratio = occupancy / capacity if occupancy > 0 else 0.0
            if ratio > _ADMISSION_OCCUPANCY_RATIO_CAP:
                ratio = _ADMISSION_OCCUPANCY_RATIO_CAP
            remaining = int(capacity * (1.0 - ratio))
            return remaining if remaining > 0 else 1
        if window > 0:
            if demand > 0:
                ratio = demand / window
                if ratio > _ADMISSION_OCCUPANCY_RATIO_CAP:
                    ratio = _ADMISSION_OCCUPANCY_RATIO_CAP
                remaining = int(window * (1.0 - ratio))
                return remaining if remaining > 0 else 1
            return window
        return 0

    def _admission_rate_source(self) -> str:
        """准入速率来源（P13、P15）：table_capacity 空载表值、table_remaining
        表值减窗口占用、table_reserved 表值减「窗口加预留需求」占用、window
        表不可用退回窗口、window_reserved 表不可用时窗口扣预留需求、unknown
        两级都缺（不判排空超期）。"""
        capacity = self._fetch_capacity_bytes_per_ms
        window = int(self._inflight_bytes_per_ms())
        demand = self._reserved_rate_demand()
        if capacity and capacity > 0:
            if demand > 0:
                return "table_reserved"
            return "table_remaining" if window > 0 else "table_capacity"
        if window > 0:
            return "window_reserved" if demand > 0 else "window"
        return "unknown"

    def _transfer_unreachable(self) -> bool:
        """数据面可达性（准入门禁）：不可达时本请求改走整请求重算。

        取回失败若发生在放行之后，引擎只按块截断已计的外部 token，前缀可能
        带着缺口出结果；通道不可达在放行前就能判定，在这里拦下让请求从零
        重算。传输未装配或组件不支持探测时按可达处理。
        """
        probe = getattr(self._fetch_view(), "probe", None)
        if probe is None:
            return False
        return not probe()

    def _scheduler_queue_length(self) -> int:
        """期限等待项的队列长度代理（D212）：调度器积压块数。

        引擎等待队列长度在 connector 回调里不可读（D67 语义的来源在取回
        组件）；生产装配取调度器「已登记未出队」的待发块数加「已出队未装配」
        的在飞块数。满额档下瓶颈是已在飞的整批块，单连接一次只送一批，只数
        待发会漏掉占着传输队列的前一批（2026-12-04 第八跑实测：待发接近零、
        39 块在飞，期限只剩 2.4 秒，取回零块完成）。调度器未登记（传输未
        装配或命中守卫拒绝命中）返回 0，期限退回只含传输项。
        """
        scheduler = self._hub.transfer_scheduler
        if scheduler is None:
            return 0
        return scheduler.pending_block_count() + scheduler.inflight_block_count()

    def _reserved_blocks(self) -> int:
        """已放行未完成请求占用的预留块数（D212、P15）。

        这部分块随请求进度进入调度器队列前 `_scheduler_queue_length` 读
        不到；它们的资源需求由 `_reserved_rate_demand` 压准入分母（P15），
        本读数只作观测口径保留。预留从放行持续到完成、失败或撤读，登记只
        刷新块数与期限、不释放，账本随请求数有界。
        """
        return sum(blocks for blocks, _, _ in self._admission_reserved.values())

    def _note_admission_grant(
        self, request_id: str, blocks: int, deadline_ms: int
    ) -> None:
        """登记放行预留的块数与块期限（D212、P15）。

        预留从决策放行持续到请求完成、失败或撤读，覆盖整个请求生命周期。
        传输登记时再次调用刷新实际登记块数与重锚后的期限，不释放；只有
        请求确实不再取回时才由 `_release_admission_grant` 清账。
        """
        reserved = self._admission_reserved
        reserved[request_id] = (int(blocks), self._clock(), int(deadline_ms))
        reserved.move_to_end(request_id)
        while len(reserved) > _ADMISSION_RESERVED_LIMIT:
            reserved.popitem(last=False)

    def _release_admission_grant(self, request_id: str) -> None:
        """释放准入预留（D212、P15）。

        只在请求确实不再取回时调用：撤读、映射失败、期限预算非法、abort、
        请求结束与终态回报。传输登记不释放，登记只刷新块数与期限；预留
        覆盖请求整个生命周期，供其他请求的准入核算扣减能力占用。
        """
        self._admission_reserved.pop(request_id, None)

    def _note_no_block(self, request_id: str) -> bool:
        """登记 no_block 查询并返回是否该请求首次；集合有界防内存泄漏。

        首次查询升 warning 暴露静默出口，同一请求的重复查询（chunked
        prefill 每步都会进查询口）保持 info；超出上限挤掉最旧记录。
        """
        seen = self._no_block_seen
        if request_id in seen:
            seen.move_to_end(request_id)
            return False
        seen[request_id] = None
        while len(seen) > _NO_BLOCK_TRACE_LIMIT:
            seen.popitem(last=False)
        return True

    def _decision_settled_before(self, request_id: str) -> bool:
        """返回该请求是否已得到不可取回的决策结论；集合有界防内存泄漏。"""
        seen = self._decision_settled
        if request_id in seen:
            seen.move_to_end(request_id)
            return True
        return False

    def _note_decision_settled(self, request_id: str) -> None:
        """登记不可取回的决策结论，后续调度步不再查询决策服务。"""
        seen = self._decision_settled
        seen[request_id] = None
        seen.move_to_end(request_id)
        while len(seen) > _DECISION_SETTLED_LIMIT:
            seen.popitem(last=False)

    def get_num_new_matched_tokens(
        self, request: Any, num_computed_tokens: int
    ) -> tuple[int | None, bool]:
        """查询外部命中并登记候选；命中时返回异步加载标记。

        external_tokens 只覆盖从 num_computed_tokens 起连续的命中块，遇到
        第一个未命中块即停止（base.py 要求只取实际可用的最大前缀）。返回
        0 时必须是同步语义 (0, False)，避免调度器等待一个不会到来的完成
        事件。同一请求重复查询按幂等回放原结果，不重复查询、不重复登记。

        门禁形态（D137 async 口径）命中请求停在 WAITING_FOR_REMOTE_KVS，
        不进 prefill 批次，worker 侧 start_load_kv 的每步 tick 驱动不会
        发生；调度器每步扫描 WAITING 请求必经本入口，在此驱动传输调度器
        tick，出队与期限判定不因门禁停滞（tick 持调度互斥锁，vLLM 调度
        循环单线程，与 registrar 入队驱动串行，无并发风险）。
        """
        view = self._fetch_view()
        if view is not None:
            tick = getattr(view, "tick", None)
            if callable(tick):
                tick()
        request_id = self._request_id(request)
        if self._overlap is not None:
            # R71 请求到达取点：引擎请求入口时刻，调度器首次查询该请求即
            # 记，重复查询不覆盖（D101，记录器首次落点为准）。
            self._overlap.record_arrival(request_id)
        if self._session_policy_of(request) == POLICY_RELEASE:
            # release 信号短路（D296）：会话结束声明不参与命中查询与取回，到达
            # 即发解除信号查询，推理按无外部命中放行；信号发送失败不阻塞推理，
            # 解除由闲置清扫与节点侧 pin TTL 兜底（D256）。
            self._release_signal(request, request_id)
            return 0, False
        with self._bindings_lock:
            binding = self._bindings.get(request_id)
        if binding is not None:
            if binding.phase in (BindingPhase.PENDING, BindingPhase.TRANSFERRING):
                # 记账守卫（D137/D138）：绑定创建后，调度器可能以已推进的本地前缀
                # 再次查询同一请求（热态共享前缀被其它请求补齐、装配部分失败回滚
                # 后本地前缀变化等）。若仍按建绑时的旧起点回放 external_tokens，
                # 外部命中窗口会与当前本地前缀重叠，local + external 重复记账，触发
                # vLLM 调度器 `num_computed_tokens <= request.num_tokens` 断言
                # （vllm/v1/core/sched/scheduler.py:1259）。PENDING 阶段尚未映射槽位
                # 与登记传输，按本次 num_computed_tokens 把命中窗口前移裁剪；推进到
                # 窗口之外则按已结算返回 0，由本地重算兜底。同一步内重复查询
                # （num_computed_tokens 不变）仍按原样幂等回放。
                cur_start_block = max(0, num_computed_tokens // binding.block_size)
                if (
                    binding.phase is BindingPhase.PENDING
                    and cur_start_block > binding.start_block
                ):
                    with self._bindings_lock:
                        binding = self._bindings.get(request_id)
                        if binding is None or (
                            binding.phase is not BindingPhase.PENDING
                        ):
                            return 0, False
                        old_resident = _resident_blocks_of(binding)
                        shifted = _shift_bitmap(binding.bitmap, cur_start_block)
                        resident = tuple(
                            block
                            for block in resident_block_numbers(shifted)
                            if block >= cur_start_block
                        )
                        if not resident:
                            logger.warning(
                                "kvferry upstream lookup request_id=%s "
                                "start_block=%d matched_blocks=%d "
                                "advanced_start_block=%d result=covered_by_local",
                                request_id,
                                binding.start_block,
                                binding.matched_blocks,
                                cur_start_block,
                            )
                            return 0, False
                        keep = [
                            index
                            for index, block in enumerate(old_resident)
                            if block >= cur_start_block
                        ]
                        binding.start_block = cur_start_block
                        binding.bitmap = shifted
                        binding.matched_blocks = len(resident)
                        binding.external_tokens = (
                            binding.matched_blocks * binding.block_size
                        )
                        if binding.block_deadlines:
                            binding.block_deadlines = tuple(
                                binding.block_deadlines[index]
                                for index in keep
                                if index < len(binding.block_deadlines)
                            )
                        if binding.block_nodes:
                            binding.block_nodes = tuple(
                                binding.block_nodes[index]
                                for index in keep
                                if index < len(binding.block_nodes)
                            )
                        if binding.block_shard_nodes:
                            binding.block_shard_nodes = tuple(
                                binding.block_shard_nodes[index]
                                for index in keep
                                if index < len(binding.block_shard_nodes)
                            )

                    logger.warning(
                        "kvferry upstream lookup request_id=%s start_block=%d "
                        "matched_blocks=%d external_tokens=%d result=realigned",
                        request_id,
                        binding.start_block,
                        binding.matched_blocks,
                        binding.external_tokens,
                    )
                logger.info(
                    "kvferry upstream lookup request_id=%s external_tokens=%d "
                    "phase=%s result=idempotent",
                    request_id,
                    binding.external_tokens,
                    binding.phase.value,
                )
                # D112 等待集合要求 forward 期间装配计划未终态：层间流水
                # 形态（同步放行口径）幂等回放与首轮一致，见放行口径注释。
                return binding.external_tokens, not self._layered_prefill
            # DONE/FAILED：一次请求只给一次外部取回机会，重算走本地计算。
            logger.info(
                "kvferry upstream lookup request_id=%s phase=%s "
                "external_tokens=0 result=already_settled",
                request_id,
                binding.phase.value,
            )
            return 0, False

        guard = self._hit_guard_reason()
        if guard is not None:
            logger.warning(
                "kvferry upstream hit guard request_id=%s reason=%s result=miss",
                request_id,
                guard,
            )
            return 0, False

        raw_hashes = list(getattr(request, "block_hashes", None) or [])
        hashes = tuple(self._hash_to_id(block_hash) for block_hash in raw_hashes)
        block_size = self._hash_block_size
        start_block = max(0, num_computed_tokens // block_size)

        if not hashes or start_block >= len(hashes):
            # 静默出口补结构化字段：block_hashes_present 区分哈希缺失与
            # start_block 越界；每请求首次查询升 warning，重复查询保 info。
            first = self._note_no_block(request_id)
            emit = logger.warning if first else logger.info
            emit(
                "kvferry upstream lookup request_id=%s blocks=%d matched=0 "
                "external_tokens=0 prefix_depth=%d hashes=%d start_block=%d "
                "num_computed_tokens=%d hash_block_size=%d "
                "block_hashes_present=%s result=no_block",
                request_id,
                len(hashes),
                start_block,
                len(hashes),
                start_block,
                num_computed_tokens,
                block_size,
                bool(raw_hashes),
            )
            return 0, False

        # 期限锚点（D71）：两条命中路径统一取查询发起时刻。占位路径在
        # _lookup_plan 里生成期限，决策路径期限来自决策服务；锚点差值在
        # update_state_after_alloc 平移，锚点偏晚只让期限偏紧（毫秒级），无碍。
        if not self._non_contiguous_hit_enabled:
            # 开关关闭（D268）：不扫描、不建位图、不登记预留，回到连续前缀
            # 语义与整块交付——不发命中查询与决策查询，不取回，整请求按
            # 重算放行；输出与开启侧取回装配逐字节一致（KV 等价口径）。
            return 0, False
        queried_ms = self._clock()
        if self._decision is not None:
            # 同一请求在同一前缀上只查询一次决策服务：重算、缺行、形态不支持
            # 与超时都是该请求的终局结论，chunked prefill 后续调度步直接按
            # 重算放行（D67、D69、R58）。
            if self._decision_settled_before(request_id):
                logger.debug(
                    "kvferry upstream lookup request_id=%s result=decision_settled_skip",
                    request_id,
                )
                return 0, False
            # 配置 decision_addr：命中查询先调决策服务（D67），决策输出替代
            # 「命中多少取多少」占位（D68）；超时按重算（D69、R58）。must_fetch
            # 承诺标记随查询携带（D126），pin 会话策略随查询携带（D295、D255）。
            plan = self._decision_plan(
                request,
                request_id,
                hashes,
                start_block,
                block_size,
                num_computed_tokens,
                must_fetch=self._must_fetch_of(request),
                session_policy=self._session_policy_of(request),
            )
        else:
            plan = self._lookup_plan(
                request,
                request_id,
                hashes,
                start_block,
                block_size,
                num_computed_tokens,
            )
        if plan is None:
            if self._decision is not None:
                self._note_decision_settled(request_id)
            return 0, False
        matched, deadlines, nodes, deadline_ms, bitmap, plan_segments, shard_nodes = plan
        if not self._non_contiguous_hit_enabled:
            # 开关关闭（D268）：截到连续前缀，外部命中回到引擎原生语义。
            bitmap = contiguous_prefix_bitmap(bitmap, start_block)
            prefix_blocks = len(resident_block_numbers(bitmap))
            matched = prefix_blocks
            if len(deadlines) > prefix_blocks:
                deadlines = deadlines[:prefix_blocks]
            if len(nodes) > prefix_blocks:
                nodes = nodes[:prefix_blocks]
            if len(shard_nodes) > prefix_blocks:
                shard_nodes = shard_nodes[:prefix_blocks]
            plan_segments = ()
        # external_tokens 改为驻留段 token 总数（D263）：重复查询按该值幂等回放。
        segments = build_resident_segments(bitmap, start_block)
        external_tokens = sum_resident_tokens(segments, block_size)
        binding = Binding(
            request_id=request_id,
            block_hashes=hashes,
            block_size=block_size,
            start_block=start_block,
            matched_blocks=matched,
            source_node=self._source_node,
            deadline_ms=deadline_ms,
            deadline_anchor_ms=queried_ms,
            block_deadlines=deadlines,
            block_nodes=nodes,
            block_shard_nodes=shard_nodes,
            num_computed_tokens=num_computed_tokens,
            external_tokens=external_tokens,
            bitmap=bitmap,
            bitmap_version=bitmap.version,
            segments=plan_segments,
        )
        with self._bindings_lock:
            # 并发重入以首个查询为准，保持幂等。
            self._bindings.setdefault(request_id, binding)

        logger.info(
            "kvferry upstream lookup request_id=%s blocks=%d matched=%d "
            "external_tokens=%d prefix_depth=%d deadline_ms=%d "
            "hit_blocks=%d miss_blocks=%d bitmap_version=%d result=hit",
            request_id,
            len(hashes),
            matched,
            external_tokens,
            start_block,
            deadline_ms,
            matched,
            max(0, len(hashes) - matched),
            bitmap.version,
        )
        # 段动作登记（D270/D272）：决策返回的段动作、期限、来源层与版本。
        for segment in plan_segments:
            logger.info(
                "kvferry upstream decision_segment request_id=%s start_block=%d "
                "block_count=%d action=%s deadline_ms=%d layer=%s "
                "bitmap_version=%d result=%s",
                request_id,
                segment.start_block,
                segment.block_count,
                segment.action,
                segment.deadline_ms,
                segment.layer or "unspecified",
                segment.bitmap_version,
                "ok" if segment.action == ACTION_RETRIEVE else "miss",
            )
        # 段记账（D270/D272）：驻留段按 retrieve 记，缺失段按 recompute 记，
        # 段间升序不重叠，字段与扫描收尾同源。
        for segment in segments:
            logger.info(
                "kvferry upstream segment request_id=%s start_block=%d "
                "block_count=%d action=retrieve bitmap_version=%d result=ok",
                request_id,
                segment.start_block,
                segment.block_count,
                bitmap.version,
            )
        for segment in missing_segments(bitmap, start_block):
            logger.info(
                "kvferry upstream segment request_id=%s start_block=%d "
                "block_count=%d action=recompute bitmap_version=%d result=miss",
                request_id,
                segment.start_block,
                segment.block_count,
                bitmap.version,
            )
        # D112 等待出口的放行口径：层间流水形态下命中以同步口径放行
        # （load_async=False），请求立即 prefill，等待回调在该层 attention
        # 执行前等本层块装配齐（11.1「prefill 计算第 i 层时第 i+1 层的 KV
        # 正在搬」的引擎形态）；async 放行（load_async=True）会让请求停在
        # WAITING_FOR_REMOTE_KVS 直到全请求装配齐才 forward，等待集合恒空，
        # 提前一层交付（R73）的错层形态失效。D113 开关关闭时回主干 async
        # 形态（整请求交付走 finished_recving 门禁，无层号字段）。
        return external_tokens, not self._layered_prefill

    def get_non_contiguous_hit(self, request_id: str) -> dict | None:
        """读取请求绑定的命中位图与段列表（D273），供扩展包按鸭子类型使用。

        绑定不存在返回 None；位图、位图版本、起始块号、块大小与驻留/缺失
        段一次读出，三处读点取同一版本（R151）。开关关闭时预留返回 None 的
        分支，开关解析当前未接入。
        """
        if not self._non_contiguous_hit_enabled:
            return None
        with self._bindings_lock:
            binding = self._bindings.get(request_id)
            if binding is None:
                return None
            bitmap = binding.bitmap
            start_block = binding.start_block
            resident = build_resident_segments(bitmap, start_block)
            missing = missing_segments(bitmap, start_block)
            return {
                "request_id": request_id,
                "bitmap": bitmap.words,
                "bitmap_blocks": bitmap.n_blocks,
                "bitmap_version": binding.bitmap_version,
                "start_block": start_block,
                "block_size": binding.block_size,
                "resident_segments": tuple(
                    _segment_dict(segment) for segment in resident
                ),
                "missing_segments": tuple(
                    _segment_dict(segment) for segment in missing
                ),
            }

    def update_state_after_alloc(
        self, request: Any, blocks: Any, num_external_tokens: int
    ):
        """把 vLLM 分配的块槽位映射到驻留块；此处才真正登记传输。

        blocks 是该请求的全部分配块（scheduler.py 传 get_blocks(request_id)），
        块槽位按绝对块序排布；只映射位图为 1 的驻留块，缺失段由本地 prefill
        填充（D263）。上游回退（num_external_tokens=0）时清理候选登记，不产
        孤儿传输。驻留块数、长度或块序不符时不做尾部猜测，不映射并按失败处理。
        """
        request_id = self._request_id(request)
        with self._bindings_lock:
            binding = self._bindings.get(request_id)
            if binding is None:
                return
            if num_external_tokens <= 0:
                # 上游回退（partial_tail 分支等）：清理候选登记与准入预留，
                # 不产孤儿传输，也不把回退间隔喂进 EWMA。
                if binding.phase is BindingPhase.PENDING:
                    del self._bindings[request_id]
                    self._release_admission_grant(request_id)
                    logger.info(
                        "kvferry upstream alloc request_id=%s external_tokens=%d "
                        "result=retracted",
                        request_id,
                        num_external_tokens,
                    )
                return
            if binding.phase is not BindingPhase.PENDING:
                # TRANSFERRING 重复确认幂等；终态不动。
                return

            count = min(
                num_external_tokens // binding.block_size,
                binding.matched_blocks,
            )
            if count <= 0:
                del self._bindings[request_id]
                self._release_admission_grant(request_id)
                logger.warning(
                    "kvferry upstream alloc request_id=%s external_tokens=%d "
                    "result=retracted",
                    request_id,
                    num_external_tokens,
                )
                return

            mappings, mismatch = self._map_blocks(binding, blocks, count)
            if mismatch is not None:
                self._release_admission_grant(request_id)
                self._settle_failed_locked(binding, mismatch)
                return
            # 先落映射与占位状态再放锁：登记回调可能同步触发 D61 回调
            # （期限立即到期时撤读链路会回到 on_request_done），回调需要
            # 重新拿本锁，不能在锁内调用。
            # 期限重锚到登记时刻（D214）：决策期限锚在决策查询时刻，查询与
            # 传输登记之间隔着引擎调度与槽位等待，等待期内传输与重算都未
            # 开始。先以锚点取出相对预算，再以登记时刻重锚，期限只覆盖传输
            # 与重算，不被调度等待吃掉；绝对预算超上限时按失败处理（见
            # _MAX_DEADLINE_BUDGET_MS）。
            anchor = binding.deadline_anchor_ms
            now = self._clock()
            budget_ms = binding.deadline_ms - anchor
            block_budgets = tuple(
                deadline - anchor for deadline in binding.block_deadlines
            )
            if budget_ms <= 0 or (
                block_budgets and max(block_budgets) > _MAX_DEADLINE_BUDGET_MS
            ):
                self._release_admission_grant(request_id)
                reason = (
                    "deadline_budget_nonpositive"
                    if budget_ms <= 0
                    else "deadline_budget_exceeds_cap"
                )
                # 保留 FAILED 登记：失败计划经 build_connector_meta 下发给
                # worker 才会触发重算；删登记会让已放行外部令牌的请求永远
                # 等不到装载或失败回调。与映射校验失败路径同口径。
                self._settle_failed_locked(binding, reason)
                logger.warning(
                    "kvferry upstream alloc request_id=%s budget_ms=%d "
                    "result=budget_rejected reason=%s",
                    request_id,
                    budget_ms,
                    reason,
                )
                return
            binding.deadline_ms = now + budget_ms
            binding.block_deadlines = tuple(now + b for b in block_budgets)
            binding.mappings = mappings
            binding.phase = BindingPhase.TRANSFERRING

        # 传输登记只刷新预留块数与重锚后的期限，不释放（P15）：预留要覆盖
        # 整个请求生命周期，在途请求的能力占用继续由 `_reserved_rate_demand`
        # 计入准入分母；释放只在请求确实不再取回时发生。
        self._note_admission_grant(request_id, len(mappings), binding.deadline_ms)
        get_ledger().record(
            "register",
            request_id=request_id,
            blocks=len(mappings),
            deadline_ms=binding.deadline_ms,
            remaining_ms=binding.deadline_ms - self._clock(),
            budget_ms=budget_ms,
            reanchored=True,
        )
        registrar = self._registrar or self._hub.registrar
        try:
            registrar(binding)
        except Exception as exc:  # 传输登记失败不能让引擎崩，按失败处理。
            with self._bindings_lock:
                self._settle_failed_locked(binding, f"register_error:{exc}")
            logger.warning(
                "kvferry upstream register failed request_id=%s blocks=%d "
                "prefix_depth=%d result=register_error error=%s",
                request_id,
                binding.matched_blocks,
                binding.start_block,
                exc,
            )
            return

        logger.info(
            "kvferry upstream alloc request_id=%s mapped_blocks=%d "
            "prefix_depth=%d budget_ms=%d reanchored=true result=mapped",
            request_id,
            len(mappings),
            binding.start_block,
            budget_ms,
        )

    def _settle_failed_locked(self, binding: Binding, reason: str) -> None:
        """装配前置失败：不映射（或回滚映射），按失败处理并下发终态计划。"""
        binding.phase = BindingPhase.FAILED
        binding.mappings = []
        binding.done_event = RequestDoneEvent(
            request_id=binding.request_id,
            completed_block_ids=frozenset(),
            failed_block_ids=frozenset(
                binding.block_hashes[block]
                for block in _resident_blocks_of(binding)
                if 0 <= block < len(binding.block_hashes)
            ),
            prefix_depth=0,
            transferred_bytes=0,
        )
        logger.warning(
            "kvferry upstream alloc request_id=%s reason=%s result=plan_failed",
            binding.request_id,
            reason,
        )

    @staticmethod
    def _map_blocks(
        binding: Binding, blocks: Any, count: int
    ) -> tuple[list[BlockMapping], str | None]:
        """把驻留块映射到 vLLM 块槽位；块序与长度不符时返回失败原因。

        上游给的是该请求的全部块槽位，块槽位按绝对块序排布；只映射驻留段
        的块（D263），缺失段由本地 prefill 填充。驻留块数、块号范围或块序
        与绑定不符时按失败处理，不做尾部对齐猜测。
        """
        try:
            groups = blocks.get_block_ids()
        except AttributeError:
            return [], "no_block_ids"
        if len(groups) != 1:
            return [], "multi_group"
        group = list(groups[0])
        resident = _resident_blocks_of(binding)
        if count != len(resident):
            return [], "block_seq_mismatch"
        mappings: list[BlockMapping] = []
        for block in resident:
            if block < 0 or block >= len(group) or block >= len(binding.block_hashes):
                return [], "block_seq_mismatch"
            mappings.append(
                BlockMapping(
                    block_hash=binding.block_hashes[block],
                    vllm_block_id=int(group[block]),
                    block_seq=block,
                )
            )
        return mappings, None

    def build_connector_meta(self, scheduler_output: Any) -> KVConnectorMetadata:
        """构建本 step 的装配计划 meta，经 vLLM 通道传给 worker。

        调度循环挂点是本回调：每 step 打一条 step 推进上报喂进聚合器，chunk
        边界按调度输出判定后各打一条（D88）；开关关闭时不打点不聚合（D88）。
        """
        emit_step(self._hook_reporter, scheduler_output, now_ms=self._clock())
        emit_chunk_boundaries(
            self._hook_reporter, scheduler_output, now_ms=self._clock()
        )
        plans: list[LoadPlan] = []
        with self._bindings_lock:
            for binding in self._bindings.values():
                if binding.phase is BindingPhase.PENDING:
                    continue
                plans.append(self._plan_of(binding))
            # 保存计划随本步 meta 下发，下发即移除（D141）；重复下发由 worker
            # 侧上传幂等兜底（PutBlock 同哈希覆盖）。
            saves = tuple(self._save_plans.values())
            self._save_plans.clear()
        return KVFerryConnectorMetadata(
            loads=tuple(plans),
            saves=saves,
            shared_region=self._hub.shared_region_name,
        )

    def _plan_of(self, binding: Binding) -> LoadPlan:
        resident = _resident_blocks_of(binding)
        deadline_by_block = {
            block: (
                binding.block_deadlines[index]
                if index < len(binding.block_deadlines)
                else binding.deadline_ms
            )
            for index, block in enumerate(resident)
        }
        mapped = bool(binding.mappings)
        if mapped:
            hashes = tuple(m.block_hash for m in binding.mappings)
            ids = tuple(m.vllm_block_id for m in binding.mappings)
            # D68 逐块期限按驻留块序回填：binding 侧期限与驻留块列表同序，
            # 越界块按指令级统一期限（D56）兜底。
            deadlines = tuple(
                deadline_by_block.get(m.block_seq, binding.deadline_ms)
                for m in binding.mappings
            )
        else:
            hashes = tuple(
                binding.block_hashes[block]
                for block in resident
                if 0 <= block < len(binding.block_hashes)
            )
            ids = ()
            deadlines = tuple(
                binding.block_deadlines[index]
                if index < len(binding.block_deadlines)
                else binding.deadline_ms
                for index in range(len(hashes))
            )
        failed: tuple[str, ...] = ()
        if binding.phase is BindingPhase.FAILED:
            event = binding.done_event
            failed = tuple(event.failed_block_ids) if event else hashes
        elif binding.phase is BindingPhase.DONE:
            event = binding.done_event
            failed = tuple(event.failed_block_ids) if event else ()
        offsets = self._block_offsets_of(hashes)
        shard_offsets = self._block_shard_offsets_of(hashes)
        bitmap = getattr(binding, "bitmap", None)
        bitmap_words = b""
        bitmap_blocks = 0
        if (
            self._non_contiguous_hit_enabled
            and bitmap is not None
            and getattr(bitmap, "n_blocks", 0) > 0
        ):
            bitmap_words = bytes(bitmap.words)
            bitmap_blocks = int(bitmap.n_blocks)
        return LoadPlan(
            request_id=binding.request_id,
            block_hashes=hashes,
            vllm_block_ids=ids,
            block_seq_start=binding.start_block,
            block_size=binding.block_size,
            done=binding.phase in (BindingPhase.DONE, BindingPhase.FAILED),
            failed_hashes=failed,
            num_layers=self._num_layers if self._layered_prefill else 0,
            block_deadlines=deadlines,
            block_offsets=offsets,
            block_shard_offsets=shard_offsets,
            bitmap=bitmap_words,
            bitmap_blocks=bitmap_blocks,
            bitmap_version=int(getattr(binding, "bitmap_version", 0) or 0),
            block_keys=self._keys_of(hashes),
        )

    def _block_offsets_of(self, hashes: tuple[str, ...]) -> tuple[int, ...]:
        """已收块的共享区槽字节偏移（D63）；非共享区形态返回空。

        接收侧视图挂共享中转区引擎时逐块读槽偏移，未收块记 -1；挂单进程
        快照视图或未接线时不带偏移，worker 维持既有装配路径。
        """
        reader = getattr(self._fetch_view(), "received_offset", None)
        if not callable(reader):
            # 单进程引擎里 worker 接线把接收视图换成共享区视图（_ensure_shared_view），
            # 该视图没有槽偏移出口；传输引擎仍在同进程，调度侧偏移从引擎读。
            reader = getattr(
                getattr(self, "_transfer_engine", None), "received_offset", None
            )
        if not callable(reader):
            return ()
        offsets: list[int] = []
        for block_hash in hashes:
            offset = reader(block_hash)
            offsets.append(int(offset) if offset is not None else -1)
        return tuple(offsets)

    def _shard_nodes_matrix(
        self,
        resident: Sequence[int],
        node_of: dict[int, str],
        shard_of: dict[int, dict[tuple[int, int, int], str]],
    ) -> tuple[tuple[str, ...], ...]:
        """驻留块的逐分片来源节点矩阵（D312）；单分片布局返回空。

        决策响应按分片给出节点，缺分片按块级来源节点回退；矩阵与驻留块
        同序，分片顺序与布局分片集一致。
        """
        runtime = getattr(self, "_runtime", None)
        if runtime is None or runtime.shard_count == 1:
            return ()
        matrix: list[tuple[str, ...]] = []
        for block in resident:
            placements = shard_of.get(block, {})
            node = node_of.get(block, self._source_node)
            matrix.append(
                tuple(
                    placements.get(shard, node) or node
                    for shard in runtime.shards
                )
            )
        return tuple(matrix)

    def _block_shard_offsets_of(
        self, hashes: tuple[str, ...]
    ) -> tuple[tuple[int, ...], ...]:
        """逐块逐分片的共享区槽偏移（D312）；单分片或非共享区形态返回空。

        worker 从矩阵里取本实例分片那一个偏移：调度侧与 worker 分片不同，
        单一偏移值无法同时服务全部 rank。
        """
        engine = getattr(self, "_transfer_engine", None)
        reader = getattr(engine, "received_offsets", None)
        runtime = getattr(self, "_runtime", None)
        if not callable(reader) or runtime is None:
            return ()
        if runtime.shard_count == 1:
            return ()
        return tuple(
            tuple(int(offset) if offset is not None else -1 for offset in reader(hash_))
            for hash_ in hashes
        )

    def _report_completion(
        self,
        request_id: str,
        completed_ms: int,
        *,
        fetch_ok: bool,
        fetch_status: int | None = None,
        fetch_failure_kind: int | None = None,
    ) -> None:
        """经 report.py 回填一次取回完成（D85），每请求一次，失败静默。

        时机口径：上报点选在请求级终态落定处一次携带 D85 字段（终态一次
        上报），依据有二——计划条目「每条请求级事件对应一次回填调用」；
        D93 回填按请求 id 定位重写整行，completed_ms 与 ttft_ms 同次落盘，拆
        两次上报会把中间态 TTFT 写成占位假值。取回产出标记按 D107：完成块
        集合非空为真，装配前置失败与零产出失败为假，completed_ms 是终态
        时刻，成败由产出标记区分。取回结果成败按 D85：终态失败（装配前置
        失败、零产出终态失败含期限错过撤读）随报文携带失败值，违约判定据
        此触发（D126）；产出非空的终态与成功路径保持旧口径不携带成败（D85
        未携带按旧口径只看产出标记，D107 产出真不能记失败）。失败原因细分
        按 D128：只在成败为失败时随报文携带，成功路径不携带，细分取值由各
        失败路径判定。TTFT 产生晚于
        装配完成（首 token 在 prefill 之后），connector 钩子集内拿不到引擎
        首 token 时刻（vLLM v1 的 TTFT 统计不在 Request 对象上），ttft_ms
        以 0 占位，待进度钩子（D88）接入后在此触发点补齐。
        """
        if self._report is None or request_id in self._completion_reported:
            return
        self._completion_reported.add(request_id)
        # 时刻取单调时钟毫秒（R54）。上报失败静默（D85、R55）：ReportClient
        # 内部吞 RPC 异常，这里再兜底一层，上报旁路不影响取回链路。
        try:
            self._report.report(
                request_id, completed_ms, 0, fetch_ok, fetch_status, fetch_failure_kind
            )
        except Exception as exc:
            logger.warning(
                "kvferry report completion request_id=%s reason=%s result=failed",
                request_id,
                exc,
            )

    def on_request_done(self, event: RequestDoneEvent) -> None:
        """接收调度器的 D61 请求级事件（传输线程回调），登记请求级终态。

        失败请求同样登记；重复事件直接丢弃（幂等），不重复计入失败块。
        """
        with self._bindings_lock:
            binding = self._bindings.get(event.request_id)
            if binding is None:
                logger.info(
                    "kvferry upstream done request_id=%s result=unknown_request",
                    event.request_id,
                )
                return
            if binding.done_event is not None:
                logger.info(
                    "kvferry upstream duplicate request_id=%s result=duplicate",
                    event.request_id,
                )
                return
            binding.done_event = event
            binding.phase = BindingPhase.DONE
        logger.info(
            "kvferry upstream done request_id=%s completed=%d failed=%d "
            "prefix_depth=%d bytes=%d result=done",
            event.request_id,
            len(event.completed_block_ids),
            len(event.failed_block_ids),
            event.prefix_depth,
            event.transferred_bytes,
        )
        if self._overlap is not None:
            # R71 装配完成放行取点（D101）：请求级终态时刻；staging 按装配
            # 中心登记的共享 pinned 中转区形态落口径（未登记区名即降级
            # pageable，D102 分报）。
            self._overlap.record_release(
                event.request_id,
                staging=(
                    STAGING_PINNED
                    if self._hub.shared_region_name is not None
                    else STAGING_PAGEABLE
                ),
            )
        # 请求级事件（D61）后触发回填（D85）：completed_ms 取终态落定时刻，
        # 取回产出标记按完成块集合是否非空取值（D107）。完成集合为空且失败
        # 集合非空是终态失败（期限错过撤读等，D85、D126），成败随报文携带
        # 失败值；产出非空的终态与成功路径保持旧口径不携带成败（D85、D107）。
        # 失败原因细分按 D128：零产出失败且终态时刻已过块期限即期限错过撤读
        # （同请求各块期限同值取最早期限，D56），其余零产出失败按其他细分。
        failure_kind = None
        if event.failed_block_ids and not event.completed_block_ids:
            deadline = (
                min(binding.block_deadlines)
                if binding.block_deadlines
                else binding.deadline_ms
            )
            failure_kind = (
                FETCH_FAILURE_KIND_DEADLINE_MISSED
                if self._clock() >= deadline
                else FETCH_FAILURE_KIND_OTHER
            )
        # 撤读失败块同步收进 worker 上报集合（撤读时序闭合）：先于完成
        # 上报执行，保证 prefill 步 post_forward 的 get_block_ids_with_
        # load_errors 能拿到本步失败块。
        self._sync_retract_failed_blocks(binding, event)
        self._report_completion(
            event.request_id,
            self._clock(),
            fetch_ok=bool(event.completed_block_ids),
            fetch_status=(
                FETCH_STATUS_FAILED
                if event.failed_block_ids and not event.completed_block_ids
                else None
            ),
            fetch_failure_kind=failure_kind,
        )

    def _sync_retract_failed_blocks(
        self, binding: Binding, event: RequestDoneEvent
    ) -> None:
        """撤读失败块同步收进 worker 上报集合（撤读时序缺口方案 A）。

        D61 事件到达时把失败块哈希经 binding.mappings 映射回 vLLM 块槽位，
        经 worker 角色实例直收进 get_block_ids_with_load_errors 的本步上报
        集合：等待回调按失败态出口返回后，prefill 步 post_forward 即上报
        invalid_block_ids 截断重算，不再等 worker 侧终态计划装配推进的晚
        一步上报——晚一步时 vLLM 只截 num_computed_tokens 不清已产出输出，
        重算输出混入截断前 token。

        多进程可达性：D61 事件在调度进程回调（传输调度器在调度进程驱动
        tick 与撤读），worker 角色实例只在 worker 进程登记进装配中心
        （register_kv_caches → note_worker_connector），装配中心不做 IPC，
        调度进程内的 hub 拿不到 worker 实例，本入口按不可达静默返回，多
        进程撤读维持 worker 侧终态计划 _finalize 的既有上报通道不回归。
        单进程引擎下两侧实例同进程齐备，本入口可达。集合操作在 GIL 下
        原子，post_forward 的取走清空与跨线程直收并发只可能把新收块顺延
        一轮上报，不丢失。
        """
        worker = self._hub.worker_connector
        if worker is None or not event.failed_block_ids:
            return
        mappings = {m.block_hash: m.vllm_block_id for m in binding.mappings}
        failed_ids = {
            mappings[block_hash]
            for block_hash in event.failed_block_ids
            if block_hash in mappings
        }
        if not failed_ids:
            return
        worker.note_retract_failed_blocks(binding.request_id, failed_ids)
        logger.warning(
            "kvferry upstream retract request_id=%s failed_blocks=%d "
            "prefix_depth=%d result=sync_reported wall=%s",
            binding.request_id,
            len(failed_ids),
            event.prefix_depth,
            time.strftime("%H:%M:%S") + f".{int(time.time() * 1000) % 1000:03d}",
        )

    def on_request_abort(self, event: AbortEvent) -> None:
        """撤读事件回调（D112 撤读收尾）：清空该请求的层事件账本与层号
        读数。

        D59 撤读事件到达时清空该请求的层事件账本（D112）：账本经本实例
        注入的层事件聚合器清（与调度器 abort_request 收尾清理同一实例，
        幂等），层号读数清零口径对齐 D110 零值语义（prefill 未推进）。
        撤读后剩余段重算，计算层号重新从 0 推进；清空滞后会让重新 prefill
        的等待回调等一个永不聚合齐的旧账本（11.1 层号回退分支），所以
        等待回调先判请求状态与块状态（D112），本回调把撤读事实提前落到
        connector 侧状态。
        """
        if self._layer_aggregator is not None:
            self._layer_aggregator.clear_request(event.request_id)
        # abort 路径同样释放准入预留（D212）：撤读后该请求不再发起传输，
        # 账上残留会永久压低其他请求的准入。
        self._release_admission_grant(event.request_id)
        self._hooks.set_layer_no(0)
        logger.warning(
            "kvferry upstream abort request_id=%s result=layer_state_cleared",
            event.request_id,
        )

    def get_kv_connector_stats(self) -> KVConnectorStats | None:
        """上报本步 stats（10.1 引擎内接线与 decode 步时间挂点、D135
        层号读数回流）。

        调度器角色经 StepStatsHub.collect() 读一次步时间测量并喂进回路
        窗口（D97），读数包装进 KVFerryConnectorStats 返回；hub 未装配或
        本步无读数返回 None，引擎侧按空 stats 跳过聚合。worker 角色每步
        返回层号读数（D135）：读数取 worker 侧钩子聚合器最近读数，随
        KVConnectorOutput 经引擎既有 stats 通道回流调度进程（D135、R100），
        零值（prefill 未推进，D110）同样回流。
        """
        if self.role is KVConnectorRole.WORKER:
            receipts = self._shared_view.take_receipts() if self._shared_view else ()
            return KVFerryConnectorStats(
                layer_no=self._hooks.last_layer_no(),
                assembly_receipts=receipts,
            )
        if self._stats is None:
            return None
        try:
            step_s = self._stats.collect()
        except Exception as exc:
            logger.warning("kvferry stats collect result=failed error=%s", exc)
            return None
        if step_s is None:
            return None
        return KVFerryConnectorStats(step_s)

    def _consume_assembly_receipts(self, stats: KVFerryConnectorStats) -> None:
        """装配回执消费（D64）：转发接收端释放共享区槽并置已装配。

        回执随 worker stats 经引擎既有通道回流，接收侧视图挂传输引擎时逐条
        调装配回执入口；重复或迟到回执由接收端按既有口径忽略。无回执或视图
        未挂传输引擎时不动作。
        """
        receipts = getattr(stats, "assembly_receipts", ()) or ()
        if not receipts:
            return
        consumer = getattr(self._hub.fetch, "complete_assembly_receipt", None)
        if not callable(consumer):
            return
        for request_id, block_hash in receipts:
            consumer(request_id, block_hash)

    def update_connector_output(self, connector_output: KVConnectorOutput):
        """消费 worker 回流：把已上报终态的请求在 scheduler 侧落终态。

        worker 上报后调度器会放行或重算请求；binding 不落终态的话，重算
        请求再次调度时会因幂等分支重复返回命中，请求二次进入等待并卡死。
        """
        # D135 层号读数消费点：引擎既有 stats 汇总链把 worker 回流的
        # KVConnectorOutput 交到本方法，读数回填调度侧钩子聚合器；此后随
        # 决策查询上报取更新后的读数（D110）。
        stats = getattr(connector_output, "kv_connector_stats", None)
        if isinstance(stats, KVFerryConnectorStats):
            reading = stats.data.get(LAYER_NO_STAT_KEY)
            if reading is not None:
                self._hooks.set_layer_no(int(reading))
            self._consume_assembly_receipts(stats)
        # 写块通路的收尾回流（D142）：收尾请求解除接管标记，重复终局不再
        # 二次接管。
        self._delay_freed.difference_update(
            set(getattr(connector_output, "finished_sending", None) or ())
        )
        recved = set(connector_output.finished_recving or ())
        failed = set(connector_output.failed_recving or ())
        for request_id in recved:
            settled_failed = False
            failure_kind = None
            with self._bindings_lock:
                binding = self._bindings.get(request_id)
                if binding is None:
                    continue
                if binding.phase is BindingPhase.TRANSFERRING:
                    binding.phase = (
                        BindingPhase.FAILED
                        if request_id in failed
                        else BindingPhase.DONE
                    )
                    settled_failed = request_id in failed
                    if settled_failed:
                        # worker 回执失败（D61 未经本实例或 worker 装配失败）：
                        # 细分按 worker 回执失败携带（D128）。
                        failure_kind = FETCH_FAILURE_KIND_WORKER_REPORT_FAILED
                elif binding.phase is BindingPhase.FAILED and request_id in failed:
                    # 装配前置失败的终态已在登记时落定（无映射无传输），worker
                    # 对终态计划直报失败的回流在此收口触发回填（D85、D126）；
                    # 细分按装配前置失败携带（D128）。
                    settled_failed = True
                    failure_kind = FETCH_FAILURE_KIND_BINDING_FAILED
                else:
                    continue
            logger.info(
                "kvferry upstream recv settled request_id=%s failed=%s result=%s",
                request_id,
                settled_failed,
                "worker_failed" if settled_failed else "worker_done",
            )
            # worker 回执终态兜底触发回填（D64→D85）：跨进程两段式回执下
            # D61 事件不经本实例时，回流落终态是唯一终态信号。产出标记按
            # D107：worker 回执失败的请求完成块集合为空，取假值；请求级
            # 终态失败成败随报文携带失败值（D85、D126），细分按失败路径
            # 携带（D128），成功路径不携带。
            self._report_completion(
                request_id,
                self._clock(),
                fetch_ok=not settled_failed,
                fetch_status=FETCH_STATUS_FAILED if settled_failed else None,
                fetch_failure_kind=failure_kind,
            )

    def request_finished(
        self, request: Any, block_ids: list[int]
    ) -> tuple[bool, dict[str, Any] | None]:
        """请求结束：释放取回登记；写块通路就绪时登记保存计划并接管块释放。

        接管（D142）后调度器把块保留到 worker 上传收尾，完成回流经
        finished_sending 释放；未就绪或无满块可保存时不接管，块释放与未启用
        一致。重复调用幂等：已声明接管的请求不再重复登记（D141）。
        """
        request_id = self._request_id(request)
        with self._bindings_lock:
            self._bindings.pop(request_id, None)
        self._async.pop(request_id, None)
        self._completion_reported.discard(request_id)
        # 请求结束即清除重算登记（D67）：登记只约束本请求的后续调度步，跨请求
        # 复用同一请求号时不得沿用上一请求的结论。
        self._decision_settled.pop(request_id, None)
        # 准入预留与收尾同口径释放（D212）：槽位未分配的放行不经登记，请求
        # 结束时不得把预留块留在账上。
        self._release_admission_grant(request_id)
        accepted = self._register_save_plan(request_id, request, block_ids)
        logger.info(
            "kvferry upstream request finished request_id=%s blocks=%d result=%s",
            request_id,
            len(block_ids or ()),
            "save_registered" if accepted else "cleanup",
        )
        return accepted, None

    def _register_save_plan(
        self, request_id: str, request: Any, block_ids: list[int] | None
    ) -> bool:
        """构建并登记保存计划（D141），返回是否声明接管块释放（D142）。

        槽位与满块哈希按序一一对应，长度取较小值截断；无满块可保存时不
        接管，调度器立即释放块。
        """
        if not self._save_ready or request_id in self._delay_freed:
            return False
        raw_hashes = list(getattr(request, "block_hashes", None) or [])
        hashes = tuple(self._hash_to_id(block_hash) for block_hash in raw_hashes)
        slots = tuple(int(block_id) for block_id in (block_ids or ()))
        count = min(len(hashes), len(slots))
        if count == 0:
            return False
        with self._bindings_lock:
            if request_id in self._save_plans:
                return True
            self._save_plans[request_id] = SavePlan(
                request_id=request_id,
                block_hashes=hashes[:count],
                vllm_block_ids=slots[:count],
                block_keys=self._keys_of(hashes[:count]),
            )
        self._delay_freed.add(request_id)
        return True

    def _build_uploader(self, cfg: _SaveConfig) -> SaveUploader | None:
        """worker 角色装配上传池（R104）：put 回调绑定节点与口径并打点。

        单块打点字段按写块通路日志节：请求 id、块哈希、字节、耗时毫秒与
        结果，打点不改变业务行为。
        """
        if self._put_client is None:
            return None
        node_id = self._source_node
        client = self._put_client

        def _put(request_id: str, block_hash: str, data: bytes) -> bool:
            started = time.monotonic_ns()
            ok = client.put(node_id, block_hash, cfg.spec, data)
            duration_ms = (time.monotonic_ns() - started) // 1_000_000
            logger.log(
                logging.INFO if ok else logging.WARNING,
                "kvferry put block request_id=%s block_id=%s bytes=%d "
                "duration_ms=%d result=%s",
                request_id,
                block_hash,
                len(data),
                duration_ms,
                "ok" if ok else "rpc_error",
            )
            return ok

        return SaveUploader(_put, concurrency=cfg.concurrency)

    # ------------------------------------------------------------- worker 侧

    def register_kv_caches(self, kv_caches: dict[str, torch.Tensor]) -> None:
        """worker 侧 HBM 绑定：把 vLLM 的 KV 张量暴露给装配中心。

        登记注册期层名表：kv_caches 键序即层序（D111），等待回调的 layer_name
        经本表换算层号（D111）。绑定后按 worker_copy_streams（D115）装配异步
        拷贝执行器：大于 0 且 CUDA 可用时注入传输 stream 执行器，取 0 或
        CUDA 不可用时维持同步拷贝（write_block 直写），装配口径不静默漂移。
        """
        self._layer_names = tuple(kv_caches.keys())
        self._hub.bind_worker(kv_caches, self._kv_cache_config)
        self._hub.note_worker_connector(self)
        extra = dict(
            getattr(self._kv_transfer_config, "kv_connector_extra_config", None) or {}
        )
        n_streams = _worker_copy_streams(extra)
        if n_streams == 0:
            logger.info("kvferry upstream worker copy_streams=0 result=sync_assembly")
        elif _cuda_streams_available():
            self._hub.set_copy_executor(
                _make_stream_executor(lambda: list(self._hub._regions), n_streams)
            )
            logger.info(
                "kvferry upstream worker copy_streams=%d result=executor_ready",
                n_streams,
            )
        else:
            logger.warning(
                "kvferry upstream worker copy_streams=%d result=sync_fallback "
                "reason=cuda_unavailable",
                n_streams,
            )
        logger.info(
            "kvferry upstream worker registered kv_caches=%d regions_ready=%s",
            len(kv_caches or {}),
            self._hub.worker_ready,
        )

    def unregister_kv_caches(self) -> None:
        self._hub.unbind_worker()
        self._hub.set_copy_executor(None)
        self._close_shared_view()

    def _ensure_shared_view(self, meta: KVFerryConnectorMetadata) -> None:
        """worker 侧共享中转区接线（D63）：首条带区名的 meta 触发映射。

        映射成功后视图挂进本实例接收视图位，装配路径经 _fetch_view() 统一
        走共享区；块字节数解析失败或映射失败按降级记 warning，本进程维持
        无接收视图形态（命中装配由调度侧守卫拒绝）。区名变更按重建处理，
        兜住引擎重启换区的场景。
        """
        region_name = meta.shared_region
        if region_name is None:
            return
        if self._shared_view is not None and self._shared_region == region_name:
            return
        self._close_shared_view()
        block_bytes = self._hub.block_bytes
        if block_bytes is None:
            logger.warning(
                "kvferry worker shared attach skipped name=%s "
                "reason=block_bytes_unknown result=unattached",
                region_name,
            )
            return
        try:
            region = SharedPinnedAllocator.worker_attach(
                region_name, pinned_fallback=True
            )
        except (RuntimeError, ValueError) as exc:
            logger.warning(
                "kvferry worker shared attach failed name=%s reason=%s "
                "result=unattached",
                region_name,
                exc,
            )
            return
        self._shared_region = region_name
        # 单进程形态 worker 侧不装配传输引擎（装配在调度侧），引擎经装配中
        # 心接线可见；槽偏移实时来源据此补全，否则等待侧只能读本步计划快照
        # （块在 forward 等待期间到达时计划偏移仍为 -1，段收齐后账本清空，
        # 块永远读 pending，层等待到期后整批重算）。
        engine = getattr(self, "_transfer_engine", None) or self._hub.fetch
        provider = getattr(engine, "received_offset", None)
        # 同进程段账本在装配中心一侧：单进程形态 worker 与调度侧共享
        # AssemblyHub，段查询走已接线的接收视图，层等待可在块收齐前放行；
        # 多进程 worker 侧 hub 无段账本，保持块级兜底。
        segment_source = self._hub.fetch
        segment_received = getattr(segment_source, "segment_received", None)
        segment_data = getattr(segment_source, "segment_data", None)
        runtime = getattr(self, "_runtime", None)
        self._shared_view = SharedRegionFetchView(
            region,
            block_bytes,
            offset_provider=provider if callable(provider) else None,
            segment_received_provider=(
                segment_received if callable(segment_received) else None
            ),
            segment_data_provider=segment_data if callable(segment_data) else None,
            shard_index=runtime.own_shard_index if runtime is not None else 0,
            shard_count=runtime.shard_count if runtime is not None else 1,
        )
        self._fetch = self._shared_view
        logger.info(
            "kvferry worker shared attach name=%s block_bytes=%d result=ready",
            region_name,
            block_bytes,
        )

    def _close_shared_view(self) -> None:
        if self._shared_view is None:
            return
        if self._fetch is self._shared_view:
            self._fetch = None
        self._shared_view.close()
        self._shared_view = None
        self._shared_region = None

    def start_load_kv(self, forward_context: Any, **kwargs: Any) -> None:
        """按 meta 装配计划，把接收缓冲里的块数据写进 vLLM 块槽位。

        每 step 轮询：请求级快照未终态时本 step 不上报，等下一 step（R41）。
        异步拷贝执行器的事件轮询同点驱动（D115），已完成块在本 step 前回调
        落定。带区名的 meta 先触发共享中转区映射（D63），计划偏移喂入视图
        账本后逐计划装配。
        """
        self._hub.poll_copy_executor()
        fetch = self._fetch_view()
        if fetch is not None:
            tick = getattr(fetch, "tick", None)
            if callable(tick):
                # 每 step 驱动传输引擎的期限判定与撤读。
                tick()
        if not self.has_connector_metadata():
            return
        meta = self._get_connector_metadata()
        if not isinstance(meta, KVFerryConnectorMetadata):
            return
        self._ensure_shared_view(meta)
        for plan in meta.loads:
            if self._shared_view is not None:
                self._shared_view.update_plan(plan)
            self._process_plan(plan)
        executor = self._hub.copy_executor
        poll = getattr(executor, "poll", None)
        if callable(poll):
            # 事件式执行器按 step 轮询完成情况，驱动拷贝回调。
            poll()

    def _reject_layout_mismatch(self, plan: LoadPlan) -> tuple[str, ...] | None:
        """布局不符拒绝挂载（D312）：计划块键的布局段与本实例不一致即整计划拒绝。

        返回按 plan.block_hashes 口径的失败块列，交给终态路径上报重算；布局一致
        或计划未携带块键（离线装配）返回 None。不静默跳过、不回退裸块哈希。
        """
        if not plan.block_keys or self._scope is None:
            return None
        for key in plan.block_keys:
            try:
                self._scope.check(key, "load plan")
            except LayoutMismatchError:
                return plan.block_hashes
        return None

    def _process_plan(self, plan: LoadPlan) -> None:
        request_id = plan.request_id
        if request_id in self._reported:
            return
        rejected = self._reject_layout_mismatch(plan)
        if rejected is not None:
            logger.warning(
                "kvferry load plan rejected request_id=%s blocks=%d "
                "reason=layout_mismatch result=recompute",
                request_id,
                len(rejected),
            )
            self._finalize(plan, rejected)
            return
        if self._hub.copy_executor is not None:
            self._process_plan_async(plan)
            return
        fetch = self._fetch_view()
        if plan.done and not self._plan_has_shared_data(plan, fetch):
            # scheduler 侧已知的请求级终态（D61 或装配前置失败）且共享区无
            # 待拷数据，直接上报；两段式下终态计划仍可能挂着共享区块数据，
            # 先逐块拷进 HBM 再上报（D63/D64）。
            self._finalize(plan, plan.failed_hashes)
            return
        if fetch is None:
            # 装配层未就绪：本 step 不上报，等下一 step 轮询。
            return
        failed: list[str] = []
        for block_hash, vllm_block_id in zip(
            plan.block_hashes, plan.vllm_block_ids, strict=False
        ):
            state = fetch.state(request_id, block_hash)
            if state == "done":
                if (request_id, block_hash) in self._segment_written_blocks:
                    # 等待侧已按段写齐该块（D149 段粒度提前写）：不整块重写，
                    # 装配回执照记（D64），槽释放链路不变。
                    self._note_shared_assembled(fetch, request_id, block_hash)
                    continue
                data = fetch.data(block_hash)
                if data is None or not self._hub.write_block(vllm_block_id, data):
                    failed.append(block_hash)
                else:
                    self._note_shared_assembled(fetch, request_id, block_hash)
            elif state == "failed":
                failed.append(block_hash)
            else:
                # 还有块在途：请求级快照未终态，本 step 不放行。
                return
        self._finalize(plan, tuple(failed))

    @staticmethod
    def _plan_has_shared_data(plan: LoadPlan, fetch: FetchView | None) -> bool:
        """终态计划是否还挂着共享区数据待拷（D63）。

        共享视图的装配计划携带逐块槽偏移，任一块已收进共享区即视为有待拷
        数据；非共享区形态（无偏移列或视图无回执出口）返回 False，终态计划
        维持直报口径。
        """
        if fetch is None or not plan.block_offsets:
            return False
        return getattr(fetch, "note_assembled", None) is not None and any(
            offset >= 0 for offset in plan.block_offsets
        )

    @staticmethod
    def _note_shared_assembled(
        fetch: FetchView, request_id: str, block_hash: str
    ) -> None:
        """写块成功后记装配回执（D64）；仅共享区视图有回执出口。"""
        note = getattr(fetch, "note_assembled", None)
        if callable(note):
            note(request_id, block_hash)

    def _process_plan_async(self, plan: LoadPlan) -> None:
        """异步装配分支：逐块提交传输 stream 拷贝，回调到齐后落定请求。"""
        request_id = plan.request_id
        fetch = self._fetch_view()
        if plan.done and not self._plan_has_shared_data(plan, fetch):
            # 请求级终态先到：丢弃未完成异步记录，避免迟到回调重复落定；
            # 终态计划仍挂共享区数据时走下方逐块提交，拷齐后再落定（D63）。
            self._async.pop(request_id, None)
            self._finalize(plan, plan.failed_hashes)
            return
        if fetch is None:
            return
        record = self._async.get(request_id)
        if record is None:
            record = _AsyncLoad(plan=plan)
            self._async[request_id] = record
        record.index.update(zip(plan.block_hashes, plan.vllm_block_ids, strict=False))
        for block_hash, vllm_block_id in zip(
            plan.block_hashes, plan.vllm_block_ids, strict=False
        ):
            if vllm_block_id in record.submitted:
                continue
            state = fetch.state(request_id, block_hash)
            if state == "done":
                if (request_id, block_hash) in self._segment_written_blocks:
                    # 等待侧已按段写齐该块（D149 段粒度提前写）：跳过异步
                    # 提交防整块重写，装配回执照记（D64）。
                    self._note_shared_assembled(fetch, request_id, block_hash)
                    continue
                data = fetch.data(block_hash)
                if data is None:
                    record.submitted.add(vllm_block_id)
                    record.failed.append(block_hash)
                    continue
                record.submitted.add(vllm_block_id)
                record.remaining += 1
                self._hub.write_block_async(
                    vllm_block_id,
                    data,
                    self._make_copy_callback(request_id),
                )
            elif state == "failed":
                record.submitted.add(vllm_block_id)
                record.failed.append(block_hash)
            else:
                # 还有块在途：本 step 先等下一 step 再提交剩余块。
                return
        record.waiting = False
        self._maybe_finalize_async(request_id)

    def _make_copy_callback(self, request_id: str) -> Callable[[int, bool], None]:
        def _done(vllm_block_id: int, ok: bool) -> None:
            record = self._async.get(request_id)
            if record is None:
                return
            record.remaining -= 1
            block_hash = next(
                (h for h, slot in record.index.items() if slot == vllm_block_id),
                None,
            )
            if not ok:
                if block_hash is not None:
                    record.failed.append(block_hash)
            elif block_hash is not None and self._shared_view is not None:
                # 拷贝成功即记装配回执（D64），随 stats 回流释放共享区槽。
                self._shared_view.note_assembled(request_id, block_hash)
            self._maybe_finalize_async(request_id)

        return _done

    def _maybe_finalize_async(self, request_id: str) -> None:
        if request_id in self._reported:
            return
        record = self._async.get(request_id)
        if record is None or record.waiting or record.remaining > 0:
            return
        self._async.pop(request_id, None)
        self._finalize(record.plan, tuple(record.failed), index=record.index)

    def note_retract_failed_blocks(self, request_id: str, block_ids: set[int]) -> None:
        """D61 撤读失败块直收（撤读时序闭合）：同进程 scheduler 实例在
        D61 回调线程写入本步 post_forward 上报集合，并登记请求标记，终态
        计划 _finalize 据此跳过同批槽位的重复收集。"""
        self._failed_blocks.update(block_ids)
        self._retract_sync_reported.add(request_id)

    def _finalize(
        self,
        plan: LoadPlan,
        failed_hashes: tuple[str, ...],
        index: dict[int, str] | None = None,
    ) -> None:
        """请求级终态落定：完成集合与失败集合进入 worker 上报通道。

        D112 同步放行形态（层间流水）下装配完成不上报 finished_recving：
        请求已在 batch 内 prefill，引擎对 finished_recving 的门禁只认
        WAITING_FOR_REMOTE_KVS 或已终态请求，同步放行请求上报完成集合会
        触发引擎断言；装配失败经 invalid_block_ids 进重算通道（重算请求
        按 already_settled 不再外部命中）。D113 主干 async 形态保持既有
        上报口径：finished_recving 是 WAITING_FOR_REMOTE_KVS 的放行门禁。
        """
        request_id = plan.request_id
        self._reported.add(request_id)
        # 段粒度提前写的防双写记账随请求终态清理（D149）。
        self._segment_written_blocks = {
            key for key in self._segment_written_blocks if key[0] != request_id
        }
        if not self._layered_prefill:
            self._finished_recving.add(request_id)
        if failed_hashes:
            self._failed_reqs.add(request_id)
            if request_id in self._retract_sync_reported:
                # 撤读失败块已由 D61 回调直收上报（note_retract_failed_blocks）：
                # 这里不再重复收同批槽位，重复 invalid_block_ids 会把重算请求
                # 再次截断。
                logger.info(
                    "kvferry upstream load request_id=%s blocks=%d "
                    "result=sync_reported",
                    request_id,
                    len(plan.block_hashes),
                )
                return
            mapping = (
                index
                if index is not None
                else dict(zip(plan.block_hashes, plan.vllm_block_ids, strict=False))
            )
            for block_hash in failed_hashes:
                block_id = mapping.get(block_hash)
                if block_id is not None:
                    self._failed_blocks.add(block_id)
            logger.warning(
                "kvferry upstream load request_id=%s failed_blocks=%d "
                "blocks=%d result=failed",
                request_id,
                len(failed_hashes),
                len(plan.block_hashes),
            )
        else:
            logger.info(
                "kvferry upstream load request_id=%s blocks=%d result=assembled",
                request_id,
                len(plan.block_hashes),
            )

    def wait_for_layer_load(self, layer_name: str) -> None:
        """引擎逐层等待回调（D111）：引擎在该层 attention 算子执行前调用。

        layer_name 经注册期层名表换算层号，未知层名不等待、不记读数（当前
        口径维持）。prefill 每层推进时在回调处记层号读数（D110），随后进
        层等待出口（D112）：层内全部块装配齐时返回；等待集合内块进改判或
        失败态、层期限到期时提前返回；回调先判请求状态，请求已撤读（终态
        计划已下发）时立即返回；decode 步直接返回（R75）。等待时长按层
        序号逐条记录（D114），等待时长为零的层不计。
        """
        layer_no = self._layer_no_of(layer_name)
        if layer_no is None:
            return
        self._hook_reporter.on_layer_advance(layer_no=layer_no)
        self._await_layer(layer_no)

    def _wait_aggregator(self) -> LayerAggregator | None:
        """等待回调的层事件聚合器读数（D111）：构造注入优先，缺省回落装配
        中心接线。生产装配的接线完成晚于 connector 构造（引擎装配时序），
        构造期快照缺席不阻塞消费点读数，回落按当前接线动态取值。"""
        if self._layer_aggregator is not None:
            return self._layer_aggregator
        return self._hub.layer_aggregator

    def _wait_block_states(self) -> BlockStateView | None:
        """等待回调的块状态视图读数（D112）：构造注入优先，缺省回落装配
        中心接线（同 _wait_aggregator 口径）。"""
        if self._block_states is not None:
            return self._block_states
        return self._hub.block_states

    def _log_wait_gap(self, layer_no: int) -> None:
        """等待视图缺口打点（D111 防静默失效）：层间流水开启且本步 meta 带
        未终态装配计划而聚合器缺席时打 warning，生产装配漏接不再静默。
        每个实例至多一条，重复回调不刷屏。"""
        if self._wait_gap_logged or not self.has_connector_metadata():
            return
        meta = self._get_connector_metadata()
        if not isinstance(meta, KVFerryConnectorMetadata):
            return
        pending = sum(1 for plan in meta.loads if not plan.done)
        if not pending:
            return
        self._wait_gap_logged = True
        logger.warning(
            "kvferry layer wait gap layer_no=%d pending_loads=%d "
            "result=wait_skipped reason=aggregator_unset",
            layer_no,
            pending,
        )

    def _await_layer(self, layer_no: int) -> None:
        """单层等待出口（D112）。

        等待回调入参只有层名（引擎按层调用），等待集合取本步 meta 里
        该层的未终态装配计划。层间流水开关关闭（D113）或本步无该层等待项
        时无等待量，直接返回。聚合器读数构造注入优先，缺省回落装配中心
        接线（生产多进程装配下 worker 侧无调度器对象时回落仍缺席）。
        """
        if not self._layered_prefill:
            return
        aggregator = self._wait_aggregator()
        if aggregator is None:
            self._log_wait_gap(layer_no)
            return
        if not self.has_connector_metadata():
            return
        meta = self._get_connector_metadata()
        if not isinstance(meta, KVFerryConnectorMetadata):
            return
        # 回调先判请求状态（D112）：终态计划（D61 已到或装配前置失败，
        # 撤读同样落终态）不再等待，请求按既有撤读口径收尾。
        waits = [plan for plan in meta.loads if not plan.done]
        # D148 层数本地推导后每块参与全部层段（D109）：层段数覆盖层号才等待，
        # num_layers 为 0 的主干形态计划不等待。
        waits = [plan for plan in waits if plan.num_layers > layer_no]
        if not waits:
            # decode 步直接返回（R75）：decode 步没有 prefill 装配计划，
            # 该请求 KV 在 prefill 结束时已全部 resident（R75、11.1）。
            return
        started_ms = self._clock()
        exit_type = self._wait_for_layer(waits, layer_no)
        wait_ms = max(0, self._clock() - started_ms)
        if wait_ms:
            # D114 等待时长按层序号逐条记录，等待时长为零的层不计（D114）。
            self._layer_waits.extend(
                LayerWaitRecord(
                    request_id=plan.request_id,
                    layer_no=layer_no,
                    wait_ms=wait_ms,
                    exit_type=exit_type,
                )
                for plan in waits
            )
        self._log_wait_exit(waits, layer_no, wait_ms, exit_type)

    def _wait_for_layer(self, waits: list[LoadPlan], layer_no: int) -> str:
        """等待循环（D112）：轮询装配确认、层事件快照与块状态，出口即返回。

        assembled 出口要求层事件聚合齐（D109）且等待集合内该层块已写进
        HBM 块槽位（D64 装配回执语义）：等待回调阻塞在 forward 内，块数据
        落在 forward 等待期间时 start_load_kv 的 step 边界写块驱动到不了
        本步在途块，等待回调就地驱动写块，否则该层 attention 会用未写块
        计算。接收侧视图未接线时退层事件口径（生产多进程形态下等待视图缺
        席，命中守卫拒绝命中，无层间请求）。等待集合内块进改判或失败态
        （D112，提前改判把未发起块置失败后层事件永不聚合齐，不设此出口会
        挂住计算步线程直到层期限，11.1 竞态分支）、层期限到期（D112）逐轮
        检查；请求已撤读时块表已把该请求全部非终态块置失败，经失败出口
        立即返回（11.1 层号回退分支）。
        """
        poll = self._layer_wait_poll or (lambda: time.sleep(LAYER_WAIT_POLL_S))
        deadline_ms = self._layer_deadline(waits, layer_no)
        written: set[tuple[str, str, int]] = set()
        while True:
            if not self._assemble_ready_blocks(waits, written):
                return WAIT_EXIT_FAILED
            if self._layer_ready(waits, layer_no) and self._layer_blocks_written(
                waits, layer_no, written
            ):
                return WAIT_EXIT_ASSEMBLED
            if self._wait_blocks_failed(waits, layer_no):
                return WAIT_EXIT_FAILED
            if deadline_ms is not None and self._clock() >= deadline_ms:
                # 期限出口收敛等待（撤读时序闭合）：期限判定早于 tick 撤读
                # 至多一个 tick 粒度，先收敛轮询观察失败态，观察到按失败
                # 出口承接撤读；超时仍按期限出口返回，不挂死。
                if self._converge_deadline_exit(waits, layer_no, poll):
                    return WAIT_EXIT_FAILED
                return WAIT_EXIT_DEADLINE
            poll()

    def _converge_deadline_exit(
        self, waits: list[LoadPlan], layer_no: int, poll: Callable[[], None]
    ) -> bool:
        """期限出口收敛轮询（撤读时序闭合）：期限到期后再轮询固定轮数等待
        块置失败态。轮数 _DEADLINE_CONVERGE_POLLS 按轮询间隔折算覆盖传输
        调度器的 tick 粒度，期间观察到失败态返回 True（按失败出口承接撤读），
        超时返回 False（期限出口，撤读未发生或未观察到）。"""
        for _ in range(_DEADLINE_CONVERGE_POLLS):
            poll()
            if self._wait_blocks_failed(waits, layer_no):
                return True
        return False

    def _assemble_ready_blocks(
        self, waits: list[LoadPlan], written: set[tuple[str, str, int]]
    ) -> bool:
        """驱动本步计划块的装配写块（D64 装配回执语义）：传输完成（接收
        缓冲就绪）的块就地写进 HBM 块槽位，等待出口的装配齐蕴含数据
        resident。写确认按层段展开（D109：每块参与全部层段）。计划层数
        大于 1 且接收侧视图具备段粒度访问口时按段提前写（D149/R49 同步段
        写）：已收齐的层段即拷进 HBM 并单层记 (请求 id, 块哈希, 层号)，不
        等块内全部段收齐；其余形态整块写完逐层展开记账，主干形态
        num_layers=1/0 记层 0 哨兵，保证跳过判定与记账键一致，重复驱动不
        重写。写失败（长度不符或数据面异常）返回 False 按失败出口返回，
        请求级收尾由后续 step 的既有装配路径兜底（同块再次写块失败进
        invalid_block_ids 重算通道）。"""
        fetch = self._fetch_view()
        if fetch is None:
            return True
        segment_access = callable(getattr(fetch, "segment_received", None)) and (
            callable(getattr(fetch, "segment_data", None))
        )
        for plan in waits:
            if segment_access and plan.num_layers > 1:
                if not self._assemble_ready_segments(fetch, plan, written):
                    return False
                continue
            for index, block_hash in enumerate(plan.block_hashes):
                if (plan.request_id, block_hash, 0) in written or index >= len(
                    plan.vllm_block_ids
                ):
                    continue
                if fetch.state(plan.request_id, block_hash) != "done":
                    continue
                data = fetch.data(block_hash)
                if data is None or not self._hub.write_block(
                    plan.vllm_block_ids[index], data
                ):
                    return False
                # 写确认按层段展开记账（D109）：主干形态 num_layers=0 也记
                # 层 0 哨兵，保证跳过判定与记账键一致，重复驱动不重写。
                for layer_no in range(max(plan.num_layers, 1)):
                    written.add((plan.request_id, block_hash, layer_no))
        return True

    def _assemble_ready_segments(
        self, fetch: FetchView, plan: LoadPlan, written: set[tuple[str, str, int]]
    ) -> bool:
        """单计划段粒度提前写（D149/R49 同步段写）：逐段查就绪、切段拷进
        HBM 块槽位并单层记账，先到的段先写先确认，等待出口按段提前放行。

        段字节数按块字节与计划层数本地推导（D148），段号 l 的块内相对偏移
        = l × 段字节数；段数据从装配中心段账本槽视图切片，段未就绪而块已
        收齐时退整块字节切片。段失败（R91）经块状态表进失败出口，写路径
        不重复判定。块内全部段写齐时登记防双写键，请求级完成路径据此跳过
        整块重写（D64 回执照记）。
        """
        request_id = plan.request_id
        span = self._hub.block_bytes
        if span is None:
            return False
        segment_bytes = span // plan.num_layers
        for index, block_hash in enumerate(plan.block_hashes):
            if index >= len(plan.vllm_block_ids):
                continue
            vllm_block_id = plan.vllm_block_ids[index]
            if (request_id, block_hash) in self._segment_written_blocks:
                for layer_no in range(plan.num_layers):
                    written.add((request_id, block_hash, layer_no))
                continue
            state = fetch.state(request_id, block_hash)
            if state == "failed":
                continue
            if state == "done":
                # 块已收齐：段账本随块级完成清空，逐层切片会把整块字节重拷
                # 每层一遍（28 倍拷贝，层等待逐层超期后整批重算）。整块写
                # 一次并登记全部层段，后续层等待按防双写键直接放行。
                whole = fetch.data(block_hash)
                if whole is None or not self._hub.write_block(vllm_block_id, whole):
                    return False
                for layer_no in range(plan.num_layers):
                    written.add((request_id, block_hash, layer_no))
                self._segment_written_blocks.add((request_id, block_hash))
                continue
            for layer_no in range(plan.num_layers):
                if (request_id, block_hash, layer_no) in written:
                    continue
                data = self._segment_payload(
                    fetch, state, block_hash, layer_no, segment_bytes
                )
                if data is None:
                    if state == "done":
                        # 块已收齐却取不到段字节：数据面异常，与整块路径
                        # data 缺席同口径按失败出口返回。
                        return False
                    continue
                if not self._hub.write_segment(
                    vllm_block_id, layer_no * segment_bytes, data
                ):
                    return False
                written.add((request_id, block_hash, layer_no))
            if all(
                (request_id, block_hash, layer_no) in written
                for layer_no in range(plan.num_layers)
            ):
                self._segment_written_blocks.add((request_id, block_hash))
        return True

    @staticmethod
    def _segment_payload(
        fetch: FetchView,
        state: str,
        block_hash: str,
        layer_no: int,
        segment_bytes: int,
    ) -> memoryview | None:
        """段字节取数（D149）：段就绪查询优先走段账本槽视图切片，段未就绪
        而块已收齐时退整块字节切片（单段式快照与共享区视图口径）。"""
        if fetch.segment_received(block_hash, layer_no):
            return fetch.segment_data(block_hash, layer_no)
        if state == "done":
            whole = fetch.data(block_hash)
            if whole is not None:
                lo = layer_no * segment_bytes
                return whole[lo : lo + segment_bytes]
        return None

    def _layer_blocks_written(
        self,
        waits: list[LoadPlan],
        layer_no: int,
        written: set[tuple[str, str, int]],
    ) -> bool:
        """该层段写块确认判定（D64）：接收侧视图未接线时退层事件口径。

        层段化后每块参与全部层段（D109），写确认按 (请求 id, 块哈希, 层号)
        记账；等待侧段粒度提前写已接入（D149 同步段写），段就绪即逐段
        记账，层出口按段提前放行，不再等块尾整块写完。
        """
        fetch = self._fetch_view()
        if fetch is None:
            return True
        return all(
            (plan.request_id, plan.block_hashes[index], layer_no) in written
            for plan in waits
            for index in range(len(plan.block_hashes))
        )

    def _layer_ready(self, waits: list[LoadPlan], layer_no: int) -> bool:
        """层事件聚合齐判定（D112）：每个等待项的请求在该层都已产生层事件
        （D109 层内全部命中块的第 l 段装配齐才产生层 l 事件）。"""
        aggregator = self._wait_aggregator()
        if aggregator is None:
            return False
        return all(
            any(
                event.layer_no == layer_no
                for event in aggregator.snapshot(plan.request_id)
            )
            for plan in waits
        )

    def _wait_blocks_failed(self, waits: list[LoadPlan], layer_no: int) -> bool:
        """等待集合内块进失败态判定（D112）：轮询块状态视图。

        层段化后段失败按块级失败上报（R91），块失败判定不按层过滤。
        """
        view = self._wait_block_states()
        if view is None:
            return False
        for plan in waits:
            for block_hash in plan.block_hashes:
                state = view.state(plan.request_id, block_hash)
                if state == BlockState.FAILED.value:
                    return True
        return False

    @staticmethod
    def _layer_deadline(waits: list[LoadPlan], layer_no: int) -> int | None:
        """层期限（D112）：等待集合内各块期限的最小值（D68 逐块期限）；
        全部块未设期限时返回 None，不设期限出口。层段化后块粒度期限即
        层段期限，不按层过滤。"""
        deadlines = [
            plan.block_deadlines[index]
            for plan in waits
            for index in range(min(len(plan.block_hashes), len(plan.block_deadlines)))
            if plan.block_deadlines[index] is not None
        ]
        return min(deadlines) if deadlines else None

    def _log_wait_exit(
        self,
        waits: list[LoadPlan],
        layer_no: int,
        wait_ms: int,
        exit_type: str,
    ) -> None:
        """等待回调返回打点（11.1 日志节）：请求 id、层号、等待时长毫秒、
        出口类型与档位块数。打点在 worker 进程引擎回调内产生，请求 id
        取自等待回调入参：单请求等待项记该请求 id，多请求合并记 none，
        回调入参不含完整请求对象。档位块数经块状态视图可选读数，未接线
        记 0。打点不改变业务行为。"""
        gear_blocks = getattr(self._wait_block_states(), "gear_blocks", None)
        logger.info(
            "kvferry layer wait request_id=%s layer_no=%d wait_ms=%d "
            "exit=%s gear_blocks=%d wall=%s",
            waits[0].request_id if len(waits) == 1 else "none",
            layer_no,
            wait_ms,
            exit_type,
            gear_blocks() if callable(gear_blocks) else 0,
            time.strftime("%H:%M:%S") + f".{int(time.time() * 1000) % 1000:03d}",
        )

    def drain_layer_waits(self) -> list[LayerWaitRecord]:
        """取出并清空每层等待读数（D114）：bench 侧按层聚合分布消费。"""
        records = self._layer_waits
        self._layer_waits = []
        return records

    def _layer_no_of(self, layer_name: str) -> int | None:
        """注册期层名表换算层号（D111）：键序即层序；表未登记或层名不在表内
        时不记读数，返回 None。"""
        try:
            return self._layer_names.index(layer_name)
        except ValueError:
            if self._layer_names:
                logger.warning(
                    "kvferry layer advance layer_name=%s result=unknown_layer",
                    layer_name,
                )
            return None

    def save_kv_layer(
        self, layer_name: str, kv_layer: Any, attn_metadata: Any, **kwargs: Any
    ) -> None:
        # 保存提交全部挂在 wait_for_save（R101）：capture 期间逐层钩子被禁用，
        # 逐层保存会丢层。
        return

    def wait_for_save(self) -> None:
        """每步一次、含空步（R101）：saves 非空时把保存计划交上传池（R104）。

        提交后即返回，不阻塞推理计算；源块持有由调度器侧 delay_free 承接
        （D142）。空步与无计划步直接返回，逻辑不依赖空步。
        """
        uploader = self._uploader
        if uploader is None or not self.has_connector_metadata():
            return
        meta = self._get_connector_metadata()
        if not isinstance(meta, KVFerryConnectorMetadata):
            return
        if not self._save_owner:
            # 复制布局下非 owner rank 不重复写同一分片键（D312）：空提交回报
            # 完成，调度侧释放块，等待侧不被非 owner 的保存拖住。
            for plan in getattr(meta, "saves", ()) or ():
                logger.info(
                    "kvferry save skipped request_id=%s blocks=%d "
                    "reason=replica_owner result=skipped",
                    plan.request_id,
                    len(plan.block_hashes),
                )
                uploader.submit(plan.request_id, (), self._hub.read_block)
            return
        for plan in getattr(meta, "saves", ()) or ():
            if self._save_plan_rejected(plan):
                # 布局不符拒绝保存（D312）：整计划不上传，仍按收尾回报请求，
                # 调度侧 delay_free 的块照常释放，不留滞留块。
                logger.warning(
                    "kvferry save plan rejected request_id=%s blocks=%d "
                    "reason=layout_mismatch result=skipped",
                    plan.request_id,
                    len(plan.block_hashes),
                )
                uploader.submit(plan.request_id, (), self._hub.read_block)
                continue
            blocks = tuple(zip(plan.block_hashes, plan.vllm_block_ids, strict=False))
            if blocks:
                uploader.submit(plan.request_id, blocks, self._hub.read_block)

    def _save_plan_rejected(self, plan: SavePlan) -> bool:
        """保存计划的块键布局与本实例不一致即拒绝（D312），口径同挂载闸门。"""
        if not plan.block_keys or self._scope is None:
            return False
        for key in plan.block_keys:
            try:
                self._scope.check(key, "save plan")
            except LayoutMismatchError:
                return True
        return False

    def on_blocks_evicted(
        self,
        session: str,
        block_hashes: Sequence[str],
        near_usage: float = 0.0,
    ) -> None:
        """save 回调侧的保留决策触发点（D129、D76）：KV 从 HBM 逐出时发保留查询。

        vLLM v1 的块驱逐发生在引擎 KVCacheManager 内部，KVConnectorBase_V1 没有
        驱逐前拦截钩子，save_kv_layer 与 wait_for_save 是保存方向的钩子而非驱逐
        通知，本连接器的这两个钩子一直是空实现；驱逐点由装置或后续 vLLM 驱逐
        钩子接线后调用本方法。查询携带会话编号、逐出块哈希清单与近层当前占用
        比例（D129），逐块处置指令的对应动作是留近层跳过驱逐、沉远层触发下沉、
        丢弃放行驱逐（D129）。connector 侧职责按 R86 止于查询发送与逐块指令
        解析，动作逐块打点记录；sink_remote 的真实下发由决策服务在保留查询
        响应外主动派发（D76），连接器没有 HBM 块写远层的通道。查询失败或超时
        客户端按 D79 逐块沉远层返回，不阻塞驱逐路径。未配置决策地址时没有
        决策服务也就没有保留决策（D76），直接返回。
        """
        if self._decision is None or not session or not block_hashes:
            return
        outcome = self._decision.query_retention(
            session=session,
            block_hashes=block_hashes,
            near_usage=near_usage,
        )
        for d in outcome.directives:
            logger.info(
                "kvferry retention directive session=%s block_hash=%s action=%s "
                "confidence=%s layer=%s result=parsed",
                session,
                d.block_hash,
                d.action,
                d.confidence,
                d.layer,
            )

    def get_finished(self, finished_req_ids: set[str]) -> tuple[set[str], set[str]]:
        """返回 (finished_sending, finished_recving)。

        D61 请求级事件或接收侧快照终态一到就把请求放进 finished_recving，
        即使含失败块；重复终态计划由 _reported 去重，绝不重复上报。写块通路
        的收尾集合（成功与失败皆收尾，D145）进 finished_sending，调度器按
        回流释放 delay_free 块（D142）。

        本入口由 KVOutputAggregator 每步调用（引擎空转也调），在此驱动传输
        调度器 tick：取回中请求已过 get_num_new_matched_tokens 查询口，门禁
        期出队与期限判定改由本口每步驱动（无查询口调用可借的 idle 场景，
        如单请求取回，若缺驱动则首拍发满槽位后静止，期限判定不执行）。
        """
        view = self._fetch_view()
        if view is not None:
            tick = getattr(view, "tick", None)
            if callable(tick):
                tick()
        recving = set(self._finished_recving)
        self._finished_recving.clear()
        for request_id in finished_req_ids or ():
            self._reported.discard(request_id)
            self._failed_reqs.discard(request_id)
            self._retract_sync_reported.discard(request_id)
            # 终态回报同样清除重算登记（D67）：request_finished 缺席的收尾路径
            # 也从这里放行，避免请求号复用时沿用上一请求的结论。
            self._decision_settled.pop(request_id, None)
            self._release_admission_grant(request_id)
        sending = set()
        if self._uploader is not None:
            sending = self._uploader.take_finished()
        return sending, recving

    def get_transfer_results(
        self, finished_req_ids: set[str]
    ) -> KVConnectorTransferResults:
        """失败请求同时进 failed_recving，不只靠 invalid_block_ids 兜底。

        KVOutputAggregator 只上报 finished_recving 与 failed_recving 的交集，
        所以失败请求必须同时出现在两个集合里。
        """
        sending, recving = self.get_finished(finished_req_ids)
        failed = self._failed_reqs & recving
        self._failed_reqs -= failed
        return KVConnectorTransferResults(
            finished_sending=set(sending or ()),
            finished_recving=set(recving or ()),
            failed_recving=failed,
        )

    def get_block_ids_with_load_errors(self) -> set[int]:
        """返回本 step 待上报的失败块 id 集合，与 D61 失败集合同一映射。

        失败哈希按请求独立映射（LoadPlan 自带哈希到槽位的对应），跨请求
        不互串。
        """
        errors = set(self._failed_blocks)
        self._failed_blocks.clear()
        if errors:
            logger.warning(
                "kvferry upstream block errors blocks=%d result=load_error wall=%s",
                len(errors),
                time.strftime("%H:%M:%S") + f".{int(time.time() * 1000) % 1000:03d}",
            )
        return errors

    def shutdown(self) -> None:
        self._async.clear()
        engine = getattr(self, "_transfer_engine", None)
        if engine is not None:
            engine.close()
        uploader = getattr(self, "_uploader", None)
        if uploader is not None:
            # 上传池等在飞任务收尾，delay_free 块对应的请求 id 进完成集合。
            uploader.shutdown()
        self._hub.unbind_worker()


# 工厂名注册：MultiConnector 在前端进程按子 connector 的类名回查工厂重建 stats
# （multi_connector.build_kv_connector_stats），未注册即抛 ValueError 让引擎在
# 首个请求上 500 并退出。经 kv_connector_module_path 装配时工厂只取模块属性、
# 不写注册表，故由本模块在导入期补注册；同进程重复导入按已注册吞掉。
def _register_connector_factory_name() -> None:
    try:
        KVConnectorFactory.register_connector(
            "KVFerryConnector", __name__, "KVFerryConnector"
        )
    except ValueError:
        pass


_register_connector_factory_name()
