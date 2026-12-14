"""KV 缓存布局指纹、分片号与运行时模式推导。

块键的三段式口径 (layout_id, shard_id, block_hash)：

- ``layout_id`` 标识 KV 缓存的字节排布，由模型结构、数据类型、块粒度与并行
  切分共同决定。同一模型同一并行配置的实例必须算出同一值，否则写入侧与查询
  侧落在不同键上，跨实例取回恒空。节点名、池名、副本号不进指纹，它们是部署
  实例的属性，不改变块的字节内容。
- ``shard_id`` 标识块在该布局内的分片位置 ``(pp_rank, dcp_rank, tp_shard)``。
  副本 TP rank 落同一 shard（KV 逐字节相同），非副本 rank 各自成 shard。
- ``mode`` 给出本实例处于单实例 / PD 生产 / PD 消费 / 双侧的哪一档。

副本数口径直接复用 vLLM 的 ``kv_cache_groups_tp_replicas``，避免两处推导漂移；
vLLM 不可导入时按其公式（逐层 ``max(1, tp_size // max_tp_shards)`` 取 gcd，初值
tp_size）自实现。指纹字段全部取自引擎解析后的配置对象，任一字段取不到即抛
``LayoutError`` 拒绝启动：猜出来的 layout_id 会让两侧写与查落在不同键上，比启动
失败更难查，所以不猜、不回退裸 block_hash。
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .config import ConfigError

# 指纹算法版本：字段集或折算口径变更时递增，旧键随之整体失效。
LAYOUT_ALGO_VERSION: int = 1

# 运行时模式的合法取值，detect_runtime_mode 只返回其中之一。
RUNTIME_MODES = (
    "single_tp1",
    "single_sharded",
    "pd_producer",
    "pd_consumer",
    "pd_both",
    "unknown",
)

# 属性缺位与显式取值为 None 的区分标记：后者是合法配置值，前者是取不到。
_UNSET = object()

try:  # 优先复用 vLLM 的副本口径，与引擎 kv_tp_replicas 同源。
    from vllm.v1.core.kv_cache_planning import (
        kv_cache_groups_tp_replicas as _vllm_tp_replicas,
    )
except ImportError:  # pragma: no cover - vLLM 缺该符号时走本模块自实现
    _vllm_tp_replicas = None

try:
    from vllm.v1.kv_cache_interface import iter_layer_specs as _vllm_iter_layer_specs
except ImportError:  # pragma: no cover - vLLM 缺该符号时走本模块自实现
    _vllm_iter_layer_specs = None


class LayoutError(ConfigError):
    """布局指纹所需的配置字段取不到：拒绝启动，不猜不回退。"""


@dataclass(frozen=True)
class RuntimeLayout:
    """一个实例在给定 (vllm_config, kv_cache_config) 下的运行时布局描述。"""

    layout_id: str
    shard_id: tuple[int, int, int]
    replicas: int
    tp_size: int
    pp_size: int
    dcp_size: int
    mode: str


def _field(obj: Any, name: str, path: str) -> Any:
    """取必填字段；属性缺位或为 None 都算取不到，报错点明字段路径。"""
    value = getattr(obj, name, None)
    if value is None:
        raise LayoutError(f"布局指纹字段缺失：{path}")
    return value


def _layer_specs(spec: Any) -> tuple[Any, ...]:
    """一个组的逐层规格：``UniformTypeKVCacheSpecs`` 持有逐层字典，其余自身即层规格。"""
    if _vllm_iter_layer_specs is not None:
        return tuple(_vllm_iter_layer_specs(spec))
    nested = getattr(spec, "kv_cache_specs", None)
    if isinstance(nested, Mapping):
        return tuple(nested.values())
    return (spec,)


def _layer_tp_replicas(spec: Any, tp_size: int, dcp_size: int) -> int:
    """单层的副本数（vLLM ``_layer_tp_replicas`` 口径）：非注意力规格或
    ``max_tp_shards`` 未知视为不切分；DCP 分片时 DCP 已把 token 维切开，TP 不再
    产生副本；否则 TP 上每 ``tp_size // max_tp_shards`` 个 rank 持同一份。"""
    max_tp_shards = getattr(spec, "max_tp_shards", None)
    if max_tp_shards is None:
        return 1
    if getattr(spec, "dcp_sharded", False) and dcp_size > 1:
        return 1
    return max(1, tp_size // max_tp_shards)


def tp_replicas(kv_cache_config: Any, tp_size: int, dcp_size: int = 1) -> int:
    """连续持有相同 KV 的 TP rank 数（同一布局内的副本宽度）。"""
    groups = _field(
        kv_cache_config, "kv_cache_groups", "kv_cache_config.kv_cache_groups"
    )
    if _vllm_tp_replicas is not None:
        return int(_vllm_tp_replicas(list(groups), tp_size, dcp_size))
    flat = [
        spec
        for group in groups
        for spec in _layer_specs(
            _field(group, "kv_cache_spec", "kv_cache_groups.kv_cache_spec")
        )
    ]
    if not flat:
        return 1
    # 与 vLLM 同口径：逐层副本数与 tp_size 一起取 gcd。
    return math.gcd(tp_size, *(_layer_tp_replicas(s, tp_size, dcp_size) for s in flat))


def _backend_name(vllm_config: Any) -> str:
    """attention backend 名。引擎把自动选型的最终结果留在运行期，配置对象只保留
    声明，所以声明存在时按声明取值，声明显式为 None（自动选型）记 auto：同一
    (平台, 模型, dtype, block_size) 下自动选型确定，两侧取值仍一致。"""
    attention_config = getattr(vllm_config, "attention_config", None)
    if attention_config is None:
        raise LayoutError("布局指纹字段缺失：attention_config")
    backend = getattr(attention_config, "backend", _UNSET)
    if backend is _UNSET:
        raise LayoutError("布局指纹字段缺失：attention_config.backend")
    if backend is not None:
        return str(getattr(backend, "name", backend))
    per_kind = getattr(attention_config, "backend_per_kind", _UNSET)
    if per_kind is _UNSET:
        raise LayoutError("布局指纹字段缺失：attention_config.backend_per_kind")
    if per_kind:
        return ",".join(
            f"{kind}={getattr(value, 'name', value)}"
            for kind, value in sorted(per_kind.items())
        )
    return "auto"


def _hf_head_dim(hf_config: Any) -> int:
    """head 维度：config.json 直接给出 head_dim 时采用，否则按 hidden_size 与
    num_attention_heads 折算（vLLM 同款口径）。"""
    head_dim = getattr(hf_config, "head_dim", None)
    if head_dim is not None:
        return int(head_dim)
    hidden_size = _field(hf_config, "hidden_size", "model_config.hf_config.hidden_size")
    heads = _field(
        hf_config, "num_attention_heads", "model_config.hf_config.num_attention_heads"
    )
    return int(hidden_size) // int(heads)


def _group_entry(group: Any, index: int) -> dict[str, Any]:
    """一个 kv_cache_group 的排布条目：同组各层的下列字段由 vLLM 合并时保证一致，
    取首层规格代表整组。"""
    layer_names = _field(group, "layer_names", f"kv_cache_groups[{index}].layer_names")
    spec = _field(group, "kv_cache_spec", f"kv_cache_groups[{index}].kv_cache_spec")
    layers = _layer_specs(spec)
    if not layers:
        raise LayoutError(
            f"布局指纹字段缺失：kv_cache_groups[{index}].kv_cache_spec 无逐层规格"
        )
    first = layers[0]
    return {
        "num_layers": len(layer_names),
        "num_kv_heads": _field(
            first, "num_kv_heads", f"kv_cache_groups[{index}].num_kv_heads"
        ),
        "head_size": _field(first, "head_size", f"kv_cache_groups[{index}].head_size"),
        "page_size": _field(
            first, "page_size_bytes", f"kv_cache_groups[{index}].page_size_bytes"
        ),
        # max_tp_shards 与 sliding_window 允许为 null（未知/不用滑窗），
        # null 本身是排布的一部分，参与指纹而不是补全值。
        "max_tp_shards": getattr(first, "max_tp_shards", None),
        "sliding_window": getattr(first, "sliding_window", None),
    }


def _fingerprint_fields(vllm_config: Any, kv_cache_config: Any) -> dict[str, Any]:
    """收齐决定字节排布的字段；取不到即抛 LayoutError，字段名进报错文本。"""
    model_config = _field(vllm_config, "model_config", "model_config")
    cache_config = _field(vllm_config, "cache_config", "cache_config")
    parallel_config = _field(vllm_config, "parallel_config", "parallel_config")
    hf_config = _field(model_config, "hf_config", "model_config.hf_config")
    groups = _field(
        kv_cache_config, "kv_cache_groups", "kv_cache_config.kv_cache_groups"
    )
    return {
        "algo_version": LAYOUT_ALGO_VERSION,
        "model": _field(model_config, "model", "model_config.model"),
        "architectures": _field(
            hf_config, "architectures", "model_config.hf_config.architectures"
        ),
        "num_hidden_layers": _field(
            hf_config, "num_hidden_layers", "model_config.hf_config.num_hidden_layers"
        ),
        "num_attention_heads": _field(
            hf_config,
            "num_attention_heads",
            "model_config.hf_config.num_attention_heads",
        ),
        "num_key_value_heads": _field(
            hf_config,
            "num_key_value_heads",
            "model_config.hf_config.num_key_value_heads",
        ),
        "head_dim": _hf_head_dim(hf_config),
        "dtype": str(_field(model_config, "dtype", "model_config.dtype")),
        "block_size": _field(cache_config, "block_size", "cache_config.block_size"),
        "hash_block_size": _field(
            kv_cache_config, "hash_block_size", "kv_cache_config.hash_block_size"
        ),
        "kv_cache_dtype": str(
            _field(cache_config, "cache_dtype", "cache_config.cache_dtype")
        ),
        "tp_size": int(
            _field(
                parallel_config,
                "tensor_parallel_size",
                "parallel_config.tensor_parallel_size",
            )
        ),
        "pp_size": int(
            _field(
                parallel_config,
                "pipeline_parallel_size",
                "parallel_config.pipeline_parallel_size",
            )
        ),
        "dcp_size": int(
            _field(
                parallel_config,
                "decode_context_parallel_size",
                "parallel_config.decode_context_parallel_size",
            )
        ),
        "attention_backend": _backend_name(vllm_config),
        "kv_cache_groups": [_group_entry(g, i) for i, g in enumerate(groups)],
    }


def derive_layout_id(vllm_config: Any, kv_cache_config: Any) -> str:
    """布局指纹：排布字段的规范化 JSON 取 SHA-256，十六进制前 16 位。"""
    blob = json.dumps(_fingerprint_fields(vllm_config, kv_cache_config), sort_keys=True)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]


def derive_shard_id(
    pp_rank: int, dcp_rank: int, tp_rank: int, replicas: int
) -> tuple[int, int, int]:
    """分片号 ``(pp_rank, dcp_rank, tp_rank // replicas)``：副本 rank 归并到同一 shard。"""
    if replicas < 1:
        raise LayoutError(f"布局指纹字段非法：replicas={replicas}")
    return (pp_rank, dcp_rank, tp_rank // replicas)


def _child_field(child: Any, name: str) -> Any:
    """子连接项取值：vLLM 的 connectors 条目是 dict，也接受配置对象。"""
    if isinstance(child, Mapping):
        return child.get(name)
    return getattr(child, name, None)


def _role_text(value: Any) -> str:
    role = getattr(value, "value", value)
    return str(role or "").lower()


def _nixl_roles(extra_config: Any) -> tuple[bool, bool]:
    """MultiConnector 子项里 Nixl 的角色，返回 (有生产, 有消费)。"""
    producer = False
    consumer = False
    for child in (extra_config or {}).get("connectors", []) or []:
        if not str(_child_field(child, "kv_connector") or "").startswith("Nixl"):
            continue
        role = _role_text(_child_field(child, "kv_role"))
        producer = producer or "producer" in role
        consumer = consumer or "consumer" in role
    return producer, consumer


def _pd_mode(producer: bool, consumer: bool) -> str:
    if producer and consumer:
        return "pd_both"
    if producer:
        return "pd_producer"
    if consumer:
        return "pd_consumer"
    return "unknown"


def detect_runtime_mode(kv_transfer_config: Any, parallel_config: Any) -> str:
    """运行时模式（六档）。

    PD 形态的判据在 Nixl 侧：父项是 MultiConnector 时看子项里 Nixl 的 kv_role，
    父项自身就是 Nixl 时看自身 kv_role；纯 KVFerry（或未配置连接项）形态按 TP
    宽度分单卡与分片。
    """
    connector = str(getattr(kv_transfer_config, "kv_connector", None) or "")
    if connector == "MultiConnector":
        extra = getattr(kv_transfer_config, "kv_connector_extra_config", None) or {}
        return _pd_mode(*_nixl_roles(extra))
    if connector.startswith("Nixl"):
        role = _role_text(getattr(kv_transfer_config, "kv_role", None))
        return _pd_mode("producer" in role, "consumer" in role or "both" in role)
    if connector in ("", "KVFerryConnector"):
        tp_size = int(
            _field(
                parallel_config,
                "tensor_parallel_size",
                "parallel_config.tensor_parallel_size",
            )
        )
        return "single_sharded" if tp_size > 1 else "single_tp1"
    return "unknown"


def describe_runtime(
    vllm_config: Any,
    kv_cache_config: Any,
    rank: tuple[int, int, int] | None = None,
) -> RuntimeLayout:
    """一次拿到布局指纹、副本宽度、分片号与运行时模式。

    rank 为 None 时 shard_id 返回 ``(0, 0, 0)``：调度侧按整请求口径统计，块键的
    分片维度由 worker 侧各自的 rank 填入，调度进程不持分片。
    """
    parallel_config = _field(vllm_config, "parallel_config", "parallel_config")
    tp_size = int(
        _field(
            parallel_config,
            "tensor_parallel_size",
            "parallel_config.tensor_parallel_size",
        )
    )
    pp_size = int(
        _field(
            parallel_config,
            "pipeline_parallel_size",
            "parallel_config.pipeline_parallel_size",
        )
    )
    dcp_size = int(
        _field(
            parallel_config,
            "decode_context_parallel_size",
            "parallel_config.decode_context_parallel_size",
        )
    )
    replicas = tp_replicas(kv_cache_config, tp_size, dcp_size)
    shard_id = (
        (0, 0, 0)
        if rank is None
        else derive_shard_id(rank[0], rank[1], rank[2], replicas)
    )
    return RuntimeLayout(
        layout_id=derive_layout_id(vllm_config, kv_cache_config),
        shard_id=shard_id,
        replicas=replicas,
        tp_size=tp_size,
        pp_size=pp_size,
        dcp_size=dcp_size,
        mode=detect_runtime_mode(
            getattr(vllm_config, "kv_transfer_config", None), parallel_config
        ),
    )
