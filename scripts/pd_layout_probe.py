#!/usr/bin/env python3
"""布局指纹与分片号推导探针（PD 共存闸门的分片推导判据）。

用 vLLM 真实规格 dataclass 造 TP=2 的普通注意力与 TP=2 的 MLA 两种配置，打印每个
rank 的 layout_id / shard_id / mode，并就地校验两条完成判据：分片不重不漏、MLA 的
TP rank 全归并到同一份数据。不需要 GPU，不需要权重。

用法：python3 scripts/pd_layout_probe.py
"""

import sys
from types import SimpleNamespace

import torch
from vllm.config.kv_transfer import KVTransferConfig
from vllm.v1.kv_cache_interface import (
    FullAttentionSpec,
    KVCacheConfig,
    KVCacheGroupSpec,
    MLAAttentionSpec,
)

sys.path.insert(0, "connector")
from kvferry_connector.layout import describe_runtime  # noqa: E402

BLOCK_SIZE = 16
TP = 2


def _config(spec, *, tp_size=TP, kv_transfer_config=None, model="/models/Probe-8B"):
    group = KVCacheGroupSpec(
        layer_names=[f"model.layers.{i}" for i in range(32)], kv_cache_spec=spec
    )
    kv_cache_config = KVCacheConfig(
        num_blocks=1024,
        kv_cache_tensors=[],
        kv_cache_groups=[group],
        hash_block_size=BLOCK_SIZE,
    )
    vllm_config = SimpleNamespace(
        model_config=SimpleNamespace(
            model=model,
            dtype=torch.bfloat16,
            hf_config=SimpleNamespace(
                architectures=["LlamaForCausalLM"],
                num_hidden_layers=32,
                num_attention_heads=32,
                num_key_value_heads=8,
                head_dim=128,
            ),
        ),
        cache_config=SimpleNamespace(block_size=BLOCK_SIZE, cache_dtype="auto"),
        parallel_config=SimpleNamespace(
            tensor_parallel_size=tp_size,
            pipeline_parallel_size=1,
            decode_context_parallel_size=1,
        ),
        attention_config=SimpleNamespace(backend=None, backend_per_kind={}),
        kv_transfer_config=kv_transfer_config,
    )
    return vllm_config, kv_cache_config


def _mha_spec():
    # 普通注意力：KV 头按 TP 切开，切满 tp_size 片，无副本。
    return FullAttentionSpec(
        block_size=BLOCK_SIZE,
        num_kv_heads=8,
        head_size=128,
        dtype=torch.bfloat16,
        max_tp_shards=TP,
    )


def _mla_spec():
    # MLA：潜向量不随 TP 切分，max_tp_shards=1，TP rank 全是副本。
    return MLAAttentionSpec(
        block_size=64,
        num_kv_heads=1,
        head_size=576,
        dtype=torch.bfloat16,
        max_tp_shards=1,
        cache_dtype_str="auto",
    )


def _pd_producer_config():
    return KVTransferConfig(
        kv_connector="MultiConnector",
        kv_role="kv_both",
        kv_connector_extra_config={
            "connectors": [
                {"kv_connector": "KVFerryConnector", "kv_role": "kv_both"},
                {"kv_connector": "NixlConnector", "kv_role": "kv_producer"},
            ]
        },
    )


def _probe(title, spec, kv_transfer_config=None):
    vllm_config, kv_cache_config = _config(spec, kv_transfer_config=kv_transfer_config)
    rows = [
        describe_runtime(vllm_config, kv_cache_config, rank=(0, 0, tp_rank))
        for tp_rank in range(TP)
    ]
    print(f"[{title}] tp={TP} replicas={rows[0].replicas} mode={rows[0].mode}")
    for tp_rank, row in enumerate(rows):
        print(
            f"  rank={tp_rank} layout_id={row.layout_id} shard_id={row.shard_id} "
            f"mode={row.mode}"
        )
    return rows


def main():
    mha = _probe("普通注意力 TP=2", _mha_spec())
    mla = _probe("MLA TP=2", _mla_spec())
    pd = _probe("PD 生产侧 TP=2", _mha_spec(), _pd_producer_config())

    checks = []
    checks.append(
        (
            "MHA 分片不重不漏",
            {r.shard_id for r in mha} == {(0, 0, r) for r in range(TP)}
            and len({r.shard_id for r in mha}) == TP,
        )
    )
    checks.append(
        (
            "MLA 只映射到一份数据",
            len({r.shard_id for r in mla}) == 1
            and {r.shard_id for r in mla} == {(0, 0, 0)}
            and mla[0].replicas == TP,
        )
    )
    checks.append(("MHA 与 MLA 布局指纹不同", mha[0].layout_id != mla[0].layout_id))
    checks.append(("同布局各 rank 指纹相同", len({r.layout_id for r in mha}) == 1))
    checks.append(("PD 生产侧模式判定", all(r.mode == "pd_producer" for r in pd)))

    print("checks:")
    failed = 0
    for name, ok in checks:
        print(f"  {'PASS' if ok else 'FAIL'} {name}")
        failed += 0 if ok else 1
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
