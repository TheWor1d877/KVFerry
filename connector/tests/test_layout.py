"""布局指纹与分片号推导测试。

不需要 GPU、不需要真权重。kv_cache_config 用 vLLM 真实 dataclass
（``KVCacheConfig`` / ``KVCacheGroupSpec`` / ``FullAttentionSpec`` /
``MLAAttentionSpec``）：副本宽度直接调 vLLM 的 ``kv_cache_groups_tp_replicas``，
它按真实规格类型与字段取值，桩对象过不了这个口径。vllm_config 用
``SimpleNamespace``：真 ``VllmConfig`` 要连带构造二十多个子配置并跑校验
（含 transformers 配置解析与设备探测），而本测试只用到 model / cache /
parallel / attention / kv_transfer 五条配置的若干字段，桩对象依赖更少、
断言更稳，字段取不到的行为也才能按用例逐条摘掉来验证。
"""

from types import SimpleNamespace

import pytest
import torch
from vllm.config.kv_transfer import KVTransferConfig
from vllm.v1.kv_cache_interface import (
    FullAttentionSpec,
    KVCacheConfig,
    KVCacheGroupSpec,
    MLAAttentionSpec,
)

from kvferry_connector.layout import (
    LAYOUT_ALGO_VERSION,
    LayoutError,
    derive_layout_id,
    derive_shard_id,
    describe_runtime,
    detect_runtime_mode,
    tp_replicas,
    worker_rank,
)

BLOCK_SIZE = 16
TP = 8


def _hf_config(**overrides):
    """config.json 的等价物：普通因果注意力模型的排布相关字段。"""
    fields = {
        "architectures": ["LlamaForCausalLM"],
        "num_hidden_layers": 32,
        "num_attention_heads": 32,
        "num_key_value_heads": 8,
        "head_dim": 128,
    }
    fields.update(overrides)
    return SimpleNamespace(**fields)


def _kv_cache_config(spec, layer_count: int = 32, **overrides):
    group = KVCacheGroupSpec(
        layer_names=[f"model.layers.{i}" for i in range(layer_count)],
        kv_cache_spec=spec,
    )
    fields = {
        "num_blocks": 1024,
        "kv_cache_tensors": [],
        "kv_cache_groups": [group],
        "hash_block_size": BLOCK_SIZE,
    }
    fields.update(overrides)
    return KVCacheConfig(**fields)


def _full_attention_spec(tp_size: int = TP, **overrides):
    fields = {
        "block_size": BLOCK_SIZE,
        "num_kv_heads": 8,
        "head_size": 128,
        "dtype": torch.bfloat16,
        # 普通注意力：KV 头按 TP 切开，切满 tp_size 片，无副本。
        "max_tp_shards": tp_size,
    }
    fields.update(overrides)
    return FullAttentionSpec(**fields)


def _mla_spec(tp_size: int = TP):
    return MLAAttentionSpec(
        block_size=64,
        num_kv_heads=1,
        head_size=576,
        dtype=torch.bfloat16,
        # MLA：潜向量不随 TP 切分，max_tp_shards 为 1，TP rank 全是副本。
        max_tp_shards=1,
        cache_dtype_str="auto",
    )


def _vllm_config(
    tp_size: int = TP,
    *,
    dtype: torch.dtype = torch.bfloat16,
    pp_size: int = 1,
    dcp_size: int = 1,
    hf_config=None,
    kv_transfer_config: KVTransferConfig | None = None,
    backend=None,
):
    parallel_config = SimpleNamespace(
        tensor_parallel_size=tp_size,
        pipeline_parallel_size=pp_size,
        decode_context_parallel_size=dcp_size,
    )
    return SimpleNamespace(
        model_config=SimpleNamespace(
            model="/models/Llama-3.1-8B",
            dtype=dtype,
            hf_config=hf_config or _hf_config(),
        ),
        cache_config=SimpleNamespace(block_size=BLOCK_SIZE, cache_dtype="auto"),
        parallel_config=parallel_config,
        attention_config=SimpleNamespace(backend=backend, backend_per_kind={}),
        kv_transfer_config=kv_transfer_config,
    )


# --------------------------------------------------------------- 副本宽度与分片号


@pytest.fixture
def holders_of():
    """字段路径到持有对象的映射，供逐条摘掉字段用。"""

    def resolve(config, kv_cache_config):
        return {
            "model_config": config.model_config,
            "model_config.hf_config": config.model_config.hf_config,
            "cache_config": config.cache_config,
            "parallel_config": config.parallel_config,
            "attention_config": config.attention_config,
            "kv_cache_config": kv_cache_config,
        }

    return resolve


@pytest.mark.parametrize("tp_size", [1, 2, 8])
def test_full_attention_has_no_replicas(tp_size):
    """普通注意力 max_tp_shards == tp_size → 副本宽度 1。"""
    assert tp_replicas(_kv_cache_config(_full_attention_spec(tp_size)), tp_size) == 1


@pytest.mark.parametrize("tp_size", [1, 2, 8])
def test_full_attention_ranks_get_distinct_shard_ids(tp_size):
    """副本宽度 1 时每个 TP rank 的分片号互不相同。"""
    config = _vllm_config(tp_size)
    kv_cache_config = _kv_cache_config(_full_attention_spec(tp_size))
    layout = describe_runtime(config, kv_cache_config)

    shards = {
        describe_runtime(config, kv_cache_config, rank=(0, 0, tp_rank)).shard_id
        for tp_rank in range(tp_size)
    }

    assert layout.replicas == 1
    assert shards == {(0, 0, r) for r in range(tp_size)}


def test_mla_layout_puts_every_rank_on_one_shard():
    """MLA max_tp_shards == 1 → 副本宽度 tp_size → 全部 rank 落同一分片号。"""
    config = _vllm_config(TP)
    kv_cache_config = _kv_cache_config(_mla_spec(), layer_count=32)
    layout = describe_runtime(config, kv_cache_config)

    shards = {
        describe_runtime(config, kv_cache_config, rank=(0, 0, tp_rank)).shard_id
        for tp_rank in range(TP)
    }

    assert layout.replicas == TP
    assert shards == {(0, 0, 0)}


def test_dcp_ranks_stay_in_separate_shards():
    """DCP 切 token 维，分片号带上 dcp_rank，不同 DCP rank 不并入同一 shard。"""
    config = _vllm_config(tp_size=2, dcp_size=2)
    kv_cache_config = _kv_cache_config(_full_attention_spec(2))

    shards = [
        describe_runtime(config, kv_cache_config, rank=(0, d, t)).shard_id
        for d in range(2)
        for t in range(2)
    ]

    assert shards == [(0, 0, 0), (0, 0, 1), (0, 1, 0), (0, 1, 1)]


def test_scheduler_side_shard_id_is_zero():
    """rank 不传时按调度侧口径返回 (0, 0, 0)。"""
    config = _vllm_config(TP)
    kv_cache_config = _kv_cache_config(_full_attention_spec(TP))

    assert describe_runtime(config, kv_cache_config).shard_id == (0, 0, 0)


def test_replicas_must_be_positive():
    with pytest.raises(LayoutError, match="replicas"):
        derive_shard_id(0, 0, 0, 0)


# --------------------------------------------------------------- 布局指纹


def test_layout_id_is_instance_independent():
    """同一模型同一 TP 的两个实例（engine_id 不同）指纹相同。"""
    kv_cache_config = _kv_cache_config(_full_attention_spec(TP))
    first = _vllm_config(
        TP,
        kv_transfer_config=KVTransferConfig(
            kv_connector="KVFerryConnector",
            kv_role="kv_both",
            engine_id="instance-a",
        ),
    )
    second = _vllm_config(
        TP,
        kv_transfer_config=KVTransferConfig(
            kv_connector="KVFerryConnector",
            kv_role="kv_both",
            engine_id="instance-b",
        ),
    )

    assert derive_layout_id(first, kv_cache_config) == derive_layout_id(
        second, kv_cache_config
    )


def test_layout_id_is_stable_within_one_process():
    kv_cache_config = _kv_cache_config(_full_attention_spec(TP))
    config = _vllm_config(TP)

    assert derive_layout_id(config, kv_cache_config) == derive_layout_id(
        config, kv_cache_config
    )


@pytest.mark.parametrize(
    "mutate",
    [
        lambda c: setattr(c.model_config, "dtype", torch.float16),
        lambda c: setattr(c.parallel_config, "tensor_parallel_size", 4),
        lambda c: setattr(c.cache_config, "block_size", 32),
        lambda c: setattr(c.model_config, "model", "/models/Other-8B"),
        lambda c: setattr(c.attention_config, "backend", "TRITON_ATTN"),
    ],
    ids=["dtype", "tp_size", "block_size", "model", "backend"],
)
def test_layout_id_changes_with_layout_field(mutate):
    """改 dtype / TP / 块粒度 / 模型 / 后端声明都会换指纹。"""
    kv_cache_config = _kv_cache_config(_full_attention_spec(TP))
    baseline = derive_layout_id(_vllm_config(TP), kv_cache_config)
    changed = _vllm_config(TP)
    mutate(changed)

    assert derive_layout_id(changed, kv_cache_config) != baseline


def test_layout_id_changes_with_group_spec():
    """KV 头数变化改变排布，指纹不同（副本宽度不受影响的取值）。"""
    base = _kv_cache_config(_full_attention_spec(TP))
    other = _kv_cache_config(_full_attention_spec(TP, num_kv_heads=4))
    config = _vllm_config(TP)

    assert derive_layout_id(config, base) != derive_layout_id(config, other)


def test_layout_id_is_sixteen_hex_chars():
    layout_id = derive_layout_id(
        _vllm_config(TP), _kv_cache_config(_full_attention_spec(TP))
    )

    assert len(layout_id) == 16
    int(layout_id, 16)


def test_algo_version_participates_in_fingerprint(monkeypatch):
    """版本号进字段集：递增即整体换指纹，旧键不会与新键相认。"""
    config = _vllm_config(TP)
    kv_cache_config = _kv_cache_config(_full_attention_spec(TP))
    baseline = derive_layout_id(config, kv_cache_config)
    assert LAYOUT_ALGO_VERSION == 1

    monkeypatch.setattr("kvferry_connector.layout.LAYOUT_ALGO_VERSION", 2)

    assert derive_layout_id(config, kv_cache_config) != baseline


@pytest.mark.parametrize(
    "drop",
    [
        "model_config.model",
        "model_config.hf_config.num_key_value_heads",
        "kv_cache_config.hash_block_size",
        "cache_config.block_size",
        "parallel_config.decode_context_parallel_size",
    ],
)
def test_missing_field_raises_with_field_name(drop, holders_of):
    """任一必填字段取不到即抛 LayoutError，报错文本点明缺哪个字段。"""
    config = _vllm_config(TP)
    kv_cache_config = _kv_cache_config(_full_attention_spec(TP))
    holder_name, _, attr = drop.rpartition(".")
    setattr(holders_of(config, kv_cache_config)[holder_name], attr, None)

    with pytest.raises(LayoutError, match=attr):
        derive_layout_id(config, kv_cache_config)


def test_missing_attention_backend_declaration_raises():
    """attention_config 缺 backend 属性（配置对象本身不完整）同样拒绝启动。"""
    config = _vllm_config(TP)
    kv_cache_config = _kv_cache_config(_full_attention_spec(TP))
    del config.attention_config.backend

    with pytest.raises(LayoutError, match="attention_config.backend"):
        derive_layout_id(config, kv_cache_config)


def test_group_spec_without_head_field_raises():
    """非注意力规格没有 num_kv_heads：指纹拒绝而不是补 0。"""
    spec = SimpleNamespace(block_size=BLOCK_SIZE, page_size_bytes=4096)
    kv_cache_config = _kv_cache_config(spec)

    with pytest.raises(LayoutError, match="num_kv_heads"):
        derive_layout_id(_vllm_config(TP), kv_cache_config)


# --------------------------------------------------------------- 运行时模式


def _multi_connector(children):
    return KVTransferConfig(
        kv_connector="MultiConnector",
        kv_role="kv_both",
        kv_connector_extra_config={"connectors": children},
    )


@pytest.mark.parametrize(
    "kv_transfer_config,tp_size,expected",
    [
        (None, 1, "single_tp1"),
        (None, TP, "single_sharded"),
        (
            KVTransferConfig(kv_connector="KVFerryConnector", kv_role="kv_producer"),
            TP,
            "single_sharded",
        ),
        (
            _multi_connector(
                [
                    {"kv_connector": "KVFerryConnector", "kv_role": "kv_consumer"},
                    {"kv_connector": "NixlConnector", "kv_role": "kv_producer"},
                ]
            ),
            TP,
            "pd_producer",
        ),
        (
            _multi_connector(
                [
                    {"kv_connector": "KVFerryConnector", "kv_role": "kv_producer"},
                    {"kv_connector": "NixlConnector", "kv_role": "kv_consumer"},
                ]
            ),
            TP,
            "pd_consumer",
        ),
        (
            _multi_connector(
                [
                    {"kv_connector": "NixlConnector", "kv_role": "kv_producer"},
                    {"kv_connector": "NixlConnectorKV", "kv_role": "kv_consumer"},
                ]
            ),
            1,
            "pd_both",
        ),
        (
            KVTransferConfig(kv_connector="NixlConnector", kv_role="kv_consumer"),
            1,
            "pd_consumer",
        ),
        (
            _multi_connector(
                [{"kv_connector": "OffloadingConnector", "kv_role": "kv_consumer"}]
            ),
            TP,
            "unknown",
        ),
        (
            KVTransferConfig(kv_connector="SomethingElseConnector", kv_role="kv_both"),
            1,
            "unknown",
        ),
    ],
    ids=[
        "none_tp1",
        "none_tp8",
        "kvferry_tp8",
        "multi_nixl_producer",
        "multi_nixl_consumer",
        "multi_nixl_both",
        "nixl_self_consumer",
        "multi_without_nixl",
        "other_connector",
    ],
)
def test_detect_runtime_mode(kv_transfer_config, tp_size, expected):
    parallel_config = SimpleNamespace(
        tensor_parallel_size=tp_size,
        pipeline_parallel_size=1,
        decode_context_parallel_size=1,
    )

    assert detect_runtime_mode(kv_transfer_config, parallel_config) == expected


def test_describe_runtime_reports_mode():
    """describe_runtime 把模式与并行宽度一并带出。"""
    config = _vllm_config(
        TP,
        kv_transfer_config=_multi_connector(
            [{"kv_connector": "NixlConnector", "kv_role": "kv_consumer"}]
        ),
    )
    kv_cache_config = _kv_cache_config(_full_attention_spec(TP))

    layout = describe_runtime(config, kv_cache_config)

    assert (layout.mode, layout.tp_size, layout.pp_size, layout.dcp_size) == (
        "pd_consumer",
        TP,
        1,
        1,
    )
    assert layout.layout_id


@pytest.mark.parametrize(
    "kv_transfer_config,tp_size,expected",
    [
        (
            _multi_connector(
                [
                    {"kv_connector": "KVFerryConnector", "kv_role": "kv_both"},
                    {"kv_connector": "NixlConnector", "kv_role": "kv_producer"},
                ]
            ),
            1,
            "pd_producer",
        ),
        (
            _multi_connector(
                [
                    {"kv_connector": "KVFerryConnector", "kv_role": "kv_both"},
                    {"kv_connector": "NixlConnector", "kv_role": "kv_producer"},
                ]
            ),
            TP,
            "pd_producer",
        ),
        (
            KVTransferConfig(kv_connector="NixlConnector", kv_role="kv_consumer"),
            1,
            "pd_consumer",
        ),
        (
            KVTransferConfig(kv_connector="NixlConnector", kv_role="kv_consumer"),
            TP,
            "pd_consumer",
        ),
        (
            KVTransferConfig(kv_connector="KVFerryConnector", kv_role="kv_both"),
            1,
            "single_tp1",
        ),
        (
            KVTransferConfig(kv_connector="KVFerryConnector", kv_role="kv_both"),
            TP,
            "single_sharded",
        ),
    ],
    ids=[
        "pd_producer_tp1",
        "pd_producer_tp8",
        "pd_consumer_tp1",
        "pd_consumer_tp8",
        "single_tp1",
        "single_sharded",
    ],
)
def test_detect_runtime_mode_pd_and_single_pool(kv_transfer_config, tp_size, expected):
    """两种 PD 形态与单池两档（D312）：KVFerry 子项 kv_both 不吞掉 Nixl 角色，
    kv_both 的 Nixl 单装两侧都算有。"""
    parallel_config = SimpleNamespace(
        tensor_parallel_size=tp_size,
        pipeline_parallel_size=1,
        decode_context_parallel_size=1,
    )

    assert detect_runtime_mode(kv_transfer_config, parallel_config) == expected


def test_describe_runtime_mode_uses_assembly_config():
    """MultiConnector 子项按父项配置判定（D312）：子项只见自身 kv_both 配置时
    会退成单池档，装配处传入父配置即得 pd_producer。"""
    parent = _multi_connector(
        [
            {"kv_connector": "KVFerryConnector", "kv_role": "kv_both"},
            {"kv_connector": "NixlConnector", "kv_role": "kv_producer"},
        ]
    )
    config = _vllm_config(
        TP,
        kv_transfer_config=KVTransferConfig(
            kv_connector="KVFerryConnector", kv_role="kv_both"
        ),
    )
    kv_cache_config = _kv_cache_config(_full_attention_spec(TP))

    assert describe_runtime(config, kv_cache_config).mode == "single_sharded"
    assert (
        describe_runtime(config, kv_cache_config, transfer_config=parent).mode
        == "pd_producer"
    )


def test_scope_carries_layout_and_zero_shard_on_scheduler():
    """调度侧的块键两段（D312）：布局取指纹，分片取 (0, 0, 0)。"""
    config = _vllm_config(TP)
    kv_cache_config = _kv_cache_config(_full_attention_spec(TP))

    layout = describe_runtime(config, kv_cache_config)

    assert layout.scope.layout_id == layout.layout_id
    assert layout.scope.shard_id == (0, 0, 0)
    key = layout.scope.key("h0")
    assert (key.layout_id, key.shard_id, key.block_hash) == (
        layout.layout_id,
        (0, 0, 0),
        "h0",
    )


@pytest.mark.parametrize(
    "global_rank,tp_size,pp_size,dcp_size,expected",
    [
        # 全局秩按 ExternalDP × DP × PP × PCP × TP 排布，TP 在最内层。
        (0, 2, 1, 1, (0, 0, 0)),
        (1, 2, 1, 1, (0, 0, 1)),
        (2, 2, 2, 1, (1, 0, 0)),
        (3, 2, 2, 1, (1, 0, 1)),
        # DCP 跨 TP：组内下标按 (tp_rank, pcp_rank) 展平后对 dcp_size 取模。
        (1, 2, 1, 2, (0, 1, 1)),
        (3, 2, 2, 2, (1, 1, 1)),
    ],
)
def test_worker_rank_folds_global_rank(
    global_rank, tp_size, pp_size, dcp_size, expected
):
    """worker 侧分片入参按引擎全局秩折算（D312）。"""
    parallel_config = SimpleNamespace(
        rank=global_rank,
        tensor_parallel_size=tp_size,
        pipeline_parallel_size=pp_size,
        decode_context_parallel_size=dcp_size,
    )

    assert worker_rank(parallel_config) == expected


def test_worker_rank_reports_missing_field():
    """秩字段取不到时报出字段名，不猜分片（D312）。"""
    parallel_config = SimpleNamespace(
        tensor_parallel_size=2,
        pipeline_parallel_size=1,
        decode_context_parallel_size=1,
    )

    with pytest.raises(LayoutError, match="parallel_config.rank"):
        worker_rank(parallel_config)


# --------------------------------------------------------------- 布局分片集


def test_shard_set_enumerates_pp_dcp_tp_in_ascending_order():
    """布局分片集按 pp、dcp、tp_shard 三重升序（D312）：2×2×2 得到 8 片，
    本实例分片在集合内的下标即装配偏移下标。"""
    config = _vllm_config(tp_size=2, pp_size=2, dcp_size=2)
    kv_cache_config = _kv_cache_config(_full_attention_spec(2))

    layout = describe_runtime(
        config, kv_cache_config, rank=(1, 1, 1)
    )

    assert layout.shard_count == 8
    assert tuple(layout.shards) == (
        (0, 0, 0),
        (0, 0, 1),
        (0, 1, 0),
        (0, 1, 1),
        (1, 0, 0),
        (1, 0, 1),
        (1, 1, 0),
        (1, 1, 1),
    )
    assert layout.own_shard_index == 7
    # 分片集随 scope 一并带出，查询与装配按同一顺序展开。
    assert layout.scope.shard_set.shards == layout.shards.shards


@pytest.mark.parametrize("tp_size", [2, 8])
def test_shard_set_width_follows_tp_size(tp_size):
    """普通注意力每 TP rank 各成一片：分片数等于 tp_size。"""
    config = _vllm_config(tp_size)
    kv_cache_config = _kv_cache_config(_full_attention_spec(tp_size))

    layout = describe_runtime(config, kv_cache_config, rank=(0, 0, tp_size - 1))

    assert layout.shard_count == tp_size
    assert layout.own_shard_index == tp_size - 1


def test_mla_shard_set_is_single_shard_for_every_rank():
    """MLA 复制布局（replicas=tp_size）全 rank 落同一分片，分片集只有一项；
    每个 rank 的装配下标都是 0，读的是同一份分片块。"""
    config = _vllm_config(TP)
    kv_cache_config = _kv_cache_config(_mla_spec())

    for tp_rank in range(TP):
        layout = describe_runtime(config, kv_cache_config, rank=(0, 0, tp_rank))
        assert layout.shard_count == 1
        assert tuple(layout.shards) == ((0, 0, 0),)
        assert layout.own_shard_index == 0


@pytest.mark.parametrize(
    "spec,tp_size,rank,expected",
    [
        # 普通注意力副本宽度 1：每个 rank 都是自己分片的 owner。
        ("full", 2, (0, 0, 0), True),
        ("full", 2, (0, 0, 1), True),
        # MLA 副本宽度 tp_size：只有组内首个 rank（tp_rank % replicas == 0）落储。
        ("mla", 2, (0, 0, 0), True),
        ("mla", 2, (0, 0, 1), False),
        ("mla", 8, (0, 0, 7), False),
    ],
)
def test_owns_save_only_for_replica_group_leader(spec, tp_size, rank, expected):
    """保存归属（D312）：复制布局同分片字节相同，只由组内首个 rank 落储。"""
    config = _vllm_config(tp_size)
    kv_cache_config = _kv_cache_config(
        _full_attention_spec(tp_size) if spec == "full" else _mla_spec(tp_size)
    )

    layout = describe_runtime(config, kv_cache_config, rank=rank)

    assert layout.owns_save is expected


def test_shards_index_rejects_foreign_shard():
    """分片不在集合内时按布局错误拒绝，不返回 -1 让调用点误算偏移。"""
    config = _vllm_config(2)
    kv_cache_config = _kv_cache_config(_full_attention_spec(2))

    layout = describe_runtime(config, kv_cache_config, rank=(0, 0, 0))

    with pytest.raises(LayoutError, match="分片不在本布局的分片集内"):
        layout.shards.index((0, 0, 2))
