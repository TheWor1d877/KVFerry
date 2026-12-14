"""PD 共存装配级验证（不占 GPU、不起引擎）。

用真实的 MultiConnector + 真实的 KVFerryConnector + 真实的 Nixl push 调度侧
对象，在 ``KVConnectorRole.SCHEDULER`` 上装配 PD 的 P 形态（子项顺序
[KVFerry, Nixl(transfer_mode=push, kv_producer)]）与 D 形态（Nixl push 消费者），
逐条验证接入闸门要证明的三件事：命中由 KVFerry 负责加载；KVFerry 命中的块
包含在推给 D 的那批块里；KVFerry 保存与 Nixl 推送都完成后块才释放。

沿用 integration 目录的 KVFERRY_RUN_E2E 约定；装配级用例不需要 GPU，可用
KVFERRY_PD_ASSEMBLY=1 单独跑。
"""

import hashlib
import os
from types import SimpleNamespace

import pytest
import torch
from vllm.config import KVTransferConfig, VllmConfig
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole
from vllm.distributed.kv_transfer.kv_connector.v1.base import (
    KVConnectorTransferResults,
)
from vllm.distributed.kv_transfer.kv_connector.v1.multi_connector import (
    MultiConnector,
    MultiKVConnectorMetadata,
)
from vllm.distributed.kv_transfer.kv_connector.v1.nixl.connector import (
    NixlPushConnector,
)
from vllm.sampling_params import SamplingParams
from vllm.v1.core.kv_cache_manager import KVCacheBlocks
from vllm.v1.core.kv_cache_utils import KVCacheBlock
from vllm.v1.core.sched.output import CachedRequestData, SchedulerOutput
from vllm.v1.kv_cache_interface import (
    FullAttentionSpec,
    KVCacheConfig,
    KVCacheGroupSpec,
    KVCacheTensor,
)
from vllm.v1.outputs import KVConnectorOutput
from vllm.v1.request import Request, RequestStatus

import kvferry_connector.upstream as upstream
from kvferry_connector.lookup import LookupResult
from kvferry_connector.upstream import AssemblyHub

pytestmark = pytest.mark.skipif(
    os.environ.get("KVFERRY_RUN_E2E") != "1"
    and os.environ.get("KVFERRY_PD_ASSEMBLY") != "1",
    reason="装配级用例不需要 GPU，可用 KVFERRY_PD_ASSEMBLY=1 单独跑"
    "（沿用 integration 目录 KVFERRY_RUN_E2E 的默认跳过约定）",
)

BLOCK_SIZE = 16
LAYER = "model.layers.0.self_attn"
NUM_BLOCKS = 64
NUM_HEADS = 8
HEAD_SIZE = 128
PROMPT_BLOCKS = 4
HIT_BLOCKS = 2
PREFILL_BLOCK_IDS = [5, 6, 7, 8, 9]
DECODE_BLOCK_IDS = [21, 22, 23, 24, 25]
P_ENGINE_ID = "kvferry-pd-p"
D_ENGINE_ID = "kvferry-pd-d"
MODEL_IDENTITY = "Qwen/Qwen3-1.7B@r20261213"


class _FakeLookup:
    """按块哈希集合返回命中，替代存储节点的 lookup 出口。"""

    def __init__(self, found: set[str]) -> None:
        self.found = found
        self.calls: list[list[str]] = []

    def lookup(self, block_hashes):
        hashes = list(block_hashes)
        self.calls.append(hashes)
        return [LookupResult(block_hash=h, found=h in self.found) for h in hashes]


class _DummyFetch:
    """满足命中守卫的接收侧视图占位。"""

    def block_bytes(self) -> int:
        return 4096

    def state(self, request_id: str, block_hash: str) -> str:
        return "pending"

    def data(self, block_hash: str) -> memoryview | None:
        return None


def _model_config() -> SimpleNamespace:
    """布局指纹的模型侧入参（KVFerry 构造期推导 layout_id 需要）。

    取 PD 部署同款 Qwen3-1.7B 的结构字段，不读权重、不碰 GPU。
    """
    return SimpleNamespace(
        model="Qwen/Qwen3-1.7B",
        dtype="bfloat16",
        hf_config=SimpleNamespace(
            architectures=["Qwen3ForCausalLM"],
            num_hidden_layers=28,
            num_attention_heads=16,
            num_key_value_heads=NUM_HEADS,
            head_dim=HEAD_SIZE,
        ),
    )


def _attention_spec() -> FullAttentionSpec:
    return FullAttentionSpec(
        block_size=BLOCK_SIZE,
        num_kv_heads=NUM_HEADS,
        head_size=HEAD_SIZE,
        dtype=torch.bfloat16,
    )


def _kv_cache_config() -> KVCacheConfig:
    spec = _attention_spec()
    page = spec.page_size_bytes
    return KVCacheConfig(
        num_blocks=NUM_BLOCKS,
        kv_cache_tensors=[
            KVCacheTensor(
                size=page * NUM_BLOCKS,
                layers=[LAYER],
                layer_stride=page * NUM_BLOCKS,
                block_stride=page,
            )
        ],
        kv_cache_groups=[KVCacheGroupSpec(layer_names=[LAYER], kv_cache_spec=spec)],
        hash_block_size=BLOCK_SIZE,
    )


def _block_hashes(count: int) -> list[bytes]:
    return [bytes([index]) * 32 for index in range(count)]


def _hit_hashes() -> set[str]:
    # 块 ID 按模型身份命名空间（D313）：查询桩收到的键是命名空间后的 64 hex。
    prefix = f"{MODEL_IDENTITY}\x00".encode()
    return {
        hashlib.sha256(prefix + block_hash).hexdigest()
        for block_hash in _block_hashes(HIT_BLOCKS)
    }


def _pd_request(rid: str, params: dict) -> Request:
    """真实 vLLM Request：prompt 带一个尾 token，命中块不被 D139 留尾截掉。"""
    return Request(
        request_id=rid,
        prompt_token_ids=list(range(PROMPT_BLOCKS * BLOCK_SIZE + 1)),
        sampling_params=SamplingParams(
            max_tokens=2, extra_args={"kv_transfer_params": params}
        ),
        pooling_params=None,
        block_hashes=_block_hashes(PROMPT_BLOCKS),
    )


def _blocks(block_ids: list[int]) -> KVCacheBlocks:
    return KVCacheBlocks(([KVCacheBlock(block_id=i) for i in block_ids],))


def _prefill_completed(request: Request) -> Request:
    request.status = RequestStatus.FINISHED_LENGTH_CAPPED
    request.num_computed_tokens = PROMPT_BLOCKS * BLOCK_SIZE + 1
    return request


def _scheduler_output() -> SchedulerOutput:
    return SchedulerOutput(
        scheduled_new_reqs=[],
        scheduled_cached_reqs=CachedRequestData(
            req_ids=[],
            new_token_ids=[],
            new_block_ids=[],
            num_computed_tokens=[],
            num_output_tokens=[],
        ),
        num_scheduled_tokens={},
        total_num_scheduled_tokens=0,
        scheduled_spec_decode_tokens={},
        scheduled_encoder_inputs={},
        finished_req_ids=set(),
        free_encoder_mm_hashes=[],
    )


def _kvferry_extra() -> dict:
    """KVFerry 子项配置：storage_addr 就绪才会登记保存计划并接管块释放。"""
    return {
        "block_size": BLOCK_SIZE,
        "deadline_ms": 1000,
        "source_node": "node-a",
        "storage_addr": "127.0.0.1:9100",
        "model_identity": MODEL_IDENTITY,
    }


def _prefill_config() -> KVTransferConfig:
    return KVTransferConfig(
        kv_connector="MultiConnector",
        kv_role="kv_both",
        engine_id=P_ENGINE_ID,
        kv_connector_extra_config={
            "connectors": [
                {
                    "kv_connector": "KVFerryConnector",
                    "kv_connector_module_path": "kvferry_connector.upstream",
                    "kv_role": "kv_both",
                    "kv_load_failure_policy": "recompute",
                    "kv_connector_extra_config": _kvferry_extra(),
                },
                {
                    "kv_connector": "NixlConnector",
                    "kv_role": "kv_producer",
                    "kv_connector_extra_config": {"transfer_mode": "push"},
                },
            ]
        },
    )


def _decode_config() -> KVTransferConfig:
    return KVTransferConfig(
        kv_connector="NixlConnector",
        kv_role="kv_consumer",
        engine_id=D_ENGINE_ID,
        kv_connector_extra_config={"transfer_mode": "push"},
    )


def _vllm_config(kv_transfer_config: KVTransferConfig) -> VllmConfig:
    cfg = VllmConfig(kv_transfer_config=kv_transfer_config)
    cfg.model_config = _model_config()
    cfg.cache_config.block_size = BLOCK_SIZE
    cfg.scheduler_config.disable_hybrid_kv_cache_manager = True
    return cfg


def _decode_params(prefill_params: dict) -> dict:
    """路由器口径：D 段用 P 返回的 kv_transfer_params 并强制 do_remote_prefill。"""
    params = dict(prefill_params)
    params["do_remote_prefill"] = True
    params["do_remote_decode"] = False
    return params


def _worker_report(request_ids: set[str]) -> SimpleNamespace:
    """替身 worker 的完成回流：调度角色无 worker，完成信号由 worker 进程产生。"""
    return SimpleNamespace(
        get_transfer_results=lambda: KVConnectorTransferResults(
            finished_sending=set(request_ids)
        ),
        pcp_rank=0,
    )


@pytest.fixture()
def hub(monkeypatch):
    """每用例独立的装配中心：MultiConnector 自建子项，KVFerry 依赖只能预绑进 hub。"""
    fresh = AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", fresh)
    yield fresh
    fresh.reset()


@pytest.fixture()
def prefill_side(hub):
    kv_cache_config = _kv_cache_config()
    page = _attention_spec().page_size_bytes
    hub.bind_worker(
        {LAYER: torch.zeros(NUM_BLOCKS, page, dtype=torch.uint8)},
        kv_cache_config,
    )
    registered: list = []
    hub.bind_transfer(
        registrar=lambda binding: registered.append(binding),
        fetch=_DummyFetch(),
        lookup=_FakeLookup(_hit_hashes()),
    )
    multi = MultiConnector(
        _vllm_config(_prefill_config()),
        KVConnectorRole.SCHEDULER,
        kv_cache_config,
    )
    return SimpleNamespace(
        multi=multi,
        kvferry=multi.sub_connectors[0],
        nixl=multi.sub_connectors[1],
        kv_cache_config=kv_cache_config,
        registered=registered,
    )


@pytest.fixture()
def decode_side(hub):
    return NixlPushConnector(
        _vllm_config(_decode_config()), KVConnectorRole.SCHEDULER, _kv_cache_config()
    )


def test_assembly_order_is_kvferry_then_push_nixl(prefill_side):
    subs = prefill_side.multi.sub_connectors
    assert [type(c).__name__ for c in subs] == ["KVFerryConnector", "NixlPushConnector"]
    assert isinstance(subs[0], upstream.KVFerryConnector)
    assert isinstance(subs[1], NixlPushConnector)
    assert (
        subs[1]._kv_transfer_config.get_from_extra_config("transfer_mode", "pull")
        == "push"
    )
    assert subs[1]._kv_transfer_config.kv_role == "kv_producer"
    assert subs[1].connector_scheduler is not None
    assert subs[1].connector_worker is None
    for connector in subs:
        assert connector.role == KVConnectorRole.SCHEDULER
        assert connector._kv_transfer_config.engine_id == P_ENGINE_ID


def test_hit_attribution_belongs_to_kvferry(prefill_side):
    request = _pd_request("p1", {"do_remote_decode": True})

    assert prefill_side.kvferry.get_num_new_matched_tokens(request, 0) == (
        HIT_BLOCKS * BLOCK_SIZE,
        False,
    )
    assert prefill_side.nixl.get_num_new_matched_tokens(request, 0) == (0, False)

    toks, load_async = prefill_side.multi.get_num_new_matched_tokens(request, 0)
    assert toks == HIT_BLOCKS * BLOCK_SIZE
    assert load_async is False
    assert prefill_side.multi._requests_to_connector["p1"] == 0
    assert prefill_side.registered == []


def test_kvferry_hit_blocks_are_inside_the_blocks_pushed_to_d(prefill_side):
    multi = prefill_side.multi
    request = _pd_request("p2", {"do_remote_decode": True})
    toks, _ = multi.get_num_new_matched_tokens(request, 0)

    multi.update_state_after_alloc(request, _blocks(PREFILL_BLOCK_IDS), toks)

    binding = prefill_side.kvferry._bindings[request.request_id]
    hit_block_ids = {mapping.vllm_block_id for mapping in binding.mappings}
    assert hit_block_ids == set(PREFILL_BLOCK_IDS[:HIT_BLOCKS])
    assert prefill_side.registered == [binding]

    nixl_scheduler = prefill_side.nixl.connector_scheduler
    assert nixl_scheduler._push_pending_registrations == {}
    assert request.request_id in nixl_scheduler._reqs_in_batch

    delay_free, params = multi.request_finished(
        _prefill_completed(request), PREFILL_BLOCK_IDS
    )
    assert delay_free is True

    pushed_to_d = {b for group in params["remote_block_ids"] for b in group}
    registered_by_nixl = {
        b
        for group in nixl_scheduler._finished_request_blocks[request.request_id]
        for b in group
    }
    assert pushed_to_d == set(PREFILL_BLOCK_IDS)
    assert hit_block_ids <= registered_by_nixl


def test_decode_side_registers_blocks_for_the_pushed_tokens(prefill_side, decode_side):
    multi = prefill_side.multi
    p_request = _pd_request("p3", {"do_remote_decode": True})
    toks, _ = multi.get_num_new_matched_tokens(p_request, 0)
    multi.update_state_after_alloc(p_request, _blocks(PREFILL_BLOCK_IDS), toks)
    _, p_params = multi.request_finished(
        _prefill_completed(p_request), PREFILL_BLOCK_IDS
    )

    d_request = _pd_request("d3", _decode_params(p_params))
    d_toks, d_async = decode_side.get_num_new_matched_tokens(d_request, 0)
    assert d_toks == p_params["remote_num_tokens"]
    assert d_async is True

    decode_side.update_state_after_alloc(d_request, _blocks(DECODE_BLOCK_IDS), d_toks)

    registrations = decode_side.connector_scheduler._push_pending_registrations
    registration = registrations[d_request.request_id]
    registered = [b for group in registration["local_block_ids"] for b in group]
    assert registered == DECODE_BLOCK_IDS
    pushed = [b for group in p_params["remote_block_ids"] for b in group]
    assert len(registered) == len(pushed) >= HIT_BLOCKS
    assert registration["remote_engine_id"] == P_ENGINE_ID
    assert registration["decode_engine_id"] == D_ENGINE_ID
    recv_block_ids = decode_side.connector_scheduler._reqs_need_recv[
        d_request.request_id
    ][1]
    assert recv_block_ids == (DECODE_BLOCK_IDS,)


def test_parent_waits_for_both_children_before_freeing(prefill_side):
    multi = prefill_side.multi
    request = _pd_request("p4", {"do_remote_decode": True})
    toks, _ = multi.get_num_new_matched_tokens(request, 0)
    multi.update_state_after_alloc(request, _blocks(PREFILL_BLOCK_IDS), toks)

    delay_free, params = multi.request_finished(
        _prefill_completed(request), PREFILL_BLOCK_IDS
    )
    assert delay_free is True
    assert params["transfer_mode"] == "push"
    assert multi._extra_async_saves == {"p4": 1}
    assert multi.has_pending_push_work() is True

    metadata = multi.build_connector_meta(_scheduler_output())
    assert isinstance(metadata, MultiKVConnectorMetadata)
    assert metadata.extra_async_saves == {"p4": 1}

    prefill_side.kvferry._uploader = SimpleNamespace(take_finished=lambda: set())
    prefill_side.nixl.connector_worker = _worker_report({"p4"})
    multi._extra_async_saves = {"p4": 1}
    half = multi.get_transfer_results({"p4"})
    assert half.finished_sending == set()
    assert multi._extra_async_saves == {}

    multi._extra_async_saves = {"p4": 1}
    prefill_side.kvferry._uploader = SimpleNamespace(take_finished=lambda: {"p4"})
    both = multi.get_transfer_results({"p4"})
    assert both.finished_sending == {"p4"}

    multi.update_connector_output(KVConnectorOutput(finished_sending={"p4"}))
    assert multi.has_pending_push_work() is False


def test_layout_detects_pd_producer(hub):
    layout = pytest.importorskip(
        "kvferry_connector.layout",
        reason="layout.py 由并行代理新增，本用例只引用 detect_runtime_mode",
    )
    config = _vllm_config(_prefill_config())
    mode = layout.detect_runtime_mode(config.kv_transfer_config, config.parallel_config)
    assert mode == "pd_producer"
