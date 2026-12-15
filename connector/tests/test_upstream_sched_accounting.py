"""引擎调度层 num_computed_tokens 记账回归（D137/D138，实现缺口1）。

覆盖 connector 命中幂等回放与 vLLM 调度层记账的交互，而不只测 fetch 层假实现：
复用真实 ``KVFerryConnector``（SCHEDULER 角色）与真实 vLLM ``Request``，用一个最小
调度记账器复刻 ``vllm/v1/core/sched/scheduler.py:1259`` 的断言

    num_computed_tokens = num_new_local_computed_tokens + num_external_computed_tokens
    assert num_computed_tokens <= request.num_tokens

历史缺陷：async（no-layered，D137）主干形态下请求长时间停留在 WAITING_FOR_REMOTE_KVS，
本地已计算前缀在再次调度时可能已推进（热态共享前缀被补齐、装配部分失败回滚等）。旧实现
的幂等回放恒返回建绑时（旧 start_block）的 external_tokens，与推进后的本地前缀重复记账，
local + external 超过 num_tokens，触发引擎调度断言崩溃（engine-8000.log 12-02 13:25:57）。

这些用例全部在 CPU 上运行，不依赖 GPU、不依赖真实 vLLM 服务。
"""

from types import SimpleNamespace

import pytest
import torch
from vllm.config.kv_transfer import KVTransferConfig
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole
from vllm.sampling_params import SamplingParams
from vllm.v1.core.kv_cache_manager import KVCacheBlocks
from vllm.v1.core.kv_cache_utils import KVCacheBlock
from vllm.v1.request import Request

import kvferry_connector.upstream as upstream
from kvferry_connector.lookup import LookupResult
from kvferry_connector.upstream import AssemblyHub, KVFerryConnector

BLOCK_SIZE = 4
NUM_BLOCKS = 56


class FakeLookup:
    def __init__(self, found: set[str]) -> None:
        self.found = found
        self.calls = 0

    def lookup(self, block_hashes):
        self.calls += 1
        return [LookupResult(block_hash=h, found=h in self.found) for h in block_hashes]


class FailingLookup:
    def __init__(self) -> None:
        self.calls = 0

    def lookup(self, block_hashes):
        self.calls += 1
        raise RuntimeError("lookup unavailable")


class _DummyFetch:
    def block_bytes(self) -> int:
        return 64

    def state(self, request_id: str, block_hash: str) -> str:
        return "pending"

    def data(self, block_hash: str):
        return None


def _hashes(count: int) -> list[bytes]:
    return [bytes([index]) * 32 for index in range(count)]


def _real_blocks(block_ids: list[int]) -> KVCacheBlocks:
    return KVCacheBlocks(([KVCacheBlock(block_id=b) for b in block_ids],))


def _real_request(request_id: str, hashes: list[bytes]) -> Request:
    return Request(
        request_id=request_id,
        prompt_token_ids=list(range(len(hashes) * BLOCK_SIZE)),
        sampling_params=SamplingParams(max_tokens=2),
        pooling_params=None,
        block_hashes=list(hashes),
    )


def _arm_hub(hub: AssemblyHub, lookup) -> None:
    hub.bind_worker(
        {"layer0": torch.zeros(8, 64, dtype=torch.uint8)},
        SimpleNamespace(
            num_blocks=8,
            kv_cache_tensors=[
                SimpleNamespace(
                    layers=["layer0"],
                    offset=0,
                    layer_stride=8 * 64,
                    block_stride=64,
                )
            ],
        ),
    )
    hub.bind_transfer(
        registrar=lambda binding: None, fetch=_DummyFetch(), lookup=lookup
    )


def _make_connector(
    found: set[str], *, layered: bool, lookup=None
) -> KVFerryConnector:
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config={
            "deadline_ms": 1000,
            "block_size": BLOCK_SIZE,
            "layered_prefill_enabled": layered,
            "model_identity": "Qwen/Qwen3-1.7B@r20261213",
        },
    )
    return KVFerryConnector(
        SimpleNamespace(
            kv_transfer_config=cfg,
            cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
        ),
        KVConnectorRole.SCHEDULER,
        None,
        lookup=lookup or FakeLookup(found),
        block_size=BLOCK_SIZE,
        hash_to_id=upstream._hash_to_text,
    )


def _schedule_accounting(
    local_tokens: int, external_tokens: int, num_tokens: int
) -> None:
    """复刻 vLLM scheduler.py:1259 的记账断言（引擎调度层交互口径）。"""
    num_computed_tokens = local_tokens + external_tokens
    assert num_computed_tokens <= num_tokens, (
        f"调度层记账越界：local={local_tokens} + external={external_tokens} "
        f"= {num_computed_tokens} > num_tokens={num_tokens}"
    )


@pytest.fixture()
def hub(monkeypatch):
    fresh = AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", fresh)
    yield fresh
    fresh.reset()


def test_async_replay_realigns_advanced_local_prefix(hub):
    """async(no-layered) 幂等回放按推进后的本地前缀前移裁剪，记账不越界。"""
    hashes = _hashes(NUM_BLOCKS)
    found = {h.hex() for h in hashes}
    _arm_hub(hub, FakeLookup(found))
    connector = _make_connector(found, layered=False)
    request = _real_request("r1", hashes)
    num_tokens = request.num_tokens  # 56 * 4 = 224

    local0 = 25 * BLOCK_SIZE
    ext0, is_async0 = connector.get_num_new_matched_tokens(request, local0)
    assert is_async0 is True
    # D139 外部命中留尾：命中 31 块按 remaining-1 截为 30 块，尾块留给本地 prefill。
    assert ext0 == (NUM_BLOCKS - 25 - 1) * BLOCK_SIZE
    _schedule_accounting(local0, ext0, num_tokens)

    # 本地前缀推进到 31 块后再次查询：命中窗口前移裁剪到 31..54（24 块，含留尾）。
    local1 = 31 * BLOCK_SIZE
    ext1, is_async1 = connector.get_num_new_matched_tokens(request, local1)
    assert is_async1 is True
    assert ext1 == (NUM_BLOCKS - 31 - 1) * BLOCK_SIZE
    _schedule_accounting(local1, ext1, num_tokens)


def test_async_replay_covered_by_local_returns_zero(hub):
    """本地前缀已覆盖整个命中窗口时按已结算返回 0，不重复记账。"""
    hashes = _hashes(NUM_BLOCKS)
    found = {h.hex() for h in hashes}
    _arm_hub(hub, FakeLookup(found))
    connector = _make_connector(found, layered=False)
    request = _real_request("r1", hashes)

    local0 = 25 * BLOCK_SIZE
    ext0, _ = connector.get_num_new_matched_tokens(request, local0)
    assert ext0 > 0

    # 本地前缀推进到命中窗口之外（56 块全命中）：外部无剩余。
    local_full = NUM_BLOCKS * BLOCK_SIZE
    ext_full, is_async_full = connector.get_num_new_matched_tokens(request, local_full)
    assert (ext_full, is_async_full) == (0, False)
    _schedule_accounting(local_full, ext_full, request.num_tokens)


def test_async_failed_load_settles_before_requery(hub):
    """worker 上报取回失败后 binding 落终态，重算再查询返回 0（引擎门禁交互）。"""
    hashes = _hashes(NUM_BLOCKS)
    found = {h.hex() for h in hashes}
    _arm_hub(hub, FakeLookup(found))
    connector = _make_connector(found, layered=False)
    request = _real_request("r1", hashes)

    ext0, _ = connector.get_num_new_matched_tokens(request, 25 * BLOCK_SIZE)
    # 调度器完成块槽位分配 → binding 进入 TRANSFERRING（真实引擎调度顺序）。
    connector.update_state_after_alloc(
        request, _real_blocks(list(range(NUM_BLOCKS))), ext0
    )
    assert connector._bindings["r1"].phase is upstream.BindingPhase.TRANSFERRING
    # 模拟调度器消费 worker 回流的失败上报（finished/failed_recving 同集合）。
    connector.update_connector_output(
        SimpleNamespace(
            finished_recving={"r1"},
            failed_recving={"r1"},
            invalid_block_ids=set(),
        )
    )
    ext, is_async = connector.get_num_new_matched_tokens(request, 31 * BLOCK_SIZE)
    assert (ext, is_async) == (0, False)


def test_layered_hit_sync_release_within_num_tokens(hub):
    """layered(同步放行) 命中返回 load_async=False；推进后再查询记账仍不越界。"""
    hashes = _hashes(NUM_BLOCKS)
    found = {h.hex() for h in hashes}
    _arm_hub(hub, FakeLookup(found))
    connector = _make_connector(found, layered=True)
    request = _real_request("r1", hashes)

    local0 = 25 * BLOCK_SIZE
    ext0, is_async0 = connector.get_num_new_matched_tokens(request, local0)
    assert is_async0 is False
    _schedule_accounting(local0, ext0, request.num_tokens)

    local1 = 31 * BLOCK_SIZE
    ext1, is_async1 = connector.get_num_new_matched_tokens(request, local1)
    assert is_async1 is False
    _schedule_accounting(local1, ext1, request.num_tokens)


def _found_without(hashes: list[bytes], missing: set[int]) -> set[str]:
    return {
        block_hash.hex()
        for index, block_hash in enumerate(hashes)
        if index not in missing
    }


def test_non_contiguous_alloc_skips_missing_blocks(hub):
    """块位图带空洞时，只映射驻留块，缺失块不进 mappings（D263）。"""
    hashes = _hashes(NUM_BLOCKS)
    found = _found_without(hashes, {2})
    _arm_hub(hub, FakeLookup(found))
    connector = _make_connector(found, layered=True)
    request = _real_request("r1", hashes)

    external, _ = connector.get_num_new_matched_tokens(request, 0)
    assert external == (NUM_BLOCKS - 1) * BLOCK_SIZE
    _schedule_accounting(0, external, request.num_tokens)

    connector.update_state_after_alloc(
        request, _real_blocks(list(range(NUM_BLOCKS))), external
    )
    binding = connector._bindings["r1"]
    sequences = [mapping.block_seq for mapping in binding.mappings]
    assert 2 not in sequences
    assert sequences == [index for index in range(NUM_BLOCKS) if index != 2]
    assert binding.phase is upstream.BindingPhase.TRANSFERRING


def test_non_contiguous_prefill_tokens_equal_missing_tokens(hub):
    """prefill token 数等于缺失块 token 数，external + prefill 正好覆盖请求。"""
    hashes = _hashes(NUM_BLOCKS)
    found = _found_without(hashes, {2})
    _arm_hub(hub, FakeLookup(found))
    connector = _make_connector(found, layered=True)
    request = _real_request("r1", hashes)

    external, _ = connector.get_num_new_matched_tokens(request, 0)
    prefill_tokens = request.num_tokens - external
    assert prefill_tokens == 1 * BLOCK_SIZE
    _schedule_accounting(0, external, request.num_tokens)


def test_non_contiguous_replay_is_idempotent(hub):
    """同一前缀重复查询不再扫存储，回放建绑时的 external 与位图版本。"""
    hashes = _hashes(NUM_BLOCKS)
    found = _found_without(hashes, {2})
    lookup = FakeLookup(found)
    _arm_hub(hub, lookup)
    connector = _make_connector(found, layered=True, lookup=lookup)
    request = _real_request("r1", hashes)

    external0, _ = connector.get_num_new_matched_tokens(request, 0)
    binding = connector._bindings["r1"]
    version = binding.bitmap_version
    external1, _ = connector.get_num_new_matched_tokens(request, 0)

    assert external1 == external0
    assert lookup.calls == 1
    assert connector._bindings["r1"] is binding
    assert binding.bitmap_version == version


def test_non_contiguous_failed_lookup_returns_zero(hub):
    """查询失败按全未命中回切重算，返回 0 且位图版本计数不推进。"""
    hashes = _hashes(NUM_BLOCKS)
    lookup = FailingLookup()
    _arm_hub(hub, FakeLookup(set()))
    connector = _make_connector(set(), layered=True, lookup=lookup)
    request = _real_request("r1", hashes)
    before = connector._bitmap_counter.current()

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    assert lookup.calls == 1
    assert connector.get_non_contiguous_hit("r1") is None
    assert connector._bitmap_counter.current() == before
