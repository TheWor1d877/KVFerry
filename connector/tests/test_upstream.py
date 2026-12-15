"""上游适配器测试。

request 与 blocks 用真实 vLLM 结构（v1.request.Request、KVCacheBlocks、
KVCacheBlock），验证命中守卫、幂等登记、块槽位映射、meta 装配计划下发、
worker 装配与失败回流。不启动 GPU 之外的真实引擎，clock 与 lookup 都注入。
"""

import hashlib
import json
import logging
import pickle
import time
from types import SimpleNamespace

import pytest
import torch
from vllm.config.kv_transfer import KVTransferConfig
from vllm.distributed.kv_transfer.kv_connector.factory import KVConnectorFactory
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole
from vllm.sampling_params import SamplingParams
from vllm.v1.core.kv_cache_manager import KVCacheBlocks
from vllm.v1.core.kv_cache_utils import KVCacheBlock
from vllm.v1.request import Request

import kvferry_connector.upstream as upstream
from kvferry_connector import decision_pb2, storage_pb2
from kvferry_connector.conn import StepStatsHub
from kvferry_connector.decision import DecisionClient
from kvferry_connector.layout import BlockKey, BlockKeyScope, LayoutError
from kvferry_connector.lookup import LookupResult
from kvferry_connector.path import RdmaUnavailable
from kvferry_connector.rdma import StagingReceiptClient
from kvferry_connector.report import (
    FETCH_FAILURE_KIND_BINDING_FAILED,
    FETCH_FAILURE_KIND_DEADLINE_MISSED,
    FETCH_FAILURE_KIND_OTHER,
    FETCH_FAILURE_KIND_WORKER_REPORT_FAILED,
    FETCH_STATUS_FAILED,
)
from kvferry_connector.scheduler import AbortEvent, RequestDoneEvent
from kvferry_connector.upstream import (
    AssemblyHub,
    Binding,
    BindingPhase,
    KVFerryConnector,
    SchedulerRegistrar,
)

BLOCK_SIZE = 4
MODEL_IDENTITY = "Qwen/Qwen3-1.7B@r20261213"

# 块键两段（D312）：决策查询与保留查询按它与逐块三段键同序展开。
SCOPE = BlockKeyScope("0123456789abcdef", (0, 0, 0))


class FakeClock:
    """可手动推进的单调时钟，返回毫秒。"""

    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


class FakeLookup:
    """按块哈希集合返回命中；记录调用参数供断言。"""

    def __init__(self, found: set[str], *, all_when_empty: bool = False) -> None:
        self.found = found
        self.all_when_empty = all_when_empty
        self.calls: list[list[str]] = []

    def lookup(self, block_hashes):
        hashes = list(block_hashes)
        self.calls.append(hashes)
        if self.all_when_empty and not self.found:
            return [LookupResult(block_hash=h, found=True) for h in hashes]
        return [LookupResult(block_hash=h, found=h in self.found) for h in hashes]


def _hashes(count: int) -> list[bytes]:
    return [bytes([index]) * 32 for index in range(count)]


def _real_request(request_id: str, hashes: list[bytes]) -> Request:
    """构造真实 vLLM Request：prompt 覆盖全部哈希块并带一个尾 token。

    D139 留尾按 (remaining - 1) // block_size 截断，尾块交本地 prefill；
    prompt 恰好整块对齐时会把命中截短一块（单块命中截成全 miss），真实
    请求几乎总带非对齐尾部，构造带一个尾 token 保持全命中语义。
    """
    return Request(
        request_id=request_id,
        prompt_token_ids=list(range(len(hashes) * BLOCK_SIZE + 1)),
        sampling_params=SamplingParams(max_tokens=2),
        pooling_params=None,
        block_hashes=list(hashes),
    )


def _real_blocks(block_ids: list[int]) -> KVCacheBlocks:
    """构造真实 KVCacheBlocks：单组，块序即传入顺序。"""
    return KVCacheBlocks(([KVCacheBlock(block_id=block_id) for block_id in block_ids],))


@pytest.fixture()
def hub(monkeypatch):
    """每个用例独立的进程内装配中心，避免跨用例污染。"""
    fresh = AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", fresh)
    yield fresh
    fresh.reset()


class _DummyFetch:
    """守卫测试用的占位接收侧视图。"""

    def block_bytes(self) -> int:
        return 64

    def state(self, request_id: str, block_hash: str) -> str:
        return "pending"

    def data(self, block_hash: str) -> memoryview | None:
        return None


def _arm_hub(
    hub: AssemblyHub,
    *,
    registrar=None,
    fetch=None,
    lookup=None,
    num_blocks: int = 8,
    block_span: int = 64,
) -> None:
    """把装配链路接齐：worker 侧 HBM 用 uint8 张量，块字节与 block_span 一致。"""
    hub.bind_worker(
        {"layer0": torch.zeros(num_blocks, block_span, dtype=torch.uint8)},
        SimpleNamespace(
            num_blocks=num_blocks,
            kv_cache_tensors=[
                SimpleNamespace(
                    layers=["layer0"],
                    offset=0,
                    layer_stride=num_blocks * block_span,
                    block_stride=block_span,
                )
            ],
        ),
    )
    hub.bind_transfer(registrar=registrar, fetch=fetch or _DummyFetch(), lookup=lookup)


def _make_connector(
    found: set[str],
    *,
    kv_cache_config: object = None,
    block_size: int = BLOCK_SIZE,
    deadline_ms: int = 1000,
    clock=None,
    decide=None,
    deadline_provider=None,
    registrar=None,
    lookup=None,
    decision=None,
    report=None,
    stats=None,
    extra: dict | None = None,
    hash_to_id=upstream._hash_to_text,
) -> tuple[KVFerryConnector, FakeLookup | None]:
    extra_cfg = {
        "deadline_ms": deadline_ms,
        "block_size": block_size,
        "model_identity": MODEL_IDENTITY,
    }
    if extra:
        extra_cfg.update(extra)
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config=extra_cfg,
    )
    vllm_config = SimpleNamespace(
        kv_transfer_config=cfg,
        cache_config=SimpleNamespace(block_size=block_size),
    )
    fake_lookup = None
    if lookup is None:
        fake_lookup = FakeLookup(found)
        lookup = fake_lookup
    connector = KVFerryConnector(
        vllm_config,
        KVConnectorRole.SCHEDULER,
        kv_cache_config,
        lookup=lookup,
        decision=decision,
        report=report,
        decide=decide,
        deadline_provider=deadline_provider,
        registrar=registrar,
        clock=clock,
        stats=stats,
        block_size=block_size,
        hash_to_id=hash_to_id,
    )
    return connector, fake_lookup


# --------------------------------------------------------------- 命中守卫


def test_step_interval_only_counts_consecutive_decode_steps(hub):
    """步时间只取连续纯 decode 步（D212）：prefill 步或混批步不喂窗，跨越
    prefill 步后的第一个 decode 步也不出读数，避免把 prefill 计算时间算成
    decode 变慢。"""
    clock = FakeClock(1000)
    connector, _ = _make_connector(
        set(), clock=clock, extra={"step_stats_enabled": False}
    )
    reporter = connector._hook_reporter
    reporter.on_step(decode_batch=4, prefill_tokens=0)
    assert connector._step_interval_s() is None  # 首拍无前值
    clock.advance(10)
    reporter.on_step(decode_batch=4, prefill_tokens=0)
    assert connector._step_interval_s() == pytest.approx(0.01)

    clock.advance(100)
    reporter.on_step(decode_batch=0, prefill_tokens=512)
    assert connector._step_interval_s() is None  # 本拍是 prefill 步
    clock.advance(10)
    reporter.on_step(decode_batch=4, prefill_tokens=0)
    assert connector._step_interval_s() is None  # 上一拍不是 decode
    clock.advance(10)
    reporter.on_step(decode_batch=4, prefill_tokens=0)
    assert connector._step_interval_s() == pytest.approx(0.01)


def test_num_layers_uses_block_bytes_divisibility(hub):
    """层数推导的整除判据用块字节（D148）：hash_block_size 是命中粒度（令牌
    数），与层数不整除时不降级整块交付。"""
    layers = [f"layer{i}" for i in range(28)]
    kv_cache_config = SimpleNamespace(
        num_blocks=8,
        hash_block_size=BLOCK_SIZE,
        kv_cache_tensors=[
            SimpleNamespace(
                layers=layers,
                offset=0,
                layer_stride=8 * 64,
                block_stride=64,
            )
        ],
    )
    connector, _ = _make_connector(
        set(),
        kv_cache_config=kv_cache_config,
        extra={"layered_prefill_enabled": True},
    )

    assert connector._num_layers == 28


def test_block_offsets_fall_back_to_transfer_engine(hub):
    """单进程引擎把接收视图换成共享区视图后，调度侧槽偏移仍从传输引擎读。"""
    connector, _ = _make_connector(set(), kv_cache_config=None)
    block_hash = _hashes(1)[0].hex()
    connector._fetch = _DummyFetch()
    connector._transfer_engine = SimpleNamespace(
        received_offset=lambda key: 128 if key == block_hash else None
    )

    assert connector._block_offsets_of((block_hash, "missing")) == (128, -1)


def test_inflight_bytes_falls_back_to_transfer_engine(hub):
    """接收视图无速率出口时，在途速率从同进程传输引擎读，决策侧不再恒收 0。"""
    connector, _ = _make_connector(set(), kv_cache_config=None)
    connector._fetch = _DummyFetch()
    connector._transfer_engine = SimpleNamespace(inflight_bytes_per_ms=lambda: 42)

    assert connector._inflight_bytes_per_ms() == 42


def test_queue_length_defaults_to_scheduler_backlog_blocks(hub):
    """期限等待项的队列长度取调度器积压块数（待发块数加在飞块数，D212）：
    传输未装配返回 0，登记调度器后随积压块数变化；档位回路的在飞块数走
    同一延迟解析。"""
    connector, _ = _make_connector(set(), kv_cache_config=None)
    assert connector._queue_length() == 0
    scheduler = SimpleNamespace(
        pending_block_count=lambda: 7,
        inflight_block_count=lambda: 3,
        full_cap=lambda: 73,
    )
    hub.note_transfer_scheduler(scheduler)
    assert connector._queue_length() == 10
    assert upstream._DeferredGearScheduler(hub).inflight_blocks() == 3


def test_guard_blocks_hit_without_registrar(hub):
    request = _real_request("r1", _hashes(2))
    connector, _ = _make_connector(set(), kv_cache_config=None)

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)


def test_guard_blocks_hit_without_fetch(hub):
    hub.bind_transfer(registrar=lambda binding: None)
    request = _real_request("r1", _hashes(2))
    connector, _ = _make_connector(set(), kv_cache_config=None)

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)


def test_guard_blocks_hit_without_worker_binding(hub):
    hub.bind_transfer(registrar=lambda binding: None, fetch=_DummyFetch())
    request = _real_request("r1", _hashes(2))
    connector, _ = _make_connector(set(), kv_cache_config=None)

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)


def test_guard_blocks_hit_for_multi_group(hub):
    _arm_hub(hub, registrar=lambda binding: None)
    groups = SimpleNamespace()
    kv_cache_config = SimpleNamespace(
        kv_cache_groups=[groups, groups], hash_block_size=BLOCK_SIZE
    )
    request = _real_request("r1", _hashes(2))
    connector, _ = _make_connector(set(), kv_cache_config=kv_cache_config)

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)


def test_hit_works_when_assembly_is_ready(hub):
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    connector, _ = _make_connector(set(keys), kv_cache_config=None)
    request = _real_request("r1", hashes)

    tokens, is_async = connector.get_num_new_matched_tokens(request, 0)

    assert (tokens, is_async) == (8, False)  # D112 层间流水同步放行口径


# --------------------------------------------------------------- 幂等与登记


def test_lookup_is_idempotent_per_request(hub):
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(3)
    keys = [h.hex() for h in hashes]
    connector, lookup = _make_connector(set(keys), kv_cache_config=None)
    request = _real_request("r1", hashes)

    first = connector.get_num_new_matched_tokens(request, 0)
    second = connector.get_num_new_matched_tokens(request, 0)

    assert first == (12, False)  # D112 层间流水同步放行口径
    assert second == first
    # 重复查询不重复发 lookup（D57 一次请求一次批量查询）。
    assert len(lookup.calls) == 1


class _TickRecordingFetch(_DummyFetch):
    """记录 tick 驱动次数的接收侧视图。"""

    def __init__(self) -> None:
        self.ticks: list[int] = []

    def tick(self) -> None:
        self.ticks.append(1)


def test_gate_async_query_drives_scheduler_tick(hub):
    """门禁形态（D137 async 口径）命中请求停在 WAITING_FOR_REMOTE_KVS，
    不进 prefill 批次，worker 侧 start_load_kv 的每步 tick 驱动不会发生；
    调度器每步扫描 WAITING 请求必经 get_num_new_matched_tokens，在此驱动
    传输调度器 tick（出队与期限判定不因门禁停滞，R41）。"""
    fetch = _TickRecordingFetch()
    _arm_hub(hub, registrar=lambda binding: None, fetch=fetch)
    hashes = _hashes(3)
    keys = [h.hex() for h in hashes]
    connector, _ = _make_connector(
        set(keys),
        kv_cache_config=None,
        extra={"layered_prefill_enabled": False},
    )
    request = _real_request("r1", hashes)

    tokens, is_async = connector.get_num_new_matched_tokens(request, 0)

    assert (tokens, is_async) == (12, True)
    assert len(fetch.ticks) == 1
    # 门禁期每步重复查询（幂等回放）同样驱动。
    connector.get_num_new_matched_tokens(request, 0)
    assert len(fetch.ticks) == 2


def test_gate_query_without_tick_view_noop(hub):
    """接收侧视图无 tick（主干形态占位视图）时驱动静默跳过，查询口径不变。"""
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    connector, _ = _make_connector(
        set(keys),
        kv_cache_config=None,
        extra={"layered_prefill_enabled": False},
    )
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (8, True)


def test_transfer_registration_happens_in_update_state(hub):
    registrations: list[Binding] = []
    _arm_hub(hub, registrar=registrations.append)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    connector, _ = _make_connector(set(keys), kv_cache_config=None)
    request = _real_request("r1", hashes)

    connector.get_num_new_matched_tokens(request, 0)

    # 候选阶段不登记传输，等块槽位确认后才登记。
    assert registrations == []
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)

    assert len(registrations) == 1
    binding = connector._bindings["r1"]
    assert binding.phase is BindingPhase.TRANSFERRING
    assert [m.vllm_block_id for m in binding.mappings] == [7, 8]


def test_update_state_zero_external_clears_pending(hub):
    registrations: list[Binding] = []
    _arm_hub(hub, registrar=registrations.append)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    connector, _ = _make_connector(set(keys), kv_cache_config=None)
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)

    # 上游回退（partial_tail 分支）：清理登记，不产孤儿传输。
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 0)

    assert "r1" not in connector._bindings
    assert registrations == []
    # 回退后再次查询按新查询处理。
    tokens, is_async = connector.get_num_new_matched_tokens(request, 0)
    assert (tokens, is_async) == (8, False)  # D112 层间流水同步放行口径


def test_settled_request_does_not_hit_again(hub):
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    connector, _ = _make_connector(set(keys), kv_cache_config=None)
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)

    # worker 上报取回失败：binding 落终态，重算请求不再外部命中。
    connector.update_connector_output(
        SimpleNamespace(finished_recving={"r1"}, failed_recving={"r1"})
    )
    assert connector._bindings["r1"].phase is BindingPhase.FAILED

    # 一次请求只给一次外部取回机会，重算走本地计算。
    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)


def test_update_state_maps_with_real_block_seq(hub):
    registrations: list[Binding] = []
    _arm_hub(hub, registrar=registrations.append)
    hashes = _hashes(4)
    keys = [h.hex() for h in hashes]
    connector, _ = _make_connector(set(keys), kv_cache_config=None)
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, BLOCK_SIZE)

    connector.update_state_after_alloc(request, _real_blocks([50, 51, 52, 53]), 12)

    binding = connector._bindings["r1"]
    assert [m.vllm_block_id for m in binding.mappings] == [51, 52, 53]
    assert [m.block_seq for m in binding.mappings] == [1, 2, 3]
    assert [m.block_hash for m in binding.mappings] == keys[1:]


def test_update_state_seq_mismatch_fails_without_tail_guess(hub):
    hashes = _hashes(4)
    keys = [h.hex() for h in hashes]
    _arm_hub(hub, registrar=lambda binding: None)
    connector, _ = _make_connector(set(keys), kv_cache_config=None)
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, BLOCK_SIZE)

    # 上游只给了 2 个块槽位而命中计划要 3 个：不猜测尾部，按失败处理。
    connector.update_state_after_alloc(request, _real_blocks([50, 51]), 12)

    binding = connector._bindings["r1"]
    assert binding.phase is BindingPhase.FAILED
    assert binding.mappings == []
    assert binding.done_event is not None
    assert binding.done_event.failed_block_ids == frozenset(keys[1:])
    assert binding.done_event.prefix_depth == 0


# --------------------------------------------------------------- meta 下发


def test_build_meta_carries_load_plan(hub):
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    connector, _ = _make_connector(set(keys), kv_cache_config=None)
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)

    meta = connector.build_connector_meta(None)

    assert len(meta.loads) == 1
    plan = meta.loads[0]
    assert plan.request_id == "r1"
    assert plan.block_hashes == tuple(keys)
    assert plan.vllm_block_ids == (7, 8)
    assert plan.done is False
    # meta 可 pickle：多进程走 SchedulerOutput 通道。
    restored = pickle.loads(pickle.dumps(meta))
    assert restored.loads[0] == plan


def test_build_meta_carries_done_state_after_d61(hub):
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    connector, _ = _make_connector(set(keys), kv_cache_config=None)
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)
    connector.on_request_done(
        RequestDoneEvent(
            request_id="r1",
            completed_block_ids=frozenset(keys[:1]),
            failed_block_ids=frozenset(keys[1:]),
            prefix_depth=1,
            transferred_bytes=4,
        )
    )

    meta = connector.build_connector_meta(None)

    plan = meta.loads[0]
    assert plan.done is True
    assert plan.failed_hashes == (keys[1],)
    assert plan.vllm_block_ids == (7, 8)


def test_worker_output_settles_binding(hub):
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    connector, _ = _make_connector(set(keys), kv_cache_config=None)
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)

    output = SimpleNamespace(finished_recving={"r1"}, failed_recving=set())
    connector.update_connector_output(output)

    assert connector._bindings["r1"].phase is BindingPhase.DONE
    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)


# --------------------------------------------------------------- worker 装配


class FakeFetch:
    """传输引擎接收侧的最小实现：哈希到状态与字节。"""

    def __init__(
        self, block_bytes: int, blocks: dict[str, str], data: dict[str, bytes]
    ):
        self._block_bytes = block_bytes
        self._blocks = blocks
        self._data = data
        self.ticks = 0

    def block_bytes(self) -> int:
        return self._block_bytes

    def state(self, request_id: str, block_hash: str) -> str:
        return self._blocks.get(block_hash, "pending")

    def data(self, block_hash: str) -> memoryview | None:
        payload = self._data.get(block_hash)
        return memoryview(payload) if payload is not None else None

    def tick(self) -> None:
        self.ticks += 1


def test_staging_receipt_requests_carry_block_keys():
    """回执与撤读的块标识只有三段键一条来源（D312），逐块展开不带裸哈希别名。"""
    calls: list = []
    client = StagingReceiptClient(
        complete_call=lambda request, timeout=None: calls.append(request),
        abort_call=lambda request, timeout=None: calls.append(request),
        scope=SCOPE,
    )

    assert client.complete_read("r1", ["h0", "h1"], "ok") is True
    assert client.abort_read("r1", ["h0", "h1"]) is True

    assert len(calls) == 2
    for request in calls:
        assert [
            (key.layout_id, key.shard_id.tp_rank, key.block_hash)
            for key in request.block_keys
        ] == [(SCOPE.layout_id, 0, "h0"), (SCOPE.layout_id, 0, "h1")]


def test_staging_receipt_without_layout_refuses_to_send():
    """布局未推导时不发回执与撤读（D312）：缺三段键拒绝出网。"""
    calls: list = []
    client = StagingReceiptClient(
        complete_call=lambda request, timeout=None: calls.append(request),
        abort_call=lambda request, timeout=None: calls.append(request),
    )

    with pytest.raises(LayoutError):
        client.complete_read("r1", ["h0"], "ok")
    with pytest.raises(LayoutError):
        client.abort_read("r1", ["h0"])
    assert calls == []


def test_worker_assembles_blocks_into_kv_caches(hub):
    keys = [bytes([0]).hex(), bytes([1]).hex()]
    block_span = 64
    data = {k: bytes([0x5A]) * block_span for k in keys}
    fetch = FakeFetch(block_span, {k: "done" for k in keys}, data)
    _arm_hub(hub, fetch=fetch)

    cache = torch.zeros(8, block_span, dtype=torch.uint8)
    connector = _worker_connector(hub, _worker_kv_cache_config())
    from kvferry_connector.upstream import KVFerryConnectorMetadata, LoadPlan

    connector.register_kv_caches({"layer0": cache})
    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(
            loads=(
                LoadPlan(
                    request_id="r1",
                    block_hashes=tuple(keys),
                    vllm_block_ids=(2, 5),
                    block_seq_start=0,
                    block_size=BLOCK_SIZE,
                ),
            )
        )
    )
    connector.start_load_kv(None)

    # 块数据确实写进了 vLLM 张量槽位（HBM 槽位写入等价 index_copy_）。
    assert cache[2][0].item() == 0x5A
    assert cache[5][-1].item() == 0x5A
    sending, recving = connector.get_finished(set())
    assert sending == set()
    assert recving == {"r1"}
    # 每 step 驱动一次传输引擎 tick（R41）：start_load_kv 一次 + get_finished
    # 一次（调度器每步经 KVOutputAggregator 调用，取回中请求的每步驱动口）。
    assert fetch.ticks == 2


def test_worker_rejects_load_plan_with_foreign_layout(hub):
    """布局不符拒绝挂载（D312）：计划块键布局段与本实例不一致即整计划失败，
    不装配、不回退裸块哈希。"""
    keys = [bytes([0]).hex(), bytes([1]).hex()]
    block_span = 64
    data = {k: bytes([0x5A]) * block_span for k in keys}
    fetch = FakeFetch(block_span, {k: "done" for k in keys}, data)
    _arm_hub(hub, fetch=fetch)

    cache = torch.zeros(8, block_span, dtype=torch.uint8)
    connector = _worker_connector(hub, _worker_kv_cache_config())
    # 引擎形态的 kv_cache_config 在 CPU 用例里造不出来，布局推导由
    # test_layout 覆盖；这里只验证挂载闸门，直接置位块键两段。
    connector._scope = SCOPE
    from kvferry_connector.upstream import KVFerryConnectorMetadata, LoadPlan

    connector.register_kv_caches({"layer0": cache})
    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(
            loads=(
                LoadPlan(
                    request_id="r1",
                    block_hashes=tuple(keys),
                    vllm_block_ids=(2, 5),
                    block_seq_start=0,
                    block_size=BLOCK_SIZE,
                    block_keys=(
                        BlockKey("ffffffffffffffff", (0, 0, 0), keys[0]),
                        BlockKey("ffffffffffffffff", (0, 0, 0), keys[1]),
                    ),
                ),
            )
        )
    )
    connector.start_load_kv(None)

    assert cache[2][0].item() == 0x00
    assert cache[5][-1].item() == 0x00
    assert connector._failed_blocks == {2, 5}


def test_worker_mounts_load_plan_with_matching_layout(hub):
    """布局一致照常挂载（D312）：三段键齐且布局段相同即装配写 HBM。"""
    keys = [bytes([0]).hex(), bytes([1]).hex()]
    block_span = 64
    data = {k: bytes([0x5A]) * block_span for k in keys}
    fetch = FakeFetch(block_span, {k: "done" for k in keys}, data)
    _arm_hub(hub, fetch=fetch)

    cache = torch.zeros(8, block_span, dtype=torch.uint8)
    connector = _worker_connector(hub, _worker_kv_cache_config())
    connector._scope = SCOPE
    from kvferry_connector.upstream import KVFerryConnectorMetadata, LoadPlan

    connector.register_kv_caches({"layer0": cache})
    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(
            loads=(
                LoadPlan(
                    request_id="r1",
                    block_hashes=tuple(keys),
                    vllm_block_ids=(2, 5),
                    block_seq_start=0,
                    block_size=BLOCK_SIZE,
                    block_keys=(
                        BlockKey(SCOPE.layout_id, SCOPE.shard_id, keys[0]),
                        BlockKey(SCOPE.layout_id, SCOPE.shard_id, keys[1]),
                    ),
                ),
            )
        )
    )
    connector.start_load_kv(None)

    assert cache[2][0].item() == 0x5A
    assert cache[5][-1].item() == 0x5A
    assert connector._failed_blocks == set()


def test_worker_writes_non_contiguous_resident_blocks_into_kv_caches(hub):
    """非连续命中的驻留块按映射写进 HBM 槽位（D262、D263）。

    计划只带驻留段块：0、1、3 三块映射到槽 2、5、7；缺失块 2 不在计划里，
    worker 不写它的槽位，留给本地 prefill。位图随计划下发但本用例只核对写
    显存路径，位图消费由扩展包侧用例覆盖。
    """
    keys = [bytes([0]).hex(), bytes([1]).hex(), bytes([3]).hex()]
    block_span = 64
    data = {
        keys[0]: bytes([0xA0]) * block_span,
        keys[1]: bytes([0xA1]) * block_span,
        keys[2]: bytes([0xA3]) * block_span,
    }
    fetch = FakeFetch(block_span, {key: "done" for key in keys}, data)
    _arm_hub(hub, fetch=fetch)

    cache = torch.zeros(8, block_span, dtype=torch.uint8)
    connector = _worker_connector(hub, _worker_kv_cache_config())
    from kvferry_connector.upstream import KVFerryConnectorMetadata, LoadPlan

    connector.register_kv_caches({"layer0": cache})
    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(
            loads=(
                LoadPlan(
                    request_id="r1",
                    block_hashes=tuple(keys),
                    vllm_block_ids=(2, 5, 7),
                    block_seq_start=0,
                    block_size=BLOCK_SIZE,
                    bitmap=bytes([0x0B]),
                    bitmap_blocks=4,
                    bitmap_version=3,
                ),
            )
        )
    )

    connector.start_load_kv(None)

    assert cache[2][0].item() == 0xA0
    assert cache[5][0].item() == 0xA1
    assert cache[7][0].item() == 0xA3
    # 缺失块 2 不在计划里，其余槽位保持零。
    assert int(cache[0].abs().sum().item()) == 0
    assert int(cache[3].abs().sum().item()) == 0
    assert connector.get_finished(set()) == (set(), {"r1"})


def test_worker_does_not_report_until_all_blocks_terminal(hub):
    keys = [bytes([0]).hex(), bytes([1]).hex()]
    block_span = 64
    fetch = FakeFetch(
        block_span,
        {keys[0]: "done", keys[1]: "pending"},
        {keys[0]: bytes(block_span)},
    )
    _arm_hub(hub, fetch=fetch)
    connector = _worker_connector(hub, _worker_kv_cache_config())
    from kvferry_connector.upstream import KVFerryConnectorMetadata, LoadPlan

    connector.register_kv_caches(
        {"layer0": torch.zeros(8, block_span, dtype=torch.uint8)}
    )
    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(
            loads=(
                LoadPlan(
                    request_id="r1",
                    block_hashes=tuple(keys),
                    vllm_block_ids=(2, 5),
                    block_seq_start=0,
                    block_size=BLOCK_SIZE,
                ),
            )
        )
    )

    connector.start_load_kv(None)

    assert connector.get_finished(set()) == (set(), set())
    assert "r1" not in connector._reported

    fetch._blocks[keys[1]] = "done"
    fetch._data[keys[1]] = bytes(block_span)
    connector.start_load_kv(None)

    _, recving = connector.get_finished(set())
    assert recving == {"r1"}


def _worker_kv_cache_config(num_blocks: int = 8, block_span: int = 64):
    return SimpleNamespace(
        num_blocks=num_blocks,
        kv_cache_tensors=[
            SimpleNamespace(
                layers=["layer0"],
                offset=0,
                layer_stride=num_blocks * block_span,
                block_stride=block_span,
            )
        ],
    )


def _worker_connector(
    hub: AssemblyHub,
    kv_cache_config: object = None,
    *,
    layered: bool = False,
) -> KVFerryConnector:
    # 上报机制用例默认 D113 主干 async 形态（装配完成经 finished_recving
    # 门禁上报）；层间流水同步放行形态（D112）下装配完成不上报完成集合，
    # 失败经 invalid_block_ids 进重算通道，由层间流水线用例覆盖。
    return KVFerryConnector(
        SimpleNamespace(
            kv_transfer_config=KVTransferConfig(
                kv_connector="KVFerryConnector",
                kv_role="kv_consumer",
                kv_connector_extra_config={
                    "block_size": BLOCK_SIZE,
                    "layered_prefill_enabled": layered,
                    "model_identity": MODEL_IDENTITY,
                },
            ),
            cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
        ),
        KVConnectorRole.WORKER,
        kv_cache_config,
        lookup=FakeLookup(set(), all_when_empty=True),
        block_size=BLOCK_SIZE,
    )
    return KVFerryConnector(
        SimpleNamespace(
            kv_transfer_config=KVTransferConfig(
                kv_connector="KVFerryConnector",
                kv_role="kv_consumer",
                kv_connector_extra_config={
                    "block_size": BLOCK_SIZE,
                    "model_identity": MODEL_IDENTITY,
                },
            ),
            cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
        ),
        KVConnectorRole.WORKER,
        None,
        lookup=FakeLookup(set(), all_when_empty=True),
        block_size=BLOCK_SIZE,
    )


def test_failed_request_goes_to_failed_recving_and_invalid_blocks(hub):
    keys = [bytes([0]).hex(), bytes([1]).hex()]
    block_span = 64
    fetch = FakeFetch(
        block_span,
        {keys[0]: "done", keys[1]: "failed"},
        {keys[0]: bytes(block_span)},
    )
    _arm_hub(hub, fetch=fetch)
    connector = _worker_connector(hub, _worker_kv_cache_config())
    from kvferry_connector.upstream import KVFerryConnectorMetadata, LoadPlan

    connector.register_kv_caches(
        {"layer0": torch.zeros(8, block_span, dtype=torch.uint8)}
    )
    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(
            loads=(
                LoadPlan(
                    request_id="r1",
                    block_hashes=tuple(keys),
                    vllm_block_ids=(3, 4),
                    block_seq_start=0,
                    block_size=BLOCK_SIZE,
                ),
            )
        )
    )
    connector.start_load_kv(None)

    results = connector.get_transfer_results(set())

    # 失败请求同时进 finished_recving 与 failed_recving：聚合器只上报交集。
    assert results.finished_recving == {"r1"}
    assert results.failed_recving == {"r1"}
    assert connector.get_block_ids_with_load_errors() == {4}
    # 失败集合消费一次后不再重复。
    assert connector.get_transfer_results(set()).finished_recving == set()
    assert connector.get_block_ids_with_load_errors() == set()


def test_done_plan_reports_without_fetch(hub):
    """scheduler 侧已知终态（撤读后缓冲数据不可用）时按 meta 直接上报。"""
    keys = [bytes([0]).hex(), bytes([1]).hex()]
    connector = _worker_connector(hub)
    from kvferry_connector.upstream import KVFerryConnectorMetadata, LoadPlan

    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(
            loads=(
                LoadPlan(
                    request_id="r1",
                    block_hashes=tuple(keys),
                    # 前置失败没有块槽位映射：只报请求级失败，不报块级。
                    vllm_block_ids=(),
                    block_seq_start=0,
                    block_size=BLOCK_SIZE,
                    done=True,
                    failed_hashes=tuple(keys),
                ),
            )
        )
    )
    connector.start_load_kv(None)

    results = connector.get_transfer_results(set())

    assert results.finished_recving == {"r1"}
    assert results.failed_recving == {"r1"}
    # 无映射（前置失败）时只报请求级失败，不报块级 invalid_block_ids。
    assert connector.get_block_ids_with_load_errors() == set()


# --------------------------------------------------------------- 工厂与清理


def test_scheduler_registrar_uses_full_block_seq(hub):
    """登记回调把命中块交给调度器，块序沿用完整请求的块序。"""
    enqueued = []

    class FakeScheduler:
        def enqueue(self, request_id, blocks, source_node):
            enqueued.append((request_id, list(blocks), source_node))

        def tick(self):
            enqueued.append(("tick", [], ""))

    hashes = _hashes(3)
    keys = [h.hex() for h in hashes]
    registrar = SchedulerRegistrar(FakeScheduler(), source_node="nodeX")
    connector, _ = _make_connector(
        set(keys),
        kv_cache_config=None,
        clock=FakeClock(0),
        registrar=registrar,
    )
    _arm_hub(hub)
    request = _real_request("r1", hashes)

    connector.get_num_new_matched_tokens(request, BLOCK_SIZE)
    connector.update_state_after_alloc(request, _real_blocks([50, 51, 52]), 8)

    request_id, blocks, source_node = enqueued[0]
    assert request_id == "r1"
    assert blocks == [(keys[1], 1, 1000), (keys[2], 2, 1000)]
    assert source_node == "nodeX"
    assert enqueued[1][0] == "tick"


def test_request_finished_clears_binding(hub):
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    connector, _ = _make_connector(set(keys), kv_cache_config=None)
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, 0)

    assert connector.request_finished(request, [1]) == (False, None)
    assert "r1" not in connector._bindings


def test_factory_loads_by_module_path():
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_connector_module_path="kvferry_connector.upstream",
        kv_role="kv_consumer",
    )
    connector_cls = KVConnectorFactory.get_connector_class(cfg)
    assert connector_cls.__name__ == "KVFerryConnector"


def test_importing_upstream_registers_factory_name():
    """按模块路径装配时工厂只取模块属性、不写注册表，而 MultiConnector 前端会
    按子 connector 的类名回查工厂重建 stats，未注册即 ValueError。"""
    assert "KVFerryConnector" in KVConnectorFactory._registry
    assert (
        KVConnectorFactory.get_connector_class_by_name("KVFerryConnector")
        is upstream.KVFerryConnector
    )


def test_factory_name_registration_is_idempotent():
    upstream._register_connector_factory_name()


def test_miss_lookup_records_calls():
    from kvferry_connector.upstream import _MissLookup

    lookup = _MissLookup()
    assert lookup.lookup(["aa"]) == [LookupResult(block_hash="aa", found=False)]
    assert lookup.calls == [["aa"]]


# --------------------------------------------------------------- 完成上报（D85）


class FakeReport:
    """注入的完成上报桩：记录 (request_id, completed_ms, ttft_ms, fetch_ok,
    fetch_status, fetch_failure_kind)，fetch_status 与 fetch_failure_kind 为
    None 表示成败与细分未携带（D85 旧口径、D128 成功路径不携带）。"""

    def __init__(self, error=None) -> None:
        self.calls: list[tuple[str, int, int, bool, int | None, int | None]] = []
        self.error = error

    def report(
        self,
        request_id,
        completed_ms,
        ttft_ms,
        fetch_ok=False,
        fetch_status=None,
        fetch_failure_kind=None,
    ):
        self.calls.append(
            (
                request_id,
                completed_ms,
                ttft_ms,
                fetch_ok,
                fetch_status,
                fetch_failure_kind,
            )
        )
        if self.error is not None:
            raise self.error


def _d61(
    request_id: str, keys: list[str], failed: tuple[str, ...] = ()
) -> RequestDoneEvent:
    """构造 D61 请求级事件：失败集合默认为空，前缀深度按连续完成块数。"""
    return RequestDoneEvent(
        request_id=request_id,
        completed_block_ids=frozenset(k for k in keys if k not in failed),
        failed_block_ids=frozenset(failed),
        prefix_depth=len(keys) - len(failed),
        transferred_bytes=4,
    )


def _hit_and_register(connector: KVFerryConnector, request, block_ids: list[int]):
    """命中查询并确认块槽位映射，回到 TRANSFERRING。"""
    tokens, is_async = connector.get_num_new_matched_tokens(request, 0)
    assert (tokens, is_async) == (
        len(block_ids) * BLOCK_SIZE,
        False,
    )  # D112 同步放行口径
    connector.update_state_after_alloc(request, _real_blocks(block_ids), tokens)


def test_d61_event_triggers_completion_report(hub):
    """D61 请求级事件后触发一次回填，completed_ms 取终态落定时刻（D85）。"""
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    clock = FakeClock(7000)
    report = FakeReport()
    connector, _ = _make_connector(set(keys), clock=clock, report=report)
    request = _real_request("r1", hashes)
    _hit_and_register(connector, request, [7, 8])

    connector.on_request_done(_d61("r1", keys, failed=(keys[1],)))

    # 终态一次上报（D85、D93、D107）：字段一次携带，部分完成产出标记为真，
    # 成败保持旧口径不携带（D85 未携带按旧口径只看产出标记），细分不携带
    # （D128 成功路径），ttft_ms 占位待进度钩子（D88）。
    assert report.calls == [("r1", 7000, 0, True, None, None)]


def test_completion_reported_once_per_request(hub):
    """每请求一次回填调用：回流兜底与迟到的 D61 事件都不重报（D85）。"""
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(1)
    keys = [h.hex() for h in hashes]
    clock = FakeClock(1000)
    report = FakeReport()
    connector, _ = _make_connector(set(keys), clock=clock, report=report)
    request = _real_request("r1", hashes)
    _hit_and_register(connector, request, [7])

    output = SimpleNamespace(finished_recving={"r1"}, failed_recving=set())
    connector.update_connector_output(output)
    clock.advance(10)
    connector.on_request_done(_d61("r1", keys))
    clock.advance(10)
    connector.update_connector_output(output)
    connector.on_request_done(_d61("r1", keys))

    assert report.calls == [("r1", 1000, 0, True, None, None)]


def test_worker_settle_triggers_completion_report(hub):
    """worker 回执终态兜底触发回填（D64→D85）：跨进程两段式回执链路。"""
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(1)
    keys = [h.hex() for h in hashes]
    clock = FakeClock(9000)
    report = FakeReport()
    connector, _ = _make_connector(set(keys), clock=clock, report=report)
    request = _real_request("r1", hashes)
    _hit_and_register(connector, request, [7])

    output = SimpleNamespace(finished_recving={"r1"}, failed_recving=set())
    connector.update_connector_output(output)

    assert connector._bindings["r1"].phase is BindingPhase.DONE
    # worker 回执成功：产出真，成败保持旧口径不携带（D85、D107），细分不携带（D128）。
    assert report.calls == [("r1", 9000, 0, True, None, None)]


def test_zero_output_failure_reports_fetch_ok_false(hub):
    """零产出终态失败回填报产出标记假值与成败失败值（D107、D85、D126）。

    终态时刻未过块期限的零产出失败非期限撤读，细分按其他携带（D128）。"""
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(1)
    keys = [h.hex() for h in hashes]
    clock = FakeClock(7000)
    report = FakeReport()
    connector, _ = _make_connector(set(keys), clock=clock, report=report)
    request = _real_request("r1", hashes)
    _hit_and_register(connector, request, [7])

    connector.on_request_done(_d61("r1", keys, failed=(keys[0],)))

    # 期限为命中时刻 7000 加缺省 1000：终态时刻 7000 未过期限，细分记其他（D128）。
    assert report.calls == [
        ("r1", 7000, 0, False, FETCH_STATUS_FAILED, FETCH_FAILURE_KIND_OTHER)
    ]


def test_completion_report_failure_keeps_load_path(hub):
    """上报失败静默：终态计划与失败回流不受影响（D85、R55）。"""
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    report = FakeReport(error=RuntimeError("decision down"))
    connector, _ = _make_connector(set(keys), clock=FakeClock(1000), report=report)
    request = _real_request("r1", hashes)
    _hit_and_register(connector, request, [7, 8])

    connector.on_request_done(_d61("r1", keys, failed=(keys[1],)))

    meta = connector.build_connector_meta(None)
    plan = meta.loads[0]
    assert plan.done is True
    assert plan.failed_hashes == (keys[1],)
    assert connector._bindings["r1"].phase is BindingPhase.DONE


def test_report_skipped_without_decision_addr(hub):
    """未配置决策地址时无决策记录可回填（D93），不上报也不报错。"""
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(1)
    keys = [h.hex() for h in hashes]
    connector, _ = _make_connector(set(keys), clock=FakeClock(1000))
    request = _real_request("r1", hashes)
    _hit_and_register(connector, request, [7])

    connector.on_request_done(_d61("r1", keys))

    assert connector._report is None
    assert connector._completion_reported == set()


def test_assembly_prereq_failure_reports_fetch_status_failed(hub):
    """装配前置失败（BindingPhase.FAILED）经 worker 回执兜底回填失败值（D85、D126）。"""
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(4)
    keys = [h.hex() for h in hashes]
    clock = FakeClock(4000)
    report = FakeReport()
    connector, _ = _make_connector(set(keys), clock=clock, report=report)
    request = _real_request("r1", hashes)
    connector.get_num_new_matched_tokens(request, BLOCK_SIZE)

    # 块槽位数量不符：装配前置失败，无传输、无 D61 事件。
    connector.update_state_after_alloc(request, _real_blocks([50, 51]), 12)
    assert connector._bindings["r1"].phase is BindingPhase.FAILED

    # 终态计划经 meta 下发，worker 对 done 计划直报失败回流，回流收口触发回填。
    output = SimpleNamespace(finished_recving={"r1"}, failed_recving={"r1"})
    connector.update_connector_output(output)

    # 装配前置失败回流细分按装配前置失败携带（D128）。
    assert report.calls == [
        ("r1", 4000, 0, False, FETCH_STATUS_FAILED, FETCH_FAILURE_KIND_BINDING_FAILED)
    ]


def test_worker_failed_settle_reports_fetch_status_failed(hub):
    """worker 回执失败（D61 未经本实例）回填请求级终态失败值（D85）。"""
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(1)
    keys = [h.hex() for h in hashes]
    clock = FakeClock(6000)
    report = FakeReport()
    connector, _ = _make_connector(set(keys), clock=clock, report=report)
    request = _real_request("r1", hashes)
    _hit_and_register(connector, request, [7])

    output = SimpleNamespace(finished_recving={"r1"}, failed_recving={"r1"})
    connector.update_connector_output(output)

    assert connector._bindings["r1"].phase is BindingPhase.FAILED
    # TRANSFERRING 回流失败细分按 worker 回执失败携带（D128）。
    assert report.calls == [
        (
            "r1",
            6000,
            0,
            False,
            FETCH_STATUS_FAILED,
            FETCH_FAILURE_KIND_WORKER_REPORT_FAILED,
        )
    ]


# -------------------------------------------- decode 步时间挂点（10.1）


class _RecordingLoop:
    """记录 record_step 调用的回路替身：StepStatsHub 只依赖 record_step。"""

    def __init__(self) -> None:
        self.steps: list[float] = []

    def record_step(self, step_time_s: float) -> None:
        self.steps.append(step_time_s)


def test_get_kv_connector_stats_forwards_step_stats(hub):
    """get_kv_connector_stats 经 StepStatsHub 聚合转发（10.1 decode 步时间挂点）。

    每步读数喂进回路窗口并包装进 KVFerryConnectorStats 返回（D94 秒口径）；
    两步实例聚合出区间累计，reduce 出区间均值。
    """
    _arm_hub(hub)
    loop = _RecordingLoop()
    stats = StepStatsHub(loop, lambda: 0.5)
    connector, _ = _make_connector(set(), stats=stats)

    st = connector.get_kv_connector_stats()

    assert loop.steps == [0.5]
    assert st.data == {"decode_step_time_seconds_sum": 0.5, "decode_step_count": 1}
    assert st.is_empty() is False

    st2 = connector.get_kv_connector_stats()

    assert loop.steps == [0.5, 0.5]
    assert st.aggregate(st2).reduce() == {"decode_step_time_seconds_avg": 0.5}


def test_get_kv_connector_stats_without_hub_returns_none(hub):
    """调度器角色 hub 未装配时返回 None，引擎按空 stats 跳过聚合。

    worker 角色按 D135 每步回层号读数（零值同样回流），不复用 None 口径。
    """
    _arm_hub(hub)
    scheduler, _ = _make_connector(set())
    assert scheduler.get_kv_connector_stats() is None

    from kvferry_connector.upstream import KVFerryConnectorStats

    worker = _worker_connector(hub)
    assert worker.get_kv_connector_stats() == KVFerryConnectorStats(layer_no=0)


def test_production_assembly_wires_step_stats_hub(hub):
    """生产装配（10.1 引擎内接线、10.3 缺口表 stats 挂点）。

    vLLM 加载路径只传 vllm_config/role/kv_cache_config 三个位置参数：调度
    进程侧构造期按缺省开关注册 StepStatsHub，stats 参数保持 None；引擎每步
    先经 build_connector_meta 上报本步批组成，再调钩子取步时间，首步无前值
    返回 None，之后连续两个纯 decode 步的时钟差按秒口径返回（D212）。
    """
    _arm_hub(hub)
    clock = FakeClock()
    connector, _ = _make_connector(set(), clock=clock)

    assert connector._stats is not None
    connector._hook_reporter.on_step(decode_batch=4, prefill_tokens=0)
    assert connector.get_kv_connector_stats() is None
    clock.advance(20)
    connector._hook_reporter.on_step(decode_batch=4, prefill_tokens=0)
    st = connector.get_kv_connector_stats()
    assert st.data == {"decode_step_time_seconds_sum": 0.02, "decode_step_count": 1}


def test_production_stats_hub_disabled_by_extra_switch(hub):
    """step_stats_enabled=False 时不装配（开关键缺省启用，D88 同模式）。"""
    _arm_hub(hub)
    connector, _ = _make_connector(set(), extra={"step_stats_enabled": False})

    assert connector._stats is None
    assert connector.get_kv_connector_stats() is None


def test_production_stats_hub_invalid_control_config_raises(hub):
    """回路口径键非法在装配期报错（配置错误早失败）。"""
    _arm_hub(hub)

    with pytest.raises(ValueError):
        _make_connector(set(), extra={"control_window_steps": 0})


def test_production_stats_window_matches_stats_call_frequency(hub):
    """引擎侧计时对账（单测级，10.3 缺口表）：窗口喂入与钩子调用频率一致。

    调度器每步恰好调用一次 get_kv_connector_stats，生产读数取相邻两次调用
    的时钟差；window_steps=3 时第 3 次调用凑满一窗判定一次（窗口均值融进
    基线自估），判定后窗口清空，第 4 次调用落在新窗第 1 步——喂窗次数与
    调用次数一一对应，读数单位秒。
    """
    _arm_hub(hub)
    clock = FakeClock()
    connector, _ = _make_connector(
        set(), clock=clock, extra={"control_window_steps": 3}
    )
    loop = connector._stats._loop
    reporter = connector._hook_reporter

    reporter.on_step(decode_batch=4, prefill_tokens=0)
    assert connector.get_kv_connector_stats() is None  # 首步无前值不喂窗
    clock.advance(20)
    reporter.on_step(decode_batch=4, prefill_tokens=0)
    connector.get_kv_connector_stats()  # 窗第 1 步
    clock.advance(20)
    reporter.on_step(decode_batch=4, prefill_tokens=0)
    connector.get_kv_connector_stats()  # 窗第 2 步
    clock.advance(20)
    reporter.on_step(decode_batch=4, prefill_tokens=0)
    connector.get_kv_connector_stats()  # 窗第 3 步：凑满判定一次
    assert loop._baseline.estimate_s == pytest.approx(0.02)
    clock.advance(20)
    reporter.on_step(decode_batch=4, prefill_tokens=0)
    connector.get_kv_connector_stats()  # 新窗第 1 步
    assert loop._steps == [0.02]


class _BoomLoop:
    """record_step 必抛的回路替身：stats 聚合链路异常不应影响引擎调度。"""

    def record_step(self, step_time_s: float) -> None:
        raise RuntimeError("boom")


def test_get_kv_connector_stats_collect_error_returns_none(hub):
    """stats 是可观测旁路（R55 上报旁路同口径）：聚合异常静默降级返回 None。"""
    _arm_hub(hub)
    stats = StepStatsHub(_BoomLoop(), lambda: 0.5)
    connector, _ = _make_connector(set(), stats=stats)

    assert connector.get_kv_connector_stats() is None


def test_get_kv_connector_stats_no_reading_returns_none(hub):
    """hub 已装配但本步无读数（measure 返回 None）时返回 None，不喂窗口。"""
    _arm_hub(hub)
    loop = _RecordingLoop()
    stats = StepStatsHub(loop, lambda: None)
    connector, _ = _make_connector(set(), stats=stats)

    assert connector.get_kv_connector_stats() is None
    assert loop.steps == []


# --------------------------------------------------------------- 决策挂接（9.3 计划 test_upstream 行）


def _decision_response(action, groups=()):
    resp = decision_pb2.DecisionQueryResponse(action=action)
    for layer, blocks in groups:
        entry_group = resp.layer_blocks.add(layer=layer)
        for block_hash, deadline_ms in blocks:
            entry = entry_group.blocks.add()
            entry.block_key.CopyFrom(SCOPE.key(block_hash).to_proto())
            entry.deadline_ms = deadline_ms
    return resp


def test_hit_query_goes_through_decision_client(hub):
    """配置 decision_addr 后命中查询经决策客户端发出，不再直查存储节点（D67、D68）。"""
    _arm_hub(hub)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    lookup = FakeLookup({keys[0]})
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=lookup,
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=FakeClock(1000),
        registrar=lambda binding: None,
    )
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (
        4,
        False,
    )  # D112 层间流水同步放行口径

    assert lookup.calls == [keys]
    # 块标识只有三段键一条来源（D312），前缀按序展开、不并行发裸哈希链。
    assert [key.block_hash for key in call.requests[0].block_keys] == keys


def test_hbm_hit_prefix_not_in_decision_query(hub):
    """HBM 已命中的前缀不进决策查询（D67）：查询只带剩余前缀。"""
    _arm_hub(hub)
    hashes = _hashes(4)
    keys = [h.hex() for h in hashes]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[1], 5000), (keys[2], 5000))),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup({h.hex() for h in hashes[1:3]}),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=FakeClock(1000),
        registrar=lambda binding: None,
    )
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, BLOCK_SIZE) == (
        8,
        False,
    )  # D112 层间流水同步放行口径

    # 块标识只有三段键一条来源（D312），前缀按序展开、不并行发裸哈希链。
    assert [key.block_hash for key in call.requests[0].block_keys] == keys[1:]


def test_admission_rejects_retrieve_when_own_blocks_cannot_drain(hub):
    """准入分子只算本请求块数，积压块数只作观测（P15）。

    积压 10 块不再计入分子；本请求 40 块、块字节 64、速率 1 B/ms 折
    3200ms，超过剩余 100ms，取回不划算；拒绝后同请求后续调度步不再
    查询（D67）。积压块数仍写进读数与账本。
    """

    class _RateFetch(_DummyFetch):
        def inflight_bytes_per_ms(self) -> int:
            return 1

    _arm_hub(hub, registrar=lambda binding: None, fetch=_RateFetch())
    hub.note_transfer_scheduler(
        SimpleNamespace(
            pending_block_count=lambda: 10,
            inflight_block_count=lambda: 0,
            full_cap=lambda: 73,
        )
    )
    keys = [h.hex() for h in _hashes(40)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            (
                (
                    storage_pb2.BLOCK_LAYER_LOCAL,
                    tuple((k, 1100) for k in keys),
                ),
            ),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=FakeClock(1000),
        registrar=lambda binding: None,
    )
    request = _real_request("r1", _hashes(40))

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    assert len(call.requests) == 1
    queue_blocks, est_ms, remaining_ms, rate = connector._admission_overrun(
        40, tuple(1100 for _ in range(40))
    )
    assert (queue_blocks, est_ms, remaining_ms, rate) == (10, 3200, 100, 1)


def test_admission_allows_retrieve_when_queue_fits_deadline(hub):
    """准入排队校验放行：积压为空、本请求 64ms 折时低于剩余 4000ms，正常取回。"""

    class _RateFetch(_DummyFetch):
        def inflight_bytes_per_ms(self) -> int:
            return 1

    _arm_hub(hub, registrar=lambda binding: None, fetch=_RateFetch())
    hub.note_transfer_scheduler(
        SimpleNamespace(
            pending_block_count=lambda: 0,
            inflight_block_count=lambda: 0,
            full_cap=lambda: 73,
        )
    )
    keys = [h.hex() for h in _hashes(2)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=FakeClock(1000),
        registrar=lambda binding: None,
    )
    request = _real_request("r1", _hashes(2))

    assert connector.get_num_new_matched_tokens(request, 0) == (4, False)


def test_admission_uses_configured_block_bytes_without_worker_binding(hub):
    """多进程形态：调度进程装配中心无 worker 绑定，块字节按配置键取。

    引擎侧 extra_config 携带 block_bytes 时准入校验仍能折算排空时间，
    不因 hub.block_bytes 为空而放行超期取回（D212）。
    """

    class _RateFetch(_DummyFetch):
        def inflight_bytes_per_ms(self) -> int:
            return 1

    hub.bind_transfer(registrar=lambda binding: None, fetch=_RateFetch())
    hub.note_transfer_scheduler(
        SimpleNamespace(
            pending_block_count=lambda: 10,
            inflight_block_count=lambda: 0,
            full_cap=lambda: 73,
        )
    )
    keys = [h.hex() for h in _hashes(2)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 1500),)),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=FakeClock(1000),
        registrar=lambda binding: None,
        extra={"block_bytes": 64},
    )
    request = _real_request("r1", _hashes(2))

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)


def test_admission_counts_sibling_reservation_in_rate_demand(hub):
    """准入速率分母计入同一步已放行未登记的兄弟请求（D212、P15）。

    表值能力 10 B/ms、块字节 64、期限剩 500ms：首个 40 块请求折需 6 B/ms，
    按 10 B/ms 放行；其块尚未登记时第二个 40 块请求的可用能力只剩 4 B/ms，
    排空 800ms 超过 500ms，改走重算。预留块只压分母，不再计排队分子。
    """

    class _ZeroRateFetch(_DummyFetch):
        def inflight_bytes_per_ms(self) -> int:
            return 0

    _arm_hub(hub, registrar=lambda binding: None, fetch=_ZeroRateFetch())
    keys = [h.hex() for h in _hashes(40)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, tuple((k, 1500) for k in keys)),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=FakeClock(1000),
        registrar=lambda binding: None,
    )
    connector._fetch_capacity_bytes_per_ms = 10
    first = _real_request("r1", _hashes(40))
    second = _real_request("r2", _hashes(40))

    assert connector.get_num_new_matched_tokens(first, 0) == (160, False)
    assert connector._admission_reserved["r1"][0] == 40
    # 首个请求的块尚未登记，第二个请求的可用能力必须扣掉它的需求份额。
    assert connector.get_num_new_matched_tokens(second, 0) == (0, False)
    assert "r2" not in connector._admission_reserved


def test_registration_reanchors_deadline_to_register_time(hub):
    """登记时刻按查询锚点取出预算后重锚（D214）。

    查询时刻 1000、期限 5000（预算 4000）；登记时刻 7000，期限重锚为
    11000（now+4000），查询到登记的 6 秒调度等待不消耗取回预算。
    """
    clock = FakeClock(1000)
    _arm_hub(hub, registrar=lambda binding: None)
    keys = [h.hex() for h in _hashes(1)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=clock,
        registrar=lambda binding: None,
    )
    request = _real_request("r1", _hashes(1))
    assert connector.get_num_new_matched_tokens(request, 0) == (4, False)

    clock.advance(6000)
    connector.update_state_after_alloc(request, _real_blocks([5]), 4)

    binding = connector._bindings["r1"]
    assert binding.deadline_ms == 11000
    assert binding.block_deadlines == (11000,)


def test_registration_rejects_budget_above_cap(hub):
    """重锚预算超过绝对上限时不放行（D214）：释放预留、保留失败登记。"""
    clock = FakeClock(1000)
    registered = []
    _arm_hub(hub, registrar=registered.append)
    keys = [h.hex() for h in _hashes(1)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 32000),)),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=clock,
        registrar=registered.append,
    )
    request = _real_request("r1", _hashes(1))
    assert connector.get_num_new_matched_tokens(request, 0) == (4, False)
    binding = connector._bindings["r1"]
    assert connector._admission_reserved

    # 查询时刻 1000、期限 32000：预算 31000 超过 30 秒绝对上限。
    clock.advance(1000)
    connector.update_state_after_alloc(request, _real_blocks([5]), 4)

    # 失败登记必须留在账上，失败计划才能经 meta 下发触发重算。
    assert connector._bindings["r1"] is binding
    assert connector._admission_reserved == {}
    assert binding.phase is BindingPhase.FAILED
    plan = connector._plan_of(binding)
    assert plan.done is True
    assert plan.failed_hashes == (keys[0],)
    assert registered == []


def test_admission_reading_excludes_enqueue_interval(hub):
    """准入读数只按积压块与窗口速率折算，不含放行到登记间隔（D215）。

    首请求登记前时钟推进 5 秒；第二个请求的 est_ms 仍只是本请求块字节
    折算值 80ms，不叠加调度等待，EWMA 状态字段也不存在。
    """

    class _RateFetch(_DummyFetch):
        def inflight_bytes_per_ms(self) -> int:
            return 1

    clock = FakeClock(1000)
    _arm_hub(hub, registrar=lambda binding: None, fetch=_RateFetch())
    hub.note_transfer_scheduler(
        SimpleNamespace(
            pending_block_count=lambda: 0,
            inflight_block_count=lambda: 0,
            full_cap=lambda: 73,
        )
    )
    keys = [h.hex() for h in _hashes(1)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 31000),)),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=clock,
        registrar=lambda binding: None,
    )
    first = _real_request("r1", _hashes(1))
    # 查询时刻 1000、期限 31000：预算恰好 30000，不超过绝对上限。
    assert connector.get_num_new_matched_tokens(first, 0) == (4, False)
    clock.advance(5000)
    connector.update_state_after_alloc(first, _real_blocks([5]), 4)
    assert "r1" in connector._bindings
    # 登记只刷新预留，不释放：预留覆盖整个请求生命周期（P15）。
    assert "r1" in connector._admission_reserved

    call.response = _decision_response(
        decision_pb2.DECISION_ACTION_RETRIEVE,
        ((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 65000),)),),
    )
    second = _real_request("r2", _hashes(1))
    assert connector.get_num_new_matched_tokens(second, 0) == (4, False)
    assert not hasattr(connector, "_enqueue_lag_ms")
    queue_blocks, est_ms, remaining_ms, rate = connector._admission_reading(1, (65000,))
    assert (remaining_ms, rate) == (59000, 1)
    # 折算只含本请求块字节；积压块数只作观测，放行到登记间隔不叠加。
    assert est_ms == 1 * 64 * upstream._ADMISSION_SAFETY_NUM // (
        upstream._ADMISSION_SAFETY_DEN
    )
    assert est_ms < 5000


def test_admission_rejects_expired_deadline_without_rate_sample(hub):
    """期限已过期时无条件拒绝，不受速率窗口缺样本影响（D212）。

    拥塞期传输窗口可能读零，旧逻辑在缺速率样本时直接放行，已过期的取回
    仍会进入层等待，把引擎主循环拖到分钟级。
    """
    _arm_hub(hub, registrar=lambda binding: None)
    keys = [h.hex() for h in _hashes(1)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 900),)),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=FakeClock(1000),
        registrar=lambda binding: None,
    )

    request = _real_request("r1", _hashes(1))
    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    assert connector._admission_reserved == {}


def test_admission_reservation_released_on_finish_get_finished_and_abort(hub):
    """准入预留随请求结束、终态回报与 abort 释放（D212）。

    槽位未分配的放行不经登记，收尾路径不释放会把预留块永久留在账上，
    后续请求的准入被持续压低。
    """

    class _RateFetch(_DummyFetch):
        def inflight_bytes_per_ms(self) -> int:
            return 1

    _arm_hub(hub, registrar=lambda binding: None, fetch=_RateFetch())
    keys = [h.hex() for h in _hashes(4)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, tuple((k, 1500) for k in keys)),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=FakeClock(1000),
        registrar=lambda binding: None,
    )

    finished = _real_request("r1", _hashes(4))
    assert connector.get_num_new_matched_tokens(finished, 0) == (16, False)
    assert connector._admission_reserved
    connector.request_finished(finished, [])
    assert connector._admission_reserved == {}

    recving = _real_request("r2", _hashes(4))
    assert connector.get_num_new_matched_tokens(recving, 0) == (16, False)
    connector.get_finished({"r2"})
    assert connector._admission_reserved == {}

    aborted = _real_request("r3", _hashes(4))
    assert connector.get_num_new_matched_tokens(aborted, 0) == (16, False)
    connector.on_request_abort(
        AbortEvent(
            request_id="r3",
            completed_block_ids=frozenset(),
            prefix_depth=0,
            transferred_bytes=0,
        )
    )
    assert connector._admission_reserved == {}


def test_registered_request_keeps_reserved_rate_for_later_admission(
    hub, tmp_path, monkeypatch
):
    """P15：A 登记后预留不释放，B 准入按 table_reserved 扣减能力。

    表能力 966367 B/ms；A 登记 1 块、重锚期限剩 4000ms，折算需求 1 B/ms。
    B 准入来源记 table_reserved，速率低于空载表值。
    """

    class _ZeroRateFetch(_DummyFetch):
        def inflight_bytes_per_ms(self) -> int:
            return 0

    ledger_path = tmp_path / "connector_ledger.jsonl"
    monkeypatch.setenv("KVFERRY_CONNECTOR_REQUEST_LEDGER", str(ledger_path))
    _arm_hub(hub, registrar=lambda binding: None, fetch=_ZeroRateFetch())
    keys = [h.hex() for h in _hashes(1)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=FakeClock(1000),
        registrar=lambda binding: None,
    )
    connector._fetch_capacity_bytes_per_ms = 966367
    first = _real_request("r1", _hashes(1))
    assert connector.get_num_new_matched_tokens(first, 0) == (4, False)
    connector.update_state_after_alloc(first, _real_blocks([5]), 4)
    assert "r1" in connector._admission_reserved

    second = _real_request("r2", _hashes(1))
    assert connector.get_num_new_matched_tokens(second, 0) == (4, False)

    admission = [
        event for event in _ledger_events(ledger_path) if event["event"] == "admission"
    ]
    assert [event["request_id"] for event in admission] == ["r1", "r2"]
    assert admission[0]["rate_source"] == "table_capacity"
    assert admission[1]["rate_source"] == "table_reserved"
    assert admission[1]["rate_bytes_per_ms"] < 966367


def test_reserved_rate_returns_to_capacity_after_request_finishes(
    hub, tmp_path, monkeypatch
):
    """P15：A 完成后预留释放，B 准入恢复 table_capacity。"""

    class _ZeroRateFetch(_DummyFetch):
        def inflight_bytes_per_ms(self) -> int:
            return 0

    ledger_path = tmp_path / "connector_ledger.jsonl"
    monkeypatch.setenv("KVFERRY_CONNECTOR_REQUEST_LEDGER", str(ledger_path))
    _arm_hub(hub, registrar=lambda binding: None, fetch=_ZeroRateFetch())
    keys = [h.hex() for h in _hashes(1)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=FakeClock(1000),
        registrar=lambda binding: None,
    )
    connector._fetch_capacity_bytes_per_ms = 966367
    first = _real_request("r1", _hashes(1))
    assert connector.get_num_new_matched_tokens(first, 0) == (4, False)
    connector.update_state_after_alloc(first, _real_blocks([5]), 4)
    assert connector._admission_rate() < 966367
    assert connector._admission_rate_source() == "table_reserved"

    connector.request_finished(first, [])
    assert connector._admission_reserved == {}
    assert connector._admission_rate() == 966367
    assert connector._admission_rate_source() == "table_capacity"

    second = _real_request("r2", _hashes(1))
    assert connector.get_num_new_matched_tokens(second, 0) == (4, False)
    admission = [
        event for event in _ledger_events(ledger_path) if event["event"] == "admission"
    ]
    assert admission[-1]["request_id"] == "r2"
    assert admission[-1]["rate_source"] == "table_capacity"
    assert admission[-1]["rate_bytes_per_ms"] == 966367


def test_registration_refreshes_reservation_without_releasing(hub):
    """P15：登记只刷新预留块数与重锚期限，done/abort 才释放。"""

    clock = FakeClock(1000)
    _arm_hub(hub, registrar=lambda binding: None)
    keys = [h.hex() for h in _hashes(1)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=clock,
        registrar=lambda binding: None,
    )
    first = _real_request("r1", _hashes(1))
    assert connector.get_num_new_matched_tokens(first, 0) == (4, False)
    assert connector._admission_reserved["r1"] == (1, 1000, 5000)

    clock.advance(500)
    connector.update_state_after_alloc(first, _real_blocks([5]), 4)
    assert connector._admission_reserved["r1"] == (1, 1500, 5500)
    connector.request_finished(first, [])
    assert "r1" not in connector._admission_reserved

    second = _real_request("r2", _hashes(1))
    assert connector.get_num_new_matched_tokens(second, 0) == (4, False)
    connector.update_state_after_alloc(second, _real_blocks([6]), 4)
    assert "r2" in connector._admission_reserved
    connector.on_request_abort(
        AbortEvent(
            request_id="r2",
            completed_block_ids=frozenset(),
            prefix_depth=0,
            transferred_bytes=0,
        )
    )
    assert "r2" not in connector._admission_reserved


def test_recompute_decision_queried_once_per_request(hub):
    """重算结论按请求登记一次，后续调度步不再查询决策服务（D67）。"""
    _arm_hub(hub)
    hashes = _hashes(2)
    call = FakeDecisionCall(_decision_response(decision_pb2.DECISION_ACTION_RECOMPUTE))
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        registrar=lambda binding: None,
    )
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    assert connector.get_num_new_matched_tokens(request, BLOCK_SIZE) == (0, False)

    assert len(call.requests) == 1


def test_recompute_decision_cleared_after_request_finished(hub):
    """请求结束清除重算登记：同一请求号再次进入查询口重新查询（D67）。

    登记只约束本请求的后续调度步；请求号在下一轮复用时，上一轮结论不得
    吞掉下一轮的决策查询。
    """
    _arm_hub(hub)
    hashes = _hashes(2)
    call = FakeDecisionCall(_decision_response(decision_pb2.DECISION_ACTION_RECOMPUTE))
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        registrar=lambda binding: None,
    )
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    connector.request_finished(request, [])
    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    assert len(call.requests) == 2

    # 终态回报路径同样清除登记：request_finished 未覆盖的收尾也能重新查询。
    connector.get_finished({"r1"})
    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    assert len(call.requests) == 3


# --------------------------------------------------------------- 期限撤读改重算（D71/D59/D61）


def test_deadline_reattaches_to_alloc_clock_placeholder_path(hub):
    """占位路径（未配置决策地址）期限同样重锚到登记时刻（D214）。

    deadline_provider 以查询时刻生成期限；登记时以查询锚点取出相对预算
    再重锚到登记时刻，命中查询与传输登记之间的调度等待不消耗取回预算。
    """
    _arm_hub(hub)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    clock = FakeClock(2000)
    connector, _ = _make_connector(
        set(keys), clock=clock, deadline_ms=500, registrar=lambda binding: None
    )

    request = _real_request("r1", hashes)
    tokens, _ = connector.get_num_new_matched_tokens(request, 0)
    assert tokens == 8

    clock.advance(1000)
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)

    binding = connector._bindings["r1"]
    # 查询时刻 2000 的期限 2500 即预算 500，登记时刻 3000 重锚为 3500。
    assert binding.deadline_ms == 3500


def test_deadline_expiry_retract_flows_to_recompute(hub):
    """期限错过撤读改重算端到端（connector 侧可测部分，D71、D59、D61、R41）。

    真调度器接登记回调：命中登记进期限队列，时钟越过期限后 tick 撤读
    （R41），D61 失败集合落 binding 终态并触发回填（D85），meta 下发 done
    计划（失败哈希即截断点），worker 对 done 计划直报失败进 failed_recving
    与 invalid_block_ids，kv_load_failure_policy=recompute 由引擎从截断点
    重算（8.x 既有放行语义，本用例核对衔接）。
    """
    from kvferry_connector.buffer import PinnedPool
    from kvferry_connector.config import TransferConfig
    from kvferry_connector.scheduler import Scheduler
    from kvferry_connector.state import BlockTable
    from kvferry_connector.upstream import KVFerryConnectorMetadata

    _arm_hub(hub)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    clock = FakeClock(1000)
    block_bytes = 64
    table = BlockTable()
    pool = PinnedPool(4 * block_bytes, block_bytes)
    sent: list[str] = []
    report = FakeReport()
    connector, _ = _make_connector(
        set(keys),
        clock=clock,
        deadline_provider=lambda now: now + 500,
        report=report,
    )
    sched = Scheduler(
        TransferConfig(inflight_blocks_cap=8),
        table,
        pool,
        clock,
        lambda batch: sent.extend(block.block_id for block in batch),
        lambda abort: None,
        connector.on_request_done,
        8,
    )
    connector.set_registrar(SchedulerRegistrar(sched, source_node="nodeA"))

    request = _real_request("r1", hashes)
    _hit_and_register(connector, request, [7, 8])
    assert sent == keys

    clock.advance(500)
    sched.tick()

    # 期限错过撤读（D71、D59）：失败集合非空、前缀深度 0，零产出终态失败
    # 成败随回填报文携带失败值（D85、D126），终态时刻已过块期限细分记期限
    # 错过（D128），promise_missed 的 deadline_missed 原因由此真实触发（D126）。
    binding = connector._bindings["r1"]
    assert binding.phase is BindingPhase.DONE
    assert binding.done_event.failed_block_ids == frozenset(keys)
    assert binding.done_event.prefix_depth == 0
    assert report.calls == [
        ("r1", 1500, 0, False, FETCH_STATUS_FAILED, FETCH_FAILURE_KIND_DEADLINE_MISSED)
    ]

    meta = connector.build_connector_meta(None)
    plan = meta.loads[0]
    assert plan.done is True
    # 失败集合是集合语义（D61），不承诺顺序。
    assert set(plan.failed_hashes) == set(keys)
    assert plan.vllm_block_ids == (7, 8)

    # worker 对 done 计划直报失败：进 failed_recving 与 invalid_block_ids，
    # 引擎按 kv_load_failure_policy=recompute 从截断点重算。
    worker = _worker_connector(hub, _worker_kv_cache_config())
    worker.register_kv_caches(
        {"layer0": torch.zeros(8, block_bytes, dtype=torch.uint8)}
    )
    worker.bind_connector_metadata(KVFerryConnectorMetadata(loads=(plan,)))
    worker.start_load_kv(None)

    results = worker.get_transfer_results(set())
    assert results.finished_recving == {"r1"}
    assert results.failed_recving == {"r1"}
    assert worker.get_block_ids_with_load_errors() == {7, 8}


class FakeDecisionCall:
    """注入的决策调用桩：回放预设响应，记录请求（对齐 test_decision 桩语义）。"""

    def __init__(self, response=None, error=None) -> None:
        self.response = response
        self.error = error
        self.requests: list = []

    def __call__(self, request, timeout):
        self.requests.append(request)
        if self.error is not None:
            raise self.error
        return self.response


def test_deadline_abort_waits_at_least_one_transfer_step(hub):
    """期限重锚后取回批次至少推进一步再撤读（D71 锚点口径回归）。

    现场回归锚点：重锚版 D71 期限是绝对时刻平移，锚点差值只补调度等待，
    相对预算（等待项加重算项）恒为正；调度器 tick 首轮必须先出队发送，
    不能在发送前就按期限撤读。按现场形态注入决策逐块期限（期限远大于
    锚点差值，平移后期限仍在时钟之后），真调度器接登记回调，首轮 tick
    出队发送，时钟越期后 tick 撤读，块必须真发出去过。
    """
    from kvferry_connector.buffer import PinnedPool
    from kvferry_connector.config import TransferConfig
    from kvferry_connector.scheduler import Scheduler
    from kvferry_connector.state import BlockTable

    hashes = _hashes(3)
    keys = [h.hex() for h in hashes]
    clock = FakeClock(1000)
    # 决策期限 9900：锚点差值 3000 平移后为 12900，相对预算 8900ms，恒为正。
    response = decision_pb2.DecisionQueryResponse(
        action=decision_pb2.DECISION_ACTION_RETRIEVE
    )
    group = response.layer_blocks.add(layer=storage_pb2.BLOCK_LAYER_LOCAL)
    for key in keys:
        entry = group.blocks.add()
        entry.block_key.CopyFrom(SCOPE.key(key).to_proto())
        entry.deadline_ms = 9900
    report = FakeReport()
    connector, _ = _make_connector(
        set(keys),
        clock=clock,
        decision=DecisionClient(
            FakeDecisionCall(response), scope=SCOPE, clock=FakeClock(1000)
        ),
        report=report,
        deadline_ms=500,
    )

    table = BlockTable()
    block_bytes = 64
    pool = PinnedPool(4 * block_bytes, block_bytes)
    sent: list[str] = []
    sched = Scheduler(
        TransferConfig(inflight_blocks_cap=8),
        table,
        pool,
        clock,
        lambda batch: sent.extend(block.block_id for block in batch),
        lambda abort: None,
        connector.on_request_done,
        8,
    )
    _arm_hub(hub, lookup=FakeLookup(set(keys)))
    connector.set_registrar(SchedulerRegistrar(sched, source_node="nodeA"))

    # 该用例验证 D139 留尾本身：12 token（3 块整对齐）放行前 2 块，尾块
    # 本地算；不走带尾 token 的 _real_request（那样 3 块全命中）。
    request = Request(
        request_id="r1",
        prompt_token_ids=list(range(3 * BLOCK_SIZE)),
        sampling_params=SamplingParams(max_tokens=2),
        pooling_params=None,
        block_hashes=hashes,
    )
    _hit_and_register(connector, request, [7, 8])
    fetch_keys = keys[:2]

    # 入队即首轮 tick（SchedulerRegistrar 语义）：期限未到，块必须已出队
    # 发送，而不是入队即过期直接撤读。
    assert sent == fetch_keys
    sched.tick()
    assert sent == fetch_keys

    clock.advance(9000)
    sched.tick()
    binding = connector._bindings["r1"]
    assert binding.phase is BindingPhase.DONE
    assert binding.done_event.failed_block_ids == frozenset(fetch_keys)
    assert report.calls == [
        ("r1", 10000, 0, False, FETCH_STATUS_FAILED, FETCH_FAILURE_KIND_DEADLINE_MISSED)
    ]


# --------------------------------------------------------------- 路径装配


def test_assembly_selects_transfer_path(hub):
    """装配期调用路径选择（D60）：默认配置选出 tcp 并记进 connector。"""
    connector, _ = _make_connector(set(), kv_cache_config=None)
    assert connector._transfer_path == "tcp"


def test_assembly_rejects_rdma_path(hub):
    """transfer_path=rdma 时装配期抛 RdmaUnavailable，取回组件不完成装配（D60）。"""
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config={
            "block_size": BLOCK_SIZE,
            "transfer_path": "rdma",
            "model_identity": MODEL_IDENTITY,
        },
    )
    vllm_config = SimpleNamespace(
        kv_transfer_config=cfg,
        cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
    )
    with pytest.raises(RdmaUnavailable):
        KVFerryConnector(
            vllm_config,
            KVConnectorRole.SCHEDULER,
            None,
            lookup=FakeLookup(set(), all_when_empty=True),
            block_size=BLOCK_SIZE,
        )


# --------------------------------------------------------------- 模型身份命名空间


def test_model_identity_namespaces_lookup_and_save_ids(hub):
    """模型身份参与块 ID（D322）：命中查询与保存计划同一映射，恒 64 hex。"""
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(2)
    connector, lookup = _make_connector(
        set(),
        hash_to_id=None,
        extra={"step_stats_enabled": False},
    )
    request = _real_request("r1", hashes)

    connector.get_num_new_matched_tokens(request, 0)

    prefix = f"{MODEL_IDENTITY}\x00".encode()
    expected = tuple(
        hashlib.sha256(prefix + block_hash).hexdigest() for block_hash in hashes
    )
    assert all(len(value) == 64 for value in expected)
    assert tuple(lookup.calls[0]) == expected
    assert tuple(lookup.calls[0]) != tuple(block_hash.hex() for block_hash in hashes)

    connector._save_ready = True
    assert connector._register_save_plan("r1", request, [7, 8]) is True
    assert connector._save_plans["r1"].block_hashes == expected


def test_model_identity_missing_fails_assembly(hub):
    """model_identity 缺失时装配期失败（D322），不给默认值。"""
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config={"block_size": BLOCK_SIZE},
    )
    vllm_config = SimpleNamespace(
        kv_transfer_config=cfg,
        cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
    )
    with pytest.raises(upstream.ConfigError, match="model_identity is required"):
        KVFerryConnector(
            vllm_config,
            KVConnectorRole.SCHEDULER,
            None,
            lookup=FakeLookup(set(), all_when_empty=True),
            block_size=BLOCK_SIZE,
        )


@pytest.mark.parametrize(
    "identity",
    [123, "no-at", "@revision", "name@", "\x00name@revision", "na me@revision"],
)
def test_model_identity_invalid_fails_assembly(hub, identity):
    """model_identity 非法时装配期失败（D322）：非字符串、缺段、空白。"""
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config={
            "block_size": BLOCK_SIZE,
            "model_identity": identity,
        },
    )
    vllm_config = SimpleNamespace(
        kv_transfer_config=cfg,
        cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
    )
    with pytest.raises(upstream.ConfigError, match="model_identity"):
        KVFerryConnector(
            vllm_config,
            KVConnectorRole.SCHEDULER,
            None,
            lookup=FakeLookup(set(), all_when_empty=True),
            block_size=BLOCK_SIZE,
        )


# --------------------------------------------------------------- no_block 观测


def _no_block_records(caplog) -> list:
    return [r for r in caplog.records if "result=no_block" in r.getMessage()]


def test_no_block_log_fields_on_missing_hashes(hub, caplog):
    """block_hashes 缺失：no_block 日志带结构化字段，首查询为 warning。"""
    _arm_hub(hub, registrar=lambda binding: None)
    request = _real_request("r1", [])
    connector, _ = _make_connector(set(), kv_cache_config=None)
    with caplog.at_level(logging.INFO, logger="kvferry_connector.upstream"):
        connector.get_num_new_matched_tokens(request, 0)
    records = _no_block_records(caplog)
    assert len(records) == 1
    record = records[0]
    assert record.levelno == logging.WARNING
    message = record.getMessage()
    assert "hashes=0" in message
    assert "start_block=0" in message
    assert "num_computed_tokens=0" in message
    assert f"hash_block_size={BLOCK_SIZE}" in message
    assert "block_hashes_present=False" in message


def test_no_block_log_fields_on_out_of_range_start(hub, caplog):
    """start_block 越界：哈希在场但深度越界，字段区分开两类静默出口。"""
    _arm_hub(hub, registrar=lambda binding: None)
    request = _real_request("r1", _hashes(2))
    connector, _ = _make_connector(set(), kv_cache_config=None)
    with caplog.at_level(logging.INFO, logger="kvferry_connector.upstream"):
        connector.get_num_new_matched_tokens(request, 3 * BLOCK_SIZE)
    records = _no_block_records(caplog)
    assert len(records) == 1
    record = records[0]
    assert record.levelno == logging.WARNING
    message = record.getMessage()
    assert "hashes=2" in message
    assert "start_block=3" in message
    assert f"num_computed_tokens={3 * BLOCK_SIZE}" in message
    assert "block_hashes_present=True" in message


def test_no_block_repeat_query_stays_info(hub, caplog):
    """同一 request_id 首查询 warning，重复查询回 info。"""
    _arm_hub(hub, registrar=lambda binding: None)
    request = _real_request("r1", [])
    connector, _ = _make_connector(set(), kv_cache_config=None)
    with caplog.at_level(logging.INFO, logger="kvferry_connector.upstream"):
        connector.get_num_new_matched_tokens(request, 0)
        connector.get_num_new_matched_tokens(request, 0)
        connector.get_num_new_matched_tokens(request, 0)
    records = _no_block_records(caplog)
    assert [r.levelno for r in records] == [
        logging.WARNING,
        logging.INFO,
        logging.INFO,
    ]


def test_no_block_repeat_query_per_request(hub, caplog):
    """warning 口径按 request_id 区分：新请求重新按首查询计。"""
    _arm_hub(hub, registrar=lambda binding: None)
    connector, _ = _make_connector(set(), kv_cache_config=None)
    with caplog.at_level(logging.INFO, logger="kvferry_connector.upstream"):
        connector.get_num_new_matched_tokens(_real_request("r1", []), 0)
        connector.get_num_new_matched_tokens(_real_request("r2", []), 0)
    records = _no_block_records(caplog)
    assert [r.levelno for r in records] == [logging.WARNING, logging.WARNING]


def test_no_block_tracker_bounded(hub):
    """追踪集合有界：超出上限挤掉最旧 request_id，防内存泄漏。"""
    connector, _ = _make_connector(set(), kv_cache_config=None)
    total = upstream._NO_BLOCK_TRACE_LIMIT + 16
    for index in range(total):
        connector._note_no_block(f"r{index}")
    assert len(connector._no_block_seen) == upstream._NO_BLOCK_TRACE_LIMIT
    assert "r0" not in connector._no_block_seen
    assert f"r{total - 1}" in connector._no_block_seen


def _ledger_events(path):
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def test_admission_reject_writes_ledger(hub, tmp_path, monkeypatch):
    """准入拒绝分支落 admission 账本：字段取 _admission_overrun 读数。"""

    class _RateFetch(_DummyFetch):
        def inflight_bytes_per_ms(self) -> int:
            return 1

    ledger_path = tmp_path / "connector_ledger.jsonl"
    monkeypatch.setenv("KVFERRY_CONNECTOR_REQUEST_LEDGER", str(ledger_path))
    _arm_hub(hub, registrar=lambda binding: None, fetch=_RateFetch())
    hub.note_transfer_scheduler(
        SimpleNamespace(
            pending_block_count=lambda: 10,
            inflight_block_count=lambda: 0,
            full_cap=lambda: 73,
        )
    )
    keys = [h.hex() for h in _hashes(40)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            (
                (
                    storage_pb2.BLOCK_LAYER_LOCAL,
                    tuple((k, 1100) for k in keys),
                ),
            ),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=FakeClock(1000),
        registrar=lambda binding: None,
    )
    request = _real_request("r1", _hashes(40))

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    events = _ledger_events(ledger_path)
    admission = [event for event in events if event["event"] == "admission"]
    assert len(admission) == 1
    assert admission[0]["request_id"] == "r1"
    assert admission[0]["result"] == "reject"
    assert admission[0]["reason"] == "queue_overrun"
    assert admission[0]["queue_blocks"] == 10
    # 分子只算本请求 40 块：40×64×5/4/1 = 3200ms。
    assert admission[0]["est_ms"] == 3200
    assert admission[0]["remaining_ms"] == 100
    assert admission[0]["rate_bytes_per_ms"] == 1


def test_admission_admit_and_register_write_ledger(hub, tmp_path, monkeypatch):
    """准入放行与登记分支落账本：放行记 rate/queue/est/remaining，登记
    记期限平移读数。"""

    class _RateFetch(_DummyFetch):
        def inflight_bytes_per_ms(self) -> int:
            return 1

    ledger_path = tmp_path / "connector_ledger.jsonl"
    monkeypatch.setenv("KVFERRY_CONNECTOR_REQUEST_LEDGER", str(ledger_path))
    _arm_hub(hub, registrar=lambda binding: None, fetch=_RateFetch())
    hub.note_transfer_scheduler(
        SimpleNamespace(
            pending_block_count=lambda: 0,
            inflight_block_count=lambda: 0,
            full_cap=lambda: 73,
        )
    )
    keys = [h.hex() for h in _hashes(2)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=FakeClock(1000),
        registrar=lambda binding: None,
    )
    request = _real_request("r1", _hashes(2))

    assert connector.get_num_new_matched_tokens(request, 0) == (4, False)
    connector.update_state_after_alloc(request, _real_blocks([50, 51]), 8)
    events = _ledger_events(ledger_path)
    admission = [event for event in events if event["event"] == "admission"]
    assert len(admission) == 1
    assert admission[0]["result"] == "admit"
    assert admission[0]["queue_blocks"] == 0
    assert admission[0]["rate_bytes_per_ms"] == 1
    assert admission[0]["est_ms"] == 80
    assert admission[0]["remaining_ms"] == 4000
    assert "lag_ms" not in admission[0]
    register = [event for event in events if event["event"] == "register"]
    assert len(register) == 1
    assert register[0]["request_id"] == "r1"
    assert register[0]["blocks"] == 1
    assert register[0]["deadline_ms"] == 5000
    assert register[0]["remaining_ms"] == 4000
    assert register[0]["budget_ms"] == 4000
    assert register[0]["reanchored"] is True


def test_admission_rate_uses_table_capacity_minus_occupancy(hub):
    """P13 口径：准入速率取静态能力上限减窗口实际占用。

    有表值时，窗口无样本按空载能力（table_capacity），有样本按差值
    （table_remaining）；占用超过能力按 0.9 上限钳住，剩余保留一成。
    表不可用时保持既有窗口/兜底降级。
    """

    class _RateFetch(_DummyFetch):
        def __init__(self, rate: int) -> None:
            self._rate = rate

        def inflight_bytes_per_ms(self) -> int:
            return self._rate

    def _rate_for(capacity, occupancy):
        fetch = _RateFetch(occupancy)
        _arm_hub(hub, registrar=lambda binding: None, fetch=fetch)
        connector, _ = _make_connector(set(), lookup=FakeLookup(set()))
        connector._fetch_capacity_bytes_per_ms = capacity
        return connector._admission_rate(), connector._admission_rate_source()

    assert _rate_for(1000, 0) == (1000, "table_capacity")
    assert _rate_for(1000, 400) == (600, "table_remaining")
    # 占用超过能力时钳到 0.9，剩余至少一成。
    assert _rate_for(1000, 1500) == (99, "table_remaining")
    # 表不可用：窗口有样本用窗口，窗口也无样本返回 0 表示能力未知。
    assert _rate_for(None, 400) == (400, "window")
    assert _rate_for(None, 0) == (0, "unknown")


def test_admission_rate_unknown_skips_overrun(hub):
    """能力未知时不判排空超期：不按编造的兜底速率拒绝取回。"""

    class _EmptyFetch(_DummyFetch):
        def inflight_bytes_per_ms(self) -> int:
            return 0

    _arm_hub(hub, registrar=lambda binding: None, fetch=_EmptyFetch())
    connector, _ = _make_connector(set(), lookup=FakeLookup(set()))
    connector._fetch_capacity_bytes_per_ms = None
    assert connector._admission_rate() == 0
    assert connector._admission_rate_source() == "unknown"
    # 40 块、期限还剩 1s：速率未知时放行，不返回拒绝读数。
    deadline = int(time.monotonic() * 1000) + 1000
    assert connector._admission_overrun(40, (deadline,)) is None


def test_admission_rejects_when_transfer_unreachable(hub, tmp_path, monkeypatch):
    """数据面不可达时请求改走整请求重算：准入拒绝，返回未命中。"""

    class _UnreachableFetch(_DummyFetch):
        def probe(self) -> bool:
            return False

    ledger_path = tmp_path / "connector_ledger.jsonl"
    monkeypatch.setenv("KVFERRY_CONNECTOR_REQUEST_LEDGER", str(ledger_path))
    _arm_hub(hub, registrar=lambda binding: None, fetch=_UnreachableFetch())
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        clock=FakeClock(1000),
        registrar=lambda binding: None,
    )
    request = _real_request("r1", _hashes(4))

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    admission = [
        event
        for event in _ledger_events(ledger_path)
        if event["event"] == "admission"
    ]
    assert len(admission) == 1
    assert admission[0]["result"] == "reject"
    assert admission[0]["reason"] == "transfer_unreachable"


def test_admission_rate_counts_reserved_demand_when_window_empty(hub):
    """P15 口径：窗口无完成样本但在途预留存在时，准入速率低于空载能力。

    124 块 × 64B、期限剩 1000ms 折算需求 8 B/ms；表值 1000 B/ms 的剩余能力
    按 992 B/ms 计，不再按空载 1000 B/ms 放行。预留释放后恢复空载读数。
    """

    class _ZeroRateFetch(_DummyFetch):
        def inflight_bytes_per_ms(self) -> int:
            return 0

    _arm_hub(hub, registrar=lambda binding: None, fetch=_ZeroRateFetch())
    connector, _ = _make_connector(
        set(), lookup=FakeLookup(set()), clock=FakeClock(1000)
    )
    connector._fetch_capacity_bytes_per_ms = 1000

    # 无在途：空载表值。
    assert connector._admission_rate() == 1000
    assert connector._admission_rate_source() == "table_capacity"

    connector._note_admission_grant("r1", 124, 2000)
    rate = connector._admission_rate()
    assert rate < 1000
    assert rate == 992
    assert connector._admission_rate_source() == "table_reserved"

    # 在途请求结束（登记或收尾释放）后速率恢复空载能力。
    connector._release_admission_grant("r1")
    assert connector._admission_rate() == 1000
    assert connector._admission_rate_source() == "table_capacity"


def test_admission_ledger_marks_reserved_rate_source(hub, tmp_path, monkeypatch):
    """P15：预留需求参与估算时，准入账本的 rate_source 记 table_reserved。"""

    class _ZeroRateFetch(_DummyFetch):
        def inflight_bytes_per_ms(self) -> int:
            return 0

    ledger_path = tmp_path / "connector_ledger.jsonl"
    monkeypatch.setenv("KVFERRY_CONNECTOR_REQUEST_LEDGER", str(ledger_path))
    _arm_hub(hub, registrar=lambda binding: None, fetch=_ZeroRateFetch())
    keys = [h.hex() for h in _hashes(1)]
    call = FakeDecisionCall(
        _decision_response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            ((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
        )
    )
    connector, _ = _make_connector(
        set(),
        lookup=FakeLookup(set(), all_when_empty=True),
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        clock=FakeClock(1000),
        registrar=lambda binding: None,
    )
    connector._fetch_capacity_bytes_per_ms = 1000

    first = _real_request("r1", _hashes(1))
    assert connector.get_num_new_matched_tokens(first, 0) == (4, False)
    second = _real_request("r2", _hashes(1))
    assert connector.get_num_new_matched_tokens(second, 0) == (4, False)

    admission = [
        event for event in _ledger_events(ledger_path) if event["event"] == "admission"
    ]
    assert [event["request_id"] for event in admission] == ["r1", "r2"]
    assert admission[0]["rate_source"] == "table_capacity"
    # 首个请求尚未登记，第二个请求的估算扣掉它的需求份额。
    assert admission[1]["rate_source"] == "table_reserved"
    assert admission[1]["rate_bytes_per_ms"] == 999


def _kv_pool_config(num_blocks: int, block_bytes: int):
    """构造只供块字节与池容量推导用的缓存布局（P14）。"""
    return SimpleNamespace(
        num_blocks=num_blocks,
        kv_cache_tensors=[
            SimpleNamespace(
                layers=["layer0"],
                offset=0,
                layer_stride=num_blocks * block_bytes,
                block_stride=block_bytes,
            )
        ],
    )


def test_recv_buffer_default_derived_from_kv_pool():
    """P14：接收中转区缺省容量按引擎 KV 池容量推导，大于旧缺省 64MiB。"""
    kv_cache_config = _kv_pool_config(num_blocks=1024, block_bytes=256 * 1024)

    cfg = upstream._build_transfer_config(
        {"model_identity": MODEL_IDENTITY}, kv_cache_config
    )

    assert cfg.recv_buffer_mib == 256
    assert cfg.recv_buffer_mib > 64


def test_recv_buffer_explicit_config_wins_over_kv_pool():
    """P14：显式配置 recv_buffer_mib 时以显式值为准，不按池容量覆盖。"""
    kv_cache_config = _kv_pool_config(num_blocks=1024, block_bytes=256 * 1024)

    cfg = upstream._build_transfer_config(
        {"recv_buffer_mib": 7, "model_identity": MODEL_IDENTITY}, kv_cache_config
    )

    assert cfg.recv_buffer_mib == 7


def test_direct_keys_reach_transfer_config():
    """GDS 直连两键经 kv_connector_extra_config 进 TransferConfig（D244、
    D245）：开关与池容量按显式值生效。"""
    kv_cache_config = _kv_pool_config(num_blocks=1024, block_bytes=256 * 1024)

    cfg = upstream._build_transfer_config(
        {
            "direct_read_enabled": False,
            "direct_hbm_pool_mib": 128,
            "recv_buffer_mib": 7,
            "model_identity": MODEL_IDENTITY,
        },
        kv_cache_config,
    )

    assert cfg.direct_read_enabled is False
    assert cfg.direct_hbm_pool_mib == 128


def test_direct_keys_default_when_absent():
    """直连两键未注入时按缺省生效（D244、D245）：开关 true、池容量走推导。"""
    kv_cache_config = _kv_pool_config(num_blocks=1024, block_bytes=256 * 1024)

    cfg = upstream._build_transfer_config(
        {"model_identity": MODEL_IDENTITY}, kv_cache_config
    )

    assert cfg.direct_read_enabled is True
    assert cfg.direct_hbm_pool_mib is None


def test_direct_keys_invalid_rejected():
    """直连两键非法值装配期拒绝（D244、D245）：非布尔与池容量零值。"""
    kv_cache_config = _kv_pool_config(num_blocks=1024, block_bytes=256 * 1024)

    with pytest.raises(upstream.ConfigError):
        upstream._build_transfer_config(
            {
                "direct_read_enabled": "true",
                "model_identity": MODEL_IDENTITY,
            },
            kv_cache_config,
        )
    with pytest.raises(upstream.ConfigError):
        upstream._build_transfer_config(
            {"direct_hbm_pool_mib": 0, "model_identity": MODEL_IDENTITY},
            kv_cache_config,
        )


class _StubReceiptClient:
    """段 pin 回执客户端桩（D246）：with_addr 记录地址供断言对接。"""

    recorded_addr: str | None = None

    @classmethod
    def with_addr(
        cls, addr: str, *, timeout_ms: int = 500, cfg=None, scope=None
    ) -> "_StubReceiptClient":
        cls.recorded_addr = addr
        return cls()


def test_assemble_direct_channel_success(monkeypatch):
    """直连通道装配成功（D245、D247、D251）：定档 gds、判据跳过、读通道与
    段 pin 回执客户端组装成 DirectChannel。"""
    monkeypatch.setattr(upstream, "detect_mode", lambda: "gds")
    reader, pool = object(), object()
    monkeypatch.setattr(
        upstream, "assemble_direct_reader", lambda *args, **kwargs: (reader, pool)
    )
    monkeypatch.setattr(
        "kvferry_connector.rdma.StagingReceiptClient", _StubReceiptClient
    )
    channel = upstream._assemble_direct_channel(
        {}, upstream.TransferConfig(), "127.0.0.1:9100", 4096, 8
    )
    assert isinstance(channel, upstream.DirectChannel)
    assert channel.mode == "gds"
    assert channel.reader is reader
    assert channel.pool is pool
    assert channel.receipt is not None
    assert _StubReceiptClient.recorded_addr == "127.0.0.1:9100"


def test_assemble_direct_channel_gate_no_gain(monkeypatch):
    """判据判无收益退 pinned（D251）：两行 p25 比对不通过返回 None。"""
    monkeypatch.setattr(upstream, "detect_mode", lambda: "gds")
    monkeypatch.setattr(
        upstream,
        "load_gate_rows",
        lambda _path: {
            "nvme-direct": {"bandwidth_gib_s_p25": 1.0},
            "nvme-staged": {"bandwidth_gib_s_p25": 2.0},
        },
    )
    channel = upstream._assemble_direct_channel(
        {}, upstream.TransferConfig(), "127.0.0.1:9100", 4096, 8
    )
    assert channel is None


def test_assemble_direct_channel_mode_unavailable(monkeypatch):
    """定档 unavailable 退 pinned（D243、D245）：返回 None 记原因。"""
    monkeypatch.setattr(upstream, "detect_mode", lambda: "unavailable")
    channel = upstream._assemble_direct_channel(
        {}, upstream.TransferConfig(), "127.0.0.1:9100", 4096, 8
    )
    assert channel is None


def test_assemble_direct_channel_disabled_skips_probe(monkeypatch):
    """开关关闭不探测（D244）：直接返回 None，detect_mode 不被调用。"""
    monkeypatch.setattr(
        upstream, "detect_mode", lambda: pytest.fail("detect_mode should not run")
    )
    cfg = upstream.TransferConfig(direct_read_enabled=False)
    assert upstream._assemble_direct_channel({}, cfg, "127.0.0.1:9100", 4096, 8) is None


def test_production_assembly_wires_direct_channel(monkeypatch, hub):
    """生产装配接线（D245、D247、D251）：extra 两键与定档注入下直连通道
    装配成功进 TransferEngine。"""
    monkeypatch.setattr(upstream, "detect_mode", lambda: "gds")
    reader = SimpleNamespace(close=lambda: None)
    pool = SimpleNamespace(close=lambda: None)
    monkeypatch.setattr(
        upstream, "assemble_direct_reader", lambda *args, **kwargs: (reader, pool)
    )
    monkeypatch.setattr(
        "kvferry_connector.rdma.StagingReceiptClient", _StubReceiptClient
    )
    kv_cache_config = _kv_pool_config(num_blocks=1024, block_bytes=256 * 1024)
    connector, _ = _make_connector(
        {"h1"},
        kv_cache_config=kv_cache_config,
        extra={
            "storage_addr": "127.0.0.1:9100",
            "transfer_addr": "127.0.0.1:9101",
            "direct_read_enabled": True,
            "direct_hbm_pool_mib": 1,
            "recv_buffer_mib": 7,
        },
    )
    engine = connector._transfer_engine
    try:
        assert engine is not None
        assert engine._direct is not None
        assert engine._direct.mode == "gds"
    finally:
        if engine is not None:
            engine.close()


def test_production_assembly_falls_back_on_gate_no_gain(monkeypatch, hub):
    """生产装配判无收益退 pinned（D251）：引擎装配成功但直连通道为 None。"""
    monkeypatch.setattr(upstream, "detect_mode", lambda: "gds")
    monkeypatch.setattr(
        upstream,
        "load_gate_rows",
        lambda _path: {
            "nvme-direct": {"bandwidth_gib_s_p25": 1.0},
            "nvme-staged": {"bandwidth_gib_s_p25": 2.0},
        },
    )
    kv_cache_config = _kv_pool_config(num_blocks=1024, block_bytes=256 * 1024)
    connector, _ = _make_connector(
        {"h1"},
        kv_cache_config=kv_cache_config,
        extra={
            "storage_addr": "127.0.0.1:9100",
            "transfer_addr": "127.0.0.1:9101",
            "direct_read_enabled": True,
            "direct_t1_table_path": "/tmp/gate.json",
            "recv_buffer_mib": 7,
        },
    )
    engine = connector._transfer_engine
    try:
        assert engine is not None
        assert engine._direct is None
    finally:
        if engine is not None:
            engine.close()


def test_production_assembly_falls_back_on_mode_unavailable(monkeypatch, hub):
    """生产装配定档 unavailable 退 pinned（D243、D245）：引擎走既有通路。"""
    monkeypatch.setattr(upstream, "detect_mode", lambda: "unavailable")
    kv_cache_config = _kv_pool_config(num_blocks=1024, block_bytes=256 * 1024)
    connector, _ = _make_connector(
        {"h1"},
        kv_cache_config=kv_cache_config,
        extra={
            "storage_addr": "127.0.0.1:9100",
            "transfer_addr": "127.0.0.1:9101",
            "direct_read_enabled": True,
            "recv_buffer_mib": 7,
        },
    )
    engine = connector._transfer_engine
    try:
        assert engine is not None
        assert engine._direct is None
    finally:
        if engine is not None:
            engine.close()


# --------------------------------------------------------------- 分片布局（D312）


def _bare_connector(**attrs) -> KVFerryConnector:
    """只挂需要属性的连接器实例：分片口径的单元面不需要引擎配置。"""
    connector = object.__new__(KVFerryConnector)
    for name, value in attrs.items():
        setattr(connector, name, value)
    return connector


def _runtime_layout(
    tp_size: int, replicas: int, shard_id: tuple[int, int, int]
) -> upstream.RuntimeLayout:
    return upstream.RuntimeLayout(
        layout_id=SCOPE.layout_id,
        shard_id=shard_id,
        replicas=replicas,
        tp_size=tp_size,
        pp_size=1,
        dcp_size=1,
        mode="single_sharded",
    )


def test_admission_block_bytes_count_layout_shards():
    """准入按实际分片字节计量（D312）：逻辑块字节为单分片字节乘分片数；
    复制布局只有一片，按单分片算。"""
    sharded = _bare_connector(
        _block_bytes=4096,
        _hub=SimpleNamespace(block_bytes=0),
        _runtime=_runtime_layout(2, 1, (0, 0, 0)),
    )
    replicated = _bare_connector(
        _block_bytes=4096,
        _hub=SimpleNamespace(block_bytes=0),
        _runtime=_runtime_layout(2, 2, (0, 0, 0)),
    )

    assert sharded._admission_block_bytes() == 2 * 4096
    assert replicated._admission_block_bytes() == 4096


def test_shard_nodes_matrix_falls_back_to_block_node():
    """逐分片来源节点矩阵（D312）：决策给出分片节点的取之，缺项回退块级
    来源节点，矩阵与驻留块同序、分片顺序与布局分片集一致。"""
    connector = _bare_connector(
        _runtime=_runtime_layout(2, 1, (0, 0, 0)),
        _source_node="node-a",
    )

    matrix = connector._shard_nodes_matrix(
        [0, 1],
        {0: "node-a"},
        {0: {(0, 0, 1): "node-b"}},
    )

    assert matrix == (("node-a", "node-b"), ("node-a", "node-a"))


def test_block_shard_offsets_matrix_reads_engine_per_shard():
    """逐块逐分片槽偏移（D312）：未收分片记 -1，worker 按自身分片取槽。"""
    connector = _bare_connector(
        _runtime=_runtime_layout(2, 1, (0, 0, 0)),
        _transfer_engine=SimpleNamespace(
            received_offsets=lambda hash_: (0, 4096)
            if hash_ == "h0"
            else (-1, -1)
        ),
    )

    assert connector._block_shard_offsets_of(("h0", "h1")) == ((0, 4096), (-1, -1))


def test_block_shard_offsets_matrix_empty_for_single_shard_layout():
    """单分片布局不另发逐分片偏移（D312）：计划回落块级偏移口径。"""
    connector = _bare_connector(
        _runtime=_runtime_layout(2, 2, (0, 0, 0)),
        _transfer_engine=SimpleNamespace(received_offsets=lambda hash_: (0,)),
    )

    assert connector._block_shard_offsets_of(("h0",)) == ()


def test_worker_view_reads_its_own_shard_slot_and_receipts_shard_id():
    """worker 取自己分片的槽装配（D312）：偏移取矩阵里自身分片那一项，
    回执按分片块 id 回流，调度侧据此释放该分片的槽。"""
    slot = 4096
    region = SimpleNamespace(view=memoryview(bytearray(slot * 2)))
    region.view[slot : slot + 4] = b"\x02\x00\x00\x00"
    view = upstream.SharedRegionFetchView(
        region, slot, shard_index=1, shard_count=2
    )
    plan = upstream.LoadPlan(
        request_id="r1",
        block_hashes=("h0",),
        vllm_block_ids=(0,),
        block_seq_start=0,
        block_size=BLOCK_SIZE,
        block_shard_offsets=((0, slot),),
    )

    view.update_plan(plan)

    assert view.state("r1", "h0") == "done"
    assert bytes(view.data("h0")) == bytes([2, 0, 0, 0]) + bytes(slot - 4)
    view.note_assembled("r1", "h0")
    assert view.take_receipts() == (("r1", "h0#1"),)


def test_worker_view_waits_when_own_shard_slot_is_missing():
    """自身分片未收（偏移 -1）时 worker 判未就绪（D312）：同块其它分片到齐
    不代表本 rank 能装配。"""
    slot = 4096
    region = SimpleNamespace(view=memoryview(bytearray(slot * 2)))
    view = upstream.SharedRegionFetchView(
        region, slot, shard_index=0, shard_count=2
    )
    plan = upstream.LoadPlan(
        request_id="r1",
        block_hashes=("h0",),
        vllm_block_ids=(0,),
        block_seq_start=0,
        block_size=BLOCK_SIZE,
        block_shard_offsets=((-1, slot),),
    )

    view.update_plan(plan)

    assert view.state("r1", "h0") == "pending"
    assert view.data("h0") is None
