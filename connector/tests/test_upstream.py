"""上游适配器测试（M7）。

request 与 blocks 用真实 vLLM 结构（v1.request.Request、KVCacheBlocks、
KVCacheBlock），验证命中守卫、幂等登记、块槽位映射、meta 装配计划下发、
worker 装配与失败回流。不启动 GPU 之外的真实引擎，clock 与 lookup 都注入。
"""

import pickle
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
from kvferry_connector.lookup import LookupResult
from kvferry_connector.scheduler import RequestDoneEvent
from kvferry_connector.upstream import (
    AssemblyHub,
    Binding,
    BindingPhase,
    KVFerryConnector,
    SchedulerRegistrar,
)

BLOCK_SIZE = 4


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

    def __init__(self, found: set[str]) -> None:
        self.found = found
        self.calls: list[list[str]] = []

    def lookup(self, block_hashes):
        hashes = list(block_hashes)
        self.calls.append(hashes)
        return [LookupResult(block_hash=h, found=h in self.found) for h in hashes]


def _hashes(count: int) -> list[bytes]:
    return [bytes([index]) * 32 for index in range(count)]


def _real_request(request_id: str, hashes: list[bytes]) -> Request:
    """构造真实 vLLM Request：prompt 与 hash 数量按 BLOCK_SIZE 对齐。"""
    return Request(
        request_id=request_id,
        prompt_token_ids=list(range(len(hashes) * BLOCK_SIZE)),
        sampling_params=SamplingParams(max_tokens=2),
        pooling_params=None,
        block_hashes=list(hashes),
    )


def _real_blocks(block_ids: list[int]) -> KVCacheBlocks:
    """构造真实 KVCacheBlocks：单组，块序即传入顺序。"""
    return KVCacheBlocks(
        ([KVCacheBlock(block_id=block_id) for block_id in block_ids],)
    )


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
    hub.bind_transfer(
        registrar=registrar, fetch=fetch or _DummyFetch(), lookup=lookup
    )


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
) -> tuple[KVFerryConnector, FakeLookup | None]:
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config={
            "deadline_ms": deadline_ms,
            "block_size": block_size,
        },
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
        decide=decide,
        deadline_provider=deadline_provider,
        registrar=registrar,
        clock=clock,
        block_size=block_size,
    )
    return connector, fake_lookup


# --------------------------------------------------------------- 命中守卫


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
    hub.bind_transfer(
        registrar=lambda binding: None, fetch=_DummyFetch()
    )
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

    assert (tokens, is_async) == (8, True)


# --------------------------------------------------------------- 幂等与登记


def test_lookup_is_idempotent_per_request(hub):
    _arm_hub(hub, registrar=lambda binding: None)
    hashes = _hashes(3)
    keys = [h.hex() for h in hashes]
    connector, lookup = _make_connector(set(keys), kv_cache_config=None)
    request = _real_request("r1", hashes)

    first = connector.get_num_new_matched_tokens(request, 0)
    second = connector.get_num_new_matched_tokens(request, 0)

    assert first == (12, True)
    assert second == first
    # 重复查询不重复发 lookup（D57 一次请求一次批量查询）。
    assert len(lookup.calls) == 1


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
    assert (tokens, is_async) == (8, True)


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

    connector.update_state_after_alloc(
        request, _real_blocks([50, 51, 52, 53]), 12
    )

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

    def __init__(self, block_bytes: int, blocks: dict[str, str], data: dict[str, bytes]):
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
    # 每 step 驱动一次传输引擎 tick（R41）。
    assert fetch.ticks == 1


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

    connector.register_kv_caches({"layer0": torch.zeros(8, block_span, dtype=torch.uint8)})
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
    hub: AssemblyHub, kv_cache_config: object = None
) -> KVFerryConnector:
    return KVFerryConnector(
        SimpleNamespace(
            kv_transfer_config=KVTransferConfig(
                kv_connector="KVFerryConnector",
                kv_role="kv_consumer",
                kv_connector_extra_config={"block_size": BLOCK_SIZE},
            ),
            cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
        ),
        KVConnectorRole.WORKER,
        kv_cache_config,
        lookup=FakeLookup(set()),
        block_size=BLOCK_SIZE,
    )
    return KVFerryConnector(
        SimpleNamespace(
            kv_transfer_config=KVTransferConfig(
                kv_connector="KVFerryConnector",
                kv_role="kv_consumer",
                kv_connector_extra_config={"block_size": BLOCK_SIZE},
            ),
            cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
        ),
        KVConnectorRole.WORKER,
        None,
        lookup=FakeLookup(set()),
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

    connector.register_kv_caches({"layer0": torch.zeros(8, block_span, dtype=torch.uint8)})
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
    """登记回调把命中块交给 M6，块序沿用完整请求的块序。"""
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


def test_miss_lookup_records_calls():
    from kvferry_connector.upstream import _MissLookup

    lookup = _MissLookup()
    assert lookup.lookup(["aa"]) == [LookupResult(block_hash="aa", found=False)]
    assert lookup.calls == [["aa"]]