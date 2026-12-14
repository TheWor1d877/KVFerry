"""D61 请求级事件到上游的映射测试。

走完整链路：connector 命中登记与映射经 SchedulerRegistrar 登记调度器，
调度器产出块完成/失败/撤读事件，D61 回调落成 scheduler 侧终态，build_connector_meta
下发装配计划，worker 侧消费后经 get_transfer_results 与
get_block_ids_with_load_errors 上报。验证全完成、部分失败、已撤读、重复事件
去重与超期块失败集合；失败集合与 scheduler 的 D61 事件逐条对账。
不启动 GPU、不连网络。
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
from kvferry_connector.buffer import PinnedPool
from kvferry_connector.config import TransferConfig
from kvferry_connector.lookup import LookupResult
from kvferry_connector.scheduler import AbortEvent, RequestDoneEvent, Scheduler
from kvferry_connector.state import BlockTable
from kvferry_connector.upstream import AssemblyHub, KVFerryConnector, SchedulerRegistrar

BLOCK_SIZE = 8
BLOCK_SPAN = 64


class FakeClock:
    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


class FakeLookup:
    def __init__(self, found: set[str]) -> None:
        self.found = found

    def lookup(self, block_hashes):
        return [LookupResult(block_hash=h, found=h in self.found) for h in block_hashes]


def _hashes(count: int) -> list[bytes]:
    return [bytes([index]) * 32 for index in range(count)]


def _real_request(request_id: str, hashes: list[bytes]) -> Request:
    return Request(
        request_id=request_id,
        prompt_token_ids=list(range(len(hashes) * BLOCK_SIZE + 1)),
        sampling_params=SamplingParams(max_tokens=2),
        pooling_params=None,
        block_hashes=list(hashes),
    )


def _real_blocks(block_ids: list[int]) -> KVCacheBlocks:
    return KVCacheBlocks(([KVCacheBlock(block_id=block_id) for block_id in block_ids],))


class _DummyFetch:
    """scheduler 侧守卫用的占位接收侧视图。"""

    def block_bytes(self) -> int:
        return BLOCK_SPAN

    def state(self, request_id: str, block_hash: str) -> str:
        return "pending"

    def data(self, block_hash: str) -> memoryview | None:
        return None


@pytest.fixture()
def hub(monkeypatch):
    fresh = AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", fresh)
    yield fresh
    fresh.reset()


def _worker_connector() -> KVFerryConnector:
    # 上报链路用例走 D113 主干 async 形态（装配完成经 finished_recving 门禁
    # 上报，与 vLLM WAITING_FOR_REMOTE_KVS 放行流程对账）；层间流水同步放行
    # 形态（D112）的完成收尾不走上报集合，由层间流水用例覆盖。
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config={
            "block_size": BLOCK_SIZE,
            "layered_prefill_enabled": False,
            "model_identity": "Qwen/Qwen3-1.7B@r20261213",
        },
    )
    vllm_config = SimpleNamespace(
        kv_transfer_config=cfg,
        cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
    )
    return KVFerryConnector(
        vllm_config,
        KVConnectorRole.WORKER,
        None,
        lookup=FakeLookup(set()),
        block_size=BLOCK_SIZE,
        hash_to_id=upstream._hash_to_text,
    )


class Harness:
    """connector、调度器与同一批块哈希的完整链路。

    登记传输由 connector.update_state_after_alloc 经 SchedulerRegistrar 驱动，
    deadline 与调度器共用同一 FakeClock（R41 同一单调时钟口径）。
    """

    def __init__(self, hub: AssemblyHub, deadline_ms: int = 10000) -> None:
        self.hashes = _hashes(2)
        self.keys = [h.hex() for h in self.hashes]
        self.request = _real_request("r1", self.hashes)
        self.clock = FakeClock()
        self.worker: KVFerryConnector | None = None
        self.table = BlockTable()
        self.buffer = PinnedPool(4 * BLOCK_SPAN, BLOCK_SPAN)
        self.sent: list = []
        self.aborts: list[AbortEvent] = []
        self.dones: list[RequestDoneEvent] = []

        def on_done(event: RequestDoneEvent) -> None:
            self.dones.append(event)
            self.connector.on_request_done(event)

        self.scheduler = Scheduler(
            TransferConfig(inflight_blocks_cap=4),
            self.table,
            self.buffer,
            self.clock,
            lambda batch: self.sent.extend(batch),
            self.aborts.append,
            on_done,
            4,
        )
        hub.bind_worker(
            {"layer0": torch.zeros(8, BLOCK_SPAN, dtype=torch.uint8)},
            SimpleNamespace(
                num_blocks=8,
                kv_cache_tensors=[
                    SimpleNamespace(
                        layers=["layer0"],
                        offset=0,
                        layer_stride=8 * BLOCK_SPAN,
                        block_stride=BLOCK_SPAN,
                    )
                ],
            ),
        )
        hub.bind_transfer(
            registrar=SchedulerRegistrar(self.scheduler, source_node="nodeA"),
            fetch=_DummyFetch(),
        )

        cfg = KVTransferConfig(
            kv_connector="KVFerryConnector",
            kv_role="kv_consumer",
            kv_connector_extra_config={
                "block_size": BLOCK_SIZE,
                "deadline_ms": deadline_ms,
                "model_identity": "Qwen/Qwen3-1.7B@r20261213",
            },
        )
        vllm_config = SimpleNamespace(
            kv_transfer_config=cfg,
            cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
        )
        self.connector = KVFerryConnector(
            vllm_config,
            KVConnectorRole.SCHEDULER,
            None,
            lookup=FakeLookup(set(self.keys)),
            block_size=BLOCK_SIZE,
            clock=self.clock,
            hash_to_id=upstream._hash_to_text,
        )

        tokens, is_async = self.connector.get_num_new_matched_tokens(self.request, 0)
        assert is_async is False  # D112 层间流水同步放行口径
        # 确认块槽位后 connector 经 registrar 登记调度器并启动传输。
        self.connector.update_state_after_alloc(
            self.request, _real_blocks([10, 11]), tokens
        )

    def vllm_ids(self, hashes) -> set[int]:
        index = {
            key: block_id for key, block_id in zip(self.keys, [10, 11], strict=False)
        }
        return {index[h] for h in hashes}

    def worker_report(self, reported: set[str] | None = None):
        """scheduler 侧 meta 下发，worker 侧消费并返回上报结果。

        worker connector 是常驻实例，跨 step 只换 meta；去重集合随之延续。
        """
        if self.worker is None:
            self.worker = _worker_connector()
        if reported:
            self.worker._reported |= set(reported)
        meta = self.connector.build_connector_meta(None)
        self.worker.bind_connector_metadata(meta)
        self.worker.start_load_kv(None)
        results = self.worker.get_transfer_results(set())
        errors = self.worker.get_block_ids_with_load_errors()
        return results, errors


def test_all_completed_maps_to_finished_recving(hub):
    harness = Harness(hub)
    harness.scheduler.tick()
    assert [block.block_id for block in harness.sent] == harness.keys

    harness.scheduler.on_block_done(harness.keys[0], BLOCK_SPAN)
    harness.scheduler.on_block_done(harness.keys[1], BLOCK_SPAN)

    assert len(harness.dones) == 1
    event = harness.dones[0]
    assert event.completed_block_ids == frozenset(harness.keys)
    assert event.failed_block_ids == frozenset()

    results, errors = harness.worker_report()
    assert results.finished_recving == {"r1"}
    assert results.failed_recving == set()
    assert errors == set()


def test_partial_failure_reports_failed_recving_and_invalid_blocks(hub):
    harness = Harness(hub)
    harness.scheduler.tick()
    harness.scheduler.on_block_done(harness.keys[0], BLOCK_SPAN)
    harness.scheduler.on_block_failed(harness.keys[1], "crc_mismatch")

    assert len(harness.dones) == 1
    event = harness.dones[0]
    assert event.failed_block_ids == frozenset(harness.keys[1:])
    assert event.prefix_depth == 1

    # 失败请求同时进 finished_recving 与 failed_recving，否则调度器一直等。
    results, errors = harness.worker_report()
    assert results.finished_recving == {"r1"}
    assert results.failed_recving == {"r1"}
    assert errors == {11}
    assert errors == harness.vllm_ids(event.failed_block_ids)


def test_aborted_request_reports_finished_and_all_failed_blocks(hub):
    harness = Harness(hub, deadline_ms=500)
    harness.scheduler.tick()
    assert len(harness.sent) == 2

    harness.clock.advance(500)
    harness.scheduler.tick()

    assert len(harness.aborts) == 1
    assert harness.aborts[0].completed_block_ids == frozenset()
    assert len(harness.dones) == 1
    event = harness.dones[0]
    assert event.completed_block_ids == frozenset()
    assert event.failed_block_ids == frozenset(harness.keys)

    results, errors = harness.worker_report()
    assert results.finished_recving == {"r1"}
    assert results.failed_recving == {"r1"}
    assert errors == {10, 11}
    assert errors == harness.vllm_ids(event.failed_block_ids)


def test_partial_completed_prefix_survives_abort(hub):
    harness = Harness(hub, deadline_ms=500)
    harness.scheduler.tick()
    harness.scheduler.on_block_done(harness.keys[0], BLOCK_SPAN)

    harness.clock.advance(500)
    harness.scheduler.tick()

    event = harness.dones[0]
    assert event.completed_block_ids == frozenset(harness.keys[:1])
    assert event.failed_block_ids == frozenset(harness.keys[1:])
    assert event.prefix_depth == 1
    _, errors = harness.worker_report()
    assert errors == {11}


def test_worker_reports_each_request_once(hub):
    """终态计划重复下发时 worker 只上报一次，调度器不会重复放行。"""
    harness = Harness(hub)
    harness.scheduler.tick()
    harness.scheduler.on_block_done(harness.keys[0], BLOCK_SPAN)
    harness.scheduler.on_block_done(harness.keys[1], BLOCK_SPAN)

    results, _ = harness.worker_report()
    assert results.finished_recving == {"r1"}

    # meta 每 step 重建，终态计划仍在；worker 已上报集合去重。
    results_again, _ = harness.worker_report()
    assert results_again.finished_recving == set()
    assert results_again.failed_recving == set()


def test_duplicate_done_event_is_deduplicated(hub):
    harness = Harness(hub)
    harness.scheduler.tick()
    harness.scheduler.on_block_done(harness.keys[0], BLOCK_SPAN)
    harness.scheduler.on_block_done(harness.keys[1], BLOCK_SPAN)
    event = harness.dones[0]

    results, _ = harness.worker_report()
    assert results.finished_recving == {"r1"}

    # 同一请求级事件重复到达：不重复上报完成，也不重复计失败块。
    harness.connector.on_request_done(event)
    results_again, errors = harness.worker_report()
    assert results_again.finished_recving == set()
    assert errors == set()


def test_block_errors_match_scheduler_failed_set(hub):
    """失败块集合与 scheduler 产出的 D61 failed_block_ids 映射后一致。"""
    for deadline_ms, advance in ((10000, 0), (500, 500)):
        harness = Harness(hub, deadline_ms=deadline_ms)
        harness.scheduler.tick()
        if deadline_ms == 500:
            harness.clock.advance(advance)
            harness.scheduler.tick()
        else:
            harness.scheduler.on_block_done(harness.keys[0], BLOCK_SPAN)
            harness.scheduler.on_block_failed(harness.keys[1], "short")

        event = harness.dones[0]
        _, errors = harness.worker_report()
        assert errors == harness.vllm_ids(event.failed_block_ids)


def test_non_contiguous_fallback_event_fields(caplog):
    """回退事件（D272）：字段齐全，且不携带未发生的动作。"""
    import logging
    from types import SimpleNamespace

    from kvferry_connector.assembly import plan_non_contiguous_assembly

    segments = [SimpleNamespace(start_block=0, block_count=2, action="retrieve")]
    with caplog.at_level(logging.WARNING):
        plan = plan_non_contiguous_assembly(
            segments,
            (),
            bitmap=b"\xff",
            bitmap_blocks=8,
            bitmap_version=7,
            request_id="r1",
        )
    assert plan.fallback is not None
    text = caplog.text
    for field in (
        "event=non_contiguous_fallback",
        "request_id=r1",
        "reason=assembly_missing_segment",
        "bitmap_version=7",
        "start_block=0",
        "block_count=2",
        "action=recompute",
        "vllm_version=",
        "ext_version=",
        "enabled=true",
        "result=fallback",
    ):
        assert field in text
