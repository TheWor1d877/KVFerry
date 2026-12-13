from __future__ import annotations

from types import SimpleNamespace

import pytest
import torch

from kvferry_vllm_ext.vllm_0_34 import target_state as ts


@pytest.fixture(autouse=True)
def _switch_on(monkeypatch):
    monkeypatch.delenv(ts.ENV_SWITCH, raising=False)


@pytest.fixture(autouse=True)
def _reset_worker_provider():
    ts.set_worker_hit_provider(None)
    yield
    ts.set_worker_hit_provider(None)


def _bitmap(n_blocks: int, resident_blocks) -> bytes:
    words = bytearray((n_blocks + 7) // 8)
    for block in resident_blocks:
        words[block // 8] |= 1 << (block % 8)
    return bytes(words)


def _payload(
    request_id: str = "req",
    n_blocks: int = 8,
    block_size: int = 4,
    resident_blocks=(0, 2, 3, 7),
    version: int = 1,
    segments: bool = False,
    start_block: int = 0,
):
    payload = {
        "request_id": request_id,
        "bitmap": _bitmap(
            n_blocks, [start_block + block for block in resident_blocks]
        ),
        "bitmap_blocks": n_blocks,
        "bitmap_version": version,
        "start_block": start_block,
        "block_size": block_size,
    }
    if segments:
        resident = [
            {"start_block": 0, "block_count": 2, "action": "retrieve", "deadline_ms": 5},
            {"start_block": 7, "block_count": 1, "action": "retrieve", "deadline_ms": 5},
        ]
        missing = [
            {"start_block": 2, "block_count": 5, "action": "recompute", "deadline_ms": 0},
        ]
        payload["resident_segments"] = resident
        payload["missing_segments"] = missing
    return payload


def _hit(**kwargs) -> ts.HitInfo:
    hit = ts.HitInfo.from_payload(_payload(**kwargs))
    assert hit is not None
    return hit


class FakeRequest:
    def __init__(self, token_ids, request_id="req"):
        self.request_id = request_id
        self.all_token_ids = list(token_ids)
        self.num_computed_tokens = 0

    @property
    def num_tokens(self):
        return len(self.all_token_ids)


class DescriptorRequest(FakeRequest):
    """FakeRequest carrying the installed descriptor, like a real Request."""

    num_computed_tokens = ts._ComputedTokens()


class FakeConnector:
    def __init__(self, payload):
        self.payload = payload
        self.calls = []

    def get_non_contiguous_hit(self, request_id):
        self.calls.append(request_id)
        return self.payload


class FakeScheduler:
    def __init__(self, connector):
        self.connector = connector


def test_segment_sum_uses_block_size():
    hit = _hit()
    assert hit.resident_segments == (
        ts.Segment(0, 1, "unspecified", 0),
        ts.Segment(2, 2, "unspecified", 0),
        ts.Segment(7, 1, "unspecified", 0),
    )
    assert ts.sum_segment_tokens(hit.resident_segments, hit.block_size) == 16


def test_supplied_segments_are_consumed_as_is():
    hit = _hit(segments=True)
    assert [segment.start_block for segment in hit.resident_segments] == [0, 7]
    assert hit.missing_segments == (ts.Segment(2, 5, "recompute", 0),)


def test_alternating_bitmap_gives_ceil_half_segments():
    bitmap = _bitmap(10, range(0, 10, 2))
    segments = ts.segments_from_bitmap(bitmap, 10, want=True)
    assert len(segments) == 5
    assert all(segment.block_count == 1 for segment in segments)


def test_allocation_only_requests_missing_blocks():
    hit = _hit()
    plan = ts.plan_block_allocation(hit)
    assert plan.request_block_numbers == (1, 4, 5, 6)
    assert plan.resident_block_numbers == (0, 2, 3, 7)
    assert set(plan.request_block_numbers).isdisjoint(plan.resident_block_numbers)
    assert set(plan.request_block_numbers) | set(plan.resident_block_numbers) == set(
        range(8)
    )


def test_resident_blocks_keep_original_slots():
    hit = _hit()
    base = 100
    plan = ts.plan_block_allocation(hit, slot_of=lambda block: base + block)
    assert plan.resident_block_numbers == (0, 2, 3, 7)
    assert plan.resident_slots == (base, base + 2, base + 3, base + 7)


def test_prefill_input_contains_only_missing_tokens_at_absolute_positions():
    hit = _hit()
    tokens = list(range(0, 32 * 3, 3))
    prefill = ts.build_prefill_input(tokens, hit)
    assert prefill is not None
    expected_positions = tuple(range(4, 8)) + tuple(range(16, 28))
    assert prefill.positions == expected_positions
    assert prefill.token_ids == tuple(tokens[position] for position in expected_positions)
    assert len(prefill.token_ids) == 4 + 12
    assert prefill.seq_len == 16 + len(prefill.token_ids)


def test_prefill_seq_len_tracks_computed_missing_progress():
    hit = _hit(block_size=4)
    request = FakeRequest(list(range(32)))
    ts.attach_hit(request, hit)
    # Frontier read: the scheduler schedules segment [4,8) only.
    assert ts.computed_token_count(request) == 28
    request._kvferry_computed_missing = 2
    # Frontier mid-segment: positions 6 and 7 remain in this segment.
    assert ts.computed_token_count(request) == 30
    prefill = ts.build_prefill_input(
        request.all_token_ids, hit, computed_missing=request._kvferry_computed_missing
    )
    assert prefill is not None
    assert prefill.positions == (6, 7) + tuple(range(16, 28))
    assert prefill.seq_len == 18 + len(prefill.token_ids) == 32


def test_finalize_prefill_returns_to_contiguous_accounting():
    request = FakeRequest(list(range(32)))
    ts.attach_hit(request, _hit())
    assert ts.request_hit(request) is not None
    assert ts.finalize_prefill(request) is True
    assert ts.request_hit(request) is None
    assert request.num_computed_tokens == 32
    assert ts.computed_token_count(request) == 32


def test_switch_off_is_noop(monkeypatch):
    monkeypatch.setenv(ts.ENV_SWITCH, "false")
    request = FakeRequest(list(range(32)))
    connector = FakeConnector(_payload())
    assert ts.attach_hit_from_connector(request, connector) is False
    assert connector.calls == []
    assert ts.request_hit(request) is None
    assert request.num_computed_tokens == 0
    assert ts.computed_token_count(request) == 0


def test_missing_bitmap_is_noop():
    request = FakeRequest(list(range(32)))
    for payload in (None, {}, _payload() | {"bitmap": b""}):
        connector = FakeConnector(payload)
        assert ts.attach_hit_from_connector(request, connector) is False
        assert ts.request_hit(request) is None


def test_connector_without_read_method_is_noop():
    request = FakeRequest(list(range(32)))

    class Bare:
        pass

    assert ts.attach_hit_from_scheduler(request, FakeScheduler(Bare())) is False
    assert ts.attach_hit_from_scheduler(request, FakeScheduler(None)) is False
    assert ts.request_hit(request) is None


def test_attach_through_fake_scheduler_and_connector():
    request = FakeRequest(list(range(32)))
    connector = FakeConnector(_payload(version=7))
    assert ts.attach_hit_from_scheduler(request, FakeScheduler(connector)) is True
    assert connector.calls == ["req"]
    # Frontier read: segment [4,8) is the next step.
    assert ts.computed_token_count(request) == 28


def test_version_mismatch_falls_back_to_recompute():
    request = FakeRequest(list(range(32)))
    connector = FakeConnector(_payload(version=7))
    assert ts.attach_hit_from_connector(request, connector, expected_version=6) is False
    assert ts.request_hit(request) is None


def _fold(kv_state) -> int:
    acc = 0
    for position in sorted(kv_state):
        acc = (acc * 31 + kv_state[position] * 3 + position) % 251
    return (acc * 7 + 11) % 251


def test_start_block_keeps_local_prefix_in_accounting():
    hit = _hit(start_block=2, resident_blocks=(0, 2))
    request = FakeRequest(list(range(40)))
    ts.attach_hit(request, hit)
    # local prefix 2 blocks + resident blocks 0 and 2 relative to start_block.
    # Frontier read: segment [12,16) is the next step of the 40-token request.
    assert ts.computed_token_count(request) == 36
    prefill = ts.build_prefill_input(request.all_token_ids, hit)
    assert prefill is not None
    # Missing tokens start after the local prefix and never touch it.
    assert min(prefill.positions) >= 8
    assert prefill.seq_len == 16 + len(prefill.token_ids)


def test_prefill_input_never_reads_past_request_tokens():
    # start_block 2 + 8 bitmap blocks = 40 tokens, request only has 32.
    hit = _hit(start_block=2, resident_blocks=(0,))
    request = FakeRequest(list(range(32)))
    prefill = ts.build_prefill_input(request.all_token_ids, hit)
    assert prefill is not None
    assert all(position < 32 for position in prefill.positions)
    assert len(prefill.token_ids) == len(prefill.positions)


def test_greedy_output_matches_contiguous_path():
    hit = _hit(n_blocks=8, block_size=4, resident_blocks=(0, 2, 3, 7))
    tokens = [(index * 7 + 5) % 97 for index in range(32)]

    native_kv = {position: token for position, token in enumerate(tokens)}
    native_next = _fold(native_kv)

    prefill = ts.build_prefill_input(tokens, hit)
    assert prefill is not None
    non_contiguous_kv = {}
    resident_blocks = [
        segment.start_block + offset
        for segment in hit.resident_segments
        for offset in range(segment.block_count)
    ]
    for block in resident_blocks:
        for offset in range(hit.block_size):
            position = block * hit.block_size + offset
            non_contiguous_kv[position] = tokens[position]
    for token, position in zip(prefill.token_ids, prefill.positions):
        non_contiguous_kv[position] = token

    assert non_contiguous_kv == native_kv
    assert _fold(non_contiguous_kv) == native_next


def test_install_is_idempotent_and_wires_real_request():
    ts.install()
    assert ts.is_installed() is True

    from vllm.sampling_params import SamplingParams
    from vllm.v1.request import Request

    first_descriptor = Request.__dict__.get("num_computed_tokens")
    ts.install()
    assert Request.__dict__.get("num_computed_tokens") is first_descriptor

    request = Request(
        request_id="real",
        prompt_token_ids=list(range(32)),
        sampling_params=SamplingParams(max_tokens=8),
        pooling_params=None,
    )
    assert request.num_computed_tokens == 0
    request.num_computed_tokens = 5
    assert request.num_computed_tokens == 5

    ts.attach_hit(request, _hit())
    # Frontier read: segment [4,8) is the next scheduled step.
    assert request.num_computed_tokens == 28
    request.num_computed_tokens += 4
    # Segment [4,8) done; the frontier now points at segment [16,28).
    assert request.num_computed_tokens == 20
    assert ts.request_hit(request) is not None
    request.num_computed_tokens += 12
    # All segments done: the read collapses to the true contiguous sum.
    assert request.num_computed_tokens == 32
    assert ts.request_hit(request) is not None
    request.num_computed_tokens += 0
    assert ts.request_hit(request) is None
    assert request.num_computed_tokens == 32


def test_install_patches_scheduler_and_worker_idempotently():
    from vllm.v1.core.kv_cache_manager import KVCacheManager
    from vllm.v1.core.sched.scheduler import Scheduler
    from vllm.v1.worker.gpu import input_batch, model_runner
    from vllm.v1.worker.gpu.model_runner import GPUModelRunner

    ts.install()
    scheduler_hook = Scheduler.__dict__["schedule"]
    prefill_hook = input_batch.prepare_prefill_inputs
    pos_hook = input_batch.prepare_pos_seq_lens
    prepare_inputs_hook = GPUModelRunner.__dict__["prepare_inputs"]
    allocate_hook = KVCacheManager.__dict__["allocate_slots"]

    ts.install()

    assert Scheduler.__dict__["schedule"] is scheduler_hook
    assert input_batch.prepare_prefill_inputs is prefill_hook
    assert input_batch.prepare_pos_seq_lens is pos_hook
    # GPUModelRunner 以 from ... import 持有同名引用，model_runner 模块属性
    # 也必须换成同一个 wrapper，否则 prepare_inputs 内部仍走原生函数。
    assert model_runner.prepare_prefill_inputs is prefill_hook
    assert model_runner.prepare_pos_seq_lens is pos_hook
    assert GPUModelRunner.__dict__["prepare_inputs"] is prepare_inputs_hook
    # allocate_slots 接管块表补齐（准入时按请求全长对齐），必须被包装一次。
    assert KVCacheManager.__dict__["allocate_slots"] is allocate_hook
    assert getattr(scheduler_hook, "_kvferry_patched", False) is True
    assert getattr(prefill_hook, "_kvferry_patched", False) is True
    assert getattr(pos_hook, "_kvferry_patched", False) is True
    assert getattr(prepare_inputs_hook, "_kvferry_patched", False) is True
    assert getattr(allocate_hook, "_kvferry_patched", False) is True
    assert "KVCacheManager.allocate_slots" in " ".join(ts.WIRED)


def test_allocate_slots_allocates_external_and_missing_in_one_call():
    from vllm.v1.core.kv_cache_manager import KVCacheManager
    from vllm.v1.request import RequestStatus

    class Coordinator:
        def __init__(self):
            self.calls = []

        def remove_skipped_blocks(self, *args, **kwargs):
            pass

        def get_num_blocks_to_allocate(self, **kwargs):
            return 2

        def allocate_new_computed_blocks(self, **kwargs):
            self.calls.append(("new_computed", kwargs))

        def allocate_new_blocks(self, *args):
            self.calls.append(("new_blocks", args))

        def cache_blocks(self, *args):
            self.calls.append(("cache", args))

    class Pool:
        def get_num_free_blocks(self):
            return 1000

    class Manager:
        retained_hit_group_ids = ()
        max_model_len = 4096
        watermark_blocks = 0

        def __init__(self):
            self.coordinator = Coordinator()
            self.empty_kv_cache_blocks = SimpleNamespace(blocks=())
            self.block_pool = Pool()

        def create_kv_cache_blocks(self, blocks):
            return SimpleNamespace(blocks=blocks)

    manager = Manager()
    request = SimpleNamespace(
        request_id="alloc",
        num_computed_tokens=0,
        num_tokens=8,
        num_prompt_tokens=8,
        status=RequestStatus.WAITING,
        num_in_flight_tokens=0,
    )

    # 3 resident (external) blocks tokens + 5 missing tokens = 8 total.
    # 无洞命中（request 不带 _kvferry_hit）时包装器原样透传，原生一次调用同时
    # 分配外部命中块与缺失块。
    KVCacheManager.allocate_slots(
        manager,
        request,
        num_new_tokens=5,
        num_external_computed_tokens=3,
        has_scheduled_reqs=False,
    )

    by_name = {name: payload for name, payload in manager.coordinator.calls}
    assert by_name["new_computed"]["num_external_computed_tokens"] == 3
    # One allocate_new_blocks call covers both ranges: external 3 + new 5.
    assert by_name["new_blocks"] == ("alloc", 8, 8, 0)
    assert by_name["cache"][1] == 8


class FakeSchedulerWithConnector:
    def __init__(self, connector):
        self.connector = connector
        self.running = []


def test_schedule_wrapper_attaches_segment_sum(monkeypatch):
    request = FakeRequest(list(range(32)))
    request.num_computed_tokens = 16
    connector = FakeConnector(_payload())
    scheduler = FakeSchedulerWithConnector(connector)
    scheduler.running = [request]

    monkeypatch.setattr(ts, "_original_schedule", lambda scheduler, *a, **k: "native")

    assert ts._schedule_wrapper(scheduler) == "native"
    assert connector.calls == ["req"]
    assert ts.request_hit(request) is not None
    # Frontier read: the next native step schedules segment [4,8) only.
    assert ts.computed_token_count(request) == 28


def test_attach_hit_after_native_reconciles_chunk_progress():
    request = FakeRequest(list(range(32)))
    request.num_computed_tokens = 20

    ts.attach_hit_after_native(request, _hit())

    assert ts.request_hit(request) is not None
    assert ts.computed_token_count(request) == 20
    assert request._kvferry_computed_missing == 4


def test_schedule_wrapper_converges_after_prefill(monkeypatch):
    request = DescriptorRequest(list(range(32)))
    request.num_computed_tokens = 16
    connector = FakeConnector(_payload())
    scheduler = FakeSchedulerWithConnector(connector)
    scheduler.running = [request]
    monkeypatch.setattr(ts, "_original_schedule", lambda scheduler, *a, **k: None)

    ts._schedule_wrapper(scheduler)
    assert ts.request_hit(request) is not None
    assert request.num_computed_tokens == 28

    # A native step advances one segment: [4,8).
    request.num_computed_tokens = 32
    assert request.num_computed_tokens == 20
    assert ts.request_hit(request) is not None

    # The next native step advances segment [16,28); the read then collapses
    # to the true contiguous sum of the whole prefix.
    request.num_computed_tokens = 32
    assert request.num_computed_tokens == 32

    ts._schedule_wrapper(scheduler)
    assert ts.request_hit(request) is None
    assert request.num_computed_tokens == 32
    assert ts.computed_token_count(request) == 32

    # Decode steps must not re-read the binding and re-attach segments.
    ts._schedule_wrapper(scheduler)
    assert connector.calls == ["req"]
    assert ts.request_hit(request) is None


def test_frontier_advances_one_segment_per_step():
    # e2e shape: 200 tokens, 3 blocks of 64, middle block missing.
    hit = _hit(n_blocks=3, block_size=64, resident_blocks=(0, 2))
    request = DescriptorRequest(list(range(200)))
    ts.attach_hit(request, hit)
    # Step 1: seq_len 128 = segment end; the scheduler asks for 200-136 = 64.
    assert request.num_computed_tokens == 136
    assert request.num_tokens - request.num_computed_tokens == 64
    request.num_computed_tokens = 200
    assert request._kvferry_computed_missing == 64
    assert request._kvferry_step_positions == tuple(range(64, 128))
    # Converged: the contiguous tail [192,200) runs natively.
    assert request.num_computed_tokens == 192
    request.num_computed_tokens = 200
    # The write that closes the request covers the tail in this step, so the
    # step's start value is published to the worker instead of its own count.
    assert request._kvferry_tail_step is True
    assert request._kvferry_step_value == 192
    assert ts.request_hit(request) is None
    assert request.num_computed_tokens == 200


def test_equal_length_segments_advance_in_order():
    # Two one-block missing segments give the same (frontier, query_len)
    # shape; the recorded step positions must still follow segment order.
    hit = ts.HitInfo(
        request_id="req",
        bitmap=_bitmap(5, (0, 2, 4)),
        bitmap_blocks=5,
        bitmap_version=1,
        start_block=0,
        block_size=4,
        resident_segments=(ts.Segment(0, 1), ts.Segment(2, 1), ts.Segment(4, 1)),
        missing_segments=(ts.Segment(1, 1), ts.Segment(3, 1)),
    )
    request = DescriptorRequest(list(range(20)))
    ts.attach_hit(request, hit)
    assert request.num_computed_tokens == 16
    request.num_computed_tokens = 20
    assert request._kvferry_computed_missing == 4
    assert request._kvferry_step_positions == (4, 5, 6, 7)
    assert request.num_computed_tokens == 16
    request.num_computed_tokens = 20
    assert request._kvferry_computed_missing == 8
    assert request._kvferry_step_positions == (12, 13, 14, 15)
    assert request.num_computed_tokens == 20


def test_single_trailing_missing_matches_contiguous_accounting():
    # A missing segment with no resident blocks after it stays one native
    # contiguous step: the frontier equals the true-value accounting.
    hit = _hit(n_blocks=3, block_size=4, resident_blocks=(0, 1))
    request = DescriptorRequest(list(range(12)))
    ts.attach_hit(request, hit)
    assert request.num_computed_tokens == 8
    assert ts.computed_token_count(request) == 8
    request.num_computed_tokens = 12
    assert request.num_computed_tokens == 12
    request.num_computed_tokens += 0
    assert ts.request_hit(request) is None


def test_descriptor_rewind_below_resident_drops_hit():
    hit = _hit()
    request = DescriptorRequest(list(range(32)))
    request.num_computed_tokens = 16
    ts.attach_hit_after_native(request, hit)
    assert ts.request_hit(request) is not None
    # Preemption (or a failed load) rewrites the accounting below the
    # resident prefix: the segment state is dropped, the value stays plain.
    request.num_computed_tokens = 0
    assert ts.request_hit(request) is None
    assert request.num_computed_tokens == 0
    assert ts.computed_token_count(request) == 0


def test_schedule_wrapper_labels_segment_positions(monkeypatch):
    request = DescriptorRequest(list(range(32)))
    request.num_computed_tokens = 16
    connector = FakeConnector(_payload())
    scheduler = FakeSchedulerWithConnector(connector)
    scheduler.running = [request]
    scheduler.requests = {"req": request}
    meta = SimpleNamespace(loads=())
    output = SimpleNamespace(
        num_scheduled_tokens={"req": 4}, kv_connector_metadata=meta
    )

    def native_schedule(scheduler, *args, **kwargs):
        computed = request.num_computed_tokens
        assert computed == 28
        request.num_computed_tokens = computed + 4
        return output

    monkeypatch.setattr(ts, "_original_schedule", native_schedule)

    assert ts._schedule_wrapper(scheduler) is output
    assert meta.kvferry_prefill_positions == {"req": (4, 5, 6, 7)}


def test_schedule_wrapper_switch_off_and_missing_bitmap_are_noop(monkeypatch):
    monkeypatch.setattr(ts, "_original_schedule", lambda scheduler, *a, **k: None)
    request = FakeRequest(list(range(32)))
    request.num_computed_tokens = 16
    connector = FakeConnector(_payload())
    scheduler = FakeSchedulerWithConnector(connector)
    scheduler.running = [request]

    monkeypatch.setenv(ts.ENV_SWITCH, "false")
    ts._schedule_wrapper(scheduler)
    assert connector.calls == []
    assert ts.request_hit(request) is None

    monkeypatch.delenv(ts.ENV_SWITCH)
    scheduler.connector = FakeConnector(None)
    ts._schedule_wrapper(scheduler)
    assert ts.request_hit(request) is None


class FakeSyncConnector:
    """Scheduler-side connector fake with the hit query and the segment reader."""

    def __init__(self, payload, external_tokens, load_async=False):
        self.payload = payload
        self.external_tokens = external_tokens
        self.load_async = load_async
        self.queries = []

    def get_non_contiguous_hit(self, request_id):
        return self.payload

    def get_num_new_matched_tokens(self, request, num_computed_tokens):
        self.queries.append((request.request_id, num_computed_tokens))
        return (self.external_tokens, self.load_async)


def test_sync_first_step_hook_steers_to_first_segment():
    connector = FakeSyncConnector(_payload(), 16)
    ts._install_connector_hook(connector)
    request = DescriptorRequest(list(range(32)))

    result = connector.get_num_new_matched_tokens(request, 0)

    # Frontier read for the first segment [4,8): 4 + (32 - 8) = 28.
    assert result == (28, False)
    assert ts.request_hit(request) is not None
    assert request._kvferry_admission_hold is True
    # The hold keeps the native admission gate and the allocation base at zero.
    assert request.num_computed_tokens == 0

    # The scheduler's admission write lands the frontier and releases the hold.
    request.num_computed_tokens = 28
    assert request._kvferry_admission_hold is False
    assert request.num_computed_tokens == 28
    assert request._kvferry_step_positions == ()

    # _update_after_schedule advances the scheduled segment [4,8) only.
    request.num_computed_tokens += 4
    assert request._kvferry_computed_missing == 4
    assert request._kvferry_step_positions == (4, 5, 6, 7)
    assert request.num_computed_tokens == 20  # frontier for segment [16,28)


def test_schedule_wrapper_labels_sync_first_step(monkeypatch):
    connector = FakeSyncConnector(_payload(), 16)
    scheduler = FakeSchedulerWithConnector(connector)
    request = DescriptorRequest(list(range(32)))
    scheduler.requests = {"req": request}
    meta = SimpleNamespace(loads=())
    output = SimpleNamespace(num_scheduled_tokens={}, kv_connector_metadata=meta)

    def native_schedule(scheduler, *args, **kwargs):
        # The waiting branch admits on the native zero read, before the query.
        assert request.num_computed_tokens == 0
        external, load_async = scheduler.connector.get_num_new_matched_tokens(
            request, 0
        )
        assert load_async is False
        # The native step derives its token count from the frontier: the first
        # missing segment [4,8) and nothing else.
        num_new = request.num_tokens - external
        assert num_new == 4
        request.num_computed_tokens = external  # admission write
        request.num_computed_tokens += num_new  # _update_after_schedule
        output.num_scheduled_tokens["req"] = num_new
        return output

    monkeypatch.setattr(ts, "_original_schedule", native_schedule)

    assert ts._schedule_wrapper(scheduler) is output
    assert meta.kvferry_prefill_positions == {"req": (4, 5, 6, 7)}


def test_schedule_wrapper_installs_connector_hook(monkeypatch):
    connector = FakeSyncConnector(_payload(), 16)
    scheduler = FakeSchedulerWithConnector(connector)
    calls = []

    def native_schedule(scheduler, *args, **kwargs):
        calls.append(getattr(scheduler.connector, "_kvferry_sync_hooked", False))
        return None

    monkeypatch.setattr(ts, "_original_schedule", native_schedule)
    ts._schedule_wrapper(scheduler)
    ts._schedule_wrapper(scheduler)

    assert calls == [True, True]
    method = connector.get_num_new_matched_tokens
    ts._install_connector_hook(connector)
    assert connector.get_num_new_matched_tokens is method  # wrapped once


def test_sync_first_step_hook_async_result_untouched():
    connector = FakeSyncConnector(_payload(), 16, load_async=True)
    ts._install_connector_hook(connector)
    request = DescriptorRequest(list(range(32)))
    assert connector.get_num_new_matched_tokens(request, 0) == (16, True)
    assert ts.request_hit(request) is None


def test_sync_first_step_hook_trailing_only_and_contiguous_stay_native():
    # Single trailing missing segment: the frontier equals the resident sum.
    connector = FakeSyncConnector(
        _payload(n_blocks=3, block_size=4, resident_blocks=(0, 1)), 8
    )
    ts._install_connector_hook(connector)
    request = DescriptorRequest(list(range(12)))
    assert connector.get_num_new_matched_tokens(request, 0) == (8, False)
    assert ts.request_hit(request) is None

    # Contiguous hit: no missing segments, nothing to steer.
    connector = FakeSyncConnector(
        _payload(n_blocks=8, resident_blocks=tuple(range(8))), 32
    )
    ts._install_connector_hook(connector)
    request = DescriptorRequest(list(range(32)))
    assert connector.get_num_new_matched_tokens(request, 0) == (32, False)
    assert ts.request_hit(request) is None


def test_sync_first_step_hook_replay_after_failed_admission():
    connector = FakeSyncConnector(_payload(), 16)
    ts._install_connector_hook(connector)
    request = DescriptorRequest(list(range(32)))
    assert connector.get_num_new_matched_tokens(request, 0) == (28, False)
    # The native step did not admit the request (no admission write): the
    # connector replay returns its resident sum unchanged and the steering
    # does not run a second time.
    assert connector.get_num_new_matched_tokens(request, 0) == (16, False)
    assert request._kvferry_admission_hold is True
    # The true-value admission write releases the hold; the frontier read for
    # the segment phase resumes from the first missing segment.
    request.num_computed_tokens = 16
    assert request._kvferry_admission_hold is False
    assert request.num_computed_tokens == 28


def _make_worker_state(all_token_ids_row):
    all_token_ids = torch.zeros((4, len(all_token_ids_row)), dtype=torch.int32)
    all_token_ids[2] = torch.as_tensor(all_token_ids_row, dtype=torch.int32)
    return all_token_ids


def _fake_native_prefill():
    def native(
        input_ids,
        next_prefill_tokens,
        idx_mapping,
        query_start_loc,
        all_token_ids,
        prefill_len,
        num_computed_tokens,
    ):
        batch_index = 0
        req_state = int(idx_mapping[batch_index])
        start = int(query_start_loc[batch_index])
        end = int(query_start_loc[batch_index + 1])
        offset = int(num_computed_tokens[req_state])
        input_ids[start:end] = all_token_ids[req_state, offset : offset + (end - start)]

    return native


def _fake_native_pos():
    def native(idx_mapping, query_start_loc, num_computed_tokens, pos, seq_lens):
        for batch_index in range(len(idx_mapping)):
            req_state = int(idx_mapping[batch_index])
            start = int(query_start_loc[batch_index])
            end = int(query_start_loc[batch_index + 1])
            computed = int(num_computed_tokens[req_state])
            query_len = end - start
            seq_lens[batch_index] = computed + query_len
            pos[start:end] = torch.arange(
                computed, computed + query_len, dtype=pos.dtype
            )

    return native


def _call_worker_prefill(
    computed,
    query_len,
    provider,
    total=32,
):
    from vllm.v1.worker.gpu import input_batch

    ts.install()
    ts.set_worker_hit_provider(provider)
    idx_mapping = torch.tensor([2], dtype=torch.int64)
    query_start_loc = torch.tensor([0, query_len], dtype=torch.int32)
    prefill_len = torch.tensor([0, 0, total, 0], dtype=torch.int32)
    num_computed = torch.tensor([0, 0, computed, 0], dtype=torch.int32)
    input_ids = torch.full((total,), -1, dtype=torch.int32)
    next_prefill = torch.zeros((1, 4), dtype=torch.int32)
    pos = torch.full((total,), -1, dtype=torch.int64)
    seq_lens = torch.zeros(4, dtype=torch.int32)
    return (
        input_batch,
        idx_mapping,
        query_start_loc,
        prefill_len,
        num_computed,
        input_ids,
        next_prefill,
        pos,
        seq_lens,
    )


def test_worker_prefill_rewrite_uses_missing_tokens_at_absolute_positions(monkeypatch):
    hit = _hit()
    tokens = [1000 + position for position in range(32)]
    all_token_ids = _make_worker_state(tokens)
    (
        input_batch,
        idx_mapping,
        query_start_loc,
        prefill_len,
        num_computed,
        input_ids,
        next_prefill,
        pos,
        seq_lens,
    ) = _call_worker_prefill(
        computed=16,
        query_len=16,
        provider=lambda view: {0: hit},
    )
    monkeypatch.setattr(ts, "_original_prepare_prefill_inputs", _fake_native_prefill())
    monkeypatch.setattr(ts, "_original_prepare_pos_seq_lens", _fake_native_pos())

    input_batch.prepare_prefill_inputs(
        input_ids,
        next_prefill,
        idx_mapping,
        query_start_loc,
        all_token_ids,
        prefill_len,
        num_computed,
    )
    input_batch.prepare_pos_seq_lens(
        idx_mapping, query_start_loc, num_computed, pos, seq_lens
    )

    expected = tuple(range(4, 8)) + tuple(range(16, 28))
    assert tuple(int(value) for value in input_ids[:16]) == tuple(
        tokens[position] for position in expected
    )
    assert tuple(int(value) for value in pos[:16]) == expected
    assert int(seq_lens[0]) == 32


def test_worker_prefill_rewrite_tracks_chunk_progress(monkeypatch):
    hit = _hit()
    tokens = [1000 + position for position in range(32)]
    all_token_ids = _make_worker_state(tokens)
    (
        input_batch,
        idx_mapping,
        query_start_loc,
        prefill_len,
        num_computed,
        input_ids,
        next_prefill,
        pos,
        seq_lens,
    ) = _call_worker_prefill(
        computed=20,
        query_len=12,
        provider=lambda view: {0: hit},
    )
    monkeypatch.setattr(ts, "_original_prepare_prefill_inputs", _fake_native_prefill())
    monkeypatch.setattr(ts, "_original_prepare_pos_seq_lens", _fake_native_pos())

    input_batch.prepare_prefill_inputs(
        input_ids,
        next_prefill,
        idx_mapping,
        query_start_loc,
        all_token_ids,
        prefill_len,
        num_computed,
    )
    input_batch.prepare_pos_seq_lens(
        idx_mapping, query_start_loc, num_computed, pos, seq_lens
    )

    expected = tuple(range(16, 28))
    assert tuple(int(value) for value in pos[:12]) == expected
    assert tuple(int(value) for value in input_ids[:12]) == tuple(
        tokens[position] for position in expected
    )


def test_worker_prefill_rewrite_crosses_missing_tail_boundary(monkeypatch):
    hit = ts.HitInfo(
        request_id="req",
        bitmap=_bitmap(7, (0, 2, 3, 6)),
        bitmap_blocks=7,
        bitmap_version=1,
        start_block=0,
        block_size=4,
        resident_segments=(
            ts.Segment(0, 1),
            ts.Segment(2, 2),
            ts.Segment(6, 1),
        ),
        missing_segments=(
            ts.Segment(1, 1),
            ts.Segment(4, 2),
        ),
    )
    total = 30
    tokens = [1000 + position for position in range(total)]
    all_token_ids = _make_worker_state(tokens)
    (
        input_batch,
        idx_mapping,
        query_start_loc,
        prefill_len,
        num_computed,
        input_ids,
        next_prefill,
        pos,
        seq_lens,
    ) = _call_worker_prefill(
        computed=20,
        query_len=10,
        provider=lambda view: {0: hit},
        total=total,
    )
    monkeypatch.setattr(ts, "_original_prepare_prefill_inputs", _fake_native_prefill())
    monkeypatch.setattr(ts, "_original_prepare_pos_seq_lens", _fake_native_pos())

    input_batch.prepare_prefill_inputs(
        input_ids,
        next_prefill,
        idx_mapping,
        query_start_loc,
        all_token_ids,
        prefill_len,
        num_computed,
    )
    input_batch.prepare_pos_seq_lens(
        idx_mapping, query_start_loc, num_computed, pos, seq_lens
    )

    # 8 missing tokens (16..23) then the native contiguous tail (28, 29).
    assert tuple(int(value) for value in pos[:10]) == tuple(range(16, 24)) + (28, 29)
    assert tuple(int(value) for value in input_ids[:10]) == tuple(
        tokens[position] for position in tuple(range(16, 24)) + (28, 29)
    )
    assert int(seq_lens[0]) == total


def test_worker_prefill_rewrite_prefers_scheduler_labels(monkeypatch):
    hit = _hit()
    tokens = [1000 + position for position in range(32)]
    all_token_ids = _make_worker_state(tokens)
    (
        input_batch,
        idx_mapping,
        query_start_loc,
        prefill_len,
        num_computed,
        input_ids,
        next_prefill,
        pos,
        seq_lens,
    ) = _call_worker_prefill(
        # Frontier value for the first segment step [4,8).
        computed=28,
        query_len=4,
        provider=lambda view: {0: hit},
    )
    meta = SimpleNamespace(
        loads=(), kvferry_prefill_positions={"req": (4, 5, 6, 7)}
    )
    ts._set_current_batch(SimpleNamespace(kv_connector_metadata=meta), ("req",))
    monkeypatch.setattr(ts, "_original_prepare_prefill_inputs", _fake_native_prefill())
    monkeypatch.setattr(ts, "_original_prepare_pos_seq_lens", _fake_native_pos())
    try:
        input_batch.prepare_prefill_inputs(
            input_ids,
            next_prefill,
            idx_mapping,
            query_start_loc,
            all_token_ids,
            prefill_len,
            num_computed,
        )
        input_batch.prepare_pos_seq_lens(
            idx_mapping, query_start_loc, num_computed, pos, seq_lens
        )
    finally:
        ts._clear_current_batch()

    assert tuple(int(value) for value in pos[:4]) == (4, 5, 6, 7)
    assert tuple(int(value) for value in input_ids[:4]) == tuple(
        tokens[position] for position in (4, 5, 6, 7)
    )
    # Sequence length ends at the segment end, not at the frontier total.
    assert int(seq_lens[0]) == 8


def test_worker_prefill_labels_win_over_ambiguous_derivation(monkeypatch):
    # Two equal-length segments share the (computed=16, query_len=4) shape;
    # the label selects the second segment's absolute positions.
    hit = ts.HitInfo(
        request_id="req",
        bitmap=_bitmap(5, (0, 2, 4)),
        bitmap_blocks=5,
        bitmap_version=1,
        start_block=0,
        block_size=4,
        resident_segments=(ts.Segment(0, 1), ts.Segment(2, 1), ts.Segment(4, 1)),
        missing_segments=(ts.Segment(1, 1), ts.Segment(3, 1)),
    )
    total = 20
    tokens = [1000 + position for position in range(total)]
    all_token_ids = _make_worker_state(tokens)
    (
        input_batch,
        idx_mapping,
        query_start_loc,
        prefill_len,
        num_computed,
        input_ids,
        next_prefill,
        pos,
        seq_lens,
    ) = _call_worker_prefill(
        computed=16,
        query_len=4,
        provider=lambda view: {0: hit},
        total=total,
    )
    meta = SimpleNamespace(
        loads=(), kvferry_prefill_positions={"req": (12, 13, 14, 15)}
    )
    ts._set_current_batch(SimpleNamespace(kv_connector_metadata=meta), ("req",))
    monkeypatch.setattr(ts, "_original_prepare_prefill_inputs", _fake_native_prefill())
    monkeypatch.setattr(ts, "_original_prepare_pos_seq_lens", _fake_native_pos())
    try:
        input_batch.prepare_prefill_inputs(
            input_ids,
            next_prefill,
            idx_mapping,
            query_start_loc,
            all_token_ids,
            prefill_len,
            num_computed,
        )
        input_batch.prepare_pos_seq_lens(
            idx_mapping, query_start_loc, num_computed, pos, seq_lens
        )
    finally:
        ts._clear_current_batch()

    assert tuple(int(value) for value in pos[:4]) == (12, 13, 14, 15)
    assert tuple(int(value) for value in input_ids[:4]) == tuple(
        tokens[position] for position in (12, 13, 14, 15)
    )
    assert int(seq_lens[0]) == 16


def test_worker_prefill_switch_off_is_noop(monkeypatch):
    hit = _hit()
    tokens = [1000 + position for position in range(32)]
    all_token_ids = _make_worker_state(tokens)
    (
        input_batch,
        idx_mapping,
        query_start_loc,
        prefill_len,
        num_computed,
        input_ids,
        next_prefill,
        pos,
        seq_lens,
    ) = _call_worker_prefill(
        computed=16,
        query_len=16,
        provider=lambda view: {0: hit},
    )
    monkeypatch.setenv(ts.ENV_SWITCH, "false")
    monkeypatch.setattr(ts, "_original_prepare_prefill_inputs", _fake_native_prefill())
    monkeypatch.setattr(ts, "_original_prepare_pos_seq_lens", _fake_native_pos())

    input_batch.prepare_prefill_inputs(
        input_ids,
        next_prefill,
        idx_mapping,
        query_start_loc,
        all_token_ids,
        prefill_len,
        num_computed,
    )
    input_batch.prepare_pos_seq_lens(
        idx_mapping, query_start_loc, num_computed, pos, seq_lens
    )

    # Native contiguous positions 16..31 survive untouched.
    assert tuple(int(value) for value in pos[:16]) == tuple(range(16, 32))
    assert tuple(int(value) for value in input_ids[:16]) == tuple(tokens[16:32])


def _plan(
    request_id: str = "req",
    n_blocks: int = 8,
    block_size: int = 4,
    resident_blocks=(0, 2, 3, 7),
    version: int = 1,
    start_block: int = 0,
):
    from types import SimpleNamespace

    return SimpleNamespace(
        request_id=request_id,
        bitmap=_bitmap(
            n_blocks, [start_block + block for block in resident_blocks]
        ),
        bitmap_blocks=n_blocks,
        bitmap_version=version,
        block_seq_start=start_block,
        block_size=block_size,
    )


def test_hits_from_loads_maps_batch_order_and_skips_all_resident():
    plan = _plan(request_id="req")
    resident_only = _plan(
        request_id="full", resident_blocks=tuple(range(8))
    )
    hits = ts.hits_from_loads((plan, resident_only), ("other", "req", "full"))
    assert set(hits) == {1}
    assert hits[1].request_id == "req"
    assert hits[1].missing_segments


def test_hits_from_loads_ignores_plan_without_bitmap():
    from types import SimpleNamespace

    plan = SimpleNamespace(
        request_id="req",
        bitmap=b"",
        bitmap_blocks=0,
        bitmap_version=0,
        block_seq_start=0,
        block_size=4,
    )
    assert ts.hits_from_loads((plan,), ("req",)) == {}


def test_worker_resolves_hits_from_connector_metadata_without_provider():
    from types import SimpleNamespace

    meta = SimpleNamespace(loads=(_plan(request_id="req"),))
    scheduler_output = SimpleNamespace(kv_connector_metadata=meta)
    ts._set_current_batch(scheduler_output, ("other", "req"))
    try:
        view = ts.WorkerBatchView(
            idx_mapping=torch.tensor([0, 1], dtype=torch.int64),
            query_start_loc=torch.tensor([0, 0], dtype=torch.int32),
            all_token_ids=None,
            num_computed_tokens=torch.tensor([0, 0], dtype=torch.int32),
        )
        hits = ts._resolve_worker_hits(view)
    finally:
        ts._clear_current_batch()
    assert set(hits) == {1}
    assert hits[1].request_id == "req"


def test_worker_without_metadata_or_provider_is_noop():
    from types import SimpleNamespace

    view = ts.WorkerBatchView(
        idx_mapping=torch.tensor([0], dtype=torch.int64),
        query_start_loc=torch.tensor([0, 0], dtype=torch.int32),
        all_token_ids=None,
        num_computed_tokens=torch.tensor([0], dtype=torch.int32),
    )
    assert ts._resolve_worker_hits(view) == {}
    ts._set_current_batch(SimpleNamespace(kv_connector_metadata=None), ("req",))
    try:
        assert ts._resolve_worker_hits(view) == {}
    finally:
        ts._clear_current_batch()


# --- 块表按请求全长对齐 ---------------------------------------------------


class FakeKvBlock:
    def __init__(self, block_id):
        self.block_id = block_id
        self.block_hash = None
        self.ref_cnt = 1


class FakeBlockPool:
    def __init__(self, free_blocks=64):
        self.free_blocks = free_blocks
        self.next_id = 1000
        self.allocated = []

    def get_num_free_blocks(self):
        return self.free_blocks

    def get_new_blocks(self, num_blocks):
        if num_blocks > self.free_blocks:
            raise ValueError("no free blocks")
        blocks = []
        for _ in range(num_blocks):
            blocks.append(FakeKvBlock(self.next_id))
            self.allocated.append(self.next_id)
            self.next_id += 1
        self.free_blocks -= num_blocks
        return blocks


class FakeSingleTypeManager:
    _record_new_block_ids = True

    def __init__(self, block_size=4):
        self.block_size = block_size
        self.req_to_blocks = {}
        self.num_cached_block = {}
        self.new_block_ids = []


class FakeCoordinator:
    def __init__(self, single):
        self.single_type_managers = [single]
        self.cache_calls = []

    def cache_blocks(self, request, num_tokens):
        self.cache_calls.append((request.request_id, int(num_tokens)))


class FakeKVCacheManager:
    retained_hit_group_ids = ()
    num_kv_cache_groups = 1

    def __init__(self, block_size=4, max_model_len=4096, free_blocks=64):
        self.max_model_len = max_model_len
        self.single = FakeSingleTypeManager(block_size)
        self.coordinator = FakeCoordinator(self.single)
        self.block_pool = FakeBlockPool(free_blocks)
        self.kv_cache_config = SimpleNamespace(
            kv_cache_groups=(SimpleNamespace(kv_cache_spec=SimpleNamespace()),)
        )
        self.native_calls = []
        self.native_cached_seen = []

    def create_kv_cache_blocks(self, blocks):
        return SimpleNamespace(blocks=blocks)

    def cache_blocks(self, request, num_computed_tokens):
        self.coordinator.cache_blocks(request, num_computed_tokens)


def _fake_native_allocate(manager, request, num_new_tokens, **kwargs):
    """原生 allocate_slots：按 ext + new 的 token 数从块池连续追加新块。"""

    single = manager.coordinator.single_type_managers[0]
    manager.native_calls.append((request.request_id, num_new_tokens, dict(kwargs)))
    manager.native_cached_seen.append(single.num_cached_block.get(request.request_id))
    blocks = single.req_to_blocks.setdefault(request.request_id, [])
    external = int(kwargs.get("num_external_computed_tokens", 0) or 0)
    total = (
        int(getattr(request, "num_computed_tokens", 0) or 0)
        + external
        + int(num_new_tokens)
    )
    need = -(-total // single.block_size) - len(blocks)
    new = manager.block_pool.get_new_blocks(need) if need > 0 else []
    blocks.extend(new)
    if single._record_new_block_ids:
        single.new_block_ids.extend(block.block_id for block in new)
    return manager.create_kv_cache_blocks((new,))


def _attach(tokens, hit, request_id="req"):
    request = FakeRequest(tokens, request_id=request_id)
    ts.attach_hit(request, hit)
    return request


def _table_ids(manager, request_id="req"):
    single = manager.coordinator.single_type_managers[0]
    return [int(block.block_id) for block in single.req_to_blocks.get(request_id, [])]


def _absolute_kv(table, hit, tokens):
    """模拟 worker：驻留块按 group[绝对块号] 装入，重算写入 position//block 槽。"""

    block_size = hit.block_size

    def slot(position):
        index = position // block_size
        assert 0 <= index < len(table), f"position {position} 落到表外槽位 {index}"
        return index

    data = {}
    for segment in hit.resident_segments:
        for block in range(
            segment.start_block, segment.start_block + segment.block_count
        ):
            slot(block * block_size)
            data[block] = list(tokens[block * block_size : (block + 1) * block_size])
    for position in ts.missing_positions(hit, len(tokens)):
        data.setdefault(slot(position), [None] * block_size)[position % block_size] = (
            tokens[position]
        )
    for position in range(hit.bitmap_blocks * block_size, len(tokens)):
        data.setdefault(slot(position), [None] * block_size)[position % block_size] = (
            tokens[position]
        )
    return data


def test_table_pads_head_hole_101(monkeypatch):
    manager = FakeKVCacheManager(block_size=4)
    hit = _hit(n_blocks=3, block_size=4, resident_blocks=(0, 2))
    tokens = list(range(12))
    request = _attach(tokens, hit)
    monkeypatch.setattr(ts, "_original_allocate_slots", _fake_native_allocate)

    result = ts._allocate_slots_wrapper(
        manager, request, num_new_tokens=4, num_external_computed_tokens=8
    )

    table = _table_ids(manager)
    assert len(table) == 3
    assert len(set(table)) == 3
    # 首次下发整表：增量覆盖全部槽位。
    assert [int(block.block_id) for block in result.blocks[0]] == table
    kv = _absolute_kv(table, hit, tokens)
    assert kv[0] == [0, 1, 2, 3]
    assert kv[1] == [4, 5, 6, 7]
    assert kv[2] == [8, 9, 10, 11]
    assert request._kvferry_full_table is True


def test_table_pads_middle_holes_1101(monkeypatch):
    manager = FakeKVCacheManager(block_size=4)
    hit = _hit(n_blocks=4, block_size=4, resident_blocks=(0, 1, 3))
    tokens = list(range(16))
    request = _attach(tokens, hit)
    monkeypatch.setattr(ts, "_original_allocate_slots", _fake_native_allocate)

    ts._allocate_slots_wrapper(
        manager, request, num_new_tokens=4, num_external_computed_tokens=12
    )

    table = _table_ids(manager)
    assert len(table) == 4
    kv = _absolute_kv(table, hit, tokens)
    for block in range(4):
        assert kv[block] == tokens[block * 4 : (block + 1) * 4]


def test_table_tail_hole_keeps_prefix_cache_before_hole(monkeypatch):
    manager = FakeKVCacheManager(block_size=4)
    hit = _hit(n_blocks=3, block_size=4, resident_blocks=(0, 1))
    tokens = list(range(12))
    request = _attach(tokens, hit)
    monkeypatch.setattr(ts, "_original_allocate_slots", _fake_native_allocate)

    ts._allocate_slots_wrapper(
        manager, request, num_new_tokens=4, num_external_computed_tokens=8
    )

    single = manager.single
    # 原生本轮看到的已缓存块数是全长，cache_blocks 因而不写任何洞位或空块。
    assert manager.native_cached_seen == [3]
    assert manager.coordinator.cache_calls == []
    # 收尾后记账恢复到首个洞之前的连续前缀块数。
    assert single.num_cached_block["req"] == 2
    assert request._kvferry_cached_prefix_blocks == 2

    assert ts.finalize_prefill(request) is True
    assert manager.coordinator.cache_calls == [("req", 12)]
    assert request._kvferry_cached_prefix_blocks is None
    assert request._kvferry_full_table is False


def test_table_single_block_without_hole_stays_native(monkeypatch):
    manager = FakeKVCacheManager(block_size=4)
    hit = _hit(n_blocks=1, block_size=4, resident_blocks=(0,))
    request = _attach(list(range(4)), hit)
    monkeypatch.setattr(ts, "_original_allocate_slots", _fake_native_allocate)

    result = ts._allocate_slots_wrapper(
        manager, request, num_new_tokens=4, num_external_computed_tokens=0
    )

    # 无洞：不接管，原样透传原生结果。
    assert len(manager.native_calls) == 1
    assert request._kvferry_full_table is False
    assert _table_ids(manager) == [manager.block_pool.allocated[0]]
    assert [int(block.block_id) for block in result.blocks[0]] == [
        manager.block_pool.allocated[0]
    ]


def test_table_partial_tail_block_length(monkeypatch):
    manager = FakeKVCacheManager(block_size=4)
    # 10 token / 块 4：L = 3，位图只覆盖前两个整块。
    hit = _hit(n_blocks=2, block_size=4, resident_blocks=(0,))
    tokens = list(range(10))
    request = _attach(tokens, hit)
    monkeypatch.setattr(ts, "_original_allocate_slots", _fake_native_allocate)

    ts._allocate_slots_wrapper(
        manager, request, num_new_tokens=6, num_external_computed_tokens=4
    )

    table = _table_ids(manager)
    assert len(table) == 3
    kv = _absolute_kv(table, hit, tokens)
    assert kv[0] == [0, 1, 2, 3]
    assert kv[1] == [4, 5, 6, 7]
    assert kv[2][:2] == [8, 9]


def test_table_repeat_call_returns_empty_increment(monkeypatch):
    manager = FakeKVCacheManager(block_size=4)
    hit = _hit(n_blocks=3, block_size=4, resident_blocks=(0, 2))
    request = _attach(list(range(12)), hit)
    monkeypatch.setattr(ts, "_original_allocate_slots", _fake_native_allocate)

    first = ts._allocate_slots_wrapper(
        manager, request, num_new_tokens=4, num_external_computed_tokens=8
    )
    table = _table_ids(manager)
    free_before = manager.block_pool.get_num_free_blocks()

    # chunk 每步重复调用与异步加载复入：不再进原生，返回空增量。
    second = ts._allocate_slots_wrapper(manager, request, num_new_tokens=4)

    assert [int(block.block_id) for block in first.blocks[0]] == table
    assert second.blocks == ((),)
    assert len(manager.native_calls) == 1
    assert _table_ids(manager) == table
    assert manager.block_pool.get_num_free_blocks() == free_before


def test_table_insufficient_capacity_returns_none(monkeypatch):
    manager = FakeKVCacheManager(block_size=4, free_blocks=1)
    hit = _hit(n_blocks=3, block_size=4, resident_blocks=(0, 2))
    request = _attach(list(range(12)), hit)
    monkeypatch.setattr(ts, "_original_allocate_slots", _fake_native_allocate)

    assert (
        ts._allocate_slots_wrapper(
            manager, request, num_new_tokens=4, num_external_computed_tokens=8
        )
        is None
    )
    assert manager.native_calls == []
    assert _table_ids(manager) == []


def test_table_preempted_request_returns_to_native(monkeypatch):
    manager = FakeKVCacheManager(block_size=4)
    hit = _hit(n_blocks=3, block_size=4, resident_blocks=(0, 2))
    request = _attach(list(range(12)), hit)
    monkeypatch.setattr(ts, "_original_allocate_slots", _fake_native_allocate)

    ts._allocate_slots_wrapper(
        manager, request, num_new_tokens=4, num_external_computed_tokens=8
    )
    table_before = _table_ids(manager)

    # 抢占：块被释放、记账回退到 0，描述符的重绕分支把命中拆掉。
    manager.single.req_to_blocks.pop("req")
    manager.single.num_cached_block.pop("req", None)
    request._kvferry_hit = None
    request._kvferry_hit_handled = True
    ts.clear_table_state(request)
    request.num_computed_tokens = 0
    assert ts.request_hit(request) is None
    assert request._kvferry_full_table is False

    result = ts._allocate_slots_wrapper(manager, request, num_new_tokens=12)

    assert len(manager.native_calls) == 2
    assert _table_ids(manager) != table_before
    assert result is not None


def test_table_structure_failure_falls_back(monkeypatch):
    manager = FakeKVCacheManager(block_size=4)
    # 请求 8 token（L = 2），位图声明 8 个块：块表无法覆盖，按回退处理。
    hit = _hit(n_blocks=8, block_size=4, resident_blocks=(0, 2, 3, 7))
    request = _attach(list(range(8)), hit)
    monkeypatch.setattr(ts, "_original_allocate_slots", _fake_native_allocate)

    assert (
        ts._allocate_slots_wrapper(
            manager, request, num_new_tokens=4, num_external_computed_tokens=4
        )
        is None
    )
    # 不挂 hit：整段重算，记账回到 0，缓存记账从头开始。
    assert ts.request_hit(request) is None
    assert request._kvferry_base_computed == 0
    assert request._kvferry_hit_handled is True
    assert request._kvferry_table_fallback is True
    assert manager.single.num_cached_block["req"] == 0

    # 回退请求不再采纳外部命中。
    connector = FakeSyncConnector(_payload(), 4)
    ts._install_connector_hook(connector)
    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
