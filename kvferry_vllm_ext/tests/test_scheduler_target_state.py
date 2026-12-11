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
    assert ts.computed_token_count(request) == 16
    request._kvferry_computed_missing = 2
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
    assert ts.computed_token_count(request) == 16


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
    assert ts.computed_token_count(request) == 8 + 8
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
    assert request.num_computed_tokens == 16
    request.num_computed_tokens += 4
    assert request.num_computed_tokens == 20
    assert ts.request_hit(request) is not None
    request.num_computed_tokens += 12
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
    # allocate_slots already allocates external resident and missing tokens in
    # one call, so it must stay unpatched.
    assert KVCacheManager.__dict__["allocate_slots"] is allocate_hook
    assert getattr(scheduler_hook, "_kvferry_patched", False) is True
    assert getattr(prefill_hook, "_kvferry_patched", False) is True
    assert getattr(pos_hook, "_kvferry_patched", False) is True
    assert getattr(prepare_inputs_hook, "_kvferry_patched", False) is True
    assert getattr(allocate_hook, "_kvferry_patched", False) is False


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
    assert ts.computed_token_count(request) == 16


def test_attach_hit_after_native_reconciles_chunk_progress():
    request = FakeRequest(list(range(32)))
    request.num_computed_tokens = 20

    ts.attach_hit_after_native(request, _hit())

    assert ts.request_hit(request) is not None
    assert ts.computed_token_count(request) == 20
    assert request._kvferry_computed_missing == 4


def test_schedule_wrapper_converges_after_prefill(monkeypatch):
    request = FakeRequest(list(range(32)))
    request.num_computed_tokens = 16
    connector = FakeConnector(_payload())
    scheduler = FakeSchedulerWithConnector(connector)
    scheduler.running = [request]
    monkeypatch.setattr(ts, "_original_schedule", lambda scheduler, *a, **k: None)

    ts._schedule_wrapper(scheduler)
    assert ts.request_hit(request) is not None

    # Native step finished the missing tokens.
    request.num_computed_tokens = 32
    ts._schedule_wrapper(scheduler)

    assert ts.request_hit(request) is None
    assert request.num_computed_tokens == 32
    assert ts.computed_token_count(request) == 32

    # Decode steps must not re-read the binding and re-attach segments.
    ts._schedule_wrapper(scheduler)
    assert connector.calls == ["req"]
    assert ts.request_hit(request) is None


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
