"""Non-contiguous hit target state for vLLM 0.34.

The engine-side contract (D274):

* computed tokens are held as a segment list on the request; every engine read
  of ``Request.num_computed_tokens`` returns the sum of the segments;
* block allocation asks for new blocks for the missing segments only, resident
  blocks keep their block number and slot;
* the prefill input carries missing tokens only, at their absolute positions,
  with the sequence length taken as computed-total plus this step's tokens;
* after prefill, computed tokens collapse back to a contiguous prefix and the
  native path continues for decode and later requests.

Verified vLLM 0.34 anchors:

* ``vllm/v1/request.py`` ``Request.__init__`` sets ``self.num_computed_tokens``
  (a plain attribute), read across ``vllm/v1/core/sched/scheduler.py``.
* ``vllm/v1/core/kv_cache_manager.py`` ``KVCacheManager.allocate_slots`` takes
  a contiguous ``num_new_tokens`` count.
* ``vllm/v1/worker/gpu/input_batch.py`` ``_prepare_prefill_inputs_kernel``
  loads ``all_token_ids[num_computed + i]`` and derives positions as
  ``num_computed + i`` in ``_prepare_pos_seq_lens_kernel``.

Wiring status: the accounting read point is wired by replacing the
``Request.num_computed_tokens`` attribute with a descriptor. ``Scheduler.schedule``
is wrapped so each request admitted in a step reads the segment list from the
connector and collapses back to a contiguous prefix once prefill finishes.
``input_batch.prepare_prefill_inputs`` and ``input_batch.prepare_pos_seq_lens``
are wrapped so prefill rows carry the missing tokens at their absolute
positions. ``KVCacheManager.allocate_slots`` is *not* wrapped: its one call
already allocates blocks for ``num_external_computed_tokens`` and
``num_new_tokens`` together.

Worker segment data source: the scheduler sends the bitmap on every
``KVFerryConnectorMetadata.loads`` plan (``bitmap``/``bitmap_blocks``/
``bitmap_version``). ``GPUModelRunner.prepare_inputs`` is wrapped so the
current ``SchedulerOutput`` and its batch request ids are cached for the
duration of the call; the ``prepare_prefill_inputs`` / ``prepare_pos_seq_lens``
wrappers then read the plans for the requests in that same batch. An explicit
``set_worker_hit_provider`` still wins when registered.
"""

from __future__ import annotations

import functools
import logging
import os
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Mapping, Sequence

LOGGER = logging.getLogger("kvferry_vllm_ext.vllm_0_34.target_state")

ENV_SWITCH = "KVFERRY_NON_CONTIGUOUS_HIT_ENABLED"

#: Target-state pieces installed into the running engine.
WIRED = (
    "Request.num_computed_tokens (segment sum read point)",
    "Scheduler.schedule (attach connector segments, converge after prefill)",
    "GPUModelRunner.prepare_inputs (cache scheduler metadata for the batch)",
    "input_batch.prepare_prefill_inputs (missing-token input_ids rewrite)",
    "input_batch.prepare_pos_seq_lens (absolute positions rewrite)",
)

#: Target-state pieces with no patch point or no metadata channel.
NOT_WIRED = (
    "KVCacheManager.allocate_slots: not wrapped — it already allocates "
    "num_external_computed_tokens and num_new_tokens in one call",
)

_installed = False


@dataclass(frozen=True)
class Segment:
    """One contiguous run of blocks inside a prefix."""

    start_block: int
    block_count: int
    action: str = "unspecified"
    deadline_ms: int = 0


@dataclass(frozen=True)
class HitInfo:
    """The non-contiguous hit read from the request's connector binding."""

    request_id: str
    bitmap: bytes
    bitmap_blocks: int
    bitmap_version: int
    start_block: int
    block_size: int
    resident_segments: tuple[Segment, ...]
    missing_segments: tuple[Segment, ...]

    @classmethod
    def from_payload(cls, payload: Any) -> "HitInfo | None":
        if not isinstance(payload, dict):
            return None
        request_id = payload.get("request_id")
        bitmap = payload.get("bitmap") or b""
        if isinstance(bitmap, bytearray):
            bitmap = bytes(bitmap)
        if not isinstance(bitmap, bytes):
            return None
        n_blocks = payload.get("bitmap_blocks")
        start_block = payload.get("start_block", 0)
        block_size = payload.get("block_size")
        version = payload.get("bitmap_version", 0)
        if not isinstance(n_blocks, int) or n_blocks <= 0:
            return None
        if not isinstance(start_block, int) or start_block < 0:
            return None
        if not isinstance(block_size, int) or block_size <= 0:
            return None
        if not isinstance(version, int) or version < 0:
            return None
        if len(bitmap) < (n_blocks + 7) // 8:
            return None

        resident = _parse_segments(payload.get("resident_segments"))
        missing = _parse_segments(payload.get("missing_segments"))
        if "resident_segments" not in payload:
            resident = tuple(
                segment
                for segment in segments_from_bitmap(
                    bitmap, n_blocks, want=True, action="unspecified"
                )
                if segment.start_block + segment.block_count > start_block
            )
        if "missing_segments" not in payload:
            missing = tuple(
                segment
                for segment in segments_from_bitmap(
                    bitmap, n_blocks, want=False, action="recompute"
                )
                if segment.start_block + segment.block_count > start_block
            )
        return cls(
            request_id=str(request_id) if request_id is not None else "",
            bitmap=bitmap,
            bitmap_blocks=n_blocks,
            bitmap_version=version,
            start_block=start_block,
            block_size=block_size,
            resident_segments=tuple(sorted(resident, key=lambda s: s.start_block)),
            missing_segments=tuple(sorted(missing, key=lambda s: s.start_block)),
        )


@dataclass(frozen=True)
class AllocationPlan:
    """Block allocation split for one request."""

    request_block_numbers: tuple[int, ...]
    resident_block_numbers: tuple[int, ...]
    resident_slots: tuple[int, ...]


@dataclass(frozen=True)
class PrefillInput:
    """Prefill input built from the missing segments only."""

    token_ids: tuple[int, ...]
    positions: tuple[int, ...]
    seq_len: int


def _parse_segments(raw: Any) -> tuple[Segment, ...]:
    if raw is None:
        return ()
    segments: list[Segment] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        start = item.get("start_block")
        count = item.get("block_count")
        if not isinstance(start, int) or not isinstance(count, int):
            continue
        if start < 0 or count <= 0:
            continue
        action = item.get("action") or "unspecified"
        deadline = item.get("deadline_ms") or 0
        segments.append(
            Segment(
                start_block=start,
                block_count=count,
                action=str(action),
                deadline_ms=int(deadline),
            )
        )
    return tuple(segments)


def _bit_at(bitmap: bytes, index: int) -> bool:
    return bool((bitmap[index // 8] >> (index % 8)) & 1)


def segments_from_bitmap(
    bitmap: bytes,
    n_blocks: int,
    start_block: int = 0,
    *,
    want: bool = True,
    action: str = "unspecified",
) -> tuple[Segment, ...]:
    """Turn runs of equal bits into ``Segment`` entries, low bit first."""

    segments: list[Segment] = []
    index = 0
    while index < n_blocks:
        if _bit_at(bitmap, index) != want:
            index += 1
            continue
        end = index
        while end < n_blocks and _bit_at(bitmap, end) == want:
            end += 1
        segments.append(
            Segment(
                start_block=start_block + index,
                block_count=end - index,
                action=action,
            )
        )
        index = end
    return tuple(segments)


def sum_segment_tokens(segments: Iterable[Segment], block_size: int) -> int:
    """Token total for a segment list."""

    return sum(segment.block_count for segment in segments) * block_size


def is_enabled() -> bool:
    """Read the extension switch; missing means enabled."""

    try:
        from kvferry_vllm_ext import _read_enabled
    except Exception:
        raw = os.environ.get(ENV_SWITCH)
        return raw is None or raw.strip().lower() == "true"
    return _read_enabled()


def read_hit(
    connector: Any,
    request_id: str,
    expected_version: int | None = None,
) -> HitInfo | None:
    """Read a usable hit from the connector bound to the request.

    A missing bitmap, a disabled switch, a connector without the public read
    method and any lookup error all mean "no change".
    """

    if not is_enabled():
        return None
    reader = getattr(connector, "get_non_contiguous_hit", None)
    if connector is None or not callable(reader):
        return None
    try:
        payload = reader(request_id)
    except Exception:
        LOGGER.warning("kvferry non-contiguous hit lookup failed (all miss)", exc_info=True)
        return None
    hit = HitInfo.from_payload(payload)
    if hit is None:
        return None
    if expected_version is not None and hit.bitmap_version != expected_version:
        LOGGER.warning(
            "kvferry bitmap version mismatch for %s: bound=%s hit=%s",
            request_id,
            expected_version,
            hit.bitmap_version,
        )
        return None
    return hit


def request_hit(request: Any) -> HitInfo | None:
    return getattr(request, "_kvferry_hit", None)


def attach_hit(request: Any, hit: HitInfo) -> None:
    """Attach the segment list to the request as its computed-token state.

    The bitmap covers blocks from ``hit.start_block`` onward; the tokens before
    that block are the local prefix already computed by the engine and stay in
    ``_kvferry_base_computed``.
    """

    request._kvferry_hit = hit
    request._kvferry_computed_missing = 0
    request._kvferry_base_computed = hit.start_block * hit.block_size
    request._kvferry_hit_handled = False


def attach_hit_from_connector(
    request: Any,
    connector: Any,
    expected_version: int | None = None,
) -> bool:
    """Attach the hit read from ``connector``; return whether state changed."""

    hit = read_hit(connector, getattr(request, "request_id", ""), expected_version)
    if hit is None:
        return False
    attach_hit(request, hit)
    return True


def attach_hit_from_scheduler(
    request: Any,
    scheduler: Any,
    expected_version: int | None = None,
) -> bool:
    """Scheduler-side entry: the connector instance is bound to the scheduler."""

    return attach_hit_from_connector(
        request, getattr(scheduler, "connector", None), expected_version
    )


def _num_tokens_of(request: Any) -> int | None:
    try:
        value = request.num_tokens
    except Exception:
        value = None
    if isinstance(value, int):
        return value
    token_ids = getattr(request, "all_token_ids", None)
    if token_ids is not None:
        return len(token_ids)
    return None


def computed_token_count(request: Any) -> int:
    """The value every engine read point should see."""

    hit = request_hit(request)
    if hit is None:
        base = getattr(request, "_kvferry_base_computed", None)
        if base is not None:
            return int(base)
        return int(getattr(request, "num_computed_tokens", 0))
    base = int(getattr(request, "_kvferry_base_computed", 0))
    resident = sum_segment_tokens(hit.resident_segments, hit.block_size)
    return base + resident + int(getattr(request, "_kvferry_computed_missing", 0))


def plan_block_allocation(
    hit: HitInfo | None,
    slot_of: Callable[[int], int] | None = None,
) -> AllocationPlan:
    """New blocks cover missing segments only; resident blocks keep their slot."""

    if hit is None:
        return AllocationPlan((), (), ())
    missing: list[int] = []
    for segment in hit.missing_segments:
        missing.extend(
            range(segment.start_block, segment.start_block + segment.block_count)
        )
    resident: list[int] = []
    for segment in hit.resident_segments:
        resident.extend(
            range(segment.start_block, segment.start_block + segment.block_count)
        )
    resident_sorted = tuple(sorted(set(resident)))
    resolve = slot_of or (lambda block: block)
    return AllocationPlan(
        request_block_numbers=tuple(sorted(set(missing))),
        resident_block_numbers=resident_sorted,
        resident_slots=tuple(resolve(block) for block in resident_sorted),
    )


def missing_positions(
    hit: HitInfo | None,
    total_tokens: int,
    computed_missing: int = 0,
) -> tuple[int, ...]:
    """Absolute token positions of the missing segments after the computed ones.

    Bit i of the bitmap is absolute block i; tokens before ``hit.start_block``
    are the local prefix. The list never reaches past ``total_tokens``.
    """

    if hit is None:
        return ()
    # The bitmap covers full blocks, so the last partial block is the native
    # contiguous tail and is not listed as missing.
    prefix_end_tokens = hit.bitmap_blocks * hit.block_size
    seq_end = min(prefix_end_tokens, total_tokens)
    positions: list[int] = []
    for segment in hit.missing_segments:
        start = segment.start_block * hit.block_size
        end = min((segment.start_block + segment.block_count) * hit.block_size, seq_end)
        positions.extend(range(start, end))
    computed_missing = max(0, min(computed_missing, len(positions)))
    return tuple(positions[computed_missing:])


def build_prefill_input(
    all_token_ids: Sequence[int],
    hit: HitInfo | None,
    computed_missing: int = 0,
) -> PrefillInput | None:
    """Prefill input with missing tokens only, at absolute positions.

    ``computed_missing`` counts missing tokens already computed by earlier
    chunks; they are dropped from the input and added to the sequence length.
    """

    if hit is None:
        return None
    positions = missing_positions(hit, len(all_token_ids), computed_missing)
    token_ids = [all_token_ids[position] for position in positions]
    base = hit.start_block * hit.block_size
    computed = base + sum_segment_tokens(hit.resident_segments, hit.block_size)
    return PrefillInput(
        token_ids=tuple(token_ids),
        positions=positions,
        seq_len=computed + computed_missing + len(token_ids),
    )


def finalize_prefill(request: Any) -> bool:
    """Collapse computed tokens back to a contiguous prefix after prefill."""

    if request_hit(request) is None:
        return False
    total = _num_tokens_of(request)
    if total is None:
        return False
    request.num_computed_tokens = total
    # On an unpatched request (tests, fake engines) the assignment above stays a
    # plain attribute, so clear the segment state explicitly.
    if request_hit(request) is not None:
        request._kvferry_hit = None
        request._kvferry_computed_missing = 0
        request._kvferry_base_computed = total
    # Never read the connector binding again for this request: after prefill the
    # segment state must not be re-attached to a decode step.
    request._kvferry_hit_handled = True
    return True


class _ComputedTokens:
    """Descriptor replacing the plain ``Request.num_computed_tokens`` attribute.

    With no hit attached it behaves exactly like the native integer attribute.
    With a hit attached, reads return the resident segment token sum plus any
    missing tokens computed so far, and a write that reaches ``num_tokens``
    collapses the state back to a contiguous prefix.
    """

    def __get__(self, obj: Any, objtype: Any = None) -> Any:
        if obj is None:
            return self
        hit = getattr(obj, "_kvferry_hit", None)
        if hit is None:
            return getattr(obj, "_kvferry_base_computed", 0)
        base = getattr(obj, "_kvferry_base_computed", 0)
        resident = sum_segment_tokens(hit.resident_segments, hit.block_size)
        return base + resident + getattr(obj, "_kvferry_computed_missing", 0)

    def __set__(self, obj: Any, value: int) -> None:
        value = int(value)
        hit = getattr(obj, "_kvferry_hit", None)
        if hit is None:
            obj._kvferry_base_computed = value
            return
        total = _num_tokens_of(obj)
        if total is not None and value >= total:
            obj._kvferry_hit = None
            obj._kvferry_computed_missing = 0
            obj._kvferry_base_computed = value
            obj._kvferry_hit_handled = True
            return
        base = getattr(obj, "_kvferry_base_computed", 0)
        resident = sum_segment_tokens(hit.resident_segments, hit.block_size)
        obj._kvferry_computed_missing = value - base - resident


def _install_accounting() -> None:
    from vllm.v1.request import Request

    if isinstance(Request.__dict__.get("num_computed_tokens"), _ComputedTokens):
        return
    Request.num_computed_tokens = _ComputedTokens()
    LOGGER.info("kvferry_vllm_ext wired Request.num_computed_tokens segment reads")


def _native_computed(request: Any) -> int:
    """Value stored by the engine before the segment list is attached."""

    return int(getattr(request, "num_computed_tokens", 0))


def _finalize_if_complete(request: Any) -> bool:
    total = _num_tokens_of(request)
    if total is None:
        return False
    observed = max(computed_token_count(request), _native_computed(request))
    if observed < total:
        return False
    return finalize_prefill(request)


def attach_hit_after_native(request: Any, hit: HitInfo) -> None:
    """Attach a hit after the native scheduler step already advanced accounting.

    ``request.num_computed_tokens`` then equals local-prefix + resident +
    missing computed so far; the difference from the segment sum becomes
    ``_kvferry_computed_missing``.
    """

    native = _native_computed(request)
    attach_hit(request, hit)
    base = hit.start_block * hit.block_size
    resident = sum_segment_tokens(hit.resident_segments, hit.block_size)
    request._kvferry_computed_missing = max(0, native - base - resident)
    _finalize_if_complete(request)


def _attach_running_hits(scheduler: Any) -> None:
    """Read connector segments for every running request that lacks them.

    Reading happens after the native step so the connector binding created by
    ``get_num_new_matched_tokens`` exists. Requests without a bitmap stay on the
    native path.
    """

    if not is_enabled():
        return
    connector = getattr(scheduler, "connector", None)
    if connector is None:
        return
    for request in list(getattr(scheduler, "running", ())):
        if getattr(request, "_kvferry_hit_handled", False):
            continue
        if request_hit(request) is not None:
            _finalize_if_complete(request)
            continue
        hit = read_hit(connector, getattr(request, "request_id", ""))
        if hit is None:
            continue
        attach_hit_after_native(request, hit)


_original_schedule: Callable[..., Any] | None = None


def _schedule_wrapper(scheduler: Any, *args: Any, **kwargs: Any) -> Any:
    assert _original_schedule is not None
    output = _original_schedule(scheduler, *args, **kwargs)
    _attach_running_hits(scheduler)
    return output


def _install_scheduler() -> None:
    global _original_schedule
    from vllm.v1.core.sched.scheduler import Scheduler

    current = Scheduler.__dict__.get("schedule")
    if getattr(current, "_kvferry_patched", False):
        return
    _original_schedule = current
    wrapper = functools.wraps(current)(_schedule_wrapper)
    wrapper._kvferry_patched = True  # type: ignore[attr-defined]
    Scheduler.schedule = wrapper
    LOGGER.info("kvferry_vllm_ext wired Scheduler.schedule segment attach")


@dataclass(frozen=True)
class WorkerBatchView:
    """The tensors a worker prefill step exposes to a hit provider."""

    idx_mapping: Any
    query_start_loc: Any
    all_token_ids: Any
    num_computed_tokens: Any

    @property
    def num_reqs(self) -> int:
        shape = getattr(self.idx_mapping, "shape", None)
        if shape is not None:
            return int(shape[0])
        return len(self.idx_mapping)


_worker_hit_provider: Callable[[WorkerBatchView], Mapping[int, HitInfo] | None] | None = None


def set_worker_hit_provider(
    provider: Callable[[WorkerBatchView], Mapping[int, HitInfo] | None] | None,
) -> None:
    """Register the worker-side hit source (used by tests and embedders).

    The default (``None``) reads the bitmap carried on the current step's
    ``KVFerryConnectorMetadata.loads`` plans; see ``hits_from_loads``.
    """

    global _worker_hit_provider
    _worker_hit_provider = provider


#: Current worker batch: connector load plans and request ids, cached for the
#: synchronous span of ``GPUModelRunner.prepare_inputs``.
_current_batch: tuple[Any, tuple[str, ...]] | None = None


def _set_current_batch(scheduler_output: Any, req_ids: Sequence[str]) -> None:
    global _current_batch
    meta = getattr(scheduler_output, "kv_connector_metadata", None)
    loads = getattr(meta, "loads", None)
    if loads is None:
        _current_batch = None
        return
    _current_batch = (loads, tuple(req_ids))


def _clear_current_batch() -> None:
    global _current_batch
    _current_batch = None


def _plan_payload(plan: Any) -> dict[str, Any] | None:
    """Turn a connector load plan into the connector's hit payload shape."""

    bitmap = getattr(plan, "bitmap", b"") or b""
    n_blocks = getattr(plan, "bitmap_blocks", 0) or 0
    block_size = getattr(plan, "block_size", 0) or 0
    if n_blocks <= 0 or not bitmap or block_size <= 0:
        return None
    return {
        "request_id": getattr(plan, "request_id", ""),
        "bitmap": bytes(bitmap),
        "bitmap_blocks": int(n_blocks),
        "bitmap_version": int(getattr(plan, "bitmap_version", 0) or 0),
        "start_block": int(getattr(plan, "block_seq_start", 0) or 0),
        "block_size": int(block_size),
    }


def hits_from_loads(
    loads: Iterable[Any], req_ids: Sequence[str]
) -> dict[int, HitInfo]:
    """Build batch-index hits from worker-side load plans.

    A plan without a bitmap, a plan whose request is not in this batch and a
    plan without missing segments all stay on the native path.
    """

    position = {req_id: index for index, req_id in enumerate(req_ids)}
    hits: dict[int, HitInfo] = {}
    for plan in loads:
        payload = _plan_payload(plan)
        if payload is None:
            continue
        hit = HitInfo.from_payload(payload)
        if hit is None or not hit.missing_segments:
            continue
        index = position.get(hit.request_id)
        if index is None:
            continue
        hits[index] = hit
    return hits


def _resolve_worker_hits(view: WorkerBatchView) -> Mapping[int, HitInfo]:
    if not is_enabled():
        return {}
    provider = _worker_hit_provider
    if provider is None:
        batch = _current_batch
        if batch is None:
            return {}
        loads, req_ids = batch
        return hits_from_loads(loads, req_ids)
    try:
        raw = provider(view)
    except Exception:
        LOGGER.warning("kvferry worker hit provider failed", exc_info=True)
        return {}
    if not isinstance(raw, Mapping):
        return {}
    hits: dict[int, HitInfo] = {}
    for batch_index, hit in raw.items():
        if isinstance(batch_index, int) and isinstance(hit, HitInfo):
            hits[batch_index] = hit
    return hits


def _int_at(tensor: Any, index: int) -> int:
    value = tensor[index]
    if hasattr(value, "item"):
        return int(value.item())
    return int(value)


def rewrite_prefill_inputs(
    input_ids: Any,
    view: WorkerBatchView,
    hits: Mapping[int, HitInfo],
) -> bool:
    """Copy the missing tokens into the prefill rows of ``input_ids``."""

    changed = False
    for batch_index, hit in hits.items():
        if batch_index < 0 or batch_index >= view.num_reqs:
            continue
        req_state = _int_at(view.idx_mapping, batch_index)
        computed = _int_at(view.num_computed_tokens, req_state)
        start = _int_at(view.query_start_loc, batch_index)
        end = _int_at(view.query_start_loc, batch_index + 1)
        query_len = end - start
        if query_len <= 0:
            continue
        total = computed + query_len
        base = hit.start_block * hit.block_size
        resident = sum_segment_tokens(hit.resident_segments, hit.block_size)
        computed_missing = computed - base - resident
        if computed_missing < 0:
            continue
        positions = missing_positions(hit, total, computed_missing)
        if len(positions) > query_len:
            LOGGER.warning(
                "kvferry prefill input does not match missing segments "
                "(request_id=%s query_len=%d missing=%d)",
                hit.request_id,
                query_len,
                len(positions),
            )
            continue
        take = len(positions)
        if take == 0:
            # The step is the native contiguous tail beyond the bitmap.
            continue
        import torch

        index = torch.as_tensor(
            positions, dtype=torch.long, device=view.all_token_ids.device
        )
        tokens = view.all_token_ids[req_state, index]
        input_ids[start : start + take] = tokens.to(input_ids.dtype)
        changed = True
    return changed


def rewrite_positions(
    positions: Any,
    seq_lens: Any,
    view: WorkerBatchView,
    hits: Mapping[int, HitInfo],
) -> bool:
    """Write absolute positions and sequence lengths for hit prefill rows."""

    changed = False
    for batch_index, hit in hits.items():
        if batch_index < 0 or batch_index >= view.num_reqs:
            continue
        req_state = _int_at(view.idx_mapping, batch_index)
        computed = _int_at(view.num_computed_tokens, req_state)
        start = _int_at(view.query_start_loc, batch_index)
        end = _int_at(view.query_start_loc, batch_index + 1)
        query_len = end - start
        if query_len <= 0:
            continue
        total = computed + query_len
        base = hit.start_block * hit.block_size
        resident = sum_segment_tokens(hit.resident_segments, hit.block_size)
        computed_missing = computed - base - resident
        if computed_missing < 0:
            continue
        missing = missing_positions(hit, total, computed_missing)
        if len(missing) > query_len:
            continue
        take = len(missing)
        if take == 0:
            # Tail slots are already at their native contiguous positions.
            continue
        import torch

        index = torch.as_tensor(
            missing, dtype=torch.long, device=positions.device
        )
        positions[start : start + take] = index.to(positions.dtype)
        seq_lens[batch_index] = total
        changed = True
    return changed


_original_prepare_prefill_inputs: Callable[..., Any] | None = None
_original_prepare_pos_seq_lens: Callable[..., Any] | None = None
_original_prepare_inputs: Callable[..., Any] | None = None


def _prepare_inputs_wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
    """Cache the step's connector metadata while the batch inputs are built.

    ``prepare_prefill_inputs`` and ``prepare_pos_seq_lens`` run inside this
    call and have no access to the scheduler output, so the metadata and the
    batch request ids are cached for the synchronous span.
    """

    assert _original_prepare_inputs is not None
    scheduler_output = kwargs.get(
        "scheduler_output", args[0] if args else None
    )
    batch_req_state = kwargs.get(
        "batch_req_state", args[1] if len(args) > 1 else None
    )
    if scheduler_output is not None:
        _set_current_batch(
            scheduler_output, getattr(batch_req_state, "req_ids", ()) or ()
        )
    try:
        return _original_prepare_inputs(self, *args, **kwargs)
    finally:
        _clear_current_batch()


def _prepare_prefill_inputs_wrapper(
    input_ids: Any,
    next_prefill_tokens: Any,
    idx_mapping: Any,
    query_start_loc: Any,
    all_token_ids: Any,
    prefill_len: Any,
    num_computed_tokens: Any,
) -> None:
    assert _original_prepare_prefill_inputs is not None
    _original_prepare_prefill_inputs(
        input_ids,
        next_prefill_tokens,
        idx_mapping,
        query_start_loc,
        all_token_ids,
        prefill_len,
        num_computed_tokens,
    )
    if not is_enabled():
        return
    view = WorkerBatchView(
        idx_mapping=idx_mapping,
        query_start_loc=query_start_loc,
        all_token_ids=all_token_ids,
        num_computed_tokens=num_computed_tokens,
    )
    hits = _resolve_worker_hits(view)
    if hits:
        rewrite_prefill_inputs(input_ids, view, hits)


def _prepare_pos_seq_lens_wrapper(
    idx_mapping: Any,
    query_start_loc: Any,
    num_computed_tokens: Any,
    pos: Any,
    seq_lens: Any,
) -> None:
    assert _original_prepare_pos_seq_lens is not None
    _original_prepare_pos_seq_lens(
        idx_mapping, query_start_loc, num_computed_tokens, pos, seq_lens
    )
    if not is_enabled():
        return
    view = WorkerBatchView(
        idx_mapping=idx_mapping,
        query_start_loc=query_start_loc,
        all_token_ids=None,
        num_computed_tokens=num_computed_tokens,
    )
    hits = _resolve_worker_hits(view)
    if hits:
        rewrite_positions(pos, seq_lens, view, hits)


def _patch_shared(
    modules: tuple[Any, ...], name: str, wrapper: Callable[..., Any]
) -> None:
    """把多个模块上的同名输入函数替换为同一个 wrapper。

    vLLM 0.34 的 GPUModelRunner 以 ``from ... import prepare_prefill_inputs``
    持有 input_batch 的函数引用；只改 input_batch 模块属性时，prepare_inputs
    内部仍调用原函数，位图补丁不会生效。两处模块属性都要替换，wrapper 经
    全局变量调用原函数。
    """

    patched = functools.wraps(getattr(modules[0], name))(wrapper)
    patched._kvferry_patched = True  # type: ignore[attr-defined]
    for module in modules:
        setattr(module, name, patched)


def _install_worker() -> None:
    global _original_prepare_prefill_inputs, _original_prepare_pos_seq_lens
    global _original_prepare_inputs
    from vllm.v1.worker.gpu import input_batch, model_runner
    from vllm.v1.worker.gpu.model_runner import GPUModelRunner

    current_prepare = GPUModelRunner.__dict__.get("prepare_inputs")
    if current_prepare is not None and not getattr(
        current_prepare, "_kvferry_patched", False
    ):
        _original_prepare_inputs = current_prepare
        inputs_wrapper = functools.wraps(current_prepare)(_prepare_inputs_wrapper)
        inputs_wrapper._kvferry_patched = True  # type: ignore[attr-defined]
        GPUModelRunner.prepare_inputs = inputs_wrapper
        LOGGER.info("kvferry_vllm_ext wired GPUModelRunner.prepare_inputs")

    if not getattr(input_batch.prepare_prefill_inputs, "_kvferry_patched", False):
        _original_prepare_prefill_inputs = input_batch.prepare_prefill_inputs
        _patch_shared(
            (input_batch, model_runner),
            "prepare_prefill_inputs",
            _prepare_prefill_inputs_wrapper,
        )
        LOGGER.info("kvferry_vllm_ext wired prepare_prefill_inputs")

    if not getattr(input_batch.prepare_pos_seq_lens, "_kvferry_patched", False):
        _original_prepare_pos_seq_lens = input_batch.prepare_pos_seq_lens
        _patch_shared(
            (input_batch, model_runner),
            "prepare_pos_seq_lens",
            _prepare_pos_seq_lens_wrapper,
        )
        LOGGER.info("kvferry_vllm_ext wired prepare_pos_seq_lens")


def install() -> None:
    """Install the 0.34 target state once per process."""

    global _installed
    if _installed:
        return
    if not is_enabled():
        _installed = True
        LOGGER.info("kvferry_vllm_ext disabled, no target-state patches installed")
        return
    _install_accounting()
    _install_scheduler()
    _install_worker()
    _installed = True
    LOGGER.info(
        "kvferry_vllm_ext target state for vLLM 0.34 loaded (wired=%s, unwired=%s)",
        WIRED,
        NOT_WIRED,
    )


def is_installed() -> bool:
    return _installed
