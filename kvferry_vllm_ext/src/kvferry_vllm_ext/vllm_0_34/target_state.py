"""Non-contiguous hit target state for vLLM 0.34.

The engine-side contract (D274):

* computed tokens are held as a segment list on the request; while missing
  segments remain, every engine read of ``Request.num_computed_tokens``
  returns a frontier value that makes the native scheduler schedule exactly
  one missing segment per step (frontier = segment start + the tokens after
  the segment);
* block allocation pads the request's block table to the request's full length
  at admission, so slot ``i`` holds the block of absolute block number ``i``;
  the frontier keeps the total block count unchanged (frontier + this step's
  tokens = request length);
* the prefill input carries this step's segment tokens only, at their absolute
  positions, with the sequence length taken as the last position plus one; the
  scheduler labels each segment step's positions on the connector metadata so
  the worker picks the right segment even when two segments share the same
  (computed, query_len) shape;
* after all missing segments are computed, the read point collapses back to
  the contiguous prefix sum, the native contiguous tail and later decode
  steps run unmodified.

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
connector and collapses back to a contiguous prefix once prefill finishes. The
connector's ``get_num_new_matched_tokens`` is wrapped on the scheduler-side
instance so the synchronous (layered-prefill) first step attaches the segments
before the native step computes its token counts, under an admission hold that
keeps reads at the pre-admission value until the scheduler's admission write
lands. ``input_batch.prepare_prefill_inputs`` and ``prepare_pos_seq_lens``
are wrapped so prefill rows carry the missing tokens at their absolute
positions. ``KVCacheManager.allocate_slots`` is wrapped so the block table of a
request with holes is padded to the request's full length at admission; see
``_allocate_slots_wrapper``.

块表对齐（块分配与步长解耦）：vLLM 原生把外部命中块按段升序连续追加，带洞命中
的驻留块会被压进前缀槽位，而 worker 用 ``position // block_size`` 作为块表行
下标，行下标必须等于请求内绝对块号。包装器在准入时把块表补到请求全长
``cdiv(min(num_tokens, max_model_len), block_size)`` 个槽，槽 i 即绝对块号 i；
驻留块由 connector 按 ``group[绝对块号]`` 装入，缺失块由重算写进同一槽位。
只对「有洞且缺段非空」的请求启用，无洞与关开关走原生。结构校验不通过时不挂
hit、记回退事件，该请求退回原生连续路径整段重算。

Worker segment data source: the scheduler sends the bitmap on every
``KVFerryConnectorMetadata.loads`` plan (``bitmap``/``bitmap_blocks``/
``bitmap_version``) and labels each segment step with its absolute positions
on ``KVFerryConnectorMetadata.kvferry_prefill_positions``.
``GPUModelRunner.prepare_inputs`` is wrapped so the current ``SchedulerOutput``
and its batch request ids are cached for the duration of the call; the
``prepare_prefill_inputs`` / ``prepare_pos_seq_lens`` wrappers then read the
plans for the requests in that same batch and prefer the step labels when
present. An explicit ``set_worker_hit_provider`` still wins when registered;
without labels the wrappers keep deriving positions from the batch tensors.
Both paths' first prefill steps carry scheduler labels: the async path attaches
before the promoted step runs, and the connector hit-query wrap attaches the
synchronous (layered-prefill) first step inside its own admission step.

Worker accounting: the GPU row of ``num_computed_tokens`` advances by the
tokens each step computes, so after a steered segment step it counts the
borrowed prefix that the segment skipped, while the scheduler's step start is
the frontier. The scheduler publishes each hit request's step-start value on
``KVFerryConnectorMetadata.kvferry_num_computed`` (segment steps and the step
that closes the request onto the native contiguous tail alike); the
``prepare_prefill_inputs`` / ``prepare_pos_seq_lens`` wrappers reset the GPU
row to it before the native kernel reads the row.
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
    "Request.num_computed_tokens (segment frontier read point, one segment per step)",
    "Scheduler.schedule (attach before the native step, label segment steps, converge after prefill)",
    "Connector.get_num_new_matched_tokens (sync first-step frontier steering with an admission hold)",
    "KVCacheManager.allocate_slots (block table padded to the request length, slot i == absolute block i)",
    "GPUModelRunner.prepare_inputs (cache scheduler metadata for the batch)",
    "input_batch.prepare_prefill_inputs (missing-token input_ids rewrite)",
    "input_batch.prepare_pos_seq_lens (absolute positions rewrite)",
)

#: Target-state pieces with no patch point or no metadata channel.
NOT_WIRED = (
    "Worker block table (block_table.py): not wrapped — the scheduler sends the "
    "whole table for a new request and the row index stays position // block_size, "
    "which the padded table already satisfies",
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
    ``_kvferry_base_computed``. ``_kvferry_segment_phase`` enables the frontier
    read that advances one missing segment per scheduling step; a direct
    attach starts at the first segment.
    """

    request._kvferry_hit = hit
    request._kvferry_computed_missing = 0
    request._kvferry_base_computed = hit.start_block * hit.block_size
    request._kvferry_hit_handled = False
    request._kvferry_segment_phase = True
    request._kvferry_step_positions = ()
    request._kvferry_missing_cache = None
    request._kvferry_admission_hold = False
    request._kvferry_table_fallback = False
    clear_table_state(request)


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
    return int(_frontier_value(request, hit, base, resident))


def _missing_positions_cached(request: Any, hit: HitInfo, total: int) -> tuple[int, ...]:
    """All missing token positions for this request length (cached)."""

    cached = getattr(request, "_kvferry_missing_cache", None)
    if cached is not None and cached[1] == total:
        return cached[0]
    positions = missing_positions(hit, total, 0)
    request._kvferry_missing_cache = (positions, total)
    return positions


def _segment_state(
    hit: HitInfo, positions: tuple[int, ...], total: int, m: int
) -> tuple[int, int, int, int, int] | None:
    """Frontier data for progress ``m`` over the missing positions.

    Returns ``(f, e, missing_before, seg_start, total_missing)``: ``f`` is the
    absolute position of the next missing token, ``e`` the exclusive end of the
    current segment step — the segment end when resident blocks follow it, the
    request end otherwise, so a trailing missing segment stays one contiguous
    step — ``missing_before`` counts the positions of earlier segments and
    ``seg_start`` is the current segment's token start. ``None`` once every
    missing segment is done.
    """

    total_missing = len(positions)
    if m >= total_missing:
        return None
    f = positions[m]
    seg_start = seg_end = None
    for segment in hit.missing_segments:
        start = segment.start_block * hit.block_size
        end = (segment.start_block + segment.block_count) * hit.block_size
        if start <= f < end:
            seg_start, seg_end = start, end
            break
    if seg_start is None:
        return None
    has_resident_after = any(
        segment.start_block * hit.block_size >= seg_end
        for segment in hit.resident_segments
    )
    e = min(seg_end, total) if has_resident_after else total
    missing_before = m - (f - seg_start)
    return f, e, missing_before, seg_start, total_missing


def _frontier_value(request: Any, hit: HitInfo, base: int, resident: int) -> int:
    """The computed-token value the engine should read right now."""

    m = int(getattr(request, "_kvferry_computed_missing", 0))
    if not getattr(request, "_kvferry_segment_phase", False):
        return base + resident + m
    total = _num_tokens_of(request)
    if total is None:
        return base + resident + m
    state = _segment_state(hit, _missing_positions_cached(request, hit, total), total, m)
    if state is None:
        return base + resident + m
    f, e = state[0], state[1]
    return f + (total - e)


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
        request._kvferry_segment_phase = False
        request._kvferry_step_positions = ()
        request._kvferry_missing_cache = None
    # Never read the connector binding again for this request: after prefill the
    # segment state must not be re-attached to a decode step.
    request._kvferry_hit_handled = True
    _flush_table_cache(request)
    return True


class _ComputedTokens:
    """Descriptor replacing the plain ``Request.num_computed_tokens`` attribute.

    With no hit attached it behaves exactly like the native integer attribute.
    With a hit attached during the segment phase, reads return the frontier
    value ``f + (total - e)`` so the native scheduler schedules the current
    missing segment only, and a write ``R + q`` advances the progress by ``q``
    tokens inside that segment without ever collapsing the state. Once every
    missing segment is done, reads return the true contiguous sum
    ``base + resident + m`` and a write reaching ``num_tokens`` collapses the
    state back to a contiguous prefix. A write below the resident prefix
    (preemption, failed load) drops the hit and stores the value plainly.
    While ``_kvferry_admission_hold`` is set the hit was attached mid-step by
    the connector hit-query wrap before the native scheduler wrote its own
    admission value, so reads stay at the pre-admission ``0`` — the native
    admission gate and the block-allocation base keep seeing zero.
    """

    def __get__(self, obj: Any, objtype: Any = None) -> Any:
        if obj is None:
            return self
        hit = getattr(obj, "_kvferry_hit", None)
        if hit is None:
            return getattr(obj, "_kvferry_base_computed", 0)
        if getattr(obj, "_kvferry_admission_hold", False):
            return 0
        base = getattr(obj, "_kvferry_base_computed", 0)
        resident = sum_segment_tokens(hit.resident_segments, hit.block_size)
        return _frontier_value(obj, hit, base, resident)

    def __set__(self, obj: Any, value: int) -> None:
        value = int(value)
        hit = getattr(obj, "_kvferry_hit", None)
        if hit is None:
            obj._kvferry_base_computed = value
            return
        obj._kvferry_admission_hold = False
        base = getattr(obj, "_kvferry_base_computed", 0)
        resident = sum_segment_tokens(hit.resident_segments, hit.block_size)
        m = int(getattr(obj, "_kvferry_computed_missing", 0))
        # Value the engine read for this step, before this write lands. The
        # worker row must start from it: after the segment steps the worker's
        # own count is ahead by the resident tokens that follow the segment.
        step_start = _frontier_value(obj, hit, base, resident)
        total = _num_tokens_of(obj)
        if total is None:
            obj._kvferry_computed_missing = value - base - resident
            obj._kvferry_step_positions = ()
            return
        if value < base + resident:
            # The engine rewound below the resident prefix (preemption, failed
            # load): the segment fiction no longer describes the request.
            obj._kvferry_hit = None
            obj._kvferry_computed_missing = 0
            obj._kvferry_base_computed = value
            obj._kvferry_step_positions = ()
            obj._kvferry_missing_cache = None
            clear_table_state(obj)
            return
        state = None
        if getattr(obj, "_kvferry_segment_phase", False):
            state = _segment_state(
                hit, _missing_positions_cached(obj, hit, total), total, m
            )
        if state is not None:
            f, e, missing_before, seg_start, total_missing = state
            f_new = value - (total - e)
            # Value this step was scheduled with, republished to the worker so
            # its per-request count stays aligned with the scheduler's.
            obj._kvferry_step_value = f + (total - e)
            obj._kvferry_tail_step = False
            if f_new < seg_start:
                # A true-value admission write lands before the segment start;
                # the step has not advanced any missing token.
                obj._kvferry_computed_missing = 0
                obj._kvferry_step_positions = ()
                return
            obj._kvferry_computed_missing = min(
                missing_before + (f_new - seg_start), total_missing
            )
            hi = min(f_new, e, total)
            obj._kvferry_step_positions = tuple(range(f, hi)) if hi > f else ()
            return
        if value >= total:
            obj._kvferry_hit = None
            obj._kvferry_computed_missing = 0
            obj._kvferry_base_computed = value
            obj._kvferry_hit_handled = True
            obj._kvferry_step_positions = ()
            obj._kvferry_missing_cache = None
            _flush_table_cache(obj)
            # The write that reaches the request length covers the native
            # contiguous tail in this same step; the worker still needs the
            # step-start value to place those tokens.
            if step_start < total:
                obj._kvferry_step_value = step_start
                obj._kvferry_tail_step = True
            else:
                obj._kvferry_step_value = None
                obj._kvferry_tail_step = False
            return
        # Every missing segment is done and the step recomputes the native
        # contiguous tail; the worker row is the step-start value.
        obj._kvferry_computed_missing = value - base - resident
        obj._kvferry_step_positions = ()
        obj._kvferry_step_value = value
        obj._kvferry_tail_step = True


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
    ``_kvferry_computed_missing``. The frontier segment phase only starts when
    no missing token has been computed yet (the async path attaching before
    the first prefill step); a late attach keeps the true-value accounting the
    step already established.
    """

    native = _native_computed(request)
    attach_hit(request, hit)
    base = hit.start_block * hit.block_size
    resident = sum_segment_tokens(hit.resident_segments, hit.block_size)
    m = max(0, native - base - resident)
    request._kvferry_computed_missing = m
    request._kvferry_segment_phase = m == 0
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


def _attach_pending_hits(scheduler: Any) -> None:
    """Read connector segments before the native step runs.

    Attaching before ``Scheduler.schedule`` lets the first prefill step of a
    promoted async load see the frontier value and schedule one missing
    segment at a time. Only requests whose accounting already moved past zero
    are attached: a fresh waiting request must keep the native
    ``num_computed_tokens == 0`` admission gate, and a request without a
    connector binding is skipped by ``read_hit`` anyway. A fresh waiting
    request on the synchronous path has no binding yet; its first step is
    attached by the connector hit-query wrap inside the admission step.
    """

    if not is_enabled():
        return
    connector = getattr(scheduler, "connector", None)
    if connector is None:
        return
    queues = (
        getattr(scheduler, "running", ()),
        getattr(scheduler, "waiting", ()),
        getattr(scheduler, "async_kv_waiting", ()),
        getattr(scheduler, "kv_holding_waiting", ()),
    )
    for queue in queues:
        try:
            requests = list(queue)
        except TypeError:
            continue
        for request in requests:
            if getattr(request, "_kvferry_hit_handled", False):
                continue
            if request_hit(request) is not None:
                continue
            if _native_computed(request) <= 0:
                continue
            hit = read_hit(connector, getattr(request, "request_id", ""))
            if hit is None:
                continue
            attach_hit_after_native(request, hit)


def _steer_sync_first_step(connector: Any, request: Any, result: Any) -> Any:
    """Steer the first synchronous (layered-prefill) step to one segment.

    ``Scheduler.schedule`` runs the connector hit query inside the native step,
    the earliest point the binding exists on the synchronous path. When the
    query returns a positive resident count for a fresh waiting request, the
    segment list is read here, the frontier count replaces the returned
    external-token count, and the hit is attached under an admission hold, so
    the native step computes its token count from the frontier and schedules
    the first missing segment only — the same accounting the promoted async
    path runs on. A hit whose first missing segment has no resident segment
    after it (a single trailing segment) already matches the native step and
    is left untouched, as are async results, replays of an attached binding and
    requests whose accounting already moved past zero.
    """

    if getattr(request, _TABLE_FALLBACK_ATTR, False):
        # 块表校验失败的请求退回原生连续路径：不再采纳外部命中，整段重算。
        return (0, False)
    if not isinstance(result, tuple) or len(result) != 2:
        return result
    external_tokens, load_async = result
    if load_async or not external_tokens:
        return result
    if getattr(request, "_kvferry_hit_handled", False):
        return result
    if request_hit(request) is not None:
        return result
    if _native_computed(request) > 0:
        return result
    hit = read_hit(connector, getattr(request, "request_id", ""))
    if hit is None or not hit.missing_segments:
        return result
    total = _num_tokens_of(request)
    if total is None:
        return result
    state = _segment_state(
        hit, _missing_positions_cached(request, hit, total), total, 0
    )
    if state is None:
        return result
    base = hit.start_block * hit.block_size
    steered = state[0] + (total - state[1]) - base
    if steered <= external_tokens:
        return result
    attach_hit(request, hit)
    request._kvferry_admission_hold = True
    return steered, False


def _install_connector_hook(connector: Any) -> None:
    """Wrap the scheduler-side connector's hit query once (D297 sync path).

    The wrapper is an instance attribute on the connector the scheduler holds,
    so worker-side connector instances and engines without the extension keep
    the untouched class method. Connectors that do not expose the segment
    reader are skipped.
    """

    if connector is None or getattr(connector, "_kvferry_sync_hooked", False):
        return
    if not callable(getattr(connector, "get_non_contiguous_hit", None)):
        return
    original = getattr(connector, "get_num_new_matched_tokens", None)
    if not callable(original):
        return

    @functools.wraps(original)
    def hook(request: Any, num_computed_tokens: int) -> Any:
        result = original(request, num_computed_tokens)
        try:
            return _steer_sync_first_step(connector, request, result)
        except Exception:
            LOGGER.warning(
                "kvferry sync first-step steering failed for %s",
                getattr(request, "request_id", ""),
                exc_info=True,
            )
            return result

    try:
        connector.get_num_new_matched_tokens = hook
    except Exception:
        LOGGER.warning("kvferry connector hit-query hook rejected", exc_info=True)
        return
    connector._kvferry_sync_hooked = True
    LOGGER.info("kvferry_vllm_ext wired connector first-step segment steering")


#: 该请求的块表已按请求全长补齐。
_TABLE_FULL_ATTR = "_kvferry_full_table"
#: 该请求的块表校验失败，退回原生连续路径整段重算。
_TABLE_FALLBACK_ATTR = "_kvferry_table_fallback"
#: 补齐块表时用到的 KV cache manager，收尾时补一次 cache_blocks。
_TABLE_MANAGER_ATTR = "_kvferry_kv_manager"
#: 首个洞之前的连续前缀块数，即前缀缓存记账的上界。
_TABLE_CACHED_ATTR = "_kvferry_cached_prefix_blocks"


def _cdiv(value: int, divisor: int) -> int:
    return -(-int(value) // int(divisor))


def first_hole_block(hit: HitInfo) -> int:
    """位图从块 0 起连续驻留的块数，也就是首个洞的绝对块号。"""

    count = 0
    while count < hit.bitmap_blocks and _bit_at(hit.bitmap, count):
        count += 1
    return count


def clear_table_state(request: Any) -> None:
    """清掉块表补齐状态：重新挂命中、抢占、收尾三处共用。"""

    request._kvferry_full_table = False
    request._kvferry_cached_prefix_blocks = None
    request._kvferry_kv_manager = None


def _table_single_manager(manager: Any) -> Any:
    """单 KV cache group 时返回该 group 的 manager；多 group 返回 None。"""

    coordinator = getattr(manager, "coordinator", None)
    managers = getattr(coordinator, "single_type_managers", None)
    if not managers or len(managers) != 1:
        return None
    if int(getattr(manager, "num_kv_cache_groups", len(managers))) != 1:
        return None
    return managers[0]


def _table_spec_allows(manager: Any) -> bool:
    """只有一个无滑动窗口的 group 时才允许对齐块表。"""

    groups = getattr(getattr(manager, "kv_cache_config", None), "kv_cache_groups", None)
    if not groups:
        return False
    try:
        from vllm.v1.kv_cache_interface import get_kv_cache_spec_sliding_window
    except Exception:
        return False
    for group in groups:
        if get_kv_cache_spec_sliding_window(group.kv_cache_spec):
            return False
    return True


def _table_target_blocks(request: Any, manager: Any, block_size: int) -> int:
    """请求全长的块数 L = cdiv(min(num_tokens, max_model_len), block_size)。"""

    max_model_len = int(getattr(manager, "max_model_len", 0) or 0)
    total = _num_tokens_of(request)
    if max_model_len <= 0 or total is None or block_size <= 0:
        return 0
    return _cdiv(min(int(total), max_model_len), block_size)


def _extend_table(manager: Any, single: Any, request: Any, target: int) -> list[int]:
    """把请求块表补到 target 个槽，返回本次从块池新取的块号。"""

    req_blocks = single.req_to_blocks.setdefault(request.request_id, [])
    need = int(target) - len(req_blocks)
    if need <= 0:
        return []
    extra = manager.block_pool.get_new_blocks(need)
    req_blocks.extend(extra)
    if getattr(single, "_record_new_block_ids", False):
        single.new_block_ids.extend(block.block_id for block in extra)
    return [int(block.block_id) for block in extra]


def _table_problem(
    blocks: Sequence[Any], hit: HitInfo, target: int, block_size: int
) -> str | None:
    """结构校验：块表覆盖 [0, target)，每槽一个独立块，洞位都有归属。"""

    if hit.block_size != block_size:
        return "block_size_mismatch"
    if hit.bitmap_blocks > target or hit.start_block >= target:
        return "bitmap_beyond_request"
    for segment in (*hit.resident_segments, *hit.missing_segments):
        if segment.start_block < 0 or (
            segment.start_block + segment.block_count > target
        ):
            return "segment_beyond_request"
    if len(blocks) < target:
        return "table_too_short"
    block_ids = [int(block.block_id) for block in blocks[:target]]
    if any(block_id < 0 for block_id in block_ids):
        return "negative_block"
    if len(set(block_ids)) != target:
        return "duplicate_block"
    covered: set[int] = set()
    for segment in (*hit.resident_segments, *hit.missing_segments):
        covered.update(
            range(segment.start_block, segment.start_block + segment.block_count)
        )
    if covered != set(range(hit.start_block, hit.bitmap_blocks)):
        return "hole_coverage"
    return None


def _set_cached_blocks(single: Any, request: Any, value: int | None) -> None:
    """改写该请求的已缓存块数；None 表示恢复成未登记。"""

    if value is None:
        single.num_cached_block.pop(request.request_id, None)
    else:
        single.num_cached_block[request.request_id] = int(value)


def _fallback_table(request: Any, hit: HitInfo, reason: str) -> None:
    """块表校验失败：不挂 hit，该请求退回原生连续路径整段重算。

    记账回到 0，并把请求标记成回退态，connector 命中查询包装见到该标记就把
    外部命中按 0 返回，避免再次把驻留块压进连续槽位。
    """

    request._kvferry_hit = None
    request._kvferry_computed_missing = 0
    request._kvferry_base_computed = 0
    request._kvferry_segment_phase = False
    request._kvferry_step_positions = ()
    request._kvferry_missing_cache = None
    request._kvferry_admission_hold = False
    request._kvferry_hit_handled = True
    request._kvferry_table_fallback = True
    clear_table_state(request)
    LOGGER.warning(
        "kvferry table fallback request_id=%s reason=%s bitmap_version=%d",
        hit.request_id,
        reason,
        hit.bitmap_version,
    )


def _flush_table_cache(request: Any) -> None:
    """prefill 收尾：恢复前缀缓存记账并补一次正常的 cache_blocks。"""

    manager = getattr(request, _TABLE_MANAGER_ATTR, None)
    cached = getattr(request, _TABLE_CACHED_ATTR, None)
    if manager is None or cached is None:
        return
    clear_table_state(request)
    total = _num_tokens_of(request)
    cache_blocks = getattr(manager, "cache_blocks", None)
    if not callable(cache_blocks) or total is None:
        return
    try:
        for single in getattr(manager.coordinator, "single_type_managers", ()):
            _set_cached_blocks(single, request, cached)
        cache_blocks(request, int(total))
    except Exception:
        LOGGER.warning(
            "kvferry table cache flush failed for %s",
            getattr(request, "request_id", ""),
            exc_info=True,
        )


def _table_fill_log(
    request: Any, blocks: Sequence[Any], target: int, added: list[int]
) -> None:
    """块表补齐诊断：槽下标→块号全序列与本次新增块号。"""

    slots = ",".join(
        f"{index}:{int(block.block_id)}" for index, block in enumerate(blocks[:target])
    )
    LOGGER.info(
        "kvferry table fill request_id=%s slots=%s added=%s",
        getattr(request, "request_id", ""),
        slots,
        ",".join(str(block_id) for block_id in added) or "-",
    )


def _log_table_step(request: Any, positions: Sequence[int]) -> None:
    """本步重算的位置首尾、个数与目标块槽位区间。"""

    hit = request_hit(request)
    block_size = int(getattr(hit, "block_size", 0) or 0)
    if block_size <= 0:
        return
    first = int(positions[0])
    last = int(positions[-1])
    LOGGER.info(
        "kvferry table step request_id=%s first_position=%d last_position=%d "
        "count=%d slot_start=%d slot_end=%d",
        getattr(request, "request_id", ""),
        first,
        last,
        len(positions),
        first // block_size,
        last // block_size,
    )


_original_allocate_slots: Callable[..., Any] | None = None


def _allocate_slots_wrapper(
    manager: Any,
    request: Any,
    num_new_tokens: int,
    num_new_computed_tokens: int = 0,
    new_computed_blocks: Any = None,
    num_lookahead_tokens: int = 0,
    num_external_computed_tokens: int = 0,
    delay_cache_blocks: bool = False,
    num_encoder_tokens: int = 0,
    full_sequence_must_fit: bool = False,
    reserved_blocks: int = 0,
    has_scheduled_reqs: bool = True,
    skip_zeroing_group_ids: tuple[int, ...] = (),
) -> Any:
    """准入时把块表按请求全长对齐，块分配与步长解耦。

    vLLM 原生按 token 数量连续追加块，带洞命中的驻留块会被压进前缀槽位；worker
    用 ``position // block_size`` 作为块表行下标，行下标必须等于请求内绝对块号。
    包装器把块表补到 ``cdiv(min(num_tokens, max_model_len), block_size)`` 个槽，
    槽 i 即绝对块号 i：驻留块的数据由 connector 按 ``group[绝对块号]`` 装入，
    缺失块由重算写进同一槽位，两步口径一致。步长仍由前沿值逻辑
    （``_ComputedTokens``/``_frontier_value``/``_segment_state``）控制。

    仅当请求带洞且缺段非空、单 group、无滑动窗口、无 spec decode lookahead、
    无本地前缀命中时接管；其余情况原样透传。已补齐且长度达到 L 时返回空增量，
    覆盖异步加载复入与 chunk 每步重复调用。结构校验不通过时拆掉 hit 并记回退。
    """

    assert _original_allocate_slots is not None

    def native() -> Any:
        return _original_allocate_slots(
            manager,
            request,
            num_new_tokens,
            num_new_computed_tokens=num_new_computed_tokens,
            new_computed_blocks=new_computed_blocks,
            num_lookahead_tokens=num_lookahead_tokens,
            num_external_computed_tokens=num_external_computed_tokens,
            delay_cache_blocks=delay_cache_blocks,
            num_encoder_tokens=num_encoder_tokens,
            full_sequence_must_fit=full_sequence_must_fit,
            reserved_blocks=reserved_blocks,
            has_scheduled_reqs=has_scheduled_reqs,
            skip_zeroing_group_ids=skip_zeroing_group_ids,
        )

    if not is_enabled() or num_lookahead_tokens:
        return native()
    hit = request_hit(request)
    if hit is None or not hit.missing_segments:
        return native()
    single = _table_single_manager(manager)
    if single is None or not _table_spec_allows(manager):
        return native()
    if getattr(manager, "retained_hit_group_ids", ()):
        return native()
    if num_new_computed_tokens:
        # 本地前缀命中会走 add_local_computed_blocks，记账口径与本包装不兼容。
        return native()
    blocks_in_hit = getattr(new_computed_blocks, "blocks", ())
    if any(len(group) for group in blocks_in_hit):
        return native()
    block_size = int(getattr(single, "block_size", 0) or 0)
    target = _table_target_blocks(request, manager, block_size)
    if target <= 0:
        return native()
    req_blocks = single.req_to_blocks.get(request.request_id) or []
    existing = len(req_blocks)
    if getattr(request, _TABLE_FULL_ATTR, False) and existing >= target:
        return manager.create_kv_cache_blocks(((),))

    free_blocks = int(manager.block_pool.get_num_free_blocks())
    need = target - existing
    plan = plan_block_allocation(hit)
    LOGGER.info(
        "kvferry table plan request_id=%s L=%d block_size=%d resident_blocks=%d "
        "missing_blocks=%d need=%d free_blocks=%d",
        getattr(request, "request_id", ""),
        target,
        block_size,
        len(plan.resident_block_numbers),
        len(plan.request_block_numbers),
        need,
        free_blocks,
    )
    if need > free_blocks - int(reserved_blocks or 0):
        # 容量不够时不动块池，调度器本步不排该请求，下步重试。
        return None

    cached_prefix = first_hole_block(hit)
    previous_cached = single.num_cached_block.get(request.request_id)
    # 原生 cache_blocks 会把洞位与空块写进前缀缓存，先记账到全长挡住本轮写入。
    _set_cached_blocks(single, request, max(target, existing))
    try:
        result = native()
    except BaseException:
        _set_cached_blocks(single, request, previous_cached)
        raise
    if result is None:
        _set_cached_blocks(single, request, previous_cached)
        return None

    # 补槽只追加 [existing, target)：驻留块的 slot 解析缺省为恒等，块表补到全长后
    # plan_block_allocation(hit).resident_slots 与 resident_block_numbers 一致。
    try:
        added = _extend_table(manager, single, request, target)
    except Exception:
        LOGGER.warning(
            "kvferry table extend failed for %s",
            getattr(request, "request_id", ""),
            exc_info=True,
        )
        _set_cached_blocks(single, request, previous_cached)
        _fallback_table(request, hit, "extend_failed")
        return None

    blocks = single.req_to_blocks[request.request_id]
    problem = _table_problem(blocks, hit, target, block_size)
    if problem is not None:
        _set_cached_blocks(single, request, 0)
        _fallback_table(request, hit, problem)
        # 块表已按原生连续口径分配，本步不排该请求，下步原生整段重算。
        return None

    _set_cached_blocks(single, request, cached_prefix)
    request._kvferry_full_table = True
    request._kvferry_cached_prefix_blocks = cached_prefix
    request._kvferry_kv_manager = manager
    _table_fill_log(request, blocks, target, added)
    return manager.create_kv_cache_blocks((list(blocks[existing:]),))


def _install_kv_cache_manager() -> None:
    """包装 KVCacheManager.allocate_slots，准入时按请求全长对齐块表。"""

    global _original_allocate_slots
    from vllm.v1.core.kv_cache_manager import KVCacheManager

    current = KVCacheManager.__dict__.get("allocate_slots")
    if current is None or getattr(current, "_kvferry_patched", False):
        return
    _original_allocate_slots = current
    wrapper = functools.wraps(current)(_allocate_slots_wrapper)
    wrapper._kvferry_patched = True  # type: ignore[attr-defined]
    KVCacheManager.allocate_slots = wrapper
    LOGGER.info("kvferry_vllm_ext wired KVCacheManager.allocate_slots table alignment")


def _annotate_prefill_positions(scheduler: Any, output: Any) -> None:
    """Label each scheduled segment step with its absolute positions.

    Two equal-length missing segments can produce the same
    (computed, query_len) shape, so the worker cannot derive which segment a
    step recomputes from the tensors alone. The positions recorded by the
    descriptor on this step's advance write go onto the connector metadata,
    which reaches the worker unchanged on the same ``SchedulerOutput``.
    """

    if not is_enabled() or output is None:
        return
    scheduled = getattr(output, "num_scheduled_tokens", None)
    meta = getattr(output, "kv_connector_metadata", None)
    requests = getattr(scheduler, "requests", None)
    if not scheduled or meta is None or requests is None:
        return
    labeled: dict[str, tuple[int, ...]] = {}
    accounting: dict[str, int] = {}
    for req_id, num_tokens in scheduled.items():
        try:
            request = requests.get(req_id)
        except AttributeError:
            continue
        if request is None:
            continue
        tail_step = bool(getattr(request, "_kvferry_tail_step", False))
        if request_hit(request) is None and not tail_step:
            continue
        step_value = getattr(request, "_kvferry_step_value", None)
        if step_value is not None:
            accounting[req_id] = int(step_value)
        if tail_step:
            request._kvferry_tail_step = False
        positions = getattr(request, "_kvferry_step_positions", ())
        if positions and len(positions) == int(num_tokens):
            labeled[req_id] = tuple(positions)
            if getattr(request, _TABLE_FULL_ATTR, False):
                _log_table_step(request, positions)
    if accounting:
        try:
            meta.kvferry_num_computed = accounting
        except Exception:
            LOGGER.debug(
                "kvferry accounting values rejected by connector metadata",
                exc_info=True,
            )
    if labeled:
        try:
            meta.kvferry_prefill_positions = labeled
        except Exception:
            LOGGER.debug(
                "kvferry segment-step labels rejected by connector metadata",
                exc_info=True,
            )


_original_schedule: Callable[..., Any] | None = None


def _schedule_wrapper(scheduler: Any, *args: Any, **kwargs: Any) -> Any:
    assert _original_schedule is not None
    _install_connector_hook(getattr(scheduler, "connector", None))
    _attach_pending_hits(scheduler)
    output = _original_schedule(scheduler, *args, **kwargs)
    _annotate_prefill_positions(scheduler, output)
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
#: Scheduler labels for the current step: req_id -> absolute positions of the
#: segment tokens this step recomputes (``_annotate_prefill_positions``).
_current_prefill_positions: Mapping[str, Sequence[int]] | None = None
#: Hit requests of the current step and the accounting value the scheduler
#: scheduled them with (``_annotate_prefill_positions``). The worker's
#: per-request count advances by the tokens it computed, which is ahead of the
#: scheduler once a segment step was steered, so the worker row is reset to the
#: scheduler's value each step.
_current_hit_accounting: Mapping[str, int] | None = None
#: Request ids of the current worker batch, in batch order.
_current_batch_ids: tuple[str, ...] = ()


def _set_current_batch(scheduler_output: Any, req_ids: Sequence[str]) -> None:
    global _current_batch, _current_prefill_positions, _current_hit_accounting
    global _current_batch_ids
    _current_batch_ids = tuple(req_ids)
    meta = getattr(scheduler_output, "kv_connector_metadata", None)
    loads = getattr(meta, "loads", None)
    accounting = getattr(meta, "kvferry_num_computed", None)
    _current_hit_accounting = (
        accounting if isinstance(accounting, Mapping) and accounting else None
    )
    if loads is None:
        _current_batch = None
        _current_prefill_positions = None
        return
    _current_batch = (loads, tuple(req_ids))
    labeled = getattr(meta, "kvferry_prefill_positions", None)
    _current_prefill_positions = labeled if isinstance(labeled, Mapping) else None


def _clear_current_batch() -> None:
    global _current_batch, _current_prefill_positions, _current_hit_accounting
    global _current_batch_ids
    _current_batch = None
    _current_prefill_positions = None
    _current_hit_accounting = None
    _current_batch_ids = ()


def _annotated_positions(hit: HitInfo, query_len: int) -> tuple[int, ...] | None:
    """Scheduler-labelled absolute positions for this step, if any."""

    labeled = _current_prefill_positions
    if not labeled:
        return None
    positions = labeled.get(hit.request_id)
    if positions is None or len(positions) != query_len:
        return None
    return tuple(int(position) for position in positions)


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


def _sync_worker_accounting(idx_mapping: Any, num_computed_tokens: Any) -> None:
    """Reset each hit request's worker row to the value this step was scheduled with.

    The worker advances its per-request count by the tokens the step computed.
    A steered segment step computes only the segment while the scheduler counts
    the borrowed prefix too, so the two rows drift apart by the resident tokens
    that follow the segment; the native tail step and the decode steps would
    then place tokens past the request length.
    """

    accounting = _current_hit_accounting
    req_ids = _current_batch_ids
    if not accounting or not req_ids:
        return
    for batch_index, req_id in enumerate(req_ids):
        expected = accounting.get(req_id)
        if expected is None:
            continue
        req_state = _int_at(idx_mapping, batch_index)
        if _int_at(num_computed_tokens, req_state) == expected:
            continue
        num_computed_tokens[req_state] = expected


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
        annotated = _annotated_positions(hit, query_len)
        if annotated is not None:
            # Scheduler-labelled segment step: the tokens sit at these exact
            # absolute positions.
            import torch

            index = torch.as_tensor(
                annotated, dtype=torch.long, device=view.all_token_ids.device
            )
            tokens = view.all_token_ids[req_state, index]
            input_ids[start : start + query_len] = tokens.to(input_ids.dtype)
            changed = True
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
        annotated = _annotated_positions(hit, query_len)
        if annotated is not None:
            # Scheduler-labelled segment step: absolute positions and a
            # sequence length ending at the last scheduled position, so the
            # attention rows read the prefix up to this segment only and the
            # sampler stays gated until the final segment step.
            import torch

            index = torch.as_tensor(
                annotated, dtype=torch.long, device=positions.device
            )
            positions[start : start + query_len] = index.to(positions.dtype)
            seq_lens[batch_index] = annotated[-1] + 1
            changed = True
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
    if is_enabled():
        _sync_worker_accounting(idx_mapping, num_computed_tokens)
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
    if is_enabled():
        _sync_worker_accounting(idx_mapping, num_computed_tokens)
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
    _install_kv_cache_manager()
    _install_worker()
    _installed = True
    LOGGER.info(
        "kvferry_vllm_ext target state for vLLM 0.34 loaded (wired=%s, unwired=%s)",
        WIRED,
        NOT_WIRED,
    )


def is_installed() -> bool:
    return _installed
