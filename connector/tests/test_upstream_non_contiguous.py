"""非连续命中：位图、驻留段与块映射。

用真实 ``KVFerryConnector``（SCHEDULER 角色）与真实 vLLM ``Request``，覆盖
段 token 求和、只映射驻留块、位图版本同源、决策响应带空洞、留尾与查询失败
回切重算。
"""

import logging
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
from kvferry_connector import decision_pb2, storage_pb2
from kvferry_connector.decision import DecisionClient
from kvferry_connector.hit_bitmap import (
    ResidentSegment,
    build_resident_segments,
    missing_segments,
    resident_block_numbers,
    sum_resident_tokens,
)
from kvferry_connector.layout import BlockKeyScope
from kvferry_connector.lookup import LookupResult
from kvferry_connector.upstream import AssemblyHub, KVFerryConnector

BLOCK_SIZE = 4

# 块键两段（D312）：决策查询按它与 prefix_hashes 同序补齐三段键。
SCOPE = BlockKeyScope("0123456789abcdef", (0, 0, 0))
NUM_BLOCKS = 100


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


class FakeDecisionCall:
    def __init__(self, response) -> None:
        self.response = response
        self.calls = 0

    def __call__(self, request, timeout):
        self.calls += 1
        return self.response


class _DummyFetch:
    def block_bytes(self) -> int:
        return 64

    def state(self, request_id: str, block_hash: str) -> str:
        return "pending"

    def data(self, block_hash: str):
        return None


def _hashes(count: int) -> list[bytes]:
    return [bytes([index % 256]) * 32 for index in range(count)]


def _real_blocks(block_ids: list[int]) -> KVCacheBlocks:
    return KVCacheBlocks(([KVCacheBlock(block_id=b) for b in block_ids],))


def _real_request(request_id: str, hashes: list[bytes], *, tail: int = 1) -> Request:
    return Request(
        request_id=request_id,
        prompt_token_ids=list(range(len(hashes) * BLOCK_SIZE + tail)),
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
    lookup, *, decision=None, layered: bool = True, clock=None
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
        SimpleNamespace(hash_block_size=BLOCK_SIZE),
        lookup=lookup,
        decision=decision,
        clock=clock,
        block_size=BLOCK_SIZE,
        hash_to_id=upstream._hash_to_text,
    )


def _response(groups):
    resp = decision_pb2.DecisionQueryResponse(
        action=decision_pb2.DECISION_ACTION_RETRIEVE
    )
    for layer, blocks in groups:
        entry_group = resp.layer_blocks.add(layer=layer)
        for block_hash, deadline_ms in blocks:
            entry = entry_group.blocks.add()
            entry.block_key.CopyFrom(SCOPE.key(block_hash).to_proto())
            entry.deadline_ms = deadline_ms
    return resp


@pytest.fixture()
def hub(monkeypatch):
    fresh = AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", fresh)
    yield fresh
    fresh.reset()


def _hole_found(hashes: list[bytes], missing: set[int]) -> set[str]:
    return {
        block_hash.hex()
        for index, block_hash in enumerate(hashes)
        if index not in missing
    }


def test_segments_sum_to_external_tokens(hub):
    hashes = _hashes(NUM_BLOCKS)
    found = _hole_found(hashes, {2})
    _arm_hub(hub, FakeLookup(found))
    connector = _make_connector(FakeLookup(found))

    external, is_async = connector.get_num_new_matched_tokens(
        _real_request("r1", hashes), 0
    )
    assert is_async is False
    assert external == (NUM_BLOCKS - 1) * BLOCK_SIZE

    binding = connector._bindings["r1"]
    segments = build_resident_segments(binding.bitmap, binding.start_block)
    assert sum_resident_tokens(segments, BLOCK_SIZE) == external
    assert resident_block_numbers(binding.bitmap) == tuple(
        index for index in range(NUM_BLOCKS) if index != 2
    )
    assert missing_segments(binding.bitmap, 0) == (
        ResidentSegment(start_block=2, block_count=1, action="recompute"),
    )


def test_mapping_skips_missing_blocks(hub):
    hashes = _hashes(NUM_BLOCKS)
    found = _hole_found(hashes, {2})
    _arm_hub(hub, FakeLookup(found))
    connector = _make_connector(FakeLookup(found))
    request = _real_request("r1", hashes)

    external, _ = connector.get_num_new_matched_tokens(request, 0)
    connector.update_state_after_alloc(
        request, _real_blocks(list(range(NUM_BLOCKS))), external
    )

    binding = connector._bindings["r1"]
    seqs = [mapping.block_seq for mapping in binding.mappings]
    assert 2 not in seqs
    assert seqs == [index for index in range(NUM_BLOCKS) if index != 2]
    assert [mapping.vllm_block_id for mapping in binding.mappings] == seqs
    assert binding.phase is upstream.BindingPhase.TRANSFERRING


def test_meta_payload_carries_bitmap_for_worker(hub):
    """计划随元数据下发位图与版本（D273）：worker 侧据此重写 prefill 输入。"""
    hashes = _hashes(NUM_BLOCKS)
    found = _hole_found(hashes, {2})
    _arm_hub(hub, FakeLookup(found))
    connector = _make_connector(FakeLookup(found))
    request = _real_request("r1", hashes)

    external, _ = connector.get_num_new_matched_tokens(request, 0)
    connector.update_state_after_alloc(
        request, _real_blocks(list(range(NUM_BLOCKS))), external
    )

    meta = connector.build_connector_meta(None)
    plan = next(plan for plan in meta.loads if plan.request_id == "r1")
    binding = connector._bindings["r1"]
    assert plan.bitmap == bytes(binding.bitmap.words)
    assert plan.bitmap_blocks == binding.bitmap.n_blocks
    assert plan.bitmap_version == binding.bitmap_version
    assert plan.block_seq_start == binding.start_block
    assert plan.block_size == BLOCK_SIZE
    assert len(plan.block_hashes) == NUM_BLOCKS - 1


def test_binding_and_read_share_bitmap_version(hub):
    hashes = _hashes(16)
    found = _hole_found(hashes, {1, 9})
    _arm_hub(hub, FakeLookup(found))
    connector = _make_connector(FakeLookup(found))
    request = _real_request("r1", hashes)

    external, _ = connector.get_num_new_matched_tokens(request, 0)
    hit = connector.get_non_contiguous_hit("r1")
    binding = connector._bindings["r1"]
    assert hit is not None
    assert hit["bitmap_version"] == binding.bitmap_version == binding.bitmap.version
    assert hit["bitmap"] == binding.bitmap.words
    assert hit["bitmap_blocks"] == 16
    assert hit["start_block"] == 0
    assert hit["block_size"] == BLOCK_SIZE
    assert sum(
        segment["block_count"] for segment in hit["resident_segments"]
    ) * BLOCK_SIZE == external
    assert [segment["start_block"] for segment in hit["missing_segments"]] == [1, 9]

    # 映射完成不改位图版本（三处读点同源）。
    connector.update_state_after_alloc(
        request, _real_blocks(list(range(16))), external
    )
    after = connector.get_non_contiguous_hit("r1")
    assert after["bitmap_version"] == hit["bitmap_version"]
    assert connector.get_non_contiguous_hit("missing") is None


def test_decision_response_with_holes_builds_bitmap(hub):
    hashes = _hashes(8)
    call = FakeDecisionCall(
        _response(
            [
                (
                    storage_pb2.BLOCK_LAYER_REMOTE,
                    [
                        (hashes[0].hex(), 1000),
                        (hashes[2].hex(), 1000),
                        (hashes[5].hex(), 1000),
                    ],
                )
            ]
        )
    )
    hit = {hashes[index].hex() for index in (0, 2, 5)}
    _arm_hub(hub, FakeLookup(hit))
    connector = _make_connector(
        FakeLookup(hit), decision=DecisionClient(call, scope=SCOPE), clock=lambda: 0
    )

    external, _ = connector.get_num_new_matched_tokens(_real_request("r1", hashes), 0)
    assert external == 3 * BLOCK_SIZE

    binding = connector._bindings["r1"]
    assert resident_block_numbers(binding.bitmap) == (0, 2, 5)
    assert missing_segments(binding.bitmap, 0) == (
        ResidentSegment(start_block=1, block_count=1, action="recompute"),
        ResidentSegment(start_block=3, block_count=2, action="recompute"),
        ResidentSegment(start_block=6, block_count=2, action="recompute"),
    )
    assert binding.bitmap_version == binding.bitmap.version

    connector.update_state_after_alloc(
        _real_request("r1", hashes), _real_blocks(list(range(8))), external
    )
    assert [mapping.block_seq for mapping in binding.mappings] == [0, 2, 5]


def test_switch_off_truncates_to_contiguous_prefix(hub):
    """开关关闭（D268）：命中查询与决策查询照常发起，位图截到连续前缀，
    整段驻留时按连续前缀全额取回，缺失块不登记预留。"""
    hashes = _hashes(8)
    call = FakeDecisionCall(
        _response(
            [
                (
                    storage_pb2.BLOCK_LAYER_LOCAL,
                    [(h.hex(), 1000) for h in hashes],
                )
            ]
        )
    )
    found = _hole_found(hashes, set())
    _arm_hub(hub, FakeLookup(found))
    connector = _make_connector(
        FakeLookup(found), decision=DecisionClient(call, scope=SCOPE), clock=lambda: 0
    )
    connector._non_contiguous_hit_enabled = False

    external, async_flag = connector.get_num_new_matched_tokens(
        _real_request("r1", hashes), 0
    )
    assert (external, async_flag) == (len(hashes) * BLOCK_SIZE, False)
    assert call.calls == 1
    assert connector._bindings.get("r1") is not None


def test_decision_request_carries_bitmap_and_segments(hub, caplog):
    """决策请求带位图与驻留段，重算段清位后再算取回量（D262、D264）。"""
    caplog.set_level(logging.INFO, logger="kvferry_connector.upstream")
    hashes = _hashes(8)
    hit = {hashes[index].hex() for index in (0, 1, 5, 6)}
    response = _response([])
    first = response.segments.add(
        start_block=0, block_count=2, action=decision_pb2.SEGMENT_ACTION_RETRIEVE
    )
    first.deadline_ms = 6000
    first.layer = "remote"
    second = response.segments.add(
        start_block=5, block_count=2, action=decision_pb2.SEGMENT_ACTION_RECOMPUTE
    )
    second.deadline_ms = 0
    queries = []

    def call(request, timeout):
        queries.append(request)
        return response

    _arm_hub(hub, FakeLookup(hit))
    connector = _make_connector(
        FakeLookup(hit), decision=DecisionClient(call, scope=SCOPE), clock=lambda: 0
    )

    external, _ = connector.get_num_new_matched_tokens(_real_request("r1", hashes), 0)

    query = queries[0]
    assert query.bitmap_blocks == len(hashes)
    assert query.hit_bitmap == b"\x63"
    # 驻留段在前，位图 miss 块以单块段升序追加在后（D303）：块 2、3、4、7
    # 本机 miss，随查询发决策按跨机候选裁决。
    assert tuple(
        (segment.start_block, segment.block_count) for segment in query.segments
    ) == ((0, 2), (5, 2), (2, 1), (3, 1), (4, 1), (7, 1))
    assert external == 2 * BLOCK_SIZE

    binding = connector._bindings["r1"]
    assert resident_block_numbers(binding.bitmap) == (0, 1)
    assert tuple(
        (segment.start_block, segment.block_count, segment.action)
        for segment in binding.segments
    ) == ((0, 2, "retrieve"), (5, 2, "recompute"))
    assert all(
        segment.bitmap_version == binding.bitmap_version
        for segment in binding.segments
    )
    assert (
        sum(
            segment.block_count
            for segment in binding.segments
            if segment.action == "retrieve"
        )
        * BLOCK_SIZE
        == external
    )
    segment_logs = [
        record.getMessage()
        for record in caplog.records
        if "kvferry upstream decision_segment" in record.getMessage()
    ]
    assert len(segment_logs) == 2
    assert "action=retrieve" in segment_logs[0]
    assert "deadline_ms=6000" in segment_logs[0]
    assert "layer=remote" in segment_logs[0]
    assert "action=recompute" in segment_logs[1]
    assert "layer=unspecified" in segment_logs[1]


def test_decision_without_segments_uses_resident_segments(hub):
    """无段决策时驻留段按 retrieve 加统一期限（D264）。"""
    hashes = _hashes(8)
    hit = {hashes[index].hex() for index in (0, 1, 5)}
    call = FakeDecisionCall(
        _response(
            [
                (
                    storage_pb2.BLOCK_LAYER_REMOTE,
                    [
                        (hashes[0].hex(), 5000),
                        (hashes[1].hex(), 5000),
                        (hashes[5].hex(), 5000),
                    ],
                )
            ]
        )
    )
    _arm_hub(hub, FakeLookup(hit))
    connector = _make_connector(
        FakeLookup(hit), decision=DecisionClient(call, scope=SCOPE), clock=lambda: 0
    )

    external, _ = connector.get_num_new_matched_tokens(_real_request("r1", hashes), 0)

    binding = connector._bindings["r1"]
    assert external == 3 * BLOCK_SIZE
    assert tuple(
        (segment.start_block, segment.block_count, segment.action)
        for segment in binding.segments
    ) == ((0, 2, "retrieve"), (5, 1, "retrieve"))
    assert len({segment.deadline_ms for segment in binding.segments}) == 1
    assert (
        sum(segment.block_count for segment in binding.segments) * BLOCK_SIZE
        == external
    )


def test_tail_block_left_for_local_prefill(hub):
    hashes = _hashes(4)
    found = {block_hash.hex() for block_hash in hashes}
    _arm_hub(hub, FakeLookup(found))
    connector = _make_connector(FakeLookup(found))
    request = SimpleNamespace(request_id="r1", block_hashes=hashes, num_tokens=14)

    external, _ = connector.get_num_new_matched_tokens(request, 0)
    assert external == 3 * BLOCK_SIZE
    binding = connector._bindings["r1"]
    assert resident_block_numbers(binding.bitmap) == (0, 1, 2)
    assert missing_segments(binding.bitmap, 0) == (
        ResidentSegment(start_block=3, block_count=1, action="recompute"),
    )
    # 本地至少留 2 个 token（14 - 12）；尾块不映射。
    assert request.num_tokens - external >= 1


def test_failed_lookup_falls_back_to_recompute(hub):
    hashes = _hashes(8)
    lookup = FailingLookup()
    _arm_hub(hub, FakeLookup(set()))
    connector = _make_connector(lookup)
    before = connector._bitmap_counter.current()

    result = connector.get_num_new_matched_tokens(_real_request("r1", hashes), 0)

    assert result == (0, False)
    assert lookup.calls == 1
    assert connector.get_non_contiguous_hit("r1") is None
    assert connector._bitmap_counter.current() == before


def test_switch_off_hole_truncates_to_contiguous_prefix(hub):
    """开关关闭（D268）：带洞场景在命中查询后截到连续前缀，缺失块不做
    取回、不登记预留，连续前缀内的驻留块照常取回。"""
    hashes = _hashes(NUM_BLOCKS)
    found = _hole_found(hashes, {2})
    _arm_hub(hub, FakeLookup(found))
    connector = _make_connector(FakeLookup(found))
    connector._non_contiguous_hit_enabled = False

    external, is_async = connector.get_num_new_matched_tokens(
        _real_request("r1", hashes), 0
    )
    assert is_async is False
    assert external == 2 * BLOCK_SIZE

    assert connector._bindings.get("r1") is not None

def test_remote_miss_blocks_joined_via_retrieve_segment(hub, caplog):
    """位图 miss 的跨机段块置位进绑定位图（D303）。

    块被 sink 下沉远端后本机副本已驱逐：本机扫描位图只含块 0、1，决策显式
    下发 retrieve 段覆盖全部 4 块（layer=remote）。绑定位图置位段块后取回、
    映射与 external_tokens 按绑定驻留口径覆盖跨机块，决策段不被位图裁掉；
    scan 日志仍按本机位图报 hit_blocks。
    """
    caplog.set_level(logging.INFO, logger="kvferry_connector.upstream")
    hashes = _hashes(4)
    hit = {hashes[index].hex() for index in (0, 1)}
    response = _response([])
    segment = response.segments.add(
        start_block=0, block_count=4, action=decision_pb2.SEGMENT_ACTION_RETRIEVE
    )
    segment.deadline_ms = 6000
    segment.layer = "remote"

    def call(request, timeout):
        return response

    _arm_hub(hub, FakeLookup(hit))
    connector = _make_connector(
        FakeLookup(hit), decision=DecisionClient(call, scope=SCOPE), clock=lambda: 0
    )

    external, _ = connector.get_num_new_matched_tokens(_real_request("r1", hashes), 0)

    assert external == 4 * BLOCK_SIZE
    binding = connector._bindings["r1"]
    assert tuple(
        (seg.start_block, seg.block_count, seg.action) for seg in binding.segments
    ) == ((0, 4, "retrieve"),)
    # 绑定位图置位决策 retrieve 段块（含本机 miss 的跨机块 2、3），版本与
    # 扫描位图同源；块期限取段期限。
    assert resident_block_numbers(binding.bitmap) == (0, 1, 2, 3)
    assert binding.bitmap_version == binding.bitmap.version
    assert binding.block_deadlines == (6000, 6000, 6000, 6000)
    scan_logs = [
        record.getMessage()
        for record in caplog.records
        if "kvferry upstream scan" in record.getMessage()
    ]
    assert any("hit_blocks=2" in message for message in scan_logs)


def test_fallback_tail_clip_keeps_decision_segments(hub):
    """回退分支留尾语义不动（D139、D303）。

    扫描失败时位图从决策段重建、缺失只来自留尾截断：retrieve 段按留尾后的
    位图裁剪，external_tokens 与截断后位图一致，不把留尾块并回取回口径。
    """
    hashes = _hashes(4)
    response = _response([])
    segment = response.segments.add(
        start_block=0, block_count=4, action=decision_pb2.SEGMENT_ACTION_RETRIEVE
    )
    segment.deadline_ms = 6000
    segment.layer = "remote"

    def call(request, timeout):
        return response

    _arm_hub(hub, FailingLookup())
    connector = _make_connector(
        FailingLookup(), decision=DecisionClient(call, scope=SCOPE), clock=lambda: 0
    )
    request = SimpleNamespace(request_id="r1", block_hashes=hashes, num_tokens=10)

    external, _ = connector.get_num_new_matched_tokens(request, 0)

    # 留尾：10 token 按 (remaining-1)//block_size = 2 块截断，尾块留给本地。
    assert external == 2 * BLOCK_SIZE
    binding = connector._bindings["r1"]
    assert resident_block_numbers(binding.bitmap) == (0, 1)
    assert tuple(
        (seg.start_block, seg.block_count) for seg in binding.segments
    ) == ((0, 2),)

def test_miss_blocks_sent_as_segments_and_remote_segment_binds(hub):
    """位图 miss 块以单块段随查询发出，决策跨机段下发后绑定生效（D303）。

    块 2、3 被 sink 下沉远端：本机扫描位图只含块 0、1，miss 段 (2,1)、(3,1)
    随查询发出；决策返回覆盖全部 4 块的 retrieve remote 段后，绑定位图置位
    段块、external_tokens 与段块数一致。
    """
    hashes = _hashes(4)
    hit = {hashes[index].hex() for index in (0, 1)}
    response = _response([])
    segment = response.segments.add(
        start_block=0, block_count=4, action=decision_pb2.SEGMENT_ACTION_RETRIEVE
    )
    segment.deadline_ms = 6000
    segment.layer = "remote"
    queries = []

    def call(request, timeout):
        queries.append(request)
        return response

    _arm_hub(hub, FakeLookup(hit))
    connector = _make_connector(
        FakeLookup(hit), decision=DecisionClient(call, scope=SCOPE), clock=lambda: 0
    )

    external, _ = connector.get_num_new_matched_tokens(_real_request("r1", hashes), 0)

    # 驻留段 (0,2) 与 miss 段 (2,1)、(3,1) 都随查询发出。
    assert tuple(
        (segment.start_block, segment.block_count) for segment in queries[0].segments
    ) == ((0, 2), (2, 1), (3, 1))
    assert external == 4 * BLOCK_SIZE
    binding = connector._bindings["r1"]
    assert tuple(
        (seg.start_block, seg.block_count, seg.action) for seg in binding.segments
    ) == ((0, 4, "retrieve"),)
    assert resident_block_numbers(binding.bitmap) == (0, 1, 2, 3)
    assert binding.block_deadlines == (6000, 6000, 6000, 6000)


def test_tail_cut_blocks_not_sent_as_miss_segments(hub):
    """留尾截断块不追加 miss 段（D303、D139）。

    全部 4 块本机驻留，留尾截断把块 2、3 清零（尾块交本地 prefill）：截断后
    miss 但属故意不取，查询只带驻留段 (0,2)，决策不给截断块下发取回段。
    """
    hashes = _hashes(4)
    found = {block_hash.hex() for block_hash in hashes}
    response = _response([])
    segment = response.segments.add(
        start_block=0, block_count=2, action=decision_pb2.SEGMENT_ACTION_RETRIEVE
    )
    segment.deadline_ms = 6000
    segment.layer = "local"
    queries = []

    def call(request, timeout):
        queries.append(request)
        return response

    _arm_hub(hub, FakeLookup(found))
    connector = _make_connector(
        FakeLookup(found), decision=DecisionClient(call, scope=SCOPE), clock=lambda: 0
    )
    request = SimpleNamespace(request_id="r1", block_hashes=hashes, num_tokens=10)

    external, _ = connector.get_num_new_matched_tokens(request, 0)

    assert tuple(
        (segment.start_block, segment.block_count) for segment in queries[0].segments
    ) == ((0, 2),)
    assert external == 2 * BLOCK_SIZE
    binding = connector._bindings["r1"]
    assert resident_block_numbers(binding.bitmap) == (0, 1)
