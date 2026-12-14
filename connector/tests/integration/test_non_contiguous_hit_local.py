"""非连续命中本地集成测试（D262、D264、D265、D266、D267）。

查询响应、传输完成与时钟全部注入，CPU 上跑通段级链路：段裁决解析 → 段准入
预留 → 段完成/失败 → 段装配计划与回退。不连 gRPC、不写 HBM、不起 vLLM。
"""

import grpc

from kvferry_connector import decision_pb2
from kvferry_connector.assembly import (
    FailureReason,
    plan_non_contiguous_assembly,
)
from kvferry_connector.buffer import PinnedPool
from kvferry_connector.config import TransferConfig
from kvferry_connector.decision import (
    ACTION_RECOMPUTE,
    ACTION_RETRIEVE,
    DecisionClient,
)
from kvferry_connector.layout import BlockKeyScope
from kvferry_connector.scheduler import (
    Scheduler,
    SegmentDoneEvent,
)
from kvferry_connector.state import BlockTable

BLOCK_BYTES = 4096

# 块键两段（D312）：决策查询按它与 prefix_hashes 同序补齐三段键。
SCOPE = BlockKeyScope("0123456789abcdef", (0, 0, 0))


class FakeClock:
    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


class FakeCall:
    def __init__(self, response=None, error=None) -> None:
        self.response = response
        self.error = error
        self.requests: list = []

    def __call__(self, request, timeout):
        self.requests.append(request)
        if self.error is not None:
            raise self.error
        return self.response


class DeadlineExceeded(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.DEADLINE_EXCEEDED


def _hit_result():
    """上游非连续命中结果（D262、D264）：块 0-1 取回、块 2-3 重算、块 4 缺。"""
    bitmap = bytes([0b00110011])  # 块 0、1、4、5 驻留
    return {
        "request_id": "req-1",
        "bitmap": bitmap,
        "bitmap_blocks": 8,
        "bitmap_version": 11,
        "start_block": 0,
        "block_size": 16,
        "resident_segments": [
            {
                "start_block": 0,
                "block_count": 2,
                "action": "retrieve",
                "deadline_ms": 900,
            },
            {
                "start_block": 2,
                "block_count": 2,
                "action": "recompute",
                "deadline_ms": 0,
            },
            {
                "start_block": 4,
                "block_count": 2,
                "action": "retrieve",
                "deadline_ms": 1200,
            },
        ],
        "missing_segments": [
            {"start_block": 6, "block_count": 2, "action": "recompute", "deadline_ms": 0}
        ],
    }


def _response(hit):
    response = decision_pb2.DecisionQueryResponse(
        action=decision_pb2.DECISION_ACTION_RETRIEVE, hit_depth=8
    )
    for seg in hit["resident_segments"]:
        response.segments.add(
            start_block=seg["start_block"],
            block_count=seg["block_count"],
            action=(
                decision_pb2.SEGMENT_ACTION_RETRIEVE
                if seg["action"] == "retrieve"
                else decision_pb2.SEGMENT_ACTION_RECOMPUTE
            ),
            deadline_ms=seg["deadline_ms"],
            layer="local" if seg["action"] == "retrieve" else "",
            bitmap_version=hit["bitmap_version"],
        )
    return response


def _make_scheduler():
    clock = FakeClock(1000)
    buffer = PinnedPool(8 * BLOCK_BYTES, BLOCK_BYTES)
    sent: list = []
    table = BlockTable()
    sched = Scheduler(
        TransferConfig(),
        table,
        buffer,
        clock,
        lambda batch: sent.extend(batch),
        lambda event: None,
        lambda event: None,
        8,
    )
    return sched, clock, sent


def test_non_contiguous_hit_retrieves_resident_segments_and_falls_back_missing():
    """段链路：段动作解析、只预留取回段、段完成释放、缺段按段回退（D264-D267）。"""
    hit = _hit_result()
    outcome = DecisionClient(FakeCall(_response(hit)), scope=SCOPE).query(
        prefix_hashes=[f"h{i}" for i in range(8)],
        queue_length=0,
        hit_bitmap=hit["bitmap"],
        bitmap_blocks=hit["bitmap_blocks"],
        bitmap_version=hit["bitmap_version"],
        segments=hit["resident_segments"],
    )
    assert outcome.action == ACTION_RETRIEVE
    assert [(s.start_block, s.block_count, s.action) for s in outcome.segments] == [
        (0, 2, "retrieve"),
        (2, 2, "recompute"),
        (4, 2, "retrieve"),
    ]
    assert outcome.segments[0].deadline_ms == 900
    assert outcome.segments[0].bitmap_version == 11

    sched, clock, _ = _make_scheduler()
    reservation = sched.reserve_segments(
        hit["request_id"], outcome.segments, BLOCK_BYTES
    )
    assert [s.start_block for s in reservation.segments] == [0, 4]
    assert reservation.reserved_bytes == 4 * BLOCK_BYTES
    assert reservation.deadline_ms == 900

    clock.advance(100)
    sched.on_segment_done(
        SegmentDoneEvent(
            request_id=hit["request_id"],
            start_block=0,
            block_count=2,
            result="ok",
            completed_blocks=frozenset({0, 1}),
            transferred_bytes=2 * BLOCK_BYTES,
            bitmap_version=11,
            deadline_ms=900,
            completed_ms=1100,
        )
    )
    assert sched.reservation_of(hit["request_id"]).reserved_bytes == 2 * BLOCK_BYTES

    sched.on_segment_done(
        SegmentDoneEvent(
            request_id=hit["request_id"],
            start_block=4,
            block_count=2,
            result="failed",
            failed_blocks=frozenset({4, 5}),
            bitmap_version=11,
            deadline_ms=1200,
            completed_ms=1250,
            reason="deadline_expired",
        )
    )
    completed, failed = sched.segment_progress(hit["request_id"])
    assert completed == frozenset({0, 1})
    assert failed == frozenset({4, 5})
    assert sched.recompute_blocks(hit["request_id"]) == frozenset({4, 5})
    assert sched.reservation_of(hit["request_id"]).state == "released"

    plan = plan_non_contiguous_assembly(
        hit["resident_segments"],
        {0, 1},
        bitmap=hit["bitmap"],
        bitmap_blocks=hit["bitmap_blocks"],
        input_blocks=[0, 1, 4, 5],
        bitmap_version=hit["bitmap_version"],
    )
    assert plan.fallback is not None
    assert plan.fallback.scope == "segment"
    assert [f.start_block for f in plan.fallback.failed] == [4]
    assert plan.fallback.failed[0].reason == FailureReason.ASSEMBLY_MISSING_SEGMENT
    assert [s.start_block for s in plan.fallback.retained] == [0]


def test_non_contiguous_hit_timeout_falls_back_whole_request():
    """查询超时整请求回退重算（D264、D267）：不预留、不装配，已取回集合为空。"""
    hit = _hit_result()
    outcome = DecisionClient(FakeCall(error=DeadlineExceeded()), scope=SCOPE).query(
        prefix_hashes=[f"h{i}" for i in range(8)],
        queue_length=0,
        hit_bitmap=hit["bitmap"],
        bitmap_blocks=hit["bitmap_blocks"],
        bitmap_version=hit["bitmap_version"],
        segments=hit["resident_segments"],
    )
    assert outcome.action == ACTION_RECOMPUTE
    assert outcome.segments == ()

    sched, _, _ = _make_scheduler()
    assert sched.reserve_segments(hit["request_id"], outcome.segments, BLOCK_BYTES).segments == ()

    plan = plan_non_contiguous_assembly(
        hit["resident_segments"],
        set(),
        bitmap=hit["bitmap"],
        bitmap_blocks=hit["bitmap_blocks"],
        input_blocks=[0, 1, 4, 5],
    )
    assert plan.fallback is not None
    assert plan.fallback.scope == "request"
