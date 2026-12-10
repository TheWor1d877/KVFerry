import grpc

from kvferry_connector import storage_pb2
from kvferry_connector.lookup import (
    GrpcLookupClient,
    LookupClient,
    LookupResult,
    apply_results,
)


class _DeadlineExceeded(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.DEADLINE_EXCEEDED


class _FakeUnaryStub:
    """unary_unary 桩：忽略序列化配置，直接返回预造响应。"""

    def __init__(self, response):
        self._response = response

    def __call__(self, request, timeout=None):
        return self._response


class _FakeChannel:
    """grpc.Channel 桩：unary_unary 返回预造响应桩。"""

    def __init__(self, response):
        self._response = response

    def unary_unary(self, method, request_serializer=None, response_deserializer=None):
        return _FakeUnaryStub(self._response)


def test_partial_hit_keeps_order_and_callbacks():
    calls = []

    def call(block_hashes, timeout):
        calls.append((list(block_hashes), timeout))
        table = {
            "a": LookupResult("a", True, 100, 64),
            "c": LookupResult("c", True, 300, 64),
        }
        return [table.get(h, LookupResult(h, False)) for h in block_hashes]

    client = LookupClient(call)
    results = client.lookup(["a", "b", "c"])

    assert [r.block_hash for r in results] == ["a", "b", "c"]
    assert [r.found for r in results] == [True, False, True]
    assert calls == [(["a", "b", "c"], 0.5)]

    found = []
    missing = []
    apply_results(results, found.append, missing.append)

    assert [r.block_hash for r in found] == ["a", "c"]
    assert [r.block_hash for r in missing] == ["b"]
    assert found[0].segment_offset == 100
    assert found[1].segment_offset == 300
    assert missing[0].segment_offset == 0 and missing[0].block_bytes == 0


def test_timeout_treats_all_as_miss_and_calls_once():
    calls = 0

    def call(block_hashes, timeout):
        nonlocal calls
        calls += 1
        raise TimeoutError("deadline exceeded")

    results = LookupClient(call).lookup(["a", "b"])

    assert calls == 1
    assert [
        (r.block_hash, r.found, r.segment_offset, r.block_bytes) for r in results
    ] == [
        ("a", False, 0, 0),
        ("b", False, 0, 0),
    ]


def test_grpc_deadline_exceeded_treats_all_as_miss():
    calls = 0

    def call(block_hashes, timeout):
        nonlocal calls
        calls += 1
        raise _DeadlineExceeded()

    results = LookupClient(call).lookup(["a"])

    assert calls == 1
    assert [(r.block_hash, r.found) for r in results] == [("a", False)]


def test_all_missing():
    def call(block_hashes, timeout):
        return [LookupResult(h, False) for h in block_hashes]

    results = LookupClient(call).lookup(["x", "y"])

    assert [r.block_hash for r in results] == ["x", "y"]
    assert all(not r.found for r in results)


def test_empty_list_returns_empty_without_calling():
    calls = []

    def call(block_hashes, timeout):
        calls.append(block_hashes)
        return []

    assert LookupClient(call).lookup([]) == []
    assert calls == []


def test_grpc_lookup_reads_source_crc_from_entry():
    """gRPC 应答的 source_crc 透传进结果；零值按未携带处理（D200）。"""
    response = storage_pb2.LookupBlocksResponse(
        entries=[
            storage_pb2.LookupEntry(
                block_hash="a",
                found=True,
                segment_offset=64,
                block_bytes=256,
                mem_addr=0x2000,
                rkey=9,
                source_crc=0x1A2B3C4D,
            ),
            storage_pb2.LookupEntry(block_hash="b"),
        ]
    )
    results = GrpcLookupClient(_FakeChannel(response)).lookup(["a", "b"])

    assert results[0].found
    assert results[0].mem_addr == 0x2000 and results[0].rkey == 9
    assert results[0].source_crc == 0x1A2B3C4D
    assert results[1].found is False
    assert results[1].source_crc is None


def test_grpc_lookup_reads_segment_path_from_entry():
    """直读命中项回传段文件路径（D246）：非直读定档不携带（空串），登记侧
    据此按块选面。"""
    response = storage_pb2.LookupBlocksResponse(
        entries=[
            storage_pb2.LookupEntry(
                block_hash="a",
                found=True,
                segment_offset=64,
                block_bytes=256,
                source_crc=0x1A2B3C4D,
                segment_path="/data/segments/seg-7.bin",
            ),
            storage_pb2.LookupEntry(block_hash="b"),
        ]
    )
    results = GrpcLookupClient(_FakeChannel(response)).lookup(["a", "b"])

    assert results[0].segment_path == "/data/segments/seg-7.bin"
    assert results[0].source_crc == 0x1A2B3C4D
    assert results[1].segment_path == ""
    assert results[1].source_crc is None


def test_lookup_result_defaults_keep_frame_path():
    """LookupResult 缺省形态（D246）：segment_path 空串与 source_crc None 时
    登记侧按既有帧面记账，不误入直连面。"""
    result = LookupResult("a", True, 100, 64)

    assert result.segment_path == ""
    assert result.source_crc is None


class _RecordingStub:
    def __init__(self, response, calls):
        self._response = response
        self._calls = calls

    def __call__(self, request, timeout=None, metadata=None):
        self._calls.append(metadata)
        return self._response


class _RecordingChannel:
    def __init__(self, response, calls):
        self._response = response
        self._calls = calls

    def unary_unary(self, method, request_serializer=None, response_deserializer=None):
        return _RecordingStub(self._response, self._calls)


def test_grpc_lookup_attaches_token_metadata():
    """存储查询附 token metadata（D283）：有 token 带 Bearer 头，无 token 不带。"""
    response = storage_pb2.LookupBlocksResponse(
        entries=[storage_pb2.LookupEntry(block_hash="a", found=True)]
    )
    calls = []
    GrpcLookupClient(
        _RecordingChannel(response, calls),
        metadata=(("authorization", "Bearer token-a"),),
    ).lookup(["a"])
    assert calls[-1] == (("authorization", "Bearer token-a"),)

    GrpcLookupClient(_RecordingChannel(response, calls)).lookup(["a"])
    assert calls[-1] is None
