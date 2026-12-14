import grpc
import pytest

from kvferry_connector import storage_pb2
from kvferry_connector.layout import BlockKeyScope, LayoutError, LayoutMismatchError
from kvferry_connector.lookup import (
    GrpcLookupClient,
    LookupClient,
    LookupResult,
    apply_results,
)

# 块键两段（D312）：查询、回源与回写的请求都按它展开三段键。
SCOPE = BlockKeyScope("0123456789abcdef", (0, 0, 2))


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
                block_key=SCOPE.key("a").to_proto(),
                found=True,
                segment_offset=64,
                block_bytes=256,
                mem_addr=0x2000,
                rkey=9,
                source_crc=0x1A2B3C4D,
            ),
            storage_pb2.LookupEntry(block_key=SCOPE.key("b").to_proto()),
        ]
    )
    results = GrpcLookupClient(_FakeChannel(response), scope=SCOPE).lookup(["a", "b"])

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
                block_key=SCOPE.key("a").to_proto(),
                found=True,
                segment_offset=64,
                block_bytes=256,
                source_crc=0x1A2B3C4D,
                segment_path="/data/segments/seg-7.bin",
            ),
            storage_pb2.LookupEntry(block_key=SCOPE.key("b").to_proto()),
        ]
    )
    results = GrpcLookupClient(_FakeChannel(response), scope=SCOPE).lookup(["a", "b"])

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
        entries=[storage_pb2.LookupEntry(block_key=SCOPE.key("a").to_proto(), found=True)]
    )
    calls = []
    GrpcLookupClient(
        _RecordingChannel(response, calls),
        metadata=(("authorization", "Bearer token-a"),),
        scope=SCOPE,
    ).lookup(["a"])
    assert calls[-1] == (("authorization", "Bearer token-a"),)

    GrpcLookupClient(_RecordingChannel(response, calls), scope=SCOPE).lookup(["a"])
    assert calls[-1] is None


class _RequestRecordingChannel:
    """记录请求消息的 channel 桩（D312 三段键断言用）。"""

    def __init__(self, response) -> None:
        self._response = response
        self.requests: list = []

    def unary_unary(self, method, request_serializer=None, response_deserializer=None):
        requests = self.requests
        response = self._response

        class _Stub:
            def __call__(self, request, timeout=None, metadata=None):
                requests.append(request)
                return response

        return _Stub()


def test_lookup_request_carries_only_block_keys():
    """查询请求的块标识只有三段键一条来源（D312），按块数逐块展开。"""
    channel = _RequestRecordingChannel(storage_pb2.LookupBlocksResponse())
    GrpcLookupClient(channel, scope=SCOPE).lookup(["a", "b"])

    request = channel.requests[-1]
    assert len(request.block_keys) == 2
    assert [
        (key.layout_id, key.shard_id.pp_rank, key.shard_id.dcp_rank,
         key.shard_id.tp_rank, key.block_hash)
        for key in request.block_keys
    ] == [
        (SCOPE.layout_id, 0, 0, 2, "a"),
        (SCOPE.layout_id, 0, 0, 2, "b"),
    ]


def test_lookup_rejects_request_without_layout():
    """布局未推导时缺三段键，查询拒绝出网，不回退裸哈希（D312）。"""
    channel = _RequestRecordingChannel(storage_pb2.LookupBlocksResponse())

    with pytest.raises(LayoutError):
        GrpcLookupClient(channel).lookup(["a"])
    assert channel.requests == []


def test_lookup_response_with_foreign_layout_is_rejected():
    """响应块键布局与本实例不一致按错误拒绝，不静默跳过（D312）。"""
    foreign = storage_pb2.BlockKey(
        layout_id="ffffffffffffffff",
        shard_id=storage_pb2.ShardId(pp_rank=0, dcp_rank=0, tp_rank=2),
        block_hash="a",
    )
    response = storage_pb2.LookupBlocksResponse(
        entries=[
            storage_pb2.LookupEntry(block_key=foreign, found=True)
        ]
    )

    with pytest.raises(LayoutMismatchError):
        GrpcLookupClient(_FakeChannel(response), scope=SCOPE).lookup(["a"])


def test_put_block_request_carries_only_block_key():
    """回写请求的块标识只有三段键一条来源（D312），不再发裸哈希字段。"""
    channel = _RequestRecordingChannel(storage_pb2.PutBlockResponse())
    client = GrpcLookupClient(channel, scope=SCOPE)

    assert client.put_block(
        "node-1", "a", b"payload", storage_pb2.KVSpec(block_bytes=64)
    )
    request = channel.requests[-1]
    assert "block_hash" not in {field.name for field in request.DESCRIPTOR.fields}
    assert request.node_id == "node-1"
    assert request.block_key.block_hash == "a"
    assert request.block_key.layout_id == SCOPE.layout_id
    assert request.block_key.shard_id.tp_rank == 2


# 分片布局（D312）：一个逻辑块覆盖两片，查询按块序把每块展开成全部分片。
SHARD_SCOPE = BlockKeyScope(
    "0123456789abcdef", (0, 0, 0), ((0, 0, 0), (0, 0, 1))
)


def _shard_entry(
    block_hash,
    shard,
    *,
    found=True,
    segment_offset=0,
    block_bytes=1024,
    source_crc=0,
    shard_scope=SHARD_SCOPE,
):
    return storage_pb2.LookupEntry(
        block_key=shard_scope.key_of(shard, block_hash).to_proto(),
        found=found,
        segment_offset=segment_offset,
        block_bytes=block_bytes,
        source_crc=source_crc,
    )


def test_lookup_request_expands_each_block_into_layout_shards():
    """查询请求按块序展开全部分片块键（D312）：条数为块数乘分片数。"""
    channel = _RequestRecordingChannel(storage_pb2.LookupBlocksResponse())
    GrpcLookupClient(channel, scope=SHARD_SCOPE).lookup(["a", "b"])

    request = channel.requests[-1]
    assert [
        (key.block_hash, key.shard_id.tp_rank) for key in request.block_keys
    ] == [("a", 0), ("a", 1), ("b", 0), ("b", 1)]


def test_lookup_hit_requires_every_shard_and_keeps_shard_offsets():
    """全分片命中才算命中（D312）：逐分片偏移与来源各自保留，标量字段取
    首个分片。"""
    response = storage_pb2.LookupBlocksResponse(
        entries=[
            _shard_entry("a", (0, 0, 0), segment_offset=0, source_crc=0x11),
            _shard_entry("a", (0, 0, 1), segment_offset=1024, source_crc=0x22),
        ]
    )
    results = GrpcLookupClient(_FakeChannel(response), scope=SHARD_SCOPE).lookup(["a"])

    assert results[0].found is True
    assert [
        (shard.shard_id, shard.segment_offset, shard.source_crc)
        for shard in results[0].shards
    ] == [
        ((0, 0, 0), 0, 0x11),
        ((0, 0, 1), 1024, 0x22),
    ]
    assert results[0].segment_offset == 0
    assert results[0].block_bytes == 1024


def test_lookup_misses_block_when_one_shard_entry_is_gone():
    """删掉一片的响应条目即整块未命中（D312）：缺条目按未命中补位，不按已
    命中的分片放行部分字节。"""
    response = storage_pb2.LookupBlocksResponse(
        entries=[_shard_entry("a", (0, 0, 0), segment_offset=0)]
    )
    results = GrpcLookupClient(_FakeChannel(response), scope=SHARD_SCOPE).lookup(["a"])

    assert results[0].found is False
    assert [(shard.shard_id, shard.found) for shard in results[0].shards] == [
        ((0, 0, 0), True),
        ((0, 0, 1), False),
    ]


def test_lookup_misses_block_when_one_shard_reports_not_found():
    """某一片显式未命中同样按整块未命中处理（D312）。"""
    response = storage_pb2.LookupBlocksResponse(
        entries=[
            _shard_entry("a", (0, 0, 0)),
            _shard_entry("a", (0, 0, 1), found=False),
        ]
    )
    results = GrpcLookupClient(_FakeChannel(response), scope=SHARD_SCOPE).lookup(["a"])

    assert results[0].found is False
    assert [shard.found for shard in results[0].shards] == [True, False]
