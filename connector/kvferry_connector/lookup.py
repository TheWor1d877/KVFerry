"""控制面批量查询客户端（D57）。

一次请求的全部块哈希经一次 LookupBlocks 调用拿回段偏移与长度。查询超时整次按
未命中处理，不逐块重查；结果按响应顺序交给调用方，本模块不持有块状态。
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass

import grpc

from . import storage_pb2
from .layout import BlockKey, BlockKeyScope, LayoutMismatchError, require_scope

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ShardLookup:
    """一个逻辑块在某一分片上的查询结果。

    分片块的字节只覆盖该引擎秩持有的部分，``block_bytes`` 是这一部分的长度；
    一个逻辑块的字节总量是全部分片之和。
    """

    shard_id: tuple[int, int, int]
    found: bool
    segment_offset: int = 0
    block_bytes: int = 0
    mem_addr: int = 0
    rkey: int = 0
    source_crc: int | None = None
    segment_path: str = ""


@dataclass(frozen=True)
class LookupResult:
    """单块查询结果；未命中时偏移与长度为零（D57）。

    RDMA 路径命中项另携注册内存地址与 rkey，暂存完成才回地址（D184）；
    source_crc 是随地址交换捎带的源端 CRC（D200），主机中转档在落点完成时对
    整块比对一次，直落显存档 CPU 不接触数据不做整块比对，链路层 CRC 兜底
    （R118）。segment_path 是直读命中项的段文件路径（D246），非直读定档或
    开关关闭时不携带（空串），登记侧据此按块选面。

    ``found`` 表示该逻辑块的全部分片都命中；``shards`` 按布局分片集顺序给出
    逐分片的偏移与长度，单分片布局下与 ``block_hash`` 一项等价。标量字段取
    首个分片的值，供按块计量的调用点使用。
    """

    block_hash: str
    found: bool
    segment_offset: int = 0
    block_bytes: int = 0
    mem_addr: int = 0
    rkey: int = 0
    source_crc: int | None = None
    segment_path: str = ""
    shards: tuple[ShardLookup, ...] = ()


class LookupClient:
    """批量查询客户端，call 可注入，便于测试与替换传输层。"""

    def __init__(
        self,
        call: Callable[[list[str], float], list[LookupResult]],
        timeout_ms: int = 500,
    ) -> None:
        self._call = call
        self._timeout = timeout_ms / 1000.0

    def lookup(self, block_hashes: Sequence[str]) -> list[LookupResult]:
        hashes = list(block_hashes)
        # 空列表没有可查询的块，直接返回空结果，避免无意义往返。
        if not hashes:
            return []
        try:
            return list(self._call(hashes, self._timeout))
        except TimeoutError:
            # 整次超时按全未命中，调用方按未命中块改重算，不逐块重查（D57）。
            logger.warning(
                "lookup timed out, treat all as miss: blocks=%d", len(hashes)
            )
            return self._all_miss(hashes)
        except grpc.RpcError as exc:
            if exc.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                logger.warning(
                    "lookup deadline exceeded, treat all as miss: blocks=%d",
                    len(hashes),
                )
                return self._all_miss(hashes)
            raise

    @staticmethod
    def _all_miss(hashes: list[str]) -> list[LookupResult]:
        return [LookupResult(block_hash=h, found=False) for h in hashes]


def apply_results(
    results: Iterable[LookupResult],
    on_found: Callable[[LookupResult], None],
    on_missing: Callable[[LookupResult], None],
) -> None:
    """按结果顺序回填：命中与未命中各走一个回调，不建块状态表。"""
    for result in results:
        if result.found:
            on_found(result)
        else:
            on_missing(result)


class GrpcLookupClient(LookupClient):
    """基于 gRPC channel 的批量查询客户端。

    scope 是本实例的块键两段（布局指纹与分片，D312）：LookupBlocks、GetBlock
    与 PutBlock 的请求都按它逐块展开三段键，块标识只有这一个字段。未装配
    scope 说明布局没算出来，请求直接拒绝。
    """

    def __init__(
        self,
        channel: grpc.Channel,
        timeout_ms: int = 500,
        metadata: Sequence[tuple[str, str]] | None = None,
        scope: BlockKeyScope | None = None,
    ) -> None:
        self._metadata = tuple(metadata or ())
        self._scope = scope
        self._stub = channel.unary_unary(
            "/kvferry.storage.v1.BlockStore/LookupBlocks",
            request_serializer=storage_pb2.LookupBlocksRequest.SerializeToString,
            response_deserializer=storage_pb2.LookupBlocksResponse.FromString,
        )
        # 数据面回源双方法（D303）：GetBlock 按哈希寻址，本地 miss 时存储
        # 节点自动转远端环取回并落读缓存（D50/D51）；PutBlock 把回源字节
        # 写回本机段层，登记与帧面校验复用既有通路（D200 CRC 不绕过）。
        self._get_stub = channel.unary_unary(
            "/kvferry.storage.v1.BlockStore/GetBlock",
            request_serializer=storage_pb2.GetBlockRequest.SerializeToString,
            response_deserializer=storage_pb2.GetBlockResponse.FromString,
        )
        self._put_stub = channel.unary_unary(
            "/kvferry.storage.v1.BlockStore/PutBlock",
            request_serializer=storage_pb2.PutBlockRequest.SerializeToString,
            response_deserializer=storage_pb2.PutBlockResponse.FromString,
        )
        super().__init__(self._grpc_call, timeout_ms)

    def _grpc_call(self, block_hashes: list[str], timeout: float) -> list[LookupResult]:
        scope = require_scope(self._scope, "lookup")
        # 块标识只带三段键（D312），逐块展开布局全部分片：一次请求携带全部
        # 分片块键，一个逻辑块的命中要求它的每个分片都命中。
        request = storage_pb2.LookupBlocksRequest(
            block_keys=scope.shard_protos(block_hashes),
        )
        if self._metadata:
            response = self._stub(request, timeout=timeout, metadata=self._metadata)
        else:
            response = self._stub(request, timeout=timeout)
        entries = []
        for entry in response.entries:
            # 响应条目必须回带三段键（D312）：缺键即按错误拒绝，不静默跳过、
            # 不按裸哈希回落；布局段与本实例不一致同样拒绝挂载该块。
            if not entry.HasField("block_key"):
                raise LayoutMismatchError("lookup 响应缺块键：拒绝挂载")
            key = BlockKey.from_proto(entry.block_key)
            scope.check(key, "lookup 响应")
            entries.append(
                LookupResult(
                    block_hash=key.block_hash,
                    found=entry.found,
                    segment_offset=entry.segment_offset,
                    block_bytes=entry.block_bytes,
                    mem_addr=entry.mem_addr,
                    rkey=entry.rkey,
                    # proto3 整型零值不区分未携带：source_crc 为 0 按 None 上抛（D200）。
                    source_crc=entry.source_crc or None,
                    # proto3 字符串零值即空串：segment_path 空串表示未携带（D246），
                    # 登记侧按空串保守走帧面。
                    segment_path=entry.segment_path,
                    shards=(
                        ShardLookup(
                            shard_id=key.shard_id,
                            found=entry.found,
                            segment_offset=entry.segment_offset,
                            block_bytes=entry.block_bytes,
                            mem_addr=entry.mem_addr,
                            rkey=entry.rkey,
                            source_crc=entry.source_crc or None,
                            segment_path=entry.segment_path,
                        ),
                    ),
                )
            )
        if len(scope.shard_set) == 1:
            return entries
        return _aggregate_shards(entries, block_hashes, scope)

    def get_block(
        self,
        block_hash: str,
        timeout_ms: int = 5000,
        spec: storage_pb2.KVSpec | None = None,
    ) -> bytes | None:
        """GetBlock 单块拉取（D303）：失败或未命中返回 None，不抛错不重试。

        spec 是块口径声明（D44）：节点按请求 spec 与节点 spec 等值校验，空
        spec 与任何节点 spec 都不等值，调用方必须携带与节点同源的口径。"""
        scope = require_scope(self._scope, "get_block")
        request = storage_pb2.GetBlockRequest(
            spec=spec,
            block_key=scope.key(block_hash).to_proto(),
        )
        try:
            if self._metadata:
                response = self._get_stub(
                    request,
                    timeout=timeout_ms / 1000.0,
                    metadata=self._metadata,
                )
            else:
                response = self._get_stub(request, timeout=timeout_ms / 1000.0)
        except grpc.RpcError:
            return None
        # block_data 是 bytes 标量字段（proto3）：按属性取值，消息型 GetXxx
        # 访问器在标量字段上不存在（AttributeError 会被上层记成登记失败）。
        data = response.block_data
        return bytes(data) if data else None

    def put_block(
        self,
        node_id: str,
        block_hash: str,
        data: bytes,
        spec: storage_pb2.KVSpec,
        timeout_ms: int = 5000,
    ) -> bool:
        """PutBlock 单块回写段层（D303）：失败返回 False，不抛错不重试。"""
        scope = require_scope(self._scope, "put_block")
        request = storage_pb2.PutBlockRequest(
            node_id=node_id,
            spec=spec,
            block_data=data,
            pin=False,
            block_key=scope.key(block_hash).to_proto(),
        )
        try:
            if self._metadata:
                self._put_stub(
                    request, timeout=timeout_ms / 1000.0, metadata=self._metadata
                )
            else:
                self._put_stub(request, timeout=timeout_ms / 1000.0)
        except grpc.RpcError:
            return False
        return True


def _aggregate_shards(
    entries: Sequence[LookupResult],
    block_hashes: Sequence[str],
    scope: BlockKeyScope,
) -> list[LookupResult]:
    """把逐分片条目聚合回逐逻辑块结果，全分片命中才算命中。

    响应按块序回带全部分片；缺条目的分片按未命中处理，一个分片未命中即整块
    未命中。聚合结果与 ``block_hashes`` 同条同序。
    """
    shard_ids = tuple(scope.shard_set)
    by_hash: dict[str, dict[tuple[int, int, int], ShardLookup]] = {}
    for entry in entries:
        per_shard = by_hash.setdefault(entry.block_hash, {})
        for shard in entry.shards:
            per_shard[shard.shard_id] = shard
    results: list[LookupResult] = []
    for block_hash in block_hashes:
        per_shard = by_hash.get(block_hash, {})
        shards = tuple(
            per_shard.get(shard, ShardLookup(shard_id=shard, found=False))
            for shard in shard_ids
        )
        found = all(shard.found for shard in shards)
        first = shards[0] if shards else ShardLookup(shard_id=(0, 0, 0), found=False)
        results.append(
            LookupResult(
                block_hash=block_hash,
                found=found,
                segment_offset=first.segment_offset,
                block_bytes=first.block_bytes,
                mem_addr=first.mem_addr,
                rkey=first.rkey,
                source_crc=first.source_crc,
                segment_path=first.segment_path,
                shards=shards,
            )
        )
    return results
