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

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class LookupResult:
    """单块查询结果；未命中时偏移与长度为零（D57）。"""

    block_hash: str
    found: bool
    segment_offset: int = 0
    block_bytes: int = 0


class LookupClient:
    """批量查询客户端，call 可注入，便于测试与替换传输层。"""

    def __init__(self, call: Callable[[list[str], float], list[LookupResult]], timeout_ms: int = 500) -> None:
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
            logger.warning("lookup timed out, treat all as miss: blocks=%d", len(hashes))
            return self._all_miss(hashes)
        except grpc.RpcError as exc:
            if exc.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                logger.warning("lookup deadline exceeded, treat all as miss: blocks=%d", len(hashes))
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
    """基于 gRPC channel 的批量查询客户端。"""

    def __init__(self, channel: grpc.Channel, timeout_ms: int = 500) -> None:
        self._stub = channel.unary_unary(
            "/kvferry.storage.v1.BlockStore/LookupBlocks",
            request_serializer=storage_pb2.LookupBlocksRequest.SerializeToString,
            response_deserializer=storage_pb2.LookupBlocksResponse.FromString,
        )
        super().__init__(self._grpc_call, timeout_ms)

    def _grpc_call(self, block_hashes: list[str], timeout: float) -> list[LookupResult]:
        request = storage_pb2.LookupBlocksRequest(block_hashes=block_hashes)
        response = self._stub(request, timeout=timeout)
        return [
            LookupResult(
                block_hash=entry.block_hash,
                found=entry.found,
                segment_offset=entry.segment_offset,
                block_bytes=entry.block_bytes,
            )
            for entry in response.entries
        ]