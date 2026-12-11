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
    """单块查询结果；未命中时偏移与长度为零（D57）。

    RDMA 路径命中项另携注册内存地址与 rkey，暂存完成才回地址（D184）；
    source_crc 是随地址交换捎带的源端 CRC（D200），主机中转档在落点完成时对
    整块比对一次，直落显存档 CPU 不接触数据不做整块比对，链路层 CRC 兜底
    （R118）。segment_path 是直读命中项的段文件路径（D246），非直读定档或
    开关关闭时不携带（空串），登记侧据此按块选面。
    """

    block_hash: str
    found: bool
    segment_offset: int = 0
    block_bytes: int = 0
    mem_addr: int = 0
    rkey: int = 0
    source_crc: int | None = None
    segment_path: str = ""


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
    """基于 gRPC channel 的批量查询客户端。"""

    def __init__(
        self,
        channel: grpc.Channel,
        timeout_ms: int = 500,
        metadata: Sequence[tuple[str, str]] | None = None,
    ) -> None:
        self._metadata = tuple(metadata or ())
        self._stub = channel.unary_unary(
            "/kvferry.storage.v1.BlockStore/LookupBlocks",
            request_serializer=storage_pb2.LookupBlocksRequest.SerializeToString,
            response_deserializer=storage_pb2.LookupBlocksResponse.FromString,
        )
        super().__init__(self._grpc_call, timeout_ms)

    def _grpc_call(self, block_hashes: list[str], timeout: float) -> list[LookupResult]:
        request = storage_pb2.LookupBlocksRequest(block_hashes=block_hashes)
        if self._metadata:
            response = self._stub(request, timeout=timeout, metadata=self._metadata)
        else:
            response = self._stub(request, timeout=timeout)
        return [
            LookupResult(
                block_hash=entry.block_hash,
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
            )
            for entry in response.entries
        ]
