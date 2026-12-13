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

    def get_block(
        self,
        block_hash: str,
        timeout_ms: int = 5000,
        spec: storage_pb2.KVSpec | None = None,
    ) -> bytes | None:
        """GetBlock 单块拉取（D303）：失败或未命中返回 None，不抛错不重试。

        spec 是块口径声明（D44）：节点按请求 spec 与节点 spec 等值校验，空
        spec 与任何节点 spec 都不等值，调用方必须携带与节点同源的口径。"""
        request = storage_pb2.GetBlockRequest(block_hash=block_hash, spec=spec)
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
        request = storage_pb2.PutBlockRequest(
            node_id=node_id,
            block_hash=block_hash,
            spec=spec,
            block_data=data,
            pin=False,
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
