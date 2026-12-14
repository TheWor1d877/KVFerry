"""KV 写块通路的上传客户端与上传池（D141、D144、D145、R103、R104）。

上传走 BlockStore 服务既有 PutBlock 方法，channel 用 unary_unary 构建，发送
消息上限 64 MiB（D144）。上传池在独立线程池执行读块与上传，submit 提交后即
返回（R104），收尾（成功与失败皆收尾）集合经 take_finished 回报（D145）。
单块上传失败记 warn 日志后放弃该块，同一请求剩余块继续上传，不做重试
（D144、R103）。
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import grpc

from . import storage_pb2
from .config import build_storage_channel
from .layout import BlockKeyScope, require_scope

logger = logging.getLogger(__name__)

# vLLM 实际缓存块可达 7340032 字节，超过 gRPC 默认 4 MiB 消息上限（D144）。
MAX_PUT_MESSAGE_BYTES = 64 * 1024 * 1024


@dataclass(frozen=True)
class KVSpec:
    """PutBlock 请求的口径四项（D44、D143）。"""

    block_bytes: int
    kv_precision: str
    bytes_per_token: int
    alignment_pad: int


def build_channel(address: str) -> grpc.Channel:
    """按 D144 构造 PutBlock 通道：发送与接收消息上限 64 MiB。"""
    return build_storage_channel(address, None)


class GrpcPutBlockClient:
    """基于 gRPC channel 的 PutBlock 客户端（D144），call 可注入便于测试。

    scope 是本实例的块键两段（D312）：写块请求按它逐块展开三段键出网；
    未装配即缺三段键，请求拒绝出网。
    """

    def __init__(
        self,
        channel: grpc.Channel,
        timeout_ms: int = 5000,
        call: Callable[..., object] | None = None,
        metadata: Sequence[tuple[str, str]] | None = None,
        scope: BlockKeyScope | None = None,
    ) -> None:
        self._timeout = timeout_ms / 1000.0
        self._metadata = tuple(metadata or ())
        self._scope = scope
        if call is not None:
            self._stub = call
        else:
            self._stub = channel.unary_unary(
                "/kvferry.storage.v1.BlockStore/PutBlock",
                request_serializer=storage_pb2.PutBlockRequest.SerializeToString,
                response_deserializer=storage_pb2.PutBlockResponse.FromString,
            )

    def put(self, node_id: str, block_hash: str, spec: KVSpec, data: bytes) -> bool:
        """上传一个块；RPC 失败记 warn 返回 false，不抛错不重试（D144）。"""
        scope = require_scope(self._scope, "put_block")
        request = storage_pb2.PutBlockRequest(
            node_id=node_id,
            spec=storage_pb2.KVSpec(
                block_bytes=spec.block_bytes,
                kv_precision=spec.kv_precision,
                bytes_per_token=spec.bytes_per_token,
                alignment_pad=spec.alignment_pad,
            ),
            block_data=data,
            pin=False,
            block_key=scope.key(block_hash).to_proto(),
        )
        try:
            if self._metadata:
                self._stub(request, timeout=self._timeout, metadata=self._metadata)
            else:
                self._stub(request, timeout=self._timeout)
        except grpc.RpcError:
            logger.warning(
                "kvferry put rpc block_id=%s bytes=%d result=rpc_error",
                block_hash,
                len(data),
            )
            return False
        return True


class SaveUploader:
    """保存上传池（R104）：独立线程池执行读块与上传，提交后即返回。

    收尾（成功与失败皆收尾）的请求 id 进完成集合，take_finished 取走
    （D145）。任务体异常按失败收尾，请求 id 恒进完成集合，delay_free 块
    不滞留（D142、R103）。
    """

    def __init__(
        self, put: Callable[[str, str, bytes], bool], concurrency: int = 2
    ) -> None:
        """put(request_id, block_hash, data) -> bool 由 connector 提供，内含
        node_id、口径与单块打点。"""
        self._put = put
        self._pool = ThreadPoolExecutor(
            max_workers=max(1, concurrency), thread_name_prefix="kvferry-save"
        )
        self._finished: set[str] = set()
        self._lock = threading.Lock()
        self._closed = False

    def submit(
        self,
        request_id: str,
        blocks: Sequence[tuple[str, int]],
        reader: Callable[[int], bytes | None],
    ) -> bool:
        """提交一个请求的上传任务：blocks 为（哈希，槽位）序列，reader 按槽位
        返回块字节。池已关闭时任务按收尾处理返回 false，其余返回 true。"""
        with self._lock:
            if self._closed:
                self._finished.add(request_id)
                return False
        self._pool.submit(self._execute, request_id, tuple(blocks), reader)
        return True

    def take_finished(self) -> set[str]:
        """取走已收尾的请求 id 集合（D145）。"""
        with self._lock:
            done = set(self._finished)
            self._finished.clear()
        return done

    def shutdown(self) -> None:
        """停线程池：等在飞任务收尾，后续提交按收尾处理。"""
        with self._lock:
            self._closed = True
        self._pool.shutdown(wait=True)

    def _execute(
        self,
        request_id: str,
        blocks: tuple[tuple[str, int], ...],
        reader: Callable[[int], bytes | None],
    ) -> None:
        ok = 0
        failed = 0
        started = time.monotonic_ns()
        try:
            for block_hash, slot in blocks:
                data = reader(slot)
                if data is None:
                    failed += 1
                    logger.warning(
                        "kvferry save read request_id=%s block_id=%s result=read_failed",
                        request_id,
                        block_hash,
                    )
                    continue
                if self._put(request_id, block_hash, data):
                    ok += 1
                else:
                    failed += 1
        except Exception as exc:  # 不收尾会滞留 delay_free 块（D142）。
            logger.warning(
                "kvferry save task request_id=%s result=task_error error=%s",
                request_id,
                type(exc).__name__,
            )
        duration_ms = (time.monotonic_ns() - started) // 1_000_000
        logger.info(
            "kvferry save finalize request_id=%s ok=%d failed=%d duration_ms=%d",
            request_id,
            ok,
            failed,
            duration_ms,
        )
        with self._lock:
            self._finished.add(request_id)
