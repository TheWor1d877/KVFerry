"""决策查询客户端（D67/D68/D69/R58/D125/D126）。

无状态客户端：迟滞表、退回窗口与决策记录都在决策服务进程内，本模块只做请求
组装、响应解析与超时降级。上一次回调耗时留在实例内随下一请求携带（D67、D75），
滞后一拍：请求携带的是上一拍测得的耗时。

decision_pb2 生成：protoc -I storage/api -I decision/api
--python_out=connector/kvferry_connector storage/api/storage.proto
decision/api/decision.proto，与 storage_pb2 同口径；生成后把 decision_pb2 的
storage_pb2 导入行改成包内相对导入（与 lookup.py 同风格）。
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass

import grpc

from . import decision_pb2, storage_pb2
from .layout import BlockKeyScope, LayoutMismatchError, require_scope

logger = logging.getLogger(__name__)

# 决策调用超时配置键 decision_rpc_timeout_ms 的缺省值（D69）。
DEFAULT_DECISION_RPC_TIMEOUT_MS = 100

ACTION_RETRIEVE = "retrieve"
ACTION_RECOMPUTE = "recompute"
ACTION_NOT_RETRIEVABLE = "not_retrievable"

SEGMENT_ACTION_RETRIEVE = "retrieve"
SEGMENT_ACTION_RECOMPUTE = "recompute"

_ACTIONS = {
    decision_pb2.DECISION_ACTION_RETRIEVE: ACTION_RETRIEVE,
    decision_pb2.DECISION_ACTION_RECOMPUTE: ACTION_RECOMPUTE,
    decision_pb2.DECISION_ACTION_NOT_RETRIEVABLE: ACTION_NOT_RETRIEVABLE,
}

_SEGMENT_ACTIONS = {
    decision_pb2.SEGMENT_ACTION_RETRIEVE: SEGMENT_ACTION_RETRIEVE,
    decision_pb2.SEGMENT_ACTION_RECOMPUTE: SEGMENT_ACTION_RECOMPUTE,
}

# 会话策略名到枚举的映射（D295）：kvferry_policy 键原值映射，缺省与未知取值
# 落 UNSPECIFIED 按无策略处理。
_SESSION_POLICY_BY_NAME = {
    "pin": decision_pb2.SESSION_POLICY_PIN,
    "release": decision_pb2.SESSION_POLICY_RELEASE,
}

# 保留决策三态输出与处置指令对应动作（D129、D76）：留近层跳过驱逐、沉远层
# 触发下沉、丢弃放行驱逐。
RETENTION_KEEP_LOCAL = "keep_local"
RETENTION_SINK_REMOTE = "sink_remote"
RETENTION_DROP = "drop"

_RETENTION_ACTIONS = {
    decision_pb2.RETENTION_ACTION_KEEP_LOCAL: RETENTION_KEEP_LOCAL,
    decision_pb2.RETENTION_ACTION_SINK_REMOTE: RETENTION_SINK_REMOTE,
    decision_pb2.RETENTION_ACTION_DROP: RETENTION_DROP,
}

_RETENTION_CONFIDENCE = {
    decision_pb2.RETENTION_CONFIDENCE_LOW: "low",
    decision_pb2.RETENTION_CONFIDENCE_MID: "mid",
    decision_pb2.RETENTION_CONFIDENCE_HIGH: "high",
}

_RETENTION_LAYERS = {
    storage_pb2.BLOCK_LAYER_LOCAL: "local",
    storage_pb2.BLOCK_LAYER_REMOTE: "remote",
    storage_pb2.BLOCK_LAYER_UNSPECIFIED: "",  # 丢弃输出不落层级（D76）
}

# force_action 旁路动作（D125）：非零即旁路，决策跳过仲裁算术直接输出指定
# 动作，非法值由决策服务拒绝（D125），客户端原样透传；零值即不旁路，上游
# 查询链缺省携带它走真实仲裁。
FORCE_ACTION_UNSPECIFIED = decision_pb2.FORCE_ACTION_UNSPECIFIED
FORCE_ACTION_RETRIEVE = decision_pb2.FORCE_ACTION_RETRIEVE
FORCE_ACTION_RECOMPUTE = decision_pb2.FORCE_ACTION_RECOMPUTE

_LAYERS = {
    storage_pb2.BLOCK_LAYER_LOCAL: "local",
    storage_pb2.BLOCK_LAYER_REMOTE: "remote",
}


def _monotonic_ms() -> float:
    """与传输引擎、决策记录同用一台机器的单调时钟毫秒（R54）；亚毫秒粒度取
    毫秒小数，供回调耗时不被整毫秒截断（D136）。"""
    return time.monotonic_ns() / 1e6


def _segment_range(segment: object) -> tuple[int, int]:
    """取段的起始块号与块数（D264）：接受映射、带属性对象或二元组。"""
    if isinstance(segment, Mapping):
        return int(segment["start_block"]), int(segment["block_count"])
    if hasattr(segment, "start_block") and hasattr(segment, "block_count"):
        return int(segment.start_block), int(segment.block_count)
    start_block, block_count = segment  # type: ignore[misc]
    return int(start_block), int(block_count)


@dataclass(frozen=True)
class DecisionBlock:
    """决策响应的单个取回块：块哈希、块期限与来源节点，期限为绝对时刻（D68、D56、R54）。

    layer_no 是块层序号的兼容面（指令层序字段已作废），决策响应不携带，字段保留
    由构造参数注入。
    """

    block_hash: str
    deadline_ms: int
    node_id: str = ""
    layer_no: int | None = None
    # 逐分片来源（D312）：按布局分片集顺序给出每个分片号与所在存储节点。
    # 分片可落不同节点，传输按此逐分片下发；空表示单分片，按 node_id 取来源。
    shard_nodes: tuple[tuple[tuple[int, int, int], str], ...] = ()


@dataclass(frozen=True)
class DecisionSegment:
    """决策响应的单个段裁决（D264）：段范围、动作、绝对期限、来源层与位图版本。

    action 取 retrieve 或 recompute；重算段期限为 0；layer 取 local 或 remote，
    无法映射时为空。
    """

    start_block: int
    block_count: int
    action: str
    deadline_ms: int = 0
    layer: str = ""
    bitmap_version: int = 0


@dataclass(frozen=True)
class DecisionWarmup:
    """决策响应携带的升温指令（D103、D65）：来源节点、块哈希列表与限速值 Mbps。"""

    source_node: str
    block_hashes: tuple[str, ...] = ()
    rate_limit_mbps: int = 0


@dataclass(frozen=True)
class RetentionDirective:
    """保留响应的单块处置指令（D129、D76）：动作、置信档与层位。

    action 取 keep_local、sink_remote、drop 三值，对应跳过驱逐、触发下沉、
    放行驱逐；layer 是 D47 层位口径，丢弃输出不落层级（D76）。
    """

    block_hash: str
    action: str
    confidence: str = ""
    layer: str = ""


@dataclass(frozen=True)
class RetentionOutcome:
    """保留查询的调用方视图（D129）：逐块条目与请求块序一致。"""

    directives: tuple[RetentionDirective, ...] = ()


@dataclass(frozen=True)
class DecisionOutcome:
    """决策查询的调用方视图（D68）。

    action 取 retrieve、recompute、not_retrievable 三值；blocks 按前缀深度
    顺序平铺来源层分组；layers 是块哈希到来源层（local/remote）的对应，供打点；
    warmup 是升温指令按来源节点拆条的列表，有则携带无则空（D68、R59、D103）。
    """

    action: str
    blocks: tuple[DecisionBlock, ...] = ()
    reason: str = ""
    layers: tuple[tuple[str, str], ...] = ()
    warmup: tuple[DecisionWarmup, ...] = ()
    segments: tuple[DecisionSegment, ...] = ()


def _warmup_hash(key: storage_pb2.BlockKey) -> str:
    """升温指令逐块取裸块哈希（D312）：缺块哈希段按错误拒绝，不回落。"""
    if not key.HasField("block_hash"):
        raise LayoutMismatchError("升温指令缺块键：拒绝取回")
    return key.block_hash


def _directive_hash(directive: storage_pb2.BlockKey | object) -> str:
    """保留处置指令取裸块哈希（D312）：缺块键按错误拒绝，不回落。"""
    key = getattr(directive, "block_key", None)
    if key is None or not key.HasField("block_hash"):
        raise LayoutMismatchError("保留处置指令缺块键：拒绝执行")
    return key.block_hash


def _parse(response: decision_pb2.DecisionQueryResponse) -> DecisionOutcome:
    action = _ACTIONS.get(response.action)
    if action is None:
        # 未知动作值按重算走引擎原生路径，不让异常响应阻塞请求（R58）。
        return DecisionOutcome(ACTION_RECOMPUTE, reason="unknown_action")
    blocks: list[DecisionBlock] = []
    layers: list[tuple[str, str]] = []
    for group in response.layer_blocks:
        layer = _LAYERS.get(group.layer, "unspecified")
        for entry in group.blocks:
            # 逐块条目只认三段键（D312）：裸哈希从 block_key.block_hash 取，
            # 缺键即按错误拒绝，不回落。
            if not entry.HasField("block_key"):
                raise LayoutMismatchError("决策响应逐块条目缺块键：拒绝取回")
            block_hash = entry.block_key.block_hash
            shard_nodes = tuple(
                (
                    (
                        int(getattr(shard.shard_id, "pp_rank", 0)),
                        int(getattr(shard.shard_id, "dcp_rank", 0)),
                        int(getattr(shard.shard_id, "tp_rank", 0)),
                    ),
                    str(getattr(shard, "node_id", "") or ""),
                )
                for shard in getattr(entry, "shards", ())
            )
            blocks.append(
                DecisionBlock(
                    block_hash,
                    int(entry.deadline_ms),
                    entry.node_id,
                    shard_nodes=shard_nodes,
                )
            )
            layers.append((block_hash, layer))
    segments = tuple(
        DecisionSegment(
            start_block=int(seg.start_block),
            block_count=int(seg.block_count),
            action=_SEGMENT_ACTIONS.get(seg.action, ACTION_RECOMPUTE),
            deadline_ms=int(seg.deadline_ms),
            layer=seg.layer,
            bitmap_version=int(seg.bitmap_version),
        )
        for seg in response.segments
    )
    if action == ACTION_RETRIEVE and not blocks and not segments:
        return DecisionOutcome(ACTION_RECOMPUTE, reason="empty_block_list")
    warmup = tuple(
        # 升温指令同样只认三段键（D312），按前缀深度顺序逐条取裸哈希。
        DecisionWarmup(
            i.source_node,
            tuple(_warmup_hash(key) for key in i.block_keys),
            int(i.rate_limit_mbps),
        )
        for i in response.warmup
    )
    return DecisionOutcome(
        action, tuple(blocks), response.reason, tuple(layers), warmup, segments
    )


class DecisionClient:
    """决策查询客户端，call 可注入，便于测试与替换传输层。

    timeout_ms 取配置键 decision_rpc_timeout_ms，缺省 100（D69）；replica_id
    是本副本标识（D67），组装时随请求携带（D117），缺省空标识按满额缺省口径
    （D116）。scope 是本实例的块键两段（D312），决策查询与保留查询都按它与
    prefix_hashes/block_hashes 同序同行数补齐三段键；未装配即缺三段键拒绝出网。
    """

    def __init__(
        self,
        call: Callable[
            [decision_pb2.DecisionQueryRequest, float],
            decision_pb2.DecisionQueryResponse,
        ],
        timeout_ms: int = DEFAULT_DECISION_RPC_TIMEOUT_MS,
        clock: Callable[[], float] | None = None,
        replica_id: str = "",
        retention_call: Callable[
            [decision_pb2.RetentionQueryRequest, float],
            decision_pb2.RetentionQueryResponse,
        ]
        | None = None,
        scope: BlockKeyScope | None = None,
    ) -> None:
        self._call = call
        self._retention_call = retention_call
        self._timeout = timeout_ms / 1000.0
        self._clock = clock or _monotonic_ms
        self._last_callback_ms = 0.0
        self._replica_id = replica_id
        self._scope = scope

    @property
    def last_callback_ms(self) -> float:
        """上一次决策回调耗时，毫秒小数，随下一请求携带（D67、D75、D136）。"""
        return self._last_callback_ms

    def query(
        self,
        *,
        prefix_hashes: Sequence[str],
        queue_length: int,
        request_id: str = "",
        session: str = "",
        trace_id: str = "",
        last_avg_step_ms: int = 0,
        last_step_p50_ms: float = 0,
        last_decode_batch: int = 0,
        last_prefill_tokens: int = 0,
        force_action: int = decision_pb2.FORCE_ACTION_UNSPECIFIED,
        must_fetch: bool = False,
        session_policy: str = "",
        last_layer_no: int = 0,
        inflight_bytes_per_ms: int = 0,
        hit_bitmap: bytes = b"",
        bitmap_blocks: int = 0,
        bitmap_version: int = 0,
        segments: Sequence[object] = (),
    ) -> DecisionOutcome:
        """发起一次决策查询；超时与不可达按重算返回，不重试不阻塞（D69、R58）。

        last_avg_step_ms、last_decode_batch 与 last_prefill_tokens 是钩子
        聚合三项，随请求携带（D88），零值表示无数据，期限估计退回等待队列
        长度口径（D88）。last_step_p50_ms 是近期 decode 步时间 p50 毫秒
        小数（D136），零值表示无 p50 样本，开销判据回落平均口径（D136）。
        force_action 是旁路动作（D125），非零即旁路，服务侧对非法值拒绝
        （D125）；must_fetch 是承诺标记（D126），随查询携带进决策记录（D84），
        取回失败退回重算时按它判违约（D126）。session_policy 是会话策略
        （D295），取 pin 或 release 原值随查询携带，其余取值按无策略处理；
        release 请求由上游短路发送（D296）。last_layer_no 是钩子聚合的
        层号读数（D110），层号从 0 起计数，零值表示 prefill 未推进（D110）。
        inflight_bytes_per_ms 是在途取回的窗口聚合搬运速率，字节/毫秒（D100
        窗口实测口径），随请求携带（D88 快照随查询携带）；零值表示无数据或
        无在途传输，决策侧保持现状口径。hit_bitmap、bitmap_blocks 与
        bitmap_version 是命中位图与版本（D262），segments 是驻留段范围
        （D263），逐段携带起始块号与块数；默认空值保持连续前缀查询口径。
        """
        hashes = list(prefix_hashes)
        scope = require_scope(self._scope, "decision query")
        request = decision_pb2.DecisionQueryRequest(
            trace_id=trace_id,
            request_id=request_id,
            session=session,
            # 块标识只带三段键（D312）：决策侧缺段或非法直接拒绝，本侧不补
            # 裸哈希口径。
            block_keys=scope.protos(hashes),
            # 布局分片集（D312）：决策侧把每个逻辑块展开成全部分片查索引，
            # 全分片命中才算命中。
            shards=[
                storage_pb2.ShardId(
                    pp_rank=shard[0], dcp_rank=shard[1], tp_rank=shard[2]
                )
                for shard in scope.shard_set
            ],
            queue_length=int(queue_length),
            last_callback_ms=self._last_callback_ms,
            last_avg_step_ms=max(0, int(last_avg_step_ms)),
            last_step_p50_ms=max(0.0, float(last_step_p50_ms)),
            last_decode_batch=max(0, int(last_decode_batch)),
            last_prefill_tokens=max(0, int(last_prefill_tokens)),
            last_layer_no=max(0, int(last_layer_no)),
            inflight_bytes_per_ms=max(0, int(inflight_bytes_per_ms)),
            replica_id=self._replica_id,
            force_action=int(force_action),
            must_fetch=bool(must_fetch),
            session_policy=_SESSION_POLICY_BY_NAME.get(session_policy, 0),
            hit_bitmap=bytes(hit_bitmap),
            bitmap_blocks=max(0, int(bitmap_blocks)),
            bitmap_version=max(0, int(bitmap_version)),
        )
        for segment in segments:
            start_block, block_count = _segment_range(segment)
            request.segments.add(
                start_block=start_block, block_count=block_count
            )
        started = self._clock()
        try:
            response = self._call(request, self._timeout)
        except TimeoutError:
            return self._degrade(trace_id, request_id, started, "timeout", "timeout")
        except grpc.RpcError as exc:
            code = exc.code() if hasattr(exc, "code") else None
            if code is grpc.StatusCode.DEADLINE_EXCEEDED:
                return self._degrade(
                    trace_id, request_id, started, "timeout", "timeout"
                )
            if code is grpc.StatusCode.UNAVAILABLE:
                return self._degrade(
                    trace_id, request_id, started, "unavailable", "failed"
                )
            return self._degrade(trace_id, request_id, started, f"rpc:{code}", "failed")
        duration_ms = max(0.0, self._clock() - started)
        self._last_callback_ms = duration_ms
        outcome = _parse(response)
        layer_text = ",".join(dict.fromkeys(layer for _, layer in outcome.layers))
        logger.info(
            "kvferry decision query trace_id=%s request_id=%s session=%s action=%s "
            "prefix_depth=%d layer=%s duration_ms=%.3f result=ok",
            trace_id,
            request_id,
            session or "none",
            outcome.action,
            len(outcome.blocks),
            layer_text or "none",
            duration_ms,
        )
        for seg in outcome.segments:
            logger.info(
                "kvferry decision segment trace_id=%s request_id=%s start_block=%d "
                "block_count=%d action=%s deadline_ms=%d layer=%s bitmap_version=%d",
                trace_id,
                request_id,
                seg.start_block,
                seg.block_count,
                seg.action,
                seg.deadline_ms,
                seg.layer or "none",
                seg.bitmap_version,
            )
        return outcome

    def _degrade(
        self,
        trace_id: str,
        request_id: str,
        started: float,
        reason: str,
        result: str,
    ) -> DecisionOutcome:
        # 超时或失败的回调耗时同样计入下一拍请求（D75）。
        self._last_callback_ms = max(0.0, self._clock() - started)
        logger.warning(
            "kvferry decision timeout trace_id=%s request_id=%s reason=%s result=%s",
            trace_id,
            request_id,
            reason,
            result,
        )
        return DecisionOutcome(ACTION_RECOMPUTE, reason=reason)

    def query_retention(
        self,
        *,
        session: str,
        block_hashes: Sequence[str],
        near_usage: float = 0.0,
        trace_id: str = "",
    ) -> RetentionOutcome:
        """发起一次保留查询（D129、D76）；超时与不可达按 D79 逐块沉远层返回。

        save 回调侧在 KV 从 HBM 逐出时携带会话编号、逐出块哈希清单与近层当前
        占用比例（0 到 1，缺省 0）发起，逐块条目与请求块序一致。保留决策调用
        失败或超时块沉远层（D79），置信档取低档保守动作（D78）；保留查询通道
        未配置同样按 D79 沉远层，不重试不阻塞驱逐路径。
        """
        if not block_hashes:
            return RetentionOutcome()
        if self._retention_call is None:
            logger.warning(
                "kvferry retention unavailable trace_id=%s session=%s result=no_channel",
                trace_id,
                session,
            )
            return self._retention_sink(session, block_hashes)
        request = decision_pb2.RetentionQueryRequest(
            trace_id=trace_id,
            session=session,
            # 逐出块的标识只带三段键（D312），逐块展开；少一段则下沉入口拿不到
            # 完整键，按同一口径拒绝出网。
            block_keys=require_scope(self._scope, "retention query").protos(
                block_hashes
            ),
            near_usage=float(near_usage),
        )
        try:
            response = self._retention_call(request, self._timeout)
        except TimeoutError:
            return self._retention_sink(session, block_hashes)
        except grpc.RpcError as exc:
            code = exc.code() if hasattr(exc, "code") else None
            logger.warning(
                "kvferry retention rpc error trace_id=%s session=%s code=%s result=failed",
                trace_id,
                session,
                code,
            )
            return self._retention_sink(session, block_hashes)
        directives = tuple(
            RetentionDirective(
                # 处置指令只认三段键（D312），缺键即按错误拒绝，不回落。
                _directive_hash(d),
                _RETENTION_ACTIONS.get(d.action, RETENTION_SINK_REMOTE),
                _RETENTION_CONFIDENCE.get(d.confidence, "low"),
                _RETENTION_LAYERS.get(d.layer, "remote"),
            )
            for d in response.directives
        )
        logger.info(
            "kvferry retention query trace_id=%s session=%s blocks=%d result=ok",
            trace_id,
            session,
            len(directives),
        )
        return RetentionOutcome(directives)

    def _retention_sink(
        self, session: str, block_hashes: Sequence[str]
    ) -> RetentionOutcome:
        # 保留决策调用失败或超时块沉远层（D79）：低档保守动作，不丢弃（D78）。
        return RetentionOutcome(
            tuple(
                RetentionDirective(h, RETENTION_SINK_REMOTE, "low", "remote")
                for h in block_hashes
            )
        )


class GrpcDecisionClient(DecisionClient):
    """基于 gRPC channel 的决策查询客户端，与存储节点上报同进程同监听（D73）。

    replica_id 是本副本标识（D67），随查询请求组装（D117）；取值由组装处从
    配置或注入传入，缺省空标识按满额缺省口径（D116）。
    """

    def __init__(
        self,
        channel: grpc.Channel,
        timeout_ms: int = DEFAULT_DECISION_RPC_TIMEOUT_MS,
        replica_id: str = "",
        token: str = "",
        scope: BlockKeyScope | None = None,
    ) -> None:
        # 决策 RPC 鉴权（D315）：token 非空时每次调用附 Bearer metadata。
        self._metadata = (
            (("authorization", f"Bearer {token}"),) if token else ()
        )
        self._stub = channel.unary_unary(
            "/kvferry.decision.v1.DecisionQuery/QueryDecision",
            request_serializer=decision_pb2.DecisionQueryRequest.SerializeToString,
            response_deserializer=decision_pb2.DecisionQueryResponse.FromString,
        )
        # 保留查询与决策查询同服务同监听（D73、D129），路径各一。
        self._retention_stub = channel.unary_unary(
            "/kvferry.decision.v1.DecisionQuery/QueryRetention",
            request_serializer=decision_pb2.RetentionQueryRequest.SerializeToString,
            response_deserializer=decision_pb2.RetentionQueryResponse.FromString,
        )
        super().__init__(
            self._grpc_call,
            timeout_ms,
            replica_id=replica_id,
            retention_call=self._grpc_retention_call,
            scope=scope,
        )

    def _grpc_call(
        self, request: decision_pb2.DecisionQueryRequest, timeout: float
    ) -> decision_pb2.DecisionQueryResponse:
        if self._metadata:
            return self._stub(request, timeout=timeout, metadata=self._metadata)
        return self._stub(request, timeout=timeout)

    def _grpc_retention_call(
        self, request: decision_pb2.RetentionQueryRequest, timeout: float
    ) -> decision_pb2.RetentionQueryResponse:
        if self._metadata:
            return self._retention_stub(
                request, timeout=timeout, metadata=self._metadata
            )
        return self._retention_stub(request, timeout=timeout)
