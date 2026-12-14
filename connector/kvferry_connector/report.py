"""完成上报客户端（D85/D93/D73/R55/D128）。

无状态客户端：决策记录与回填写入都在决策服务进程内（D93），本模块只做报文
组装与失败静默。回填报文一次携带 D85 六字段（D107 取回产出标记、D85 取回
结果成败与 D128 失败原因细分）；触发时机与成败口径的取舍见 upstream.py 的
_report_completion。上报与决策查询同进程同监听（D73），超时配置沿用
decision_rpc_timeout_ms（D69 缺省 100）。

decision_pb2 生成：protoc -I storage/api -I decision/api
--python_out=connector/kvferry_connector storage/api/storage.proto
decision/api/decision.proto，与 storage_pb2 同口径；生成后把 decision_pb2.py
首部的 import storage_pb2 改回相对导入 from . import storage_pb2，包内
绝对导入在包外不可解析。
"""

from __future__ import annotations

import logging
from collections.abc import Callable

import grpc

from . import decision_pb2
from .decision import DEFAULT_DECISION_RPC_TIMEOUT_MS

logger = logging.getLogger(__name__)

# 取回结果成败的失败值（D85）：装配前置失败等终态失败随回填报文携带；成功
# 路径保持旧口径不携带，服务端按旧口径只看产出标记（D107）。
FETCH_STATUS_FAILED = decision_pb2.FETCH_STATUS_FAILED

# 取回失败原因细分（D128）：只在成败为失败时随回填报文携带，成功路径不携带；
# 服务端对成败非失败时携带细分按非法拒绝（D128）。
FETCH_FAILURE_KIND_DEADLINE_MISSED = decision_pb2.FETCH_FAILURE_KIND_DEADLINE_MISSED
FETCH_FAILURE_KIND_BINDING_FAILED = decision_pb2.FETCH_FAILURE_KIND_BINDING_FAILED
FETCH_FAILURE_KIND_WORKER_REPORT_FAILED = (
    decision_pb2.FETCH_FAILURE_KIND_WORKER_REPORT_FAILED
)
FETCH_FAILURE_KIND_OTHER = decision_pb2.FETCH_FAILURE_KIND_OTHER


class ReportClient:
    """取回完成上报客户端，call 可注入，便于测试与替换传输层。

    上报失败静默：不重试不抛出，只记日志，不影响取回与放行链路（D85、R55，
    服务端回填未命中也只打点不报错）。
    """

    def __init__(
        self,
        call: Callable[
            [decision_pb2.ReportCompletionRequest, float],
            decision_pb2.ReportCompletionResponse,
        ],
        timeout_ms: int = DEFAULT_DECISION_RPC_TIMEOUT_MS,
    ) -> None:
        self._call = call
        self._timeout = timeout_ms / 1000.0

    def report(
        self,
        request_id: str,
        completed_ms: int,
        ttft_ms: int,
        fetch_ok: bool,
        fetch_status: int | None = None,
        fetch_failure_kind: int | None = None,
    ) -> None:
        """上报一条取回完成回填（D85）：请求 id、实际取回完成时刻、TTFT、
        取回产出标记（D107，真值表示完成块集合非空）、取回结果成败（D85）
        与失败原因细分（D128）。

        fetch_status 为 None 时不携带成败（D85 未携带按旧口径只看产出标记，
        D107），终态失败（D85）传 FETCH_STATUS_FAILED。fetch_failure_kind 为
        None 时不携带细分（D128），细分只在 fetch_status 为失败时随报文携带
        （D128 成功路径不携带）。时刻取单调时钟毫秒（R54）。失败静默
        （D85、R55）。
        """
        request = decision_pb2.ReportCompletionRequest(
            request_id=request_id,
            completed_ms=int(completed_ms),
            ttft_ms=int(ttft_ms),
            fetch_ok=bool(fetch_ok),
            fetch_status=(
                decision_pb2.FETCH_STATUS_UNSPECIFIED
                if fetch_status is None
                else int(fetch_status)
            ),
            fetch_failure_kind=(
                decision_pb2.FETCH_FAILURE_KIND_UNSPECIFIED
                if fetch_failure_kind is None
                else int(fetch_failure_kind)
            ),
        )
        try:
            self._call(request, self._timeout)
        except grpc.RpcError as exc:
            code = exc.code() if hasattr(exc, "code") else None
            logger.warning(
                "kvferry report completion request_id=%s reason=rpc:%s result=failed",
                request_id,
                code,
            )
        except Exception as exc:
            logger.warning(
                "kvferry report completion request_id=%s reason=%s result=failed",
                request_id,
                exc,
            )


class GrpcReportClient(ReportClient):
    """基于 gRPC channel 的完成上报客户端，与决策查询同进程同监听（D73）。"""

    def __init__(
        self,
        channel: grpc.Channel,
        timeout_ms: int = DEFAULT_DECISION_RPC_TIMEOUT_MS,
        token: str = "",
    ) -> None:
        # 决策 RPC 鉴权（D315）：token 非空时每次调用附 Bearer metadata。
        self._metadata = (
            (("authorization", f"Bearer {token}"),) if token else ()
        )
        self._stub = channel.unary_unary(
            "/kvferry.decision.v1.DecisionQuery/ReportCompletion",
            request_serializer=decision_pb2.ReportCompletionRequest.SerializeToString,
            response_deserializer=decision_pb2.ReportCompletionResponse.FromString,
        )
        super().__init__(self._grpc_call, timeout_ms)

    def _grpc_call(
        self, request: decision_pb2.ReportCompletionRequest, timeout: float
    ) -> decision_pb2.ReportCompletionResponse:
        if self._metadata:
            return self._stub(request, timeout=timeout, metadata=self._metadata)
        return self._stub(request, timeout=timeout)
