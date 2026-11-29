"""完成上报客户端（M8，D85/D93/D73/R55）。

无状态客户端：决策记录与回填写入都在决策服务进程内（D93），本模块只做报文
组装与失败静默。回填报文一次携带 D85 四字段（D107 取回产出标记）；触发时机
与 TTFT 口径的取舍见 upstream.py 的 _report_completion。上报与决策查询同进程
同监听（D73），超时配置沿用 decision_rpc_timeout_ms（D69 缺省 100）。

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
        self, request_id: str, completed_ms: int, ttft_ms: int, fetch_ok: bool
    ) -> None:
        """上报一条取回完成回填（D85）：请求 id、实际取回完成时刻、TTFT 与
        取回产出标记（D107，真值表示完成块集合非空）。

        时刻取单调时钟毫秒（R54）。失败静默（D85、R55）。
        """
        request = decision_pb2.ReportCompletionRequest(
            request_id=request_id,
            completed_ms=int(completed_ms),
            ttft_ms=int(ttft_ms),
            fetch_ok=bool(fetch_ok),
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
    ) -> None:
        self._stub = channel.unary_unary(
            "/kvferry.decision.v1.DecisionQuery/ReportCompletion",
            request_serializer=decision_pb2.ReportCompletionRequest.SerializeToString,
            response_deserializer=decision_pb2.ReportCompletionResponse.FromString,
        )
        super().__init__(self._grpc_call, timeout_ms)

    def _grpc_call(
        self, request: decision_pb2.ReportCompletionRequest, timeout: float
    ) -> decision_pb2.ReportCompletionResponse:
        return self._stub(request, timeout=timeout)