"""完成上报客户端测试（D85/D93/D73/R55）。

时钟与 gRPC 调用都注入，不连网络；断言直接读记录的报文与异常路径。
"""

import grpc
import pytest

from kvferry_connector import decision_pb2
from kvferry_connector.report import GrpcReportClient, ReportClient


class FakeReportCall:
    """注入的上报调用：回放预设响应或抛错，记录报文与超时。"""

    def __init__(self, error=None) -> None:
        self.error = error
        self.requests: list = []
        self.timeouts: list[float] = []

    def __call__(self, request, timeout):
        self.requests.append(request)
        self.timeouts.append(timeout)
        if self.error is not None:
            raise self.error
        return decision_pb2.ReportCompletionResponse(accepted=True)


class _Unavailable(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.UNAVAILABLE


class _RecordingChannel:
    """记录 unary_unary 注册的方法名与调用参数的假 channel。"""

    def __init__(self) -> None:
        self.methods: list[str] = []
        self.calls: list[tuple] = []
        self.metadatas: list = []
        self.response = decision_pb2.ReportCompletionResponse(accepted=True)

    def unary_unary(self, method, request_serializer=None, response_deserializer=None):
        self.methods.append(method)

        def invoke(request, timeout=None, metadata=None):
            self.calls.append((request, timeout))
            self.metadatas.append(metadata)
            return self.response

        return invoke


def test_report_carries_four_fields():
    call = FakeReportCall()
    client = ReportClient(call)

    client.report("r1", 1234, 56, True)

    # 回填报文携带请求 id、实际取回完成时刻、TTFT 与取回产出标记（D85、D107）。
    assert len(call.requests) == 1
    request = call.requests[0]
    assert request.request_id == "r1"
    assert request.completed_ms == 1234
    assert request.ttft_ms == 56
    assert request.fetch_ok is True
    # 上报与决策查询同服务同监听，超时键沿用 decision_rpc_timeout_ms 缺省 100（D69、D73）。
    assert call.timeouts == [0.1]


def test_report_fetch_status_defaults_unspecified():
    """成功路径保持旧口径：成败未携带时报文为未指定（D85 旧口径只看产出标记）。"""
    call = FakeReportCall()
    ReportClient(call).report("r1", 1234, 56, True)

    assert call.requests[0].fetch_status == decision_pb2.FETCH_STATUS_UNSPECIFIED


def test_report_carries_fetch_status_failed():
    """失败回填报文携带取回结果成败失败值（D85、D126）。"""
    call = FakeReportCall()
    ReportClient(call).report(
        "r1", 1234, 0, False, fetch_status=decision_pb2.FETCH_STATUS_FAILED
    )

    assert call.requests[0].fetch_status == decision_pb2.FETCH_STATUS_FAILED


def test_report_carries_fetch_failure_kind():
    """失败回填报文携带失败原因细分（D128）。"""
    call = FakeReportCall()
    ReportClient(call).report(
        "r1",
        1234,
        0,
        False,
        fetch_status=decision_pb2.FETCH_STATUS_FAILED,
        fetch_failure_kind=decision_pb2.FETCH_FAILURE_KIND_DEADLINE_MISSED,
    )

    request = call.requests[0]
    assert request.fetch_status == decision_pb2.FETCH_STATUS_FAILED
    assert request.fetch_failure_kind == (
        decision_pb2.FETCH_FAILURE_KIND_DEADLINE_MISSED
    )


def test_report_failure_kind_defaults_unspecified():
    """成功路径与未细分口径不携带细分：报文细分取未指定（D128）。"""
    call = FakeReportCall()
    ReportClient(call).report("r1", 1234, 56, True)

    assert call.requests[0].fetch_failure_kind == (
        decision_pb2.FETCH_FAILURE_KIND_UNSPECIFIED
    )


def test_report_rpc_error_is_silent():
    call = FakeReportCall(error=_Unavailable())
    client = ReportClient(call)

    # 上报失败静默：不重试不抛出，不影响取回与放行链路（D85、R55）。
    client.report("r1", 1234, 0, False)
    assert len(call.requests) == 1


def test_report_unexpected_error_is_silent():
    call = FakeReportCall(error=RuntimeError("boom"))
    client = ReportClient(call)

    client.report("r1", 1234, 0, False)
    assert len(call.requests) == 1


def test_grpc_report_client_targets_report_method():
    channel = _RecordingChannel()
    client = GrpcReportClient(channel)

    client.report("r1", 1234, 56, True)

    # 与决策查询同进程同监听（D73），方法为 DecisionQuery/ReportCompletion。
    assert channel.methods == ["/kvferry.decision.v1.DecisionQuery/ReportCompletion"]
    request, timeout = channel.calls[0]
    assert isinstance(request, decision_pb2.ReportCompletionRequest)
    assert request.request_id == "r1"
    assert request.completed_ms == 1234
    assert request.ttft_ms == 56
    assert request.fetch_ok is True


def test_grpc_report_client_carries_token():
    """完成上报附 Bearer metadata（D315）。"""
    channel = _RecordingChannel()
    client = GrpcReportClient(channel, token="rpc-token")

    client.report("r1", 1234, 56, True)

    assert channel.metadatas[0] == (("authorization", "Bearer rpc-token"),)


def test_grpc_report_error_is_silent(monkeypatch):
    channel = _RecordingChannel()

    def invoke(request, timeout=None):
        raise _Unavailable()

    channel.unary_unary = (
        lambda method, request_serializer=None, response_deserializer=None: invoke
    )
    client = GrpcReportClient(channel)

    client.report("r1", 1234, 0, False)


@pytest.mark.parametrize("completed_ms,ttft_ms", [(0, 0), (2**31, 2**31)])
def test_report_accepts_non_negative_moments(completed_ms, ttft_ms):
    call = FakeReportCall()
    client = ReportClient(call)

    client.report("r1", completed_ms, ttft_ms, True)

    assert call.requests[0].completed_ms == completed_ms
    assert call.requests[0].ttft_ms == ttft_ms
