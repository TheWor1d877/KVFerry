"""探针偏差上报通道：窗口越阈状态经决策服务独立一元方法上报（D130、D131）。

主动探针每轮窗口比对后把传输路径的越阈状态经 ReportProbeDrift 下发，决策侧
按路径分槽保存最新读数、聚合任一路径越阈为探针偏差信号（D131），退回判据经
信号源读取（D74）。通道风格对齐档位上报的 GrpcGearReportTransport（D106 先例）：
独立一元方法、request_serializer 组装报文、超时沿用 decision_rpc_timeout_ms
缺省值（D69）。上报失败记 warning 丢弃不重试，探针循环不被网络抖动阻塞
（10.1 失败不重试口径）；通道未装配时探针照常运行，判据侧按无偏差跳过（D131）。
"""

from __future__ import annotations

import logging
import sys
import time
from pathlib import Path

logger = logging.getLogger(__name__)

_DECISION_RPC_TIMEOUT_S = 0.1  # decision_rpc_timeout_ms 缺省 100 毫秒（D69）


def _monotonic_ms() -> int:
    """探针进程单调时钟毫秒（D130 上报时刻口径）。"""
    return time.monotonic_ns() // 1_000_000


def _decision_pb2():
    # decision_pb2 在 connector 包内，注入目录后导入生成代码（D38 先例同径）
    connector_dir = Path(__file__).resolve().parents[1] / "connector"
    if str(connector_dir) not in sys.path:
        sys.path.insert(0, str(connector_dir))
    from kvferry_connector import decision_pb2

    return decision_pb2


def serialize_report(request) -> bytes:
    """按 D130 四字段序列化上报请求（真实通道专用，GrpcGearReportTransport 同风格）。"""
    return request.SerializeToString()


class GrpcProbeDriftTransport:
    """真实 gRPC 通道（D130）：探针偏差经决策服务独立一元方法 ReportProbeDrift 下发。

    先例是档位上报 GrpcGearReportTransport（D106）：与决策查询方法并存于同一
    server，不搭 expire 事件捎带车——探针窗口按 probe_interval_s 推进，与标定
    事件按触发节奏产出不同步。超时沿用 decision_rpc_timeout_ms 缺省值（D69）；
    send 失败直接抛出，由 ProbeDriftReporter.report 兜底记 warning 丢弃
    （10.1 失败不重试口径）。
    """

    DEFAULT_METHOD = "/kvferry.decision.v1.DecisionQuery/ReportProbeDrift"

    def __init__(self, channel, method: str = DEFAULT_METHOD) -> None:
        pb2 = _decision_pb2()
        self._request_cls = pb2.ReportProbeDriftRequest
        self._stub = channel.unary_unary(
            method,
            request_serializer=serialize_report,
            response_deserializer=pb2.ReportProbeDriftResponse.FromString,
        )

    def send(
        self,
        *,
        probe_path: str,
        drifted: bool,
        deviation_pct: float,
        ts_ms: int,
    ) -> None:
        """经独立一元方法下发（D130 四字段）。"""
        self._stub(
            self._request_cls(
                probe_path=probe_path,
                drifted=drifted,
                deviation_pct=deviation_pct,
                ts_ms=ts_ms,
            ),
            timeout=_DECISION_RPC_TIMEOUT_S,
        )


class ProbeDriftReporter:
    """上报装配（D130）：持通道，把窗口越阈状态组装下发。

    report 在每轮窗口比对后调用：偏差读数取绝对值（D35 口径）随消息携带，
    上报时刻取注入时钟（测试手动推进，缺省真实单调时钟）。失败记 warning
    丢弃不重试，调用方探针循环不受网络结果影响（10.1 口径）。
    """

    def __init__(self, transport, *, clock=None) -> None:
        self._transport = transport
        self._clock = clock or _monotonic_ms

    def report(self, probe_path: str, drifted: bool, deviation_pct: float) -> None:
        try:
            self._transport.send(
                probe_path=probe_path,
                drifted=drifted,
                deviation_pct=abs(deviation_pct),
                ts_ms=self._clock(),
            )
        except Exception as exc:
            logger.warning(
                "kvferry probe drift report failed path=%s drifted=%s reason=%s",
                probe_path,
                drifted,
                exc,
            )
