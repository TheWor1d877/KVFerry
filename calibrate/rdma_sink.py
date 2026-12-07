"""RDMA sink 服务端常驻入口：源内存区注册与 QP 参数交换（D239）。"""

from __future__ import annotations

import argparse
import signal
import socket
import sys
import threading
from collections.abc import Callable
from dataclasses import dataclass

import rdma_probe
from rdma_probe import (
    FRAME_BYTES,
    QpParams,
    pack_qp_params,
    qp_to_init,
    qp_to_rtr,
    unpack_qp_params,
)

SOURCE_MEM_MIB = 4096  # D239：源内存区按标定最大档预分配注册
_LISTEN_POLL_TIMEOUT_S = 0.5  # 监听轮询间隔，停止位经它生效
_MIB_BYTES = 1024**2


@dataclass(frozen=True)
class SinkResources:
    """sink 的 verbs 资源集：固定五项参数、每连接 QP 工厂与整体释放钩子（D239）。"""

    gid_index: int
    gid: str
    psn: int
    rkey: int
    addr: int
    qp_factory: Callable[[], tuple[object, object]]
    release: Callable[[], None]


class RdmaSink:
    """pyverbs 常驻 sink：每连接换参迁 QP，供探针 READ 直读源内存区（D239）。"""

    def __init__(
        self,
        device: str | None = None,
        gid_index: int | None = None,
        port_num: int = rdma_probe.PORT_NUM,
        source_mem_mib: int = SOURCE_MEM_MIB,
        resources: SinkResources | None = None,
    ) -> None:
        self._port_num = port_num
        self._released = False
        self._mem_mib = source_mem_mib
        if resources is None:
            self._resources = _open_pyverbs_resources(
                device, gid_index, port_num, source_mem_mib * _MIB_BYTES
            )
        else:
            self._resources = resources

    def serve_forever(self, port: int, stop: threading.Event | None = None) -> None:
        """常驻监听：单连接异常丢弃后继续接受后续连接，停止位置位后退出（D239）。"""
        stop = stop or threading.Event()
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("0.0.0.0", port))
        listener.listen(1)
        listener.settimeout(_LISTEN_POLL_TIMEOUT_S)
        print(
            f"RDMA sink 已监听 :{port}，源内存区 {self._mem_mib} MiB 已注册",
            file=sys.stderr,
        )
        try:
            while not stop.is_set():
                try:
                    conn, _ = listener.accept()
                except TimeoutError:
                    continue
                except OSError as exc:
                    print(f"RDMA sink accept 失败，继续等待: {exc}", file=sys.stderr)
                    continue
                with conn:
                    try:
                        self._handle_client(conn)
                    except (RuntimeError, OSError, ValueError) as exc:
                        # D239：异常连接丢弃不退出，继续接受后续连接
                        print(f"RDMA sink 丢弃一条异常连接: {exc}", file=sys.stderr)
        finally:
            listener.close()

    def close(self) -> None:
        """干净退出：释放源内存 MR、PD 与设备上下文（D239）。"""
        if not self._released:
            self._released = True
            self._resources.release()

    def _handle_client(self, conn: socket.socket) -> None:
        remote = unpack_qp_params(_recv_frame(conn))
        qp, cq = self._resources.qp_factory()
        try:
            qp_to_init(qp, port_num=self._port_num)
            qp_to_rtr(
                qp,
                remote,
                sgid_index=self._resources.gid_index,
                port_num=self._port_num,
            )
            own = QpParams(
                gid_index=self._resources.gid_index,
                gid=self._resources.gid,
                qpn=qp.qp_num,
                psn=self._resources.psn,
                rkey=self._resources.rkey,
                addr=self._resources.addr,
            )
            conn.sendall(pack_qp_params(own))
            _await_close(conn)
        finally:
            qp.close()
            cq.close()


def _open_pyverbs_resources(
    device: str | None, gid_index: int | None, port_num: int, mem_bytes: int
) -> SinkResources:
    """装配 pyverbs 资源：源内存 MR 带 REMOTE_READ 注册，QP 工厂每连接建一对 QP 与 CQ（D239）。"""
    import pyverbs.libibverbs_enums as e
    from pyverbs.device import Context
    from pyverbs.mr import MR
    from pyverbs.pd import PD

    device = device or rdma_probe.default_device()
    ctx = Context(name=device)
    gid_index = (
        gid_index
        if gid_index is not None
        else rdma_probe.default_gid_index(ctx, port_num)
    )
    gid = str(ctx.query_gid(port_num, gid_index))
    pd = PD(ctx)
    access = (
        e.ibv_access_flags.IBV_ACCESS_LOCAL_WRITE
        | e.ibv_access_flags.IBV_ACCESS_REMOTE_READ
    )
    mr = MR(pd, mem_bytes, access)

    def qp_factory() -> tuple[object, object]:
        from pyverbs.cq import CQ
        from pyverbs.qp import QP, QPCap, QPInitAttr

        cq = CQ(ctx, 16)
        init = QPInitAttr(
            qp_type=e.ibv_qp_type.IBV_QPT_RC,
            scq=cq,
            rcq=cq,
            cap=QPCap(16, 16, 1, 1),
        )
        return QP(pd, init), cq

    def release() -> None:
        mr.close()
        pd.close()
        ctx.close()

    return SinkResources(
        gid_index=gid_index,
        gid=gid,
        psn=0,
        rkey=mr.rkey,
        addr=mr.buf,
        qp_factory=qp_factory,
        release=release,
    )


def _recv_frame(conn: socket.socket) -> bytes:
    """收满一帧 40 字节参数帧，半途断流按异常连接处理（D239）。"""
    buf = bytearray()
    while len(buf) < FRAME_BYTES:
        data = conn.recv(FRAME_BYTES - len(buf))
        if not data:
            raise RuntimeError("QP 参数帧接收断流（D239）")
        buf.extend(data)
    return bytes(buf)


def _await_close(conn: socket.socket) -> None:
    """等探针结束会话关闭连接；READ 数据面不经 TCP，sink 无需处理完成事件（D239）。"""
    while True:
        if not conn.recv(65536):
            return


def main(argv: list[str] | None = None) -> int:
    """常驻入口：python3 calibrate/rdma_sink.py --port <端口>（D239）。"""
    parser = argparse.ArgumentParser(
        prog="rdma_sink.py",
        description="RDMA sink：源内存区注册与 QP 参数交换，常驻监听（D239）",
    )
    parser.add_argument("--port", type=int, required=True, help="TCP 监听端口")
    parser.add_argument(
        "--device", default=None, help="RDMA 设备名，缺省取首个 RDMA 设备（D237）"
    )
    parser.add_argument(
        "--gid-index",
        type=int,
        default=None,
        help="GID 索引，缺省取 GID 表首个 IPv4 mapped 项（D237）",
    )
    parser.add_argument(
        "--mem-mib",
        type=int,
        default=SOURCE_MEM_MIB,
        help="源内存区大小 MiB，缺省按标定最大档 4096（D239）；memlock 受限时可用小值联调",
    )
    args = parser.parse_args(argv)
    try:
        sink = RdmaSink(
            device=args.device, gid_index=args.gid_index, source_mem_mib=args.mem_mib
        )
    except Exception as exc:
        print(f"RDMA sink 启动失败: {exc}", file=sys.stderr)
        return 1
    stop = threading.Event()

    def _on_signal(signum, frame) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)
    try:
        sink.serve_forever(args.port, stop)
    finally:
        sink.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
