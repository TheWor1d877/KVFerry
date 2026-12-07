"""RDMA sink 参数交换与源内存的覆盖：预分配注册、收帧迁 INIT 与 RTR 后回己方六项、异常连接丢弃后继续服务（D239）。"""

from __future__ import annotations

import socket
import threading
import time
from types import SimpleNamespace

import rdma_probe
import rdma_sink
from rdma_probe import QpParams, pack_qp_params, unpack_qp_params
from rdma_sink import RdmaSink, SinkResources


class _FakeQP:
    def __init__(self) -> None:
        self.states: list[str] = []
        self.rtr_attr: SimpleNamespace | None = None
        self.qp_num = 0x777AAA
        self.closed = False

    def to_init(self, attr) -> None:
        self.states.append("INIT")

    def to_rtr(self, attr) -> None:
        self.states.append("RTR")
        self.rtr_attr = attr

    def close(self) -> None:
        self.closed = True


class _FakeCQ:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


def _fake_resources(calls: list[str]) -> tuple[SinkResources, list[_FakeQP]]:
    qps: list[_FakeQP] = []

    def qp_factory() -> tuple[object, object]:
        qp = _FakeQP()
        cq = _FakeCQ()
        qps.append(qp)
        return qp, cq

    resources = SinkResources(
        gid_index=3,
        gid="::ffff:127.0.0.1",
        psn=0,
        rkey=0x5150,
        addr=2**40,
        qp_factory=qp_factory,
        release=lambda: calls.append("release"),
    )
    return resources, qps


def _free_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def _start_sink(
    resources: SinkResources,
) -> tuple[int, threading.Event, threading.Thread]:
    sink = RdmaSink(resources=resources)
    stop = threading.Event()
    port = _free_port()
    thread = threading.Thread(target=sink.serve_forever, args=(port, stop), daemon=True)
    thread.start()
    return port, stop, thread


def _wait_ready(port: int) -> None:
    # 探测连接不发帧即断开，sink 按异常连接丢弃，不占用断言状态
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.3):
                time.sleep(0.05)
                return
        except OSError:
            time.sleep(0.02)
    raise AssertionError("sink 未就绪")


def _recv_exact(conn: socket.socket, want: int) -> bytes:
    buf = bytearray()
    while len(buf) < want:
        data = conn.recv(want - len(buf))
        if not data:
            raise RuntimeError("断流")
        buf.extend(data)
    return bytes(buf)


def test_source_memory_registered_at_max_block(monkeypatch):
    # D239：源内存区按 4096 MiB 标定最大档预分配注册
    assert rdma_sink.SOURCE_MEM_MIB == 4096
    seen: dict[str, object] = {}

    def fake_open(device, gid_index, port_num, mem_bytes):
        seen["device"] = device
        seen["port_num"] = port_num
        seen["mem_bytes"] = mem_bytes
        return _fake_resources([])[0]

    monkeypatch.setattr(rdma_sink, "_open_pyverbs_resources", fake_open)
    RdmaSink()
    assert seen["mem_bytes"] == 4096 * 1024**2
    assert seen["port_num"] == rdma_probe.PORT_NUM


def test_client_frame_moves_qp_to_rtr_and_replies(monkeypatch):
    # D239：收客户端参数帧迁 INIT 与 RTR 后回己方六项，会话结束 QP 与 CQ 关闭
    monkeypatch.setattr(rdma_probe, "_init_attr", lambda: SimpleNamespace())
    monkeypatch.setattr(
        rdma_probe,
        "_rtr_attr",
        lambda remote, sgid_index, port_num: SimpleNamespace(sgid_index=sgid_index),
    )
    calls: list[str] = []
    resources, qps = _fake_resources(calls)
    port, stop, thread = _start_sink(resources)
    try:
        _wait_ready(port)
        own = QpParams(
            gid_index=1,
            gid="::ffff:127.0.0.1",
            qpn=0x321,
            psn=45,
            rkey=0,
            addr=0,
        )
        with socket.create_connection(("127.0.0.1", port), timeout=5) as client:
            client.sendall(pack_qp_params(own))
            reply = unpack_qp_params(_recv_exact(client, rdma_probe.FRAME_BYTES))
    finally:
        stop.set()
        thread.join(timeout=5)
    assert len(qps) == 1
    qp = qps[0]
    assert qp.states == ["INIT", "RTR"]
    assert qp.rtr_attr.dest_qp_num == own.qpn
    assert qp.rtr_attr.rq_psn == own.psn
    assert qp.rtr_attr.sgid_index == resources.gid_index
    assert reply.gid_index == resources.gid_index
    assert reply.gid == "::ffff:127.0.0.1"
    assert reply.qpn == qp.qp_num
    assert reply.psn == resources.psn
    assert reply.rkey == resources.rkey
    assert reply.addr == resources.addr
    assert qp.closed
    assert not thread.is_alive()


def test_broken_connection_then_next_client_served(monkeypatch):
    # D239：异常连接丢弃不退出，后续连接照常完成参数交换
    monkeypatch.setattr(rdma_probe, "_init_attr", lambda: SimpleNamespace())
    monkeypatch.setattr(
        rdma_probe,
        "_rtr_attr",
        lambda remote, sgid_index, port_num: SimpleNamespace(sgid_index=sgid_index),
    )
    calls: list[str] = []
    resources, qps = _fake_resources(calls)
    port, stop, thread = _start_sink(resources)
    try:
        _wait_ready(port)
        with socket.create_connection(("127.0.0.1", port), timeout=5):
            pass  # 连上后不发帧直接断开
        own = QpParams(
            gid_index=1,
            gid="::ffff:127.0.0.1",
            qpn=0x444,
            psn=9,
            rkey=0,
            addr=0,
        )
        with socket.create_connection(("127.0.0.1", port), timeout=5) as client:
            client.sendall(pack_qp_params(own))
            reply = unpack_qp_params(_recv_exact(client, rdma_probe.FRAME_BYTES))
    finally:
        stop.set()
        thread.join(timeout=5)
    assert reply.qpn == qps[-1].qp_num
    assert reply.rkey == resources.rkey
    assert not thread.is_alive()
