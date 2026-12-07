"""RDMA 探针协议与口径判定的覆盖：帧编解码往返、发起方先发、口径判定、分段计划与 QP 迁移赋值（D236、D238、D239）。"""

from __future__ import annotations

import socket
import threading
from types import SimpleNamespace

import pytest
import rdma_probe
from rdma_probe import (
    QpParams,
    classify_caliber,
    exchange_qp_params,
    pack_qp_params,
    qp_to_init,
    qp_to_rtr,
    qp_to_rts,
    read_segment_plan,
    unpack_qp_params,
)


def _recv_exact(conn: socket.socket, want: int) -> bytes:
    buf = bytearray()
    while len(buf) < want:
        data = conn.recv(want - len(buf))
        if not data:
            raise RuntimeError("断流")
        buf.extend(data)
    return bytes(buf)


def test_qp_params_frame_roundtrip():
    # D239：六项编解码往返一致，帧长 40 字节；GID 展开文本与缩写文本编码同帧
    params = QpParams(
        gid_index=1,
        gid="::ffff:127.0.0.1",
        qpn=0x123456,
        psn=0xABCDEF,
        rkey=0x9ABCDE01,
        addr=2**40 + 7,
    )
    frame = pack_qp_params(params)
    assert len(frame) == rdma_probe.FRAME_BYTES == 40
    assert unpack_qp_params(frame) == params
    expanded = pack_qp_params(
        QpParams(
            gid_index=1,
            gid="0000:0000:0000:0000:0000:ffff:7f00:0001",
            qpn=0x123456,
            psn=0xABCDEF,
            rkey=0x9ABCDE01,
            addr=2**40 + 7,
        )
    )
    assert expanded == frame


def test_unpack_rejects_bad_frame():
    # D239：帧长不为 40 字节直接拒收
    with pytest.raises(ValueError):
        unpack_qp_params(b"\x00" * 39)


def test_probe_sends_frame_before_reading_reply():
    # D239：发起方先发己方参数帧，被动方收到后才回帧
    listener = socket.socket()
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    sink_params = QpParams(
        gid_index=2,
        gid="::ffff:127.0.0.1",
        qpn=777,
        psn=88,
        rkey=0x55AA,
        addr=2**32 + 3,
    )
    seen: list[QpParams] = []

    def sink() -> None:
        conn, _ = listener.accept()
        with conn:
            seen.append(unpack_qp_params(_recv_exact(conn, rdma_probe.FRAME_BYTES)))
            conn.sendall(pack_qp_params(sink_params))

    thread = threading.Thread(target=sink, daemon=True)
    thread.start()
    own = QpParams(gid_index=1, gid="::ffff:10.0.0.2", qpn=999, psn=66, rkey=0, addr=0)
    try:
        with socket.create_connection(
            ("127.0.0.1", listener.getsockname()[1]), timeout=5
        ) as conn:
            got = exchange_qp_params(conn, own)
    finally:
        thread.join(timeout=5)
        listener.close()
    assert seen == [own]
    assert got == sink_params


def test_classify_caliber_by_gid_form():
    # D236：取用 GID 为 IPv4 回环映射地址（::ffff:127.0.0.1）标 soft-roce，其余标 hardware
    assert classify_caliber("::ffff:127.0.0.1") == "soft-roce"
    assert classify_caliber("0000:0000:0000:0000:0000:ffff:7f00:0001") == "soft-roce"
    # 真机 RoCE v2 网卡的 GID 常为 IPv4 mapped 形态，标 hardware
    assert classify_caliber("::ffff:192.168.1.5") == "hardware"
    assert classify_caliber("::ffff:10.0.0.8") == "hardware"
    assert classify_caliber("fe80:0000:0000:0000:0200:00ff:fe00:0000") == "hardware"
    assert classify_caliber("2001:db8::1") == "hardware"


def test_segment_plan_splits_above_1gib():
    # D238：4096 MiB 档按 1 GiB 分四段，各段不超过 1 GiB，处于单 WR 上限 2 GiB 内
    mib = 1024**2
    assert read_segment_plan(8 * mib) == [8 * mib]
    assert read_segment_plan(64 * mib) == [64 * mib]
    assert read_segment_plan(1024 * mib) == [1024 * mib]
    plan = read_segment_plan(4096 * mib)
    assert plan == [1024 * mib] * 4
    assert all(seg <= rdma_probe.READ_SEGMENT_BYTES for seg in plan)
    assert all(seg <= 2 * 1024**3 for seg in plan)


class _FakeQP:
    def __init__(self) -> None:
        self.states: list[str] = []
        self.init_attr: SimpleNamespace | None = None
        self.rtr_attr: SimpleNamespace | None = None
        self.rts_attr: SimpleNamespace | None = None
        self.qp_num = 0x123456

    def to_init(self, attr) -> None:
        self.states.append("INIT")
        self.init_attr = attr

    def to_rtr(self, attr) -> None:
        self.states.append("RTR")
        self.rtr_attr = attr

    def to_rts(self, attr) -> None:
        self.states.append("RTS")
        self.rts_attr = attr


def test_qp_moves_assign_attributes(monkeypatch):
    # D239：三迁的属性赋值，attr 构造注入假对象不触 pyverbs
    remote = QpParams(
        gid_index=2,
        gid="::ffff:127.0.0.1",
        qpn=0x654321,
        psn=0x11,
        rkey=0x51,
        addr=2**30,
    )
    monkeypatch.setattr(rdma_probe, "_init_attr", lambda: SimpleNamespace())
    monkeypatch.setattr(
        rdma_probe,
        "_rtr_attr",
        lambda remote, sgid_index, port_num: SimpleNamespace(sgid_index=sgid_index),
    )
    monkeypatch.setattr(rdma_probe, "_rts_attr", lambda: SimpleNamespace())
    qp = _FakeQP()
    qp_to_init(qp, port_num=1)
    qp_to_rtr(qp, remote, sgid_index=1, port_num=1)
    qp_to_rts(qp, 0)
    assert qp.states == ["INIT", "RTR", "RTS"]
    assert qp.init_attr.pkey_index == 0
    assert qp.init_attr.port_num == 1
    assert qp.rtr_attr.dest_qp_num == remote.qpn
    assert qp.rtr_attr.rq_psn == remote.psn
    assert qp.rtr_attr.max_dest_rd_atomic == 1
    assert qp.rtr_attr.min_rnr_timer == 12
    assert qp.rtr_attr.sgid_index == 1
    assert qp.rts_attr.timeout == 14
    assert qp.rts_attr.retry_cnt == 7
    assert qp.rts_attr.rnr_retry == 7
    assert qp.rts_attr.sq_psn == 0
    assert qp.rts_attr.max_rd_atomic == 1
