"""RDMA 真实通道：pyverbs 假模块覆盖帧、GID、MTU、WR 参数、CQ 状态、abort、close。"""

import socket
import sys
import threading
import types
from types import SimpleNamespace

import pytest

from kvferry_connector.frame import AUTH_HEADER_SIZE, AUTH_MAGIC, FRAME_AUTH
from kvferry_connector.rdma import RdmaError
from kvferry_connector.rdma_pyverbs import (
    EXCHANGE_MAGIC,
    EXCHANGE_PREAMBLE,
    QP_PARAMS,
    PyverbsDevice,
)

IPV4_GID = bytes.fromhex("00000000000000000000ffff7f000001")
LINK_LOCAL_GID = bytes([0xFE, 0x80] + [0] * 14)


def _gid_str(raw: bytes) -> str:
    """pyverbs GID.gid 的真实形态：8 组 4 位十六进制、冒号分隔。"""
    return ":".join(f"{int.from_bytes(raw[i : i + 2], 'big'):04x}" for i in range(0, 16, 2))


# ------------------------------------------------------------- 假 pyverbs

class _FakeState:
    def __init__(self) -> None:
        self.qps: list = []
        self.mrs: list = []
        self.close_order: list[str] = []
        self.qp_seq = 0
        self.mr_seq = 0
        self.failing_status: int | None = None
        self.context_names: list[str] = []


def _build_fake_pyverbs(state: _FakeState) -> dict[str, types.ModuleType]:
    class FakeGID:
        def __init__(self, val=None) -> None:
            if val is None:
                self._raw = b"\x00" * 16
            elif isinstance(val, (bytes, bytearray)):
                self._raw = bytes(val)
            else:
                self._raw = bytes.fromhex(str(val).replace(":", ""))

        @property
        def gid(self) -> str:
            # 真实 GID.gid 是 8 组冒号分隔字符串，不是 bytes。
            return _gid_str(self._raw)

    class FakePortAttr:
        active_mtu = 3  # 1024 字节
        state = 4
        gid_tbl_len = 2

    class FakeDevice:
        def __init__(self, name: str) -> None:
            self.name = name

    class FakeContext:
        def __init__(self, **kwargs) -> None:
            # 真实 Context 只收关键字参数，name= 为设备名。
            name = kwargs.get("name")
            if name is None:
                raise TypeError("Context requires name=")
            self.name = name
            state.context_names.append(name)

        def query_port(self, _port: int) -> FakePortAttr:
            return FakePortAttr()

        def query_gid(self, _port: int, index: int) -> FakeGID:
            return FakeGID(IPV4_GID if index == 1 else LINK_LOCAL_GID)

        def close(self) -> None:
            state.close_order.append("context")

    class FakePD:
        def __init__(self, _ctx: FakeContext) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True
            state.close_order.append("pd")

    class FakeWC:
        def __init__(self, wr_id: int, status: int, byte_len: int) -> None:
            self.wr_id = wr_id
            self.status = status
            self.byte_len = byte_len

    class FakePollCqAttr:
        # 真实 PollCqAttr 只有 comp_mask，多余属性赋值会 AttributeError。
        __slots__ = ("comp_mask",)

        def __init__(self) -> None:
            self.comp_mask = 0

    class FakeCQ:
        def __init__(self, _ctx: FakeContext, cqe: int = 0, comp_vector: int = 0) -> None:
            self.queue: list[FakeWC] = []
            self.cqe = cqe

        def enqueue(self, wc: FakeWC) -> None:
            self.queue.append(wc)

        def poll(self, num_entries: int = 1) -> tuple[int, list[FakeWC]]:
            # 真实签名：CQ.poll(num_entries) 返回 (npolled, wcs)。
            count = min(int(num_entries), len(self.queue))
            wcs = self.queue[:count]
            del self.queue[:count]
            return count, wcs

        def close(self) -> None:
            state.close_order.append("cq")

    class FakeGlobalRoute:
        def __init__(
            self, dgid=None, flow_label: int = 0, sgid_index: int = 0,
            hop_limit: int = 1, traffic_class: int = 0,
        ) -> None:
            self.dgid = dgid
            self.flow_label = flow_label
            self.sgid_index = sgid_index
            self.hop_limit = hop_limit
            self.traffic_class = traffic_class

    class FakeAHAttr:
        # 真实 AHAttr 直接暴露 dgid/sgid_index 属性，没有 grh 子对象；global 时
        # 必须在构造里给 gr，之后整体赋给 QPAttr.ah_attr 才写回。
        __slots__ = ("is_global", "port_num", "_dgid", "_sgid_index")

        def __init__(
            self,
            dlid: int = 0,
            sl: int = 0,
            src_path_bits: int = 0,
            static_rate: int = 0,
            is_global: int = 0,
            port_num: int = 1,
            gr=None,
        ) -> None:
            if is_global and gr is None:
                raise AssertionError("global AHAttr requires gr=")
            self.is_global = is_global
            self.port_num = port_num
            self._dgid = gr.dgid.gid if gr is not None and gr.dgid is not None else None
            self._sgid_index = gr.sgid_index if gr is not None else 0

        def _clone(self):
            clone = object.__new__(FakeAHAttr)
            clone.is_global = self.is_global
            clone.port_num = self.port_num
            clone._dgid = self._dgid
            clone._sgid_index = self._sgid_index
            return clone

        @property
        def dgid(self):
            return self._dgid

        @dgid.setter
        def dgid(self, val) -> None:
            if self.is_global:
                if not isinstance(val, str):
                    raise TypeError("dgid must be a 32-digit hex string")
                self._dgid = val

        @property
        def sgid_index(self):
            return self._sgid_index

        @sgid_index.setter
        def sgid_index(self, val) -> None:
            self._sgid_index = val

    class FakeQPAttr:
        def __init__(
            self, qp_state=None, cur_qp_state=None, port_num: int = 1, path_mtu: int = 0
        ) -> None:
            self.qp_state = qp_state
            self.path_mtu = path_mtu
            self.dest_qp_num = 0
            self.rq_psn = 0
            self.max_dest_rd_atomic = 0
            self.min_rnr_timer = 0
            self._ah_attr = FakeAHAttr()
            self.sq_psn = 0
            self.timeout = 0
            self.retry_cnt = 0
            self.rnr_retry = 0
            self.max_rd_atomic = 0
            self.port_num = 0
            self.pkey_index = 0
            self.qp_access_flags = 0

        @property
        def ah_attr(self):
            # 真实 QPAttr.ah_attr getter 返回新对象，就地改字段不会写回。
            return self._ah_attr._clone()

        @ah_attr.setter
        def ah_attr(self, val) -> None:
            self._ah_attr = val._clone()

    class FakeQPCap:
        def __init__(self, max_send_wr=0, max_recv_wr=0, max_send_sge=0, max_recv_sge=0) -> None:
            self.max_send_wr = max_send_wr
            self.max_recv_wr = max_recv_wr
            self.max_send_sge = max_send_sge
            self.max_recv_sge = max_recv_sge

    class FakeQPInitAttr:
        def __init__(self, qp_type=None, scq=None, rcq=None, cap=None) -> None:
            self.qp_type = qp_type
            self.scq = scq
            self.rcq = rcq
            self.cap = cap

    class FakeSGE:
        def __init__(self, addr: int, length: int, lkey: int) -> None:
            self.addr = addr
            self.length = length
            self.lkey = lkey

    class FakeSendWR:
        # 真实 SendWR 的 sg= 是 SGE 列表，copy_sg_array 按 sg[i] 取元素。
        def __init__(
            self,
            wr_id: int = 0,
            opcode=None,
            num_sge: int = 0,
            imm_data: int = 0,
            sg=None,
            send_flags: int = 0,
            next_wr=None,
        ) -> None:
            self.num_sge = num_sge
            self.sg = list(sg or [])
            self.opcode = opcode
            self.wr_id = wr_id
            self.rdma = None

        def set_wr_rdma(self, rkey: int, addr: int) -> None:
            self.rdma = (rkey, addr)

    class FakeQP:
        def __init__(self, _pd: FakePD, init_attr: FakeQPInitAttr) -> None:
            state.qp_seq += 1
            self.qp_num = 5000 + state.qp_seq
            self.cq = init_attr.scq
            self.transitions: list[str] = []
            self.posted: list[FakeSendWR] = []
            self.closed = False
            state.qps.append(self)

        def to_init(self, _attr: FakeQPAttr) -> None:
            self.transitions.append("init")

        def to_rtr(self, attr: FakeQPAttr) -> None:
            self.transitions.append("rtr")
            self.rtr_attr = attr

        def to_rts(self, attr: FakeQPAttr) -> None:
            self.transitions.append("rts")
            self.rts_attr = attr

        def modify(self, attr: FakeQPAttr, comp_mask: int) -> None:
            # 真实 QP 无 to_err/to_reset，撤读经 modify(IBV_QP_STATE) 改状态。
            if attr.qp_state == enums.ibv_qp_state.IBV_QPS_ERR:
                self.transitions.append("err")
            elif attr.qp_state == enums.ibv_qp_state.IBV_QPS_RESET:
                self.transitions.append("reset")
            else:
                self.transitions.append("modify")

        def post_send(self, wr: FakeSendWR) -> None:
            self.posted.append(wr)
            status = 0 if state.failing_status is None else state.failing_status
            length = wr.sg[0].length if wr.sg else 0
            self.cq.enqueue(FakeWC(wr.wr_id, status, length))

        def close(self) -> None:
            self.closed = True
            state.close_order.append("qp")

    class FakeMR:
        # 真实 MR 构造 (creator, length=0, access=0, address=None, ...)：注册既有
        # 内存须给 address=，注册后句柄只有 buf 没有 addr。
        def __init__(
            self,
            _pd: FakePD,
            length: int = 0,
            access: int = 0,
            address=None,
            implicit: bool = False,
            **kwargs,
        ) -> None:
            if address is None:
                raise AssertionError("MR must register existing memory with address=")
            state.mr_seq += 1
            self.buf = int(address)
            self.length = length
            self.lkey = 0x1000 + state.mr_seq
            self.rkey = 0x2000 + state.mr_seq
            self.closed = False
            state.mrs.append(self)

        def close(self) -> None:
            self.closed = True
            state.close_order.append("mr")

    # rdma-core v59+：具名枚举类承载成员，模块级不再平铺 IBV_* 常量。
    enums = types.ModuleType("pyverbs.libibverbs_enums")

    class _QPType:
        IBV_QPT_RC = 2

    class _QPState:
        IBV_QPS_RESET = 0
        IBV_QPS_INIT = 1
        IBV_QPS_RTR = 2
        IBV_QPS_RTS = 3
        IBV_QPS_ERR = 7

    class _AccessFlags:
        IBV_ACCESS_LOCAL_WRITE = 1
        IBV_ACCESS_REMOTE_READ = 2

    class _WROpcode:
        IBV_WR_RDMA_READ = 4

    class _WCStatus:
        IBV_WC_SUCCESS = 0

    class _QPAttrMask:
        IBV_QP_STATE = 1

    class _MTU:
        IBV_MTU_256 = 1
        IBV_MTU_512 = 2
        IBV_MTU_1024 = 3
        IBV_MTU_2048 = 4
        IBV_MTU_4096 = 5

    enums.ibv_qp_type = _QPType
    enums.ibv_qp_state = _QPState
    enums.ibv_access_flags = _AccessFlags
    enums.ibv_wr_opcode = _WROpcode
    enums.ibv_wc_status = _WCStatus
    enums.ibv_qp_attr_mask = _QPAttrMask
    enums.ibv_mtu = _MTU

    addr_mod = types.ModuleType("pyverbs.addr")
    addr_mod.AHAttr = FakeAHAttr
    addr_mod.GID = FakeGID
    addr_mod.GlobalRoute = FakeGlobalRoute

    device_mod = types.ModuleType("pyverbs.device")
    device_mod.Context = FakeContext
    device_mod.get_device_list = lambda: [FakeDevice("fake0")]

    cq_mod = types.ModuleType("pyverbs.cq")
    cq_mod.CQ = FakeCQ
    cq_mod.PollCqAttr = FakePollCqAttr

    mr_mod = types.ModuleType("pyverbs.mr")
    mr_mod.MR = FakeMR

    wr_mod = types.ModuleType("pyverbs.wr")
    wr_mod.SGE = FakeSGE
    wr_mod.SendWR = FakeSendWR

    pd_mod = types.ModuleType("pyverbs.pd")
    pd_mod.PD = FakePD

    qp_mod = types.ModuleType("pyverbs.qp")
    qp_mod.QP = FakeQP
    qp_mod.QPAttr = FakeQPAttr
    qp_mod.QPCap = FakeQPCap
    qp_mod.QPInitAttr = FakeQPInitAttr

    pkg = types.ModuleType("pyverbs")
    pkg.__path__ = []
    pkg.libibverbs_enums = enums
    pkg.addr = addr_mod
    pkg.device = device_mod
    pkg.cq = cq_mod
    pkg.mr = mr_mod
    pkg.pd = pd_mod
    pkg.qp = qp_mod
    pkg.wr = wr_mod

    return {
        "pyverbs": pkg,
        "pyverbs.libibverbs_enums": enums,
        "pyverbs.addr": addr_mod,
        "pyverbs.device": device_mod,
        "pyverbs.cq": cq_mod,
        "pyverbs.mr": mr_mod,
        "pyverbs.pd": pd_mod,
        "pyverbs.qp": qp_mod,
        "pyverbs.wr": wr_mod,
    }


@pytest.fixture
def fake_pyverbs(monkeypatch):
    state = _FakeState()
    modules = _build_fake_pyverbs(state)
    for name, module in modules.items():
        monkeypatch.setitem(sys.modules, name, module)
    return state


class Peer:
    def __init__(self, gid_index, gid, qpn, psn, mtu_code=3):
        self.gid_index = gid_index
        self.gid = gid
        self.qpn = qpn
        self.psn = psn
        self.mtu_code = mtu_code


def _recv_exact(conn: socket.socket, size: int) -> bytes:
    buf = bytearray()
    while len(buf) < size:
        chunk = conn.recv(size - len(buf))
        if not chunk:
            raise AssertionError("peer connection closed")
        buf.extend(chunk)
    return bytes(buf)


def _recv_auth_token(conn: socket.socket) -> str:
    head = _recv_exact(conn, AUTH_HEADER_SIZE)
    magic = int.from_bytes(head[0:4], "big")
    frame_type = head[4]
    length = int.from_bytes(head[6:8], "big")
    assert magic == AUTH_MAGIC
    assert frame_type == FRAME_AUTH
    tail = _recv_exact(conn, length + 4)
    return tail[:length].decode()


def _serve_exchange(
    listener: socket.socket,
    peers: list[Peer],
    received: list,
    auth_token: str | None = None,
) -> None:
    conn, _ = listener.accept()
    with conn:
        if auth_token is not None:
            assert _recv_auth_token(conn) == auth_token
        preamble = _recv_exact(conn, EXCHANGE_PREAMBLE.size)
        magic, count, _reserved = EXCHANGE_PREAMBLE.unpack(preamble)
        assert magic == EXCHANGE_MAGIC
        assert count == len(peers)
        for _ in range(count):
            received.append(QP_PARAMS.unpack(_recv_exact(conn, QP_PARAMS.size)))
        for peer in peers:
            conn.sendall(
                QP_PARAMS.pack(
                    peer.gid_index, peer.gid, peer.qpn, peer.psn, 0, 0, peer.mtu_code
                )
            )


def _start_exchange_server(peers: list[Peer], auth_token: str | None = None):
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    addr = f"127.0.0.1:{listener.getsockname()[1]}"
    received: list = []
    thread = threading.Thread(
        target=_serve_exchange,
        args=(listener, peers, received, auth_token),
        daemon=True,
    )
    thread.start()
    return listener, addr, received, thread


def _device(**kwargs) -> PyverbsDevice:
    return PyverbsDevice(**kwargs)


# ------------------------------------------------------------- 装配

def test_default_gid_is_ipv4_mapped(fake_pyverbs):
    """GID 缺省扫表取首个 IPv4-mapped 项（D237）。"""
    dev = _device(mtu_bytes=None)
    try:
        assert dev.gid_index == 1
    finally:
        dev.close()


def test_device_name_accepts_bytes_and_str(fake_pyverbs):
    """设备名兼容 pyverbs 的 bytes/str 两形态：自动选首台与按名匹配都用解码后名字。"""
    device_mod = sys.modules["pyverbs.device"]
    device_mod.get_device_list = lambda: [
        SimpleNamespace(name=b"rxe0"),
        SimpleNamespace(name=bytearray(b"rxe1")),
    ]
    auto_dev = _device()
    try:
        assert fake_pyverbs.context_names[-1] == "rxe0"
    finally:
        auto_dev.close()
    named_dev = _device(device_name="rxe1")
    try:
        assert fake_pyverbs.context_names[-1] == "rxe1"
    finally:
        named_dev.close()
    device_mod.get_device_list = lambda: [SimpleNamespace(name="rxe2")]
    str_dev = _device(device_name="rxe2")
    try:
        assert fake_pyverbs.context_names[-1] == "rxe2"
    finally:
        str_dev.close()


def test_configured_gid_index_overrides_scan(fake_pyverbs):
    """显式 gid_index 非零时跳过自动扫描（D237）。"""
    dev = _device(gid_index=1)
    try:
        assert dev.gid_index == 1
    finally:
        dev.close()


def test_mtu_takes_min_of_port_and_config(fake_pyverbs):
    """MTU 取端口 active 与配置较小值（D185）。"""
    default_dev = _device()
    smaller_dev = _device(mtu_bytes=512)
    larger_dev = _device(mtu_bytes=4096)
    try:
        assert default_dev.mtu == 1024
        assert smaller_dev.mtu == 512
        assert smaller_dev._mtu_code == 2
        assert larger_dev.mtu == 1024
        assert larger_dev._mtu_code == 3
    finally:
        default_dev.close()
        smaller_dev.close()
        larger_dev.close()


# ------------------------------------------------------------- 交换与三迁

def test_start_group_exchanges_frames_and_moves(fake_pyverbs):
    """先发前导与全部参数帧，再收对端帧迁 RTR、迁 RTS（D184、D185）。"""
    peers = [
        Peer(1, IPV4_GID, 7001, 0x100),
        Peer(1, bytes.fromhex("00000000000000000000ffff0a000002"), 7002, 0x101),
    ]
    listener, addr, received, thread = _start_exchange_server(peers)
    dev = _device()
    try:
        handles = dev.start_group("sn-0", addr, len(peers))
        thread.join(5)
        assert len(handles) == len(peers)

        qps = fake_pyverbs.qps
        assert [qp.qp_num for qp in qps] == [rp[2] for rp in received]
        assert [rp[0] for rp in received] == [1, 1]
        assert [rp[1] for rp in received] == [IPV4_GID, IPV4_GID]
        for index, qp in enumerate(qps):
            assert qp.transitions[:3] == ["init", "rtr", "rts"]
            assert qp.rtr_attr.dest_qp_num == peers[index].qpn
            assert qp.rtr_attr.ah_attr.dgid == _gid_str(peers[index].gid)
            assert qp.rtr_attr.rq_psn == peers[index].psn
            assert qp.rtr_attr.path_mtu == 3
            assert qp.rts_attr.sq_psn == index
    finally:
        dev.close()
        listener.close()


def test_start_group_sends_auth_frame_before_exchange_preamble(fake_pyverbs):
    """交换连接与数据帧连接同一鉴权口径（D316）：前导前先发 FrameAuth。"""
    peers = [Peer(1, IPV4_GID, 7001, 0x100)]
    listener, addr, received, thread = _start_exchange_server(
        peers, auth_token="channel-token"
    )
    dev = _device(auth_token="channel-token")
    try:
        handles = dev.start_group("sn-0", addr, 1)
        thread.join(5)
        assert len(handles) == 1
        assert received[0][0] == 1
    finally:
        dev.close()
        listener.close()


def test_start_group_takes_min_of_local_and_peer_mtu(fake_pyverbs):
    """对端更小的 path MTU 覆盖本端端口值（D185）：两端取 min。"""
    peers = [Peer(1, IPV4_GID, 7001, 0x100, mtu_code=2)]
    listener, addr, _received, thread = _start_exchange_server(peers)
    dev = _device()  # 本端 active_mtu=1024（编码 3）
    try:
        handles = dev.start_group("sn-0", addr, 1)
        thread.join(5)
        assert len(handles) == 1
        assert fake_pyverbs.qps[0].rtr_attr.path_mtu == 2
    finally:
        dev.close()
        listener.close()


# ------------------------------------------------------------- READ 与 CQ

def test_post_read_builds_wr_and_returns_completion(fake_pyverbs):
    """READ 用 IBV_WR_RDMA_READ 加 SGE 与 set_wr_rdma，CQ 按 wr_id 还原段（D185）。"""
    dev = _device()
    try:
        mr = dev.register_memory(memoryview(bytearray(4096)))
        qp = dev.create_qp()
        qp.post_read(
            request_id="req-1",
            block_id="blk-1",
            remote_addr=0x90000000,
            rkey=77,
            mr=mr,
            offset=128,
            length=512,
        )
        posted = fake_pyverbs.qps[-1].posted[-1]
        assert posted.opcode == 4  # IBV_WR_RDMA_READ
        assert posted.sg[0].addr == mr.addr + 128
        assert posted.sg[0].length == 512
        assert posted.sg[0].lkey == mr.lkey
        assert posted.rdma == (77, 0x90000000)

        completions = dev.poll(8, 0.0)
        assert len(completions) == 1
        done = completions[0]
        assert (done.block_id, done.request_id) == ("blk-1", "req-1")
        assert (done.offset, done.length) == (128, 512)
        assert done.status == "ok"
    finally:
        dev.close()


def test_cq_error_status_marks_segment_error(fake_pyverbs):
    """CQ 完成状态非成功时该段按失败返回（D185）。"""
    dev = _device()
    try:
        mr = dev.register_memory(memoryview(bytearray(4096)))
        qp = dev.create_qp()
        fake_pyverbs.failing_status = 5
        qp.post_read(
            request_id="req-1",
            block_id="blk-1",
            remote_addr=0x90000000,
            rkey=77,
            mr=mr,
            offset=0,
            length=512,
        )
        completions = dev.poll(8, 0.0)
        assert len(completions) == 1
        assert completions[0].status == "error"
    finally:
        dev.close()


def test_post_failure_raises_rdma_error(fake_pyverbs, monkeypatch):
    """运行期 post 失败抛 RdmaError（D185）。"""
    dev = _device()
    try:
        mr = dev.register_memory(memoryview(bytearray(4096)))
        qp = dev.create_qp()

        def boom(_wr):
            raise RuntimeError("post failed")

        fake_pyverbs.qps[-1].post_send = boom  # type: ignore[assignment]
        with pytest.raises(RdmaError):
            qp.post_read(
                request_id="req-1",
                block_id="blk-1",
                remote_addr=0x1,
                rkey=1,
                mr=mr,
                offset=0,
                length=32,
            )
    finally:
        dev.close()


def test_abort_moves_to_error_without_local_rehandshake(fake_pyverbs):
    """撤读只把 QP 迁 ERROR 并摘段，本地不重迁（D184、D185）：重交换由组负责。"""
    peers = [Peer(1, IPV4_GID, 7001, 0x100)]
    listener, addr, _received, thread = _start_exchange_server(peers)
    dev = _device()
    try:
        handles = dev.start_group("sn-0", addr, 1)
        thread.join(5)
        mr = dev.register_memory(memoryview(bytearray(4096)))
        handles[0].post_read(
            request_id="req-1",
            block_id="blk-1",
            remote_addr=0x90000000,
            rkey=77,
            mr=mr,
            offset=0,
            length=512,
        )
        withdrawn = handles[0].abort_pending("req-1")
        assert [seg.block_id for seg in withdrawn] == ["blk-1"]
        assert withdrawn[0].status == "aborted"
        transitions = fake_pyverbs.qps[-1].transitions
        # 只迁 ERROR，不本地 RESET/RTR/RTS；PSN 交给整组重交换。
        assert transitions == ["init", "rtr", "rts", "err"]
        assert "reset" not in transitions
        # 已摘除的段不再出现在完成事件里。
        assert dev.poll(8, 0.0) == []
    finally:
        dev.close()
        listener.close()


def test_close_group_destroys_qps_immediately(fake_pyverbs):
    """close_group 在设备存活期销毁组内 QP，不等到 close（D185）。"""
    dev = _device()
    try:
        handle = dev.create_qp()
        dev.close_group([handle])
        assert fake_pyverbs.qps[-1].closed
        assert fake_pyverbs.close_order == ["qp"]
    finally:
        dev.close()


def test_close_destroys_in_order(fake_pyverbs):
    """销毁顺序为 QP、MR、CQ、PD、Context（D185）。"""
    dev = _device()
    mr = dev.register_memory(memoryview(bytearray(1024)))
    assert mr.addr != 0
    dev.create_qp()
    dev.close()
    dev.close()
    assert fake_pyverbs.close_order == ["qp", "mr", "cq", "pd", "context"]
