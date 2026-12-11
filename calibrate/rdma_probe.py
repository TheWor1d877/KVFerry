"""RDMA 端到端探针实现：sink 客户端协议、QP 三迁、分块 READ 与 MR 注册测量，链路形态判定（D236、D238、D239）。"""

from __future__ import annotations

import argparse
import ctypes
import socket
import struct
import sys
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

FRAME_BYTES = 40  # D239：QP 参数帧 40 字节定长，六项网络字节序
READ_SEGMENT_BYTES = 1024**3  # D238：4096 MiB 档按不超过 1 GiB 分段
PORT_NUM = 1
CALIBER_HARDWARE = "hardware"  # D236
CALIBER_SOFT_ROCE = "soft-roce"  # D236

_MIB_BYTES = 1024**2
_FRAME_LAYOUT = "!I16sIIIQ"  # gid_index、gid(16B)、qpn、psn、rkey、addr（D239）
_IPV4_MAPPED_PREFIX = b"\x00" * 10 + b"\xff\xff"


@dataclass(frozen=True)
class QpParams:
    """40 字节 QP 参数帧六项：gid_index、gid、qpn、psn、rkey、addr（D239）。"""

    gid_index: int
    gid: str
    qpn: int
    psn: int
    rkey: int
    addr: int


class PeerMemUnavailableError(RuntimeError):
    """显存 MR 注册失败，rdma-hbm 行按无 peermem 支持跳过（D240）。"""


def pack_qp_params(params: QpParams) -> bytes:
    """把六项 QP 参数编成 40 字节定长帧，gid 文本转 16 字节网络序地址（D239）。"""
    gid_raw = socket.inet_pton(socket.AF_INET6, params.gid)
    return struct.pack(
        _FRAME_LAYOUT,
        params.gid_index,
        gid_raw,
        params.qpn,
        params.psn,
        params.rkey,
        params.addr,
    )


def unpack_qp_params(frame: bytes) -> QpParams:
    """把 40 字节参数帧解回六项，gid 还原为文本形式（D239）。"""
    if len(frame) != FRAME_BYTES:
        raise ValueError(f"QP 参数帧须为 {FRAME_BYTES} 字节，得到 {len(frame)}（D239）")
    gid_index, gid_raw, qpn, psn, rkey, addr = struct.unpack(_FRAME_LAYOUT, frame)
    gid = socket.inet_ntop(socket.AF_INET6, gid_raw)
    return QpParams(
        gid_index=gid_index, gid=gid, qpn=qpn, psn=psn, rkey=rkey, addr=addr
    )


def classify_caliber(gid: str) -> str:
    """按取用 GID 判定行口径：IPv4 回环映射地址（::ffff:127.0.0.1）标 soft-roce，其余标 hardware（D236）。"""
    try:
        raw = socket.inet_pton(socket.AF_INET6, gid.strip())
    except OSError:
        return CALIBER_HARDWARE
    # 真机 RoCE v2 网卡的 GID 也常为 IPv4 mapped 形态，只有 IPv4 部分落在
    # 127.0.0.0/8（本机环回地址，rxe 挂 lo）才判 soft-roce，其余一律 hardware
    if raw[:12] == _IPV4_MAPPED_PREFIX and raw[12] == 0x7F:
        return CALIBER_SOFT_ROCE
    return CALIBER_HARDWARE


def read_segment_plan(block_bytes: int) -> list[int]:
    """按 D238 给出 READ 分段计划：各段不超过 1 GiB，4096 MiB 档分四段。"""
    if block_bytes <= 0:
        raise ValueError(f"块字节数须为正数: {block_bytes}")
    full, rem = divmod(block_bytes, READ_SEGMENT_BYTES)
    plan = [READ_SEGMENT_BYTES] * full
    if rem:
        plan.append(rem)
    return plan


def _expand_gid(gid_text: str) -> str:
    """任意 IPv6 文本归一为八组四位十六进制的展开形式（pyverbs GID 仅接受该形式）。"""
    raw = socket.inet_pton(socket.AF_INET6, gid_text)
    return ":".join(f"{raw[i * 2]:02x}{raw[i * 2 + 1]:02x}" for i in range(8))


def default_device() -> str:
    """设备缺省取枚举出的首个 RDMA 设备；枚举为空时按缺装置报错（D237）。"""
    try:
        names = sorted(p.name for p in Path("/sys/class/infiniband").iterdir())
    except OSError as exc:
        raise RuntimeError(f"无可用 RDMA 设备（D237）: {exc}") from exc
    if not names:
        raise RuntimeError("无可用 RDMA 设备：设备枚举为空（D237）")
    return names[0]


def default_gid_index(ctx, port_num: int = PORT_NUM) -> int:
    """GID 索引缺省取 GID 表首个 IPv4 mapped 项，无路由项跳过（D237）。"""
    gid_tbl_len = ctx.query_port(port_num).gid_tbl_len
    for index in range(gid_tbl_len):
        try:
            gid = str(ctx.query_gid(port_num, index))
        except Exception:
            continue
        try:
            raw = socket.inet_pton(socket.AF_INET6, gid.strip())
        except OSError:
            continue
        if raw[:12] == _IPV4_MAPPED_PREFIX:
            return index
    raise RuntimeError("GID 表无 IPv4 mapped 项，须显式指定 GID 索引（D237）")


def _init_attr():
    """INIT 态属性：两端均放开 REMOTE_READ，READ 目标端依赖该标志（D239）。"""
    import pyverbs.libibverbs_enums as e
    from pyverbs.qp import QPAttr

    attr = QPAttr(qp_state=e.ibv_qp_state.IBV_QPS_INIT)
    attr.qp_access_flags = (
        e.ibv_access_flags.IBV_ACCESS_LOCAL_WRITE
        | e.ibv_access_flags.IBV_ACCESS_REMOTE_READ
    )
    return attr


def _rtr_attr(remote: QpParams, sgid_index: int, port_num: int):
    """RTR 态属性：AH 路由取对端 GID 与本端 sgid_index（D239）。"""
    import pyverbs.libibverbs_enums as e
    from pyverbs.addr import GID, AHAttr, GlobalRoute
    from pyverbs.qp import QPAttr

    attr = QPAttr(qp_state=e.ibv_qp_state.IBV_QPS_RTR)
    attr.path_mtu = e.ibv_mtu.IBV_MTU_2048
    attr.ah_attr = AHAttr(
        is_global=1,
        port_num=port_num,
        gr=GlobalRoute(
            dgid=GID(_expand_gid(remote.gid)), sgid_index=sgid_index, hop_limit=1
        ),
    )
    return attr


def _rts_attr():
    import pyverbs.libibverbs_enums as e
    from pyverbs.qp import QPAttr

    return QPAttr(qp_state=e.ibv_qp_state.IBV_QPS_RTS)


def qp_to_init(qp, port_num: int = PORT_NUM) -> None:
    """QP 第一迁：INIT，置 pkey、端口与访问标志（D239）。"""
    attr = _init_attr()
    attr.pkey_index = 0
    attr.port_num = port_num
    qp.to_init(attr)


def qp_to_rtr(qp, remote: QpParams, sgid_index: int, port_num: int = PORT_NUM) -> None:
    """QP 第二迁：RTR，对端三项（qpn、psn、gid）来自参数帧（D239）。"""
    attr = _rtr_attr(remote, sgid_index, port_num)
    attr.dest_qp_num = remote.qpn
    attr.rq_psn = remote.psn
    attr.max_dest_rd_atomic = 1
    attr.min_rnr_timer = 12
    qp.to_rtr(attr)


def qp_to_rts(qp, sq_psn: int) -> None:
    """QP 第三迁：RTS，发起方专用（D239）。"""
    attr = _rts_attr()
    attr.timeout = 14
    attr.retry_cnt = 7
    attr.rnr_retry = 7
    attr.sq_psn = sq_psn
    attr.max_rd_atomic = 1
    qp.to_rts(attr)


def exchange_qp_params(conn: socket.socket, own: QpParams) -> QpParams:
    """发起方协议：先发己方参数帧，再收被动方回帧（D239）。"""
    conn.sendall(pack_qp_params(own))
    return unpack_qp_params(_recv_exact(conn, FRAME_BYTES))


def _recv_exact(conn: socket.socket, want: int) -> bytes:
    buf = bytearray()
    while len(buf) < want:
        data = conn.recv(want - len(buf))
        if not data:
            raise RuntimeError("QP 参数帧接收断流（D239）")
        buf.extend(data)
    return bytes(buf)


def _parse_host_port(addr: str) -> tuple[str, int]:
    text = (addr or "").strip()
    host, sep, port_text = text.rpartition(":")
    if not sep or not host:
        raise ValueError(f"sink 地址须为 HOST:PORT: {addr!r}（D239）")
    try:
        port = int(port_text)
    except ValueError:
        raise ValueError(f"sink 端口不是整数: {addr!r}（D239）") from None
    if not 1 <= port <= 65535:
        raise ValueError(f"sink 端口超出 1-65535: {addr!r}（D239）")
    return host, port


class _HbmBuffer:
    """rdma-hbm 本地缓冲：MR 与设备指针一起释放（D240）。"""

    def __init__(self, mr, cuda: _CudaMemory, device_ptr: int) -> None:
        self._mr = mr
        self._cuda = cuda
        self._device_ptr = device_ptr

    @property
    def buf(self) -> int:
        return self._mr.buf

    @property
    def lkey(self) -> int:
        return self._mr.lkey

    def close(self) -> None:
        self._mr.close()
        self._cuda.free_device(self._device_ptr)


class _CudaMemory:
    """libcuda 最小封装：rdma-hbm 探针的显存分配与释放（D240）。"""

    def __init__(self) -> None:
        try:
            self._lib = ctypes.CDLL("libcuda.so.1")
        except OSError as exc:
            raise PeerMemUnavailableError(
                f"libcuda 不可用，无 peermem 支持（D240）: {exc}"
            ) from exc
        lib = self._lib
        lib.cuInit.argtypes = [ctypes.c_int]
        lib.cuDeviceGet.argtypes = [ctypes.POINTER(ctypes.c_int), ctypes.c_int]
        lib.cuDevicePrimaryCtxRetain.argtypes = [
            ctypes.POINTER(ctypes.c_void_p),
            ctypes.c_int,
        ]
        lib.cuCtxSetCurrent.argtypes = [ctypes.c_void_p]
        lib.cuMemAlloc_v2.argtypes = [ctypes.POINTER(ctypes.c_uint64), ctypes.c_size_t]
        lib.cuMemFree_v2.argtypes = [ctypes.c_uint64]
        self._check(lib.cuInit(0), "cuInit")
        device = ctypes.c_int()
        self._check(lib.cuDeviceGet(ctypes.byref(device), 0), "cuDeviceGet")
        ctx = ctypes.c_void_p()
        self._check(
            lib.cuDevicePrimaryCtxRetain(ctypes.byref(ctx), device),
            "cuDevicePrimaryCtxRetain",
        )
        self._check(lib.cuCtxSetCurrent(ctx), "cuCtxSetCurrent")

    def _check(self, result: int, name: str) -> None:
        if int(result) != 0:
            raise PeerMemUnavailableError(
                f"{name} 失败，返回码 {result}，无 peermem 支持（D240）"
            )

    def alloc_device(self, size: int) -> int:
        ptr = ctypes.c_uint64()
        self._check(
            self._lib.cuMemAlloc_v2(ctypes.byref(ptr), ctypes.c_size_t(size)),
            "cuMemAlloc",
        )
        return ptr.value

    def free_device(self, ptr: int) -> None:
        self._check(self._lib.cuMemFree_v2(ctypes.c_uint64(ptr)), "cuMemFree")


_CUDA: _CudaMemory | None = None


def _cuda() -> _CudaMemory:
    global _CUDA
    if _CUDA is None:
        _CUDA = _CudaMemory()
    return _CUDA


class _ReadSession:
    """一次连接内的 READ 计时：逐段 post，档耗时按首段发起到末段完成计（D238）。"""

    def __init__(self, qp, cq, remote: QpParams) -> None:
        self._qp = qp
        self._cq = cq
        self._remote = remote

    def run_reads(self, mr, plan: list[int], reps: int) -> list[float]:
        import pyverbs.libibverbs_enums as e
        from pyverbs.wr import SGE, SendWR

        times: list[float] = []
        for attempt in range(reps + 1):
            start = time.perf_counter()
            offset = 0
            for seg_index, seg in enumerate(plan, start=1):
                wr = SendWR(
                    wr_id=seg_index,
                    opcode=e.ibv_wr_opcode.IBV_WR_RDMA_READ,
                    num_sge=1,
                    sg=[SGE(mr.buf + offset, seg, mr.lkey)],
                )
                wr.set_wr_rdma(self._remote.rkey, self._remote.addr + offset)
                self._qp.post_send(wr)
                offset += seg
            self._wait_completions(len(plan))
            elapsed = time.perf_counter() - start
            if attempt:
                times.append(elapsed)
        return times

    def _wait_completions(self, count: int) -> None:
        import pyverbs.libibverbs_enums as e

        done = 0
        while done < count:
            num, wcs = self._cq.poll(4)
            for i in range(num):
                wc = wcs[i]
                if wc.status != e.ibv_wc_status.IBV_WC_SUCCESS:
                    raise RuntimeError(f"RDMA READ 完成状态异常: {wc.status}")
                if wc.opcode != e.ibv_wc_opcode.IBV_WC_RDMA_READ:
                    raise RuntimeError(f"完成事件不是 RDMA READ: {wc.opcode}")
                done += 1


class PyverbsProbe:
    """verbs RC 客户端探针：连 sink 换参、QP 三迁、五档分块 READ 计时（D237、D238）。"""

    def __init__(
        self,
        sink: str,
        device: str | None = None,
        gid_index: int | None = None,
        port_num: int = PORT_NUM,
    ) -> None:
        self._sink_addr = _parse_host_port(sink)
        self._device = device or default_device()
        from pyverbs.device import Context
        from pyverbs.pd import PD

        self._port_num = port_num
        self._ctx = Context(name=self._device)
        self._gid_index = (
            gid_index
            if gid_index is not None
            else default_gid_index(self._ctx, port_num)
        )
        self._gid = str(self._ctx.query_gid(port_num, self._gid_index))
        self._caliber = classify_caliber(self._gid)
        self._pd = PD(self._ctx)
        self._psn = 0

    @property
    def caliber(self) -> str:
        """链路形态口径，随取用 GID 自动判定（D236）。"""
        return self._caliber

    @property
    def device(self) -> str:
        return self._device

    @property
    def gid_index(self) -> int:
        return self._gid_index

    def measure_block_times(
        self, path: str, block_mib: float, reps: int
    ) -> list[float]:
        """单档多次 READ 计时，返回不含预热的耗时列表，单位秒（D238）。"""
        if path == "rdma-pinned":
            return self._measure(block_mib, reps, host_buffer=True)
        if path == "rdma-hbm":
            return self._measure(block_mib, reps, host_buffer=False)
        raise RuntimeError(f"未知 RDMA 路径: {path}（D180）")

    def measure_mr_registration(self, register_bytes: int) -> float:
        """MR 注册一次性耗时，注册主机内存 MR 后立即释放（D181、R115）。"""
        import pyverbs.libibverbs_enums as e
        from pyverbs.mr import MR

        start = time.perf_counter()
        mr = MR(self._pd, register_bytes, e.ibv_access_flags.IBV_ACCESS_LOCAL_WRITE)
        elapsed = time.perf_counter() - start
        mr.close()
        return elapsed

    def close(self) -> None:
        self._pd.close()
        self._ctx.close()

    def _measure(self, block_mib: float, reps: int, host_buffer: bool) -> list[float]:
        # 小数档（工作点锚点）按四舍五入折算字节数
        block_bytes = int(round(block_mib * _MIB_BYTES))
        plan = read_segment_plan(block_bytes)
        mr = self._register_local_buffer(block_bytes, host_buffer)
        try:
            with self._session() as session:
                return session.run_reads(mr, plan, reps)
        finally:
            mr.close()

    def _register_local_buffer(self, block_bytes: int, host_buffer: bool):
        import pyverbs.libibverbs_enums as e
        from pyverbs.mr import MR

        access = e.ibv_access_flags.IBV_ACCESS_LOCAL_WRITE
        if host_buffer:
            return MR(self._pd, block_bytes, access)
        # rdma-hbm（D240）：显存指针经 MR(address=) 注册，无 peermem 支持时报跳过错误
        cuda = _cuda()
        device_ptr = cuda.alloc_device(block_bytes)
        try:
            mr = MR(self._pd, block_bytes, access, address=device_ptr)
        except Exception as exc:
            cuda.free_device(device_ptr)
            raise PeerMemUnavailableError(
                f"显存 MR 注册失败，无 peermem 支持（D240）: {exc}"
            ) from exc
        return _HbmBuffer(mr, cuda, device_ptr)

    @contextmanager
    def _session(self):
        """测量会话：建 QP 迁 INIT 后连 sink 换参，收帧再迁 RTR、RTS（D239）。"""
        import pyverbs.libibverbs_enums as e
        from pyverbs.cq import CQ
        from pyverbs.qp import QPCap, QPInitAttr

        cq = CQ(self._ctx, 16)
        init = QPInitAttr(
            qp_type=e.ibv_qp_type.IBV_QPT_RC,
            scq=cq,
            rcq=cq,
            cap=QPCap(16, 16, 1, 1),
        )
        from pyverbs.qp import QP

        qp = QP(self._pd, init)
        conn = None
        try:
            qp_to_init(qp, port_num=self._port_num)
            own = QpParams(
                gid_index=self._gid_index,
                gid=self._gid,
                qpn=qp.qp_num,
                psn=self._psn,
                rkey=0,
                addr=0,
            )
            conn = socket.create_connection(self._sink_addr)
            remote = exchange_qp_params(conn, own)
            qp_to_rtr(qp, remote, sgid_index=self._gid_index, port_num=self._port_num)
            qp_to_rts(qp, own.psn)
            yield _ReadSession(qp, cq, remote)
        finally:
            if conn is not None:
                conn.close()
            qp.close()
            cq.close()


def main(argv: list[str] | None = None) -> int:
    """人工联调入口：连 sink 实测五档块读并打印耗时与口径（D237、D238）。"""
    parser = argparse.ArgumentParser(
        prog="rdma_probe.py",
        description="RDMA 端到端探针：连 sink 换参后逐档 READ 计时（D237、D238）",
    )
    parser.add_argument(
        "--sink", required=True, help="RDMA sink 地址 HOST:PORT（D239）"
    )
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
        "--reps", type=int, default=5, help="每档实测次数，预热一次不计入"
    )
    parser.add_argument(
        "--blocks",
        default="8,64,256,1024,4096",
        help="逗号分隔的档位列表 MiB，缺省五档（D238）；memlock 受限时可用小档联调",
    )
    parser.add_argument(
        "--path",
        default="rdma-pinned",
        choices=("rdma-pinned", "rdma-hbm"),
        help="测量行键，缺省 rdma-pinned",
    )
    args = parser.parse_args(argv)
    try:
        probe = PyverbsProbe(
            sink=args.sink, device=args.device, gid_index=args.gid_index
        )
    except Exception as exc:
        print(f"探针启动失败: {exc}", file=sys.stderr)
        return 1
    print(
        f"设备 {probe.device}，GID 索引 {probe.gid_index}，口径 {probe.caliber}",
        file=sys.stderr,
    )
    for block_mib in (int(item) for item in args.blocks.split(",")):
        times = probe.measure_block_times(args.path, block_mib, args.reps)
        print(f"{args.path} {block_mib} MiB: {times}")
    probe.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
