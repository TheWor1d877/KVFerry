"""RDMA 真实通道（D184、D185）：pyverbs 实现 VerbsDevice 契约。

装配顺序为打开设备、建 PD、建 CQ、建 RC QP 并迁 INIT、注册 MR；QP 组建立时
先发交换前导与全部 QP 参数帧，再收对端帧迁 RTR、迁 RTS。READ 用
SendWR(opcode=IBV_WR_RDMA_READ) 加 SGE 与 set_wr_rdma(rkey, remote_addr)，CQ
轮询按 wr_id 还原段；GID 缺省扫 IPv4-mapped 项，可配置覆盖；MTU 取端口
active 与配置的较小值；撤读用 QP ERROR 后重建并重握手。import 失败或设备缺失
抛 RdmaUnavailable，运行期 post 失败抛 RdmaError。
"""

from __future__ import annotations

import ctypes
import logging
import struct
import threading
import time
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

from .frame import encode_auth
from .path import RdmaUnavailable
from .rdma import (
    RDMA_OK,
    MrHandle,
    QpHandle,
    RdmaCompletion,
    RdmaError,
    VerbsDevice,
)

logger = logging.getLogger(__name__)

# 交换前导：定长 40 字节，前 8 字节为魔数与 QP 数，其余保留置零。存储节点
# 数据通道先校验鉴权帧，再 peek 4 字节命中魔数转交换处理（D184、D316）。
EXCHANGE_MAGIC = 0x4B564658  # "KVFX"
EXCHANGE_PREAMBLE = struct.Struct("!II32s")
# QP 参数帧：gid_index(4)、gid(16)、qpn(4)、psn(4)、rkey(4)、addr(8)、mtu(4)，
# 共 44 字节，与存储节点交换协议同布局（D184、D239）。传输面 rkey 与 addr 置零
# 占位；mtu 是本端 path MTU 编码，两端各取 min(local, peer)（D185）。
QP_PARAMS = struct.Struct("!I16sIIIQI")
EXCHANGE_TIMEOUT_S = 5.0

# IB 规范 path MTU 编码到字节的映射（D239）。
_MTU_CODE_TO_BYTES = {1: 256, 2: 512, 3: 1024, 4: 2048, 5: 4096}
# RTS 本地重传参数与被动方 RTR 参数，取值与存储侧装配器同口径（D185、D239）。
_RTS_TIMEOUT = 14
_RTS_RETRY = 7
_RTS_RNR_RETRY = 7
_RTR_MAX_RD_ATOMIC = 1
_RTR_MIN_RNR_TIMER = 12
_DEFAULT_PSN = 0


def _load_pyverbs() -> SimpleNamespace:
    """惰性加载 pyverbs 运行栈，缺失按装配失败抛 RdmaUnavailable（D121）。"""
    try:
        import pyverbs

        # rdma-core v59 起删除 pyverbs.enums，枚举成员在 pyverbs.libibverbs_enums
        # 的具名枚举类下（如 ibv_qp_state.IBV_QPS_RTR）。部署底座为
        # vllm/vllm-openai:v0.34.0（Ubuntu 24.04），标定运行栈按 D237 取
        # rdma-core 61.0，走 v59+ 单一导入路径，不做版本双分支。
        from pyverbs import device as pv_device
        from pyverbs import libibverbs_enums as enums
        from pyverbs.addr import GID, AHAttr, GlobalRoute
        from pyverbs.cq import CQ
        from pyverbs.mr import MR
        from pyverbs.pd import PD
        from pyverbs.qp import QP, QPAttr, QPCap, QPInitAttr
        from pyverbs.wr import SGE, SendWR
    except Exception as exc:  # ImportError 与 pyverbs 内部加载错误同待遇
        raise RdmaUnavailable(f"pyverbs unavailable: {exc}") from exc
    return SimpleNamespace(
        pyverbs=pyverbs,
        enums=enums,
        device=pv_device,
        AHAttr=AHAttr,
        GID=GID,
        GlobalRoute=GlobalRoute,
        CQ=CQ,
        MR=MR,
        SGE=SGE,
        PD=PD,
        QP=QP,
        QPAttr=QPAttr,
        QPCap=QPCap,
        QPInitAttr=QPInitAttr,
        SendWR=SendWR,
    )


@dataclass
class _PeerParams:
    """对端一帧 QP 参数（D184）：GID 与 GID index 来自对端，rkey 与 addr 不用于寻址。"""

    gid_index: int
    gid: bytes
    qpn: int
    psn: int
    mtu_code: int


@dataclass
class _QpState:
    """一个 QP 的本地状态：起始 PSN 与最近一次对端参数，撤读重建时复用（D185）。"""

    psn: int
    peer: _PeerParams | None = None


@dataclass
class _PendingWr:
    """一条在飞 READ 的段信息，按 wr_id 还原（D185）。"""

    request_id: str
    block_id: str
    qp_index: int
    offset: int
    length: int


def _mtu_bytes_to_code(mtu_bytes: int) -> int:
    """取不超过给定字节数的最大 IB 标准 path MTU 编码，至少 256。"""
    code = 1
    for candidate, size in _MTU_CODE_TO_BYTES.items():
        if mtu_bytes >= size:
            code = candidate
    return code


def _is_ipv4_mapped(gid: bytes) -> bool:
    """判定 GID 是否为 ::ffff:0:0/96 形态（D237）。"""
    return len(gid) == 16 and gid[:10] == b"\x00" * 10 and gid[10:12] == b"\xff\xff"


def _parse_gid(gid: Any) -> bytes:
    """把 pyverbs GID 对象还原成 16 字节。

    query_gid 返回 GID 对象，其 .gid 是 8 组冒号分隔的 4 位十六进制字符串，
    不能直接 bytes()；去冒号后解析成 16 字节。
    """
    raw = getattr(gid, "gid", gid)
    if isinstance(raw, (bytes, bytearray)):
        data = bytes(raw)
    else:
        data = bytes.fromhex(str(raw).replace(":", ""))
    if len(data) != 16:
        raise ValueError(f"gid {raw!r} is not 16 bytes")
    return data


def _gid_to_str(raw: bytes) -> str:
    """16 字节 GID 转 pyverbs 期望的 8 组冒号分隔字符串（gid_str_to_array）。

    注意不是无冒号的 32 位十六进制：GID/AHAttr 的 setter 都按 8 组 4 位解析。
    """
    hex_str = bytes(raw).hex()
    return ":".join(hex_str[i : i + 4] for i in range(0, 32, 4))


def _buffer_address(view: memoryview) -> int:
    """取可写连续缓冲区首地址，供 MR 注册既有内存（D185）。"""
    return ctypes.addressof(ctypes.c_char.from_buffer(view))


def _device_name(device: Any) -> str:
    """设备名统一为 str：pyverbs 的 Device.name 随版本返回 str 或 bytes。"""
    raw = getattr(device, "name", device)
    if isinstance(raw, (bytes, bytearray)):
        return bytes(raw).decode("utf-8")
    return str(raw)


class PyverbsDevice(VerbsDevice):
    """pyverbs 实现 RC QP、三迁、MR、READ 与 CQ 轮询（D184、D185、D316）。

    设备、PD、CQ 在装配期建立；QP 组在 start_group 时建立并与对端交换参数；
    MR 对接收落点各注册一次并在传输路径复用；CQ 轮询按 wr_id 还原段。销毁顺序
    为 QP、MR、CQ、PD、Context。auth_token 非空时交换连接建立后先发鉴权帧，
    再发交换前导。
    """

    def __init__(
        self,
        *,
        device_name: str = "",
        port_num: int = 1,
        gid_index: int = 0,
        mtu_bytes: int | None = None,
        cq_depth: int = 256,
        auth_token: str = "",
    ) -> None:
        self._pv = _load_pyverbs()
        self._closed = False
        self._lock = threading.Lock()
        self._qps: list[Any] = []
        self._qp_state: list[_QpState] = []
        self._aborted_qps: set[int] = set()
        self._auth_token = auth_token
        # 交换连接按 QP 组持有：组存活期间保持，close_group 时关闭并回收。
        self._exchange_socks: dict[int, Any] = {}
        self._mrs: list[MrHandle] = []
        self._pending: dict[int, _PendingWr] = {}
        self._wr_seq = 0
        self._port_num = int(port_num)
        try:
            self._ctx = self._open_context(device_name)
            port_attr = self._ctx.query_port(self._port_num)
            port_mtu_code = int(getattr(port_attr, "active_mtu", 3))
            port_mtu = _MTU_CODE_TO_BYTES.get(port_mtu_code, 1024)
            if mtu_bytes is None:
                effective_mtu = port_mtu
            else:
                effective_mtu = min(port_mtu, int(mtu_bytes))
            self.mtu = effective_mtu
            self._mtu_code = _mtu_bytes_to_code(effective_mtu)
            self._gid_index = self._resolve_gid_index(gid_index, port_attr)
            self._gid = self._query_gid(self._gid_index)
            self._pd = self._pv.PD(self._ctx)
            self._cq = self._pv.CQ(self._ctx, cqe=int(cq_depth), comp_vector=0)
        except RdmaUnavailable:
            self._teardown_partial()
            raise
        except Exception as exc:
            self._teardown_partial()
            raise RdmaUnavailable(f"rdma device assembly failed: {exc}") from exc

    # ------------------------------------------------------------- 装配

    def _open_context(self, device_name: str) -> Any:
        devices = []
        try:
            devices = list(self._pv.device.get_device_list())
        except Exception as exc:
            raise RdmaUnavailable(f"rdma device list failed: {exc}") from exc
        names = [_device_name(dev) for dev in devices]
        if not names:
            raise RdmaUnavailable("no rdma device present")
        if device_name and device_name not in names:
            raise RdmaUnavailable(f"rdma device {device_name!r} not present")
        chosen = device_name or names[0]
        return self._pv.device.Context(name=chosen)

    def _resolve_gid_index(self, configured: int, port_attr: Any) -> int:
        """取本端 gid index：非零直接用，0 扫 gid 表首个 IPv4-mapped 项（D237）。"""
        if configured > 0:
            return configured
        table_len = int(getattr(port_attr, "gid_tbl_len", 0))
        for index in range(table_len):
            try:
                gid = self._ctx.query_gid(self._port_num, index)
            except Exception:
                continue
            if _is_ipv4_mapped(_parse_gid(gid)):
                return index
        raise RdmaUnavailable("gid table has no IPv4 mapped entry")

    def _query_gid(self, index: int) -> bytes:
        gid = self._ctx.query_gid(self._port_num, index)
        return _parse_gid(gid)

    def _teardown_partial(self) -> None:
        for attr in ("_cq", "_pd", "_ctx"):
            resource = getattr(self, attr, None)
            if resource is not None:
                try:
                    resource.close()
                except Exception:
                    pass
                setattr(self, attr, None)

    # ------------------------------------------------------------- QP 组

    def create_qp(self) -> QpHandle:
        """建立一个 RC QP 并迁 INIT（D185）；参数交换与 RTR、RTS 由 start_group 完成。"""
        with self._lock:
            self._check_open()
            index = self._append_init_qp()
            return QpHandle(index, self)

    def start_group(
        self, source_node: str, exchange_addr: str, qp_count: int
    ) -> list[QpHandle]:
        """建一组 RC QP，与对端交换参数后迁 RTR、RTS（D184、D185）。"""
        if qp_count <= 0:
            raise RdmaError(f"qp_count must be positive, got {qp_count}")
        with self._lock:
            self._check_open()
            indices = [self._append_init_qp() for _ in range(qp_count)]
        sock = None
        try:
            peers, sock = self._exchange(exchange_addr, indices)
            with self._lock:
                for index in indices:
                    self._exchange_socks[index] = sock
            for index, peer in zip(indices, peers, strict=False):
                self._qp_state[index].peer = peer
                self._move_rtr(index, peer)
                self._move_rts(index)
        except Exception:
            if sock is not None:
                with self._lock:
                    for index in indices:
                        self._exchange_socks.pop(index, None)
                try:
                    sock.close()
                except Exception:
                    pass
            self._destroy_untracked_qps(indices)
            raise
        return [QpHandle(index, self) for index in indices]

    def _append_init_qp(self) -> int:
        pv = self._pv
        enums = pv.enums
        cap = pv.QPCap(
            max_send_wr=64, max_recv_wr=1, max_send_sge=1, max_recv_sge=1
        )
        init_attr = pv.QPInitAttr(
            qp_type=enums.ibv_qp_type.IBV_QPT_RC, scq=self._cq, rcq=self._cq, cap=cap
        )
        qp = pv.QP(self._pd, init_attr)
        index = len(self._qps)
        self._qps.append(qp)
        psn = _DEFAULT_PSN + index
        self._qp_state.append(_QpState(psn=psn))
        self._move_init(index)
        return index

    def _move_init(self, index: int) -> None:
        pv = self._pv
        enums = pv.enums
        attr = pv.QPAttr()
        attr.qp_state = enums.ibv_qp_state.IBV_QPS_INIT
        attr.port_num = self._port_num
        attr.pkey_index = 0
        attr.qp_access_flags = enums.ibv_access_flags.IBV_ACCESS_LOCAL_WRITE | enums.ibv_access_flags.IBV_ACCESS_REMOTE_READ
        try:
            self._qps[index].to_init(attr)
        except Exception as exc:
            raise RdmaError(f"qp {index} to INIT: {exc}") from exc

    def _move_rtr(self, index: int, peer: _PeerParams) -> None:
        pv = self._pv
        enums = pv.enums
        attr = pv.QPAttr()
        peer_mtu = _MTU_CODE_TO_BYTES.get(peer.mtu_code, self.mtu)
        attr.qp_state = enums.ibv_qp_state.IBV_QPS_RTR
        attr.path_mtu = _mtu_bytes_to_code(min(self.mtu, peer_mtu))
        attr.dest_qp_num = peer.qpn
        attr.rq_psn = peer.psn
        attr.max_dest_rd_atomic = _RTR_MAX_RD_ATOMIC
        attr.min_rnr_timer = _RTR_MIN_RNR_TIMER
        # QPAttr.ah_attr 的 getter 每次返回新 AHAttr，字段就地修改不会写回；
        # 按上游用法构造 AHAttr 后整体赋给 ah_attr，dgid 取 8 组冒号分隔的
        # 4 位十六进制字符串（gid_str_to_array 的格式）。
        attr.ah_attr = pv.AHAttr(
            is_global=1,
            port_num=self._port_num,
            gr=pv.GlobalRoute(
                dgid=pv.GID(_gid_to_str(peer.gid)), sgid_index=self._gid_index
            ),
        )
        try:
            self._qps[index].to_rtr(attr)
        except Exception as exc:
            raise RdmaError(f"qp {index} to RTR: {exc}") from exc

    def _move_rts(self, index: int) -> None:
        pv = self._pv
        enums = pv.enums
        attr = pv.QPAttr()
        attr.qp_state = enums.ibv_qp_state.IBV_QPS_RTS
        attr.sq_psn = self._qp_state[index].psn
        attr.timeout = _RTS_TIMEOUT
        attr.retry_cnt = _RTS_RETRY
        attr.rnr_retry = _RTS_RNR_RETRY
        attr.max_rd_atomic = _RTR_MAX_RD_ATOMIC
        try:
            self._qps[index].to_rts(attr)
        except Exception as exc:
            raise RdmaError(f"qp {index} to RTS: {exc}") from exc

    def _exchange(
        self, exchange_addr: str, indices: list[int]
    ) -> tuple[list[_PeerParams], Any]:
        """先发鉴权帧（有 token 时）、前导与全部参数帧，再收对端帧（D184、D316）；
        帧内 rkey 与 addr 置零。

        返回对端参数与仍打开的交换连接：连接即 QP 组会话，由 close_group 关闭，
        存储侧据此判定该组生命周期。
        """
        host, sep, port = exchange_addr.rpartition(":")
        if not sep or not port:
            raise RdmaError(f"invalid exchange address {exchange_addr!r}")
        try:
            sock = _connect(host, int(port))
        except OSError as exc:
            raise RdmaError(f"connect exchange {exchange_addr}: {exc}") from exc
        try:
            sock.settimeout(EXCHANGE_TIMEOUT_S)
            if self._auth_token:
                sock.sendall(encode_auth(self._auth_token))
            sock.sendall(
                EXCHANGE_PREAMBLE.pack(EXCHANGE_MAGIC, len(indices), b"\x00" * 32)
            )
            for index in indices:
                sock.sendall(self._encode_params(index))
            peers = [
                _decode_params(_recv_exact(sock, QP_PARAMS.size)) for _ in indices
            ]
        except Exception:
            try:
                sock.close()
            except Exception:
                pass
            raise
        return peers, sock

    def _encode_params(self, index: int) -> bytes:
        qpn = int(getattr(self._qps[index], "qp_num", 0))
        return QP_PARAMS.pack(
            self._gid_index,
            self._gid,
            qpn,
            self._qp_state[index].psn,
            0,
            0,
            self._mtu_code,
        )

    # ------------------------------------------------------------- MR 与 READ

    def register_memory(self, view: memoryview) -> MrHandle:
        """注册接收落点内存，返回带地址与本地键的 MR 句柄（D185）。"""
        enums = self._pv.enums
        with self._lock:
            self._check_open()
            access = enums.ibv_access_flags.IBV_ACCESS_LOCAL_WRITE | enums.ibv_access_flags.IBV_ACCESS_REMOTE_READ
            # MR 注册既有内存而非新分配：address= 指向视图首字节，注册后 handle.buf
            # 即该地址，SGE 基址取它（D185）。
            length = max(int(view.nbytes), 1)
            address = _buffer_address(view)
            handle = self._pv.MR(self._pd, length, access, address=address)
            mr = MrHandle(
                view,
                addr=int(handle.buf),
                lkey=int(handle.lkey),
                rkey=int(handle.rkey),
                handle=handle,
            )
            self._mrs.append(mr)
            return mr

    def _execute_read(
        self,
        *,
        qp_index: int,
        request_id: str,
        block_id: str,
        remote_addr: int,
        rkey: int,
        mr: MrHandle,
        offset: int,
        length: int,
    ) -> None:
        """提交一段 RDMA READ，按 wr_id 登记段供 CQ 轮询还原（D185）。"""
        if length <= 0:
            raise RdmaError(f"read length must be positive, got {length}")
        pv = self._pv
        enums = pv.enums
        with self._lock:
            self._check_open()
            if qp_index >= len(self._qps):
                raise RdmaError(f"qp index {qp_index} out of range")
            sge = pv.SGE(int(mr.handle.buf) + offset, length, mr.lkey)
            # SendWR 的 copy_sg_array 按 sg[i] 取元素，必须传列表。
            wr = pv.SendWR(
                num_sge=1, sg=[sge], opcode=enums.ibv_wr_opcode.IBV_WR_RDMA_READ
            )
            wr.set_wr_rdma(rkey, remote_addr)
            self._wr_seq += 1
            wr_id = self._wr_seq
            wr.wr_id = wr_id
            self._pending[wr_id] = _PendingWr(
                request_id=request_id,
                block_id=block_id,
                qp_index=qp_index,
                offset=offset,
                length=length,
            )
            try:
                self._qps[qp_index].post_send(wr)
            except Exception as exc:
                self._pending.pop(wr_id, None)
                raise RdmaError(f"post read failed: {exc}") from exc

    def poll(self, batch: int, timeout_s: float) -> list[RdmaCompletion]:
        """从 CQ 取一批完成事件，按 wr_id 还原段（D185）。"""
        deadline = time.monotonic() + max(float(timeout_s), 0.0)
        while True:
            completions = self._poll_once(batch)
            if completions or time.monotonic() >= deadline:
                return completions
            time.sleep(0.001)

    def _poll_once(self, batch: int) -> list[RdmaCompletion]:
        enums = self._pv.enums
        with self._lock:
            self._check_open()
            npolled, wcs = self._cq.poll(num_entries=int(batch))
            results: list[RdmaCompletion] = []
            for wc in list(wcs)[: int(npolled)]:
                pending = self._pending.pop(int(wc.wr_id), None)
                if pending is None:
                    continue
                status = RDMA_OK if int(wc.status) == int(enums.ibv_wc_status.IBV_WC_SUCCESS) else "error"
                results.append(
                    RdmaCompletion(
                        block_id=pending.block_id,
                        request_id=pending.request_id,
                        qp_index=pending.qp_index,
                        offset=pending.offset,
                        length=pending.length,
                        status=status,
                    )
                )
            return results

    def _abort_qp(self, qp_index: int, request_id: str) -> list[RdmaCompletion]:
        """撤该 QP 上指定请求的段：迁 ERROR 冲掉未完成 WR 并摘段（D184、D185）。

        不在本地用缓存的对端参数重迁：RC 的 PSN 必须与对端一致，仅本地
        RESET/RTR/RTS 会让两端 PSN 失配。QP 组由通道在下次使用时丢弃并重走
        start_group，与存储节点重新交换后再迁 RTR/RTS。
        """
        pv = self._pv
        enums = pv.enums
        with self._lock:
            self._check_open()
            if qp_index >= len(self._qps):
                return []
            qp = self._qps[qp_index]
            # 同一 QP 可能被多次撤读：首次迁 ERROR 冲掉未完成 WR，后续只清账。
            if qp_index not in self._aborted_qps:
                try:
                    qp.modify(
                        pv.QPAttr(qp_state=enums.ibv_qp_state.IBV_QPS_ERR),
                        enums.ibv_qp_attr_mask.IBV_QP_STATE,
                    )
                except Exception as exc:
                    raise RdmaError(f"qp {qp_index} abort: {exc}") from exc
                self._aborted_qps.add(qp_index)
            withdrawn: list[RdmaCompletion] = []
            for wr_id, pending in list(self._pending.items()):
                if pending.qp_index != qp_index or pending.request_id != request_id:
                    continue
                del self._pending[wr_id]
                withdrawn.append(
                    RdmaCompletion(
                        block_id=pending.block_id,
                        request_id=pending.request_id,
                        qp_index=pending.qp_index,
                        offset=pending.offset,
                        length=pending.length,
                        status="aborted",
                    )
                )
            return withdrawn

    # ------------------------------------------------------------- 读数

    @property
    def gid_index(self) -> int:
        """本端 gid index 读数，供装配日志登记（D237）。"""
        return self._gid_index

    # ------------------------------------------------------------- 生命周期

    def close_group(self, qps: list[QpHandle]) -> None:
        """销毁一组 QP（D185）：先迁 ERROR 再关闭，并关闭该组交换连接。

        QP 与 MR 的既有销毁顺序不变：组只回收 QP，MR 仍由设备统一释放。
        """
        if not qps:
            return
        pv = self._pv
        enums = pv.enums
        indices = [qp.index for qp in qps]
        socks: list[Any] = []
        with self._lock:
            for index in indices:
                sock = self._exchange_socks.pop(index, None)
                if sock is not None and all(sock is not s for s in socks):
                    socks.append(sock)
                if index >= len(self._qps):
                    continue
                handle = self._qps[index]
                if handle is None:
                    continue
                try:
                    handle.modify(
                        pv.QPAttr(qp_state=enums.ibv_qp_state.IBV_QPS_ERR),
                        enums.ibv_qp_attr_mask.IBV_QP_STATE,
                    )
                except Exception:
                    pass
                try:
                    handle.close()
                except Exception:
                    pass
                self._qps[index] = None
                self._qp_state[index] = None
                self._aborted_qps.discard(index)
        for sock in socks:
            try:
                sock.close()
            except Exception:
                pass

    def _destroy_untracked_qps(self, indices: list[int]) -> None:
        for index in indices:
            if index < len(self._qps):
                try:
                    self._qps[index].close()
                except Exception:
                    pass

    def _check_open(self) -> None:
        if self._closed:
            raise RdmaError("verbs device is closed")

    def close(self) -> None:
        """按 QP、MR、CQ、PD、Context 顺序释放资源（D185）。"""
        with self._lock:
            if self._closed:
                return
            self._closed = True
            sockets: list[Any] = []
            for sock in self._exchange_socks.values():
                if all(sock is not s for s in sockets):
                    sockets.append(sock)
            self._exchange_socks.clear()
            for qp in self._qps:
                if qp is None:
                    continue
                try:
                    qp.close()
                except Exception:
                    pass
            self._qps.clear()
            for sock in sockets:
                try:
                    sock.close()
                except Exception:
                    pass
            for mr in self._mrs:
                handle = mr.handle
                if handle is not None:
                    try:
                        handle.close()
                    except Exception:
                        pass
            self._mrs.clear()
            for attr in ("_cq", "_pd", "_ctx"):
                resource = getattr(self, attr, None)
                if resource is not None:
                    try:
                        resource.close()
                    except Exception:
                        pass
                    setattr(self, attr, None)
            self._pending.clear()


def _connect(host: str, port: int) -> Any:
    """建立交换连接；独立成函数便于测试注入真实 socket。"""
    import socket

    return socket.create_connection((host, port), timeout=EXCHANGE_TIMEOUT_S)


def _recv_exact(sock: Any, size: int) -> bytes:
    buf = bytearray()
    while len(buf) < size:
        chunk = sock.recv(size - len(buf))
        if not chunk:
            raise RdmaError("exchange connection closed before peer params")
        buf.extend(chunk)
    return bytes(buf)


def _decode_params(frame: bytes) -> _PeerParams:
    if len(frame) != QP_PARAMS.size:
        raise RdmaError(f"peer params frame {len(frame)} bytes, want {QP_PARAMS.size}")
    gid_index, gid, qpn, psn, _rkey, _addr, mtu_code = QP_PARAMS.unpack(frame)
    return _PeerParams(
        gid_index=int(gid_index),
        gid=bytes(gid),
        qpn=int(qpn),
        psn=int(psn),
        mtu_code=int(mtu_code),
    )
