"""路径开关：tcp 缺省、rdma 装配期按探测放行与拒绝、注册失败退出（D60、D121）。"""

import logging
import socket
from types import SimpleNamespace

import pytest

from kvferry_connector.config import ConfigError, TransferConfig
from kvferry_connector.conn import connect
from kvferry_connector.lookup import LookupResult
from kvferry_connector.path import RdmaTransport, RdmaUnavailable, select_path
from kvferry_connector.rdma import LoopbackVerbs, RdmaError, RdmaTransferEngine


class _FailingRegisterVerbs(LoopbackVerbs):
    """MR 注册失败的 verbs 替身：装配期注册即抛错（D121）。"""

    def register_memory(self, view):
        raise RdmaError("register failed")


def test_default_path_is_tcp(caplog):
    with caplog.at_level(logging.INFO, logger="kvferry_connector.path"):
        assert select_path(TransferConfig()) == "tcp"
    assert any("path=tcp" in record.getMessage() for record in caplog.records)


def test_select_rdma_refuses_without_verbs(caplog):
    """系统 verbs 探测失败时 rdma 装配期拒绝，不回退 TCP（D121）。"""
    with caplog.at_level(logging.WARNING, logger="kvferry_connector.path"):
        with pytest.raises(RdmaUnavailable):
            select_path(TransferConfig(transfer_path="rdma"))
    assert any("path=rdma" in record.getMessage() for record in caplog.records)


def test_select_rdma_allows_injected_verbs(caplog):
    """注入探测可用时 rdma 装配放行，装配日志带 path=rdma（D121）。"""
    with caplog.at_level(logging.INFO, logger="kvferry_connector.path"):
        assert (
            select_path(
                TransferConfig(transfer_path="rdma"), verbs_available=lambda: True
            )
            == "rdma"
        )
    assert any("path=rdma" in record.getMessage() for record in caplog.records)


def test_invalid_path_raises_config_error():
    with pytest.raises(ConfigError):
        select_path(TransferConfig(transfer_path="udp"))


def test_rdma_transport_send_and_recv_unavailable():
    """运行期防线：绕过装配直接使用 rdma 收发口被拒绝（D121）。"""
    transport = RdmaTransport(TransferConfig(transfer_path="rdma"))
    assert transport.path() == "rdma"
    with pytest.raises(RdmaUnavailable):
        transport.send()
    with pytest.raises(RdmaUnavailable):
        transport.recv()


def test_engine_assembly_raises_on_mr_register_failure():
    """MR 注册失败时报错退出，不回退 TCP（D121）。

    QP 组与 MR 随来源节点在装配衔接期建立：首次命中登记建组触发注册，
    失败沿登记路径上抛，交装配方按装配失败退出处理。
    """
    device = _FailingRegisterVerbs()
    lookup = SimpleNamespace(
        lookup=lambda hashes: [
            LookupResult(
                block_hash=h, found=True, block_bytes=64 * 1024, mem_addr=1, rkey=1
            )
            for h in hashes
        ]
    )
    engine = RdmaTransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr="127.0.0.1:9101",
        lookup=lookup,
        cfg=TransferConfig(
            transfer_path="rdma", recv_buffer_mib=1, rdma_qp_count=1
        ),
        block_bytes=64 * 1024,
        device=device,
    )
    try:
        binding = SimpleNamespace(
            request_id="req-1",
            block_hashes=("a",),
            block_size=16,
            start_block=0,
            matched_blocks=1,
            source_node="sn-0",
        )
        with pytest.raises(RdmaError):
            engine.register(binding)
    finally:
        engine.close()


def test_connect_logs_path(caplog):
    """建立数据通道时记录装配选出的 path（D60）。"""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    addr = listener.getsockname()
    try:
        with caplog.at_level(logging.INFO, logger="kvferry_connector.conn"):
            sock = connect(addr, path="tcp")
        sock.close()
    finally:
        listener.close()
    assert any("path=tcp" in record.getMessage() for record in caplog.records)
