"""路径开关：默认 tcp、rdma 装配期拒绝、非法值报错、RDMA 空实现报错（D60）。"""

import logging
import socket

import pytest

from kvferry_connector.config import ConfigError, TransferConfig
from kvferry_connector.conn import connect
from kvferry_connector.path import RdmaTransport, RdmaUnavailable, select_path


def test_default_path_is_tcp(caplog):
    with caplog.at_level(logging.INFO, logger="kvferry_connector.path"):
        assert select_path(TransferConfig()) == "tcp"
    assert any("path=tcp" in record.getMessage() for record in caplog.records)


def test_select_rdma_refuses_at_assembly(caplog):
    """rdma 当前是空实现，装配期抛 RdmaUnavailable，日志带 path=rdma（D60）。"""
    with caplog.at_level(logging.WARNING, logger="kvferry_connector.path"):
        with pytest.raises(RdmaUnavailable):
            select_path(TransferConfig(transfer_path="rdma"))
    assert any("path=rdma" in record.getMessage() for record in caplog.records)


def test_invalid_path_raises_config_error():
    with pytest.raises(ConfigError):
        select_path(TransferConfig(transfer_path="udp"))


def test_rdma_transport_send_and_recv_unavailable():
    transport = RdmaTransport(TransferConfig(transfer_path="rdma"))
    assert transport.path() == "rdma"
    with pytest.raises(RdmaUnavailable):
        transport.send()
    with pytest.raises(RdmaUnavailable):
        transport.recv()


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
