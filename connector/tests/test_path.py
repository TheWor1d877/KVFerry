"""路径开关：默认 tcp、切 rdma、非法值报错、RDMA 空实现报错（D60）。"""

import logging

import pytest

from kvferry_connector.config import ConfigError, TransferConfig
from kvferry_connector.path import RdmaTransport, RdmaUnavailable, select_path


def test_default_path_is_tcp(caplog):
    with caplog.at_level(logging.INFO, logger="kvferry_connector.path"):
        assert select_path(TransferConfig()) == "tcp"
    assert any("path=tcp" in record.getMessage() for record in caplog.records)


def test_select_rdma(caplog):
    with caplog.at_level(logging.INFO, logger="kvferry_connector.path"):
        assert select_path(TransferConfig(transfer_path="rdma")) == "rdma"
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
