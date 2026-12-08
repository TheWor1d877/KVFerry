"""运输引擎取回批次完成打点测试：一次取回的块集合终态记一条 INFO。

打点纯旁路：先于上游完成回调执行，不改行为与性能语义。批次起点在
register 成功时登记，完成打点取差值后清除。
"""

import logging
from types import SimpleNamespace

import pytest

from kvferry_connector.config import TransferConfig
from kvferry_connector.scheduler import RequestDoneEvent
from kvferry_connector.transfer import TransferEngine

BLOCK_BYTES = 4096

_created: list[TransferEngine] = []


@pytest.fixture(autouse=True)
def _close_engines():
    """用例结束后释放运输引擎（共享中转区 close 并 unlink，不留 /dev/shm 残留）。"""
    yield
    while _created:
        _created.pop().close()


def make_engine() -> TransferEngine:
    engine = TransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr="127.0.0.1:9101",
        lookup=SimpleNamespace(lookup=lambda hashes: []),
        cfg=TransferConfig(recv_buffer_mib=1),
        block_bytes=BLOCK_BYTES,
    )
    _created.append(engine)
    return engine


def _done_lines(caplog):
    return [
        r
        for r in caplog.records
        if r.name == "kvferry_connector.transfer"
        and r.getMessage().startswith("kvferry transfer request done")
    ]


def test_register_records_start_and_done_logs_batch(caplog):
    engine = make_engine()
    engine._registrar = lambda binding: None
    engine._lookup = SimpleNamespace(
        lookup=lambda hashes: [
            SimpleNamespace(found=True, segment_offset=0, block_bytes=BLOCK_BYTES)
        ]
    )
    binding = SimpleNamespace(
        request_id="req-1",
        start_block=0,
        matched_blocks=1,
        block_hashes=("hash-1",),
    )
    engine.register(binding)
    assert "req-1" in engine._starts

    event = RequestDoneEvent(
        request_id="req-1",
        completed_block_ids=frozenset({"hash-1"}),
        failed_block_ids=frozenset(),
        prefix_depth=1,
        transferred_bytes=BLOCK_BYTES,
    )
    with caplog.at_level(logging.INFO, logger="kvferry_connector.transfer"):
        engine._handle_request_done(event)

    lines = _done_lines(caplog)
    assert len(lines) == 1
    msg = lines[0].getMessage()
    assert "request_id=req-1" in msg
    assert "blocks=1" in msg
    assert f"bytes={BLOCK_BYTES}" in msg
    assert "duration_ms=" in msg
    assert "result=ok" in msg
    assert "req-1" not in engine._starts


def test_done_log_result_partial_and_failed(caplog):
    engine = make_engine()
    partial = RequestDoneEvent(
        request_id="req-partial",
        completed_block_ids=frozenset({"a"}),
        failed_block_ids=frozenset({"b"}),
        prefix_depth=1,
        transferred_bytes=BLOCK_BYTES,
    )
    failed = RequestDoneEvent(
        request_id="req-failed",
        completed_block_ids=frozenset(),
        failed_block_ids=frozenset({"a"}),
        prefix_depth=0,
        transferred_bytes=0,
    )
    with caplog.at_level(logging.INFO, logger="kvferry_connector.transfer"):
        engine._handle_request_done(partial)
        engine._handle_request_done(failed)

    msgs = [r.getMessage() for r in _done_lines(caplog)]
    assert len(msgs) == 2
    assert any(
        "request_id=req-partial" in m and "blocks=2" in m and "result=partial" in m
        for m in msgs
    )
    assert any(
        "request_id=req-failed" in m
        and "blocks=1" in m
        and "bytes=0" in m
        and "result=failed" in m
        for m in msgs
    )


def test_done_log_without_registered_start_keeps_zero_duration(caplog):
    engine = make_engine()
    event = RequestDoneEvent(
        request_id="req-unregistered",
        completed_block_ids=frozenset({"a"}),
        failed_block_ids=frozenset(),
        prefix_depth=1,
        transferred_bytes=BLOCK_BYTES,
    )
    with caplog.at_level(logging.INFO, logger="kvferry_connector.transfer"):
        engine._handle_request_done(event)

    msgs = [r.getMessage() for r in _done_lines(caplog)]
    assert len(msgs) == 1
    assert "duration_ms=0" in msgs[0]
    assert "result=ok" in msgs[0]
