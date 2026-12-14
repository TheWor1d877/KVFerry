"""worker_copy_streams 配置键与传输 stream 异步拷贝执行器测试（D115、R49）。

覆盖三件事：worker_copy_streams 键解析（缺省 1、0 表示同步、负数与非整数
解析期报错）；StreamCopyExecutor 的提交与完成感知时序（长度校验失败立即回
调不占 stream、event 完成经 poll 回调、event 异常回调失败、多 stream 按提交
序取模）；worker 注册期的执行器注入口径（CUDA 可用且大于 0 才注入，取 0 或
CUDA 不可用维持同步拷贝，解绑清执行器）。stream 与 event 全部 fake 注入，
不依赖 CUDA 设备。
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest import mock

import pytest
import torch
from vllm.config.kv_transfer import KVTransferConfig
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole

import kvferry_connector.upstream as upstream
from kvferry_connector.upstream import (
    DEFAULT_WORKER_COPY_STREAMS,
    WORKER_COPY_STREAMS_KEY,
    AssemblyHub,
    KVFerryConnector,
    StreamCopyExecutor,
    _Region,
    _worker_copy_streams,
)

BLOCK_SIZE = 4
NUM_BLOCKS = 4
BLOCK_SPAN = 8


@pytest.fixture(autouse=True)
def _fake_cuda_stream_ctx(monkeypatch: pytest.MonkeyPatch):
    """把 torch.cuda.stream 换成轻量上下文：真实函数校验 stream.device，fake
    stream 无此属性；执行器时序断言不依赖真实 CUDA 上下文语义。"""

    class Ctx:
        def __init__(self, stream) -> None:
            self.stream = stream

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    monkeypatch.setattr(torch.cuda, "stream", Ctx)


# ---- 配置解析 ----


def test_worker_copy_streams_defaults_to_one():
    assert DEFAULT_WORKER_COPY_STREAMS == 1
    assert _worker_copy_streams({}) == 1


def test_worker_copy_streams_accepts_zero_and_positive():
    assert _worker_copy_streams({WORKER_COPY_STREAMS_KEY: 0}) == 0
    assert _worker_copy_streams({WORKER_COPY_STREAMS_KEY: 3}) == 3


def test_worker_copy_streams_rejects_negative_and_non_int():
    for raw in (-1, "2", 1.5, True):
        with pytest.raises(ValueError):
            _worker_copy_streams({WORKER_COPY_STREAMS_KEY: raw})


# ---- 执行器时序 ----


class FakeStream:
    def __init__(self) -> None:
        self.submitted: list[int] = []


class FakeEvent:
    """query 出口可编程的假 event：done 序列逐次消费，耗尽后恒 True。"""

    def __init__(self, done: list[bool]) -> None:
        self._done = list(done)
        self.recorded: FakeStream | None = None

    def record(self, stream) -> None:
        self.recorded = stream

    def query(self) -> bool:
        if self._done:
            return self._done.pop(0)
        return True


class BrokenEvent(FakeEvent):
    def query(self) -> bool:
        raise RuntimeError("cuda error")


def _hub_with_regions() -> AssemblyHub:
    hub = AssemblyHub()
    tensor = torch.zeros(NUM_BLOCKS, BLOCK_SPAN, dtype=torch.int8)
    hub._regions = [_Region(tensor=tensor, base=0)]
    return hub


def _executor(
    hub: AssemblyHub, n_streams: int, done: list[bool]
) -> tuple[StreamCopyExecutor, list[FakeStream], list[FakeEvent]]:
    streams = [FakeStream() for _ in range(n_streams)]
    events: list[FakeEvent] = []
    iterator = iter(streams)

    def make_stream():
        try:
            return next(iterator)
        except StopIteration:
            return streams[-1]

    executor = StreamCopyExecutor(
        lambda: list(hub._regions),
        n_streams,
        make_stream,
        lambda: _next_event(done, events),
    )
    return executor, streams, events


def _next_event(done: list[bool], events: list[FakeEvent]) -> FakeEvent:
    event = FakeEvent(done)
    events.append(event)
    return event


def test_executor_length_mismatch_fails_without_consuming_stream():
    hub = _hub_with_regions()
    executor, streams, events = _executor(hub, 1, done=[])
    calls: list[tuple[int, bool]] = []
    handle = executor(0, b"short", lambda bid, ok: calls.append((bid, ok)))
    assert calls == [(0, False)]
    assert handle is None
    assert executor.pending == 0
    assert streams[0].submitted == []
    assert events == []


def test_executor_completion_waited_by_poll():
    hub = _hub_with_regions()
    executor, streams, events = _executor(hub, 1, done=[False])
    calls: list[tuple[int, bool]] = []
    payload = bytes(range(BLOCK_SPAN))
    executor(2, payload, lambda bid, ok: calls.append((bid, ok)))
    # event 未完成：pending 占位，回调未到。
    assert calls == []
    assert executor.pending == 1
    executor.poll()
    assert calls == []
    # 第二次 poll 消费 done 序列之后的恒 True。
    executor.poll()
    assert calls == [(2, True)]
    assert executor.pending == 0
    assert events[0].recorded is streams[0]


def test_executor_poll_query_error_reports_failure():
    hub = _hub_with_regions()
    executor, _, _ = _executor(hub, 1, done=[])
    executor._event_factory = lambda: BrokenEvent([])
    calls: list[tuple[int, bool]] = []
    executor(1, bytes(BLOCK_SPAN), lambda bid, ok: calls.append((bid, ok)))
    executor.poll()
    assert calls == [(1, False)]
    assert executor.pending == 0


def test_executor_round_robins_streams_by_submission_order():
    hub = _hub_with_regions()
    executor, streams, events = _executor(hub, 2, done=[])
    payload = bytes(BLOCK_SPAN)
    for block_id in (0, 1, 2):
        executor(block_id, payload, lambda bid, ok: None)
    # 提交序取模分摊：块 0/2 进 stream 0，块 1 进 stream 1。
    assert events[0].recorded is streams[0]
    assert events[1].recorded is streams[1]
    assert events[2].recorded is streams[0]


def test_executor_empty_regions_fails_immediately():
    hub = AssemblyHub()
    executor, _, events = _executor(hub, 1, done=[])
    calls: list[tuple[int, bool]] = []
    executor(0, bytes(BLOCK_SPAN), lambda bid, ok: calls.append((bid, ok)))
    assert calls == [(0, False)]
    assert events == []


def test_executor_uses_cuda_stream_context(monkeypatch: pytest.MonkeyPatch):
    hub = _hub_with_regions()
    executor, streams, _ = _executor(hub, 1, done=[])
    entered: list[object] = []

    class Ctx:
        def __init__(self, stream) -> None:
            entered.append(stream)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    monkeypatch.setattr(torch.cuda, "stream", Ctx)
    executor(0, bytes(BLOCK_SPAN), lambda bid, ok: None)
    assert entered == [streams[0]]


# ---- hub 驱动点与 worker 注入口径 ----


def test_hub_poll_without_executor_is_noop():
    hub = AssemblyHub()
    hub.poll_copy_executor()
    hub.set_copy_executor(lambda bid, data, done: None)
    hub.poll_copy_executor()
    with mock.patch.object(hub, "_copy_executor", object()):
        hub.poll_copy_executor()


def _registered_connector(
    monkeypatch: pytest.MonkeyPatch, extra_overrides: dict
) -> tuple[AssemblyHub, list, KVFerryConnector]:
    hub = AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", hub)
    made: list = []

    def fake_factory(regions_provider, n_streams):
        executor = RecordingExecutor(hub)
        made.append((executor, n_streams))
        return executor

    monkeypatch.setattr(upstream, "_cuda_streams_available", lambda: True)
    monkeypatch.setattr(upstream, "_make_stream_executor", fake_factory)
    kv_cache_config = SimpleNamespace(
        num_blocks=NUM_BLOCKS,
        kv_cache_tensors=[
            SimpleNamespace(
                layers=["layer0"],
                offset=0,
                layer_stride=NUM_BLOCKS * BLOCK_SPAN,
                block_stride=BLOCK_SPAN,
            )
        ],
    )
    connector = KVFerryConnector(
        SimpleNamespace(
            kv_transfer_config=KVTransferConfig(
                kv_connector="KVFerryConnector",
                kv_role="kv_consumer",
                kv_connector_extra_config={
                    "block_size": BLOCK_SIZE,
                    "layered_prefill_enabled": False,
                    "model_identity": "Qwen/Qwen3-1.7B@r20261213",
                    **extra_overrides,
                },
            ),
            cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
        ),
        KVConnectorRole.WORKER,
        kv_cache_config,
    )
    connector.register_kv_caches(
        {"layer0": torch.zeros(NUM_BLOCKS, BLOCK_SPAN, dtype=torch.uint8)}
    )
    return hub, made, connector


class RecordingExecutor:
    """记录提交的假执行器：注入口径测试只看注入与否与 stream 数。"""

    def __init__(self, hub: AssemblyHub) -> None:
        self._hub = hub

    def __call__(self, vllm_block_id, data, on_done) -> None:
        ok = self._hub.write_block(vllm_block_id, data)
        on_done(vllm_block_id, ok)


def test_register_injects_executor_with_configured_streams(
    monkeypatch: pytest.MonkeyPatch,
):
    hub, made, _ = _registered_connector(monkeypatch, {WORKER_COPY_STREAMS_KEY: 2})
    assert len(made) == 1
    assert made[0][1] == 2
    assert hub.copy_executor is made[0][0]


def test_register_defaults_to_single_stream(monkeypatch: pytest.MonkeyPatch):
    hub, made, _ = _registered_connector(monkeypatch, {})
    assert made[0][1] == 1
    assert hub.copy_executor is not None


def test_register_zero_keeps_sync_assembly(monkeypatch: pytest.MonkeyPatch):
    hub, made, _ = _registered_connector(monkeypatch, {WORKER_COPY_STREAMS_KEY: 0})
    assert made == []
    assert hub.copy_executor is None


def test_register_without_cuda_keeps_sync_assembly(
    monkeypatch: pytest.MonkeyPatch,
):
    hub = AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", hub)
    monkeypatch.setattr(upstream, "_cuda_streams_available", lambda: False)
    kv_cache_config = SimpleNamespace(
        num_blocks=NUM_BLOCKS,
        kv_cache_tensors=[
            SimpleNamespace(
                layers=["layer0"],
                offset=0,
                layer_stride=NUM_BLOCKS * BLOCK_SPAN,
                block_stride=BLOCK_SPAN,
            )
        ],
    )
    connector = KVFerryConnector(
        SimpleNamespace(
            kv_transfer_config=KVTransferConfig(
                kv_connector="KVFerryConnector",
                kv_role="kv_consumer",
                kv_connector_extra_config={
                    "block_size": BLOCK_SIZE,
                    "layered_prefill_enabled": False,
                    "model_identity": "Qwen/Qwen3-1.7B@r20261213",
                },
            ),
            cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
        ),
        KVConnectorRole.WORKER,
        kv_cache_config,
    )
    connector.register_kv_caches(
        {"layer0": torch.zeros(NUM_BLOCKS, BLOCK_SPAN, dtype=torch.uint8)}
    )
    assert hub.copy_executor is None


def test_unregister_clears_executor(monkeypatch: pytest.MonkeyPatch):
    hub, _, connector = _registered_connector(monkeypatch, {WORKER_COPY_STREAMS_KEY: 1})
    assert hub.copy_executor is not None
    # unregister_kv_caches 在解绑 HBM 区域的同时清执行器，回到同步拷贝。
    connector.unregister_kv_caches()
    assert hub.copy_executor is None
