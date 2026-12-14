"""worker 侧异步装配测试（D56/D64/R49）。

注入延迟回调的拷贝执行器，验证装配完成由回调驱动：回调未到不上报，回调到齐
落定请求，拷贝失败进失败集合，块仍在途时等下一 step。
"""

from types import SimpleNamespace

import pytest
import torch
from vllm.config.kv_transfer import KVTransferConfig
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole

import kvferry_connector.upstream as upstream
from kvferry_connector.lookup import LookupResult
from kvferry_connector.upstream import (
    AssemblyHub,
    KVFerryConnector,
    KVFerryConnectorMetadata,
    LoadPlan,
)

BLOCK_SIZE = 4


class _MissLookup:
    def lookup(self, block_hashes):
        return [LookupResult(block_hash=h, found=False) for h in block_hashes]


class FakeFetch:
    """传输引擎接收侧最小实现：哈希到状态与字节。"""

    def __init__(
        self,
        block_bytes: int,
        blocks: dict[str, str],
        data: dict[str, bytes],
    ) -> None:
        self._block_bytes = block_bytes
        self._blocks = blocks
        self._data = data
        self.ticks = 0

    def block_bytes(self) -> int:
        return self._block_bytes

    def state(self, request_id: str, block_hash: str) -> str:
        return self._blocks.get(block_hash, "pending")

    def data(self, block_hash: str) -> memoryview | None:
        payload = self._data.get(block_hash)
        return memoryview(payload) if payload is not None else None

    def tick(self) -> None:
        self.ticks += 1


class RecordingExecutor:
    """延迟回调的拷贝执行器：记录提交，测试手动触发完成。"""

    def __init__(self, hub: AssemblyHub, ok: bool = True) -> None:
        self._hub = hub
        self._ok = ok
        self.calls: list[int] = []
        self.pending: list[tuple[int, memoryview, object]] = []

    def __call__(self, vllm_block_id, data, on_done) -> None:
        self.calls.append(vllm_block_id)
        self.pending.append((vllm_block_id, memoryview(data), on_done))

    def complete_all(self) -> None:
        while self.pending:
            vllm_block_id, data, on_done = self.pending.pop(0)
            ok = self._hub.write_block(vllm_block_id, data) and self._ok
            on_done(vllm_block_id, ok)


def _arm_hub(hub: AssemblyHub, fetch: FakeFetch, num_blocks: int = 8, span: int = 64):
    hub.bind_worker(
        {"layer0": torch.zeros(num_blocks, span, dtype=torch.uint8)},
        SimpleNamespace(
            num_blocks=num_blocks,
            kv_cache_tensors=[
                SimpleNamespace(
                    layers=["layer0"],
                    offset=0,
                    layer_stride=num_blocks * span,
                    block_stride=span,
                )
            ],
        ),
    )
    hub.bind_transfer(registrar=lambda binding: None, fetch=fetch)


def _worker_kv_cache_config(num_blocks: int = 8, span: int = 64):
    return SimpleNamespace(
        num_blocks=num_blocks,
        kv_cache_tensors=[
            SimpleNamespace(
                layers=["layer0"],
                offset=0,
                layer_stride=num_blocks * span,
                block_stride=span,
            )
        ],
    )


def _worker_connector(
    hub: AssemblyHub, kv_cache_config: object = None
) -> KVFerryConnector:
    # 异步装配机制用例走 D113 主干 async 形态（回调到齐经 finished_recving
    # 门禁上报）；层间流水同步放行形态（D112）的完成收尾不走上报集合。
    return KVFerryConnector(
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
        lookup=_MissLookup(),
        block_size=BLOCK_SIZE,
    )


def _meta(keys, ids, done: bool = False) -> KVFerryConnectorMetadata:
    return KVFerryConnectorMetadata(
        loads=(
            LoadPlan(
                request_id="r1",
                block_hashes=tuple(keys),
                vllm_block_ids=tuple(ids),
                block_seq_start=0,
                block_size=BLOCK_SIZE,
                done=done,
            ),
        )
    )


@pytest.fixture()
def hub(monkeypatch):
    fresh = AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", fresh)
    yield fresh
    fresh.reset()


def test_async_defers_until_callback(hub):
    keys = [bytes([0]).hex(), bytes([1]).hex()]
    span = 64
    fetch = FakeFetch(
        span, {k: "done" for k in keys}, {k: bytes([0x5A]) * span for k in keys}
    )
    _arm_hub(hub, fetch)
    cache = torch.zeros(8, span, dtype=torch.uint8)
    connector = _worker_connector(hub, _worker_kv_cache_config())
    connector.register_kv_caches({"layer0": cache})
    executor = RecordingExecutor(hub)
    hub.set_copy_executor(executor)
    connector.bind_connector_metadata(_meta(keys, (2, 5)))

    connector.start_load_kv(None)

    assert set(executor.calls) == {2, 5}
    # 回调未到：请求不落定。
    assert connector.get_finished(set()) == (set(), set())

    executor.complete_all()

    _, recving = connector.get_finished(set())
    assert recving == {"r1"}
    assert cache[2][0].item() == 0x5A
    assert cache[5][-1].item() == 0x5A


def test_async_failed_copy_reports_failure(hub):
    keys = [bytes([0]).hex(), bytes([1]).hex()]
    span = 64
    fetch = FakeFetch(span, {k: "done" for k in keys}, {k: bytes(span) for k in keys})
    _arm_hub(hub, fetch)
    connector = _worker_connector(hub, _worker_kv_cache_config())
    connector.register_kv_caches({"layer0": torch.zeros(8, span, dtype=torch.uint8)})
    executor = RecordingExecutor(hub, ok=False)
    hub.set_copy_executor(executor)
    connector.bind_connector_metadata(_meta(keys, (3, 4)))

    connector.start_load_kv(None)
    executor.complete_all()

    results = connector.get_transfer_results(set())
    assert results.finished_recving == {"r1"}
    assert results.failed_recving == {"r1"}
    assert connector.get_block_ids_with_load_errors() == {3, 4}


def test_async_waits_for_pending_block(hub):
    keys = [bytes([0]).hex(), bytes([1]).hex()]
    span = 64
    fetch = FakeFetch(
        span, {keys[0]: "done", keys[1]: "pending"}, {keys[0]: bytes(span)}
    )
    _arm_hub(hub, fetch)
    connector = _worker_connector(hub, _worker_kv_cache_config())
    connector.register_kv_caches({"layer0": torch.zeros(8, span, dtype=torch.uint8)})
    executor = RecordingExecutor(hub)
    hub.set_copy_executor(executor)
    connector.bind_connector_metadata(_meta(keys, (2, 5)))

    connector.start_load_kv(None)
    assert executor.calls == [2]
    executor.complete_all()
    # 尚有一块在途，不落定。
    assert connector.get_finished(set()) == (set(), set())

    fetch._blocks[keys[1]] = "done"
    fetch._data[keys[1]] = bytes(span)
    connector.start_load_kv(None)
    executor.complete_all()

    _, recving = connector.get_finished(set())
    assert recving == {"r1"}


def test_async_path_skips_rewrite_for_segment_written_blocks(hub):
    # D149 防双写（异步提交路径）：等待侧已按段写齐的块在请求级完成路径
    # 跳过整块异步提交，未写块照常提交，回调到齐后请求正常落定，已段写
    # 块槽位内容不被整块重写覆盖。
    keys = [bytes([0]).hex(), bytes([1]).hex()]
    span = 64
    fetch = FakeFetch(
        span, {k: "done" for k in keys}, {k: bytes([0x5A]) * span for k in keys}
    )
    _arm_hub(hub, fetch)
    cache = torch.zeros(8, span, dtype=torch.uint8)
    connector = _worker_connector(hub, _worker_kv_cache_config())
    connector.register_kv_caches({"layer0": cache})
    executor = RecordingExecutor(hub)
    hub.set_copy_executor(executor)
    connector.bind_connector_metadata(_meta(keys, (2, 5)))
    # 模拟等待侧段写完成块 keys[0]（槽位 2），槽位预写标记字节防重写覆盖。
    connector._segment_written_blocks.add(("r1", keys[0]))
    cache[2][0] = 0x11

    connector.start_load_kv(None)

    # 已段写块不再整块提交，未写块照常提交。
    assert executor.calls == [5]
    executor.complete_all()

    _, recving = connector.get_finished(set())
    assert recving == {"r1"}
    assert cache[2][0].item() == 0x11
    assert cache[5][0].item() == 0x5A
