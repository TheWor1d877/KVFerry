"""三时刻取点接线测试（D101、R71）。

覆盖采集开关（overlap_metrics_enabled）缺省关闭的直通口径、开启后三个
取点在 upstream 的落点（命中查询入口、出队首发回调、D61 终态回调）、
首发块判重与 staging 落口径，以及开关非布尔的配置错误早失败。
"""

from types import SimpleNamespace

import pytest
import torch
from vllm.config.kv_transfer import KVTransferConfig
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole
from vllm.sampling_params import SamplingParams
from vllm.v1.request import Request

import kvferry_connector.upstream as upstream
from kvferry_connector.config import ConfigError, TransferConfig
from kvferry_connector.metrics import (
    MODE_OVERLAP,
    STAGING_PAGEABLE,
    STAGING_PINNED,
)
from kvferry_connector.scheduler import RequestDoneEvent
from kvferry_connector.upstream import (
    AssemblyHub,
    KVFerryConnector,
    TransferEngine,
)

BLOCK_SIZE = 4
BLOCK_BYTES = 64


class FakeClock:
    """可手动推进的单调时钟，返回毫秒。"""

    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


class FakeLookup:
    """按块哈希集合返回命中；记录调用参数供断言。"""

    def __init__(self, found: set[str]) -> None:
        self.found = found
        self.calls: list[list[str]] = []

    def lookup(self, block_hashes):
        hashes = list(block_hashes)
        self.calls.append(hashes)
        from kvferry_connector.lookup import LookupResult

        return [LookupResult(block_hash=h, found=h in self.found) for h in hashes]


class _DummyFetch:
    """守卫测试用的占位接收侧视图。"""

    def block_bytes(self) -> int:
        return BLOCK_BYTES

    def state(self, request_id: str, block_hash: str) -> str:
        return "pending"

    def data(self, block_hash: str) -> memoryview | None:
        return None


@pytest.fixture()
def hub(monkeypatch):
    """每个用例独立的进程内装配中心，避免跨用例污染。"""
    fresh = AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", fresh)
    yield fresh
    fresh.reset()


def _hashes(count: int) -> list[bytes]:
    return [bytes([index]) * 32 for index in range(count)]


def _real_request(request_id: str, hashes: list[bytes]) -> Request:
    return Request(
        request_id=request_id,
        prompt_token_ids=list(range(len(hashes) * BLOCK_SIZE + 1)),
        sampling_params=SamplingParams(max_tokens=2),
        pooling_params=None,
        block_hashes=list(hashes),
    )


def _make_connector(
    found: set[str],
    *,
    clock=None,
    extra: dict | None = None,
) -> KVFerryConnector:
    extra_cfg = {
        "deadline_ms": 1000,
        "block_size": BLOCK_SIZE,
        "model_identity": "Qwen/Qwen3-1.7B@r20261213",
    }
    if extra:
        extra_cfg.update(extra)
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config=extra_cfg,
    )
    vllm_config = SimpleNamespace(
        kv_transfer_config=cfg,
        cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
    )
    return KVFerryConnector(
        vllm_config,
        KVConnectorRole.SCHEDULER,
        None,
        lookup=FakeLookup(found),
        clock=clock,
        registrar=lambda binding: None,
        fetch=_DummyFetch(),
        block_size=BLOCK_SIZE,
        hash_to_id=upstream._hash_to_text,
    )


def _arm_hub(hub: AssemblyHub) -> None:
    """接齐命中守卫：registrar 与 fetch 已在构造注入，worker 侧就绪即可。"""
    hub.bind_worker(
        {"layer0": torch.zeros(8, BLOCK_BYTES, dtype=torch.uint8)},
        SimpleNamespace(
            num_blocks=8,
            kv_cache_tensors=[
                SimpleNamespace(
                    layers=["layer0"],
                    offset=0,
                    layer_stride=8 * BLOCK_BYTES,
                    block_stride=BLOCK_BYTES,
                )
            ],
        ),
    )


# ------------------------------------------- 采集开关：缺省关闭直通


def test_default_disabled_records_nothing(hub):
    # 缺省关闭（D101 接线缺省无行为差异）：命中流程照常，无三时刻行。
    _arm_hub(hub)
    keys = {h.hex() for h in _hashes(2)}
    connector = _make_connector(keys)
    request = _real_request("r1", _hashes(2))

    tokens, is_async = connector.get_num_new_matched_tokens(request, 0)

    assert (tokens, is_async) == (8, False)
    assert connector.overlap_rows() == ()
    connector._note_fetch_start("r1")
    connector.on_request_done(
        RequestDoneEvent(
            request_id="r1",
            completed_block_ids=frozenset(keys),
            failed_block_ids=frozenset(),
            prefix_depth=2,
            transferred_bytes=128,
        )
    )
    assert connector.overlap_rows() == ()


def test_non_bool_switch_fails_at_assembly(hub):
    # 开关非布尔按配置错误早失败（配置错误早失败口径）。
    with pytest.raises(ConfigError):
        _make_connector(set(), extra={"overlap_metrics_enabled": "true"})


# ------------------------------------------- 开启后三时刻落点


def test_three_timestamps_via_upstream_takepoints(hub):
    # 三取点经 upstream 执行点落点：命中查询即到达，出队首发即发起，
    # D61 终态即放行；三点同源注入时钟（R71）。
    _arm_hub(hub)
    hashes = _hashes(2)
    keys = {h.hex() for h in hashes}
    clock = FakeClock(1000)
    connector = _make_connector(
        keys, clock=clock, extra={"overlap_metrics_enabled": True}
    )
    request = _real_request("r1", hashes)

    connector.get_num_new_matched_tokens(request, 0)
    row = connector.overlap_rows()
    assert row == ()  # 未放行不落行（metrics.rows 口径）

    clock.advance(10)
    connector._note_fetch_start("r1")
    clock.advance(50)
    connector.on_request_done(
        RequestDoneEvent(
            request_id="r1",
            completed_block_ids=frozenset(keys),
            failed_block_ids=frozenset(),
            prefix_depth=2,
            transferred_bytes=128,
        )
    )
    rows = connector.overlap_rows()
    assert len(rows) == 1
    assert rows[0]["request_id"] == "r1"
    assert rows[0]["mode"] == MODE_OVERLAP
    assert rows[0]["staging"] == STAGING_PAGEABLE  # 装配中心无共享区名
    assert rows[0]["arrived_ms"] == 1000
    assert rows[0]["fetch_start_ms"] == 1010
    assert rows[0]["released_ms"] == 1060
    assert rows[0]["window_ms"] == 50


def test_fetch_start_only_first_dispatched_block(hub):
    # 出队首发回调逐块触发：该请求首个未记取点的块落点，后续块不覆盖
    # （D101 取回发起取首批块出队时刻）。
    _arm_hub(hub)
    clock = FakeClock(500)
    connector = _make_connector(
        set(), clock=clock, extra={"overlap_metrics_enabled": True}
    )

    connector._note_fetch_start("r1")
    clock.advance(30)
    connector._note_fetch_start("r1")
    clock.advance(30)
    connector._note_fetch_start("r1")
    assert connector.overlap_rows() == ()  # 未放行不落行
    stamps = connector._overlap.timestamps("r1")
    assert stamps is not None
    assert stamps.fetch_start_ms == 500


def test_release_staging_pinned_with_shared_region(hub):
    # 装配中心登记共享 pinned 中转区名时放行落 pinned 主口径（D102 分报）。
    _arm_hub(hub)
    hashes = _hashes(1)
    keys = {h.hex() for h in hashes}
    clock = FakeClock(100)
    connector = _make_connector(
        keys, clock=clock, extra={"overlap_metrics_enabled": True}
    )
    connector.get_num_new_matched_tokens(_real_request("r1", hashes), 0)
    connector._note_fetch_start("r1")
    hub.note_shared_region("kvferry-shared-1")
    connector.on_request_done(
        RequestDoneEvent(
            request_id="r1",
            completed_block_ids=frozenset(keys),
            failed_block_ids=frozenset(),
            prefix_depth=1,
            transferred_bytes=64,
        )
    )
    row = connector.overlap_rows()[0]
    assert row["staging"] == STAGING_PINNED


def test_repeat_query_does_not_overwrite_arrival(hub):
    # 调度器每步重复查询同请求：到达取点只记首次，不覆盖（D101）。
    _arm_hub(hub)
    hashes = _hashes(1)
    keys = {h.hex() for h in hashes}
    clock = FakeClock(900)
    connector = _make_connector(
        keys, clock=clock, extra={"overlap_metrics_enabled": True}
    )
    request = _real_request("r1", hashes)

    connector.get_num_new_matched_tokens(request, 0)
    clock.advance(100)
    connector.get_num_new_matched_tokens(request, 0)
    assert connector._overlap.timestamps("r1").arrived_ms == 900


# ------------------------------------------- 传输引擎出队首发回调


def test_engine_dispatch_forwards_fetch_start():
    # 传输引擎出队下发触点逐块转发回调（D101 取回发起接线），未注入时
    # 下发路径直通不报错。
    started: list[str] = []

    def engine(*, on_fetch_start) -> TransferEngine:
        return TransferEngine(
            storage_addr="127.0.0.1:9100",
            transfer_addr="127.0.0.1:9101",
            lookup=SimpleNamespace(lookup=lambda hashes: []),
            cfg=TransferConfig(recv_buffer_mib=1),
            block_bytes=BLOCK_BYTES,
            on_fetch_start=on_fetch_start,
        )

    with_on = engine(on_fetch_start=started.append)
    without_on = engine(on_fetch_start=None)
    try:
        block = SimpleNamespace(request_id="r1", block_seq=0, block_id="a0")
        with_on._send_request([block])  # 连接失败路径不影响取点（出队即发起）
        assert started == ["r1"]
        without_on._send_request([block])  # 未注入零开销直通
    finally:
        with_on.close()
        without_on.close()
