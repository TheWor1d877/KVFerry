"""KV 写块通路测试（D141/D142/D143/D144/D145、R101/R102/R103/R104）。

保存计划登记、下发、worker 提交与收尾回流全走注入替身：put 客户端注入
记录调用，上传池用真实线程池执行，读块用 CPU 张量区域，不连网络、不碰
GPU。传输引擎装配经 monkeypatch 拒绝，读块与上传只验证 connector 侧通路。
"""

import time
from types import SimpleNamespace

import pytest
import torch
from vllm.config.kv_transfer import KVTransferConfig
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole

import kvferry_connector.upstream as upstream
from kvferry_connector.layout import BlockKey, BlockKeyScope, LayoutError
from kvferry_connector.putblock import GrpcPutBlockClient, KVSpec, SaveUploader
from kvferry_connector.upstream import (
    KVFerryConnector,
    KVFerryConnectorMetadata,
    SavePlan,
    _build_save_config,
)

BLOCK_SPAN = 64


@pytest.fixture()
def hub(monkeypatch):
    """每个用例独立的进程内装配中心，避免跨用例污染。"""
    fresh = upstream.AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", fresh)
    yield fresh
    fresh.reset()


@pytest.fixture()
def no_transfer(monkeypatch):
    """拒绝传输引擎生产装配：写块通路测试只验证 connector 侧通路。"""

    def boom(**kwargs):
        raise RuntimeError("no transfer engine in tests")

    monkeypatch.setattr(upstream, "TransferEngine", boom)


def _vllm_config(extra: dict) -> SimpleNamespace:
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config=extra,
    )
    return SimpleNamespace(
        kv_transfer_config=cfg, cache_config=SimpleNamespace(block_size=4)
    )


_BASE_EXTRA = {
    "storage_addr": "localhost:9100",
    "block_size": 4,
    "kv_spec_block_bytes": BLOCK_SPAN,
    "kv_spec_bytes_per_token": 16,
    "model_identity": "Qwen/Qwen3-1.7B@r20261213",
}


def _merged(extra: dict | None) -> dict:
    base = dict(_BASE_EXTRA)
    if extra:
        base.update(extra)
    # None 值条目表示删除该键，供未配置地址类用例构造。
    return {key: value for key, value in base.items() if value is not None}


def _scheduler_connector(extra: dict | None = None) -> KVFerryConnector:
    return KVFerryConnector(
        _vllm_config(_merged(extra)),
        KVConnectorRole.SCHEDULER,
        None,
        hash_to_id=upstream._hash_to_text,
    )


class FakePutClient:
    """PutBlock 客户端替身：记录调用，按哈希注入失败。线程安全。"""

    def __init__(self, fail_hashes: tuple[str, ...] = ()) -> None:
        self.fail_hashes = set(fail_hashes)
        self.calls: list[tuple[str, str, KVSpec, bytes]] = []

    def put(self, node_id: str, block_hash: str, spec: KVSpec, data: bytes) -> bool:
        self.calls.append((node_id, block_hash, spec, bytes(data)))
        return block_hash not in self.fail_hashes


def _worker_connector(
    put: FakePutClient | None = None, extra: dict | None = None
) -> KVFerryConnector:
    return KVFerryConnector(
        _vllm_config(_merged(extra)),
        KVConnectorRole.WORKER,
        None,
        put_client=put or FakePutClient(),
        hash_to_id=upstream._hash_to_text,
    )


def _request(hashes, request_id: str = "r1") -> SimpleNamespace:
    return SimpleNamespace(request_id=request_id, block_hashes=list(hashes))


def _bind_regions(hub: upstream.AssemblyHub, blocks: int = 16) -> None:
    hub.bind_worker(
        {"layer0": torch.zeros(blocks, BLOCK_SPAN, dtype=torch.uint8)},
        SimpleNamespace(
            num_blocks=blocks,
            kv_cache_tensors=[
                SimpleNamespace(
                    layers=["layer0"],
                    offset=0,
                    layer_stride=blocks * BLOCK_SPAN,
                    block_stride=BLOCK_SPAN,
                )
            ],
        ),
    )


def _wait_saving(connector: KVFerryConnector, timeout_s: float = 5.0) -> set[str]:
    """轮询 get_finished 直到 saving 集合非空，超时返回空集合。"""
    deadline = time.monotonic() + timeout_s
    saving: set[str] = set()
    while time.monotonic() < deadline:
        sending, _recving = connector.get_finished(set())
        if sending:
            saving |= sending
            break
        time.sleep(0.01)
    return saving


# ------------------------------------------------------- 配置解析（D143）


def _cache_layout_config() -> SimpleNamespace:
    return SimpleNamespace(
        num_blocks=16,
        kv_cache_tensors=[
            SimpleNamespace(
                layers=["layer0"],
                offset=0,
                layer_stride=16 * BLOCK_SPAN,
                block_stride=BLOCK_SPAN,
            )
        ],
    )


def test_save_config_defaults_derive_from_cache_layout():
    cfg = _build_save_config({}, 4, _cache_layout_config())
    assert cfg.spec.block_bytes == BLOCK_SPAN
    assert cfg.spec.kv_precision == "fp16"
    assert cfg.spec.bytes_per_token == BLOCK_SPAN // 4
    assert cfg.spec.alignment_pad == 0
    assert cfg.concurrency == 2
    assert cfg.timeout_ms == 5000


def test_save_config_disabled_returns_none():
    assert _build_save_config({"put_kv_enabled": False}, 4, None) is None


@pytest.mark.parametrize(
    "extra",
    [
        {"put_kv_enabled": "yes"},
        {"kv_spec_block_bytes": 0},
        {"kv_spec_block_bytes": 64, "kv_spec_bytes_per_token": 0},
        {"kv_spec_block_bytes": 64, "kv_spec_alignment_pad": -1},
        {"kv_spec_block_bytes": 64, "put_kv_concurrency": 0},
        {"kv_spec_block_bytes": 64, "put_kv_timeout_ms": -1},
    ],
)
def test_save_config_invalid_values_raise(extra):
    with pytest.raises(upstream.ConfigError):
        _build_save_config(extra, 4, None)


# ------------------------------------------------------- 保存计划登记（D141、D142）


def test_request_finished_registers_plan_and_declares_delay_free(no_transfer):
    connector = _scheduler_connector()
    accepted, params = connector.request_finished(_request(["h0", "h1", "h2"]), [7, 8])
    # D142 接管块释放：返回 (True, None)，调度器保留块到上传收尾。
    assert accepted is True
    assert params is None
    # D141 两列按序一一对应，长度取较小值截断：3 哈希 2 槽位收 2 块。
    assert connector._save_plans["r1"].block_hashes == ("h0", "h1")
    assert connector._save_plans["r1"].vllm_block_ids == (7, 8)


def test_request_finished_is_idempotent(no_transfer):
    connector = _scheduler_connector()
    assert connector.request_finished(_request(["h0"]), [7])[0] is True
    # 回流前重复调用不二次接管（D142 防重复口径）。
    assert connector.request_finished(_request(["h0"]), [7])[0] is False
    # 收尾回流解除接管标记（D145 回流承接）。
    connector.update_connector_output(
        SimpleNamespace(
            finished_sending={"r1"}, finished_recving=set(), failed_recving=set()
        )
    )
    assert connector.request_finished(_request(["h0"]), [7])[0] is True


def test_empty_save_plan_does_not_delay_free(no_transfer):
    connector = _scheduler_connector()
    # 无哈希或无槽位时无满块可保存，不接管，调度器立即释放块（D142）。
    assert connector.request_finished(_request([]), [7])[0] is False
    assert connector.request_finished(_request(["h0"]), [])[0] is False


def test_build_connector_meta_carries_and_clears_saves(no_transfer):
    connector = _scheduler_connector()
    connector.request_finished(_request(["h0", "h1"]), [7, 8])
    meta = connector.build_connector_meta(None)
    # D141 保存计划随 meta 下发。
    assert len(meta.saves) == 1
    assert meta.saves[0].request_id == "r1"
    assert meta.saves[0].block_hashes == ("h0", "h1")
    assert meta.saves[0].vllm_block_ids == (7, 8)
    # 下发即移除（D141），下一步 meta 不再携带。
    assert connector.build_connector_meta(None).saves == ()


# ------------------------------------------------------- 未装配直通（D142、D143）


def test_save_disabled_passes_through(no_transfer):
    connector = _scheduler_connector({"put_kv_enabled": False})
    assert connector.request_finished(_request(["h0"]), [7]) == (False, None)
    assert connector.build_connector_meta(None).saves == ()


def test_no_storage_addr_passes_through(no_transfer):
    connector = _scheduler_connector({"storage_addr": None})
    assert connector._save_cfg is not None
    assert connector.request_finished(_request(["h0"]), [7]) == (False, None)
    assert connector.build_connector_meta(None).saves == ()


# ------------------------------------------------------- worker 提交与收尾（R101、R104、D145）


def test_save_kv_layer_is_noop(hub, no_transfer):
    connector = _worker_connector()
    # R101 保存提交全部挂 wait_for_save：逐层钩子保持空实现。
    connector.save_kv_layer("layer0", None, None)


def test_wait_for_save_without_metadata_returns(hub, no_transfer):
    connector = _worker_connector()
    # R101 空步与无计划步直接返回，逻辑不依赖空步。
    connector.wait_for_save()
    assert connector.get_finished(set()) == (set(), set())


def test_wait_for_save_uploads_blocks_from_regions(hub, no_transfer):
    put = FakePutClient()
    connector = _worker_connector(put)
    _bind_regions(hub)
    payload = bytes((index * 7 + 3) % 251 for index in range(BLOCK_SPAN))
    hub._regions[0].tensor[7].copy_(
        torch.frombuffer(bytearray(payload), dtype=torch.uint8)
    )
    plan = SavePlan(request_id="r1", block_hashes=("h0", "h1"), vllm_block_ids=(7, 8))
    connector.bind_connector_metadata(KVFerryConnectorMetadata(saves=(plan,)))
    connector.wait_for_save()
    saving = _wait_saving(connector)
    # D145 收尾回流：成功上传的请求 id 进 saving。
    assert saving == {"r1"}
    assert [call[1] for call in put.calls] == ["h0", "h1"]
    # 读块字节与区域内容一致：槽位 7 读出写入模式，槽位 8 读出零块。
    assert put.calls[0][3] == payload
    assert put.calls[1][3] == bytes(BLOCK_SPAN)
    # D144 请求字段映射：node_id 取 source_node，spec 按 D143 四键构造。
    assert put.calls[0][0] == ""
    spec = put.calls[0][2]
    assert spec.block_bytes == BLOCK_SPAN
    assert spec.kv_precision == "fp16"
    assert spec.bytes_per_token == 16
    assert spec.alignment_pad == 0


def test_save_plan_with_foreign_layout_is_rejected(hub, no_transfer):
    """布局不符拒绝保存（D312）：块键布局段不一致整计划不上传，请求照常收尾。"""
    put = FakePutClient()
    connector = _worker_connector(put)
    connector._scope = BlockKeyScope("0123456789abcdef", (0, 0, 0))
    _bind_regions(hub)
    plan = SavePlan(
        request_id="r1",
        block_hashes=("h0", "h1"),
        vllm_block_ids=(7, 8),
        block_keys=(
            BlockKey("ffffffffffffffff", (0, 0, 0), "h0"),
            BlockKey("ffffffffffffffff", (0, 0, 0), "h1"),
        ),
    )
    connector.bind_connector_metadata(KVFerryConnectorMetadata(saves=(plan,)))

    connector.wait_for_save()

    # 不上传任何块，请求仍进 saving 回流，delay_free 的块不滞留。
    assert _wait_saving(connector) == {"r1"}
    assert put.calls == []


def test_save_plan_with_matching_layout_uploads(hub, no_transfer):
    """布局一致照常保存（D312）：三段键齐且布局段相同即逐块上传。"""
    put = FakePutClient()
    connector = _worker_connector(put)
    scope = BlockKeyScope("0123456789abcdef", (0, 0, 0))
    connector._scope = scope
    _bind_regions(hub)
    plan = SavePlan(
        request_id="r1",
        block_hashes=("h0", "h1"),
        vllm_block_ids=(7, 8),
        block_keys=scope.keys(("h0", "h1")),
    )
    connector.bind_connector_metadata(KVFerryConnectorMetadata(saves=(plan,)))

    connector.wait_for_save()

    assert _wait_saving(connector) == {"r1"}
    assert [call[1] for call in put.calls] == ["h0", "h1"]


def test_replica_peer_skips_save_and_reports_done(hub, no_transfer):
    """复制布局非 owner rank 不重复写同一分片键（D312）：空提交回报完成，
    调度侧释放块，等待侧不被非 owner 的保存拖住。"""
    put = FakePutClient()
    connector = _worker_connector(put)
    scope = BlockKeyScope("0123456789abcdef", (0, 0, 1), ((0, 0, 0), (0, 0, 1)))
    connector._scope = scope
    connector._save_owner = False
    _bind_regions(hub)
    plan = SavePlan(
        request_id="r1",
        block_hashes=("h0",),
        vllm_block_ids=(7,),
        block_keys=scope.keys(("h0",)),
    )
    connector.bind_connector_metadata(KVFerryConnectorMetadata(saves=(plan,)))

    connector.wait_for_save()

    assert _wait_saving(connector) == {"r1"}
    assert put.calls == []


def test_put_failure_skips_block_and_finalizes(hub, no_transfer):
    put = FakePutClient(fail_hashes=("h0",))
    connector = _worker_connector(put)
    _bind_regions(hub)
    plan = SavePlan(request_id="r1", block_hashes=("h0", "h1"), vllm_block_ids=(7, 8))
    connector.bind_connector_metadata(KVFerryConnectorMetadata(saves=(plan,)))
    connector.wait_for_save()
    saving = _wait_saving(connector)
    # D144/R103 失败不重试：剩余块继续上传，请求照常收尾释放块。
    assert saving == {"r1"}
    assert len(put.calls) == 2


def test_read_block_out_of_range_finalizes_failed(hub, no_transfer):
    put = FakePutClient()
    connector = _worker_connector(put)
    _bind_regions(hub, blocks=2)
    plan = SavePlan(request_id="r1", block_hashes=("h0",), vllm_block_ids=(7,))
    connector.bind_connector_metadata(KVFerryConnectorMetadata(saves=(plan,)))
    connector.wait_for_save()
    saving = _wait_saving(connector)
    # D142 越界按失败收尾：请求 id 恒进回流，块池不滞留。
    assert saving == {"r1"}
    assert put.calls == []


def test_unbound_regions_finalize_failed(hub, no_transfer):
    put = FakePutClient()
    connector = _worker_connector(put)
    plan = SavePlan(request_id="r1", block_hashes=("h0",), vllm_block_ids=(7,))
    connector.bind_connector_metadata(KVFerryConnectorMetadata(saves=(plan,)))
    connector.wait_for_save()
    saving = _wait_saving(connector)
    # D142 区域未绑定读块失败，按失败收尾照常回流。
    assert saving == {"r1"}
    assert put.calls == []


def test_wait_for_save_without_uploader_keeps_loads_only(hub, no_transfer):
    connector = _scheduler_connector()
    # scheduler 角色不上传（R104 上传池只在 worker 角色装配）：saves 只在
    # meta 里，wait_for_save 无上传池直通。
    plan = SavePlan(request_id="r1", block_hashes=("h0",), vllm_block_ids=(7,))
    connector.bind_connector_metadata(KVFerryConnectorMetadata(saves=(plan,)))
    connector.wait_for_save()
    assert connector.get_finished(set()) == (set(), set())


# ------------------------------------------------------- 上传池生命周期


def test_uploader_shutdown_finalizes_pending_submits():
    uploader = SaveUploader(lambda request_id, block_hash, data: True, concurrency=1)
    assert uploader.submit("r1", (("h0", 7),), lambda slot: b"x") is True
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline and "r1" not in uploader.take_finished():
        time.sleep(0.01)
    uploader.shutdown()
    # shutdown 后提交按收尾处理，请求 id 进完成集合（D145）。
    assert uploader.submit("r2", (("h0", 7),), lambda slot: b"x") is False
    assert "r2" in uploader.take_finished()


# ------------------------------------------- 端到端链路（D141、D142、D144、D145、D71、R101）


def test_save_path_end_to_end_upload_releases_delay_free(hub, no_transfer):
    """登记 → meta 下发 → worker 提交 → PutBlock 落盘 → 回流释放闭环。

    scheduler 与 worker 用两个实例拼装，meta 直传是引擎通道的替身；上传断言
    到 PutBlock 客户端替身边界（D144），不连网络、不碰 GPU。
    """
    put = FakePutClient()
    scheduler = _scheduler_connector()
    worker = _worker_connector(put)
    _bind_regions(hub)
    payload = bytes((index * 5 + 11) % 251 for index in range(BLOCK_SPAN))
    hub._regions[0].tensor[3].copy_(
        torch.frombuffer(bytearray(payload), dtype=torch.uint8)
    )
    # D142 请求终局接管：返回 (True, None)，块保留到上传收尾，请求 id 进
    # delay_free 接管集。
    assert scheduler.request_finished(
        _request(["h0", "h1"], request_id="r9"), [3, 4]
    ) == (True, None)
    assert "r9" in scheduler._delay_freed
    # D141 计划随 meta 下发，下发即移除，下一步 meta 不再携带。
    meta = scheduler.build_connector_meta(None)
    assert len(meta.saves) == 1
    assert meta.saves[0].block_hashes == ("h0", "h1")
    assert meta.saves[0].vllm_block_ids == (3, 4)
    assert scheduler.build_connector_meta(None).saves == ()
    # R101 worker 在 wait_for_save 一次提交，提交后即返回（R104 异步执行）。
    worker.bind_connector_metadata(meta)
    worker.wait_for_save()
    finished = _wait_saving(worker)
    # D144 PutBlock 客户端边界：逐块读整块字节上传，槽位 3 读出写入模式、
    # 槽位 4 读出零块；spec 按 D143 四键构造，node_id 取 source_node 缺省空串。
    assert finished == {"r9"}
    assert [call[1] for call in put.calls] == ["h0", "h1"]
    assert put.calls[0][3] == payload
    assert put.calls[1][3] == bytes(BLOCK_SPAN)
    assert put.calls[0][0] == ""
    assert put.calls[0][2].block_bytes == BLOCK_SPAN
    assert put.calls[0][2].kv_precision == "fp16"
    assert put.calls[0][2].bytes_per_token == 16
    assert put.calls[0][2].alignment_pad == 0
    # D145 回流释放（D142、D71）：调度器消费 finished_sending 解除接管，
    # 块保留到上传收尾即释放；同请求再次终局可重新接管。
    scheduler.update_connector_output(
        SimpleNamespace(
            finished_sending=finished, finished_recving=set(), failed_recving=set()
        )
    )
    assert "r9" not in scheduler._delay_freed
    assert scheduler.request_finished(_request(["h2"], request_id="r9"), [5]) == (
        True,
        None,
    )


def test_save_path_end_to_end_failed_block_releases_delay_free(hub, no_transfer):
    """失败块端到端：上传失败不重试不阻塞，收尾回流同样解除接管。"""
    put = FakePutClient(fail_hashes=("h0",))
    scheduler = _scheduler_connector()
    worker = _worker_connector(put)
    _bind_regions(hub)
    assert scheduler.request_finished(_request(["h0", "h1"]), [7, 8]) == (True, None)
    worker.bind_connector_metadata(scheduler.build_connector_meta(None))
    worker.wait_for_save()
    finished = _wait_saving(worker)
    # D144/R103 失败不重试：失败块放弃、剩余块继续上传、请求照常收尾回流。
    assert finished == {"r1"}
    assert [call[1] for call in put.calls] == ["h0", "h1"]
    # D145 回流释放（D142、D71）：失败收尾同样解除接管，调度器块池不滞留。
    scheduler.update_connector_output(
        SimpleNamespace(
            finished_sending=finished, finished_recving=set(), failed_recving=set()
        )
    )
    assert "r1" not in scheduler._delay_freed
    assert scheduler.request_finished(_request(["h2"]), [9]) == (True, None)


def test_grpc_put_client_attaches_token_metadata():
    """存储调用附 token metadata（D283）：有 token 带 Bearer 头，无 token 不带。"""
    spec = KVSpec(block_bytes=BLOCK_SPAN, kv_precision="fp16", bytes_per_token=16, alignment_pad=0)
    calls = []
    requests = []

    def fake_call(request, timeout=None, metadata=None):
        calls.append(metadata)
        requests.append(request)
        return SimpleNamespace(ok=True, error="")

    with_token = GrpcPutBlockClient(
        None,
        call=fake_call,
        metadata=(("authorization", "Bearer token-a"),),
        scope=BlockKeyScope("0123456789abcdef", (0, 0, 1)),
    )
    assert with_token.put("node-1", "hash-1", spec, b"data") is True
    assert calls[-1] == (("authorization", "Bearer token-a"),)
    # 写块请求只带三段键（D312）。
    assert request_block_key(requests[-1]) == ("0123456789abcdef", (0, 0, 1), "hash-1")

    without_token = GrpcPutBlockClient(
        None, call=fake_call, scope=BlockKeyScope("0123456789abcdef", (0, 0, 1))
    )
    assert without_token.put("node-1", "hash-2", spec, b"data") is True
    assert calls[-1] is None
    assert request_block_key(requests[-1]) == ("0123456789abcdef", (0, 0, 1), "hash-2")


def test_grpc_put_client_without_layout_refuses_to_send():
    """布局未推导时不发写块请求（D312）：缺三段键拒绝出网。"""
    spec = KVSpec(block_bytes=BLOCK_SPAN, kv_precision="fp16", bytes_per_token=16, alignment_pad=0)
    calls = []

    client = GrpcPutBlockClient(
        None, call=lambda request, timeout=None, metadata=None: calls.append(request)
    )

    with pytest.raises(LayoutError):
        client.put("node-1", "hash-1", spec, b"data")
    assert calls == []


def request_block_key(request):
    """出网请求里的三段键，按 (layout_id, shard, block_hash) 展开供断言。"""
    key = request.block_key
    return (
        key.layout_id,
        (key.shard_id.pp_rank, key.shard_id.dcp_rank, key.shard_id.tp_rank),
        key.block_hash,
    )
