"""生产装载路径的运输引擎装配测试（D56/D57/D58/D61）。

覆盖五个场景：三个位置参数加 extra_config 的调度角色装配、缺存储地址保持
未装配、显式注入优先、worker 角色不装配、运输配置非法保持未装配。数据面用
本地 TCP 帧服务承接请求帧，不依赖存储节点与 GPU。
"""

import socket
import threading
import time
from types import SimpleNamespace

import pytest
import torch
from vllm.config.kv_transfer import KVTransferConfig
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole
from vllm.sampling_params import SamplingParams
from vllm.v1.core.kv_cache_manager import KVCacheBlocks
from vllm.v1.core.kv_cache_utils import KVCacheBlock
from vllm.v1.request import Request

import kvferry_connector.upstream as upstream
from kvferry_connector.conn import recv_frame
from kvferry_connector.frame import FRAME_REQUEST
from kvferry_connector.lookup import GrpcLookupClient, LookupResult
from kvferry_connector.path import RdmaUnavailable
from kvferry_connector.transfer import TransferEngine
from kvferry_connector.upstream import AssemblyHub, KVFerryConnector

BLOCK_SIZE = 4
BLOCK_SPAN = 4096


class FrameServer:
    """本地数据面帧服务：接收请求帧并记录，测试结束关闭。"""

    def __init__(self) -> None:
        self._listener = socket.socket()
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen(1)
        self._listener.settimeout(5.0)
        self.port = self._listener.getsockname()[1]
        self.frames = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        conn = None
        try:
            conn, _ = self._listener.accept()
            conn.settimeout(5.0)
            while not self._stop.is_set():
                self.frames.append(recv_frame(conn, 1 << 20))
        except OSError:
            pass
        finally:
            if conn is not None:
                conn.close()

    def close(self) -> None:
        self._stop.set()
        try:
            self._listener.close()
        except OSError:
            pass
        self._thread.join(timeout=2.0)


class RecordingLookup:
    """按命中集合返回段偏移；记录查询哈希供断言。"""

    def __init__(self, found: set[str], block_bytes: int = BLOCK_SPAN) -> None:
        self.found = found
        self.block_bytes = block_bytes
        self.calls: list[list[str]] = []

    def lookup(self, block_hashes):
        hashes = list(block_hashes)
        self.calls.append(hashes)
        return [
            LookupResult(
                block_hash=hash_,
                found=hash_ in self.found,
                segment_offset=index * self.block_bytes,
                block_bytes=self.block_bytes if hash_ in self.found else 0,
            )
            for index, hash_ in enumerate(hashes)
        ]


class DummyFetch:
    def block_bytes(self) -> int:
        return BLOCK_SPAN

    def state(self, request_id: str, block_hash: str) -> str:
        return "pending"

    def data(self, block_hash: str) -> memoryview | None:
        return None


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


def _real_blocks(block_ids: list[int]) -> KVCacheBlocks:
    return KVCacheBlocks(([KVCacheBlock(block_id=block_id) for block_id in block_ids],))


def _kv_cache_config(num_blocks: int = 8) -> SimpleNamespace:
    return SimpleNamespace(
        num_blocks=num_blocks,
        kv_cache_tensors=[
            SimpleNamespace(
                layers=["layer0"],
                offset=0,
                layer_stride=num_blocks * BLOCK_SPAN,
                block_stride=BLOCK_SPAN,
            )
        ],
        kv_cache_groups=[SimpleNamespace()],
        hash_block_size=BLOCK_SIZE,
    )


def _vllm_config(extra: dict) -> SimpleNamespace:
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config={
            "model_identity": "Qwen/Qwen3-1.7B@r20261213",
            **extra,
        },
    )
    return SimpleNamespace(
        kv_transfer_config=cfg,
        cache_config=SimpleNamespace(block_size=BLOCK_SIZE),
        compilation_config=None,
    )


def _bind_worker(hub: AssemblyHub, kv_cache_config: SimpleNamespace) -> None:
    hub.bind_worker(
        {"layer0": torch.zeros(8, BLOCK_SPAN, dtype=torch.uint8)},
        kv_cache_config,
    )


@pytest.fixture()
def hub(monkeypatch):
    fresh = AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", fresh)
    yield fresh
    fresh.reset()


def _wait_frames(server: FrameServer, count: int = 1) -> list:
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline:
        if len(server.frames) >= count:
            return server.frames
        time.sleep(0.01)
    return server.frames


def test_production_path_assembles_transfer_and_registers(hub, monkeypatch):
    server = FrameServer()
    try:
        layout = _kv_cache_config()
        _bind_worker(hub, layout)
        hashes = _hashes(2)
        keys = [hash_.hex() for hash_ in hashes]
        lookup = RecordingLookup(set(keys))
        # 生产装载路径只有三个位置参数：lookup 由 extra_config 构造，测试替身
        # 经类方法打桩注入，不额外传构造参数。
        monkeypatch.setattr(
            KVFerryConnector, "_build_lookup", staticmethod(lambda extra: lookup)
        )
        extra = {
            "block_size": BLOCK_SIZE,
            "deadline_ms": 5000,
            "recv_buffer_mib": 1,
            "storage_addr": f"127.0.0.1:{server.port - 1}",
        }
        connector = KVFerryConnector(
            _vllm_config(extra),
            KVConnectorRole.SCHEDULER,
            layout,
            hash_to_id=upstream._hash_to_text,
        )

        assert connector._hit_guard_reason() is None
        assert hub.registrar is not None
        assert hub.fetch is not None
        assert hub.transfer_scheduler is not None

        request = _real_request("r1", hashes)
        external_tokens, _ = connector.get_num_new_matched_tokens(request, 0)
        assert external_tokens == 2 * BLOCK_SIZE
        connector.update_state_after_alloc(
            request, _real_blocks([0, 1]), external_tokens
        )

        frames = _wait_frames(server)
        assert frames, "命中登记后没有发出数据面请求帧"
        assert frames[0].type == FRAME_REQUEST
        assert frames[0].block_id == keys[0]
        assert len(lookup.calls) >= 2
        connector.shutdown()
    finally:
        server.close()


def test_missing_storage_addr_keeps_unassembled(hub):
    _bind_worker(hub, _kv_cache_config())
    extra = {"block_size": BLOCK_SIZE, "deadline_ms": 1000}
    connector = KVFerryConnector(
        _vllm_config(extra), KVConnectorRole.SCHEDULER, _kv_cache_config()
    )

    assert connector._transfer_engine is None
    assert hub.registrar is None
    assert hub.fetch is None
    assert connector._hit_guard_reason() == "registrar"


def test_explicit_injection_wins_over_production_assembly(hub):
    _bind_worker(hub, _kv_cache_config())
    explicit_registrar = lambda binding: None  # noqa: E731
    explicit_fetch = DummyFetch()
    extra = {
        "block_size": BLOCK_SIZE,
        "deadline_ms": 1000,
        "storage_addr": "127.0.0.1:1",
    }
    connector = KVFerryConnector(
        _vllm_config(extra),
        KVConnectorRole.SCHEDULER,
        _kv_cache_config(),
        registrar=explicit_registrar,
        fetch=explicit_fetch,
    )

    assert connector._registrar is explicit_registrar
    assert connector._fetch is explicit_fetch
    assert connector._transfer_engine is None
    assert hub.registrar is None
    assert hub.fetch is None
    assert connector._hit_guard_reason() is None


def test_rdma_assembly_raises_when_verbs_unavailable():
    """rdma 装配失败上抛退出：verbs 不可用不回退 TCP（D121）。"""
    extra = {
        "block_size": BLOCK_SIZE,
        "deadline_ms": 1000,
        "storage_addr": "127.0.0.1:1",
        "transfer_path": "rdma",
    }
    with pytest.raises(RdmaUnavailable):
        KVFerryConnector(
            _vllm_config(extra), KVConnectorRole.SCHEDULER, _kv_cache_config()
        )


def test_worker_role_does_not_assemble_transfer(hub):
    extra = {
        "block_size": BLOCK_SIZE,
        "deadline_ms": 1000,
        "storage_addr": "127.0.0.1:1",
    }
    connector = KVFerryConnector(
        _vllm_config(extra), KVConnectorRole.WORKER, _kv_cache_config()
    )

    assert connector._transfer_engine is None
    assert hub.registrar is None
    assert hub.fetch is None


def test_invalid_transfer_config_keeps_unassembled(hub):
    _bind_worker(hub, _kv_cache_config())
    extra = {
        "block_size": BLOCK_SIZE,
        "deadline_ms": 1000,
        "storage_addr": "127.0.0.1:1",
        "recv_buffer_mib": 0,
    }
    connector = KVFerryConnector(
        _vllm_config(extra), KVConnectorRole.SCHEDULER, _kv_cache_config()
    )

    assert connector._transfer_engine is None
    assert hub.registrar is None
    assert hub.fetch is None
    assert connector._hit_guard_reason() == "registrar"


def test_zero_block_bytes_keeps_unassembled(hub, monkeypatch):
    _bind_worker(hub, _kv_cache_config())
    registered: list = []
    monkeypatch.setattr(
        TransferEngine, "register", lambda self, binding: registered.append(binding)
    )
    extra = {
        "block_size": BLOCK_SIZE,
        "deadline_ms": 1000,
        "storage_addr": "127.0.0.1:1",
        "block_bytes": 0,
    }
    connector = KVFerryConnector(
        _vllm_config(extra), KVConnectorRole.SCHEDULER, _kv_cache_config()
    )

    assert connector._transfer_engine is None
    assert hub.registrar is None
    assert hub.fetch is None
    assert connector._hit_guard_reason() == "registrar"
    connector.get_num_new_matched_tokens(_real_request("r1", _hashes(2)), 0)
    assert registered == []


def test_missing_kv_cache_config_keeps_unassembled(hub, monkeypatch):
    _bind_worker(hub, _kv_cache_config())
    registered: list = []
    monkeypatch.setattr(
        TransferEngine, "register", lambda self, binding: registered.append(binding)
    )
    extra = {
        "block_size": BLOCK_SIZE,
        "deadline_ms": 1000,
        "storage_addr": "127.0.0.1:1",
    }
    connector = KVFerryConnector(_vllm_config(extra), KVConnectorRole.SCHEDULER, None)

    assert connector._transfer_engine is None
    assert hub.registrar is None
    assert hub.fetch is None
    assert connector._hit_guard_reason() == "registrar"
    connector.get_num_new_matched_tokens(_real_request("r1", _hashes(2)), 0)
    assert registered == []


@pytest.mark.parametrize(
    "kwargs",
    [
        {"registrar": lambda binding: None},
        {"fetch": DummyFetch()},
    ],
)
def test_single_explicit_injection_skips_production_assembly(hub, kwargs):
    _bind_worker(hub, _kv_cache_config())
    extra = {
        "block_size": BLOCK_SIZE,
        "deadline_ms": 1000,
        "storage_addr": "127.0.0.1:1",
    }
    connector = KVFerryConnector(
        _vllm_config(extra),
        KVConnectorRole.SCHEDULER,
        _kv_cache_config(),
        **kwargs,
    )

    assert connector._transfer_engine is None
    assert hub.registrar is None
    assert hub.fetch is None


def test_build_lookup_production_path_smoke(hub):
    extra = {
        "block_size": BLOCK_SIZE,
        "deadline_ms": 1000,
        "storage_addr": "127.0.0.1:9100",
    }
    connector = KVFerryConnector(_vllm_config(extra), KVConnectorRole.SCHEDULER, None)

    assert isinstance(connector._lookup, GrpcLookupClient)
    assert connector._transfer_engine is None
    assert hub.registrar is None
    assert hub.fetch is None
