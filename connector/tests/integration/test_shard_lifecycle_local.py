"""分片生命周期本机集成测试（4.4 分片命中、4.5 删片、4.7 跨节点落片）。

起真实 storage 进程（先 go build），不起 vLLM、不依赖 GPU、不连决策服务。
三段键按 TP=2 分片布局展开：一个逻辑块两片，逐片写入、逐片取回、逐片删除，
一次 LookupBlocks 携带全部片键，聚合口径为全片命中才算命中。

覆盖三条判据：

- 4.4 分片命中与逐片取回：两片都写入后，逐片取回的字节与写入一致；
- 4.5 删一片整块未命中：删掉其中一片，同一次查询的聚合结果为未命中；
- 4.7 分片落在不同节点：两片分别落在两个实例，任一实例只看得见自己那一片，
  聚合都是未命中——决策侧必须按分片给出落点（ShardPlacement）才能拼接取回。

逐出（4.6）留在 Go 单测：storage/internal/segment/store_test.go 的
TestWatermarkEvictionFillsAndDrains 与 TestWatermarkEvictionSkipsPinned。
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import socket
import subprocess
import tempfile
import time
import urllib.request
import uuid
from pathlib import Path

import grpc
import pytest

from kvferry_connector import storage_pb2
from kvferry_connector.layout import BlockKeyScope
from kvferry_connector.lookup import GrpcLookupClient

REPO = Path(__file__).resolve().parents[3]
LAYOUT_ID = "0123456789abcdef"
SHARDS = ((0, 0, 0), (0, 0, 1))
BLOCK_BYTES = 8192
BYTES_PER_TOKEN = 512
GRPC_TIMEOUT_S = 20.0
PORT_WAIT_S = 30.0
# 管理面始终校验 Bearer（D316），装置档关闭数据通道与 gRPC 鉴权时仍要带 token。
AUTH_TOKEN = "kvferry-shard-it-token"


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _wait_port(port: int, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1.0):
                return
        except OSError:
            time.sleep(0.2)
    raise TimeoutError(f"port 127.0.0.1:{port} not ready in {timeout_s}s")


def _spec() -> storage_pb2.KVSpec:
    """块口径：与存储节点 spec 等值，不等值时 PutBlock 被节点拒绝。"""
    return storage_pb2.KVSpec(
        block_bytes=BLOCK_BYTES,
        kv_precision="fp16",
        bytes_per_token=BYTES_PER_TOKEN,
        alignment_pad=0,
    )


def _payload(shard: tuple[int, int, int], seq: int) -> bytes:
    """分片字节：按分片号与块序号区分，便于逐片取回后逐字节对账。"""
    seed = bytes([shard[2] * 16 + seq % 16]) * 256
    return seed * (BLOCK_BYTES // 256)


class StorageNode:
    """一个 storage 实例：gRPC、数据通道、管理端点与进程句柄。"""

    def __init__(self, node_id: str, grpc_port: int, admin_port: int,
                 proc: subprocess.Popen, log_path: Path) -> None:
        self.node_id = node_id
        self.grpc_addr = f"127.0.0.1:{grpc_port}"
        self.admin_addr = f"127.0.0.1:{admin_port}"
        self.proc = proc
        self.log_path = log_path
        self.channel = grpc.insecure_channel(self.grpc_addr)

    def delete_key(self, canonical: str) -> int:
        """管理端点删一个三段键，返回 HTTP 状态码。"""
        req = urllib.request.Request(
            f"http://{self.admin_addr}/admin/blocks/{canonical}",
            method="DELETE",
            headers={"Authorization": f"Bearer {AUTH_TOKEN}"},
        )
        with urllib.request.urlopen(req, timeout=GRPC_TIMEOUT_S) as resp:
            return resp.status

    def close(self) -> None:
        self.channel.close()
        self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()


def _spawn(bin_path: Path, workdir: Path, node_id: str) -> StorageNode:
    data_dir = workdir / f"data-{node_id}"
    data_dir.mkdir(parents=True)
    grpc_port, transfer_port, admin_port = _free_port(), _free_port(), _free_port()
    config_path = workdir / f"config-{node_id}.yaml"
    spec_path = workdir / "spec.json"
    config_path.write_text(
        "\n".join(
            [
                f"node_id: {node_id}",
                "role: remote",
                f'members: ["127.0.0.1:{grpc_port}"]',
                "decision_endpoint: 127.0.0.1:1",
                f"data_dir: {data_dir}",
                "capacity_bytes: 268435456",
                "engine_endpoint: 127.0.0.1:0",
                f"listen: 127.0.0.1:{grpc_port}",
                f"transfer_listen: 127.0.0.1:{transfer_port}",
                "transfer_path: tcp",
                # 鉴权缺省开启（D316）：本机装置显式关闭数据通道与 gRPC 鉴权，
                # 管理面仍按白名单校验，token 由用例携带。
                "auth_required: false",
                f'auth_tokens: ["{AUTH_TOKEN}"]',
                "heartbeat_interval_s: 30",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    spec_path.write_text(
        json.dumps(
            {
                "block_bytes": BLOCK_BYTES,
                "kv_precision": "fp16",
                "bytes_per_token": BYTES_PER_TOKEN,
                "alignment_pad": 0,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    log_path = workdir / f"storage-{node_id}.log"
    # 决策 RPC token 经环境变量注入（D315）：配置了决策地址就必须有 token，
    # 本用例不连决策服务，token 只用于通过启动校验。
    env = dict(os.environ)
    env["KVFERRY_STORAGE_DECISION_TOKEN"] = AUTH_TOKEN
    with log_path.open("wb") as logf:
        proc = subprocess.Popen(
            [
                str(bin_path),
                "--config",
                str(config_path),
                "--spec-file",
                str(spec_path),
                "--admin-listen",
                f"127.0.0.1:{admin_port}",
            ],
            stdout=logf,
            stderr=subprocess.STDOUT,
            env=env,
        )
    try:
        _wait_port(grpc_port, PORT_WAIT_S)
        _wait_port(admin_port, PORT_WAIT_S)
    except TimeoutError:
        proc.terminate()
        proc.wait(timeout=10)
        raise
    return StorageNode(node_id, grpc_port, admin_port, proc, log_path)


def _build_storage_binary(out_path: Path) -> Path:
    # go 可能不在 PATH 里（本机装在 /usr/local/go/bin），按候选清单回退。
    go = shutil.which("go") or "/usr/local/go/bin/go"
    subprocess.run(
        [go, "build", "-o", str(out_path), "./storage/cmd/kvferry-storage"],
        cwd=REPO,
        check=True,
        timeout=300,
    )
    return out_path


@pytest.fixture(scope="module")
def nodes():
    """两个 storage 实例：A 落分片 0，B 落分片 1（跨节点用例按节点分开写）。"""
    workdir = Path(tempfile.mkdtemp(prefix="kvferry-shard-it-"))
    built: list[StorageNode] = []
    try:
        bin_path = _build_storage_binary(workdir / "kvferry-storage")
        built.append(_spawn(bin_path, workdir, "shard-node-a"))
        built.append(_spawn(bin_path, workdir, "shard-node-b"))
        yield built
    finally:
        for node in built:
            node.close()


@pytest.fixture(scope="module")
def scope() -> BlockKeyScope:
    """查询侧 scope：分片集取两片，自己那片取 0；写入用 key_of 逐片指定。"""
    return BlockKeyScope(LAYOUT_ID, (0, 0, 0), shards=SHARDS)


def _put(node: StorageNode, scope: BlockKeyScope, shard, block_hash: str, data: bytes) -> None:
    stub = node.channel.unary_unary(
        "/kvferry.storage.v1.BlockStore/PutBlock",
        request_serializer=storage_pb2.PutBlockRequest.SerializeToString,
        response_deserializer=storage_pb2.PutBlockResponse.FromString,
    )
    stub(
        storage_pb2.PutBlockRequest(
            node_id=node.node_id,
            spec=_spec(),
            block_data=data,
            block_key=scope.key_of(shard, block_hash).to_proto(),
        ),
        timeout=GRPC_TIMEOUT_S,
    )


def _lookup_raw(node: StorageNode, scope: BlockKeyScope, block_hash: str):
    stub = node.channel.unary_unary(
        "/kvferry.storage.v1.BlockStore/LookupBlocks",
        request_serializer=storage_pb2.LookupBlocksRequest.SerializeToString,
        response_deserializer=storage_pb2.LookupBlocksResponse.FromString,
    )
    resp = stub(
        storage_pb2.LookupBlocksRequest(block_keys=scope.shard_protos([block_hash])),
        timeout=GRPC_TIMEOUT_S,
    )
    return resp.entries


def _get_shard(node: StorageNode, scope: BlockKeyScope, shard, block_hash: str) -> bytes:
    stub = node.channel.unary_unary(
        "/kvferry.storage.v1.BlockStore/GetBlock",
        request_serializer=storage_pb2.GetBlockRequest.SerializeToString,
        response_deserializer=storage_pb2.GetBlockResponse.FromString,
    )
    resp = stub(
        storage_pb2.GetBlockRequest(
            spec=_spec(), block_key=scope.key_of(shard, block_hash).to_proto()
        ),
        timeout=GRPC_TIMEOUT_S,
    )
    return bytes(resp.block_data)


def _hash(tag: str) -> str:
    return hashlib.sha256(f"kvferry-shard-{uuid.uuid4().hex[:8]}-{tag}".encode()).hexdigest()


def _canonical(scope: BlockKeyScope, shard, block_hash: str) -> str:
    """三段键规范形态：布局-pp.dcp.tp-哈希，管理端点删片用这个字符串。"""
    return f"{scope.layout_id}-{shard[0]}.{shard[1]}.{shard[2]}-{block_hash}"


def test_sharded_hit_and_per_shard_get(nodes, scope):
    """4.4：两片都写入后全片命中，逐片取回的字节与写入一致。"""
    node = nodes[0]
    block_hash = _hash("hit")
    payloads = {shard: _payload(shard, 0) for shard in SHARDS}
    for shard, data in payloads.items():
        _put(node, scope, shard, block_hash, data)

    entries = _lookup_raw(node, scope, block_hash)
    assert len(entries) == len(SHARDS)
    assert all(e.found for e in entries), "两片都写入后应全片命中"
    assert [e.block_bytes for e in entries] == [BLOCK_BYTES] * len(SHARDS)

    for shard, data in payloads.items():
        assert _get_shard(node, scope, shard, block_hash) == data, "逐片取回字节应与写入一致"

    result = GrpcLookupClient(node.channel, scope=scope).lookup([block_hash])[0]
    assert result.found, "聚合口径：全片命中才算命中"
    assert len(result.shards) == len(SHARDS)


def test_delete_one_shard_makes_block_miss(nodes, scope):
    """4.5：删掉一片后，同一次查询的聚合结果为未命中。"""
    node = nodes[0]
    block_hash = _hash("drop")
    for shard in SHARDS:
        _put(node, scope, shard, block_hash, _payload(shard, 1))

    control = _hash("control")
    for shard in SHARDS:
        _put(node, scope, shard, control, _payload(shard, 2))

    assert node.delete_key(_canonical(scope, SHARDS[1], block_hash)) == 200

    entries = _lookup_raw(node, scope, block_hash)
    found_by_shard = {
        (e.block_key.shard_id.tp_rank): e.found for e in entries
    }
    assert found_by_shard[SHARDS[1][2]] is False, "被删的那片应未命中"

    client = GrpcLookupClient(node.channel, scope=scope)
    results = {r.block_hash: r.found for r in client.lookup([block_hash, control])}
    assert results[block_hash] is False, "缺一片即整块未命中"
    assert results[control] is True, "对照块应仍全片命中"


def test_shards_on_two_nodes_each_sees_own_shard_only(nodes, scope):
    """4.7：两片落在不同实例，任一实例的聚合都是未命中。"""
    node_a, node_b = nodes
    block_hash = _hash("cross")
    _put(node_a, scope, SHARDS[0], block_hash, _payload(SHARDS[0], 3))
    _put(node_b, scope, SHARDS[1], block_hash, _payload(SHARDS[1], 4))

    entries_a = _lookup_raw(node_a, scope, block_hash)
    entries_b = _lookup_raw(node_b, scope, block_hash)
    found_a = {e.block_key.shard_id.tp_rank: e.found for e in entries_a}
    found_b = {e.block_key.shard_id.tp_rank: e.found for e in entries_b}
    assert found_a[SHARDS[0][2]] is True and found_a[SHARDS[1][2]] is False
    assert found_b[SHARDS[1][2]] is True and found_b[SHARDS[0][2]] is False

    assert GrpcLookupClient(node_a.channel, scope=scope).lookup([block_hash])[0].found is False
    assert GrpcLookupClient(node_b.channel, scope=scope).lookup([block_hash])[0].found is False

    # 逐片取回按各自落点直连：两片都能取到，拼接依据是分片集顺序。
    assert _get_shard(node_a, scope, SHARDS[0], block_hash) == _payload(SHARDS[0], 3)
    assert _get_shard(node_b, scope, SHARDS[1], block_hash) == _payload(SHARDS[1], 4)
