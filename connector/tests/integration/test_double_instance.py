"""双实例全链路集成测试（D56/D57/D58/D59/D61）。

两个 storage 实例取不同 node_id、数据目录与端口（gRPC 与数据通道各一个），
实例 B 当远端块服务：Python gRPC 客户端 PutBlock 预置块后，经 LookupBlocks
命中、请求帧与数据帧传输、装配回调与结束确认跑通回环取回。期限压测把期限压
到取回耗时以下，撤读事件按 D59 字段对账；迟到演练在撤读后收一条已在 socket
上的数据帧，断言迟到完成被丢弃、装配区无晚到写入。限速演练连实例 A，按
rate_limit_mbps 的令牌桶复现跨机带宽口径。全部用例不起 vLLM、不依赖 GPU，
端口与目录用临时资源，测试结束清理。

独立运行时本文件自建两个 storage 子进程（先 go build）；设 KVFERRY_DEMO_REUSE=1
时复用 scripts/demo_transfer_double.sh 已起的实例，地址与口径从环境变量读，
记录经 KVFERRY_DEMO_RECORDS 合并写 JSON 文件。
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
import uuid
from pathlib import Path
from types import SimpleNamespace

import grpc
import pytest

from kvferry_connector import storage_pb2
from kvferry_connector.assembly import Assembly
from kvferry_connector.buffer import PinnedPool
from kvferry_connector.config import TransferConfig
from kvferry_connector.conn import connect, send_auth, send_frame
from kvferry_connector.frame import FRAME_REQUEST, Frame
from kvferry_connector.layout import BlockKeyScope
from kvferry_connector.lookup import GrpcLookupClient
from kvferry_connector.rdma import (
    LANDING_HOST,
    LoopbackVerbs,
    RdmaTransferEngine,
    StagingReceiptClient,
)
from kvferry_connector.scheduler import AbortEvent, RequestDoneEvent, Scheduler
from kvferry_connector.state import BlockTable

REPO = Path(__file__).resolve().parents[3]
RECORDS_PATH = os.environ.get("KVFERRY_DEMO_RECORDS", "")
RATE_LIMIT_MBPS = int(os.environ.get("KVFERRY_DEMO_RATE", "20"))
# 数据通道路径（D60）：tcp 或 rdma，由装置脚本注入；缺省 tcp 保持既有形态。
TRANSFER_PATH = os.environ.get("KVFERRY_DEMO_TRANSFER_PATH", "tcp")
GRPC_TIMEOUT_S = 20.0
PORT_WAIT_S = 30.0
# 存储节点鉴权 token（D316）：gRPC metadata 与数据通道首帧共用同一白名单值。
# 装置脚本起的是关闭鉴权的本机档时，经 KVFERRY_DEMO_AUTH_REQUIRED=0 告知用例
# 不发送数据通道首帧；独立运行时缺省开启，保留鉴权路径覆盖。
AUTH_TOKEN = "kvferry-it-token"
AUTH_METADATA = (("authorization", f"Bearer {AUTH_TOKEN}"),)
AUTH_REQUIRED = os.environ.get("KVFERRY_DEMO_AUTH_REQUIRED", "1").lower() not in (
    "0",
    "false",
)
# 三段键布局与分片（D312）：演练里的实例与客户端共用同一布局指纹与分片，
# 预置块、查块、取块与两个客户端按它展开块键。
SCOPE = BlockKeyScope("0123456789abcdef", (0, 0, 0))


def _block_payload(block_bytes: int, seq: int) -> bytes:
    """预置块字节：256 字节周期模式，块间按序号区分，便于装配区逐字节对账。"""
    return (bytes([seq % 256]) * 256) * (block_bytes // 256)


def _now_ms() -> int:
    return time.monotonic_ns() // 1_000_000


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


def _record(section: str, payload: dict) -> None:
    """把演练结果合并进记录文件（KVFERRY_DEMO_RECORDS），无环境变量时只打印。"""
    print(f"[record] {section}: {json.dumps(payload, ensure_ascii=False)}")
    if not RECORDS_PATH:
        return
    path = Path(RECORDS_PATH)
    data: dict = {}
    if path.exists():
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            data = {}
    data[section] = payload
    path.write_text(
        json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )


def _unary(channel, method: str, req_type, resp_type):
    return channel.unary_unary(
        f"/kvferry.storage.v1.BlockStore/{method}",
        request_serializer=req_type.SerializeToString,
        response_deserializer=resp_type.FromString,
    )


def _put_block(channel, spec, block_hash: str, data: bytes, node_id: str) -> None:
    stub = _unary(
        channel, "PutBlock", storage_pb2.PutBlockRequest, storage_pb2.PutBlockResponse
    )
    stub(
        storage_pb2.PutBlockRequest(
            node_id=node_id,
            spec=spec,
            block_data=data,
            block_key=SCOPE.key(block_hash).to_proto(),
        ),
        timeout=GRPC_TIMEOUT_S,
        metadata=AUTH_METADATA,
    )


def _lookup_blocks(channel, hashes: list[str]):
    stub = _unary(
        channel,
        "LookupBlocks",
        storage_pb2.LookupBlocksRequest,
        storage_pb2.LookupBlocksResponse,
    )
    resp = stub(
        storage_pb2.LookupBlocksRequest(block_keys=SCOPE.protos(hashes)),
        timeout=GRPC_TIMEOUT_S,
        metadata=AUTH_METADATA,
    )
    return [
        (e.block_key.block_hash, e.found, e.segment_offset, e.block_bytes)
        for e in resp.entries
    ]


class FakeClock:
    """可手动推进的单调时钟（毫秒），期限压测用注入时钟控制到期时刻。"""

    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


class StorageHandle:
    """一个 storage 实例的连接信息与进程句柄。"""

    def __init__(
        self,
        node_id: str,
        grpc_addr: str,
        transfer_addr: str,
        block_bytes: int,
        proc: subprocess.Popen | None = None,
        log_path: str = "",
    ) -> None:
        self.node_id = node_id
        self.grpc_addr = grpc_addr
        self.transfer_addr = transfer_addr
        self.block_bytes = block_bytes
        self.proc = proc
        self.log_path = log_path


def _seed_blocks(handle: StorageHandle, channel, count: int) -> list[str]:
    """预置 count 个满块到实例，返回块哈希列表（列表顺序即前缀深度序）。"""
    spec = storage_pb2.KVSpec(
        block_bytes=handle.block_bytes,
        kv_precision="fp16",
        bytes_per_token=64,
        alignment_pad=0,
    )
    nonce = uuid.uuid4().hex[:8]
    hashes: list[str] = []
    for i in range(count):
        block_hash = hashlib.sha256(f"kvferry-demo-{nonce}-{i}".encode()).hexdigest()
        _put_block(
            channel,
            spec,
            block_hash,
            _block_payload(handle.block_bytes, i),
            handle.node_id,
        )
        hashes.append(block_hash)
    return hashes


class Pipeline:
    """把 Scheduler、Assembly 与实例数据通道接成回环链路的演练装置。

    copy_to_hbm 即装配区写入点：撤读后晚到的数据帧在此拦截，对应 8.1 的
    「锁释放后，未完成块即使数据已到 socket 也不再进入装配区」语义。
    """

    def __init__(
        self,
        handle: StorageHandle,
        channel,
        request_id: str,
        block_ids: list[str],
        deadline_ms: int,
        clock,
        cap: int,
        slots: int,
    ) -> None:
        self.handle = handle
        self.request_id = request_id
        self.bb = handle.block_bytes

        entries = _lookup_blocks(channel, block_ids)
        self.offset_of: dict[str, int] = {}
        self.seq_of: dict[str, int] = {}
        for seq, (block_hash, found, offset, nbytes) in enumerate(entries):
            assert found, f"block {block_hash} not found on {handle.node_id}"
            assert nbytes == self.bb, f"lookup bytes {nbytes} != block_bytes {self.bb}"
            self.offset_of[block_hash] = offset
            self.seq_of[block_hash] = seq

        self.pool = PinnedPool(self.bb * slots, self.bb)
        self.table = BlockTable()
        self.assembly_bytes = bytearray(self.bb * len(block_ids))
        self.aborted = False
        self.late_writes: list[str] = []
        self.aborts: list[AbortEvent] = []
        self.dones: list[RequestDoneEvent] = []
        # 发出的取回指令条数（D56）：路径切换对账按指令与完成事件条数对账。
        self.sent = 0
        self.sock = connect(handle.transfer_addr)
        if AUTH_REQUIRED:
            send_auth(self.sock, AUTH_TOKEN)
        self.assembly = Assembly(self.pool, self._copy_to_hbm, self._on_complete)
        self.sched = Scheduler(
            TransferConfig(),
            self.table,
            self.pool,
            clock,
            self._send_request,
            self._on_abort,
            self.dones.append,
            cap,
        )

    def _send_request(self, batch) -> None:
        # 发送回调按批交付（R129）：测试桩逐块发整块请求帧，逐块计数对账。
        for block in batch:
            self.sent += 1
            send_frame(
                self.sock,
                Frame(
                    type=FRAME_REQUEST,
                    block_id=block.block_id,
                    segment_offset=self.offset_of[block.block_id],
                ),
            )

    def _copy_to_hbm(self, payload: memoryview, block_id: str, _offset: int) -> None:
        if self.aborted:
            self.late_writes.append(block_id)
            return
        seq = self.seq_of[block_id]
        self.assembly_bytes[seq * self.bb : (seq + 1) * self.bb] = payload

    def _on_abort(self, event: AbortEvent) -> None:
        self.aborted = True
        self.aborts.append(event)

    def _on_complete(self, event) -> None:
        self.sched.on_block_done(event.block_id, self.bb)

    def receive_one(self) -> bool:
        return self.assembly.receive_data(
            self.sock, self.request_id, self.handle.node_id
        )

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


class Cluster:
    """双实例装置：实例 A 带限速口径，实例 B 功能口径，各持一条 gRPC 通道。"""

    def __init__(self, a: StorageHandle, b: StorageHandle) -> None:
        self.a = a
        self.b = b
        self.a_channel = grpc.insecure_channel(a.grpc_addr)
        self.b_channel = grpc.insecure_channel(b.grpc_addr)

    def close(self) -> None:
        self.a_channel.close()
        self.b_channel.close()
        for handle in (self.a, self.b):
            if handle.proc is None:
                continue
            handle.proc.terminate()
            try:
                handle.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                handle.proc.kill()
                handle.proc.wait()


def _spawn_storage(
    bin_path: Path, workdir: Path, node_id: str, block_bytes: int, rate_mbps: int
) -> StorageHandle:
    data_dir = workdir / f"data-{node_id}"
    data_dir.mkdir(parents=True)
    grpc_port, transfer_port = _free_port(), _free_port()
    config_path = workdir / f"config-{node_id}.yaml"
    spec_path = workdir / f"spec-{node_id}.json"
    # rdma 路径下 LookupBlocks 命中先暂存进读缓存并回注册地址（D184），读缓存须开启。
    read_cache_bytes = 268435456 if TRANSFER_PATH == "rdma" else 0
    config_path.write_text(
        "\n".join(
            [
                f"node_id: {node_id}",
                # 角色必填（D281）：两台实例各自成环，成员只含本机，副本数与最少确认数
                # 取缺省 1，写入不旁路、不复制，取回链路与角色无关。
                "role: remote",
                f'members: ["127.0.0.1:{grpc_port}"]',
                # 决策懒连接（D51），演练不起决策服务，端口 1 快速失败后由循环重试。
                "decision_endpoint: 127.0.0.1:1",
                f"data_dir: {data_dir}",
                "capacity_bytes: 268435456",
                "engine_endpoint: 127.0.0.1:0",
                f"listen: 127.0.0.1:{grpc_port}",
                f"transfer_listen: 127.0.0.1:{transfer_port}",
                f"transfer_path: {TRANSFER_PATH}",
                f"rate_limit_mbps: {rate_mbps}",
                "heartbeat_interval_s: 30",
                f"read_cache_bytes: {read_cache_bytes}",
                # 鉴权缺省开启（D316）：gRPC 与数据通道共用该白名单；装置脚本
                # 显式关闭时写 auth_required: false，不在用例里放宽生产缺省。
                (
                    f'auth_tokens: ["{AUTH_TOKEN}"]'
                    if AUTH_REQUIRED
                    else "auth_required: false"
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    spec_path.write_text(
        json.dumps(
            {
                "block_bytes": block_bytes,
                "kv_precision": "fp16",
                "bytes_per_token": 64,
                "alignment_pad": 0,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    log_path = workdir / f"storage-{node_id}.log"
    # 决策 RPC token 经环境变量注入（D315）：存储节点上报与心跳带 Bearer。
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
                # 两个本机实例不能共用缺省管理端口（D316），管理面仍绑回环。
                "--admin-listen",
                "127.0.0.1:0",
            ],
            stdout=logf,
            stderr=subprocess.STDOUT,
            env=env,
        )
    try:
        _wait_port(grpc_port, PORT_WAIT_S)
        _wait_port(transfer_port, PORT_WAIT_S)
    except TimeoutError:
        proc.terminate()
        proc.wait(timeout=10)
        raise
    return StorageHandle(
        node_id,
        f"127.0.0.1:{grpc_port}",
        f"127.0.0.1:{transfer_port}",
        block_bytes,
        proc,
        log_path=str(log_path),
    )


def _build_storage_binary(out_path: Path) -> Path:
    subprocess.run(
        ["go", "build", "-o", str(out_path), "./storage/cmd/kvferry-storage"],
        cwd=REPO,
        check=True,
        timeout=300,
    )
    return out_path


def _reuse_cluster() -> Cluster:
    a = StorageHandle(
        node_id=os.environ.get("KVFERRY_DEMO_A_NODE_ID", "storage-node-a"),
        grpc_addr=os.environ["KVFERRY_DEMO_A_GRPC"],
        transfer_addr=os.environ["KVFERRY_DEMO_A_TRANSFER"],
        block_bytes=int(os.environ.get("KVFERRY_DEMO_A_BLOCK_BYTES", "262144")),
        log_path=os.environ.get("KVFERRY_DEMO_A_LOG", ""),
    )
    b = StorageHandle(
        node_id=os.environ.get("KVFERRY_DEMO_B_NODE_ID", "storage-node-b"),
        grpc_addr=os.environ["KVFERRY_DEMO_B_GRPC"],
        transfer_addr=os.environ["KVFERRY_DEMO_B_TRANSFER"],
        block_bytes=int(os.environ.get("KVFERRY_DEMO_B_BLOCK_BYTES", "65536")),
        log_path=os.environ.get("KVFERRY_DEMO_B_LOG", ""),
    )
    return Cluster(a, b)


@pytest.fixture(scope="module")
def cluster():
    if os.environ.get("KVFERRY_DEMO_REUSE") == "1":
        demo = _reuse_cluster()
        yield demo
        demo.close()
        return
    workdir = Path(tempfile.mkdtemp(prefix="kvferry-double-it-"))
    demo: Cluster | None = None
    try:
        bin_path = _build_storage_binary(workdir / "kvferry-storage")
        a = _spawn_storage(bin_path, workdir, "storage-node-a", 262144, RATE_LIMIT_MBPS)
        b = _spawn_storage(bin_path, workdir, "storage-node-b", 65536, 0)
        demo = Cluster(a, b)
        yield demo
    finally:
        # 先停子进程再删目录：进程还持有段文件句柄，先删会留下挂住目录的残留进程。
        if demo is not None:
            demo.close()
        shutil.rmtree(workdir, ignore_errors=True)


def test_loopback_fetch_success(cluster):
    """回环取回：LookupBlocks 命中 → 数据帧传输 → 装配回调收到正确字节 → 确认帧 ok。"""
    handle, channel = cluster.b, cluster.b_channel
    hashes = _seed_blocks(handle, channel, 3)
    deadline = _now_ms() + 600_000
    pipe = Pipeline(
        handle, channel, "req-loop", hashes, deadline, _now_ms, cap=2, slots=3
    )
    try:
        pipe.sched.enqueue(
            "req-loop",
            [(h, seq, deadline) for seq, h in enumerate(hashes)],
            handle.node_id,
        )
        pipe.sched.tick()
        assert pipe.receive_one() and pipe.receive_one()
        pipe.sched.tick()
        assert pipe.receive_one()

        assert len(pipe.dones) == 1
        done = pipe.dones[0]
        assert done.request_id == "req-loop"
        assert done.completed_block_ids == frozenset(hashes)
        assert done.failed_block_ids == frozenset()
        assert done.prefix_depth == 3
        assert done.transferred_bytes == 3 * pipe.bb
        assert bytes(pipe.assembly_bytes) == b"".join(
            _block_payload(pipe.bb, i) for i in range(3)
        )
        _record(
            "loopback_fetch",
            {
                "blocks": 3,
                "completed": 3,
                "fetch_success_rate": 1.0,
                "deadline_miss_rate": 0.0,
                "transferred_bytes": done.transferred_bytes,
                "prefix_depth": done.prefix_depth,
            },
        )
    finally:
        pipe.close()


def test_deadline_pressure_abort(cluster):
    """期限压测：期限压到取回耗时以下，撤读事件按 D59 对账，recompute 语义由装配消费。"""
    handle, channel = cluster.b, cluster.b_channel
    hashes = _seed_blocks(handle, channel, 3)
    clock = FakeClock(1000)
    deadline = 1100
    pipe = Pipeline(
        handle, channel, "req-dead", hashes, deadline, clock, cap=2, slots=3
    )
    try:
        pipe.sched.enqueue(
            "req-dead",
            [(h, seq, deadline) for seq, h in enumerate(hashes)],
            handle.node_id,
        )
        pipe.sched.tick()
        assert pipe.receive_one() and pipe.receive_one()
        # 期限压到取回耗时以下：前两块完成后时钟越过期限，第三块被撤读。
        clock.advance(200)
        pipe.sched.tick()

        assert len(pipe.aborts) == 1
        abort = pipe.aborts[0]
        assert abort.request_id == "req-dead"
        assert abort.completed_block_ids == frozenset(hashes[:2])
        assert abort.prefix_depth == 2
        assert abort.transferred_bytes == 2 * pipe.bb

        assert len(pipe.dones) == 1
        done = pipe.dones[0]
        assert done.completed_block_ids == frozenset(hashes[:2])
        assert done.failed_block_ids == frozenset(hashes[2:])
        assert done.prefix_depth == 2

        assert pipe.table.get("req-dead", hashes[2]).state.value == "failed"

        # recompute 语义（kv_load_failure_policy=recompute，本用例到 connector 层为止）：
        # 连续前缀进装配区，截断点之后的块不进，剩余段留给上游重算。
        assert bytes(pipe.assembly_bytes[: 2 * pipe.bb]) == b"".join(
            _block_payload(pipe.bb, i) for i in range(2)
        )
        assert pipe.assembly_bytes[2 * pipe.bb :] == bytearray(pipe.bb)
        _record(
            "deadline_pressure",
            {
                "blocks": 3,
                "completed": 2,
                "failed": 1,
                "deadline_miss_rate": round(1 / 3, 4),
                "prefix_depth": abort.prefix_depth,
                "abort_event": {
                    "request_id": abort.request_id,
                    "completed_block_ids": sorted(abort.completed_block_ids),
                    "prefix_depth": abort.prefix_depth,
                    "transferred_bytes": abort.transferred_bytes,
                },
                "done_event": {
                    "completed": sorted(done.completed_block_ids),
                    "failed": sorted(done.failed_block_ids),
                    "prefix_depth": done.prefix_depth,
                },
                "abort_reconciled": True,
                "assembly_clean": True,
            },
        )
    finally:
        pipe.close()


def test_late_completion_dropped(cluster):
    """迟到演练：撤读后人为延迟一条结束确认，迟到完成被丢弃，装配区无晚到写入。"""
    handle, channel = cluster.b, cluster.b_channel
    hashes = _seed_blocks(handle, channel, 3)
    clock = FakeClock(1000)
    deadline = 60000
    pipe = Pipeline(
        handle, channel, "req-late", hashes, deadline, clock, cap=2, slots=3
    )
    try:
        pipe.sched.enqueue(
            "req-late",
            [(h, seq, deadline) for seq, h in enumerate(hashes)],
            handle.node_id,
        )
        pipe.sched.tick()
        assert pipe.receive_one() and pipe.receive_one()
        pipe.sched.tick()
        assert pipe.table.get("req-late", hashes[2]).state.value == "inflight"
        clock.advance(60000)
        pipe.sched.tick()

        assert len(pipe.aborts) == 1
        assert pipe.aborts[0].completed_block_ids == frozenset(hashes[:2])

        # 人为延迟的结束确认：撤读后 socket 上仍有那条数据帧，收完回 ok，
        # 但完成事件按请求级状态丢弃，装配区不出现晚到写入。
        assert pipe.receive_one() is True
        assert pipe.table.get("req-late", hashes[2]).state.value == "failed"
        assert len(pipe.dones) == 1
        assert hashes[2] not in pipe.dones[0].completed_block_ids
        assert pipe.late_writes == [hashes[2]]
        assert pipe.assembly_bytes[2 * pipe.bb :] == bytearray(pipe.bb)
        _record(
            "late_completion",
            {
                "dropped": True,
                "late_frame_received": True,
                "late_writes_blocked": len(pipe.late_writes),
                "assembly_clean": True,
                "prefix_depth": pipe.aborts[0].prefix_depth,
                "completed_block_ids": sorted(pipe.aborts[0].completed_block_ids),
            },
        )
    finally:
        pipe.close()


def test_rate_limit_bandwidth(cluster):
    """令牌桶限速演练：rate_limit_mbps 作用于存储侧数据帧发送，实测带宽与限速值偏差有数。"""
    handle, channel = cluster.a, cluster.a_channel
    count = 64
    hashes = _seed_blocks(handle, channel, count)
    deadline = _now_ms() + 600_000
    # 槽数取 cap+1：调度按 cap 占槽，装配接收轮用剩下的一个槽。调度槽直接交给
    # 接收的装配接线属 TODO 未完成项，两侧现阶段各从同一个池取槽。
    pipe = Pipeline(
        handle,
        channel,
        "req-rate",
        hashes,
        deadline,
        _now_ms,
        cap=count,
        slots=count + 1,
    )
    try:
        pipe.sched.enqueue(
            "req-rate",
            [(h, seq, deadline) for seq, h in enumerate(hashes)],
            handle.node_id,
        )
        started = time.monotonic()
        pipe.sched.tick()
        for _ in range(count):
            assert pipe.receive_one()
        elapsed = time.monotonic() - started

        total_bytes = count * pipe.bb
        measured_mbps = total_bytes * 8 / elapsed / 1e6
        deviation_pct = round(
            (measured_mbps - RATE_LIMIT_MBPS) / RATE_LIMIT_MBPS * 100, 2
        )

        assert len(pipe.dones) == 1
        assert len(pipe.dones[0].completed_block_ids) == count
        # 偏差带内判定：限速桶生效时实测不会显著高于限速；下界防整场静默无传输。
        assert measured_mbps <= RATE_LIMIT_MBPS * 1.5, (
            f"measured {measured_mbps:.1f}Mbps >> limit {RATE_LIMIT_MBPS}Mbps"
        )
        assert measured_mbps >= RATE_LIMIT_MBPS * 0.5, (
            f"measured {measured_mbps:.1f}Mbps << limit {RATE_LIMIT_MBPS}Mbps"
        )
        _record(
            "rate_limit",
            {
                "rate_limit_mbps": RATE_LIMIT_MBPS,
                "blocks": count,
                "block_bytes": pipe.bb,
                "total_bytes": total_bytes,
                "elapsed_s": round(elapsed, 3),
                "measured_mbps": round(measured_mbps, 2),
                "deviation_pct": deviation_pct,
                "note": "实测时长含令牌桶突发容量（burst 缺省 1 秒令牌量）、回环往返与接收端纯 Python CRC 开销，偏差按三者合并解释",
            },
        )
    finally:
        pipe.close()


def _get_block(channel, spec, block_hash: str) -> bytes:
    stub = _unary(
        channel, "GetBlock", storage_pb2.GetBlockRequest, storage_pb2.GetBlockResponse
    )
    resp = stub(
        storage_pb2.GetBlockRequest(
            spec=spec,
            block_key=SCOPE.key(block_hash).to_proto(),
        ),
        timeout=GRPC_TIMEOUT_S,
        metadata=AUTH_METADATA,
    )
    return resp.block_data


class _AddrLedger:
    """lookup 包装账本（D184）：登记命中项的注册地址到块哈希映射，供回环
    READ 按 (地址, rkey, 长度) 寻址定位块字节；登记只经 engine.register 的
    一次批量查询，避免重复暂存抬高引用计数。"""

    def __init__(self, inner) -> None:
        self._inner = inner
        self.addr_of: dict[int, str] = {}

    def lookup(self, hashes):
        results = self._inner.lookup(hashes)
        for result in results:
            if result.found:
                self.addr_of[result.mem_addr] = result.block_hash
        return results


def _staging_release_probe(log_path: str, request_id: str) -> tuple[dict | None, int]:
    """从实例日志取该请求的暂存释放行与最后一次批量查询的暂存水位（D184）。

    水位取释放前最后一条 lookupblocks returned 的 staging_bytes：装置顺序执行，
    该行即取回批量查询的水位，与释放行的差值即取回块的暂存字节。
    """
    released = None
    staged_before = 0
    if log_path and os.path.exists(log_path):
        with open(log_path, encoding="utf-8") as f:
            for line in f:
                try:
                    entry = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if entry.get("msg") == "lookupblocks returned":
                    staged_before = int(entry.get("staging_bytes") or 0)
                elif (
                    entry.get("msg") == "rdma staging released"
                    and entry.get("request_id") == request_id
                ):
                    released = entry
    return released, staged_before


def _run_rdma_round(handle, channel, request_id: str, count: int) -> dict:
    """rdma 路径取回一轮（D121 回环形态）：LookupBlocks 暂存回地址 → 回环
    READ 直读进主机中转落点（本机无 GPUDirect，落点固定主机中转档，R119）→
    读完成回执触发暂存释放（D184）。返回对账读数。"""
    bb = handle.block_bytes
    hashes = _seed_blocks(handle, channel, count)
    ledger = _AddrLedger(
        GrpcLookupClient(
            channel,
            timeout_ms=GRPC_TIMEOUT_S * 1000,
            metadata=AUTH_METADATA,
            scope=SCOPE,
        )
    )
    spec = storage_pb2.KVSpec(
        block_bytes=bb, kv_precision="fp16", bytes_per_token=64, alignment_pad=0
    )

    def reader(addr: int, _rkey: int, length: int) -> bytes | None:
        block_hash = ledger.addr_of.get(addr)
        if block_hash is None:
            return None
        return _get_block(channel, spec, block_hash)[:length]

    done_events: list[RequestDoneEvent] = []
    device = LoopbackVerbs(reader)
    engine = RdmaTransferEngine(
        storage_addr=handle.grpc_addr,
        transfer_addr=handle.transfer_addr,
        lookup=ledger,
        cfg=TransferConfig(
            transfer_path="rdma",
            recv_buffer_mib=2,
            rdma_qp_count=2,
            rdma_ack_timeout_ms=2000,
        ),
        block_bytes=bb,
        device=device,
        receipt=StagingReceiptClient.with_addr(
            handle.grpc_addr,
            timeout_ms=2000,
            cfg=TransferConfig(storage_token=AUTH_TOKEN),
            scope=SCOPE,
        ),
        on_request_done=done_events.append,
    )
    try:
        # 无 GPUDirect 时按主机中转跑通：回环装置落点为主机中转档（R119）。
        assert engine.landing_mode == LANDING_HOST
        binding = SimpleNamespace(
            request_id=request_id,
            block_hashes=tuple(hashes),
            block_size=16,
            start_block=0,
            matched_blocks=len(hashes),
            # 占位路径替身（D56）：无逐块期限与逐块来源，期限回退 deadline_ms。
            block_deadlines=(),
            block_nodes=(),
            source_node=handle.node_id,
            deadline_ms=None,
        )
        engine.register(binding)
        deadline = time.monotonic() + 30
        while not done_events and time.monotonic() < deadline:
            engine.tick()
            time.sleep(0.005)
        assert len(done_events) == 1
        done = done_events[0]
        assert done.request_id == request_id
        assert done.completed_block_ids == frozenset(hashes)
        assert done.failed_block_ids == frozenset()
        assert done.transferred_bytes == count * bb
        # 主机中转档落点留块字节快照（R119）：逐块与预置字节对账。
        for seq, block_hash in enumerate(hashes):
            assert bytes(engine.data(block_hash)) == _block_payload(bb, seq)
        # 读完成回执触发暂存释放（D184）：实例日志出现该请求的释放行，释放后
        # 暂存水位回落取回块字节数即暂存无残留（回执、撤读、rkey 超期三源取
        # 回执源；tcp 路径取回的暂存由 rkey 超期源回收，不在此对账）。
        released = None
        staged_before = 0
        wait_deadline = time.monotonic() + 10
        while released is None and time.monotonic() < wait_deadline:
            released, staged_before = _staging_release_probe(
                handle.log_path, request_id
            )
            if released is None:
                time.sleep(0.05)
        assert released is not None, (
            "read completion receipt must release staging (D184)"
        )
        assert released.get("blocks") == count
        assert released.get("staging_bytes") == staged_before - count * bb
        return {
            "instructions": len(device.read_log),
            "completed_events": len(done_events),
            "completed_blocks": len(done.completed_block_ids),
            "landing": engine.landing_mode,
        }
    finally:
        engine.close()


def test_path_switch_parity(cluster):
    """路径切换对账（D56）：tcp 与 rdma 各跑一轮取回，对账指令与完成事件条数。

    tcp 装置只跑 tcp 轮；rdma 装置（transfer_path=rdma，D121）两轮都跑，rdma
    轮按回环口径完成取回与暂存释放，两轮条数一致即切换前后行为一致。
    """
    handle, channel = cluster.b, cluster.b_channel
    count = 3
    rdma_round: dict | None = None
    if TRANSFER_PATH == "rdma":
        rdma_round = _run_rdma_round(handle, channel, "req-parity-rdma", count)

    # tcp 轮：同一装置按既有帧形态取回，指令条数经请求帧计数。
    hashes = _seed_blocks(handle, channel, count)
    deadline = _now_ms() + 600_000
    pipe = Pipeline(
        handle, channel, "req-parity-tcp", hashes, deadline, _now_ms, cap=2, slots=3
    )
    try:
        pipe.sched.enqueue(
            "req-parity-tcp",
            [(h, seq, deadline) for seq, h in enumerate(hashes)],
            handle.node_id,
        )
        pipe.sched.tick()
        assert pipe.receive_one() and pipe.receive_one()
        pipe.sched.tick()
        assert pipe.receive_one()
        assert len(pipe.dones) == 1
        tcp_round = {
            "instructions": pipe.sent,
            "completed_events": len(pipe.dones),
            "completed_blocks": len(pipe.dones[0].completed_block_ids),
        }
    finally:
        pipe.close()

    record: dict = {"status": "ok", "rounds": {"tcp": tcp_round}}
    if rdma_round is not None:
        landing = rdma_round.pop("landing")
        assert tcp_round["instructions"] == rdma_round["instructions"] == count
        assert tcp_round["completed_events"] == rdma_round["completed_events"] == 1
        assert tcp_round["completed_blocks"] == rdma_round["completed_blocks"] == count
        record["rounds"]["rdma"] = rdma_round
        record["parity"] = True
        record["landing"] = landing
    _record("path_switch_parity", record)
