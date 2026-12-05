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

import grpc
import pytest

from kvferry_connector import storage_pb2
from kvferry_connector.assembly import Assembly
from kvferry_connector.buffer import PinnedPool
from kvferry_connector.config import TransferConfig
from kvferry_connector.conn import connect, send_frame
from kvferry_connector.frame import FRAME_REQUEST, Frame
from kvferry_connector.scheduler import AbortEvent, RequestDoneEvent, Scheduler
from kvferry_connector.state import BlockTable

REPO = Path(__file__).resolve().parents[3]
RECORDS_PATH = os.environ.get("KVFERRY_DEMO_RECORDS", "")
RATE_LIMIT_MBPS = int(os.environ.get("KVFERRY_DEMO_RATE", "20"))
GRPC_TIMEOUT_S = 20.0
PORT_WAIT_S = 30.0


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
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def _unary(channel, method: str, req_type, resp_type):
    return channel.unary_unary(
        f"/kvferry.storage.v1.BlockStore/{method}",
        request_serializer=req_type.SerializeToString,
        response_deserializer=resp_type.FromString,
    )


def _put_block(channel, spec, block_hash: str, data: bytes, node_id: str) -> None:
    stub = _unary(channel, "PutBlock", storage_pb2.PutBlockRequest, storage_pb2.PutBlockResponse)
    stub(
        storage_pb2.PutBlockRequest(
            node_id=node_id, block_hash=block_hash, spec=spec, block_data=data
        ),
        timeout=GRPC_TIMEOUT_S,
    )


def _lookup_blocks(channel, hashes: list[str]):
    stub = _unary(channel, "LookupBlocks", storage_pb2.LookupBlocksRequest, storage_pb2.LookupBlocksResponse)
    resp = stub(storage_pb2.LookupBlocksRequest(block_hashes=hashes), timeout=GRPC_TIMEOUT_S)
    return [(e.block_hash, e.found, e.segment_offset, e.block_bytes) for e in resp.entries]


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
    ) -> None:
        self.node_id = node_id
        self.grpc_addr = grpc_addr
        self.transfer_addr = transfer_addr
        self.block_bytes = block_bytes
        self.proc = proc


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
        _put_block(channel, spec, block_hash, _block_payload(handle.block_bytes, i), handle.node_id)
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
        self.sock = connect(handle.transfer_addr)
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
        # 发送回调按批交付（R129）：测试桩逐块发整块请求帧。
        for block in batch:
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
        return self.assembly.receive_data(self.sock, self.request_id, self.handle.node_id)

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
    config_path.write_text(
        "\n".join(
            [
                f"node_id: {node_id}",
                # 决策懒连接（D51），演练不起决策服务，端口 1 快速失败后由循环重试。
                "decision_endpoint: 127.0.0.1:1",
                f"data_dir: {data_dir}",
                "capacity_bytes: 268435456",
                "engine_endpoint: 127.0.0.1:0",
                f"listen: 127.0.0.1:{grpc_port}",
                f"transfer_listen: 127.0.0.1:{transfer_port}",
                f"rate_limit_mbps: {rate_mbps}",
                "heartbeat_interval_s: 30",
                "read_cache_bytes: 0",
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
    with (workdir / f"storage-{node_id}.log").open("wb") as logf:
        proc = subprocess.Popen(
            [str(bin_path), "--config", str(config_path), "--spec-file", str(spec_path)],
            stdout=logf,
            stderr=subprocess.STDOUT,
        )
    try:
        _wait_port(grpc_port, PORT_WAIT_S)
        _wait_port(transfer_port, PORT_WAIT_S)
    except TimeoutError:
        proc.terminate()
        proc.wait(timeout=10)
        raise
    return StorageHandle(
        node_id, f"127.0.0.1:{grpc_port}", f"127.0.0.1:{transfer_port}", block_bytes, proc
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
    )
    b = StorageHandle(
        node_id=os.environ.get("KVFERRY_DEMO_B_NODE_ID", "storage-node-b"),
        grpc_addr=os.environ["KVFERRY_DEMO_B_GRPC"],
        transfer_addr=os.environ["KVFERRY_DEMO_B_TRANSFER"],
        block_bytes=int(os.environ.get("KVFERRY_DEMO_B_BLOCK_BYTES", "65536")),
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
    pipe = Pipeline(handle, channel, "req-loop", hashes, deadline, _now_ms, cap=2, slots=3)
    try:
        pipe.sched.enqueue(
            "req-loop", [(h, seq, deadline) for seq, h in enumerate(hashes)], handle.node_id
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
    pipe = Pipeline(handle, channel, "req-dead", hashes, deadline, clock, cap=2, slots=3)
    try:
        pipe.sched.enqueue(
            "req-dead", [(h, seq, deadline) for seq, h in enumerate(hashes)], handle.node_id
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
    pipe = Pipeline(handle, channel, "req-late", hashes, deadline, clock, cap=2, slots=3)
    try:
        pipe.sched.enqueue(
            "req-late", [(h, seq, deadline) for seq, h in enumerate(hashes)], handle.node_id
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
        handle, channel, "req-rate", hashes, deadline, _now_ms, cap=count, slots=count + 1
    )
    try:
        pipe.sched.enqueue(
            "req-rate", [(h, seq, deadline) for seq, h in enumerate(hashes)], handle.node_id
        )
        started = time.monotonic()
        pipe.sched.tick()
        for _ in range(count):
            assert pipe.receive_one()
        elapsed = time.monotonic() - started

        total_bytes = count * pipe.bb
        measured_mbps = total_bytes * 8 / elapsed / 1e6
        deviation_pct = round((measured_mbps - RATE_LIMIT_MBPS) / RATE_LIMIT_MBPS * 100, 2)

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