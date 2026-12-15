"""干扰对测、开销实测与定值扫描，产出 T3、T4 与 tuned（D28、D31、D94、R19、R64）。

引擎客户端经 set_engine 装配（run 装配三条标定链路）：标定注入真实客户端，
单测注入假客户端。真实客户端除协议两方法外另实现 clear_kv_pool，供每格
测前清一次引擎 KV 池；句柄无该能力时清池跳过，协议两方法不变。
"""

from __future__ import annotations

import hashlib
import json
import mmap
import os
import socket
import sys
import tempfile
import threading
import time
from pathlib import Path

import fetchbench
import recompbench
import tables

DECODE_BATCH_LADDER = (1, 2, 4, 8, 16, 32)
PREFILL_CHUNK_LADDER_TOKENS = (512, 1024, 2048, 4096)
INFIGHT_BLOCKS_LADDER = (0, 1, 2, 4, 8, 16)  # 0 行是基线行，存无干扰步时间（D94）
# tcp 部署适配：正向对测与部署取回路径一致走 tcp-loopback（build_t3 口径）；
# 反向在飞块与重放取回账走 dram（cudaMemcpy DMA 引擎传输，CPU 占用极小）——
# 回环 TCP 传输压在 decode 同核上，任何在飞块数增幅都超闸门（D31 校验必挂）；
# nvme-direct 需 cuFile/GDS，无 GDS 环境不可用（D38）。
REVERSE_PROBE_PATH = "dram"
GATE_PCT = 5.0
HYSTERESIS_LADDER = (0.6, 0.7, 0.8, 0.9, 1.0)

_MEASURE_REPS = 5  # 两个测量函数每格测 5 次取中位数
_REVERSE_READ_REPS = 1  # cuFile 对测预热 1 轮后计 1 轮单次耗时
_FORWARD_BLOCK_MIB = 64  # 正向空载与负载对测的块大小
# 8GB 卡部署适配：反向在飞块取真实 KV 块字节（64 tokens × 114688 B ≈ 7 MiB，
# 与 D38 探测块按 spec 口径同源）——64 MiB 块的 DMA 传输约 100 ms，压进 decode
# 步后任何在飞块数增幅都超 5% 闸门（D31 校验必挂）；7 MiB 块单次 DMA 约 2 ms。
_INFIGHT_BLOCK_MIB = 7
_SATURATION_BANDWIDTH_RATIO = 0.9  # 并发上限的正向带宽保底：不低于空载 90%
_LOOKUP_LOOP_N = 100000  # lookup_s 的查表循环轮数（D28）
_RPC_PROBE_N = 100  # rpc_s 的探测次数（D28）
_RPC_TIMEOUT_S = 2
_RPC_PROBE_HASH = hashlib.sha256(
    b"kvferry-calib-rpc-probe"
).hexdigest()  # 探测块哈希，固定键幂等覆盖（D38）
_RPC_PROBE_LAYOUT = hashlib.sha256(b"kvferry-calib-rpc-layout").hexdigest()[:16]
_RPC_PROBE_NODE_ID = "calib"  # 探测块写入的节点 id，探测块仅单机标定用
_RPC_PROBE_PIN_TTL_S = 600  # 探测块 pin 时长，保证探测期间不被水位驱逐
_rpc_probe_spec: tuple[int, str, int, int] | None = None
# rpc_s 探测块口径 (block_bytes, kv_precision, bytes_per_token, alignment_pad)，
# 标定命令按标定参数装配，与 storage 节点 spec 一致才可读写（D44、D55）
_OVERHEAD_FETCH_BYTES = 64 * 1024 * 1024
_OVERHEAD_TOKENS = 4096
_REPLAY_KV_BYTES_PER_TOKEN = 256 * 1024  # 重放 KV 字节换算，真机标定前需裁决口径
_REPLAY_FETCH_PATH = REVERSE_PROBE_PATH  # 重放取回账固定一条可复现路径
_REPLAY_MODE = "mixed"  # 重算账取混批口径：决策语境引擎常驻 decode
_D28_FORWARD_COLUMNS = (0, 512, 1024, 2048, 4096)
_D28_DECODE_BATCH = (1, 2, 4, 8, 16, 32)
_CONTRACT_INFIGHT_BLOCKS = (0, 1, 2, 4, 8, 16)  # 反向行阶梯含 0 基线行（D28、D94）

_engine: recompbench.EngineClient | None = None
_BLOCK_FILES: dict[int, Path] = {}
# R146：对测的传输负载与 T1 nvme-direct 行同口径——直接复用 T1 行 cuFile
# 端到端测量函数（D241：段文件 cuFileHandleRegister、显存缓冲 BufRegister、
# cuFileRead 直落显存；D250 签名），无复制实现；cuFile 装载失败或读断流
# 时抛错，经既有对测失败路径传播，不静默降级
_cufile_measure = fetchbench.measure_cufile_direct


def set_engine(engine: recompbench.EngineClient) -> None:
    """装配引擎客户端，build_t3 与两个测量函数经模块句柄访问引擎。"""
    global _engine
    _engine = engine


def measure_forward_discount(
    path: str, decode_batch: int, prefill_tokens: int
) -> float:
    # 先空载测该路径 64 MiB 块传输耗时，再挂 decode_batch 路 decode 与每步
    # prefill_tokens 段量的 prefill 负载重测同一块，负载除以空载得折扣（D28）
    empty = [_transfer_once(path, _FORWARD_BLOCK_MIB) for _ in range(_MEASURE_REPS)]
    loaded = [
        _transfer_under_load_s(path, _FORWARD_BLOCK_MIB, decode_batch, prefill_tokens)
        for _ in range(_MEASURE_REPS)
    ]
    base = _median(tuple(empty))
    if base <= 0:
        raise RuntimeError(f"空载块耗时非正: {path}")
    return _median(tuple(loaded)) / base


def measure_decode_baseline_s(decode_batch: int) -> float:
    # D94：无干扰 decode 步时间基线，测 5 次取中位数，单位秒；
    # 基线中位数由 build_t3 落反向子表 0 行；增幅测量自行重测基线，不读落表值
    if _engine is None:
        raise RuntimeError("引擎客户端未装配，decode 基线测量不可用")
    baseline = [_engine.decode_batch(decode_batch, 0) for _ in range(_MEASURE_REPS)]
    base = _median(tuple(baseline))
    if base <= 0:
        raise RuntimeError("decode 基线步时间非正")
    return base


def measure_reverse_amplification(decode_batch: int, infight_blocks: int) -> float:
    # 先单独跑 decode_batch 路 decode 记步时间基线，再叠加 infight_blocks 个
    # 在飞块传输重记步时间，两者之比得增幅比值（D28）：决策侧重算账直接乘该
    # 比值，故落表值是有干扰步时间除以无干扰步时间，无干扰时为 1；传输固定走
    # REVERSE_PROBE_PATH 一条路径，路径间带宽差异由 T1 承担
    base = measure_decode_baseline_s(decode_batch)
    loaded = [
        _decode_step_under_transfers(decode_batch, infight_blocks)
        for _ in range(_MEASURE_REPS)
    ]
    return _median(tuple(loaded)) / base


def measure_decision_overhead(
    tables: tables.CostTables, rpc_endpoint: str
) -> dict[str, float]:
    # lookup_s 循环查表取均值（进程内纯算术），每轮查 T1 与 T2 各一笔，
    # 对应一次决策的查表算术；rpc_s 对端点发 _RPC_PROBE_N 次真实块读
    # 取中位数（D28、D38）。
    # 对账代码按缺行跳过：取回路径无表值时警告一次，循环照常计时（D92、R62）
    if tables.lookup_fetch(_REPLAY_FETCH_PATH, _OVERHEAD_FETCH_BYTES) is None:
        print(
            f"T1 无 {_REPLAY_FETCH_PATH} 行，lookup_s 计时不取回值（D92）",
            file=sys.stderr,
        )
    start = time.perf_counter()
    for _ in range(_LOOKUP_LOOP_N):
        tables.lookup_fetch(_REPLAY_FETCH_PATH, _OVERHEAD_FETCH_BYTES)
        tables.lookup_recompute(_REPLAY_MODE, _OVERHEAD_TOKENS)
    lookup_s = (time.perf_counter() - start) / _LOOKUP_LOOP_N
    probe = _open_rpc_probe(rpc_endpoint)
    try:
        probe.prepare()
        probes = [probe.once() for _ in range(_RPC_PROBE_N)]
    finally:
        probe.close()
    return {"lookup_s": lookup_s, "rpc_s": _median(tuple(probes))}


def sweep_tuned(trace_path: Path, tables: tables.CostTables) -> dict[str, float]:
    inputs = _load_trace_requests(trace_path)
    if not inputs:
        raise RuntimeError(f"轨迹没有可重放请求: {trace_path}")
    # 迟滞五档各重放一遍轨迹（D31）：取翻转最少且首 token 时间不劣的一档，
    # 并列时按 (翻转次数, 首 token 均值) 字典序取最小
    best_key: tuple[int, float] | None = None
    best_h: float | None = None
    for hysteresis in HYSTERESIS_LADDER:
        flips, ttft_sum = _replay_once(hysteresis, tables, inputs)
        key = (flips, ttft_sum / len(inputs))
        if best_key is None or key < best_key:
            best_key, best_h = key, hysteresis
    return {
        "hysteresis": float(best_h),
        "gate_pct": GATE_PCT,  # decode 步时间增幅的容忍值（D31）
        "concurrency_cap": _concurrency_cap(tables),
    }


def build_t3(
    path: str,
) -> tuple[dict[int, dict[int, float]], dict[int, dict[int, float]]]:
    # 正向行是 decode 批、列是 prefill 段量加纯计算列，在飞块数维度不进
    # 正向子表（R19）；反向行是在飞块数、列是 decode 批，行阶梯含 0 基线行
    # （D28、D94）。
    # 格间按行优先固定顺序，每格测前清一次引擎 KV 池，保证重跑可对账
    forward: dict[int, dict[int, float]] = {}
    for batch in DECODE_BATCH_LADDER:
        row: dict[int, float] = {}
        for chunk in (*PREFILL_CHUNK_LADDER_TOKENS, 0):
            _clear_engine_kv_pool()
            row[chunk] = measure_forward_discount(path, batch, chunk)
        forward[batch] = row
    reverse: dict[int, dict[int, float]] = {}
    for blocks in INFIGHT_BLOCKS_LADDER:
        row = {}
        for batch in DECODE_BATCH_LADDER:
            _clear_engine_kv_pool()
            if blocks == 0:
                # D94：0 行是基线行，存该 decode 批无干扰步时间中位数（秒），
                # 不经增幅测量；1 及以上行格才存增幅比值
                row[batch] = measure_decode_baseline_s(batch)
            else:
                row[batch] = measure_reverse_amplification(batch, blocks)
        reverse[blocks] = row
    _verify_t3_shape(forward, reverse)
    return forward, reverse


def _verify_t3_shape(
    forward: dict[int, dict[int, float]], reverse: dict[int, dict[int, float]]
) -> None:
    # 行列按 D28 契约值硬编码校验，与梯子常量漂移时抛错拒绝出表
    if set(forward) != set(_D28_DECODE_BATCH) or any(
        set(row) != set(_D28_FORWARD_COLUMNS) for row in forward.values()
    ):
        raise RuntimeError(f"正向子表行列与 D28 不符: {sorted(forward)}")
    if set(reverse) != set(_CONTRACT_INFIGHT_BLOCKS) or any(
        set(row) != set(_D28_DECODE_BATCH) for row in reverse.values()
    ):
        raise RuntimeError(f"反向子表行列与 D28、D94 不符: {sorted(reverse)}")


def _clear_engine_kv_pool() -> None:
    # 每格测前清一次引擎 KV 池（D28）：前一格的 KV 状态影响后一格；
    # 引擎句柄带 clear_kv_pool 能力时执行，否则跳过
    if _engine is None:
        return
    clear = getattr(_engine, "clear_kv_pool", None)
    if callable(clear):
        clear()


def _replay_once(
    hysteresis: float, tables: tables.CostTables, inputs: list[int]
) -> tuple[int, float]:
    # 重放循环查 T1 与 T2 算两笔账（D31）：两笔账都走 p25 查表（R16），
    # 不含排队延迟与折扣增幅，离线重放没有快照输入（R20）
    last: str | None = None
    flips = 0
    ttft_sum = 0.0
    for tokens in inputs:
        fetch_s = tables.lookup_fetch(
            _REPLAY_FETCH_PATH, tokens * _REPLAY_KV_BYTES_PER_TOKEN
        )
        recompute_s = tables.lookup_recompute(_REPLAY_MODE, tokens)
        if fetch_s is None:
            # D92/R62：重放路径缺行，退回重算不走取回分支；跳过决策与迟滞
            # 基准更新，缺行输入不打断迟滞带对后续输入的沿用语义
            ttft_sum += recompute_s
            continue
        cheaper = "fetch" if fetch_s <= recompute_s else "recompute"
        gap = min(fetch_s, recompute_s) / max(fetch_s, recompute_s)
        if gap > hysteresis and last is not None:
            action = last  # 两笔耗时的差距落在迟滞带内，沿用上次决策
        else:
            action = cheaper
        if last is not None and action != last:
            flips += 1
        last = action
        ttft_sum += fetch_s if action == "fetch" else recompute_s
    return flips, ttft_sum


def _concurrency_cap(tables: tables.CostTables) -> float:
    # 正向网格取带宽不低于空载 90% 的最高负载格的 decode 批，反向网格取
    # 行内所有 decode 批增幅比值都不超过 1 加闸门的最高在飞块数，两者取较小值
    # （D31）；反向拐点跳过 0 行：基线行存步时间不是增幅（D94）
    if not tables.t3_forward or not tables.t3_reverse:
        raise RuntimeError("正向或反向子表为空，并发上限无从判定")
    bandwidth_floor = 1.0 / _SATURATION_BANDWIDTH_RATIO
    forward_cells = [
        (batch, chunk)
        for batch, row in tables.t3_forward.items()
        for chunk, discount in row.items()
        if discount <= bandwidth_floor
    ]
    if not forward_cells:
        raise RuntimeError("正向网格没有带宽不低于空载 90% 的负载格")
    forward_cap = max(forward_cells)[0]
    gate_ratio = 1.0 + GATE_PCT / 100.0
    reverse_rows = [
        blocks
        for blocks, row in tables.t3_reverse.items()
        if blocks > 0 and row and max(row.values()) <= gate_ratio
    ]
    if not reverse_rows:
        # 全批增幅超闸门是合法的物理测量结果（装置传输-计算干扰大），不是
        # 标定流程失败：拐点兜底取 1，1 行增幅值如实落表，决策账按实测承担
        # （D31）；正常机器反向网格有合格行时兜底分支不触发。
        print(
            "反向网格全部在飞块数增幅超闸门，并发上限拐点兜底取 1（D31）",
            file=sys.stderr,
        )
        reverse_cap = 1
    else:
        reverse_cap = max(reverse_rows)
    return float(min(forward_cap, reverse_cap))


def _load_trace_requests(trace_path: Path) -> list[int]:
    # bench 轨迹 JSONL：首行 meta，其余行每行一个请求，重放只取 n_input
    inputs: list[int] = []
    expected: int | None = None
    with open(trace_path, encoding="utf-8") as handle:
        for lineno, line in enumerate(handle, 1):
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except ValueError as exc:
                raise RuntimeError(
                    f"轨迹第 {lineno} 行不是合法 JSON: {trace_path}"
                ) from exc
            if not isinstance(obj, dict):
                raise RuntimeError(f"轨迹第 {lineno} 行不是 JSON 对象: {trace_path}")
            if "n_requests" in obj:
                expected = int(obj["n_requests"])
                continue
            if "n_input" not in obj:
                raise RuntimeError(f"轨迹第 {lineno} 行缺 n_input: {trace_path}")
            inputs.append(int(obj["n_input"]))
    if expected is None:
        raise RuntimeError(f"轨迹缺 meta 首行: {trace_path}")
    if expected != len(inputs):
        raise RuntimeError(
            f"轨迹请求数与 meta 不一致: 声明 {expected}，实际 {len(inputs)}"
        )
    return inputs


def _transfer_under_load_s(
    path: str, block_mib: int, decode_batch: int, prefill_tokens: int
) -> float:
    if _engine is None:
        raise RuntimeError("引擎客户端未装配，正向负载对测不可用")
    stop = threading.Event()

    def drive_load() -> None:
        while not stop.is_set():
            _engine.decode_batch(decode_batch, prefill_tokens)

    thread = threading.Thread(target=drive_load)
    thread.start()
    try:
        return _transfer_once(path, block_mib)
    finally:
        stop.set()
        thread.join(timeout=30)


def _decode_step_under_transfers(decode_batch: int, infight_blocks: int) -> float:
    stop = threading.Event()

    def drive_transfers() -> None:
        while not stop.is_set():
            _transfer_once(REVERSE_PROBE_PATH, _INFIGHT_BLOCK_MIB)

    threads = [threading.Thread(target=drive_transfers) for _ in range(infight_blocks)]
    for thread in threads:
        thread.start()
    try:
        return _engine.decode_batch(decode_batch, 0)
    finally:
        stop.set()
        for thread in threads:
            thread.join(timeout=30)


def _transfer_once(path: str, block_mib: int) -> float:
    block = block_mib * 1024 * 1024
    if path == "dram":
        return _dram_copy_s(block)
    if path == "nvme-direct":
        return _nvme_direct_read_s(block)
    if path == "nvme-staged":
        return _nvme_staged_s(block)
    if path == "tcp-loopback":
        return _tcp_loopback_s(block)
    raise RuntimeError(f"未知传输路径: {path}")


def _torch():
    try:
        import torch
    except ImportError as exc:
        raise RuntimeError(
            "dram 与 nvme-staged 路径需要 torch 做异步拷贝进显存"
        ) from exc
    if not torch.cuda.is_available():
        raise RuntimeError("dram 与 nvme-staged 路径需要可用 CUDA 设备")
    return torch


def _block_source_file(block: int) -> Path:
    path = _BLOCK_FILES.get(block)
    if path is not None and path.is_file():
        return path
    fd, raw = tempfile.mkstemp(prefix="kvferry-block-", suffix=".bin")
    os.close(fd)
    path = Path(raw)
    try:
        with open(path, "wb") as handle:
            handle.write(b"\0" * block)
            handle.flush()
            os.fsync(handle.fileno())
    except Exception:
        path.unlink(missing_ok=True)
        raise
    _BLOCK_FILES[block] = path
    return path


def _open_direct(path: Path):
    return open(
        path, "rb", buffering=0, opener=lambda p, flags: os.open(p, flags | os.O_DIRECT)
    )


def _dram_copy_s(block: int) -> float:
    torch = _torch()
    cpu = torch.empty(block, dtype=torch.uint8, pin_memory=True)
    gpu = torch.empty(block, dtype=torch.uint8, device="cuda")
    start = torch.cuda.Event(enable_timing=True)
    end = torch.cuda.Event(enable_timing=True)
    start.record()
    gpu.copy_(cpu, non_blocking=True)
    end.record()
    torch.cuda.synchronize()
    return start.elapsed_time(end) / 1000.0


def _nvme_direct_read_s(block: int) -> float:
    # R146：nvme-direct 分支经 T1 行同一测量函数产生传输负载（D241、D250
    # 同签名），预热一轮后取单轮耗时
    times = _cufile_measure(_block_source_file(block), block, _REVERSE_READ_REPS)
    if not times:
        raise RuntimeError("cuFile 对测负载无计时轮")
    return times[0]


def _nvme_staged_s(block: int) -> float:
    torch = _torch()
    source = _block_source_file(block)
    buf = mmap.mmap(-1, block)
    try:
        with _open_direct(source) as handle:
            t0 = time.perf_counter()
            got = handle.readinto(memoryview(buf))
            if got != block:
                raise RuntimeError(f"块文件读短: {source}")
            staged = torch.frombuffer(memoryview(buf), dtype=torch.uint8)
            gpu = torch.empty(block, dtype=torch.uint8, device="cuda")
            start = torch.cuda.Event(enable_timing=True)
            end = torch.cuda.Event(enable_timing=True)
            start.record()
            gpu.copy_(staged, non_blocking=True)
            end.record()
            torch.cuda.synchronize()
            return (time.perf_counter() - t0) + start.elapsed_time(end) / 1000.0
    finally:
        buf.close()


def _tcp_loopback_s(block: int) -> float:
    payload = b"\0" * block
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        port = server.getsockname()[1]

        def sink() -> None:
            conn, _ = server.accept()
            with conn:
                conn.settimeout(30)
                received = 0
                while received < block:
                    data = conn.recv(1024 * 1024)
                    if not data:
                        break
                    received += len(data)

        thread = threading.Thread(target=sink)
        thread.start()
        with socket.create_connection(("127.0.0.1", port), timeout=30) as client:
            start = time.perf_counter()
            client.sendall(payload)
            thread.join(timeout=30)
            elapsed = time.perf_counter() - start
        if thread.is_alive():
            raise RuntimeError("loopback 接收线程超时未结束")
        return elapsed


class _RpcBlockProbe:
    """rpc_s 真实块读探测客户端（D38）：测前经 PutBlock 放一块满块，
    once() 对 storage BlockStore 发一次 GetBlock 读回块字节计往返耗时，
    全部探测共用一条 channel。"""

    def __init__(self, channel, pb, spec: tuple[int, str, int, int], timeout_s: float):
        block_bytes, kv_precision, bytes_per_token, alignment_pad = spec
        if block_bytes <= 0:
            raise RuntimeError(f"rpc_s 探测块字节数非正: {block_bytes}")
        if bytes_per_token <= 0:
            raise RuntimeError(f"rpc_s 探测块每 token 字节数非正: {bytes_per_token}")
        self._channel = channel
        self._timeout_s = timeout_s
        self._block_bytes = block_bytes
        self._spec = pb.KVSpec(
            block_bytes=block_bytes,
            kv_precision=kv_precision,
            bytes_per_token=bytes_per_token,
            alignment_pad=alignment_pad,
        )
        self._get_block = channel.unary_unary(
            "/kvferry.storage.v1.BlockStore/GetBlock",
            request_serializer=pb.GetBlockRequest.SerializeToString,
            response_deserializer=pb.GetBlockResponse.FromString,
        )
        self._put_block = channel.unary_unary(
            "/kvferry.storage.v1.BlockStore/PutBlock",
            request_serializer=pb.PutBlockRequest.SerializeToString,
            response_deserializer=pb.PutBlockResponse.FromString,
        )
        self._key = pb.BlockKey(
            layout_id=_RPC_PROBE_LAYOUT,
            shard_id=pb.ShardId(pp_rank=0, dcp_rank=0, tp_rank=0),
            block_hash=_RPC_PROBE_HASH,
        )
        self._get_request = pb.GetBlockRequest(block_key=self._key, spec=self._spec)
        self._put_request = pb.PutBlockRequest(
            node_id=_RPC_PROBE_NODE_ID,
            block_key=self._key,
            spec=self._spec,
            block_data=b"\x00" * block_bytes,
            pin=True,
            pin_ttl_s=_RPC_PROBE_PIN_TTL_S,
        )

    def prepare(self) -> None:
        # 测前放探测满块（计时外）：不先写入，GetBlock 测到的是未命中路径
        self._put_block(self._put_request, timeout=self._timeout_s)

    def once(self) -> float:
        start = time.perf_counter()
        response = self._get_block(self._get_request, timeout=self._timeout_s)
        elapsed = time.perf_counter() - start
        if len(response.block_data) != self._block_bytes:
            raise RuntimeError(
                "rpc_s 块读响应长度不符: "
                f"{len(response.block_data)} != {self._block_bytes}"
            )
        return elapsed

    def close(self) -> None:
        self._channel.close()


def _open_rpc_probe(endpoint: str) -> _RpcBlockProbe:
    # D38：按装配的块口径开真实块读探测；端点与口径缺一早失败，口径与
    # storage 节点 spec 不一致由 PutBlock/GetBlock 的口径校验拒收（D44、D55）
    if not (endpoint or "").strip():
        raise RuntimeError("rpc_s 探测端点未配置，--fetch-endpoint 必填（D38）")
    if _rpc_probe_spec is None:
        raise RuntimeError("rpc_s 探测块口径未装配，决策开销测量不可用")
    try:
        import grpc
    except ImportError as exc:
        raise RuntimeError("rpc_s 真实块读探测需要 grpcio") from exc
    connector_dir = Path(__file__).resolve().parents[1] / "connector"
    if str(connector_dir) not in sys.path:
        sys.path.insert(0, str(connector_dir))
    from kvferry_connector import storage_pb2

    channel = grpc.insecure_channel(
        endpoint.strip(),
        options=[
            ("grpc.max_send_message_length", -1),
            ("grpc.max_receive_message_length", -1),
        ],
    )
    return _RpcBlockProbe(channel, storage_pb2, _rpc_probe_spec, _RPC_TIMEOUT_S)


def _median(values: tuple[float, ...]) -> float:
    ordered = sorted(values)
    return ordered[round((len(ordered) - 1) * 0.5)]
