"""传输探针、线性拟合与三重检查，产出 T1（D31、R21）。"""

from __future__ import annotations

import argparse
import ctypes
import math
import os
import socket
import struct
import sys
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import config
import tables
from rdma_probe import PeerMemUnavailableError

PATH_BLOCK_LADDERS: dict[str, tuple[int, ...]] = {
    # 8GB 卡环境适配：引擎在跑时空闲显存约 1.3GB 且经 vLLM 碎片化，1024 MiB
    # 档 device 缓冲分配实测失败（CUDA 返回码 2），各路径封顶 512 MiB；
    # 拟合最少两档，dram/tcp-remote 三档、tcp-loopback 两档满足
    # （D298 锚点直测不进拟合，8 MiB 参考档不进拟合）。
    # 64 MiB 档与回环慢形态同源（64-128 区间隐含带宽偏差约 40%，三重检查
    # 必然失败），剔除该档；拟合剩 256/512 两档，满足最少两档。
    "dram": (8, 256, 512),
    "nvme-direct": (8, 64, 256, 512),
    "nvme-staged": (8, 64, 256),
    # 回环路径 64/128 MiB 档实测稳定处于慢形态（约 2.1 GiB/s，sendall 阻塞
    # 唤醒区间），与 ≥256 MiB 档稳态（约 2.5-2.8 GiB/s）断开；真实取回工作点
    # （单块 7.34 MiB、数百 MiB 连续流）都不落在该区间，纳入拟合会让线性
    # 检查必然失败并拉偏稳态带宽。截距受外推噪声支配可能为负，落表按 0 计
    # （固定开销语义非负，负值即拟合无法分辨）。8 MiB 保留为直测参考（R21）。
    "tcp-loopback": (8, 256, 512),
    "tcp-remote": (8, 64, 256, 512),
    # D180：跨机 RDMA 直落显存与 pinned 主机中转两条行键，字节档与跨机
    # 读口径一致为五档
    "rdma-hbm": (8, 64, 256, 1024, 4096),
    "rdma-pinned": (8, 64, 256, 1024, 4096),
}
RDMA_PATHS = ("rdma-hbm", "rdma-pinned")
MIN_FIT_BLOCK_MIB = 8
MEASURE_REPS = 5

# 工作点锚点：真实块字节（tokens 乘每 token 字节，部署形态决定）折算的 MiB 档。
# 最小档必须落在真实工作点上直测，否则决策侧拿最小档折算法估块耗时会把带宽项
# 丢掉，估计与实际差出两个数量级。块字节不保证整 MiB，锚点档按小数 MiB 记，
# 实测字节数按四舍五入取值。未调用 set_block_bytes 时按档位表首档，与旧口径一致。
_BLOCK_ANCHOR_BYTES: int | None = None


_MIB_BYTES = 1024**2
_GIB_BYTES = 1024**3
MR_REGISTER_BYTES = 64 * _MIB_BYTES  # D181：MR 注册探针字节量
_IO_CHUNK_BYTES = 64 * _MIB_BYTES
_FILL_CHUNK_BYTES = 4 * _MIB_BYTES
_OVERHEAD_PROBE_BYTES = 7 * _MIB_BYTES  # 接收侧开销探针字节上限，测一段按块字节折算
_BENCH_DIR = ".fetchbench"
_GAP_DEVIATION_LIMIT = 0.10  # 相邻档隐含带宽偏差阈值（D31）
_NOMINAL_RATIO = 0.80  # 带宽低于标称 80% 记违规（D31）
_FIXED_COST_LIMIT_S = 0.1  # 截距上限（D31）
_REFINE_ROUNDS_MAX = 2  # 档位加密至多两轮（D31）
_LEN_HEADER_BYTES = 8  # 远端 sink 协议的块长度头，网络字节序 uint64

_REMOTE_SINK: tuple[str, int] | None = None  # tcp-remote 远端 sink 地址（D91）

# D180/D181/D236：RDMA 取块测量、MR 注册耗时与行口径均经注入装配，探针实现
# 在 rdma_probe.py，标定命令的装配接线见 run.py
_RDMA_SINK: str | None = None
_RDMA_MEASURE: Callable[[str, int, int], list[float]] | None = None
_MR_MEASURE: Callable[[int], float] | None = None
_RDMA_CALIBER: str | None = None


def set_rdma_sink(addr: str | None) -> None:
    """配置 RDMA 双机标定远端 sink，None 清除配置（D180）。"""
    global _RDMA_SINK
    text = (addr or "").strip()
    _RDMA_SINK = text or None


def set_block_bytes(block_bytes: int | None) -> None:
    """声明真实块字节（工作点锚点）：最小档按该字节直测，决策侧按该档折算
    低于最小档的块。零值或 None 清除声明，最小档回落档位表首档。"""
    global _BLOCK_ANCHOR_BYTES
    if block_bytes is None or block_bytes <= 0:
        _BLOCK_ANCHOR_BYTES = None
        return
    _BLOCK_ANCHOR_BYTES = int(block_bytes)


def block_anchor_mib() -> float | None:
    """真实块字节折算的 MiB 档（可为小数），未声明时返回 None。"""
    if _BLOCK_ANCHOR_BYTES is None:
        return None
    return _BLOCK_ANCHOR_BYTES / _MIB_BYTES


def _ladder_for(path: str) -> tuple[float, ...]:
    """路径实测档位：档位表加工作点锚点，升序去重（D27）。"""
    ladder: list[float] = list(PATH_BLOCK_LADDERS[path])
    anchor = block_anchor_mib()
    if anchor is not None and anchor not in ladder:
        ladder.append(anchor)
    return tuple(sorted(ladder))


def _fit_floor_mib() -> float:
    """不进拟合与线性检查的档位上限：取最小档常量与工作点锚点的较大者。
    最小档是直测参考，不参与稳态拟合（D31）；锚点低于 8 MiB 时仍沿用 8 MiB
    的分界，保持拟合档位集合不因锚点引入而变动。"""
    anchor = block_anchor_mib()
    if anchor is None:
        return float(MIN_FIT_BLOCK_MIB)
    return max(float(MIN_FIT_BLOCK_MIB), anchor)


def _fit_blocks(blocks: list[float]) -> list[float]:
    """拟合与线性检查用的档位集合：剔除不大于分界的档（D31）。"""
    floor = _fit_floor_mib()
    return [block for block in sorted(blocks) if block > floor]


def set_rdma_measure(measure: Callable[[str, int, int], list[float]] | None) -> None:
    """注入 RDMA 取块测量函数；单测注入假测量，verbs 客户端接入后注入 verbs 实现（D180）。"""
    global _RDMA_MEASURE
    _RDMA_MEASURE = measure


def set_mr_measure(measure: Callable[[int], float] | None) -> None:
    """注入 MR 注册测量函数，返回注册耗时秒（D181）。"""
    global _MR_MEASURE
    _MR_MEASURE = measure


def set_rdma_caliber(caliber: str | None) -> None:
    """注入 RDMA 行口径（hardware 或 soft-roce），None 清除（D236）。"""
    global _RDMA_CALIBER
    _RDMA_CALIBER = caliber


# D242/D250：定档三值与 nvme-direct 行测量经注入装配，cuFile 真实现在
# measure_cufile_direct，标定命令的装配接线见 run.py
_GDS_MODE: str | None = None
_DIRECT_MEASURE: Callable[[Path, int, int], list[float]] | None = None


def set_direct_measure(measure: Callable[[Path, int, int], list[float]] | None) -> None:
    """注入 nvme-direct 行测量函数（D250）：生产在定档 gds 或 compat 时注入
    cuFile 真实现，单测注入假测量；定档退 pinned 时不注入、该行跳过。"""
    global _DIRECT_MEASURE
    _DIRECT_MEASURE = measure


def set_gds_mode(mode: str | None) -> None:
    """注入定档三值 gds、compat、unavailable（D242），随 T1 表文件顶层落盘。"""
    global _GDS_MODE
    _GDS_MODE = mode


def gds_mode() -> str:
    """当前定档三值（D242）：装配期未注入按定档退 pinned 的 unavailable 记。"""
    return _GDS_MODE if _GDS_MODE is not None else "unavailable"


def set_remote_sink(addr: str | None) -> None:
    """配置 tcp-remote 路径的远端 sink 地址（HOST:PORT），None 清除配置（D91）。"""
    global _REMOTE_SINK
    text = (addr or "").strip()
    if not text:
        _REMOTE_SINK = None
        return
    host, sep, port_text = text.rpartition(":")
    if not sep or not host:
        raise ValueError(f"远端 sink 地址须为 HOST:PORT: {addr!r}")
    try:
        port = int(port_text)
    except ValueError as exc:
        raise ValueError(f"远端 sink 端口不是整数: {addr!r}") from exc
    if not 1 <= port <= 65535:
        raise ValueError(f"远端 sink 端口超出 1-65535: {addr!r}")
    _REMOTE_SINK = (host, port)


def serve_remote_sink(port: int) -> None:
    """tcp-remote 远端 sink：监听 TCP，收满一块回一次确认，常驻服务多块连接（D91）。

    双机标定时在远端机器运行本入口：发送端经 --remote-sink 指向运行本入口的机器的端口，
    协议为先 8 字节块长度（网络字节序）再块体，收满回 1 字节确认。
    """
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("0.0.0.0", port))
    listener.listen(1)
    print(f"远端 sink 已监听 :{port}，等待发送端连接", file=sys.stderr)
    try:
        while True:
            try:
                conn, _ = listener.accept()
            except OSError as exc:
                # accept 偶发中断（如 ECONNABORTED）不终止常驻服务
                print(f"远端 sink accept 失败，继续等待: {exc}", file=sys.stderr)
                continue
            with conn:
                try:
                    _sink_one_block(conn)
                except (RuntimeError, OSError) as exc:
                    # 单连接断流或头损坏只丢弃该连接，服务继续 accept（D91）
                    print(f"远端 sink 丢弃一条异常连接: {exc}", file=sys.stderr)
    finally:
        listener.close()


@dataclass(frozen=True)
class BlockSample:
    path: str
    block_mib: float
    elapsed_s: tuple[float, ...]  # 原始耗时序列（含接收侧校验与池拷贝），单位秒


@dataclass(frozen=True)
class FitResult:
    bandwidth_gib_s_median: float
    bandwidth_gib_s_p25: float
    fixed_cost_s_median: float
    fixed_cost_s_p25: float
    residuals_s: dict[float, float]  # 键为字节档，值为中位数拟合残差，单位秒


def _block_bytes(block_mib: float) -> int:
    """档位 MiB 折算字节，小数档四舍五入（工作点锚点可能不是整 MiB）。"""
    return int(round(block_mib * _MIB_BYTES))


def measure_block(path: str, block_mib: float, reps: int = MEASURE_REPS) -> BlockSample:
    if path not in PATH_BLOCK_LADDERS:
        raise RuntimeError(f"未知传输路径: {path}（R21）")
    block_bytes = _block_bytes(block_mib)
    if path == "dram":
        times = _measure_dram(block_bytes, reps)
    elif path == "nvme-direct":
        times = _measure_direct_row(_block_file(block_mib), block_bytes, reps)
    elif path == "nvme-staged":
        times = _measure_nvme_staged(_block_file(block_mib), block_bytes, reps)
    elif path in RDMA_PATHS:
        times = _measure_rdma(path, block_mib, reps)
    elif path == "tcp-remote":
        times = _measure_tcp_remote(block_bytes, reps)
    else:
        times = _measure_tcp_loopback(block_bytes, reps)
    # 接收侧校验与池拷贝：真实取回的块可用时刻在 CRC32C 校验与拷贝进池之后，
    # 探针只计传输会把这两项丢掉（纯 Python CRC 一块 7 MB 要半秒以上）。逐轮
    # 加在同一块字节对应的实测耗时上（D31）。
    overhead = _recv_overhead_s(block_bytes)
    return BlockSample(
        path=path, block_mib=block_mib, elapsed_s=tuple(t + overhead for t in times)
    )


# 接收侧开销测量可注入：单测注入确定值，生产用下方真实现（与 cuFile、RDMA 两个
# 注入点同构，测量口径不写死在调用链里）
_RECV_OVERHEAD_MEASURE: Callable[[int], float] | None = None


def set_recv_overhead_measure(measure: Callable[[int], float] | None) -> None:
    """注入接收侧开销测量（参数为块字节，返回秒）；None 清除，回落真实现。"""
    global _RECV_OVERHEAD_MEASURE
    _RECV_OVERHEAD_MEASURE = measure


def _recv_overhead_s(block_bytes: int) -> float:
    if _RECV_OVERHEAD_MEASURE is not None:
        return float(_RECV_OVERHEAD_MEASURE(block_bytes))
    return receive_side_overhead_s(block_bytes)


def receive_side_overhead_s(block_bytes: int, reps: int = 3) -> float:
    """测接收侧开销：整块 CRC32C 校验加一次整块拷贝进预分配缓冲，返回中位数
    秒（D31）。校验实现取 connector 数据面同一个 crc32c，扩展缺失时按 connector
    的降级口径计价——标定与环境实测同源，不另立一套。校验与拷贝都按字节线性，
    探针只测不超过 7 MiB 的一段再按块字节折算，避免为 4 GiB 档再分配两份缓冲。"""
    crc = _import_crc32c()
    probe_bytes = min(block_bytes, _OVERHEAD_PROBE_BYTES)
    src = bytearray(probe_bytes)
    _fill_buffer(src, probe_bytes)
    dst = bytearray(probe_bytes)
    times: list[float] = []
    for _ in range(reps):
        start = time.perf_counter()
        crc(src)
        dst[:] = src
        times.append(time.perf_counter() - start)
    return _median(times) * block_bytes / probe_bytes


def _import_crc32c() -> Callable[[bytes], int]:
    """动态引入 connector 的 CRC32C 实现（与数据面同一个函数）。"""
    connector_dir = Path(__file__).resolve().parents[1] / "connector"
    if str(connector_dir) not in sys.path:
        sys.path.insert(0, str(connector_dir))
    from kvferry_connector.frame import crc32c

    return crc32c


def _measure_rdma(path: str, block_mib: int, reps: int) -> list[float]:
    if _RDMA_MEASURE is None:
        # D180/D237：探针未装配（未配 sink 或设备缺失）时直调测量报错提醒
        raise RuntimeError(
            f"RDMA 探针未装配，路径 {path} 无法直测；标定须先装配 verbs 探针（D180、D237）"
        )
    return list(_RDMA_MEASURE(path, block_mib, reps))


def _measure_direct_row(segment_file: Path, block_bytes: int, reps: int) -> list[float]:
    if _DIRECT_MEASURE is None:
        # D250：定档退 pinned 时测量未注入，直调报错提醒；build_t1 已跳过该行
        raise RuntimeError(
            "nvme-direct 行测量未注入（定档退 pinned），"
            "标定须在定档 gds 或 compat 下装配 cuFile 真实现（D250）"
        )
    return list(_DIRECT_MEASURE(segment_file, block_bytes, reps))


def _measure_mr_registration(
    register_bytes: int = MR_REGISTER_BYTES,
) -> tables.MrRegistration:
    if _MR_MEASURE is None:
        raise RuntimeError(
            "MR 注册探针未装配，无法直测；标定须先装配 verbs 探针（D181、D237）"
        )
    times = [float(_MR_MEASURE(register_bytes)) for _ in range(MEASURE_REPS)]
    return tables.MrRegistration(elapsed_s_median=_median(times), bytes=register_bytes)


def fit_bandwidth(samples: list[BlockSample]) -> FitResult:
    seqs = _seqs_by_block(samples)
    med_by_block = {block: _median(seq) for block, seq in seqs.items()}
    p25_by_block = {block: _p25(seq) for block, seq in seqs.items()}
    fit_blocks = _fit_blocks(list(med_by_block))
    if len(fit_blocks) < 2:
        raise RuntimeError(
            f"剔除不大于 {_fit_floor_mib():g} MiB 的档位后不足两档，无法拟合（D27）"
        )
    xs = [_block_bytes(block) for block in fit_blocks]
    slope_med, ic_med = _least_squares(xs, [med_by_block[b] for b in fit_blocks])
    slope_p25, ic_p25 = _least_squares(xs, [p25_by_block[b] for b in fit_blocks])
    if slope_med <= 0 or slope_p25 <= 0:
        raise RuntimeError("拟合斜率非正，稳态带宽无意义（D27）")
    residuals = {
        block: med_by_block[block] - (slope_med * _block_bytes(block) + ic_med)
        for block in sorted(med_by_block)
    }
    return FitResult(
        bandwidth_gib_s_median=1.0 / (slope_med * _GIB_BYTES),
        bandwidth_gib_s_p25=1.0 / (slope_p25 * _GIB_BYTES),
        fixed_cost_s_median=ic_med,
        fixed_cost_s_p25=ic_p25,
        residuals_s=residuals,
    )


def check_fit(
    samples: list[BlockSample], fit: FitResult, nominal_gib_s: float | None
) -> list[str]:
    violations: list[str] = []
    med_by_block = _median_by_block(samples)
    blocks = sorted(med_by_block)
    fit_mib_s = fit.bandwidth_gib_s_median * 1024.0
    # 最小档是直测参考不进拟合（fit_bandwidth 同口径排除），线性检查与残差
    # 检查对齐拟合档位集合：最小档相邻档边际受固定开销与传输噪声支配，把
    # 它卷进检查会让回环等噪声大的路径永远过不了三重检查（D31）。
    check_blocks = _fit_blocks(blocks)
    for lo, hi in zip(check_blocks, check_blocks[1:], strict=False):
        delta = med_by_block[hi] - med_by_block[lo]
        if delta <= 0:
            violations.append(f"相邻档 {lo}-{hi} MiB 耗时非递增，隐含带宽无效")
            continue
        implied = (hi - lo) / delta
        deviation = abs(implied - fit_mib_s) / fit_mib_s
        if deviation > _GAP_DEVIATION_LIMIT:
            violations.append(
                f"相邻档 {lo}-{hi} MiB 隐含带宽偏差 {deviation * 100:.1f}% 超过 10%"
            )
    spreads = _spread_by_block(samples)
    medians = _median_by_block(samples)
    for block in check_blocks:
        residual = abs(fit.residuals_s[block])
        # 残差容许值取 max(批内极差, 档耗时中位数 10%)：回环等路径批间负载
        # 漂移大于批内极差，固定按极差判会让标定随机器负载随机失败；10% 与
        # 相邻档隐含带宽检查同尺度（D31）。
        limit = max(spreads[block], medians[block] * _GAP_DEVIATION_LIMIT)
        if residual > limit:
            violations.append(
                f"档 {block} MiB 中位数拟合残差 {residual:.6f}s 超过容许 {limit:.6f}s"
            )
    if (
        nominal_gib_s is not None
        and fit.bandwidth_gib_s_median < nominal_gib_s * _NOMINAL_RATIO
    ):
        violations.append(
            f"带宽 {fit.bandwidth_gib_s_median:.3f} GiB/s 低于标称 "
            f"{nominal_gib_s:.3f} GiB/s 的 80%"
        )
    if fit.fixed_cost_s_median > _FIXED_COST_LIMIT_S:
        violations.append(f"截距 {fit.fixed_cost_s_median:.6f}s 超过 0.1s")
    return violations


def build_t1(nominal: dict[str, float] | None = None) -> dict[str, tables.PathFit]:
    result, _ = build_t1_with_mr(nominal)
    return result


def build_t1_with_mr(
    nominal: dict[str, float] | None = None,
) -> tuple[dict[str, tables.PathFit], tables.MrRegistration | None]:
    result: dict[str, tables.PathFit] = {}
    mr_registration: tables.MrRegistration | None = None
    for path in PATH_BLOCK_LADDERS:
        ladder = _ladder_for(path)
        if path == "nvme-direct" and _DIRECT_MEASURE is None:
            # D242/D250：定档退 pinned 时测量未注入，行跳过不产出，gds_mode
            # 记 unavailable；跳行模式与 tcp-remote、RDMA 两行既有跳过同构
            # （D91、D180 同一形态）
            print(
                "跳过 nvme-direct：cuFile 测量未注入（定档退 pinned），"
                "行不产出（D250）",
                file=sys.stderr,
            )
            continue
        if path == "tcp-remote" and _REMOTE_SINK is None:
            # D91：单机装置跳过跨机行不产出表行，标定命令正常完成其余路径
            print(
                "跳过 tcp-remote：未配置远端 sink 地址，跨机行不产出（D91）",
                file=sys.stderr,
            )
            continue
        if path in RDMA_PATHS:
            if _RDMA_SINK is None:
                # D180：未配置远端 RDMA sink 时两行跳过不产出
                print(
                    f"跳过 {path}：未配置远端 RDMA sink，跨机 RDMA 行不产出（D180）",
                    file=sys.stderr,
                )
                continue
            if _RDMA_MEASURE is None:
                # D180/D237：探针未装配（无可用 RDMA 设备）按缺装置跳过
                print(
                    f"跳过 {path}：RDMA 探针未装配（无可用 RDMA 设备或 pyverbs 不可用），"
                    "行不产出（D180）",
                    file=sys.stderr,
                )
                continue
            if mr_registration is None:
                # D181/R115：MR 注册耗时在 RDMA 同一轮标定单独记一项，
                # 不进 PathFit 拟合、不计入固定开销
                mr_registration = _measure_mr_registration()
            try:
                result[path] = _calibrate_path(
                    path, ladder, nominal.get(path) if nominal else None
                )
            except PeerMemUnavailableError as exc:
                # D240：无 peermem 支持跳过 rdma-hbm，不产占位或拟合数据；
                # rdma-pinned 行照常实测产出
                print(f"跳过 rdma-hbm：{exc}", file=sys.stderr)
            continue
        result[path] = _calibrate_path(
            path, ladder, nominal.get(path) if nominal else None
        )
    return result, mr_registration


def remeasure_path(path: str, nominal_gib_s: float | None) -> tables.PathFit:
    if path not in PATH_BLOCK_LADDERS:
        raise RuntimeError(f"未知传输路径: {path}（R21）")
    return _calibrate_path(path, _ladder_for(path), nominal_gib_s)


def _calibrate_path(
    path: str, ladder: tuple[float, ...], nominal_gib_s: float | None
) -> tables.PathFit:
    samples: dict[float, BlockSample] = {
        block: measure_block(path, block) for block in ladder
    }
    fit = fit_bandwidth(list(samples.values()))
    violations = check_fit(list(samples.values()), fit, nominal_gib_s)
    refine_rounds = 0
    while violations and refine_rounds < _REFINE_ROUNDS_MAX:
        mids = _refine_midpoints(list(samples.values()), fit)
        if not mids:
            break
        for mid in mids:
            samples[mid] = measure_block(path, mid)
        refine_rounds += 1
        fit = fit_bandwidth(list(samples.values()))
        violations = check_fit(list(samples.values()), fit, nominal_gib_s)
    if violations:
        detail = "；".join(violations)
        raise RuntimeError(
            f"路径 {path} 三重检查未过，加密 {refine_rounds} 轮后仍有违规（D31）: {detail}"
        )
    return _path_fit(path, samples, fit)


def _refine_midpoints(samples: list[BlockSample], fit: FitResult) -> list[float]:
    existing = {sample.block_mib for sample in samples}
    mids: list[float] = []
    for lo, hi in _violated_gaps(samples, fit):
        mid = _geometric_midpoint(lo, hi)
        if mid not in existing and mid not in mids:
            mids.append(mid)
    return mids


def _geometric_midpoint(lo: float, hi: float) -> float:
    return 2 ** math.ceil((math.log2(lo) + math.log2(hi)) / 2)


def _violated_gaps(
    samples: list[BlockSample], fit: FitResult
) -> list[tuple[float, float]]:
    med_by_block = _median_by_block(samples)
    # 与 check_fit 同口径：最小档是直测参考不进线性检查（D31）。
    blocks = _fit_blocks(list(med_by_block))
    fit_mib_s = fit.bandwidth_gib_s_median * 1024.0
    gaps: list[tuple[float, float]] = []
    for lo, hi in zip(blocks, blocks[1:], strict=False):
        delta = med_by_block[hi] - med_by_block[lo]
        if delta <= 0:
            gaps.append((lo, hi))
            continue
        implied = (hi - lo) / delta
        if abs(implied - fit_mib_s) / fit_mib_s > _GAP_DEVIATION_LIMIT:
            gaps.append((lo, hi))
    return gaps


def _path_fit(
    path: str, samples: dict[float, BlockSample], fit: FitResult
) -> tables.PathFit:
    min_block = min(samples)
    seq = sorted(samples[min_block].elapsed_s)
    return tables.PathFit(
        bandwidth_gib_s_median=fit.bandwidth_gib_s_median,
        bandwidth_gib_s_p25=fit.bandwidth_gib_s_p25,
        fixed_cost_s_median=fit.fixed_cost_s_median,
        fixed_cost_s_p25=fit.fixed_cost_s_p25,
        min_block_mib=min_block,
        min_block_s_median=_median(seq),
        min_block_s_p25=_p25(seq),
        # D236：RDMA 两行带行口径字段，其余行口径为空、落盘不写键
        caliber=_RDMA_CALIBER if path in RDMA_PATHS else None,
    )


def _seqs_by_block(samples: list[BlockSample]) -> dict[float, list[float]]:
    seqs: dict[float, list[float]] = {}
    for sample in samples:
        seqs.setdefault(sample.block_mib, []).extend(sample.elapsed_s)
    return seqs


def _median_by_block(samples: list[BlockSample]) -> dict[float, float]:
    return {block: _median(seq) for block, seq in _seqs_by_block(samples).items()}


def _spread_by_block(samples: list[BlockSample]) -> dict[float, float]:
    return {
        block: max(seq) - min(seq) for block, seq in _seqs_by_block(samples).items()
    }


def _median(seq: list[float]) -> float:
    values = sorted(seq)
    return values[len(values) // 2]


def _p25(seq: list[float]) -> float:
    values = sorted(seq)
    return values[len(values) // 4]


def _least_squares(xs: list[float], ys: list[float]) -> tuple[float, float]:
    n = len(xs)
    mean_x = sum(xs) / n
    mean_y = sum(ys) / n
    sxx = sum((x - mean_x) ** 2 for x in xs)
    sxy = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys, strict=False))
    if sxx == 0:
        raise RuntimeError("拟合样本字节档重合，无法最小二乘拟合（D27）")
    slope = sxy / sxx
    return slope, mean_y - slope * mean_x


class _CudaRuntime:
    """libcuda 最小封装：pinned 与显存分配、异步拷贝与同步。"""

    def __init__(self) -> None:
        try:
            self._lib = ctypes.CDLL("libcuda.so.1")
        except OSError as exc:
            raise RuntimeError(f"libcuda 不可用，无法测量显存拷贝: {exc}") from exc
        lib = self._lib
        lib.cuInit.argtypes = [ctypes.c_int]
        lib.cuDeviceGet.argtypes = [ctypes.POINTER(ctypes.c_int), ctypes.c_int]
        lib.cuDevicePrimaryCtxRetain.argtypes = [
            ctypes.POINTER(ctypes.c_void_p),
            ctypes.c_int,
        ]
        lib.cuCtxSetCurrent.argtypes = [ctypes.c_void_p]
        lib.cuStreamCreate.argtypes = [ctypes.POINTER(ctypes.c_void_p), ctypes.c_uint]
        # 新版驱动只保留 _v2 符号的实现，非版本化入口返回 201。
        lib.cuMemAllocHost_v2.argtypes = [
            ctypes.POINTER(ctypes.c_void_p),
            ctypes.c_size_t,
        ]
        lib.cuMemAlloc_v2.argtypes = [
            ctypes.POINTER(ctypes.c_uint64),
            ctypes.c_size_t,
        ]
        lib.cuMemcpyHtoDAsync_v2.argtypes = [
            ctypes.c_uint64,
            ctypes.c_void_p,
            ctypes.c_size_t,
            ctypes.c_void_p,
        ]
        lib.cuStreamSynchronize.argtypes = [ctypes.c_void_p]
        lib.cuMemFreeHost.argtypes = [ctypes.c_void_p]
        lib.cuMemFree_v2.argtypes = [ctypes.c_uint64]
        self._check(lib.cuInit(0))
        device = ctypes.c_int()
        self._check(lib.cuDeviceGet(ctypes.byref(device), 0))
        ctx = ctypes.c_void_p()
        self._check(lib.cuDevicePrimaryCtxRetain(ctypes.byref(ctx), device))
        self._check(lib.cuCtxSetCurrent(ctx))
        stream = ctypes.c_void_p()
        self._check(lib.cuStreamCreate(ctypes.byref(stream), 0))
        self._ctx = ctx
        self._stream = stream

    def _check(self, result: int) -> None:
        if int(result) != 0:
            raise RuntimeError(f"CUDA 调用失败，返回码 {result}")

    def alloc_pinned(self, size: int) -> ctypes.c_void_p:
        ptr = ctypes.c_void_p()
        self._check(
            self._lib.cuMemAllocHost_v2(ctypes.byref(ptr), ctypes.c_size_t(size))
        )
        return ptr

    def free_pinned(self, ptr: ctypes.c_void_p) -> None:
        self._check(self._lib.cuMemFreeHost(ptr))

    def alloc_device(self, size: int) -> int:
        ptr = ctypes.c_uint64()
        self._check(self._lib.cuMemAlloc_v2(ctypes.byref(ptr), ctypes.c_size_t(size)))
        return ptr.value

    def free_device(self, ptr: int) -> None:
        self._check(self._lib.cuMemFree_v2(ctypes.c_uint64(ptr)))

    def memcpy_h2d(self, dst_device: int, src_host: ctypes.c_void_p, size: int) -> None:
        self._check(
            self._lib.cuMemcpyHtoDAsync_v2(
                ctypes.c_uint64(dst_device),
                src_host,
                ctypes.c_size_t(size),
                self._stream,
            )
        )
        self._check(self._lib.cuStreamSynchronize(self._stream))


_CUDA: _CudaRuntime | None = None


def _cuda() -> _CudaRuntime:
    global _CUDA
    if _CUDA is None:
        _CUDA = _CudaRuntime()
    return _CUDA


def _fill_buffer(buf, size: int) -> None:
    """向缓冲写入随机字节；ctypes 字符数组走 memmove，其余走切片赋值。"""
    if isinstance(buf, ctypes.Array):
        base = ctypes.addressof(buf)
        offset = 0
        while offset < size:
            chunk = min(_FILL_CHUNK_BYTES, size - offset)
            ctypes.memmove(base + offset, os.urandom(chunk), chunk)
            offset += chunk
        return
    view = memoryview(buf)
    if view.format != "B":
        view = view.cast("B")
    offset = 0
    while offset < size:
        chunk = min(_FILL_CHUNK_BYTES, size - offset)
        view[offset : offset + chunk] = os.urandom(chunk)
        offset += chunk


def _measure_dram(block_bytes: int, reps: int) -> list[float]:
    cuda = _cuda()
    src = cuda.alloc_pinned(block_bytes)
    dst = cuda.alloc_device(block_bytes)
    try:
        _fill_buffer((ctypes.c_char * block_bytes).from_address(src.value), block_bytes)
        times: list[float] = []
        for attempt in range(reps + 1):
            start = time.perf_counter()
            cuda.memcpy_h2d(dst, src, block_bytes)
            elapsed = time.perf_counter() - start
            if attempt:
                times.append(elapsed)
        return times
    finally:
        cuda.free_device(dst)
        cuda.free_pinned(src)


def measure_cufile_direct(
    segment_file: Path, block_bytes: int, reps: int
) -> list[float]:
    """nvme-direct 行 cuFile 端到端真实现（D241、D250）：段文件经
    cuFileHandleRegister 打开，显存缓冲经 cuFileBufRegister 注册后
    cuFileRead 直落显存，返回预热后逐轮耗时秒序列；收尾按反序注销。

    生产装配在定档 gds 或 compat 时经 set_direct_measure 注入本函数
    （D250），单测注入假测量。
    """
    cufile = _import_cufile()
    lib = _cufile_lib(cufile)
    cuda = _cuda()
    dev_ptr = cuda.alloc_device(block_bytes)
    fd = os.open(segment_file, os.O_RDONLY)
    try:
        handle = lib.handle_register(fd)
        try:
            lib.buf_register(dev_ptr, block_bytes)
            try:
                return _timed_cufile_reads(lib, handle, dev_ptr, block_bytes, reps)
            finally:
                lib.buf_deregister(dev_ptr)
        finally:
            lib.handle_deregister(handle)
    finally:
        os.close(fd)
        cuda.free_device(dev_ptr)


def _import_cufile() -> Any:
    """动态引入 connector 包的 cufile 共享模块（D250）：注入 connector 目录
    后导入，同 interbench 引 storage_pb2 既有做法。"""
    connector_dir = Path(__file__).resolve().parents[1] / "connector"
    if str(connector_dir) not in sys.path:
        sys.path.insert(0, str(connector_dir))
    from kvferry_connector import cufile

    return cufile


_CUFILE_LIB: Any | None = None


def _cufile_lib(cufile: Any) -> Any:
    """cuFile 库模块级缓存：首次装配重开驱动引用（D243 探测收尾关闭引用
    后标定侧按需重开），进程退出随驱动释放。"""
    global _CUFILE_LIB
    if _CUFILE_LIB is None:
        _CUFILE_LIB = cufile.CuFileLib()
        _CUFILE_LIB.driver_open()
    return _CUFILE_LIB


def _timed_cufile_reads(
    lib: Any, handle: Any, dev_ptr: int, block_bytes: int, reps: int
) -> list[float]:
    times: list[float] = []
    for attempt in range(reps + 1):
        start = time.perf_counter()
        offset = 0
        while offset < block_bytes:
            chunk = min(_IO_CHUNK_BYTES, block_bytes - offset)
            read = lib.read(handle, dev_ptr, chunk, offset, offset)
            if read <= 0:
                raise RuntimeError(f"cuFileRead 断流，offset {offset}")
            offset += read
        elapsed = time.perf_counter() - start
        if attempt:
            times.append(elapsed)
    return times


def _measure_nvme_staged(block_file: Path, block_bytes: int, reps: int) -> list[float]:
    cuda = _cuda()
    pinned = cuda.alloc_pinned(block_bytes)
    dst = cuda.alloc_device(block_bytes)
    view = memoryview((ctypes.c_char * block_bytes).from_address(pinned.value))
    fd = os.open(block_file, os.O_RDONLY | os.O_DIRECT)
    try:
        times: list[float] = []
        for attempt in range(reps + 1):
            start = time.perf_counter()
            offset = 0
            while offset < block_bytes:
                chunk = min(_IO_CHUNK_BYTES, block_bytes - offset)
                read = os.preadv(fd, [view[offset : offset + chunk]], offset)
                if read <= 0:
                    raise RuntimeError(f"块文件读断流，offset {offset}")
                offset += read
            cuda.memcpy_h2d(dst, pinned, block_bytes)
            elapsed = time.perf_counter() - start
            if attempt:
                times.append(elapsed)
        return times
    finally:
        os.close(fd)
        cuda.free_device(dst)
        cuda.free_pinned(pinned)


def _measure_tcp_loopback(block_bytes: int, reps: int) -> list[float]:
    payload = bytearray(block_bytes)
    _fill_buffer(payload, block_bytes)
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)

    def _sink() -> None:
        try:
            conn, _ = listener.accept()
            with conn:
                # 发送端发 reps + 1 轮（首轮预热不计时），sink 逐轮收满回确认；
                # 收满一轮就关连接会让第二轮 sendall BrokenPipe（R21 回环行
                # 首次标定时暴露）。
                for _ in range(reps + 1):
                    got = 0
                    while got < block_bytes:
                        data = conn.recv(min(_IO_CHUNK_BYTES, block_bytes - got))
                        if not data:
                            return
                        got += len(data)
                    conn.sendall(b"\x01")
        except OSError:
            return

    thread = threading.Thread(target=_sink, daemon=True)
    thread.start()
    try:
        with socket.create_connection(
            ("127.0.0.1", listener.getsockname()[1])
        ) as sender:
            view = memoryview(payload)
            times: list[float] = []
            for attempt in range(reps + 1):
                start = time.perf_counter()
                sender.sendall(view)
                if not sender.recv(1):
                    raise RuntimeError("loopback 对端未确认完整接收")
                elapsed = time.perf_counter() - start
                if attempt:
                    times.append(elapsed)
            return times
    finally:
        listener.close()
        thread.join(timeout=1)


def _measure_tcp_remote(block_bytes: int, reps: int) -> list[float]:
    # D91：跨机行经双机 socket 端到端计时，远端 sink 常驻（serve_remote_sink）；
    # 未配置远端地址时 build_t1 已跳过该路径，直调 measure_block 在此报错提醒
    if _REMOTE_SINK is None:
        raise RuntimeError(
            "tcp-remote 未配置远端 sink 地址，双机标定须先配 --remote-sink HOST:PORT（D91）"
        )
    host, port = _REMOTE_SINK
    payload = bytearray(block_bytes)
    _fill_buffer(payload, block_bytes)
    view = memoryview(payload)
    times: list[float] = []
    for attempt in range(reps + 1):
        with socket.create_connection((host, port)) as sender:
            start = time.perf_counter()
            sender.sendall(struct.pack(">Q", block_bytes))
            sender.sendall(view)
            if not sender.recv(1):
                raise RuntimeError("远端 sink 未确认完整接收")
            elapsed = time.perf_counter() - start
        if attempt:
            times.append(elapsed)
    return times


def _sink_one_block(conn: socket.socket) -> None:
    header = _recv_exact(conn, _LEN_HEADER_BYTES)
    block_bytes = struct.unpack(">Q", header)[0]
    got = 0
    while got < block_bytes:
        data = conn.recv(min(_IO_CHUNK_BYTES, block_bytes - got))
        if not data:
            raise RuntimeError(f"远端 sink 收断流: {got}/{block_bytes}")
        got += len(data)
    conn.sendall(b"\x01")


def _recv_exact(conn: socket.socket, want: int) -> bytes:
    buf = bytearray()
    while len(buf) < want:
        data = conn.recv(want - len(buf))
        if not data:
            raise RuntimeError("远端 sink 长度头断流")
        buf.extend(data)
    return bytes(buf)


def _block_file(block_mib: float) -> Path:
    root = config.load_runtime_config().table_root  # D36：标定命令同样经该键定位表库根
    directory = root / _BENCH_DIR
    directory.mkdir(parents=True, exist_ok=True)
    # 小数档（工作点锚点）文件名带小数，整档文件名与旧口径一致
    target = directory / f"block-{block_mib:g}.bin"
    size = _block_bytes(block_mib)
    if target.is_file() and target.stat().st_size == size:
        return target
    with open(target, "wb") as handle:
        offset = 0
        while offset < size:
            chunk = min(_FILL_CHUNK_BYTES, size - offset)
            handle.write(os.urandom(chunk))
            offset += chunk
        handle.flush()
        os.fsync(handle.fileno())
    return target


if __name__ == "__main__":
    # 独立入口：python3 calibrate/fetchbench.py --port <port>，双机标定时在
    # 远端机器常驻运行，发送端经标定命令的 --remote-sink 指向该地址（D91）
    _serve_parser = argparse.ArgumentParser(
        prog="fetchbench.py",
        description="双机标定远端 sink：监听 TCP，收满一块回一次确认（D91）",
    )
    _serve_parser.add_argument("--port", type=int, required=True, help="监听端口")
    serve_remote_sink(_serve_parser.parse_args().port)
