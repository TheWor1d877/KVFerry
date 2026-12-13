"""线性拟合与三重检查的覆盖：斜率倒数与截距、双分位拟合、最小档剔除、三重检查、加密挡位（D31、D27）。"""

from __future__ import annotations

import socket
import struct
import threading
import time
from pathlib import Path

import fetchbench
import pytest
import tables


def _linear(block_mib: int, ic: float = 0.01) -> float:
    return block_mib / 1024 + ic


@pytest.fixture(autouse=True)
def _zero_recv_overhead():
    """单测统一注入零接收侧开销：真实实现按本机 CRC 与拷贝速度浮动，不能进
    手算断言的算术（真实实现与接线另有专例，D31）。"""
    fetchbench.set_recv_overhead_measure(lambda block_bytes: 0.0)
    yield
    fetchbench.set_recv_overhead_measure(None)


@pytest.fixture(autouse=True)
def _clear_block_anchor():
    """单测默认不声明工作点锚点，档位表保持五档原样。"""
    fetchbench.set_block_bytes(None)
    yield
    fetchbench.set_block_bytes(None)


def _seq(center: float, spread: float) -> tuple[float, ...]:
    return (
        center - spread,
        center - spread / 2,
        center,
        center + spread / 2,
        center + spread,
    )


def _sample(
    path: str, block_mib: int, seq: tuple[float, ...]
) -> fetchbench.BlockSample:
    return fetchbench.BlockSample(path=path, block_mib=block_mib, elapsed_s=seq)


def _linear_samples(
    path: str, ic: float = 0.01, overrides: dict[int, float] | None = None
) -> list:
    overrides = overrides or {}
    ladder = fetchbench.PATH_BLOCK_LADDERS[path]
    samples = []
    for block in ladder:
        center = overrides.get(block, _linear(block, ic))
        # 每档带微小极差，浮点拟合残差（1e-16 级）不误触残差违规
        samples.append(_sample(path, block, _seq(center, center * 1e-6)))
    return samples


def _make_fake(table: dict[tuple[str, int], tuple[float, ...]] | None = None):
    table = table or {}
    calls: list[tuple[str, int]] = []

    def fake(path: str, block_mib: int, reps: int = fetchbench.MEASURE_REPS):
        calls.append((path, block_mib))
        seq = table.get((path, block_mib))
        if seq is None:
            center = _linear(block_mib)
            seq = _seq(center, center * 0.004)
        return fetchbench.BlockSample(
            path=path, block_mib=block_mib, elapsed_s=seq[:reps]
        )

    return fake, calls


def test_fit_bandwidth_slope_inverse_and_intercept():
    # 全同值序列使 median 与 p25 为同一套精确共线点，直接验证斜率倒数与截距
    samples = []
    for block in fetchbench.PATH_BLOCK_LADDERS["dram"]:
        center = _linear(block)
        samples.append(_sample("dram", block, (center,) * 5))
    fit = fetchbench.fit_bandwidth(samples)
    assert fit.bandwidth_gib_s_median == pytest.approx(1.0, rel=1e-9)
    assert fit.fixed_cost_s_median == pytest.approx(0.01, abs=1e-9)
    assert fit.bandwidth_gib_s_p25 == pytest.approx(1.0, rel=1e-9)
    assert fit.fixed_cost_s_p25 == pytest.approx(0.01, abs=1e-9)


def test_fit_bandwidth_dual_quantile_fits():
    med_ic, p25_ic = 0.01, 0.005
    ladder = fetchbench.PATH_BLOCK_LADDERS["dram"]
    samples = []
    for block in ladder:
        fast = _linear(block, p25_ic)
        slow = _linear(block, med_ic)
        samples.append(_sample("dram", block, (fast, fast, slow, slow, slow)))
    fit = fetchbench.fit_bandwidth(samples)
    assert fit.bandwidth_gib_s_median == pytest.approx(1.0, rel=1e-9)
    assert fit.fixed_cost_s_median == pytest.approx(med_ic, abs=1e-9)
    assert fit.bandwidth_gib_s_p25 == pytest.approx(1.0, rel=1e-9)
    assert fit.fixed_cost_s_p25 == pytest.approx(p25_ic, abs=1e-9)


def test_fit_bandwidth_excludes_min_block():
    ladder = fetchbench.PATH_BLOCK_LADDERS["dram"]
    samples = []
    for block in ladder:
        center = 100.0 if block == fetchbench.MIN_FIT_BLOCK_MIB else _linear(block)
        samples.append(_sample("dram", block, (center,) * 5))
    fit = fetchbench.fit_bandwidth(samples)
    assert fit.bandwidth_gib_s_median == pytest.approx(1.0, rel=1e-9)
    assert fit.fixed_cost_s_median == pytest.approx(0.01, abs=1e-9)
    assert fit.residuals_s[fetchbench.MIN_FIT_BLOCK_MIB] == pytest.approx(
        100.0 - _linear(8), abs=1e-9
    )


def test_check_fit_bandwidth_gap_violation():
    # dram 档位裁到 (8, 256, 512) 后无 64 档，改用仍含 64 中间档的 nvme-direct
    samples = _linear_samples("nvme-direct", overrides={64: 0.12})
    fit = fetchbench.fit_bandwidth(samples)
    violations = fetchbench.check_fit(samples, fit, None)
    # 最小档是直测参考不进拟合，也不进相邻档线性检查（D31）：异常档 64 的
    # 相邻对 64-256 必须仍被查出。
    assert any("相邻档 64-256" in item for item in violations)
    assert not any("相邻档 8-" in item for item in violations)


def test_check_fit_residual_violation():
    # 残差容许值取 max(批内极差, 档耗时中位数 10%)（D31）：异常放中间档
    # 256（+0.5s，约 100%）——高杠杆端点会被拟合直线追随、自身残差小，
    # 中间档残差才能越过容许带。档位裁剪后 nvme-direct 含 64/256/512 三档拟合。
    samples = _linear_samples("nvme-direct", overrides={256: _linear(256) + 0.5})
    fit = fetchbench.fit_bandwidth(samples)
    violations = fetchbench.check_fit(samples, fit, None)
    assert any("256" in item and "残差" in item for item in violations)


def test_check_fit_nominal_bandwidth_violation():
    samples = _linear_samples("dram")
    fit = fetchbench.fit_bandwidth(samples)
    violations = fetchbench.check_fit(samples, fit, 10.0)
    assert len(violations) == 1
    assert "低于标称" in violations[0]


def test_check_fit_nominal_none_judges_intercept_only():
    samples = _linear_samples("dram")
    fit = fetchbench.fit_bandwidth(samples)
    assert fetchbench.check_fit(samples, fit, None) == []


def test_check_fit_intercept_violation():
    samples = _linear_samples("dram", ic=0.2)
    fit = fetchbench.fit_bandwidth(samples)
    violations = fetchbench.check_fit(samples, fit, None)
    assert len(violations) == 1
    assert "截距" in violations[0]


_MIN_NOISE_TABLE = {
    ("nvme-staged", 8): (0.019008, 0.021008, 0.023008, 0.025008, 0.027008),
    ("nvme-staged", 64): (0.0705, 0.0715, 0.0725, 0.0735, 0.0745),
    ("nvme-staged", 256): (0.258, 0.259, 0.26, 0.261, 0.262),
    ("nvme-staged", 32): (0.0422, 0.0432, 0.0442, 0.0452, 0.0462),
}


def test_build_t1_min_block_noise_no_refine(monkeypatch):
    # 最小档是直测参考不进拟合也不进线性检查（D31）：最小档噪声不触发加密，
    # 直接用非最小档拟合落表。
    fake, calls = _make_fake(_MIN_NOISE_TABLE)
    monkeypatch.setattr(fetchbench, "measure_block", fake)
    t1 = fetchbench.build_t1(None)
    assert [b for p, b in calls if p == "nvme-staged"] == [8, 64, 256]
    fit = t1["nvme-staged"]
    assert isinstance(fit, tables.PathFit)
    assert fit.min_block_mib == 8
    assert fit.min_block_s_median == pytest.approx(0.023008, abs=1e-9)
    assert fit.bandwidth_gib_s_median == pytest.approx(1.0, rel=0.02)


def test_build_t1_refine_rounds_exhausted(monkeypatch):
    # 非最小档单点异常：相邻档与残差持续违规，加密两轮仍不过即 raise（D31）。
    # dram 档位 (8, 256, 512) 下异常档 256 的几何中点 512 已存在，加密不插新档
    fake, calls = _make_fake({("dram", 256): (0.3174, 0.3187, 0.32, 0.3213, 0.3226)})
    monkeypatch.setattr(fetchbench, "measure_block", fake)
    with pytest.raises(RuntimeError, match="三重检查"):
        fetchbench.build_t1(None)
    dram_calls = [b for p, b in calls if p == "dram"]
    assert dram_calls == [8, 256, 512]


def test_build_t1_all_paths_and_min_block_direct(monkeypatch):
    fake, calls = _make_fake()
    monkeypatch.setattr(fetchbench, "measure_block", fake)
    # D250：nvme-direct 行产出以注入测量到位为前提，行值沿用假测量
    monkeypatch.setattr(fetchbench, "_DIRECT_MEASURE", _fake_direct_measure())
    t1 = fetchbench.build_t1(None)
    assert set(t1) == {"dram", "nvme-direct", "nvme-staged", "tcp-loopback"}
    fit = t1["dram"]
    assert fit.min_block_mib == 8
    assert fit.min_block_s_median == pytest.approx(_linear(8), rel=1e-9)
    assert fit.min_block_s_p25 == pytest.approx(
        _linear(8) - _linear(8) * 0.002, rel=1e-9
    )
    assert fit.bandwidth_gib_s_median == pytest.approx(1.0, rel=1e-6)
    assert fit.fixed_cost_s_median == pytest.approx(0.01, abs=1e-9)
    assert [b for p, b in calls if p == "dram"] == [8, 256, 512]


def test_remeasure_path_single_path(monkeypatch):
    fake, calls = _make_fake(_MIN_NOISE_TABLE)
    monkeypatch.setattr(fetchbench, "measure_block", fake)
    fit = fetchbench.remeasure_path("nvme-staged", None)
    assert [b for p, b in calls if p == "nvme-staged"] == [8, 64, 256]
    assert fit.min_block_s_median == pytest.approx(0.023008, abs=1e-9)
    with pytest.raises(RuntimeError, match="未知传输路径"):
        fetchbench.remeasure_path("fc-direct", None)


def test_build_t1_skips_tcp_remote_without_sink(monkeypatch, capsys):
    # D91：单机装置未配置远端地址，tcp-remote 不产出表行，其余路径正常
    fake, calls = _make_fake()
    monkeypatch.setattr(fetchbench, "measure_block", fake)
    monkeypatch.setattr(fetchbench, "_REMOTE_SINK", None)
    monkeypatch.setattr(fetchbench, "_DIRECT_MEASURE", _fake_direct_measure())
    t1 = fetchbench.build_t1(None)
    assert "tcp-remote" not in t1
    assert set(t1) == {"dram", "nvme-direct", "nvme-staged", "tcp-loopback"}
    assert all(path != "tcp-remote" for path, _ in calls)
    assert "tcp-remote" in capsys.readouterr().err


def _serve_local_sink(listener: socket.socket, blocks: int) -> threading.Thread:
    # 与 fetchbench.serve_remote_sink 同协议：先 8 字节块长度再块体，收满回确认
    def run() -> None:
        served = 0
        while served < blocks:
            conn, _ = listener.accept()
            with conn:
                header = bytearray()
                while len(header) < fetchbench._LEN_HEADER_BYTES:
                    chunk = conn.recv(fetchbench._LEN_HEADER_BYTES - len(header))
                    if not chunk:
                        return
                    header.extend(chunk)
                block_bytes = int.from_bytes(header, "big")
                got = 0
                while got < block_bytes:
                    data = conn.recv(min(1024 * 1024, block_bytes - got))
                    if not data:
                        return
                    got += len(data)
                conn.sendall(b"\x01")
            served += 1

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


def test_measure_tcp_remote_end_to_end(monkeypatch):
    # D91：配置远端地址后 tcp-remote 走端到端计时，sink 用本地线程模拟远端端点
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    sink_thread = _serve_local_sink(listener, blocks=2)  # 预热一次 + 实测一次
    monkeypatch.setattr(
        fetchbench, "_REMOTE_SINK", ("127.0.0.1", listener.getsockname()[1])
    )
    try:
        sample = fetchbench.measure_block("tcp-remote", 8, reps=1)
    finally:
        listener.close()
        sink_thread.join(timeout=5)
    assert sample.path == "tcp-remote"
    assert sample.block_mib == 8
    assert len(sample.elapsed_s) == 1
    assert sample.elapsed_s[0] > 0


def test_serve_remote_sink_survives_broken_connection():
    # 常驻语义：单连接半包断流只丢弃该连接，服务不退出，后续连接仍完成一块回确认
    probe_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    probe_sock.bind(("127.0.0.1", 0))
    port = probe_sock.getsockname()[1]
    probe_sock.close()
    thread = threading.Thread(
        target=fetchbench.serve_remote_sink, args=(port,), daemon=True
    )
    thread.start()
    bad = None
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        try:
            bad = socket.create_connection(("127.0.0.1", port), timeout=1)
            break
        except OSError:
            time.sleep(0.02)
    assert bad is not None, "远端 sink 服务未就绪"
    with bad:
        # 半包断流：长度头声明 64 MiB 只发一小块即关闭连接
        bad.sendall(struct.pack(">Q", 64 * 1024 * 1024))
        bad.sendall(b"\0" * 4096)
    body = bytes(range(256)) * 4096  # 1 MiB
    with socket.create_connection(("127.0.0.1", port), timeout=5) as good:
        good.sendall(struct.pack(">Q", len(body)))
        good.sendall(body)
        assert good.recv(1) == b"\x01"
    assert thread.is_alive()


def test_rdma_row_keys_and_ladders():
    # D180：rdma-hbm 与 rdma-pinned 两条跨机行键，字节档与跨机读口径一致五档
    assert fetchbench.RDMA_PATHS == ("rdma-hbm", "rdma-pinned")
    for path in fetchbench.RDMA_PATHS:
        assert fetchbench.PATH_BLOCK_LADDERS[path] == (8, 64, 256, 1024, 4096)


def test_rdma_measure_injected_and_fit(monkeypatch):
    # D180：RDMA 取块测量抽象为可注入函数，注入后按同一拟合链路产出 PathFit
    calls: list[tuple[str, int, int]] = []

    def fake(path: str, block_mib: int, reps: int) -> list[float]:
        calls.append((path, block_mib, reps))
        center = _linear(block_mib)
        return [center] * reps

    monkeypatch.setattr(fetchbench, "_RDMA_MEASURE", fake)
    sample = fetchbench.measure_block("rdma-hbm", 8, reps=3)
    assert sample.path == "rdma-hbm"
    assert sample.elapsed_s == (_linear(8),) * 3
    assert calls[0] == ("rdma-hbm", 8, 3)
    fit = fetchbench.remeasure_path("rdma-pinned", None)
    assert fit.bandwidth_gib_s_median == pytest.approx(1.0, rel=1e-9)
    assert fit.fixed_cost_s_median == pytest.approx(0.01, abs=1e-9)
    assert [path for path, _, _ in calls[1:]] == ["rdma-pinned"] * 5


def test_build_t1_rdma_rows_and_mr_record(monkeypatch):
    # D181：RDMA 同一轮标定单独记一次 MR 注册耗时，两条行键照常产出拟合
    fake, calls = _make_fake()
    monkeypatch.setattr(fetchbench, "measure_block", fake)
    monkeypatch.setattr(fetchbench, "_DIRECT_MEASURE", _fake_direct_measure())
    monkeypatch.setattr(fetchbench, "_RDMA_SINK", "10.0.0.1:4791")
    # D180：探针装配判据要求 _RDMA_MEASURE 非空；本测试以假 measure_block
    # 覆盖全路径，注入的探针测量不被触达
    monkeypatch.setattr(
        fetchbench,
        "_RDMA_MEASURE",
        lambda path, block_mib, reps: [_linear(block_mib)] * reps,
    )
    mr_calls: list[int] = []

    def fake_mr(register_bytes: int) -> float:
        mr_calls.append(register_bytes)
        return 0.004

    monkeypatch.setattr(fetchbench, "_MR_MEASURE", fake_mr)
    t1, mr = fetchbench.build_t1_with_mr(None)
    assert set(t1) == {
        "dram",
        "nvme-direct",
        "nvme-staged",
        "tcp-loopback",
        "rdma-hbm",
        "rdma-pinned",
    }
    for path in fetchbench.RDMA_PATHS:
        assert [b for p, b in calls if p == path] == [8, 64, 256, 1024, 4096]
        assert t1[path].bandwidth_gib_s_median == pytest.approx(1.0, rel=1e-6)
    assert mr == tables.MrRegistration(
        elapsed_s_median=0.004, bytes=fetchbench.MR_REGISTER_BYTES
    )
    assert mr_calls == [fetchbench.MR_REGISTER_BYTES] * fetchbench.MEASURE_REPS


def test_mr_registration_not_in_path_fit(monkeypatch):
    # D181/R115：MR 注册耗时再大也不进 PathFit 拟合与固定开销
    fake, _ = _make_fake()
    monkeypatch.setattr(fetchbench, "measure_block", fake)
    monkeypatch.setattr(fetchbench, "_RDMA_SINK", "10.0.0.1:4791")
    monkeypatch.setattr(
        fetchbench,
        "_RDMA_MEASURE",
        lambda path, block_mib, reps: [_linear(block_mib)] * reps,
    )
    monkeypatch.setattr(fetchbench, "_MR_MEASURE", lambda _bytes: 10.0)
    t1, mr = fetchbench.build_t1_with_mr(None)
    assert mr is not None
    assert mr.elapsed_s_median == pytest.approx(10.0)
    for path in fetchbench.RDMA_PATHS:
        assert t1[path].fixed_cost_s_median == pytest.approx(0.01, abs=1e-9)
        assert t1[path].bandwidth_gib_s_median == pytest.approx(1.0, rel=1e-6)


def test_build_t1_skips_rdma_without_sink(monkeypatch, capsys):
    # D180：单机或无 IB 时两条 RDMA 行跳过不产出
    fake, calls = _make_fake()
    monkeypatch.setattr(fetchbench, "measure_block", fake)
    monkeypatch.setattr(fetchbench, "_RDMA_SINK", None)
    t1 = fetchbench.build_t1(None)
    assert "rdma-hbm" not in t1
    assert "rdma-pinned" not in t1
    assert all(path not in fetchbench.RDMA_PATHS for path, _ in calls)
    err = capsys.readouterr().err
    assert "跳过 rdma-hbm" in err
    assert "跳过 rdma-pinned" in err


def _fake_rdma_measure(calls: list[tuple[str, int]] | None = None):
    def measure(path: str, block_mib: int, reps: int) -> list[float]:
        if calls is not None:
            calls.append((path, block_mib))
        center = _linear(block_mib)
        return [center] * reps

    return measure


def _patch_probe_measure(monkeypatch, fake, rdma_measure) -> None:
    # 非 RDMA 路径走假测量，RDMA 路径落回真 measure_block 经注入的探针测量（D180）
    real_measure = fetchbench.measure_block

    def measure(path, block_mib, reps=fetchbench.MEASURE_REPS):
        if path in fetchbench.RDMA_PATHS:
            return real_measure(path, block_mib, reps)
        return fake(path, block_mib, reps)

    monkeypatch.setattr(fetchbench, "measure_block", measure)
    monkeypatch.setattr(fetchbench, "_RDMA_MEASURE", rdma_measure)


def _fake_direct_measure(calls: list[tuple[Path, int, int]] | None = None):
    # D250 注入签名：(segment_file, block_bytes, reps) -> list[float]
    def measure(segment_file: Path, block_bytes: int, reps: int) -> list[float]:
        if calls is not None:
            calls.append((segment_file, block_bytes, reps))
        center = _linear(block_bytes // fetchbench._MIB_BYTES)
        return [center] * reps

    return measure


def _patch_direct_row(monkeypatch, fake, direct_measure) -> None:
    # nvme-direct 走真 measure_block 经注入测量分发，其余路径走假测量（D250）
    real_measure = fetchbench.measure_block

    def measure(path, block_mib, reps=fetchbench.MEASURE_REPS):
        if path == "nvme-direct":
            return real_measure(path, block_mib, reps)
        return fake(path, block_mib, reps)

    monkeypatch.setattr(fetchbench, "measure_block", measure)
    monkeypatch.setattr(fetchbench, "_DIRECT_MEASURE", direct_measure)


def test_soft_roce_caliber_row_in_t1(monkeypatch):
    # D180/D236：soft-roce 口径实测照常进 T1，两行 caliber 标 soft-roce，其余行不带口径
    fake, calls = _make_fake()
    rdma_calls: list[tuple[str, int]] = []
    _patch_probe_measure(monkeypatch, fake, _fake_rdma_measure(rdma_calls))
    monkeypatch.setattr(fetchbench, "_DIRECT_MEASURE", _fake_direct_measure())
    monkeypatch.setattr(fetchbench, "_RDMA_SINK", "127.0.0.1:4791")
    monkeypatch.setattr(fetchbench, "_RDMA_CALIBER", "soft-roce")
    monkeypatch.setattr(fetchbench, "_MR_MEASURE", lambda _bytes: 0.004)
    t1, mr = fetchbench.build_t1_with_mr(None)
    assert set(t1) == {
        "dram",
        "nvme-direct",
        "nvme-staged",
        "tcp-loopback",
        "rdma-hbm",
        "rdma-pinned",
    }
    for path in fetchbench.RDMA_PATHS:
        assert [b for p, b in rdma_calls if p == path] == [8, 64, 256, 1024, 4096]
        assert t1[path].caliber == "soft-roce"
        assert t1[path].bandwidth_gib_s_median == pytest.approx(1.0, rel=1e-6)
    assert t1["dram"].caliber is None
    assert mr is not None


def test_rdma_caliber_injection_into_rows(monkeypatch):
    # D236/D237：探针注入后 measure_block 走探针测量，行口径随注入值标注
    rdma_calls: list[tuple[str, int]] = []
    monkeypatch.setattr(fetchbench, "_RDMA_SINK", "127.0.0.1:4791")
    monkeypatch.setattr(fetchbench, "_RDMA_MEASURE", _fake_rdma_measure(rdma_calls))
    monkeypatch.setattr(fetchbench, "_RDMA_CALIBER", "hardware")
    sample = fetchbench.measure_block("rdma-pinned", 8, reps=3)
    assert sample.path == "rdma-pinned"
    assert sample.elapsed_s == (_linear(8),) * 3
    assert rdma_calls == [("rdma-pinned", 8)]
    fit = fetchbench.remeasure_path("rdma-hbm", None)
    assert fit.caliber == "hardware"


def test_rdma_hbm_skipped_without_peermem(monkeypatch, capsys):
    # D240：无 peermem 支持跳过 rdma-hbm 记原因，不产占位数据；rdma-pinned 照常产出
    from rdma_probe import PeerMemUnavailableError

    def measure(path, block_mib, reps):
        if path == "rdma-hbm":
            raise PeerMemUnavailableError("显存 MR 注册失败，无 peermem 支持（D240）")
        center = _linear(block_mib)
        return [center] * reps

    fake, _ = _make_fake()
    _patch_probe_measure(monkeypatch, fake, measure)
    monkeypatch.setattr(fetchbench, "_RDMA_SINK", "127.0.0.1:4791")
    monkeypatch.setattr(fetchbench, "_MR_MEASURE", lambda _bytes: 0.004)
    t1, mr = fetchbench.build_t1_with_mr(None)
    assert "rdma-hbm" not in t1
    assert "rdma-pinned" in t1
    assert t1["rdma-pinned"].bandwidth_gib_s_median == pytest.approx(1.0, rel=1e-6)
    assert mr is not None
    err = capsys.readouterr().err
    assert "跳过 rdma-hbm" in err
    assert "无 peermem 支持" in err


def test_rdma_skipped_without_probe(monkeypatch, capsys):
    # D180/D237：sink 已配置但探针未装配（设备缺失）时行按缺装置跳过
    fake, calls = _make_fake()
    monkeypatch.setattr(fetchbench, "measure_block", fake)
    monkeypatch.setattr(fetchbench, "_RDMA_SINK", "127.0.0.1:4791")
    monkeypatch.setattr(fetchbench, "_RDMA_MEASURE", None)
    t1 = fetchbench.build_t1(None)
    assert "rdma-hbm" not in t1
    assert "rdma-pinned" not in t1
    assert all(path not in fetchbench.RDMA_PATHS for path, _ in calls)
    err = capsys.readouterr().err
    assert "跳过 rdma-hbm" in err
    assert "跳过 rdma-pinned" in err
    assert "探针未装配" in err


def test_measure_rdma_without_probe_raises(monkeypatch):
    # D180/D237：探针未装配时直调 RDMA 测量报错提醒
    monkeypatch.setattr(fetchbench, "_RDMA_MEASURE", None)
    with pytest.raises(RuntimeError, match="RDMA 探针未装配"):
        fetchbench.measure_block("rdma-pinned", 8)
    monkeypatch.setattr(fetchbench, "_MR_MEASURE", None)
    with pytest.raises(RuntimeError, match="MR 注册探针未装配"):
        fetchbench._measure_mr_registration()


def test_direct_measure_injected_ladder_fit(tmp_path, monkeypatch):
    # D241/D250：注入假测量后 nvme-direct 行按档位 (8, 64, 256, 512) 走注入
    # 测量，注入签名收段文件路径与块字节；拟合与三重检查在 _calibrate_path
    # 内执行，违规即抛错
    calls: list[tuple[Path, int, int]] = []
    monkeypatch.setattr(
        fetchbench,
        "_block_file",
        lambda block_mib: tmp_path / f"block-{block_mib}.bin",
    )
    monkeypatch.setattr(fetchbench, "_DIRECT_MEASURE", _fake_direct_measure(calls))
    sample = fetchbench.measure_block("nvme-direct", 8, reps=3)
    assert sample.path == "nvme-direct"
    assert sample.elapsed_s == (_linear(8),) * 3
    assert calls == [(tmp_path / "block-8.bin", 8 * fetchbench._MIB_BYTES, 3)]
    fit = fetchbench.remeasure_path("nvme-direct", None)
    assert [c[1] // fetchbench._MIB_BYTES for c in calls[1:]] == [
        8,
        64,
        256,
        512,
    ]
    assert fit.bandwidth_gib_s_median == pytest.approx(1.0, rel=1e-9)
    assert fit.fixed_cost_s_median == pytest.approx(0.01, abs=1e-9)


def test_direct_measure_without_injection_raises(tmp_path, monkeypatch):
    # D250：定档退 pinned 未注入时直调 nvme-direct 测量报错提醒
    monkeypatch.setattr(fetchbench, "_block_file", lambda _mib: tmp_path / "block.bin")
    monkeypatch.setattr(fetchbench, "_DIRECT_MEASURE", None)
    with pytest.raises(RuntimeError, match="nvme-direct 行测量未注入"):
        fetchbench.measure_block("nvme-direct", 8)


def test_build_t1_direct_and_staged_rows_same_round(tmp_path, monkeypatch):
    # D241：nvme-direct 档位 (8, 64, 256, 512) 与 nvme-staged 三档在同轮
    # build_t1_with_mr 产出
    direct_calls: list[tuple[Path, int, int]] = []
    fake, calls = _make_fake()
    monkeypatch.setattr(
        fetchbench,
        "_block_file",
        lambda block_mib: tmp_path / f"block-{block_mib}.bin",
    )
    _patch_direct_row(monkeypatch, fake, _fake_direct_measure(direct_calls))
    t1, mr = fetchbench.build_t1_with_mr(None)
    assert "nvme-direct" in t1
    assert "nvme-staged" in t1
    assert [c[1] // fetchbench._MIB_BYTES for c in direct_calls] == [
        8,
        64,
        256,
        512,
    ]
    assert [b for p, b in calls if p == "nvme-staged"] == [8, 64, 256]
    assert t1["nvme-direct"].bandwidth_gib_s_median == pytest.approx(1.0, rel=1e-6)
    assert mr is None


def test_build_t1_skips_nvme_direct_unavailable(monkeypatch, capsys):
    # D242/D250：定档退 pinned 未注入时 nvme-direct 行跳过不产出，原因打
    # stderr，gds_mode 记 unavailable；其余行照常产出
    fake, calls = _make_fake()
    monkeypatch.setattr(fetchbench, "measure_block", fake)
    monkeypatch.setattr(fetchbench, "_DIRECT_MEASURE", None)
    monkeypatch.setattr(fetchbench, "_GDS_MODE", "unavailable")
    t1, mr = fetchbench.build_t1_with_mr(None)
    assert "nvme-direct" not in t1
    assert "nvme-staged" in t1
    assert all(path != "nvme-direct" for path, _ in calls)
    assert mr is None
    assert fetchbench.gds_mode() == "unavailable"
    err = capsys.readouterr().err
    assert "跳过 nvme-direct" in err
    assert "定档退 pinned" in err


def test_gds_mode_injection_and_default(monkeypatch):
    # D242：定档三值随装配注入读出，未注入按定档退 pinned 的 unavailable 记
    assert fetchbench.gds_mode() == "unavailable"
    monkeypatch.setattr(fetchbench, "_GDS_MODE", "compat")
    assert fetchbench.gds_mode() == "compat"


def test_block_anchor_becomes_min_rung(monkeypatch):
    # 工作点锚点：真实块字节落在档位表首档以下时，最小档改为该字节直测，
    # 决策侧按它折算，不再用首档线性折算丢掉带宽项（D27）
    fetchbench.set_block_bytes(7 * fetchbench._MIB_BYTES)
    assert fetchbench.block_anchor_mib() == 7
    ladder = fetchbench._ladder_for("tcp-loopback")
    assert ladder[0] == 7
    assert 8 in ladder  # 首档保留，拟合分界仍是 8 MiB
    assert fetchbench._fit_floor_mib() == float(fetchbench.MIN_FIT_BLOCK_MIB)
    fake, calls = _make_fake()
    monkeypatch.setattr(fetchbench, "measure_block", fake)
    fit = fetchbench._calibrate_path("tcp-loopback", ladder, None)
    assert calls[0] == ("tcp-loopback", 7)
    assert fit.min_block_mib == 7
    assert fit.min_block_s_p25 == pytest.approx(
        _linear(7) - _linear(7) * 0.002, rel=1e-9
    )


def test_block_anchor_above_min_rung_moves_fit_floor(monkeypatch):
    # 块字节大于首档时锚点并入档位表，拟合分界抬到锚点：锚点本身直测不进拟合
    fetchbench.set_block_bytes(64 * fetchbench._MIB_BYTES)
    assert fetchbench._fit_floor_mib() == 64.0
    assert fetchbench._fit_blocks([8, 64, 256, 1024, 4096]) == [256, 1024, 4096]
    assert 64 in fetchbench._ladder_for("dram")
    fetchbench.set_block_bytes(0)
    assert fetchbench.block_anchor_mib() is None


def test_measure_block_adds_receive_side_overhead(monkeypatch):
    # 接收侧校验与池拷贝计入每轮耗时：块可用时刻在 CRC 与拷贝之后（D31）
    block_bytes = 7 * fetchbench._MIB_BYTES
    fetchbench.set_recv_overhead_measure(lambda size: size / 1e9)
    monkeypatch.setattr(
        fetchbench, "_measure_tcp_loopback", lambda size, reps: [0.001, 0.002]
    )
    sample = fetchbench.measure_block("tcp-loopback", 7)
    overhead = block_bytes / 1e9
    assert sample.elapsed_s == pytest.approx((0.001 + overhead, 0.002 + overhead))
    assert sample.block_mib == 7


def test_receive_side_overhead_real_impl_positive():
    # 真实现按块字节线性折算，正值且随字节增长（探针上限内）
    small = fetchbench.receive_side_overhead_s(64 * 1024, reps=1)
    large = fetchbench.receive_side_overhead_s(512 * 1024, reps=1)
    assert small > 0
    assert large > small
