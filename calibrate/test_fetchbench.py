"""线性拟合与三重检查的覆盖：斜率倒数与截距、双分位拟合、最小档剔除、三重检查、加密挡位（D31、D27）。"""

from __future__ import annotations

import socket
import struct
import threading
import time

import fetchbench
import pytest
import tables


def _linear(block_mib: int, ic: float = 0.01) -> float:
    return block_mib / 1024 + ic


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
    samples = _linear_samples("dram", overrides={64: 0.12})
    fit = fetchbench.fit_bandwidth(samples)
    violations = fetchbench.check_fit(samples, fit, None)
    # 最小档是直测参考不进拟合，也不进相邻档线性检查（D31）：异常档 64 的
    # 相邻对 64-256 必须仍被查出。
    assert any("相邻档 64-256" in item for item in violations)
    assert not any("相邻档 8-" in item for item in violations)


def test_check_fit_residual_violation():
    # 残差容许值取 max(批内极差, 档耗时中位数 10%)（D31）：异常放中间档
    # 1024（+0.5s，约 33%）——高杠杆端点会被拟合直线追随、自身残差小，
    # 中间档残差才能越过容许带。
    samples = _linear_samples("dram", overrides={1024: _linear(1024) + 0.5})
    fit = fetchbench.fit_bandwidth(samples)
    violations = fetchbench.check_fit(samples, fit, None)
    assert any("1024" in item and "残差" in item for item in violations)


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
    fake, calls = _make_fake(
        {("dram", 256): (0.3174, 0.3187, 0.32, 0.3213, 0.3226)}
    )
    monkeypatch.setattr(fetchbench, "measure_block", fake)
    with pytest.raises(RuntimeError, match="三重检查"):
        fetchbench.build_t1(None)
    dram_calls = [b for p, b in calls if p == "dram"]
    assert dram_calls[:5] == [8, 64, 256, 1024, 4096]
    assert 128 in dram_calls


def test_build_t1_all_paths_and_min_block_direct(monkeypatch):
    fake, calls = _make_fake()
    monkeypatch.setattr(fetchbench, "measure_block", fake)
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
    assert [b for p, b in calls if p == "dram"] == [8, 64, 256, 1024, 4096]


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
    monkeypatch.setattr(fetchbench, "_RDMA_SINK", "10.0.0.1:4791")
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


def test_software_roce_integration_not_in_t1(monkeypatch, capsys):
    # 软件 RoCE 产出只记联调记录，不写进 t1 收益行
    def fake_rdma(path: str, block_mib: int, reps: int) -> list[float]:
        center = _linear(block_mib)
        return [center] * reps

    monkeypatch.setattr(fetchbench, "_RDMA_MEASURE", fake_rdma)
    monkeypatch.setattr(fetchbench, "_RDMA_SINK", None)
    records = fetchbench.probe_roce_integration()
    assert [record.path for record in records] == ["rdma-hbm", "rdma-pinned"]
    assert records[0].block_mib == 64
    assert len(records[0].elapsed_s) == fetchbench.MEASURE_REPS
    assert "联调" in capsys.readouterr().err
    fake, _ = _make_fake()
    monkeypatch.setattr(fetchbench, "measure_block", fake)
    t1 = fetchbench.build_t1(None)
    assert "rdma-hbm" not in t1
    assert "rdma-pinned" not in t1


def test_software_roce_placeholders_raise(monkeypatch):
    # D180/D181：verbs 客户端未接入，未注入测量时占位实现报错提醒
    with pytest.raises(RuntimeError, match="软件 RoCE 占位实现"):
        fetchbench.measure_rdma_software_roce("rdma-hbm", 8)
    with pytest.raises(RuntimeError, match="软件 RoCE 占位实现"):
        fetchbench.measure_mr_registration_software_roce(1024)
    monkeypatch.setattr(fetchbench, "_RDMA_MEASURE", None)
    with pytest.raises(RuntimeError, match="软件 RoCE 占位实现"):
        fetchbench.measure_block("rdma-pinned", 8)
