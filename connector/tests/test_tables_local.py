"""包内自含表装载兜底测试（D302）。

经 calibrate.tables 的写出接口构造合法表版本目录（D29 写出口径），覆盖
unknown 取字典序最新版本目录、声明版本装载、manifest sha 不符拒绝、T1 行缺
失、T3 批格缺失退空（D92）与兜底链路的 GiB/s 到字节/毫秒换算（D27 口径）。
"""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from kvferry_connector.baseline import (
    VERSION_UNKNOWN,
    _tables_module,
    load_fetch_capacity_bytes_per_ms,
    load_static_baseline,
)
from kvferry_connector.tables_local import load_t1_fit, load_t3_baseline


def _write_table_root(
    tmp_path: Path,
    bandwidth_gib_s_p25: float = 2.72,
    baseline_s: float = 0.010,
    decode_batch: int = 1,
) -> str:
    """经 calibrate.tables 写出含 tcp-loopback 行与 0 行基线格的版本目录（D29）。

    最小档直测按带宽拟合折算，装载自洽校验（D27）随写出口径一并满足。
    """
    tables = _tables_module()
    provenance = tables.config.Provenance(
        gpu_name="test",
        nic="test",
        pcie_topology="test",
        driver_version="test",
        engine_version="test",
        model="test",
        kv_precision="fp8",
        block_tokens=16,
    )
    min_block_s = 1024**2 / (bandwidth_gib_s_p25 * 1024**3)
    cost = tables.CostTables(
        version="placeholder",
        provenance=provenance,
        calibrated_at="2026-01-01T00:00:00Z",
        t1={
            "tcp-loopback": tables.PathFit(
                bandwidth_gib_s_median=bandwidth_gib_s_p25 * 1.5,
                bandwidth_gib_s_p25=bandwidth_gib_s_p25,
                fixed_cost_s_median=2e-4,
                fixed_cost_s_p25=2e-4,
                min_block_mib=1.0,
                min_block_s_median=min_block_s,
                min_block_s_p25=min_block_s,
            )
        },
        t2={},
        t3_forward={},
        t3_reverse={0: {decode_batch: baseline_s}},
        t4={},
        tuned={},
    )
    version_dir = tables.write_version(tmp_path, cost)
    return version_dir.name


def test_unknown_takes_latest_version(tmp_path, monkeypatch):
    dirname1 = _write_table_root(tmp_path, bandwidth_gib_s_p25=2.72, baseline_s=0.010)
    # 第二个版本目录时间戳推进 5 秒，字典序必然更新（D29 只增不改）。
    tables = _tables_module()
    monkeypatch.setattr(
        tables, "_now_utc", lambda: datetime.now(UTC) + timedelta(seconds=5)
    )
    dirname2 = _write_table_root(tmp_path, bandwidth_gib_s_p25=1.5, baseline_s=0.020)
    assert dirname1 != dirname2
    bw, _, _, _, ok = load_t1_fit(tmp_path, VERSION_UNKNOWN, "tcp-loopback")
    assert ok
    assert bw == 1.5
    assert load_t3_baseline(tmp_path, VERSION_UNKNOWN, 1) == 0.020


def test_declared_version_loads_matching_dir(tmp_path):
    dirname = _write_table_root(
        tmp_path, bandwidth_gib_s_p25=2.72, baseline_s=0.010
    )
    bw, fixed, min_s, min_mib, ok = load_t1_fit(tmp_path, dirname, "tcp-loopback")
    assert ok
    assert bw == 2.72
    assert fixed == 2e-4
    assert min_mib == 1.0
    assert min_s > 0
    assert load_t3_baseline(tmp_path, dirname, 1) == 0.010


def test_declared_version_missing_dir_rejected(tmp_path):
    _write_table_root(tmp_path)
    bw, _, _, _, ok = load_t1_fit(tmp_path, "20991231T235959Z", "tcp-loopback")
    assert not ok
    assert bw == 0.0


def test_manifest_sha_mismatch_rejected(tmp_path, caplog):
    dirname = _write_table_root(tmp_path, baseline_s=0.010)
    table_file = tmp_path / dirname / "t3_interference.json"
    payload = json.loads(table_file.read_text(encoding="utf-8"))
    payload["t3_reverse"]["0"]["1"] = 0.999
    table_file.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    with caplog.at_level("WARNING"):
        assert load_t3_baseline(tmp_path, dirname, 1) is None
    assert any("table_missing" in m for m in caplog.messages)


def test_t1_row_missing_returns_not_ok(tmp_path, caplog):
    _write_table_root(tmp_path)
    with caplog.at_level("WARNING"):
        bw, _, _, _, ok = load_t1_fit(tmp_path, VERSION_UNKNOWN, "tcp-remote")
    assert not ok
    assert bw == 0.0
    assert any("row_missing" in m for m in caplog.messages)


def test_t3_missing_cell_returns_none(tmp_path):
    _write_table_root(tmp_path, decode_batch=1)
    assert load_t3_baseline(tmp_path, VERSION_UNKNOWN, 9) is None


def test_fallback_conversion_gib_s_to_bytes_per_ms(tmp_path, monkeypatch):
    # 完整实现不可定位（容器内 pip 安装场景）时兜底装载接管（D302）：换算保持
    # 既有口径 int(带宽 GiB/s × 1024³ ÷ 1000) 字节/毫秒。
    def raise_unavailable():
        raise RuntimeError("calibrate 表库代码不可定位")

    _write_table_root(tmp_path, bandwidth_gib_s_p25=2.72)
    monkeypatch.setattr(
        "kvferry_connector.baseline._tables_module", raise_unavailable
    )
    got = load_fetch_capacity_bytes_per_ms(
        table_root=str(tmp_path), version=VERSION_UNKNOWN
    )
    assert got == int(2.72 * 1024**3 / 1000)


def test_fallback_static_baseline(tmp_path, monkeypatch):
    # 兜底链路读 T3 反向基线（D94）：完整实现失败时经包内装载读同一读数。
    def raise_unavailable():
        raise RuntimeError("calibrate 表库代码不可定位")

    _write_table_root(tmp_path, baseline_s=0.010)
    monkeypatch.setattr(
        "kvferry_connector.baseline._tables_module", raise_unavailable
    )
    assert (
        load_static_baseline(
            decode_batch=1, table_root=str(tmp_path), version=VERSION_UNKNOWN
        )
        == 0.010
    )