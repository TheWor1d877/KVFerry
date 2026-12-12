"""表落盘与加载校验的单测（D26、D29、D30）。"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime

import config
import interbench
import pytest
import tables


def _make_provenance() -> config.Provenance:
    return config.Provenance(
        gpu_name="NVIDIA A100",
        nic="eth0",
        pcie_topology="17:00.0",
        driver_version="550.54",
        engine_version="0.9.2",
        model="qwen3-4b",
        kv_precision="fp16",
        block_tokens=16,
        acs_status="enabled",
    )


def _make_tables(version: str = "20260101T000000Z") -> tables.CostTables:
    return tables.CostTables(
        version=version,
        provenance=_make_provenance(),
        calibrated_at="2026-01-01T00:00:00Z",
        t1={
            "dram": tables.PathFit(
                bandwidth_gib_s_median=20.0,
                bandwidth_gib_s_p25=19.0,
                fixed_cost_s_median=1e-4,
                fixed_cost_s_p25=1.1e-4,
                min_block_mib=8,
                min_block_s_median=5e-4,
                min_block_s_p25=5.5e-4,
            )
        },
        t2={
            "mixed": {
                1024: tables.RecomputeCell(
                    per_token_s_median=1e-5, per_token_s_p25=1.1e-5
                ),
                4096: tables.RecomputeCell(
                    per_token_s_median=2e-5, per_token_s_p25=2.1e-5
                ),
                65536: tables.RecomputeCell(
                    per_token_s_median=3e-5, per_token_s_p25=3.1e-5
                ),
            }
        },
        t3_forward={1: {0: 1.0, 512: 0.9}},
        t3_reverse={1: {1: 0.1}},
        t4={"lookup_s": 1e-6, "rpc_s": 1e-4},
        tuned={"hysteresis": 0.8, "gate_pct": 5.0, "concurrency_cap": 4.0},
    )


_TOP_LEVEL_KEYS = {
    "version",
    "calibrated_at",
    "gpu_name",
    "nic",
    "pcie_topology",
    "acs_status",
    "driver_version",
    "engine_version",
    "model",
    "kv_precision",
    "block_tokens",
}


def test_write_version_layout(tmp_path):
    root = tmp_path / "tables"
    final = tables.write_version(root, _make_tables())
    assert re.fullmatch(r"\d{8}T\d{6}Z", final.name)
    assert sorted(p.name for p in final.iterdir()) == sorted(
        (*tables.TABLE_FILES, tables.MANIFEST_FILE)
    )
    for name in tables.TABLE_FILES:
        payload = json.loads((final / name).read_text(encoding="utf-8"))
        assert _TOP_LEVEL_KEYS <= set(payload)
        assert payload["version"] == final.name
        assert payload["calibrated_at"] == "2026-01-01T00:00:00Z"
    manifest = json.loads((final / tables.MANIFEST_FILE).read_text(encoding="utf-8"))
    assert manifest["version"] == final.name
    assert set(manifest["files"]) == set(tables.TABLE_FILES)
    t1_payload = json.loads((final / tables.T1_FILE).read_text(encoding="utf-8"))
    assert t1_payload["acs_status"] == "enabled"
    assert t1_payload["mr_registration"] is None


def test_load_roundtrip(tmp_path):
    root = tmp_path / "tables"
    source = _make_tables()
    final = tables.write_version(root, source)
    loaded = tables.CostTables.load(root, final.name)
    assert loaded.version == final.name
    assert loaded.provenance == _make_provenance()
    assert loaded.calibrated_at == "2026-01-01T00:00:00Z"
    assert loaded.t1["dram"] == source.t1["dram"]
    assert loaded.t2["mixed"][4096] == source.t2["mixed"][4096]
    assert loaded.t3_forward == source.t3_forward
    assert loaded.t3_reverse == source.t3_reverse
    assert loaded.t4 == source.t4
    assert loaded.tuned == source.tuned


def test_mr_registration_roundtrip(tmp_path):
    # D181：MR 注册耗时落 t1 表附加字段，加载后还原中位数与字节量
    source = _make_tables()
    source.mr_registration = tables.MrRegistration(
        elapsed_s_median=2.5e-3, bytes=64 * 1024**2
    )
    root = tmp_path / "tables"
    final = tables.write_version(root, source)
    payload = json.loads((final / tables.T1_FILE).read_text(encoding="utf-8"))
    assert payload["mr_registration"] == {
        "elapsed_s_median": 2.5e-3,
        "bytes": 64 * 1024**2,
    }
    loaded = tables.CostTables.load(root, final.name)
    assert loaded.mr_registration == source.mr_registration


def test_load_accepts_unknown_declaration(tmp_path):
    root = tmp_path / "tables"
    final = tables.write_version(root, _make_tables())
    loaded = tables.CostTables.load(root, "unknown")
    assert loaded.version == final.name


def test_manifest_hash_reject(tmp_path):
    root = tmp_path / "tables"
    final = tables.write_version(root, _make_tables())
    tampered = json.loads((final / tables.T4_FILE).read_text(encoding="utf-8"))
    tampered["t4"]["rpc_s"] = 9.9
    (final / tables.T4_FILE).write_text(
        json.dumps(tampered, ensure_ascii=False), encoding="utf-8"
    )
    with pytest.raises(RuntimeError):
        tables.CostTables.load(root, final.name)
    with pytest.raises(RuntimeError):
        tables.verify_dir(final, final.name)


def test_manifest_dir_version_reject(tmp_path):
    root = tmp_path / "tables"
    final = tables.write_version(root, _make_tables())
    manifest_path = final / tables.MANIFEST_FILE
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["version"] = "19991231T235959Z"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False), encoding="utf-8")
    with pytest.raises(RuntimeError):
        tables.CostTables.load(root, final.name)
    with pytest.raises(RuntimeError):
        tables.verify_dir(final, final.name)


def test_declared_version_mismatch_rejected(tmp_path):
    root = tmp_path / "tables"
    final = tables.write_version(root, _make_tables())
    tampered = json.loads((final / tables.T2_FILE).read_text(encoding="utf-8"))
    tampered["version"] = "20250101T000000Z"
    (final / tables.T2_FILE).write_text(
        json.dumps(tampered, ensure_ascii=False), encoding="utf-8"
    )
    with pytest.raises(RuntimeError):
        tables.CostTables.load(root, final.name)
    with pytest.raises(RuntimeError):
        tables.CostTables.load(root, "unknown")


def test_verify_dir_accepts_valid(tmp_path):
    root = tmp_path / "tables"
    final = tables.write_version(root, _make_tables())
    assert tables.verify_dir(final, final.name) is None
    assert tables.verify_dir(final, "unknown") is None


def test_verify_dir_rejects_bad_name_and_declaration(tmp_path):
    root = tmp_path / "tables"
    final = tables.write_version(root, _make_tables())
    bad = root / "not-a-version"
    bad.mkdir()
    with pytest.raises(RuntimeError):
        tables.verify_dir(bad, "unknown")
    with pytest.raises(RuntimeError):
        tables.verify_dir(final, "20250101T000000Z")


def test_write_version_collision_retries(tmp_path, monkeypatch):
    root = tmp_path / "tables"
    root.mkdir()
    base = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
    moments = [base, base.replace(second=1)]
    monkeypatch.setattr(tables, "_now_utc", lambda: moments.pop(0))
    sleeps: list[float] = []
    monkeypatch.setattr(tables.time, "sleep", lambda s: sleeps.append(s))
    (root / tables._format_timestamp(base)).mkdir()
    final = tables.write_version(root, _make_tables())
    assert final.name == tables._format_timestamp(base.replace(second=1))
    assert sleeps == [1]
    assert not any(p.name.startswith(".") for p in root.iterdir())


def test_write_version_collision_exhausted(tmp_path, monkeypatch):
    root = tmp_path / "tables"
    root.mkdir()
    base = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
    moments = [base.replace(second=s) for s in range(4)]
    monkeypatch.setattr(tables, "_now_utc", lambda: moments.pop(0))
    monkeypatch.setattr(tables.time, "sleep", lambda s: None)
    for s in range(4):
        (root / tables._format_timestamp(base.replace(second=s))).mkdir()
    with pytest.raises(RuntimeError):
        tables.write_version(root, _make_tables())
    assert not any(p.name.startswith(".") for p in root.iterdir())


def test_write_failure_leaves_no_staging(tmp_path, monkeypatch):
    root = tmp_path / "tables"
    original_write = tables._write_file

    def flaky(path, text):
        if path.name == tables.T2_FILE:
            raise OSError("disk full")
        return original_write(path, text)

    monkeypatch.setattr(tables, "_write_file", flaky)
    with pytest.raises(OSError):
        tables.write_version(root, _make_tables())
    assert list(root.iterdir()) == []


def test_load_roundtrip_reverse_baseline_row(tmp_path):
    # D94/R64：反向子表 0 行基线键落盘与加载后还原为 int 0 与步时间值
    source = _make_tables()
    source.t3_reverse = {
        0: {batch: 5e-5 for batch in interbench.DECODE_BATCH_LADDER},
        **source.t3_reverse,
    }
    root = tmp_path / "tables"
    final = tables.write_version(root, source)
    loaded = tables.CostTables.load(root, final.name)
    assert 0 in loaded.t3_reverse
    assert loaded.t3_reverse[0] == source.t3_reverse[0]
    assert loaded.t3_reverse == source.t3_reverse


def test_lookup_fetch_uses_p25_and_min_block():
    source = _make_tables()
    gib = 1024**3
    mib = 1024**2
    assert source.lookup_fetch("dram", 64 * mib) == pytest.approx(
        64 * mib / (19.0 * gib) + 1.1e-4
    )
    assert source.lookup_fetch("dram", 4 * mib) == pytest.approx(5.5e-4 * 0.5)
    assert source.lookup_fetch("nope", 1024) is None


def test_lookup_recompute_p25_ladder():
    source = _make_tables()
    per = 1.1e-5 + (2.1e-5 - 1.1e-5) * ((2048 - 1024) / (4096 - 1024))
    assert source.lookup_recompute("mixed", 2048) == pytest.approx(per * 2048)
    assert source.lookup_recompute("mixed", 1024) == pytest.approx(1.1e-5 * 1024)
    assert source.lookup_recompute("mixed", 512) == pytest.approx(1.1e-5 * 512)
    assert source.lookup_recompute("mixed", 70000) == pytest.approx(3.1e-5 * 70000)
    with pytest.raises(RuntimeError):
        source.lookup_recompute("nope", 1024)


def test_lookup_fetch_missing_path_returns_none():
    # D92/R62：未标定路径不抛异常，返回 None 由调用方按缺行退回重算
    source = _make_tables()
    assert source.lookup_fetch("tcp-remote", 4096 * 1024**2) is None
    assert source.lookup_fetch("nope", 1024) is None


def test_replay_missing_path_falls_back_to_recompute(monkeypatch):
    # D92/R62：重放路径缺行退回重算，不走取回分支，迟滞比较不进行。
    # _make_tables 含 dram 行，monkeypatch 到无表值路径制造缺行场景
    monkeypatch.setattr(interbench, "_REPLAY_FETCH_PATH", "tcp-remote")
    source = _make_tables()
    inputs = [1024, 4096]
    flips, ttft_sum = interbench._replay_once(0.8, source, inputs)
    expected = source.lookup_recompute("mixed", 1024) + source.lookup_recompute(
        "mixed", 4096
    )
    assert flips == 0
    assert ttft_sum == pytest.approx(expected)


def test_caliber_roundtrip(tmp_path):
    # D236：RDMA 行 caliber 落盘与加载还原；口径为空的行对象不写该键
    source = _make_tables()
    source.t1["rdma-pinned"] = tables.PathFit(
        bandwidth_gib_s_median=3.0,
        bandwidth_gib_s_p25=2.8,
        fixed_cost_s_median=2e-4,
        fixed_cost_s_p25=2.2e-4,
        min_block_mib=8,
        min_block_s_median=3e-3,
        min_block_s_p25=3.2e-3,
        caliber="soft-roce",
    )
    root = tmp_path / "tables"
    final = tables.write_version(root, source)
    payload = json.loads((final / tables.T1_FILE).read_text(encoding="utf-8"))
    assert payload["t1"]["rdma-pinned"]["caliber"] == "soft-roce"
    assert "caliber" not in payload["t1"]["dram"]
    loaded = tables.CostTables.load(root, final.name)
    assert loaded.t1["rdma-pinned"].caliber == "soft-roce"
    assert loaded.t1["dram"].caliber is None


def test_old_table_without_caliber_loads_hardware(tmp_path):
    # D236：旧版本目录两行缺 caliber 键按 hardware 兼容加载，不拒绝
    root = tmp_path / "tables"
    final = tables.write_version(root, _make_tables())
    payload = json.loads((final / tables.T1_FILE).read_text(encoding="utf-8"))
    payload["t1"]["rdma-hbm"] = {
        "bandwidth_gib_s_median": 2.0,
        "bandwidth_gib_s_p25": 1.9,
        "fixed_cost_s_median": 3e-4,
        "fixed_cost_s_p25": 3.3e-4,
        "min_block_mib": 8,
        "min_block_s_median": 2.8e-3,
        "min_block_s_p25": 3.0e-3,
    }
    (final / tables.T1_FILE).write_text(tables._json_text(payload), encoding="utf-8")
    tables.rewrite_manifest(final)
    loaded = tables.CostTables.load(root, final.name)
    assert loaded.t1["rdma-hbm"].caliber == "hardware"
    assert loaded.t1["dram"].caliber is None


def _inconsistent_fit(anchor_s: float, bw_p25: float) -> tables.PathFit:
    return tables.PathFit(
        bandwidth_gib_s_median=bw_p25,
        bandwidth_gib_s_p25=bw_p25,
        fixed_cost_s_median=1e-4,
        fixed_cost_s_p25=1.1e-4,
        min_block_mib=8,
        min_block_s_median=anchor_s,
        min_block_s_p25=anchor_s,
    )


def test_write_rejects_min_block_faster_than_bandwidth(tmp_path):
    # 最小档实测隐含带宽远超拟合带宽：两处测的不是同一条链路，写表即拒绝（D27）
    source = _make_tables()
    source.t1["dram"] = _inconsistent_fit(1.5e-4, 0.6)  # 8 MiB / 0.15ms ≈ 52 GiB/s
    with pytest.raises(RuntimeError, match="不自洽"):
        tables.write_version(tmp_path / "tables", source)


def test_load_rejects_inconsistent_min_block(tmp_path, monkeypatch):
    # 落盘被绕过（旧目录或手工改表）时装载期同判据拒绝，坏表不上线（D27）
    source = _make_tables()
    source.t1["dram"] = _inconsistent_fit(1.5e-4, 0.6)
    monkeypatch.setattr(tables, "check_t1_consistency", lambda t1: None)
    final = tables.write_version(tmp_path / "tables", source)
    monkeypatch.undo()
    with pytest.raises(RuntimeError, match="不自洽"):
        tables.CostTables.load(tmp_path / "tables", final.name)


def test_min_block_at_work_point_roundtrip_and_lookup(tmp_path):
    # 最小档按真实块字节（小数 MiB）落盘加载；等于最小档的块走直测值，
    # 低于最小档按直测值线性折算（D27）
    source = _make_tables()
    fit = tables.PathFit(
        bandwidth_gib_s_median=2.5,
        bandwidth_gib_s_p25=2.5,
        fixed_cost_s_median=1e-4,
        fixed_cost_s_p25=1.1e-4,
        min_block_mib=7.0,
        min_block_s_median=2.8e-3,
        min_block_s_p25=3.0e-3,
    )
    source.t1["tcp-loopback"] = fit
    root = tmp_path / "tables"
    final = tables.write_version(root, source)
    loaded = tables.CostTables.load(root, final.name).t1["tcp-loopback"]
    assert loaded.min_block_mib == 7.0
    assert loaded.min_block_s_p25 == pytest.approx(3.0e-3)
    table = tables.CostTables.load(root, final.name)
    min_bytes = 7 * 1024**2
    assert table.lookup_fetch("tcp-loopback", min_bytes) == pytest.approx(3.0e-3)
    assert table.lookup_fetch("tcp-loopback", min_bytes // 2) == pytest.approx(1.5e-3)
    above = min_bytes * 2
    assert table.lookup_fetch("tcp-loopback", above) == pytest.approx(
        above / (2.5 * 1024**3) + 1.1e-4
    )
