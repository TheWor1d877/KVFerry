"""实验改表工具与 manifest 重算的单测（D133、R89）。"""

from __future__ import annotations

import json

import config
import edit_table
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
    )


def _make_tables() -> tables.CostTables:
    return tables.CostTables(
        version="20260101T000000Z",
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
            ),
            "nvme-direct": tables.PathFit(
                bandwidth_gib_s_median=3.0,
                bandwidth_gib_s_p25=2.8,
                fixed_cost_s_median=2e-4,
                fixed_cost_s_p25=2.2e-4,
                min_block_mib=8,
                min_block_s_median=3.4e-3,
                min_block_s_p25=3.5e-3,
            ),
        },
        t2={
            "mixed": {
                1024: tables.RecomputeCell(
                    per_token_s_median=1e-5, per_token_s_p25=1.1e-5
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


def _write_baseline(tmp_path):
    root = tmp_path / "tables"
    return tables.write_version(root, _make_tables())


def _snapshot(final):
    names = (*tables.TABLE_FILES, tables.MANIFEST_FILE)
    return {name: (final / name).read_bytes() for name in names}


_LOW_BANDWIDTH = "t1_fetch.json:t1.nvme-direct.bandwidth_gib_s_p25=1.164"
_LOW_FIXED = "t1_fetch.json:t1.nvme-direct.fixed_cost_s_p25=1.3e-4"


def test_edit_then_reload_passes(tmp_path):
    root = tmp_path / "tables"
    final = tables.write_version(root, _make_tables())
    code = edit_table.main(
        ["--dir", str(final), "--set", _LOW_BANDWIDTH, "--set", _LOW_FIXED]
    )
    assert code == 0
    loaded = tables.CostTables.load(root, final.name)
    assert loaded.t1["nvme-direct"].bandwidth_gib_s_p25 == 1.164
    assert loaded.t1["nvme-direct"].fixed_cost_s_p25 == 1.3e-4
    # 未改行原样保留
    assert loaded.t1["dram"].bandwidth_gib_s_p25 == 19.0
    # 查询按新值出账：fetch_bytes / (p25 带宽 × GiB) + p25 固定开销
    mib = 1024**2
    assert loaded.lookup_fetch("nvme-direct", 64 * mib) == pytest.approx(
        64 * mib / (1.164 * 1024**3) + 1.3e-4
    )


def test_tamper_without_recalc_rejected(tmp_path):
    final = _write_baseline(tmp_path)
    payload = json.loads((final / tables.T1_FILE).read_text(encoding="utf-8"))
    payload["t1"]["nvme-direct"]["bandwidth_gib_s_p25"] = 1.164
    (final / tables.T1_FILE).write_text(
        json.dumps(payload, ensure_ascii=False), encoding="utf-8"
    )
    with pytest.raises(RuntimeError):
        tables.CostTables.load(final.parent, final.name)
    with pytest.raises(RuntimeError):
        tables.verify_dir(final, final.name)


def test_dry_run_no_write(tmp_path, capsys):
    final = _write_baseline(tmp_path)
    before = _snapshot(final)
    code = edit_table.main(["--dir", str(final), "--set", _LOW_BANDWIDTH, "--dry-run"])
    assert code == 0
    assert _snapshot(final) == before
    out = capsys.readouterr().out
    assert "bandwidth_gib_s_p25" in out
    assert "1.164" in out
    assert "dry-run" in out


def test_missing_field_atomic_no_change(tmp_path):
    final = _write_baseline(tmp_path)
    before = _snapshot(final)
    code = edit_table.main(
        [
            "--dir",
            str(final),
            "--set",
            _LOW_BANDWIDTH,
            "--set",
            "t1_fetch.json:t1.nvme-direct.no_such_field=1.0",
        ]
    )
    assert code == 1
    # 任一改动项失败即整批不落盘，目录保持合法基线
    assert _snapshot(final) == before
    tables.CostTables.load(final.parent, final.name)


def test_bad_spec_and_unknown_file_exit_1(tmp_path):
    final = _write_baseline(tmp_path)
    assert edit_table.main(["--dir", str(final), "--set", "nope.json:t1.x=1.0"]) == 1
    assert edit_table.main(["--dir", str(final), "--set", _LOW_BANDWIDTH]) == 0
    assert (
        edit_table.main(
            [
                "--dir",
                str(final),
                "--set",
                "t1_fetch.json:t1.nvme-direct.bandwidth_gib_s_p25",
            ]
        )
        == 1
    )


def test_missing_dir_exit_1(tmp_path):
    assert (
        edit_table.main(["--dir", str(tmp_path / "nope"), "--set", _LOW_BANDWIDTH]) == 1
    )


def test_rewrite_manifest_recomputed_and_verified(tmp_path):
    final = _write_baseline(tmp_path)
    payload = json.loads((final / tables.T1_FILE).read_text(encoding="utf-8"))
    payload["t1"]["nvme-direct"]["bandwidth_gib_s_p25"] = 1.164
    (final / tables.T1_FILE).write_text(
        json.dumps(payload, ensure_ascii=False), encoding="utf-8"
    )
    with pytest.raises(RuntimeError):
        tables.verify_dir(final, final.name)
    manifest = tables.rewrite_manifest(final)
    assert manifest["version"] == final.name
    assert tables.verify_dir(final, final.name) is None
    loaded = tables.CostTables.load(final.parent, final.name)
    assert loaded.t1["nvme-direct"].bandwidth_gib_s_p25 == 1.164


def test_rewrite_manifest_matches_write_version_format(tmp_path):
    # 重算产物与 write_version 产物同构：manifest 键集与表内 version 一致（R89）
    final = _write_baseline(tmp_path)
    manifest = tables.rewrite_manifest(final)
    assert set(manifest["files"]) == set(tables.TABLE_FILES)
    for name in tables.TABLE_FILES:
        payload = json.loads((final / name).read_text(encoding="utf-8"))
        assert manifest["files"][name]["version"] == payload["version"] == final.name
        assert tables._sha256_file(final / name) == manifest["files"][name]["sha256"]


def test_edit_rdma_caliber_path(tmp_path):
    # D133、D236：rdma 行的 caliber 是既有字段，编辑合法路径改值后重算 manifest
    # 且加载校验通过，行口径随改动落盘
    source = _make_tables()
    source.t1["rdma-pinned"] = tables.PathFit(
        bandwidth_gib_s_median=3.0,
        bandwidth_gib_s_p25=2.7,
        fixed_cost_s_median=3e-4,
        fixed_cost_s_p25=3.3e-4,
        min_block_mib=8,
        min_block_s_median=2.8e-3,
        min_block_s_p25=2.9e-3,
        caliber="soft-roce",
    )
    root = tmp_path / "tables"
    final = tables.write_version(root, source)
    code = edit_table.main(
        ["--dir", str(final), "--set", "t1_fetch.json:t1.rdma-pinned.caliber=hardware"]
    )
    assert code == 0
    loaded = tables.CostTables.load(root, final.name)
    assert loaded.t1["rdma-pinned"].caliber == "hardware"
    # 未改字段原样保留
    assert loaded.t1["rdma-pinned"].bandwidth_gib_s_p25 == 2.7


def test_edit_caliber_missing_leaf_exits_1(tmp_path):
    # D133：字段路径必须指向既有字段，不新建键——非 RDMA 行对象不带 caliber 键，
    # 对它编辑 caliber 报字段不存在，退出码 1，目录内容不变
    final = _write_baseline(tmp_path)
    before = _snapshot(final)
    code = edit_table.main(
        ["--dir", str(final), "--set", "t1_fetch.json:t1.dram.caliber=hardware"]
    )
    assert code == 1
    assert _snapshot(final) == before
    tables.CostTables.load(final.parent, final.name)
