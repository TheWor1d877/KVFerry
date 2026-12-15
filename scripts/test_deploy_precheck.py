"""scripts/deploy_precheck.py 的五项检查与三种退出码单测。

装置文件按 tmp_path 现场生成，全部用例不连服务；账目预演用假二进制替换，
按退出码区分判取回与判重算。两处历史装置缺陷（表缺 tcp-loopback 行、
replica_id 与 node_id 不同名）各有一条负向用例，防止再以同因白跑租机。
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

_SCRIPTS_DIR = Path(__file__).resolve().parent


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


precheck = _load_module("deploy_precheck", _SCRIPTS_DIR / "deploy_precheck.py")

_SPEC = {
    "block_bytes": 36864,
    "kv_precision": "fp16",
    "bytes_per_token": 2304,
    "alignment_pad": 0,
}

_ENV = """\
KVFERRY_COST_TABLE_ROOT={root}
KVFERRY_COST_TABLE_VERSION=20261215T033957Z
KVFERRY_DECISION_FORM_BLOCK_BYTES=36864
KVFERRY_DECISION_FORM_BYTES_PER_TOKEN=2304
KVFERRY_DECISION_FORM_CHUNKED=true
KVFERRY_DECISION_FORM_KV_PRECISION=fp16
KVFERRY_DECISION_FORM_ALIGNMENT_PAD=0
"""

_CONNECTOR = {
    "kv_connector": "KVFerryConnector",
    "kv_connector_extra_config": {
        "storage_addr": "127.0.0.1:9100",
        "decision_addr": "127.0.0.1:9200",
        "source_node": "node-1",
        "replica_id": "node-1",
    },
}

_STORAGE = """\
node_id: node-1
role: local
members: ["127.0.0.1:9100"]
data_dir: /tmp/kvferry-data
capacity_bytes: 268435456
listen: 127.0.0.1:9100
transfer_listen: 127.0.0.1:9101
"""

_ROWS = ("dram", "nvme-direct", "nvme-staged", "tcp-loopback", "tcp-remote")


def _write(path: Path, text: str) -> Path:
    path.write_text(text, encoding="utf-8")
    return path


def _fixture(tmp_path: Path, rows=_ROWS, env_text: str | None = None,
             connector: dict | None = None) -> list[str]:
    """生成一套装置文件，返回可直接交给 main 的参数表。"""
    root = tmp_path / "tables"
    version_dir = root / "20261215T033957Z"
    version_dir.mkdir(parents=True)
    _write(
        version_dir / "t1_fetch.json",
        json.dumps({"t1": {name: {"bandwidth_gib_s_median": 1.0} for name in rows}}),
    )
    env_path = _write(
        tmp_path / "dec.env",
        env_text if env_text is not None else _ENV.format(root=root),
    )
    spec_path = _write(tmp_path / "spec.json", json.dumps(_SPEC))
    connector_path = _write(
        tmp_path / "engine-connector.json",
        json.dumps(connector if connector is not None else _CONNECTOR),
    )
    storage_path = _write(tmp_path / "single.yaml", _STORAGE)
    return [
        "--env", str(env_path),
        "--spec", str(spec_path),
        "--connector", str(connector_path),
        "--storage", str(storage_path),
    ]


def test_good_config_passes(tmp_path, capsys):
    args = _fixture(tmp_path) + ["--shards", "1"]
    assert precheck.main(args) == 0
    out = capsys.readouterr().out
    assert "预检通过" in out


def test_missing_loopback_row_fails(tmp_path, capsys):
    """历史缺陷一：合成表缺 tcp-loopback 行，命中期限算成零、恒判重算。"""
    rows = tuple(name for name in _ROWS if name != "tcp-loopback")
    args = _fixture(tmp_path, rows=rows)
    assert precheck.main(args) == 1
    out = capsys.readouterr().out
    assert "缺行 tcp-loopback" in out


def test_replica_id_mismatch_fails(tmp_path, capsys):
    """历史缺陷二：connector replica_id 与存储 node_id 不同名，同机块按跨机算账。"""
    connector = json.loads(json.dumps(_CONNECTOR))
    connector["kv_connector_extra_config"]["replica_id"] = "replica-0"
    args = _fixture(tmp_path, connector=connector)
    assert precheck.main(args) == 1
    out = capsys.readouterr().out
    assert "replica_id=replica-0" in out


def test_form_block_bytes_mismatch_fails(tmp_path):
    env_text = _ENV.format(root=tmp_path / "tables").replace(
        "KVFERRY_DECISION_FORM_BLOCK_BYTES=36864",
        "KVFERRY_DECISION_FORM_BLOCK_BYTES=8192",
    )
    args = _fixture(tmp_path, env_text=env_text)
    assert precheck.main(args) == 1


def test_missing_spec_file_returns_load_error(tmp_path, capsys):
    args = _fixture(tmp_path)
    args[args.index("--spec") + 1] = str(tmp_path / "no-such-spec.json")
    assert precheck.main(args) == 2
    assert "预检加载失败" in capsys.readouterr().err


def _fake_costcheck(tmp_path: Path, code: int) -> Path:
    path = tmp_path / f"costcheck-{code}.sh"
    _write(path, f"#!/bin/sh\nexit {code}\n")
    path.chmod(0o755)
    return path


def test_accounting_preview_pass(tmp_path):
    args = _fixture(tmp_path) + ["--costcheck", str(_fake_costcheck(tmp_path, 0))]
    assert precheck.main(args) == 0


def test_accounting_preview_recompute_fails(tmp_path, capsys):
    args = _fixture(tmp_path) + ["--costcheck", str(_fake_costcheck(tmp_path, 1))]
    assert precheck.main(args) == 1
    assert "判重算" in capsys.readouterr().out


def test_storage_addr_mismatch_fails(tmp_path, capsys):
    connector = json.loads(json.dumps(_CONNECTOR))
    connector["kv_connector_extra_config"]["storage_addr"] = "127.0.0.1:9999"
    args = _fixture(tmp_path, connector=connector)
    assert precheck.main(args) == 1
    assert "storage_addr=127.0.0.1:9999" in capsys.readouterr().out
