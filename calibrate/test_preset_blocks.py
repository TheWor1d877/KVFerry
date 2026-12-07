"""preset_blocks 的单测：spec 解析、哈希提取与派生、干跑与预置编排
（gRPC 交互以桩客户端 mock）。"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import preset_blocks as pb
import pytest

REAL_DECISION_LOG = Path(pb.DEFAULT_DECISION_LOG)


def _write_spec(tmp_path: Path, **overrides) -> str:
    fields = {
        "block_bytes": 4096,
        "kv_precision": "fp16",
        "bytes_per_token": 512,
        "alignment_pad": 0,
    }
    fields.update(overrides)
    path = tmp_path / "spec.json"
    path.write_text(json.dumps(fields), encoding="utf-8")
    return str(path)


def _write_log(tmp_path: Path, lines: list) -> Path:
    path = tmp_path / "decision.jsonl"
    path.write_text(
        "\n".join(line if isinstance(line, str) else json.dumps(line) for line in lines)
        + "\n",
        encoding="utf-8",
    )
    return path


class FakeStorageClient:
    """PutBlock 与 LookupBlocks 的桩：记录调用，按配置返回与抛错。"""

    def __init__(self, found: bool = True, put_error: Exception | None = None):
        self.puts: list[tuple[str, str, pb.KvSpec, bytes]] = []
        self.lookups: list[list[str]] = []
        self.found = found
        self.put_error = put_error
        self.closed = False

    def put(self, node_id: str, block_hash: str, spec: pb.KvSpec, data: bytes) -> None:
        if self.put_error is not None:
            raise self.put_error
        self.puts.append((node_id, block_hash, spec, data))

    def lookup(self, hashes: list[str]) -> dict[str, bool]:
        self.lookups.append(list(hashes))
        return {value: self.found for value in hashes}

    def close(self) -> None:
        self.closed = True


class FakeRpcError(Exception):
    """模拟 grpc.RpcError 的 code()/details() 形态。"""

    def __init__(self, code_name: str, detail: str):
        super().__init__(detail)
        self._code_name = code_name
        self._detail = detail

    def code(self) -> str:
        return self._code_name

    def details(self) -> str:
        return self._detail


# ---- spec 解析 ----


def test_parse_spec_reads_four_fields(tmp_path):
    spec = pb.parse_spec_file(_write_spec(tmp_path))
    assert spec == pb.KvSpec(
        block_bytes=4096, kv_precision="fp16", bytes_per_token=512, alignment_pad=0
    )
    assert "block_bytes=4096" in spec.summary()


def test_parse_spec_rejects_missing_field(tmp_path):
    path = tmp_path / "spec.json"
    path.write_text(
        json.dumps({"block_bytes": 4096, "kv_precision": "fp16"}), encoding="utf-8"
    )
    with pytest.raises(pb.PresetError, match="缺字段"):
        pb.parse_spec_file(str(path))


def test_parse_spec_rejects_unsupported_precision(tmp_path):
    with pytest.raises(pb.PresetError, match="fp32"):
        pb.parse_spec_file(_write_spec(tmp_path, kv_precision="fp32"))


def test_parse_spec_rejects_nonpositive_block_bytes(tmp_path):
    with pytest.raises(pb.PresetError, match="block_bytes"):
        pb.parse_spec_file(_write_spec(tmp_path, block_bytes=0))


def test_parse_spec_rejects_bad_json(tmp_path):
    path = tmp_path / "spec.json"
    path.write_text("{not json", encoding="utf-8")
    with pytest.raises(pb.PresetError, match="JSON"):
        pb.parse_spec_file(str(path))


# ---- 哈希提取与派生 ----


def test_extract_hex_hashes_dedups_and_keeps_order(tmp_path):
    h1 = "a" * 64
    h2 = hashlib.sha256(b"second").hexdigest()
    log = _write_log(
        tmp_path,
        [
            {"request_id": "r1", "layer_blocks": [{"block_hash": h1}]},
            {"request_id": "r2", "prefix_hashes": [h2, h1]},
            {"request_id": "r3", "note": "no hash here"},
        ],
    )
    assert pb.extract_hex_hashes(log) == [h1, h2]


def test_extract_hex_hashes_only_accepts_lowercase_64hex(tmp_path):
    log = _write_log(
        tmp_path,
        [
            {"a": "A" * 64},
            {"b": "a" * 63},
            {"c": "g" * 64},
            {"d": "b" * 64},
        ],
    )
    assert pb.extract_hex_hashes(log) == ["b" * 64]


def test_extract_hex_hashes_empty_log(tmp_path):
    log = _write_log(tmp_path, [{"request_id": "r1"}, {"request_id": "r2"}])
    assert pb.extract_hex_hashes(log) == []


def test_derive_hashes_stable_and_distinct(tmp_path):
    log = _write_log(
        tmp_path,
        [{"request_id": "cmpl-1"}, {"request_id": "cmpl-2"}, {"note": "no id"}],
    )
    first = pb.derive_hashes(log)
    assert len(first) == 3
    assert all(pb.is_valid_hash(value) for value in first)
    assert first == pb.derive_hashes(log)
    assert first[0] != first[1]


def test_collect_falls_back_to_derivation(tmp_path):
    log = _write_log(tmp_path, [{"request_id": "r1"}, {"request_id": "r2"}])
    hashes, source = pb.collect_hashes(log)
    assert len(hashes) == 2
    assert "派生" in source


def test_collect_prefers_literal_extraction(tmp_path):
    literal = hashlib.sha256(b"literal").hexdigest()
    log = _write_log(tmp_path, [{"block_hash": literal}])
    hashes, source = pb.collect_hashes(log)
    assert hashes == [literal]
    assert source == "日志提取"


def test_collect_applies_limit(tmp_path):
    log = _write_log(tmp_path, [{"request_id": f"r{i}"} for i in range(10)])
    hashes, _ = pb.collect_hashes(log, limit=3)
    assert len(hashes) == 3


@pytest.mark.skipif(not REAL_DECISION_LOG.exists(), reason="真实决策日志不存在")
def test_collect_real_decision_log_nonzero():
    # 真实 decision.jsonl 无字面哈希，兜底派生必须给出非零 64-hex 集合。
    hashes, source = pb.collect_hashes(REAL_DECISION_LOG)
    assert len(hashes) > 0
    assert all(pb.is_valid_hash(value) for value in hashes)
    assert "派生" in source


# ---- 干跑编排 ----


def _args(**overrides) -> argparse.Namespace:
    base = {
        "spec_file": "",
        "decision_log": "",
        "storage_addr": "127.0.0.1:9100",
        "node_id": "node-1",
        "limit": None,
        "timeout_s": 10.0,
        "dry_run": False,
    }
    base.update(overrides)
    return argparse.Namespace(**base)


def test_run_dry_run_prints_plan_without_grpc(tmp_path, capsys, monkeypatch):
    log = _write_log(tmp_path, [{"request_id": "r1"}, {"request_id": "r2"}])
    sentinel = FakeStorageClient()

    def _boom(*_args, **_kwargs):
        raise AssertionError("dry-run 不得实例化 gRPC 客户端")

    monkeypatch.setattr(pb, "StorageClient", _boom)
    code = pb.run(
        _args(spec_file=_write_spec(tmp_path), decision_log=str(log), dry_run=True)
    )
    assert code == 0
    out = capsys.readouterr().out
    assert "[spec] block_bytes=4096" in out
    assert "条数=2" in out
    assert "dry-run" in out
    assert sentinel.puts == []


# ---- 预置编排（gRPC mock）----


def test_run_puts_all_hashes_and_verifies(tmp_path, monkeypatch, capsys):
    log = _write_log(tmp_path, [{"request_id": f"r{i}"} for i in range(4)])
    spec_path = _write_spec(tmp_path)
    fake = FakeStorageClient(found=True)
    created: list[FakeStorageClient] = []

    def _factory(addr, timeout_s):
        fake.addr, fake.timeout_s = addr, timeout_s
        created.append(fake)
        return fake

    monkeypatch.setattr(pb, "StorageClient", _factory)
    code = pb.run(_args(spec_file=spec_path, decision_log=str(log), node_id="node-9"))
    assert code == 0
    assert len(fake.puts) == 4
    assert all(call[0] == "node-9" for call in fake.puts)
    assert all(call[2] == pb.KvSpec(4096, "fp16", 512, 0) for call in fake.puts)
    assert all(len(call[3]) == 4096 for call in fake.puts)
    assert fake.lookups == [[call[1] for call in fake.puts]]
    assert fake.closed
    assert "命中 4，缺失 0" in capsys.readouterr().out


def test_run_returns_one_when_lookup_missing(tmp_path, monkeypatch, capsys):
    log = _write_log(tmp_path, [{"request_id": "r1"}])
    fake = FakeStorageClient(found=False)
    monkeypatch.setattr(pb, "StorageClient", lambda addr, timeout_s: fake)
    code = pb.run(_args(spec_file=_write_spec(tmp_path), decision_log=str(log)))
    assert code == 1
    assert "缺失 1" in capsys.readouterr().out


def test_run_aborts_on_invalid_argument_with_spec_diagnostic(tmp_path, monkeypatch):
    log = _write_log(tmp_path, [{"request_id": "r1"}])
    spec_path = _write_spec(tmp_path)
    rpc_error = FakeRpcError("INVALID_ARGUMENT", "request spec differs from node spec")
    fake = FakeStorageClient(
        put_error=pb.PresetError(
            pb.StorageClient._put_failure(
                "h", pb.KvSpec(4096, "fp16", 512, 0), rpc_error
            )
        )
    )
    monkeypatch.setattr(pb, "StorageClient", lambda addr, timeout_s: fake)
    with pytest.raises(pb.PresetError) as excinfo:
        pb.run(_args(spec_file=spec_path, decision_log=str(log)))
    message = str(excinfo.value)
    assert "INVALID_ARGUMENT" in message
    assert "spec 不对齐" in message
    assert "block_bytes=4096" in message


def test_put_failure_diagnoses_invalid_argument():
    exc = FakeRpcError("INVALID_ARGUMENT", "block size mismatch")
    message = pb.StorageClient._put_failure("h1", pb.KvSpec(4096, "fp16", 512, 0), exc)
    assert "hash=h1" in message
    assert "ValidatePut" in message


def test_put_failure_diagnoses_unavailable():
    exc = FakeRpcError("UNAVAILABLE", "node not ready")
    message = pb.StorageClient._put_failure("h1", pb.KvSpec(4096, "fp16", 512, 0), exc)
    assert "UNAVAILABLE" in message
    assert "未就绪" in message


# ---- 入口参数 ----


def test_main_rejects_negative_limit():
    assert pb.main(["--spec-file", "x", "--limit", "-1"]) == 2


def test_main_reports_preset_error(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(
        pb,
        "parse_spec_file",
        lambda _path: (_ for _ in ()).throw(pb.PresetError("boom")),
    )
    assert pb.main(["--spec-file", "x"]) == 2
    assert "boom" in capsys.readouterr().err
