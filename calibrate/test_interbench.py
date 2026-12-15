"""表结构定值与扫描的单测（D28、D31、R19）：正反子表行列与纯计算列、
T4 两键、迟滞五档扫描选档、并发上限拐点、对测负载 cuFile 口径（R146）。"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import config
import fetchbench
import interbench
import pytest
import recompbench
import tables


def _storage_pb2():
    # kvferry_connector 在仓库 connector/ 下，注入目录后再导入生成代码
    connector_dir = Path(__file__).resolve().parents[1] / "connector"
    if str(connector_dir) not in sys.path:
        sys.path.insert(0, str(connector_dir))
    from kvferry_connector import storage_pb2

    return storage_pb2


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


def _make_tables(t2=None, t3_forward=None, t3_reverse=None) -> tables.CostTables:
    if t2 is None:
        base = {
            tokens: tables.RecomputeCell(
                per_token_s_median=1.1e-5, per_token_s_p25=1.0e-5
            )
            for tokens in (1024, 4096, 16384, 32768, 65536)
        }
        t2 = {mode: dict(base) for mode in recompbench.RECOMPUTE_MODES}
    return tables.CostTables(
        version="20260101T000000Z",
        provenance=_make_provenance(),
        calibrated_at="2026-01-01T00:00:00Z",
        t1={
            "nvme-direct": tables.PathFit(
                bandwidth_gib_s_median=2.0,
                bandwidth_gib_s_p25=1.0,
                fixed_cost_s_median=0.0,
                fixed_cost_s_p25=0.0,
                min_block_mib=8,
                min_block_s_median=5e-3,
                min_block_s_p25=5e-3,
            )
        },
        t2=t2,
        t3_forward=t3_forward or {},
        t3_reverse=t3_reverse or {},
        t4={},
        tuned={},
    )


def _write_trace(path, n_inputs):
    meta = {
        "prefix_ratio": 0.5,
        "length_tier": "S",
        "load_tier": "low",
        "model_tier": "S",
        "synthetic_ratio": 0.0,
        "n_requests": len(n_inputs),
        "seed": 1,
    }
    lines = [json.dumps(meta)]
    for index, tokens in enumerate(n_inputs):
        lines.append(
            json.dumps(
                {
                    "t_ms": index * 10.0,
                    "n_input": tokens,
                    "session": f"s{index:06d}",
                    "text": "x",
                }
            )
        )
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_build_t3_shape_and_order(monkeypatch):
    calls = []
    cleared = []

    def fake_forward(path, decode_batch, prefill_tokens):
        calls.append(("f", decode_batch, prefill_tokens))
        return 1.0

    def fake_reverse(decode_batch, infight_blocks):
        calls.append(("r", decode_batch, infight_blocks))
        return 0.1

    monkeypatch.setattr(interbench, "measure_forward_discount", fake_forward)
    monkeypatch.setattr(interbench, "measure_reverse_amplification", fake_reverse)
    monkeypatch.setattr(interbench, "measure_decode_baseline_s", lambda batch: 5e-5)
    monkeypatch.setattr(interbench, "_clear_engine_kv_pool", lambda: cleared.append(1))
    forward, reverse = interbench.build_t3("nvme-direct")
    forward_columns = {*interbench.PREFILL_CHUNK_LADDER_TOKENS, 0}
    assert set(forward) == set(interbench.DECODE_BATCH_LADDER)
    for row in forward.values():
        assert set(row) == forward_columns  # 行是 decode 批，列含纯计算列 0（D28）
    assert set(reverse) == set(interbench.INFIGHT_BLOCKS_LADDER)
    for row in reverse.values():
        assert set(row) == set(interbench.DECODE_BATCH_LADDER)
    assert all(
        value == 5e-5 for value in reverse[0].values()
    )  # 0 行存基线步时间（D94）
    total_cells = len(interbench.DECODE_BATCH_LADDER) * len(forward_columns) + len(
        interbench.INFIGHT_BLOCKS_LADDER
    ) * len(interbench.DECODE_BATCH_LADDER)
    assert len(cleared) == total_cells  # 每格测前清一次引擎 KV 池
    forward_calls = [c for c in calls if c[0] == "f"]
    reverse_calls = [c for c in calls if c[0] == "r"]
    # 0 行走基线测量，增幅测量只覆盖 1 及以上在飞块数（D94）
    assert all(c[2] >= 1 for c in reverse_calls)
    # 行优先固定顺序：列按 prefill 梯子扫完再收纯计算列
    assert forward_calls[0] == ("f", 1, 512)
    assert forward_calls[4] == ("f", 1, 0)
    assert forward_calls[5] == ("f", 2, 512)
    assert forward_calls[-1] == ("f", 32, 0)
    assert reverse_calls[0] == ("r", 1, 1)
    assert reverse_calls[-1] == ("r", 32, 16)


def test_build_t3_rejects_shape_drift(monkeypatch):
    monkeypatch.setattr(
        interbench, "measure_forward_discount", lambda path, batch, chunk: 1.0
    )
    monkeypatch.setattr(
        interbench, "measure_reverse_amplification", lambda batch, blocks: 0.1
    )
    monkeypatch.setattr(interbench, "measure_decode_baseline_s", lambda batch: 5e-5)
    monkeypatch.setattr(interbench, "_clear_engine_kv_pool", lambda: None)
    monkeypatch.setattr(interbench, "PREFILL_CHUNK_LADDER_TOKENS", (512, 999))
    with pytest.raises(RuntimeError, match="D28"):
        interbench.build_t3("nvme-direct")


def test_decode_baseline_takes_median(monkeypatch):
    # D94：基线取 5 次无干扰 decode 步时间测量的中位数
    class FakeEngine:
        def __init__(self, values):
            self.values = iter(values)

        def decode_batch(self, batch, prompt_tokens):
            return next(self.values)

    monkeypatch.setattr(
        interbench, "_engine", FakeEngine([1e-5, 3e-5, 2e-5, 5e-5, 4e-5])
    )
    assert interbench.measure_decode_baseline_s(1) == pytest.approx(3e-5)


def test_decode_baseline_requires_engine(monkeypatch):
    monkeypatch.setattr(interbench, "_engine", None)
    with pytest.raises(RuntimeError):
        interbench.measure_decode_baseline_s(1)


def test_build_t3_baseline_row_stores_step_time(monkeypatch):
    # D94/R64：反向子表 0 行存无干扰 decode 步时间中位数（秒），不是增幅
    monkeypatch.setattr(
        interbench, "measure_forward_discount", lambda path, batch, chunk: 1.0
    )
    monkeypatch.setattr(interbench, "measure_decode_baseline_s", lambda batch: 5e-5)
    monkeypatch.setattr(
        interbench, "measure_reverse_amplification", lambda batch, blocks: 0.1
    )
    monkeypatch.setattr(interbench, "_clear_engine_kv_pool", lambda: None)
    _, reverse = interbench.build_t3("nvme-direct")
    assert set(reverse[0]) == set(interbench.DECODE_BATCH_LADDER)
    assert all(value == 5e-5 for value in reverse[0].values())
    for blocks in interbench.INFIGHT_BLOCKS_LADDER:
        if blocks > 0:
            assert all(value == 0.1 for value in reverse[blocks].values())


def test_decision_overhead_keys(monkeypatch):
    monkeypatch.setattr(interbench, "_LOOKUP_LOOP_N", 200)
    probes = iter((index + 1) * 1e-6 for index in range(100))
    closed = []
    seen_endpoint = []

    class FakeProbe:
        def prepare(self):
            pass

        def once(self):
            return next(probes)

        def close(self):
            closed.append(1)

    def fake_open(endpoint):
        seen_endpoint.append(endpoint)
        return FakeProbe()

    monkeypatch.setattr(interbench, "_open_rpc_probe", fake_open)
    result = interbench.measure_decision_overhead(_make_tables(), "127.0.0.1:1")
    assert set(result) == {"lookup_s", "rpc_s"}  # T4 两键（D28）
    assert result["lookup_s"] > 0
    # 100 次真实块读取中位数：递增序列中位为第 51 个值
    assert result["rpc_s"] == pytest.approx(51e-6)
    assert seen_endpoint == ["127.0.0.1:1"]
    assert closed == [1]  # 探测结束关闭 channel


def test_rpc_probe_puts_then_reads():
    # D38：探测先 PutBlock 满块（计时外）再 GetBlock 计往返，块口径进请求 spec
    storage_pb2 = _storage_pb2()

    class FakeChannel:
        def __init__(self, block_data):
            self.methods = []
            self.calls = []
            self._block_data = block_data

        def unary_unary(
            self, method, request_serializer=None, response_deserializer=None
        ):
            self.methods.append(method)

            def call(request, timeout=None):
                self.calls.append((method, request, timeout))
                if "PutBlock" in method:
                    return storage_pb2.PutBlockResponse()
                return storage_pb2.GetBlockResponse(block_data=self._block_data)

            return call

        def close(self):
            pass

    channel = FakeChannel(b"\x01" * 4096)
    probe = interbench._RpcBlockProbe(
        channel, storage_pb2, (4096, "fp16", 512, 0), timeout_s=1
    )
    assert set(channel.methods) == {
        "/kvferry.storage.v1.BlockStore/PutBlock",
        "/kvferry.storage.v1.BlockStore/GetBlock",
    }
    probe.prepare()
    assert len(channel.calls) == 1
    put = channel.calls[0][1]
    assert put.block_key.block_hash == interbench._RPC_PROBE_HASH
    assert put.block_key.layout_id == interbench._RPC_PROBE_LAYOUT
    assert (
        put.block_key.shard_id.pp_rank,
        put.block_key.shard_id.dcp_rank,
        put.block_key.shard_id.tp_rank,
    ) == (0, 0, 0)
    assert len(put.block_data) == 4096  # 满块写入，半块会被校验拒收
    assert put.spec.block_bytes == 4096
    assert put.spec.kv_precision == "fp16"
    assert put.spec.bytes_per_token == 512
    assert put.spec.alignment_pad == 0
    assert put.pin is True
    elapsed = probe.once()
    assert elapsed >= 0
    assert len(channel.calls) == 2
    method, get, timeout = channel.calls[1]
    assert "GetBlock" in method
    assert get.block_key.block_hash == interbench._RPC_PROBE_HASH
    assert get.spec.block_bytes == 4096  # GetBlock 与 PutBlock 同一口径
    assert timeout == 1


def test_rpc_probe_rejects_short_response():
    # 响应块数据长度与口径不符时抛错，不出 rpc_s 值
    storage_pb2 = _storage_pb2()

    class FakeChannel:
        def unary_unary(
            self, method, request_serializer=None, response_deserializer=None
        ):
            def call(request, timeout=None):
                return storage_pb2.GetBlockResponse(block_data=b"\x01" * 100)

            return call

        def close(self):
            pass

    probe = interbench._RpcBlockProbe(
        FakeChannel(), storage_pb2, (4096, "fp16", 512, 0), timeout_s=1
    )
    with pytest.raises(RuntimeError, match="长度不符"):
        probe.once()


def test_rpc_probe_rejects_nonpositive_spec():
    # 块字节或每 token 字节数非正时构造即早失败，不发探测请求
    storage_pb2 = _storage_pb2()

    with pytest.raises(RuntimeError, match="块字节数非正"):
        interbench._RpcBlockProbe(
            _FakeClosedChannel(), storage_pb2, (0, "fp16", 512, 0), timeout_s=1
        )
    with pytest.raises(RuntimeError, match="每 token 字节数非正"):
        interbench._RpcBlockProbe(
            _FakeClosedChannel(), storage_pb2, (4096, "fp16", 0, 0), timeout_s=1
        )


class _FakeClosedChannel:
    def unary_unary(self, method, request_serializer=None, response_deserializer=None):
        raise AssertionError("非正口径在构造期拒绝，不应建 stub")

    def close(self):
        pass


def test_open_rpc_probe_rejects_empty_endpoint(monkeypatch):
    monkeypatch.setattr(interbench, "_rpc_probe_spec", (4096, "fp16", 512, 0))
    with pytest.raises(RuntimeError, match="端点未配置"):
        interbench._open_rpc_probe("  ")


def test_open_rpc_probe_rejects_missing_spec(monkeypatch):
    monkeypatch.setattr(interbench, "_rpc_probe_spec", None)
    with pytest.raises(RuntimeError, match="口径未装配"):
        interbench._open_rpc_probe("127.0.0.1:1")


def test_open_rpc_probe_builds_channel(monkeypatch):
    # 端点与口径齐备时构造探测客户端：channel 惰性建立不发起连接，
    # 请求体按装配口径组装，收发上限放开承载满块
    monkeypatch.setattr(interbench, "_rpc_probe_spec", (4096, "fp16", 512, 0))
    probe = interbench._open_rpc_probe("127.0.0.1:1")
    try:
        assert probe._block_bytes == 4096
        assert probe._get_request.spec.kv_precision == "fp16"
        assert probe._get_request.spec.bytes_per_token == 512
        assert len(probe._put_request.block_data) == 4096
    finally:
        probe.close()


def test_sweep_selects_min_flip_hysteresis(monkeypatch, tmp_path):
    # fetch(tokens) = tokens / 4096 秒（bw_p25=1.0、fixed_p25=0、换算 256 KiB/token）
    monkeypatch.setattr(interbench, "_REPLAY_KV_BYTES_PER_TOKEN", 256 * 1024)
    t2 = {
        1024: tables.RecomputeCell(per_token_s_median=1.1e-5, per_token_s_p25=1.0e-5),
        4096: tables.RecomputeCell(per_token_s_median=1.1e-5, per_token_s_p25=1.0e-5),
        16384: tables.RecomputeCell(
            per_token_s_median=2.6 / 16384, per_token_s_p25=2.6 / 16384
        ),
        32768: tables.RecomputeCell(per_token_s_median=1.1e-5, per_token_s_p25=1.0e-5),
        65536: tables.RecomputeCell(per_token_s_median=1.1e-5, per_token_s_p25=1.0e-5),
    }
    tables_obj = _make_tables(
        t2={mode: dict(t2) for mode in recompbench.RECOMPUTE_MODES},
        t3_forward=_full_grid(),
        t3_reverse=_full_reverse_grid(0.02),
    )
    trace = _write_trace(tmp_path / "trace.jsonl", [4096, 1024, 16384])
    result = interbench.sweep_tuned(trace, tables_obj)
    # 请求 A 翻向重算、请求 B 翻回取回；请求 C 两笔账比 0.65：
    # 迟滞 0.6 沿用上次决策（1 次翻转），其余档翻向重算（2 次翻转）
    assert result["hysteresis"] == 0.6


def test_sweep_tie_breaks_to_first_hysteresis(monkeypatch, tmp_path):
    monkeypatch.setattr(interbench, "_REPLAY_KV_BYTES_PER_TOKEN", 256 * 1024)
    tables_obj = _make_tables(
        t3_forward=_full_grid(), t3_reverse=_full_reverse_grid(1.02)
    )
    trace = _write_trace(tmp_path / "trace.jsonl", [4096, 1024])
    result = interbench.sweep_tuned(trace, tables_obj)
    # 两笔账比约 0.04，五档全部落在带外，翻转与首 token 时间并列时取首档
    assert result["hysteresis"] == 0.6
    assert result["gate_pct"] == interbench.GATE_PCT


def _full_grid(value_by_batch=None, value=1.0):
    batches = interbench.DECODE_BATCH_LADDER
    columns = (*interbench.PREFILL_CHUNK_LADDER_TOKENS, 0)
    forward = {}
    for batch in batches:
        row_value = value
        if value_by_batch is not None:
            row_value = value_by_batch.get(batch, value)
        forward[batch] = {chunk: row_value for chunk in columns}
    return forward


def _full_reverse_grid(value):
    return {
        0: {batch: 5e-5 for batch in interbench.DECODE_BATCH_LADDER},
        **{
            blocks: {batch: value for batch in interbench.DECODE_BATCH_LADDER}
            for blocks in interbench.INFIGHT_BLOCKS_LADDER
            if blocks > 0
        },
    }


def test_concurrency_cap_limited_by_forward_grid(monkeypatch, tmp_path):
    # decode 批 16 与 32 下带宽折扣超出空载 90% 保底，正向拐点落在 decode 批 8；
    # 反向各行增幅都在闸门内，反向拐点为在飞块数 16，取较小值（D31、R19）
    forward = _full_grid(value_by_batch={16: 1.2, 32: 1.2})
    reverse = _full_reverse_grid(1.02)
    tables_obj = _make_tables(t3_forward=forward, t3_reverse=reverse)
    trace = _write_trace(tmp_path / "trace.jsonl", [4096, 1024])
    result = interbench.sweep_tuned(trace, tables_obj)
    assert result["concurrency_cap"] == 8.0


def test_concurrency_cap_limited_by_reverse_grid(monkeypatch, tmp_path):
    # 正向折扣全部保住 90% 带宽，正向拐点为 decode 批 32；
    # 在飞块数 8 起增幅超过 5% 闸门，反向拐点为在飞块数 4，取较小值（D31）
    forward = _full_grid()
    reverse = {0: {batch: 5e-5 for batch in interbench.DECODE_BATCH_LADDER}}
    for blocks in interbench.INFIGHT_BLOCKS_LADDER:
        if blocks == 0:
            continue
        value = 1.03 if blocks <= 4 else 1.08
        reverse[blocks] = {batch: value for batch in interbench.DECODE_BATCH_LADDER}
    tables_obj = _make_tables(t3_forward=forward, t3_reverse=reverse)
    trace = _write_trace(tmp_path / "trace.jsonl", [4096, 1024])
    result = interbench.sweep_tuned(trace, tables_obj)
    assert result["concurrency_cap"] == 4.0


def test_concurrency_cap_skips_baseline_row(monkeypatch, tmp_path):
    # D94/R64：0 行是基线步时间不是增幅，拐点判定不因 0 行步时间落在闸门内
    # 而产出在飞块数 0；全部增幅行超闸门是合法的物理测量结果，拐点兜底取 1，
    # 1 行增幅值如实落表（D31）
    forward = _full_grid()
    reverse = {0: {batch: 1e-5 for batch in interbench.DECODE_BATCH_LADDER}}
    for blocks in interbench.INFIGHT_BLOCKS_LADDER:
        if blocks > 0:
            reverse[blocks] = {batch: 1.08 for batch in interbench.DECODE_BATCH_LADDER}
    tables_obj = _make_tables(t3_forward=forward, t3_reverse=reverse)
    trace = _write_trace(tmp_path / "trace.jsonl", [4096, 1024])
    result = interbench.sweep_tuned(trace, tables_obj)
    assert result["concurrency_cap"] == 1.0


def test_sweep_rejects_empty_trace(tmp_path):
    trace = _write_trace(tmp_path / "trace.jsonl", [])
    with pytest.raises(RuntimeError):
        interbench.sweep_tuned(trace, _make_tables())


def test_sweep_rejects_request_count_mismatch(tmp_path):
    trace = _write_trace(tmp_path / "trace.jsonl", [4096, 1024])
    lines = trace.read_text(encoding="utf-8").splitlines()
    lines[0] = json.dumps({**json.loads(lines[0]), "n_requests": 3})
    trace.write_text("\n".join(lines) + "\n", encoding="utf-8")
    with pytest.raises(RuntimeError):
        interbench.sweep_tuned(trace, _make_tables())


def test_reverse_amplification_requires_engine(monkeypatch):
    monkeypatch.setattr(interbench, "_engine", None)
    with pytest.raises(RuntimeError):
        interbench.measure_reverse_amplification(1, 1)


def _stub_block_file(monkeypatch, block, tmp_path):
    # _block_source_file 命中 _BLOCK_FILES 缓存即复用，替身测量不真读块
    # 文件内容，注入 stub 路径避免用例写真块
    path = tmp_path / f"block-{block}.bin"
    path.write_bytes(b"\0")
    monkeypatch.setitem(interbench._BLOCK_FILES, block, path)
    return path


def test_reverse_probe_path_unchanged():
    # R146：REVERSE_PROBE_PATH 固定一条与 T1 行同口径的路径不随对测负载更换；
    # tcp 部署适配下取 dram（cudaMemcpy DMA，CPU 占用极小）——回环 TCP 压
    # decode 同核任何并发都超闸门（D31），nvme-direct 需 cuFile/GDS 装置（D38）
    assert interbench.REVERSE_PROBE_PATH == "dram"


def test_reverse_load_same_source_as_t1_row():
    # R146：对测负载与 T1 nvme-direct 行同源——同一测量函数对象，无复制实现
    assert interbench._cufile_measure is fetchbench.measure_cufile_direct


def test_transfer_once_nvme_direct_uses_t1_measure(monkeypatch, tmp_path):
    # R146：nvme-direct 分支经 T1 行测量函数产生传输负载（D250 签名），
    # 预热一轮后计单轮耗时
    block = 1 * 1024 * 1024
    calls = []

    def fake_measure(segment_file, block_bytes, reps):
        calls.append((Path(segment_file), block_bytes, reps))
        return [0.25]

    _stub_block_file(monkeypatch, block, tmp_path)
    monkeypatch.setattr(interbench, "_cufile_measure", fake_measure)
    elapsed = interbench._transfer_once("nvme-direct", 1)
    assert elapsed == 0.25
    assert len(calls) == 1
    assert calls[0][0].is_file()
    assert calls[0][1] == block
    assert calls[0][2] == interbench._REVERSE_READ_REPS


def test_transfer_once_nvme_direct_failure_propagates(monkeypatch, tmp_path):
    # R146：cuFile 装载失败或装置缺失时对测失败向上传播，不静默降级
    def failing_measure(segment_file, block_bytes, reps):
        raise RuntimeError("libcufile 不可加载")

    _stub_block_file(monkeypatch, 1 * 1024 * 1024, tmp_path)
    monkeypatch.setattr(interbench, "_cufile_measure", failing_measure)
    with pytest.raises(RuntimeError, match="libcufile"):
        interbench._transfer_once("nvme-direct", 1)


def test_decode_step_under_transfers_uses_dram_copy(monkeypatch):
    # R146：反向在飞块负载经 _transfer_once(REVERSE_PROBE_PATH, ...) 走当前
    # 口径传输函数（dram cudaMemcpy），块字节与反向对测块一致
    calls = []

    def fake_dram_copy(block_bytes):
        calls.append(block_bytes)
        return 1e-3

    class FakeEngine:
        def decode_batch(self, batch, prompt_tokens):
            return 5e-5

    monkeypatch.setattr(interbench, "_dram_copy_s", fake_dram_copy)
    monkeypatch.setattr(interbench, "_engine", FakeEngine())
    ratio = interbench.measure_reverse_amplification(1, 1)
    assert ratio == pytest.approx(1.0)
    assert calls
    assert set(calls) == {interbench._INFIGHT_BLOCK_MIB * 1024 * 1024}
