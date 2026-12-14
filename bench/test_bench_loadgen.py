"""负载台的端到端就绪门禁与失败计数自测（不依赖 GPU 与真实 vLLM）。

覆盖 recheck 冒烟守恒缺口（发送 189 完成 174、发送 30 完成 15）的根因：副本
重启窗口内网关把上游摘除，最早一批请求收到 503 no healthy upstream；引擎
/health 已 200 时这段窗口通常还没走完。用本地假网关复现摘除窗口，验证门禁
等到通路恢复、失败请求按来源归类、request_done 落失败原因。

模块加载口径同 test_bench_recheck.py：config/record/overlap_groups 以别名进
sys.modules，运行阶段临时覆盖原名，fixture 退出即还原。
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest

_BENCH_DIR = Path(__file__).resolve().parent
_BENCH_ALIASES = (
    "bench_loadgen_config",
    "bench_loadgen_record",
    "bench_loadgen_overlap_groups",
    "bench_loadgen_loadgen",
)


def _load_bench_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _BENCH_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def loadgen():
    saved = {
        name: sys.modules.get(name) for name in ("config", "record", "overlap_groups")
    }
    bench_config = _load_bench_module("bench_loadgen_config", "config.py")
    sys.modules["config"] = bench_config
    try:
        bench_record = _load_bench_module("bench_loadgen_record", "record.py")
        sys.modules["record"] = bench_record
        bench_overlap = _load_bench_module(
            "bench_loadgen_overlap_groups", "overlap_groups.py"
        )
        sys.modules["overlap_groups"] = bench_overlap
        yield _load_bench_module("bench_loadgen_loadgen", "loadgen.py")
    finally:
        for name in _BENCH_ALIASES:
            sys.modules.pop(name, None)
        for name, module in saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


def _serve(statuses: list[int], fallback: int = 200):
    """本地假网关：按序返回给定状态码，用尽后按 fallback 返回。

    返回 (server, hits)，hits 记录实际收到的路径，便于断言门禁的轮询次数。
    """
    hits: list[str] = []
    state = {"index": 0}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            hits.append(self.path)
            index = state["index"]
            state["index"] += 1
            code = statuses[index] if index < len(statuses) else fallback
            body = (
                b'{"data":[]}'
                if code < 400
                else b'{"error":{"message":"no healthy upstream"}}'
            )
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):  # 静默测试流量
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, hits


def _stop(server):
    server.shutdown()
    server.server_close()


# ---- 根因复现：网关摘除窗口内开跑，门禁等到通路恢复 ----


def test_wait_gateway_ready_waits_out_no_healthy_window(loadgen):
    server, hits = _serve([503, 503, 503], fallback=200)
    try:
        endpoint = f"http://127.0.0.1:{server.server_address[1]}"
        loadgen.wait_gateway_ready(endpoint, timeout_s=10.0, interval_s=0.01)
    finally:
        _stop(server)
    assert hits == [loadgen.GATEWAY_READY_PATH] * 4
    assert len(hits) == 4


def test_wait_gateway_ready_timeout_reports_last_status(loadgen):
    server, _ = _serve([503], fallback=503)
    try:
        endpoint = f"http://127.0.0.1:{server.server_address[1]}"
        with pytest.raises(loadgen.GatewayError) as excinfo:
            loadgen.wait_gateway_ready(endpoint, timeout_s=0.05, interval_s=0.01)
    finally:
        _stop(server)
    message = str(excinfo.value)
    assert "HTTP 503" in message
    assert loadgen.GATEWAY_READY_PATH in message


# ---- 失败请求归类：守恒缺口必须能指明来源 ----


@pytest.mark.parametrize(
    ("error", "cause"),
    [
        (
            'RuntimeError: HTTP 503: b\'{"error":{"message":"no healthy upstream"}}\'',
            "gateway_no_healthy_upstream",
        ),
        ("RuntimeError: HTTP 400: b'bad request'", "http_error"),
        ("httpx.ConnectError: [Errno 111] Connection refused", "connect_error"),
        ("httpx.ReadTimeout: timed out", "timeout"),
        ("RuntimeError: boom", "other"),
        (None, "unknown"),
    ],
)
def test_failure_cause_classifies_errors(loadgen, error, cause):
    assert loadgen._failure_cause({"error": error}) == cause


def test_summarize_counts_failed_by_cause(loadgen):
    requests = [{"n_input": 10}, {"n_input": 20}, {"n_input": 30}]
    results = [
        {
            "request_id": "req-0",
            "n_input": 10,
            "ttft_ms": 100.0,
            "output_tokens": 4,
            "cached_tokens": None,
            "completed": True,
            "error": None,
        },
        {
            "request_id": "req-1",
            "n_input": 20,
            "ttft_ms": None,
            "output_tokens": 0,
            "cached_tokens": None,
            "completed": False,
            "error": 'RuntimeError: HTTP 503: b\'{"error":{"message":"no healthy upstream"}}\'',
        },
        {
            "request_id": "req-2",
            "n_input": 30,
            "ttft_ms": None,
            "output_tokens": 0,
            "cached_tokens": None,
            "completed": False,
            "error": "httpx.ConnectError: [Errno 111] Connection refused",
        },
    ]
    metrics = loadgen._summarize({}, requests, results, "native")
    assert metrics["n_planned"] == 3
    assert metrics["n_completed"] == 1
    assert metrics["n_failed"] == 2
    assert metrics["n_failed_by_cause"] == {
        "gateway_no_healthy_upstream": 1,
        "connect_error": 1,
    }


# ---- fetch_bytes 从 connector 账本聚合：不依赖存储层 ready 标志 ----


def _write_ledger(path: Path, events: list[dict]) -> Path:
    path.write_text(
        "\n".join(json.dumps(event, ensure_ascii=False) for event in events) + "\n",
        encoding="utf-8",
    )
    return path


def _completed_results(*request_ids: str) -> list[dict]:
    return [
        {
            "request_id": request_id,
            "n_input": 10,
            "ttft_ms": 1.0,
            "output_tokens": 1,
            "cached_tokens": None,
            "completed": True,
            "error": None,
        }
        for request_id in request_ids
    ]


def test_round_ledger_path_prefers_round_dir_then_env(loadgen, tmp_path, monkeypatch):
    round_dir = tmp_path / "round"
    round_dir.mkdir()
    env_ledger = tmp_path / "a1" / "connector_ledger.jsonl"
    monkeypatch.setenv(loadgen.config.ENV_REQUEST_LEDGER, str(env_ledger))

    assert loadgen._round_ledger_path(round_dir) == env_ledger

    (round_dir / "connector_ledger.jsonl").write_text("", encoding="utf-8")
    assert loadgen._round_ledger_path(round_dir) == round_dir / "connector_ledger.jsonl"


def test_summarize_fetch_bytes_aggregates_successful_done(loadgen, tmp_path):
    ledger = _write_ledger(
        tmp_path / "connector_ledger.jsonl",
        [
            # warmup 段先写成功，正式段后写成功：按最后一次 done 取数。
            {
                "event": "done",
                "request_id": "cmpl-req-0-0-hash0",
                "completed": 2,
                "failed": 0,
                "bytes": 40,
                "result": "ok",
            },
            {"event": "admission", "request_id": "cmpl-req-0-0-hash0"},
            {
                "event": "done",
                "request_id": "cmpl-req-0-0-hash0",
                "completed": 2,
                "failed": 0,
                "bytes": 100,
                "result": "ok",
            },
            {
                "event": "done",
                "request_id": "cmpl-req-1-0-hash1",
                "completed": 0,
                "failed": 4,
                "bytes": 50,
                "result": "failed",
            },
            {"event": "abort", "request_id": "cmpl-req-1-0-hash1", "bytes": 50},
            # 非本轮请求不计数。
            {
                "event": "done",
                "request_id": "cmpl-other1-000099-0-hash2",
                "completed": 5,
                "failed": 0,
                "bytes": 999,
                "result": "ok",
            },
        ],
    )
    metrics = loadgen._summarize(
        {},
        [{"n_input": 10}, {"n_input": 10}],
        _completed_results("req-0", "req-1"),
        "kvferry",
        ledger,
    )
    assert metrics["fetch_bytes"] == 100
    assert metrics["fetch_bytes_collected"] is True
    assert metrics["fetch_bytes_note"] is None


def test_summarize_fetch_bytes_missing_ledger_is_uncollected(loadgen, tmp_path):
    metrics = loadgen._summarize(
        {},
        [{"n_input": 10}],
        _completed_results("req-0"),
        "kvferry",
        tmp_path / "missing.jsonl",
    )
    assert metrics["fetch_bytes"] is None
    assert metrics["fetch_bytes_collected"] is False
    assert metrics["fetch_bytes_note"] == "账本缺失或为空"


def test_summarize_fetch_bytes_empty_ledger_is_uncollected(loadgen, tmp_path):
    ledger = _write_ledger(tmp_path / "connector_ledger.jsonl", [])
    # _write_ledger 空列表会写一个空行，等价于空账本。
    metrics = loadgen._summarize(
        {}, [{"n_input": 10}], _completed_results("req-0"), "kvferry", ledger
    )
    assert metrics["fetch_bytes"] is None
    assert metrics["fetch_bytes_collected"] is False
    assert metrics["fetch_bytes_note"] == "账本缺失或为空"


def test_summarize_fetch_bytes_window_excludes_warmup_events(loadgen, tmp_path):
    ledger = _write_ledger(
        tmp_path / "connector_ledger.jsonl",
        [
            # 预热段请求 ID 与本轮不同（引擎为每次 API 请求生成新后缀），
            # 仅靠 request_id 前缀会重复计数，时间窗负责排除。
            {
                "t_ms": 10,
                "event": "done",
                "request_id": "cmpl-req-0-0-warmup",
                "completed": 2,
                "failed": 0,
                "bytes": 40,
                "result": "ok",
            },
            {
                "t_ms": 100,
                "event": "done",
                "request_id": "cmpl-req-0-0-round",
                "completed": 2,
                "failed": 0,
                "bytes": 100,
                "result": "ok",
            },
        ],
    )
    metrics = loadgen._summarize(
        {},
        [{"n_input": 10}],
        _completed_results("req-0"),
        "kvferry",
        ledger,
        (90, 200),
    )
    assert metrics["fetch_bytes"] == 100


def test_summarize_fetch_bytes_only_counts_success(loadgen, tmp_path):
    ledger = _write_ledger(
        tmp_path / "connector_ledger.jsonl",
        [
            # 同一请求先成功、后失败：最后一次生命周期失败，成功字节不计。
            {
                "event": "done",
                "request_id": "cmpl-req-0-0-hash0",
                "completed": 2,
                "failed": 0,
                "bytes": 40,
                "result": "ok",
            },
            {
                "event": "done",
                "request_id": "cmpl-req-0-0-hash0",
                "completed": 0,
                "failed": 2,
                "bytes": 40,
                "result": "failed",
            },
            # partial 不是成功完成，不计入。
            {
                "event": "done",
                "request_id": "cmpl-req-1-0-hash1",
                "completed": 1,
                "failed": 3,
                "bytes": 80,
                "result": "partial",
            },
        ],
    )
    metrics = loadgen._summarize(
        {},
        [{"n_input": 10}, {"n_input": 10}],
        _completed_results("req-0", "req-1"),
        "kvferry",
        ledger,
    )
    assert metrics["fetch_bytes"] == 0
    assert metrics["fetch_bytes_collected"] is True
    assert metrics["fetch_bytes_note"] == "账本无成功取回记录"


def test_summarize_non_storage_group_keeps_no_fetch_note(loadgen, tmp_path):
    ledger = _write_ledger(
        tmp_path / "connector_ledger.jsonl",
        [
            {
                "event": "done",
                "request_id": "cmpl-req-0-0-hash0",
                "completed": 2,
                "failed": 0,
                "bytes": 100,
                "result": "ok",
            }
        ],
    )
    metrics = loadgen._summarize(
        {}, [{"n_input": 10}], _completed_results("req-0"), "native", ledger
    )
    assert metrics["fetch_bytes"] is None
    assert metrics["fetch_bytes_collected"] is False
    assert metrics["fetch_bytes_note"] == "该组不计取回字节"


# ---- 失败请求逐条落盘：request_done 带 completed 与 error ----


class _BoomClient:
    def stream(self, *args, **kwargs):
        raise RuntimeError('HTTP 503: b\'{"error":{"message":"no healthy upstream"}}\'')


def test_send_one_logs_failure_reason(loadgen, tmp_path):
    spec = SimpleNamespace(
        group="kvferry",
        group_params={},
        tier="S",
        max_output_tokens=4,
        gateway="http://127.0.0.1:9000",
    )
    request = {"session": 1, "n_input": 3, "text": "hello"}
    log_path = tmp_path / loadgen.ROUND_LOG_NAME
    logger = loadgen.RoundLogger(log_path, {"round": "hot-1", "group": "kvferry"})
    result = asyncio.run(
        loadgen._send_one(_BoomClient(), spec, request, "hot1-000000", logger, None)
    )
    logger.close()
    assert result["completed"] is False
    assert "no healthy upstream" in result["error"]
    assert result["ttft_ms"] is None
    events = [
        json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines()
    ]
    assert len(events) == 1
    assert events[0]["event"] == "request_done"
    assert events[0]["request_id"] == "hot1-000000"
    assert events[0]["completed"] is False
    assert "no healthy upstream" in events[0]["error"]


# ---- 写块通路七键装配（D143）：extra 携带保存键集，口径四项经 env 注入 ----


def _save_endpoints_env(loadgen, monkeypatch):
    monkeypatch.setenv(loadgen.config.ENV_STORAGE_ENDPOINT, "127.0.0.1:9100")
    monkeypatch.setenv(loadgen.config.ENV_DECISION_ENDPOINT, "127.0.0.1:9200")
    monkeypatch.setenv(loadgen.config.ENV_KV_SPEC_BLOCK_BYTES, "2359296")


def test_kvferry_transfer_extra_carries_save_keys(loadgen, monkeypatch):
    # kvferry 组 extra 在端点之外携带保存七键（D143），口径四项取 env 注入
    # 实际值；kvferry 组不带 force_action（D125 对照力）。
    _save_endpoints_env(loadgen, monkeypatch)
    monkeypatch.setenv(loadgen.config.ENV_KV_SPEC_BYTES_PER_TOKEN, "147456")
    extra = loadgen._kvferry_connector_transfer("kvferry", tier="S")[
        "kv_connector_extra_config"
    ]
    assert set(extra) == {
        "storage_addr",
        "decision_addr",
        "model_identity",
        "put_kv_enabled",
        "kv_spec_block_bytes",
        "kv_spec_precision",
        "kv_spec_bytes_per_token",
        "kv_spec_alignment_pad",
        "put_kv_concurrency",
        "put_kv_timeout_ms",
        "recv_buffer_mib",
        # 非连续命中开关（D275）：挂 connector 的组全量显式注入，kvferry
        # 主干显式关（扩展包缺省 true 不作依赖，防静默翻转主干口径）。
        "non_contiguous_hit_enabled",
    }
    assert extra["recv_buffer_mib"] == 2048
    assert extra["kv_spec_block_bytes"] == 2359296
    assert extra["kv_spec_bytes_per_token"] == 147456
    assert extra["non_contiguous_hit_enabled"] is False


def test_kvferry_transfer_save_keys_default_shape(loadgen, monkeypatch):
    # 只注入块字节时其余按档位表缺省：bytes_per_token 与精度取当档表值，
    # extra 恒带 bytes_per_token 键（缺省值唯一来源 KV_SPEC_BY_TIER）。
    _save_endpoints_env(loadgen, monkeypatch)
    extra = loadgen._kvferry_connector_transfer("kvferry", tier="S")[
        "kv_connector_extra_config"
    ]
    assert extra["put_kv_enabled"] is True
    assert extra["kv_spec_precision"] == "fp16"
    assert extra["kv_spec_alignment_pad"] == 0
    assert extra["put_kv_concurrency"] == 2
    assert extra["put_kv_timeout_ms"] == 5000
    assert extra["kv_spec_bytes_per_token"] == 114688


def test_kvferry_transfer_defaults_from_tier_table(loadgen, monkeypatch):
    # 块字节无显式 env 时按当档档位表值注入（S 档 7340032），不降级、不缺键。
    monkeypatch.setenv(loadgen.config.ENV_STORAGE_ENDPOINT, "127.0.0.1:9100")
    monkeypatch.setenv(loadgen.config.ENV_DECISION_ENDPOINT, "127.0.0.1:9200")
    monkeypatch.delenv(loadgen.config.ENV_KV_SPEC_BLOCK_BYTES, raising=False)
    extra = loadgen._kvferry_connector_transfer("kvferry", tier="S")[
        "kv_connector_extra_config"
    ]
    assert extra["kv_spec_block_bytes"] == 7340032
    assert extra["kv_spec_bytes_per_token"] == 114688


def test_force_group_transfer_extra_also_carries_save_keys(loadgen, monkeypatch):
    # 三组共用同一装配路径：fetch-all 组 extra 带保存七键与 force_action
    # （D125），写块开销对三组同等生效。
    _save_endpoints_env(loadgen, monkeypatch)
    extra = loadgen._kvferry_connector_transfer("fetch-all", tier="S")[
        "kv_connector_extra_config"
    ]
    assert extra["force_action"] == 1
    assert extra["kv_spec_block_bytes"] == 2359296
    assert extra["put_kv_concurrency"] == 2


# ---- 压力判定：queue_len 采样缺失不再作废整轮（P12） ----


def test_judge_pressure_all_queue_len_missing_is_process_check(loadgen):
    samples = [
        {"t_rel_s": 0.0, "queue_len": None},
        {"t_rel_s": 1.0, "queue_len": None},
    ]
    result = loadgen.judge_pressure(samples, "high")
    assert result["ok"] is True
    assert result["reason"] is None
    assert result["process_check"] == "队列长度未采集"
    assert result["missing_samples"] == 2
    assert "busy_ratio" not in result


def test_judge_pressure_filters_missing_samples(loadgen):
    samples = [
        {"t_rel_s": 0.0, "queue_len": 1.0},
        {"t_rel_s": 1.0, "queue_len": None},
        {"t_rel_s": 2.0, "queue_len": 0.0},
    ]
    result = loadgen.judge_pressure(samples, "low")
    assert result["missing_samples"] == 1
    assert result["busy_ratio"] == 0.5
    assert result["window_samples"] == 3
    assert result["process_check"] == "队列长度部分未采集"


def test_judge_pressure_compressed_slice_marks_process_check(loadgen):
    # 短切片（70 秒）末尾排空使非空占比 92.8%，但连续非空 60 秒，高压档按
    # 连续积压判过，占比只作过程检查（P12 实因）。
    samples = [
        {"t_rel_s": float(i), "queue_len": 0.0 if 5 <= i <= 9 else 5.0}
        for i in range(71)
    ]
    result = loadgen.judge_pressure(samples, "high")
    assert result["ok"] is True
    assert result["reason"] is None
    assert result["busy_ratio"] < loadgen.config.HIGH_LOAD_MIN_BUSY_RATIO
    assert result["max_backlog_s"] >= loadgen.config.HIGH_LOAD_MIN_BACKLOG_S
    assert "压缩切片" in result["process_check"]


def test_judge_pressure_without_missing_keeps_existing_shape(loadgen):
    samples = [
        {"t_rel_s": 0.0, "queue_len": 1.0},
        {"t_rel_s": 1.0, "queue_len": 1.0},
    ]
    result = loadgen.judge_pressure(samples, "high")
    assert result["missing_samples"] == 0
    assert "process_check" not in result
    assert result["busy_ratio"] == 1.0


def test_engine_env_injects_request_ledger(loadgen, monkeypatch):
    monkeypatch.delenv("KVFERRY_CONNECTOR_REQUEST_LEDGER", raising=False)
    env = loadgen._engine_env("S", "kvferry", ledger_path="/tmp/ledger.jsonl")
    assert env["KVFERRY_CONNECTOR_REQUEST_LEDGER"] == "/tmp/ledger.jsonl"
    quiet = loadgen._engine_env("S", "kvferry")
    assert "KVFERRY_CONNECTOR_REQUEST_LEDGER" not in quiet


# ---- 组态名与基组名解析（D232）：查表口径统一按基组名 ----


def test_base_group_of_resolves_config_names(loadgen):
    assert loadgen.base_group_of("kvferry-cold") == "kvferry"
    assert loadgen.base_group_of("sticky-static-warm") == "sticky-static"
    assert loadgen.base_group_of("no-layered-cold") == "no-layered"


def test_base_group_of_passes_base_groups_through(loadgen):
    # recheck/layered_check 编排直传基组名：校验后原样返回，不切后缀。
    assert loadgen.base_group_of("kvferry") == "kvferry"
    assert loadgen.base_group_of("fetch-all") == "fetch-all"


def test_base_group_of_rejects_unknown_names(loadgen):
    with pytest.raises(ValueError):
        loadgen.base_group_of("bogus")
    with pytest.raises(ValueError):
        loadgen.base_group_of("sticky-bogus-cold")


def test_probe_component_endpoints_resolves_config_name(loadgen, monkeypatch):
    # 组态名 spec.group（D232）经 base_group_of 解析出基组名后查依赖表：
    # kvferry-cold 按 kvferry 的依赖组件探活；native-cold 无依赖不探。
    calls = []

    def fake_probe(endpoint, env_name, label):
        calls.append((env_name, label))
        return endpoint

    monkeypatch.setattr(loadgen.config, "probe_grpc_endpoint", fake_probe)
    monkeypatch.setenv(loadgen.config.ENV_STORAGE_ENDPOINT, "127.0.0.1:9100")
    monkeypatch.setenv(loadgen.config.ENV_DECISION_ENDPOINT, "127.0.0.1:9200")
    loadgen._probe_component_endpoints(loadgen.base_group_of("kvferry-cold"))
    assert calls == [
        (loadgen.config.ENV_STORAGE_ENDPOINT, "KVFerry 存储节点"),
        (loadgen.config.ENV_DECISION_ENDPOINT, "决策服务"),
    ]
    calls.clear()
    loadgen._probe_component_endpoints(loadgen.base_group_of("native-cold"))
    assert calls == []


@pytest.mark.parametrize(
    "config_name",
    [
        "kvferry-cold",
        "overlap-warm",
        "layered-cold",
        "serial-warm",
        "sticky-static-cold",
    ],
)
def test_storage_config_names_resolve_into_storage_groups(loadgen, config_name):
    assert loadgen.base_group_of(config_name) in loadgen.config.STORAGE_GROUPS


@pytest.mark.parametrize(
    "config_name", ["kvferry-cold", "overlap-warm", "layered-cold"]
)
def test_summarize_storage_config_names_collect_fetch_bytes(
    loadgen, tmp_path, config_name
):
    ledger = _write_ledger(
        tmp_path / "connector_ledger.jsonl",
        [
            {
                "event": "done",
                "request_id": "cmpl-req-0-0-hash0",
                "completed": 2,
                "failed": 0,
                "bytes": 100,
                "result": "ok",
            }
        ],
    )
    metrics = loadgen._summarize(
        {},
        [{"n_input": 10}],
        _completed_results("req-0"),
        loadgen.base_group_of(config_name),
        ledger,
    )
    assert metrics["fetch_bytes"] == 100
    assert metrics["fetch_bytes_collected"] is True


def test_summarize_native_config_name_keeps_no_fetch(loadgen, tmp_path):
    ledger = _write_ledger(
        tmp_path / "connector_ledger.jsonl",
        [
            {
                "event": "done",
                "request_id": "cmpl-req-0-0-hash0",
                "completed": 2,
                "failed": 0,
                "bytes": 100,
                "result": "ok",
            }
        ],
    )
    metrics = loadgen._summarize(
        {},
        [{"n_input": 10}],
        _completed_results("req-0"),
        loadgen.base_group_of("native-cold"),
        ledger,
    )
    assert metrics["fetch_bytes"] is None
    assert metrics["fetch_bytes_collected"] is False
    assert metrics["fetch_bytes_note"] == "该组不计取回字节"


class _HeaderCaptureClient:
    def __init__(self):
        self.headers = None

    def stream(self, *args, **kwargs):
        self.headers = kwargs.get("headers")
        raise RuntimeError("capture after headers")


def test_send_one_group_header_carries_config_name(loadgen, tmp_path):
    # 组别头（D232）发组态名：轮次组态随请求标识，网关不消费该头，不参与路由。
    spec = SimpleNamespace(
        group="kvferry-cold",
        group_params={},
        tier="S",
        max_output_tokens=4,
        gateway="http://127.0.0.1:9000",
    )
    request = {"session": 1, "n_input": 3, "text": "hello"}
    log_path = tmp_path / loadgen.ROUND_LOG_NAME
    logger = loadgen.RoundLogger(log_path, {"round": "cold-1", "group": "kvferry-cold"})
    client = _HeaderCaptureClient()
    result = asyncio.run(
        loadgen._send_one(client, spec, request, "cold1-000000", logger, None)
    )
    logger.close()
    assert client.headers["X-KVFerry-Group"] == "kvferry-cold"
    assert client.headers["X-Request-Id"] == "cold1-000000"
    assert result["error"] is not None


def test_send_one_carries_gateway_bearer(loadgen, tmp_path, monkeypatch):
    # 网关入口鉴权（D314）：负载请求带 Authorization: Bearer <gateway token>。
    monkeypatch.setenv(loadgen.config.ENV_GATEWAY_TOKEN, "gateway-secret")
    spec = SimpleNamespace(
        group="kvferry-cold",
        group_params={},
        tier="S",
        max_output_tokens=4,
        gateway="http://127.0.0.1:9000",
    )
    request = {"session": 1, "n_input": 3, "text": "hello"}
    logger = loadgen.RoundLogger(
        tmp_path / loadgen.ROUND_LOG_NAME, {"round": "cold-1", "group": "kvferry-cold"}
    )
    client = _HeaderCaptureClient()
    asyncio.run(loadgen._send_one(client, spec, request, "cold1-000000", logger, None))
    logger.close()
    assert client.headers["Authorization"] == "Bearer gateway-secret"


def test_wait_gateway_ready_carries_gateway_bearer(loadgen, monkeypatch):
    # 端到端门禁走代理路径（D314）：/v1/models 同样要求 Bearer token。
    headers: list[str | None] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            headers.append(self.headers.get("Authorization"))
            body = b'{"data":[]}'
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv(loadgen.config.ENV_GATEWAY_TOKEN, "gateway-secret")
    try:
        endpoint = f"http://127.0.0.1:{server.server_address[1]}"
        loadgen.wait_gateway_ready(endpoint, timeout_s=2.0, interval_s=0.01)
    finally:
        _stop(server)
    assert headers == ["Bearer gateway-secret"]

def test_reset_storage_carries_storage_bearer(loadgen, monkeypatch):
    # 存储管理端点始终要求 token（D316）：复位请求带 storage token。
    headers: list[str | None] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802
            headers.append(self.headers.get("Authorization"))
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv(loadgen.config.ENV_STORAGE_TOKEN, "storage-secret")
    try:
        endpoint = f"http://127.0.0.1:{server.server_address[1]}"
        loadgen.reset_storage(endpoint)
    finally:
        _stop(server)
    assert headers == ["Bearer storage-secret"]


# ---- 组内对账（D10）：请求数与首轮精确相等，P50 与组内有效轮中位数比 ----


def _write_peer_round(loadgen, monkeypatch, tmp_path, rep: int, p50: float) -> None:
    config, record = loadgen.config, loadgen.record
    monkeypatch.setenv(config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.setenv(config.ENV_RECHECK_STAGE, "prod")
    run_dir = config.round_dir(
        "M", "kvferry-warm", "p50-lenmid-high", "warm", rep, "prod"
    )
    record.init_round_tables(run_dir)
    record.write_run_meta(
        run_dir,
        {
            "group": "kvferry-warm",
            "cell": "p50-lenmid-high",
            "mode": "warm",
            "rep": rep,
            "metrics": {
                "n_completed": 6,
                "input_tokens": 60,
                "output_tokens": 12,
                "ttft_p50_ms": p50,
            },
            "validity": {"valid": True},
        },
    )


def test_judge_reconciliation_group_median_scope(loadgen, tmp_path, monkeypatch):
    # 组内两轮既有有效轮（p50 100 与 120），当轮 110 落中位附近 → 通过。
    for rep, p50 in ((1, 100.0), (2, 120.0)):
        _write_peer_round(loadgen, monkeypatch, tmp_path, rep, p50)
    metrics = {
        "n_completed": 6,
        "input_tokens": 60,
        "output_tokens": 12,
        "ttft_p50_ms": 110.0,
    }
    judge = loadgen.judge_reconciliation(
        "M", "kvferry-warm", "p50-lenmid-high", "warm", 3, metrics
    )
    assert judge["ok"] is True
    assert judge["peer_rounds"] == 2

    # 请求数与首轮不相等 → 对账不通过，超限轮单独作废。
    bad = {"n_completed": 5, "input_tokens": 60, "output_tokens": 12, "ttft_p50_ms": 110.0}
    judge = loadgen.judge_reconciliation(
        "M", "kvferry-warm", "p50-lenmid-high", "warm", 3, bad
    )
    assert judge["ok"] is False
    assert judge["checks"]["n_completed"]["equal"] is False

    # 当轮 P50 偏离组内中位数（120）超过 10% → 对账不通过。
    far = {"n_completed": 6, "input_tokens": 60, "output_tokens": 12, "ttft_p50_ms": 150.0}
    judge = loadgen.judge_reconciliation(
        "M", "kvferry-warm", "p50-lenmid-high", "warm", 3, far
    )
    assert judge["ok"] is False
    assert judge["checks"]["ttft_p50"]["deviation"] > 0.10


def test_judge_reconciliation_without_peers_skips(loadgen):
    # 组内无既有有效轮时跳过对账。
    judge = loadgen.judge_reconciliation(
        "M", "kvferry-warm", "p50-lenmid-high", "warm", 1, {"n_completed": 6}
    )
    assert judge["ok"] is True
    assert judge["peer_rounds"] == 0


# ---- 决策分布观察（D258 轮级输入）：轮级只记录分布，极值判定在格级 ----


def test_judge_decision_distribution_extremes(loadgen, tmp_path):
    # 轮级观察恒不判作废（ok 恒 True）：非决策组态与调试臂不观察。
    assert loadgen.judge_decision_distribution("native-cold", None)["ok"] is True
    bypass = loadgen.judge_decision_distribution("fetch-all-cold", None)
    assert bypass["ok"] is True and bypass["note"]

    # 决策记录缺失或无行不观察，记 note。
    judge = loadgen.judge_decision_distribution("kvferry-warm", None)
    assert judge["ok"] is True and judge["retrieve_ratio"] is None

    path = tmp_path / "decision.jsonl"
    # 混合分布：记录占比，不参与轮次作废。
    path.write_text(
        "\n".join(
            json.dumps(row)
            for row in (
                {"request_id": "warm1-000000", "action": "retrieve"},
                {"request_id": "warm1-000001", "action": "recompute"},
            )
        )
        + "\n",
        encoding="utf-8",
    )
    judge = loadgen.judge_decision_distribution("kvferry-warm", path)
    assert judge["ok"] is True
    assert judge["retrieve_ratio"] == 0.5

    # 全部取回：轮级只记录占比为 1，不作废（格级断言汇总后判）。
    path.write_text(
        json.dumps({"request_id": "warm1-000000", "action": "retrieve"}) + "\n",
        encoding="utf-8",
    )
    judge = loadgen.judge_decision_distribution("kvferry-warm", path)
    assert judge["ok"] is True and judge["retrieve_ratio"] == 1.0

    # 全部重算（冷态首轮存储空为合法状态）：轮级只记录占比为 0。
    path.write_text(
        json.dumps({"request_id": "warm1-000000", "action": "recompute"}) + "\n",
        encoding="utf-8",
    )
    judge = loadgen.judge_decision_distribution("kvferry-warm", path)
    assert judge["ok"] is True and judge["retrieve_ratio"] == 0.0


# ---- 新指标：TTFT P99、固定窗口完成请求数（D259）与重算 token 数 ----


def test_summarize_new_metrics_p99_goodput_recompute(loadgen, tmp_path):
    requests = [{"n_input": 10}, {"n_input": 20}, {"n_input": 30}]
    results = [
        {
            "request_id": "cold1-000000",
            "n_input": 10,
            "ttft_ms": 100.0,
            "output_tokens": 4,
            "cached_tokens": None,
            "completed": True,
            "error": None,
            "t_send_mono": 10.0,
            "t_done_mono": 15.0,
        },
        {
            "request_id": "cold1-000001",
            "n_input": 20,
            "ttft_ms": 200.0,
            "output_tokens": 4,
            "cached_tokens": None,
            "completed": True,
            "error": None,
            "t_send_mono": 20.0,
            "t_done_mono": 40.0,
        },
        {
            "request_id": "cold1-000002",
            "n_input": 30,
            "ttft_ms": None,
            "output_tokens": 0,
            "cached_tokens": None,
            "completed": False,
            "error": "httpx.ReadTimeout: timed out",
            "t_send_mono": 30.0,
            "t_done_mono": None,
        },
    ]
    decision = tmp_path / "decision.jsonl"
    decision.write_text(
        "\n".join(
            json.dumps(row)
            for row in (
                {"request_id": "cold1-000000", "action": "retrieve"},
                {"request_id": "cold1-000001", "action": "recompute"},
                {"request_id": "cold1-000002", "action": "recompute"},
            )
        )
        + "\n",
        encoding="utf-8",
    )
    metrics = loadgen._summarize(
        {}, requests, results, "kvferry", decision_path=decision
    )
    # P99 按 TTFT 序列 [100, 200] 线性插值得 199。
    assert metrics["ttft_p99_ms"] == pytest.approx(199.0)
    # 窗口自首个请求发车（10.0）起算 GOODPUT_WINDOW_S，两个完成时刻落窗内；
    # 超时请求不计。
    assert metrics["goodput_window_s"] == loadgen.config.GOODPUT_WINDOW_S
    assert metrics["goodput_window_completed"] == 2
    # 重算 token = 20（recompute）+ 30（超时请求决策也是重算）= 50。
    assert metrics["recompute_tokens"] == 50

    # 非决策组态不采集重算 token，窗口计数照常。
    metrics = loadgen._summarize({}, requests, results, "native")
    assert metrics["recompute_tokens"] is None
    assert metrics["goodput_window_completed"] == 2


# ---- 格级决策分布断言（D258）：run 收齐轮后按格汇总判定 ----


def test_build_decision_distribution_verdict_group_level(
    loadgen, tmp_path, monkeypatch
):
    config, record = loadgen.config, loadgen.record
    monkeypatch.setenv(config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.setenv(config.ENV_RECHECK_STAGE, "prod")
    sys.modules.setdefault("loadgen", loadgen)
    run = _load_bench_module("bench_loadgen_run", "run.py")

    def _write_round(rep: int, actions: list[str]) -> None:
        run_dir = config.round_dir(
            "S", "kvferry-warm", "p50-lenmid-low", "warm", rep, "prod"
        )
        record.init_round_tables(run_dir)
        record.write_run_meta(
            run_dir,
            {
                "group": "kvferry-warm",
                "cell": "p50-lenmid-low",
                "mode": "warm",
                "rep": rep,
                "metrics": {"n_completed": 6, "ttft_p50_ms": 10.0},
                "validity": {"valid": True},
            },
        )
        with open(run_dir / "decision.jsonl", "w", encoding="utf-8") as handle:
            for index, action in enumerate(actions):
                handle.write(
                    json.dumps({"request_id": f"warm{rep}-{index:06d}", "action": action})
                    + "\n"
                )

    # 两轮混合分布：2 retrieve + 1 retrieve + 1 recompute → 占比 0.75 → 通过。
    _write_round(1, ["retrieve", "recompute"])
    _write_round(2, ["retrieve", "retrieve"])
    verdict = run.build_decision_distribution_verdict(
        "S", "kvferry-warm", "p50-lenmid-low", "warm"
    )
    assert verdict["ok"] is True
    assert verdict["rounds"] == 2 and verdict["n_decisions"] == 4
    assert verdict["retrieve_ratio"] == 0.75

    # 全部取回 → 不通过。
    _write_round(1, ["retrieve", "retrieve"])
    _write_round(2, ["retrieve", "retrieve"])
    verdict = run.build_decision_distribution_verdict(
        "S", "kvferry-warm", "p50-lenmid-low", "warm"
    )
    assert verdict["ok"] is False and verdict["retrieve_ratio"] == 1.0

    # 全部重算 → 不通过。
    _write_round(1, ["recompute", "recompute"])
    _write_round(2, ["recompute", "recompute"])
    verdict = run.build_decision_distribution_verdict(
        "S", "kvferry-warm", "p50-lenmid-low", "warm"
    )
    assert verdict["ok"] is False and verdict["retrieve_ratio"] == 0.0

    # 非决策组态不判；决策记录无行不判。
    assert run.build_decision_distribution_verdict(
        "S", "native-cold", "p50-lenmid-low", "cold"
    )["ok"] is True
    verdict = run.build_decision_distribution_verdict(
        "S", "sticky-static-warm", "p50-lenmid-low", "warm"
    )
    assert verdict["ok"] is True and verdict["n_decisions"] == 0
