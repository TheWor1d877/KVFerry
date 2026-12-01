"""bench/config.py 的端点探活与代价表版本注入链单测。

模块名刻意用 bench_config 经 importlib 按路径加载：bench/config.py 以别的名字进
sys.modules，避免同进程后续收集 calibrate 测试时 `import config` 命中 bench 版
模块（pytest 收集顺序不保证，两个目录的 config 同名互斥）。
"""

from __future__ import annotations

import importlib.util
import socket
import sys
from pathlib import Path

import pytest

_BENCH_DIR = Path(__file__).resolve().parent


def _load_bench_config():
    spec = importlib.util.spec_from_file_location("bench_config", _BENCH_DIR / "config.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("bench_config", module)
    spec.loader.exec_module(module)
    return module


config = _load_bench_config()


# ---- 就绪判定协议：端点读取与连接前探活 ----


def test_endpoint_read(monkeypatch):
    monkeypatch.setenv(config.ENV_STORAGE_ENDPOINT, " 127.0.0.1:9100 ")
    monkeypatch.setenv(config.ENV_DECISION_ENDPOINT, "127.0.0.1:9200")
    assert config.storage_endpoint() == "127.0.0.1:9100"
    assert config.decision_endpoint() == "127.0.0.1:9200"


def test_endpoint_unconfigured_is_none(monkeypatch):
    monkeypatch.delenv(config.ENV_STORAGE_ENDPOINT, raising=False)
    monkeypatch.delenv(config.ENV_DECISION_ENDPOINT, raising=False)
    assert config.storage_endpoint() is None
    assert config.decision_endpoint() is None


def _free_tcp_port() -> int:
    # 先占一个端口再释放：探活失败的用例需要确定空闲的端口，避免猜端口偶发命中。
    with socket.create_server(("127.0.0.1", 0)) as sock:
        return sock.getsockname()[1]


def test_probe_grpc_endpoint_success():
    port = _free_tcp_port()
    with socket.create_server(("127.0.0.1", port)):
        endpoint = f"127.0.0.1:{port}"
        assert (
            config.probe_grpc_endpoint(
                endpoint, config.ENV_STORAGE_ENDPOINT, "KVFerry 存储节点"
            )
            == endpoint
        )


def test_probe_grpc_endpoint_failure_raises():
    port = _free_tcp_port()
    with pytest.raises(ValueError, match="探活失败"):
        config.probe_grpc_endpoint(
            f"127.0.0.1:{port}", config.ENV_STORAGE_ENDPOINT, "KVFerry 存储节点"
        )


def test_probe_grpc_endpoint_unconfigured_raises(monkeypatch):
    monkeypatch.delenv(config.ENV_STORAGE_ENDPOINT, raising=False)
    with pytest.raises(ValueError, match=config.ENV_STORAGE_ENDPOINT):
        config.probe_grpc_endpoint(
            None, config.ENV_STORAGE_ENDPOINT, "KVFerry 存储节点"
        )


def test_probe_grpc_endpoint_rejects_scheme():
    with pytest.raises(ValueError, match="scheme"):
        config.probe_grpc_endpoint(
            "http://127.0.0.1:9100", config.ENV_STORAGE_ENDPOINT, "KVFerry 存储节点"
        )


def test_split_grpc_endpoint_variants():
    # 监听通配 ":port" 与 "0.0.0.0" 统一按 127.0.0.1 探活；IPv6 走 [host]:port。
    assert config._split_grpc_endpoint(":9100") == ("127.0.0.1", 9100)
    assert config._split_grpc_endpoint("0.0.0.0:9100") == ("127.0.0.1", 9100)
    assert config._split_grpc_endpoint("[::1]:9200") == ("::1", 9200)
    assert config._split_grpc_endpoint("10.0.0.8:9100") == ("10.0.0.8", 9100)
    for bad in ("10.0.0.8", "10.0.0.8:0", "10.0.0.8:70000", "10.0.0.8:port"):
        with pytest.raises(ValueError):
            config._split_grpc_endpoint(bad)


def test_group_endpoint_predicates():
    # 依赖表是唯一口径：kvferry-storage 依赖组需要存储端点，decision-service
    # 依赖组需要决策端点；sticky-static 用分层存储，不探 kvferry 存储端点。
    assert config.group_needs_kvferry_storage("kvferry")
    assert config.group_needs_kvferry_storage("fetch-all")
    assert not config.group_needs_kvferry_storage("sticky-static")
    assert not config.group_needs_kvferry_storage("native")
    assert config.group_needs_decision_service("kvferry")
    assert not config.group_needs_decision_service("fetch-all")


# ---- 格解析：单格入口拒绝 all，报错给原因与正确用法示例 ----


def test_parse_cell_rejects_all_with_usage():
    # 单格入口按单格组织产物与报告，all 被拒绝时说明原因并给出单格 ID 示例。
    with pytest.raises(ValueError, match=r"all 不适用.*显式.*示例.*p50-lenmid-high"):
        config.parse_cell("all")
    with pytest.raises(ValueError, match="all 不适用"):
        config.parse_cell(" all ")
    # 全族批量语义走 resolve_cells，不受影响。
    assert len(config.resolve_cells("all")) == len(config.CELLS)
    assert config.parse_cell("p50-lenmid-high").cell_id == "p50-lenmid-high"


# ---- 代价表版本注入链：表库根扫描 → run_meta 记真实版本 / 缺失记 unknown ----


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    monkeypatch.delenv(config.ENV_COST_TABLE_VERSION, raising=False)
    monkeypatch.delenv(config.ENV_COST_TABLE_ROOT, raising=False)


def test_cost_table_version_explicit_overrides_scan(tmp_path, monkeypatch):
    # 显式声明版本最高优先：校准复跑指定历史版本时，表库根里有更新目录也不覆盖。
    for name in ("20260101T000000Z", "20260202T000000Z"):
        (tmp_path / name).mkdir()
    monkeypatch.setenv(config.ENV_COST_TABLE_ROOT, str(tmp_path))
    monkeypatch.setenv(config.ENV_COST_TABLE_VERSION, "20260101T000000Z")
    assert config.cost_table_version() == "20260101T000000Z"


def test_cost_table_version_latest_dir(tmp_path, monkeypatch):
    # write_version 产出的版本目录按 UTC 时刻命名，消费方按字典序取最新：
    # run_meta.json 的 cost_table_version 记这个真实版本。
    (tmp_path / "20260101T000000Z").mkdir()
    (tmp_path / "20260202T000000Z").mkdir()
    (tmp_path / "not-a-version").mkdir()
    monkeypatch.setenv(config.ENV_COST_TABLE_ROOT, str(tmp_path))
    assert config.cost_table_version() == "20260202T000000Z"


def test_cost_table_version_missing_dir_unknown(tmp_path, monkeypatch):
    # 版本目录缺失保持记 unknown，不报错、不猜测：unknown 是决策侧「表缺失退回」
    # 的语义基础（D30、D36），掩盖缺失会让退回链路失去触发条件。
    (tmp_path / "junk").mkdir()
    monkeypatch.setenv(config.ENV_COST_TABLE_ROOT, str(tmp_path))
    assert config.cost_table_version() == "unknown"


def test_cost_table_version_no_root_unknown():
    assert config.cost_table_version() == "unknown"


def test_cost_table_version_unreadable_root_unknown(tmp_path, monkeypatch):
    monkeypatch.setenv(config.ENV_COST_TABLE_ROOT, str(tmp_path / "nope"))
    assert config.cost_table_version() == "unknown"

# ---- 写块通路七键注入（D143）：口径四项按部署 env 注入实际值 ----

_PUT_KV_ENVS = (
    config.ENV_PUT_KV_ENABLED,
    config.ENV_KV_SPEC_BLOCK_BYTES,
    config.ENV_KV_SPEC_PRECISION,
    config.ENV_KV_SPEC_BYTES_PER_TOKEN,
    config.ENV_KV_SPEC_ALIGNMENT_PAD,
    config.ENV_PUT_KV_CONCURRENCY,
    config.ENV_PUT_KV_TIMEOUT_MS,
)


@pytest.fixture(autouse=True)
def _clean_put_kv_env(monkeypatch):
    for name in _PUT_KV_ENVS:
        monkeypatch.delenv(name, raising=False)


def test_put_kv_extra_config_defaults_from_d143(monkeypatch):
    # 只注入块字节实际值，其余按 D143 缺省；bytes_per_token 缺省回落
    # connector 按块字节除以调度块大小换算，bench 无调度块大小读数不注入。
    monkeypatch.setenv(config.ENV_KV_SPEC_BLOCK_BYTES, "2359296")
    assert config.put_kv_extra_config() == {
        "put_kv_enabled": True,
        "kv_spec_block_bytes": 2359296,
        "kv_spec_precision": "fp16",
        "kv_spec_alignment_pad": 0,
        "put_kv_concurrency": 2,
        "put_kv_timeout_ms": 5000,
    }


def test_put_kv_extra_config_env_overrides_all_keys(monkeypatch):
    # 七个 env 全注入时逐键取 env 值；bytes_per_token 注入后带键（口径四项
    # 与 storage 节点 spec 逐项一致，D44）。
    monkeypatch.setenv(config.ENV_PUT_KV_ENABLED, "0")
    monkeypatch.setenv(config.ENV_KV_SPEC_BLOCK_BYTES, "2359296")
    monkeypatch.setenv(config.ENV_KV_SPEC_PRECISION, "bf16")
    monkeypatch.setenv(config.ENV_KV_SPEC_BYTES_PER_TOKEN, "147456")
    monkeypatch.setenv(config.ENV_KV_SPEC_ALIGNMENT_PAD, "8")
    monkeypatch.setenv(config.ENV_PUT_KV_CONCURRENCY, "4")
    monkeypatch.setenv(config.ENV_PUT_KV_TIMEOUT_MS, "8000")
    assert config.put_kv_extra_config() == {
        "put_kv_enabled": False,
        "kv_spec_block_bytes": 2359296,
        "kv_spec_precision": "bf16",
        "kv_spec_bytes_per_token": 147456,
        "kv_spec_alignment_pad": 8,
        "put_kv_concurrency": 4,
        "put_kv_timeout_ms": 8000,
    }


def test_put_kv_extra_config_block_bytes_required(monkeypatch):
    # 块字节无 bench 缺省：缺省回落引擎布局推导，推导失败时写块通路静默
    # 失效（D143 降级口径），启用即要求注入实际值，缺失报错不降级。
    with pytest.raises(ValueError, match=config.ENV_KV_SPEC_BLOCK_BYTES):
        config.put_kv_extra_config()


@pytest.mark.parametrize("raw", ("0", "-1"))
def test_put_kv_extra_config_block_bytes_positive(monkeypatch, raw):
    monkeypatch.setenv(config.ENV_KV_SPEC_BLOCK_BYTES, raw)
    with pytest.raises(ValueError, match="正整数"):
        config.put_kv_extra_config()


def test_put_kv_extra_config_enabled_parses_bool(monkeypatch):
    # 布尔取值口径与决策形态键一致（1 或 true 为真，0 或 false 为假）。
    monkeypatch.setenv(config.ENV_KV_SPEC_BLOCK_BYTES, "2359296")
    for raw, expected in (
        ("1", True),
        ("true", True),
        ("TRUE", True),
        ("0", False),
        ("false", False),
    ):
        monkeypatch.setenv(config.ENV_PUT_KV_ENABLED, raw)
        assert config.put_kv_extra_config()["put_kv_enabled"] is expected
    monkeypatch.setenv(config.ENV_PUT_KV_ENABLED, "maybe")
    with pytest.raises(ValueError, match=config.ENV_PUT_KV_ENABLED):
        config.put_kv_extra_config()


def test_put_kv_extra_config_precision_blank_falls_back(monkeypatch):
    # 空串与纯空白回落 D143 缺省 fp16；非法精度值透传，由 storage 节点
    # 口径校验拒收（D44），bench 不重复校验集合。
    monkeypatch.setenv(config.ENV_KV_SPEC_BLOCK_BYTES, "2359296")
    monkeypatch.setenv(config.ENV_KV_SPEC_PRECISION, "  ")
    assert config.put_kv_extra_config()["kv_spec_precision"] == "fp16"
    monkeypatch.setenv(config.ENV_KV_SPEC_PRECISION, "bf16")
    assert config.put_kv_extra_config()["kv_spec_precision"] == "bf16"