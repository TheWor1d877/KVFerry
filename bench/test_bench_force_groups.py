"""强制对照组与 kvferry 组的 connector 装配单测（D125）。

覆盖三件事：config.group_force_action 的组→旁路动作映射（fetch-all→1、
recompute-all→2、其余组含 kvferry 返回 None）；loadgen.build_vllm_command
按组装配 kv-transfer-config——强制两组经 kv_connector_extra_config 下发旁路
动作，kvferry 组装同一 KVFerryConnector 但不带 force_action 键，决策查询走
真实仲裁；connector 组仍用 OffloadingConnector。模块加载与 fixture 口径同
test_bench_record.py：bench/config.py 以 "bench_force_config" 名进 sys.modules，
运行阶段临时覆盖 "config"，fixture 退出即还原。
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

_BENCH_DIR = Path(__file__).resolve().parent
_BENCH_ALIASES = (
    "bench_force_config",
    "bench_force_record",
    "bench_force_overlap",
    "bench_force_loadgen",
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
        name: sys.modules.get(name)
        for name in ("config", "record", "overlap_groups", "loadgen")
    }
    bench_config = _load_bench_module("bench_force_config", "config.py")
    sys.modules["config"] = bench_config
    try:
        bench_record = _load_bench_module("bench_force_record", "record.py")
        sys.modules["record"] = bench_record
        bench_overlap = _load_bench_module("bench_force_overlap", "overlap_groups.py")
        sys.modules["overlap_groups"] = bench_overlap
        yield _load_bench_module("bench_force_loadgen", "loadgen.py")
    finally:
        for name in _BENCH_ALIASES:
            sys.modules.pop(name, None)
        for name, module in saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


# ---- 组→旁路动作映射（D125）：强制两组接线，kvferry 组不带旁路 ----


def test_group_force_action_maps_force_groups(loadgen):
    # 枚举值与 decision/api/decision.proto 的 ForceAction 对齐：RETRIEVE=1、
    # RECOMPUTE=2（D125）。
    assert loadgen.config.group_force_action("fetch-all") == 1
    assert loadgen.config.group_force_action("recompute-all") == 2


def test_group_force_action_none_for_online_groups(loadgen):
    # kvferry 与同配置的 overlap/serial 组走真实仲裁，其余组不构成对照也不旁路。
    for group in (
        "native",
        "sticky-static",
        "connector",
        "kvferry",
        "overlap",
        "serial",
    ):
        assert loadgen.config.group_force_action(group) is None


# ---- 装配层下发：extra_config 携带旁路动作与端点，缺端点按依赖未就绪报错 ----


def _endpoints_env(loadgen, monkeypatch):
    monkeypatch.setenv(loadgen.config.ENV_STORAGE_ENDPOINT, "127.0.0.1:9100")
    monkeypatch.setenv(loadgen.config.ENV_DECISION_ENDPOINT, "127.0.0.1:9200")
    # 块字节口径是 connector 装配的必配依赖（D143）：缺失按依赖未就绪报错。
    monkeypatch.setenv(loadgen.config.ENV_KV_SPEC_BLOCK_BYTES, "2359296")


def _transfer_of(loadgen, command) -> dict:
    assert "--kv-transfer-config" in command
    return json.loads(command[command.index("--kv-transfer-config") + 1])


def test_build_vllm_command_fetch_all_carries_force_retrieve(loadgen, monkeypatch):
    _endpoints_env(loadgen, monkeypatch)
    command = loadgen.build_vllm_command(
        "M", Path("/models/qwen3-4b"), 8001, 4, "fetch-all"
    )
    transfer = _transfer_of(loadgen, command)
    assert transfer["kv_connector"] == "KVFerryConnector"
    extra = transfer["kv_connector_extra_config"]
    assert extra["force_action"] == 1
    assert extra["decision_addr"] == "127.0.0.1:9200"
    assert extra["storage_addr"] == "127.0.0.1:9100"


def test_build_vllm_command_recompute_all_carries_force_recompute(loadgen, monkeypatch):
    _endpoints_env(loadgen, monkeypatch)
    command = loadgen.build_vllm_command(
        "M", Path("/models/qwen3-4b"), 8001, 4, "recompute-all"
    )
    transfer = _transfer_of(loadgen, command)
    assert transfer["kv_connector_extra_config"]["force_action"] == 2


def test_build_vllm_command_kvferry_assembles_connector_without_force_action(
    loadgen, monkeypatch
):
    # kvferry 组在线仲裁：与强制组同一 KVFerryConnector，但 extra_config 不带
    # force_action 键，决策查询走真实仲裁（D125 对照力）。
    _endpoints_env(loadgen, monkeypatch)
    command = loadgen.build_vllm_command(
        "M", Path("/models/qwen3-4b"), 8001, 4, "kvferry"
    )
    transfer = _transfer_of(loadgen, command)
    assert transfer["kv_connector"] == "KVFerryConnector"
    assert transfer["kv_connector_module_path"] == "kvferry_connector.upstream"
    assert transfer["kv_role"] == "kv_consumer"
    assert transfer["kv_load_failure_policy"] == "recompute"
    extra = transfer["kv_connector_extra_config"]
    assert "force_action" not in extra
    assert extra["decision_addr"] == "127.0.0.1:9200"
    assert extra["storage_addr"] == "127.0.0.1:9100"


def test_build_vllm_command_connector_still_uses_offloading(loadgen, monkeypatch):
    monkeypatch.setenv(loadgen.config.ENV_CONNECTOR_BUDGET, "1048576")
    command = loadgen.build_vllm_command(
        "M", Path("/models/qwen3-4b"), 8001, 4, "connector"
    )
    transfer = _transfer_of(loadgen, command)
    assert transfer["kv_connector"] == "OffloadingConnector"
    assert transfer["kv_role"] == "kv_both"
    assert transfer["kv_connector_extra_config"] == {"cpu_bytes_to_use": 1048576}


def test_build_vllm_command_kvferry_requires_decision_endpoint(loadgen, monkeypatch):
    monkeypatch.delenv(loadgen.config.ENV_DECISION_ENDPOINT, raising=False)
    monkeypatch.setenv(loadgen.config.ENV_STORAGE_ENDPOINT, "127.0.0.1:9100")
    with pytest.raises(loadgen.DependencyError, match="依赖组件未就绪.*DECISION_ENDPOINT"):
        loadgen.build_vllm_command(
            "M", Path("/models/qwen3-4b"), 8001, 4, "kvferry"
        )


def test_build_vllm_command_kvferry_requires_storage_endpoint(loadgen, monkeypatch):
    monkeypatch.setenv(loadgen.config.ENV_DECISION_ENDPOINT, "127.0.0.1:9200")
    monkeypatch.delenv(loadgen.config.ENV_STORAGE_ENDPOINT, raising=False)
    with pytest.raises(loadgen.DependencyError, match="依赖组件未就绪.*STORAGE_ENDPOINT"):
        loadgen.build_vllm_command(
            "M", Path("/models/qwen3-4b"), 8001, 4, "kvferry"
        )


def test_build_vllm_command_force_group_requires_decision_endpoint(loadgen, monkeypatch):
    monkeypatch.delenv(loadgen.config.ENV_DECISION_ENDPOINT, raising=False)
    monkeypatch.setenv(loadgen.config.ENV_STORAGE_ENDPOINT, "127.0.0.1:9100")
    with pytest.raises(loadgen.DependencyError, match="DECISION_ENDPOINT"):
        loadgen.build_vllm_command(
            "M", Path("/models/qwen3-4b"), 8001, 4, "fetch-all"
        )


def test_build_vllm_command_force_group_requires_storage_endpoint(loadgen, monkeypatch):
    monkeypatch.setenv(loadgen.config.ENV_DECISION_ENDPOINT, "127.0.0.1:9200")
    monkeypatch.delenv(loadgen.config.ENV_STORAGE_ENDPOINT, raising=False)
    with pytest.raises(loadgen.DependencyError, match="STORAGE_ENDPOINT"):
        loadgen.build_vllm_command(
            "M", Path("/models/qwen3-4b"), 8001, 4, "recompute-all"
        )