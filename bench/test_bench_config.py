"""bench/config.py 的档位表、端点探活与代价表版本注入链单测。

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
    spec = importlib.util.spec_from_file_location(
        "bench_config", _BENCH_DIR / "config.py"
    )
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


# ---- KV 口径档位表（KV_SPEC_BY_TIER）：S 档定案数字与算式自洽 ----


def test_kv_spec_by_tier_s_matches_decision_numbers():
    # S 档定案数字：Qwen3-1.7B，28 层、fp16、114688 B/token、64 token 块 =
    # 7340032 块字节。
    spec = config.KV_SPEC_BY_TIER["S"]
    assert spec.layers == 28
    assert spec.precision == "fp16"
    assert spec.bytes_per_token == 114688
    assert spec.block_tokens == 64
    assert spec.block_bytes == 7340032


def test_kv_spec_by_tier_block_bytes_self_consistent():
    # 每档块字节等于每 token 字节乘块 token 数（import 期自检之外的断言）。
    for tier, spec in config.KV_SPEC_BY_TIER.items():
        assert spec.block_bytes == spec.bytes_per_token * spec.block_tokens, tier


def test_kv_spec_for_tier_rejects_unknown_tier():
    with pytest.raises(ValueError, match="未知模型档"):
        config.kv_spec_for_tier("X")


def test_decision_form_defaults_from_tier_table():
    # 决策 FORM 两键缺省取当档表值，字符串形态供决策按轮启动注入。
    assert config.decision_form_defaults("S") == {
        "KVFERRY_DECISION_FORM_BLOCK_BYTES": "7340032",
        "KVFERRY_DECISION_FORM_BYTES_PER_TOKEN": "114688",
    }
    assert config.decision_form_defaults("M") == {
        "KVFERRY_DECISION_FORM_BLOCK_BYTES": "9437184",
        "KVFERRY_DECISION_FORM_BYTES_PER_TOKEN": "147456",
    }


# ---- 写块通路七键注入（D143）：缺省值唯一来源档位表，显式 env 只作覆盖口 ----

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


def test_put_kv_extra_config_defaults_from_tier_table(monkeypatch):
    # 无显式 env 时七键口径取当档档位表值（缺省值唯一来源 KV_SPEC_BY_TIER）：
    # S 档块字节 7340032、每 token 字节 114688、精度 fp16；bytes_per_token
    # 恒带键，口径四项与 storage 节点 spec 逐项一致（D44）。
    assert config.put_kv_extra_config("S") == {
        "put_kv_enabled": True,
        "kv_spec_block_bytes": 7340032,
        "kv_spec_precision": "fp16",
        "kv_spec_bytes_per_token": 114688,
        "kv_spec_alignment_pad": 0,
        "put_kv_concurrency": 2,
        "put_kv_timeout_ms": 5000,
    }


def test_put_kv_extra_config_env_overrides_tier_table(monkeypatch):
    # 显式 env 是覆盖口：同名 env 已设置时优先于档位表值，逐键覆盖生效。
    monkeypatch.setenv(config.ENV_PUT_KV_ENABLED, "0")
    monkeypatch.setenv(config.ENV_KV_SPEC_BLOCK_BYTES, "2359296")
    monkeypatch.setenv(config.ENV_KV_SPEC_PRECISION, "bf16")
    monkeypatch.setenv(config.ENV_KV_SPEC_BYTES_PER_TOKEN, "147456")
    monkeypatch.setenv(config.ENV_KV_SPEC_ALIGNMENT_PAD, "8")
    monkeypatch.setenv(config.ENV_PUT_KV_CONCURRENCY, "4")
    monkeypatch.setenv(config.ENV_PUT_KV_TIMEOUT_MS, "8000")
    assert config.put_kv_extra_config("S") == {
        "put_kv_enabled": False,
        "kv_spec_block_bytes": 2359296,
        "kv_spec_precision": "bf16",
        "kv_spec_bytes_per_token": 147456,
        "kv_spec_alignment_pad": 8,
        "put_kv_concurrency": 4,
        "put_kv_timeout_ms": 8000,
    }


@pytest.mark.parametrize("raw", ("0", "-1"))
def test_put_kv_extra_config_env_non_positive_rejected(monkeypatch, raw):
    # 显式 env 给 0 或负值报错不透传：写块通路静默失效的口径值不进装配
    # （D143 降级口径），档位表值恒为正，只有覆盖口需要拦。
    monkeypatch.setenv(config.ENV_KV_SPEC_BLOCK_BYTES, raw)
    with pytest.raises(ValueError, match="正整数"):
        config.put_kv_extra_config("S")


def test_put_kv_extra_config_bytes_per_token_env_non_positive_rejected(monkeypatch):
    monkeypatch.setenv(config.ENV_KV_SPEC_BYTES_PER_TOKEN, "0")
    with pytest.raises(ValueError, match="正整数"):
        config.put_kv_extra_config("S")


def test_put_kv_extra_config_enabled_parses_bool(monkeypatch):
    # 布尔取值口径与决策形态键一致（1 或 true 为真，0 或 false 为假）。
    for raw, expected in (
        ("1", True),
        ("true", True),
        ("TRUE", True),
        ("0", False),
        ("false", False),
    ):
        monkeypatch.setenv(config.ENV_PUT_KV_ENABLED, raw)
        assert config.put_kv_extra_config("S")["put_kv_enabled"] is expected
    monkeypatch.setenv(config.ENV_PUT_KV_ENABLED, "maybe")
    with pytest.raises(ValueError, match=config.ENV_PUT_KV_ENABLED):
        config.put_kv_extra_config("S")


def test_put_kv_extra_config_precision_blank_falls_back_to_table(monkeypatch):
    # 空串与纯空白回落档位表精度（S 档 fp16）；非法精度值透传，由 storage 节点
    # 口径校验拒收（D44），bench 不重复校验集合。
    monkeypatch.setenv(config.ENV_KV_SPEC_PRECISION, "  ")
    assert config.put_kv_extra_config("S")["kv_spec_precision"] == "fp16"
    monkeypatch.setenv(config.ENV_KV_SPEC_PRECISION, "bf16")
    assert config.put_kv_extra_config("S")["kv_spec_precision"] == "bf16"


# ---- 跑前资源快照 baseline_snapshot：字段齐全、无空值、采集失败降级 ----


_BASELINE_KEYS = {
    "cpu_cores",
    "mem_total_gib",
    "gpu_name",
    "gpu_memory_gib",
    "driver_version",
    "kv_pool_gib",
}


def test_baseline_snapshot_fields_present_and_nonempty():
    # 快照字段固定且无空值：数值记 0、字符串记 unknown 兜底，run_meta 不断链。
    snapshot = config.baseline_snapshot(2)
    assert set(snapshot) == _BASELINE_KEYS
    for name, value in snapshot.items():
        assert value is not None, name
        if isinstance(value, str):
            assert value != "", name
    assert snapshot["kv_pool_gib"] == 2
    assert isinstance(snapshot["cpu_cores"], int)
    assert snapshot["mem_total_gib"] >= 0.0
    assert snapshot["gpu_memory_gib"] >= 0.0


def test_baseline_snapshot_default_kv_pool_zero():
    # 未传当轮 KV 池容量时记 0，不返回空值。
    snapshot = config.baseline_snapshot()
    assert snapshot["kv_pool_gib"] == 0


def test_baseline_snapshot_degrades_without_hardware(monkeypatch):
    # 采集不到硬件时降级为数值 0 与 unknown，字段仍齐全且无空值。
    def _raise(*_args, **_kwargs):
        raise OSError("nvidia-smi 不可用")

    monkeypatch.setattr(config.subprocess, "run", _raise)
    monkeypatch.setattr(config.os, "cpu_count", lambda: None)
    snapshot = config.baseline_snapshot()
    assert set(snapshot) == _BASELINE_KEYS
    assert snapshot["cpu_cores"] == 0
    assert snapshot["gpu_name"] == "unknown"
    assert snapshot["driver_version"] == "unknown"
    assert snapshot["gpu_memory_gib"] == 0.0
    assert snapshot["kv_pool_gib"] == 0
    for value in snapshot.values():
        assert value is not None


# ---- 演练产物分根：drill_root ----


def test_drill_root_splits_by_stage(tmp_path, monkeypatch):
    # prod 与 smoke 各落各根：数据根 drills/ 下两个 stage 子目录互不相同。
    monkeypatch.setenv(config.ENV_DATA_ROOT, str(tmp_path))
    prod = config.drill_root(config.RECHECK_STAGE_PROD)
    smoke = config.drill_root(config.RECHECK_STAGE_SMOKE)
    assert prod == tmp_path / "drills" / "prod"
    assert smoke == tmp_path / "drills" / "smoke"
    assert prod != smoke


def test_drill_root_default_and_env_follow_recheck_stage(tmp_path, monkeypatch):
    # 缺省 prod；KVFERRY_BENCH_RECHECK_STAGE 声明 smoke 时缺省参数随 env 走，
    # 取值口径与 stage_root 一致（含空白容忍）。
    monkeypatch.setenv(config.ENV_DATA_ROOT, str(tmp_path))
    monkeypatch.delenv(config.ENV_RECHECK_STAGE, raising=False)
    assert config.drill_root() == tmp_path / "drills" / "prod"
    monkeypatch.setenv(config.ENV_RECHECK_STAGE, " smoke ")
    assert config.drill_root() == tmp_path / "drills" / "smoke"


def test_drill_root_rejects_unknown_stage(tmp_path, monkeypatch):
    monkeypatch.setenv(config.ENV_DATA_ROOT, str(tmp_path))
    with pytest.raises(ValueError):
        config.drill_root("dev")


# ---- 族定义（D231）：FAMILIES 组态集与格集 ----


def test_families_baseline_configs_and_cells():
    assert config.FAMILIES["baseline"]["configs"] == ("native-cold", "native-warm")
    assert config.FAMILIES["baseline"]["cells"] == (
        "p50-lenmid-low",
        "p50-lenmid-high",
        "p50-lenlong-low",
        "p50-lenlong-high",
    )


def test_families_compare_configs_and_cells():
    # 对照族三基组各带冷热两态；格覆盖与基线族一致。
    assert config.FAMILIES["compare"]["configs"] == (
        "sticky-static-cold",
        "sticky-static-warm",
        "connector-cold",
        "connector-warm",
        "kvferry-cold",
        "kvferry-warm",
    )
    assert config.FAMILIES["compare"]["cells"] == (
        "p50-lenmid-low",
        "p50-lenmid-high",
        "p50-lenlong-low",
        "p50-lenlong-high",
    )


def test_families_overlap_configs_and_cells():
    # 重叠族两臂各带冷热两态，格只取 p50-lenlong-low。
    assert config.FAMILIES["overlap"]["configs"] == (
        "overlap-cold",
        "overlap-warm",
        "serial-cold",
        "serial-warm",
    )
    assert config.FAMILIES["overlap"]["cells"] == ("p50-lenlong-low",)


def test_families_layered_configs_and_cells():
    # 层间流水族两臂各带冷热两态，格取 mid 档两格。
    assert config.FAMILIES["layered"]["configs"] == (
        "layered-cold",
        "layered-warm",
        "no-layered-cold",
        "no-layered-warm",
    )
    assert config.FAMILIES["layered"]["cells"] == ("p50-lenmid-low", "p50-lenmid-high")


def test_families_total_rounds_188():
    # 每格每态轮数按族取值（D261）：2×4 + 6×5 + 4×1 + 4×2 + 4×2 = 176，PD 族
    # 8 轮与 TP 族 4 轮另计（D326），合计 188。
    total = sum(
        len(spec["configs"]) * len(spec["cells"]) * config.FAMILY_REPS[family]
        for family, spec in config.FAMILIES.items()
    )
    assert total == 188


def test_family_reps_compare_is_five_others_two():
    # 对照族每格每态 5 轮（三基组对称），其余族保持 DEFAULT_REPS（D261）。
    assert config.FAMILY_REPS["compare"] == 5
    assert config.FAMILY_REPS["baseline"] == config.DEFAULT_REPS
    assert config.FAMILY_REPS["overlap"] == config.DEFAULT_REPS
    assert config.FAMILY_REPS["layered"] == config.DEFAULT_REPS
    assert config.FAMILY_REPS["noncontig"] == config.DEFAULT_REPS
    assert set(config.FAMILY_REPS) == set(config.FAMILIES)


def test_families_noncontig_configs_and_cells():
    # 非连续命中开关族两臂各带冷热两态（D275），格取 p50 高压与 p80 低压
    # （R158），两臂依赖与 kvferry 一致，开关读数 nc-on 开、nc-off 关，
    # 主干与无 connector 组显式关（D268 双键同值纪律）。
    assert config.FAMILIES["noncontig"]["configs"] == (
        "nc-on-cold",
        "nc-on-warm",
        "nc-off-cold",
        "nc-off-warm",
    )
    assert config.FAMILIES["noncontig"]["cells"] == (
        "p50-lenmid-high",
        "p80-lenmid-low",
    )
    for base in ("nc-on", "nc-off"):
        spec = config.GROUP_SPEC[base]
        assert spec["storage"] == "kvferry" and spec["fetch_policy"] == "online"
        assert spec["non_contiguous_hit"] == ("on" if base == "nc-on" else "off")
    assert config.group_non_contiguous_hit("nc-on") is True
    assert config.group_non_contiguous_hit("nc-off") is False
    assert config.group_non_contiguous_hit("kvferry") is False
    assert config.group_non_contiguous_hit("native") is False


def test_families_configs_all_parse_to_known_base_groups():
    # 族表组态名全部可解析出合法基组与态（import 期自检之外的断言）。
    for spec in config.FAMILIES.values():
        for config_name in spec["configs"]:
            base, mode = config.parse_group_config(config_name)
            assert base in config.GROUPS, config_name
            assert mode in ("cold", "warm"), config_name


# ---- 组态名解析（D232）：尾部切 cold/warm 后缀得基组名与态 ----


def test_parse_group_config_all_base_groups_both_modes():
    # 十个基组 × cold/warm 全部解析正确；含连字符的基组名按尾部切分不受影响。
    assert config.parse_group_config("sticky-static-cold") == ("sticky-static", "cold")
    assert config.parse_group_config("fetch-all-warm") == ("fetch-all", "warm")
    assert config.parse_group_config("no-layered-warm") == ("no-layered", "warm")
    for base in config.GROUPS:
        assert config.parse_group_config(f"{base}-cold") == (base, "cold")
        assert config.parse_group_config(f"{base}-warm") == (base, "warm")


def test_parse_group_config_rejects_invalid_names():
    # 未知基组、缺态、非法态、空串与只有后缀一律报错，错误信息列出合法格式。
    for bad in ("foo-cold", "kvferry", "kvferry-hot", "", "   ", "-cold", "-warm"):
        with pytest.raises(ValueError, match="未知组态名"):
            config.parse_group_config(bad)


def test_parse_group_config_rejects_hyphenated_unknown_base():
    # 含连字符但不存在的基组同样报错：尾部切分不把它误判成合法态后缀。
    with pytest.raises(ValueError, match="未知组态名"):
        config.parse_group_config("sticky-bogus-cold")


def test_default_group_is_valid_config_name():
    # DEFAULT_GROUP 取组态名；副本装配按基组名执行，与冷热无关（D232）。
    assert config.DEFAULT_GROUP == "native-cold"
    assert config.parse_group_config(config.DEFAULT_GROUP) == ("native", "cold")


def test_machine_info_covers_machine_caliber_keys(monkeypatch):
    # 机器口径段键集固定（D260）：GPU 型号、驱动、网卡、传输路径三声明键
    # 生效值、引擎版本、量化精度，字段无空值；三声明键缺省镜像 decision 侧
    # （tcp / pinned / disabled），量化精度按模型档取档位表。
    for name in (
        "KVFERRY_DECISION_TRANSFER_PATH",
        "KVFERRY_DECISION_RDMA_TOPOLOGY",
        "KVFERRY_DECISION_DIRECT_MODE",
    ):
        monkeypatch.delenv(name, raising=False)
    info = config.machine_info("S")
    assert set(info) == {
        "gpu_name",
        "driver_version",
        "nic_model",
        "transfer_path",
        "rdma_topology",
        "direct_mode",
        "engine_version",
        "kv_precision",
    }
    assert info["kv_precision"] == "fp16"
    assert info["transfer_path"] == "tcp"
    assert info["rdma_topology"] == "pinned"
    assert info["direct_mode"] == "disabled"
    for value in info.values():
        assert value is not None and value != ""


def test_machine_info_unknown_tier_degrades_precision(monkeypatch):
    # 档位不可得时量化精度记 unknown，不抛错（machine_info 无空值纪律）。
    info = config.machine_info("bogus")
    assert info["kv_precision"] == "unknown"
