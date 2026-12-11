"""bench/run.py 的族跑法编排、冷热组态规程、逐格验收与作废归因单测（D 号/R 号口径）。

run.py 顶层 `import config` 与 `import record` 指向 bench 目录同名模块。测试按路径
加载 bench/config.py、bench/record.py 并临时注册到 sys.modules，再加载 run.py；
导入的 loadgen 用轻量假模块顶替，避免拉起 vllm 依赖。假 loadgen 记录轮次调用
序列与副本登记，供族编排、冷热规程与装配一致性的断言使用。fixture 退出即还原。
"""

from __future__ import annotations

import importlib.util
import json
import sys
import types
from dataclasses import dataclass, field
from pathlib import Path

import pytest

_BENCH_DIR = Path(__file__).resolve().parent


@dataclass
class _FakeRoundSpec:
    """真实 loadgen.RoundSpec 的字段替身：族编排断言只读 group/mode/cell/rep。"""

    tier: str
    cell: object
    mode: str
    group: str
    rep: int
    kv_pool_gib: int
    replicas: int
    model_path: object
    port: int
    gateway: str
    engine_ports: list
    group_params: dict = field(default_factory=dict)
    max_output_tokens: int = 128
    max_inflight: int = 0
    request_timeout_s: float = 1.0
    trace_file: object = None


def _load_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _BENCH_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


def _install_fake_loadgen() -> types.ModuleType:
    fake = types.ModuleType("loadgen")
    fake.EngineError = type("EngineError", (Exception,), {})
    fake.GatewayError = type("GatewayError", (Exception,), {})
    fake.RoundSpec = _FakeRoundSpec
    fake.calls = []
    fake.registries = {}

    def fake_load_registry(tier):
        return fake.registries.get(tier)

    def fake_reset_engine(tier, group):
        fake.calls.append(("reset", tier, group))
        registry = fake.registries.get(tier)
        if registry is not None:
            registry["group"] = group
        return registry

    def fake_warmup_round(spec):
        fake.calls.append(("warmup", spec))
        return 0

    def fake_run_round(spec):
        fake.calls.append(("run", spec))
        return {
            "run_dir": (
                f"/runs/{spec.tier}/{spec.group}/"
                f"{spec.cell.cell_id}/{spec.mode}-{spec.rep}"
            ),
            "valid": True,
            "reasons": [],
            "metrics": {"ttft_p50_ms": 1.5, "n_completed": 6, "n_planned": 6},
        }

    def fake_check_gateway(endpoint):
        return endpoint

    def fake_base_group_of(group):
        # 与真实 base_group_of 同口径：切 -cold/-warm 态后缀得基组名。
        try:
            base, _ = sys.modules["config"].parse_group_config(group)
            return base
        except ValueError:
            return group

    def fake_decision_actions_by_request(decision_path):
        # verdict 的 fake 场景：轮目录无决策行，格级断言走"无行不判"分支。
        return {}

    fake.load_registry = fake_load_registry
    fake.reset_engine = fake_reset_engine
    fake.warmup_round = fake_warmup_round
    fake.run_round = fake_run_round
    fake.check_gateway = fake_check_gateway
    fake.base_group_of = fake_base_group_of
    fake._decision_actions_by_request = fake_decision_actions_by_request
    return fake


@pytest.fixture(scope="module")
def bench_run():
    keys = ("config", "record", "loadgen", "bench_run")
    saved = {key: sys.modules.get(key) for key in keys}
    bench_config = _load_module("bench_config", "config.py")
    sys.modules["config"] = bench_config
    bench_record = _load_module("bench_record", "record.py")
    sys.modules["record"] = bench_record
    sys.modules["loadgen"] = _install_fake_loadgen()
    module = _load_module("bench_run", "run.py")
    try:
        yield module
    finally:
        for key, value in saved.items():
            if value is None:
                sys.modules.pop(key, None)
            else:
                sys.modules[key] = value


@pytest.fixture(autouse=True)
def _reset_fake_loadgen_state():
    yield
    fake = sys.modules.get("loadgen")
    if fake is not None and hasattr(fake, "calls"):
        fake.calls.clear()
        fake.registries.clear()


def _run_args(**overrides):
    base = {
        "tier": "S",
        "family": None,
        "group": None,
        "cell": "p0-lenshort-low",
        "reps": 1,
        "kv_pool_gib": None,
        "replicas": None,
        "model_path": None,
        "port": None,
        "max_output_tokens": 128,
        "max_inflight": 0,
        "request_timeout_s": 1.0,
        "dry_run": False,
        "stage": "prod",
    }
    base.update(overrides)
    return types.SimpleNamespace(**base)


def _register_engine(bench_run, monkeypatch, tmp_path, group="native"):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.setenv(bench_run.config.ENV_GATEWAY_ENDPOINT, "http://127.0.0.1:9000")
    fake = sys.modules["loadgen"]
    fake.registries["S"] = {
        "tier": "S",
        "model_path": "/tmp/model",
        "kv_pool_gib": 8,
        "replicas": 1,
        "base_port": 8000,
        "group": group,
        "procs": [{"port": 8000}],
    }
    return fake


def _stub_dependencies(bench_run, monkeypatch):
    # 依赖校验是 config 的占位口径：非空依赖组一律按未就绪报错。编排单测
    # 用桩放行，聚焦 run.py 的轮次组织与冷热规程。
    monkeypatch.setattr(bench_run.config, "group_dependency_error", lambda group: None)


def _write_smoke_summary(bench_run, tier, group, cell, mode, valid_reps):
    path = bench_run.config.summary_path(tier, bench_run.config.RECHECK_STAGE_SMOKE)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        f"group,cell,mode,valid_reps\n{group},{cell},{mode},{valid_reps}\n",
        encoding="utf-8",
    )
    return path


# ---- 作废归因分类 ----


def test_classify_valid_round_has_no_category(bench_run):
    attribution = bench_run.classify_round_attribution(True, [])
    assert attribution == {"category": None, "action": None, "items": []}


def test_classify_harness_reasons(bench_run):
    attribution = bench_run.classify_round_attribution(
        False, ["与同格上一轮对账不通过", "负载台先于引擎饱和"]
    )
    assert attribution["category"] == "harness"
    assert attribution["action"] == "修装置后重跑该轮"
    assert [item["category"] for item in attribution["items"]] == [
        "harness",
        "harness",
    ]


def test_classify_sut_reason(bench_run):
    attribution = bench_run.classify_round_attribution(
        False, ["请求完成数不足（error）"]
    )
    assert attribution["category"] == "sut"
    assert attribution["action"] == "重跑该轮"


# ---- 逐格验收汇总与按类别筛选 ----


def _sample_rounds(bench_run):
    return [
        {
            "mode": "cold",
            "rep": 1,
            "valid": True,
            "reasons": [],
            "run_dir": "a",
            "attribution": bench_run.classify_round_attribution(True, []),
        },
        {
            "mode": "cold",
            "rep": 2,
            "valid": False,
            "reasons": ["对账不通过"],
            "run_dir": "b",
            "attribution": bench_run.classify_round_attribution(False, ["对账不通过"]),
        },
        {
            "mode": "warm",
            "rep": 1,
            "valid": False,
            "reasons": ["请求完成数不足 error"],
            "run_dir": "c",
            "attribution": bench_run.classify_round_attribution(
                False, ["请求完成数不足 error"]
            ),
        },
    ]


def test_build_cell_acceptance_counts_and_filter(bench_run):
    rounds = _sample_rounds(bench_run)
    acceptance = bench_run.build_cell_acceptance(
        "S", "native-cold", "prod", "p0-lenshort-low", rounds
    )
    assert acceptance["total_rounds"] == 3
    assert acceptance["valid_rounds"] == 1
    assert acceptance["invalid_rounds"] == 2
    assert acceptance["accepted"] is False
    assert acceptance["group"] == "native-cold"
    assert acceptance["invalid_by_category"] == {
        "sut": 1,
        "harness": 1,
        "mixed": 0,
    }
    assert [
        item["run_dir"] for item in bench_run.filter_invalid_rounds(rounds, "harness")
    ] == ["b"]
    assert [
        item["run_dir"] for item in bench_run.filter_invalid_rounds(rounds, "sut")
    ] == ["c"]
    assert [
        item["run_dir"] for item in bench_run.filter_invalid_rounds(rounds, "all")
    ] == ["b", "c"]


def test_write_cell_acceptance_roundtrip(bench_run, tmp_path):
    acceptance = bench_run.build_cell_acceptance(
        "S", "native-cold", "prod", "p0-lenshort-low", []
    )
    path = bench_run.write_cell_acceptance(tmp_path / "cell", acceptance)
    assert path == tmp_path / "cell" / "accept.json"
    loaded = json.loads(path.read_text(encoding="utf-8"))
    assert loaded["cell"] == "p0-lenshort-low"
    assert loaded["accepted"] is False


# ---- run 参数形态（D235）：--family / 组态名 --group / --mode 删除 ----


def test_run_parser_accepts_family_and_config_group(bench_run):
    args = bench_run.build_parser().parse_args(
        ["run", "--tier", "S", "--family", "baseline", "--cell", "all"]
    )
    assert args.family == "baseline"
    assert args.group is None
    args = bench_run.build_parser().parse_args(
        ["run", "--tier", "S", "--cell", "p0-lenshort-low", "--group", "kvferry-cold"]
    )
    assert args.group == "kvferry-cold"


def test_run_parser_rejects_unknown_family(bench_run):
    with pytest.raises(SystemExit):
        bench_run.build_parser().parse_args(["run", "--tier", "S", "--family", "bogus"])


def test_run_parser_has_no_mode(bench_run):
    with pytest.raises(SystemExit):
        bench_run.build_parser().parse_args(
            ["run", "--tier", "S", "--cell", "p0-lenshort-low", "--mode", "cold"]
        )


def test_up_parser_keeps_base_group_default(bench_run):
    args = bench_run.build_parser().parse_args(["up", "--tier", "S"])
    assert args.group == "native"


# ---- 组态名校验（D232）：合法解析、非法报错退出非 0 ----


def test_cmd_run_invalid_group_config_errors(bench_run):
    with pytest.raises(ValueError, match="未知组态名"):
        bench_run.cmd_run(_run_args(group="kvferry-hot"))
    assert (
        bench_run.main(
            [
                "run",
                "--tier",
                "S",
                "--cell",
                "p0-lenshort-low",
                "--group",
                "kvferry-hot",
            ]
        )
        == 2
    )


def test_cmd_run_cell_all_requires_family(bench_run):
    with pytest.raises(ValueError, match="--family"):
        bench_run.cmd_run(_run_args(cell="all"))


def test_cmd_run_family_rejects_explicit_group(bench_run):
    with pytest.raises(ValueError, match="--family 与 --group"):
        bench_run.cmd_run(_run_args(family="baseline", group="native-cold", cell="all"))


# ---- 族跑法编排（D231/D235）：组态集 × 格集 × reps 串行 ----


def test_cmd_run_family_baseline_runs_configs_and_cells(
    bench_run, monkeypatch, tmp_path
):
    fake = _register_engine(bench_run, monkeypatch, tmp_path)
    args = _run_args(family="baseline", cell="all", stage="smoke")
    assert bench_run.cmd_run(args) == 0
    run_calls = [item[1] for item in fake.calls if item[0] == "run"]
    sequence = [
        (spec.cell.cell_id, spec.group, spec.mode, spec.rep) for spec in run_calls
    ]
    assert sequence == [
        ("p50-lenmid-low", "native-cold", "cold", 1),
        ("p50-lenmid-low", "native-warm", "warm", 1),
        ("p50-lenmid-high", "native-cold", "cold", 1),
        ("p50-lenmid-high", "native-warm", "warm", 1),
        ("p50-lenlong-low", "native-cold", "cold", 1),
        ("p50-lenlong-low", "native-warm", "warm", 1),
        ("p50-lenlong-high", "native-cold", "cold", 1),
        ("p50-lenlong-high", "native-warm", "warm", 1),
    ]
    assert [item[1:] for item in fake.calls if item[0] == "reset"] == [
        ("S", "native")
    ] * 4
    assert len([item for item in fake.calls if item[0] == "warmup"]) == 4
    for config_name in ("native-cold", "native-warm"):
        accept = (
            bench_run.config.cell_dir("S", config_name, "p50-lenmid-low", "smoke")
            / "accept.json"
        )
        assert accept.is_file()


def test_cmd_run_family_baseline_reps2_runs_full_sequence(
    bench_run, monkeypatch, tmp_path
):
    fake = _register_engine(bench_run, monkeypatch, tmp_path)
    args = _run_args(family="baseline", cell="all", reps=2, stage="smoke")
    assert bench_run.cmd_run(args) == 0
    run_calls = [item[1] for item in fake.calls if item[0] == "run"]
    sequence = [
        (spec.cell.cell_id, spec.group, spec.mode, spec.rep) for spec in run_calls
    ]
    assert sequence == [
        ("p50-lenmid-low", "native-cold", "cold", 1),
        ("p50-lenmid-low", "native-cold", "cold", 2),
        ("p50-lenmid-low", "native-warm", "warm", 1),
        ("p50-lenmid-low", "native-warm", "warm", 2),
        ("p50-lenmid-high", "native-cold", "cold", 1),
        ("p50-lenmid-high", "native-cold", "cold", 2),
        ("p50-lenmid-high", "native-warm", "warm", 1),
        ("p50-lenmid-high", "native-warm", "warm", 2),
        ("p50-lenlong-low", "native-cold", "cold", 1),
        ("p50-lenlong-low", "native-cold", "cold", 2),
        ("p50-lenlong-low", "native-warm", "warm", 1),
        ("p50-lenlong-low", "native-warm", "warm", 2),
        ("p50-lenlong-high", "native-cold", "cold", 1),
        ("p50-lenlong-high", "native-cold", "cold", 2),
        ("p50-lenlong-high", "native-warm", "warm", 1),
        ("p50-lenlong-high", "native-warm", "warm", 2),
    ]
    # 每 cold 轮前清态、每 warm 轮前预热：4 格 × 2 reps 各 8 次。
    assert len([item for item in fake.calls if item[0] == "reset"]) == 8
    assert len([item for item in fake.calls if item[0] == "warmup"]) == 8
    assert [item[1:] for item in fake.calls if item[0] == "reset"] == [
        ("S", "native")
    ] * 8
    accept = json.loads(
        (
            bench_run.config.cell_dir("S", "native-cold", "p50-lenmid-low", "smoke")
            / "accept.json"
        ).read_text(encoding="utf-8")
    )
    assert accept["total_rounds"] == 2
    assert accept["valid_rounds"] == 2
    assert [item["rep"] for item in accept["rounds"]] == [1, 2]


def test_cmd_run_family_single_cell_keeps_family_configs(
    bench_run, monkeypatch, tmp_path
):
    fake = _register_engine(bench_run, monkeypatch, tmp_path)
    _stub_dependencies(bench_run, monkeypatch)
    args = _run_args(family="overlap", cell="p50-lenlong-low", stage="smoke")
    assert bench_run.cmd_run(args) == 0
    run_calls = [item[1] for item in fake.calls if item[0] == "run"]
    sequence = [(spec.cell.cell_id, spec.group, spec.mode) for spec in run_calls]
    assert sequence == [
        ("p50-lenlong-low", "overlap-cold", "cold"),
        ("p50-lenlong-low", "overlap-warm", "warm"),
        ("p50-lenlong-low", "serial-cold", "cold"),
        ("p50-lenlong-low", "serial-warm", "warm"),
    ]


def test_cmd_run_family_warm_follows_cold_of_same_base(
    bench_run, monkeypatch, tmp_path
):
    fake = _register_engine(bench_run, monkeypatch, tmp_path, group="sticky-static")
    _stub_dependencies(bench_run, monkeypatch)
    args = _run_args(family="compare", cell="p50-lenmid-low", stage="smoke")
    assert bench_run.cmd_run(args) == 0
    run_calls = [item[1] for item in fake.calls if item[0] == "run"]
    assert [spec.group for spec in run_calls] == [
        "sticky-static-cold",
        "sticky-static-warm",
        "connector-cold",
        "connector-warm",
        "kvferry-cold",
        "kvferry-warm",
    ]


def test_cmd_run_dry_run_prints_family_plan(bench_run, monkeypatch, tmp_path, capsys):
    # dry-run 只打印计划：不注册副本、不桩依赖校验，layered 族带依赖组件
    # 的计划照常打印，不被依赖就绪校验阻断。
    args = _run_args(family="layered", cell="all", dry_run=True, stage=None)
    assert bench_run.cmd_run(args) == 0
    out = capsys.readouterr().out
    assert "family=layered" in out
    assert "configs=layered-cold,layered-warm,no-layered-cold,no-layered-warm" in out
    assert "p50-lenmid-low\tlayered-cold-1" in out


# ---- 单格跑与冷热规程（D232）：态定清态与预热 ----


def test_cmd_run_single_cell_cold_triggers_reset(bench_run, monkeypatch, tmp_path):
    fake = _register_engine(bench_run, monkeypatch, tmp_path, group="native")
    args = _run_args(cell="p0-lenshort-low", group="native-cold", stage="smoke")
    assert bench_run.cmd_run(args) == 0
    assert [item[0] for item in fake.calls] == ["reset", "run"]
    assert fake.calls[0] == ("reset", "S", "native")
    spec = fake.calls[1][1]
    assert spec.group == "native-cold"
    assert spec.mode == "cold"


def test_cmd_run_single_cell_warm_triggers_warmup(bench_run, monkeypatch, tmp_path):
    fake = _register_engine(bench_run, monkeypatch, tmp_path, group="native")
    args = _run_args(cell="p0-lenshort-low", group="native-warm", stage="smoke")
    assert bench_run.cmd_run(args) == 0
    assert [item[0] for item in fake.calls] == ["warmup", "run"]
    spec = fake.calls[1][1]
    assert spec.group == "native-warm"
    assert spec.mode == "warm"


def test_cmd_run_warm_assembly_mismatch_blocks(
    bench_run, monkeypatch, tmp_path, capsys
):
    _register_engine(bench_run, monkeypatch, tmp_path, group="native")
    _stub_dependencies(bench_run, monkeypatch)
    args = _run_args(cell="p0-lenshort-low", group="kvferry-warm", stage="smoke")
    assert bench_run.cmd_run(args) == 2
    assert "装配与登记组" in capsys.readouterr().err


def test_cmd_run_cold_round_rebuilds_assembly(bench_run, monkeypatch, tmp_path):
    fake = _register_engine(bench_run, monkeypatch, tmp_path, group="native")
    _stub_dependencies(bench_run, monkeypatch)
    args = _run_args(cell="p0-lenshort-low", group="kvferry-cold", stage="smoke")
    assert bench_run.cmd_run(args) == 0
    assert fake.registries["S"]["group"] == "kvferry"


# ---- 正式根冒烟行核对（D235）：核对键为组态名 × 格 × 态 ----


def test_find_missing_smoke_rows_when_no_summary(bench_run, monkeypatch, tmp_path):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    cells = bench_run.config.resolve_cells("p0-lenshort-low")
    missing = bench_run.find_missing_smoke_rows("S", ("native-cold",), cells)
    assert missing == [("p0-lenshort-low", "native-cold")]


def test_find_missing_smoke_rows_pass_when_row_present(
    bench_run, monkeypatch, tmp_path
):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    _write_smoke_summary(bench_run, "S", "native-cold", "p0-lenshort-low", "cold", 1)
    cells = bench_run.config.resolve_cells("p0-lenshort-low")
    assert bench_run.find_missing_smoke_rows("S", ("native-cold",), cells) == []


def test_cmd_run_blocks_prod_without_smoke_row(
    bench_run, monkeypatch, tmp_path, capsys
):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.setenv(bench_run.config.ENV_RECHECK_STAGE, "prod")
    args = _run_args(stage="prod")
    assert bench_run.cmd_run(args) == 2
    err = capsys.readouterr().err
    assert "native-cold" in err
    assert "冒烟根缺" in err
    assert "正式跑阻断" in err


def test_cmd_run_prod_passes_check_when_smoke_row_present(
    bench_run, monkeypatch, tmp_path
):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.setenv(bench_run.config.ENV_RECHECK_STAGE, "prod")
    _write_smoke_summary(bench_run, "S", "native-cold", "p0-lenshort-low", "cold", 1)
    args = _run_args(stage="prod")
    engine_error = sys.modules["loadgen"].EngineError
    # 冒烟行齐备后不再被护栏阻断，继续走到副本登记检查（假 loadgen 返回 None）。
    with pytest.raises(engine_error):
        bench_run.cmd_run(args)


def test_cmd_run_dry_run_not_blocked_by_missing_smoke(
    bench_run, monkeypatch, tmp_path, capsys
):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.setenv(bench_run.config.ENV_RECHECK_STAGE, "prod")
    args = _run_args(stage="prod", dry_run=True)
    assert bench_run.cmd_run(args) == 0
    out = capsys.readouterr().out
    assert "stage=prod" in out


# ---- collect 汇总（D232/D233）：按格 × 组态聚合 ----


def _write_valid_meta(bench_run, config_name, cell, mode, rep):
    record = bench_run.record
    run_dir = bench_run.config.round_dir("S", config_name, cell, mode, rep)
    record.init_round_tables(run_dir)
    record.write_run_meta(
        run_dir,
        {
            "tier": "S",
            "group": config_name,
            "cell": cell,
            "mode": mode,
            "rep": rep,
            "validity": {"valid": True},
            "metrics": {"ttft_ms": [10.0 + rep]},
        },
    )
    return run_dir


def test_aggregate_buckets_by_cell_and_config(bench_run, monkeypatch, tmp_path):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.delenv(bench_run.config.ENV_RECHECK_STAGE, raising=False)
    _write_valid_meta(bench_run, "native-cold", "p0-lenshort-low", "cold", 1)
    _write_valid_meta(bench_run, "native-cold", "p0-lenshort-low", "cold", 2)
    _write_valid_meta(bench_run, "native-warm", "p0-lenshort-low", "warm", 1)
    rows = bench_run.aggregate("S", None)
    assert len(rows) == 2
    assert rows[0]["group"] == "native-cold"
    assert rows[0]["mode"] == "cold"
    assert rows[0]["valid_reps"] == 2
    assert rows[1]["group"] == "native-warm"
    assert rows[1]["mode"] == "warm"
    assert rows[1]["valid_reps"] == 1


def test_aggregate_sorts_by_base_group_order(bench_run, monkeypatch, tmp_path):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.delenv(bench_run.config.ENV_RECHECK_STAGE, raising=False)
    _write_valid_meta(bench_run, "kvferry-cold", "p0-lenshort-low", "cold", 1)
    _write_valid_meta(bench_run, "native-cold", "p0-lenshort-low", "cold", 1)
    rows = bench_run.aggregate("S", None)
    assert [row["group"] for row in rows] == ["native-cold", "kvferry-cold"]


def test_cmd_collect_writes_config_name_rows(bench_run, monkeypatch, tmp_path, capsys):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    monkeypatch.delenv(bench_run.config.ENV_RECHECK_STAGE, raising=False)
    _write_valid_meta(bench_run, "native-cold", "p0-lenshort-low", "cold", 1)
    _write_valid_meta(bench_run, "kvferry-cold", "p0-lenshort-low", "cold", 1)
    args = types.SimpleNamespace(tier="S", group="native-cold", stage=None)
    assert bench_run.cmd_collect(args) == 0
    path = bench_run.config.summary_path("S")
    lines = path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    assert lines[1].startswith("S,native-cold,p0-lenshort-low,cold,1,")
    assert "写入 1 行" in capsys.readouterr().out


def test_cmd_collect_rejects_unknown_group(bench_run, monkeypatch, tmp_path):
    monkeypatch.setenv(bench_run.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    args = types.SimpleNamespace(tier="S", group="bogus", stage=None)
    with pytest.raises(ValueError, match="未知组态名|未知组"):
        bench_run.cmd_collect(args)
