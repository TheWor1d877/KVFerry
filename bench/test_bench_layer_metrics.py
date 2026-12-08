"""层间流水对照的 bench 侧自测（D113、D114）。

覆盖三块：两组注册与开关读数（组配置与 kvferry 一致，开关承载在 connector
配置键，bench 按臂装配注入）、层等待读数解析与分布聚合（日志行解析的
时间窗过滤与 id 归一、按层分桶、逐请求等待合计、分布读法分类三态）、对照
编排（fake 钩子与 fake 轮产物注入，不依赖 GPU 与真实 vLLM；完成数不一致或
轮判定无效即终止）。模块加载口径同 test_bench_recheck.py：config/record/
overlap_groups/recheck/layer_metrics/loadgen 以原名进 sys.modules 供
layered_check 引用，fixture 退出即还原。
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

_BENCH_DIR = Path(__file__).resolve().parent
_ORIGINAL_NAMES = (
    "config",
    "record",
    "overlap_groups",
    "recheck",
    "layer_metrics",
    "loadgen",
)


def _load_bench_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, _BENCH_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def bench():
    saved = {name: sys.modules.get(name) for name in _ORIGINAL_NAMES}
    bench_config = _load_bench_module("bench_lm_config", "config.py")
    sys.modules["config"] = bench_config
    try:
        bench_record = _load_bench_module("bench_lm_record", "record.py")
        sys.modules["record"] = bench_record
        bench_overlap = _load_bench_module("bench_lm_overlap", "overlap_groups.py")
        sys.modules["overlap_groups"] = bench_overlap
        bench_layer_metrics = _load_bench_module("layer_metrics", "layer_metrics.py")
        sys.modules["layer_metrics"] = bench_layer_metrics
        bench_recheck = _load_bench_module("recheck", "recheck.py")
        sys.modules["recheck"] = bench_recheck
        bench_loadgen = _load_bench_module("loadgen", "loadgen.py")
        sys.modules["loadgen"] = bench_loadgen
        bench_layered = _load_bench_module("layered_check", "layered_check.py")
        yield SimpleNamespace(
            config=bench_config,
            record=bench_record,
            layer_metrics=bench_layer_metrics,
            recheck=bench_recheck,
            loadgen=bench_loadgen,
            layered=bench_layered,
        )
    finally:
        for name, module in saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module


# ------------------------------------------------ 两组注册与开关读数（D113）


def test_layered_and_no_layered_groups_registered(bench):
    assert bench.layered.LAYERED_GROUP in bench.config.GROUPS
    assert bench.layered.NO_LAYERED_GROUP in bench.config.GROUPS
    assert bench.config.resolve_group("layered") == "layered"
    assert bench.config.resolve_group("no-layered") == "no-layered"


def test_group_spec_matches_kvferry(bench):
    # 两组组配置与 kvferry 组一致（D102 组机制）：存储、取回策略、预算需求、
    # offload 与依赖表逐键同值；开关键 layered_prefill 是两组专有。
    base_spec = bench.config.GROUP_SPEC["kvferry"]
    base_deps = bench.config.GROUP_DEPENDENCIES["kvferry"]
    for group in ("layered", "no-layered"):
        spec = bench.config.GROUP_SPEC[group]
        for key in (
            "storage",
            "fetch_policy",
            "needs_fetch_budget",
            "needs_connector_budget",
            "offload",
        ):
            assert spec[key] == base_spec[key], f"{group}.{key}"
        assert bench.config.GROUP_DEPENDENCIES[group] == base_deps


def test_layered_prefill_switch_readings(bench):
    # 开关读数（D113）：layered 组开、no-layered 组关、无开关语义的组返回
    # None 不注入键；非法值报错不猜。
    assert bench.config.group_layered_prefill("layered") is True
    assert bench.config.group_layered_prefill("no-layered") is False
    for group in ("kvferry", "native", "overlap", "fetch-all"):
        assert bench.config.group_layered_prefill(group) is None
    spec = bench.config.GROUP_SPEC["layered"]
    original = spec["layered_prefill"]
    try:
        spec["layered_prefill"] = "maybe"
        with pytest.raises(ValueError, match="取 on/off"):
            bench.config.group_layered_prefill("layered")
    finally:
        spec["layered_prefill"] = original


def test_switch_not_in_launch_params(bench):
    # 层间流水开关承载在 connector 配置键（D113），不经组启动参数传引擎
    # 副本（与 D102 重叠开关的承载点不同）。
    for group in ("layered", "no-layered"):
        params = bench.config.group_launch_params(group)
        assert not any("layered" in str(key) for key in params)


def test_connector_transfer_injects_both_states(bench, monkeypatch):
    # 装配注入两臂（D113）：layered 臂注入 True、no-layered 臂注入 False，
    # kvferry 组不带键走 connector 缺省 true。
    monkeypatch.setenv("KVFERRY_DECISION_ENDPOINT", "127.0.0.1:9200")
    monkeypatch.setenv("KVFERRY_STORAGE_ENDPOINT", "127.0.0.1:9100")
    monkeypatch.setenv("KVFERRY_KV_SPEC_BLOCK_BYTES", "7340032")
    extra = {
        group: bench.loadgen._kvferry_connector_transfer(group)[
            "kv_connector_extra_config"
        ]
        for group in ("layered", "no-layered", "kvferry")
    }
    assert extra["layered"]["layered_prefill_enabled"] is True
    assert extra["no-layered"]["layered_prefill_enabled"] is False
    assert "layered_prefill_enabled" not in extra["kvferry"]


def test_group_transfer_config_assembles_connector_for_both_groups(bench, monkeypatch):
    # 分组装配路径（KVFERRY_CONNECTOR_GROUPS）：两组必须命中 KVFerryConnector
    # 装配——漏分组会让引擎裸跑（无 connector、无决策查询），对照静默失效。
    monkeypatch.setenv("KVFERRY_DECISION_ENDPOINT", "127.0.0.1:9200")
    monkeypatch.setenv("KVFERRY_STORAGE_ENDPOINT", "127.0.0.1:9100")
    monkeypatch.setenv("KVFERRY_KV_SPEC_BLOCK_BYTES", "7340032")
    for group in ("layered", "no-layered"):
        transfer = bench.loadgen._group_transfer_config(group)
        assert transfer is not None, f"组 {group} 未装配 KVFerryConnector"
        assert transfer["kv_connector"] == "KVFerryConnector"
        assert "layered_prefill_enabled" in transfer["kv_connector_extra_config"]


# ------------------------------------------- 日志解析与 id 归一（D114、D125）


def _wait_line(timestamp: str, request_id: str, layer_no: int, wait_ms: int) -> str:
    return (
        f"(EngineCore pid=1) INFO {timestamp} [upstream.py:1] "
        f"kvferry layer wait request_id={request_id} layer_no={layer_no} "
        f"wait_ms={wait_ms} exit=assembled gear_blocks=0\n"
    )


def test_parse_layer_waits_window_and_normalization(bench, tmp_path):
    log = tmp_path / "engine-8000.log"
    log.write_text(
        # 窗口内两行：cmpl 包装 id 剥包装再剥轮前缀归一到轨迹请求空间。
        _wait_line("12-02 11:00:01", "cmpl-warm1-000000-0-a50b4f71", 0, 40)
        + _wait_line("12-02 11:00:02", "cmpl-warm1-000001-0-b4be55ce", 1, 20)
        # 窗外（起点前 5 秒、终点后 5 秒）与无时间戳行不收：追加式日志坑，
        # 不带时间窗的统计会把历史轮算进本轮。
        + _wait_line("12-02 10:59:55", "cmpl-warm1-000002-0-c1c1c1c1", 2, 999)
        + _wait_line("12-02 11:00:10", "cmpl-warm1-000003-0-d2d2d2d2", 3, 999)
        + "kvferry layer wait request_id=cmpl-warm1-000004-0-e3e3e3e3 layer_no=4 "
        "wait_ms=999 exit=assembled gear_blocks=0\n",
        encoding="utf-8",
    )
    rows = bench.layer_metrics.parse_layer_waits(
        log,
        "2026-12-02T11:00:00.000",
        "2026-12-02T11:00:05.000",
        mode="warm",
        rep=1,
    )
    assert [row["request_id"] for row in rows] == ["000000", "000001"]
    assert [(row["layer_no"], row["wait_ms"], row["exit_type"]) for row in rows] == [
        (0, 40, "assembled"),
        (1, 20, "assembled"),
    ]


def test_parse_layer_waits_missing_log_is_empty(bench, tmp_path):
    assert (
        bench.layer_metrics.parse_layer_waits(
            tmp_path / "nope.log",
            "2026-12-02T11:00:00.000",
            "2026-12-02T11:00:05.000",
            mode="warm",
            rep=1,
        )
        == []
    )


# ------------------------------------------------------- 分布聚合（D114）


def _rows():
    return [
        {"request_id": "r1", "layer_no": 0, "wait_ms": 120, "exit_type": "assembled"},
        {"request_id": "r1", "layer_no": 0, "wait_ms": 80, "exit_type": "failed"},
        {"request_id": "r2", "layer_no": 1, "wait_ms": 40, "exit_type": "deadline"},
        {"request_id": "r3", "layer_no": 3, "wait_ms": 100, "exit_type": "assembled"},
    ]


def test_bucket_layer_waits_by_layer(bench):
    buckets = bench.layer_metrics.bucket_layer_waits(_rows())
    assert set(buckets) == {0, 1, 3}
    assert buckets[0]["n"] == 2
    assert buckets[0]["total_ms"] == 200
    assert buckets[0]["mean_ms"] == pytest.approx(100.0)
    assert buckets[0]["p50_ms"] == 100
    assert buckets[0]["exits"] == {
        "assembled": 1,
        "failed": 1,
        "deadline": 0,
    }
    assert buckets[1]["total_ms"] == 40
    assert buckets[3]["n"] == 1


def test_per_request_wait_totals(bench):
    # 逐请求层等待时长总和（D114 prefill 等待时间读数）：同请求跨层累计。
    assert bench.layer_metrics.per_request_wait_totals(_rows()) == {
        "r1": 200,
        "r2": 40,
        "r3": 100,
    }
    assert bench.layer_metrics.per_request_wait_totals([]) == {}


def test_classify_front_concentrated(bench):
    # 前几层集中：最低四分之一层（层 0）的等待占比 200/300 ≥ 0.6，交付起
    # 步慢（控制通道或首块延迟大）。
    buckets = bench.layer_metrics.bucket_layer_waits(
        [
            {
                "request_id": "r1",
                "layer_no": 0,
                "wait_ms": 200,
                "exit_type": "assembled",
            },
            {
                "request_id": "r1",
                "layer_no": 1,
                "wait_ms": 40,
                "exit_type": "assembled",
            },
            {
                "request_id": "r2",
                "layer_no": 2,
                "wait_ms": 30,
                "exit_type": "assembled",
            },
            {
                "request_id": "r3",
                "layer_no": 3,
                "wait_ms": 30,
                "exit_type": "assembled",
            },
        ]
    )
    assert bench.layer_metrics.classify_layer_distribution(buckets) == (
        "front_concentrated"
    )


def test_classify_uniform(bench):
    # 全层均匀：等待分布在所有层且前几层占比低于阈值，带宽不够（层 KV 字
    # 节数除以单层计算时间超过可用带宽）。
    buckets = bench.layer_metrics.bucket_layer_waits(
        [
            {
                "request_id": "r1",
                "layer_no": 0,
                "wait_ms": 70,
                "exit_type": "assembled",
            },
            {
                "request_id": "r2",
                "layer_no": 1,
                "wait_ms": 70,
                "exit_type": "assembled",
            },
            {
                "request_id": "r3",
                "layer_no": 2,
                "wait_ms": 80,
                "exit_type": "assembled",
            },
            {
                "request_id": "r4",
                "layer_no": 3,
                "wait_ms": 80,
                "exit_type": "assembled",
            },
        ]
    )
    assert bench.layer_metrics.classify_layer_distribution(buckets) == "uniform"


def test_classify_insufficient(bench):
    buckets = bench.layer_metrics.bucket_layer_waits(_rows())
    # 有效层数低于下限（3 层）不给读法。
    assert bench.layer_metrics.classify_layer_distribution(buckets) == "insufficient"
    assert bench.layer_metrics.classify_layer_distribution({}) == "insufficient"


# ------------------------------------------------------- 对照编排


def _cell(bench, cell_id):
    return bench.config.parse_cell(cell_id)


def _plan(bench, tmp_path, cells, **overrides):
    return bench.layered.LayeredPlan(
        tier="S",
        cells=cells,
        model_path=tmp_path / "model",
        kv_pool_gib=2,
        replicas=1,
        port=8000,
        gateway="http://127.0.0.1:9000",
        engine_ports=(8000,),
        mode="warm",
        reps=1,
        **overrides,
    )


def _round_dir(bench, tmp_path, group, cell_id, rep=1):
    run_dir = bench.config.round_dir("S", group, cell_id, "warm", rep)
    run_dir.mkdir(parents=True, exist_ok=True)
    return run_dir


def _write_round_artifacts(bench, tmp_path, group, cell_id, *, n_completed, rep=1):
    run_dir = _round_dir(bench, tmp_path, group, cell_id, rep)
    # 两组轮时间窗错开（真实编排串行跑，窗口不重叠）：引擎日志行只落在
    # layered 组窗口内——no-layered 组引擎层间流水关闭（D113），不打层等待
    # 行，等待读数按轮时间窗解析后为空。
    offset = 10 if group == "no-layered" else 0
    bench.record.write_run_meta(
        run_dir,
        {
            "group": group,
            "cell": cell_id,
            "mode": "warm",
            "rep": rep,
            "trace_sha256": f"sha-{cell_id}",
            "started_at": f"2026-12-02T11:00:{offset:02d}.000",
            "finished_at": f"2026-12-02T11:00:{offset + 5:02d}.000",
            "metrics": {"n_completed": n_completed},
        },
    )
    for index in range(n_completed):
        bench.record.append_jsonl(
            run_dir / "loadgen.log",
            {
                "event": "request_done",
                "request_id": f"warm{rep}-{index:06d}",
                "ttft_ms": 100.0 + index,
            },
        )
    return run_dir


def _write_engine_log(bench, tmp_path, layer_waits):
    log_dir = bench.config.logs_dir("S")
    log_dir.mkdir(parents=True, exist_ok=True)
    log = log_dir / "engine-8000.log"
    lines = "".join(
        _wait_line("12-02 11:00:01", f"cmpl-warm1-{rid:06d}-0-a50b4f71", layer, ms)
        for rid, layer, ms in layer_waits
    )
    log.write_text(lines, encoding="utf-8")


def _fake_runner(bench, tmp_path, n_completed):
    calls: list[tuple[str, str, int]] = []

    def runner(cell, group, rep):
        calls.append((cell.cell_id, group, rep))
        _write_round_artifacts(
            bench, tmp_path, group, cell.cell_id, n_completed=n_completed, rep=rep
        )
        return {
            "valid": True,
            "reasons": [],
            "run_dir": str(
                bench.config.round_dir("S", group, cell.cell_id, "warm", rep)
            ),
        }

    runner.calls = calls
    return runner


def test_run_layered_check_report(bench, tmp_path, monkeypatch):
    # 成功路径：两档 × 两态组 × 1 轮，报告两档分节、主干列同表、层等待从
    # 引擎日志按轮时间窗解析后进每层分布与读法分类。
    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    _write_engine_log(
        bench, tmp_path, [(0, 0, 200), (1, 1, 40), (2, 2, 30), (3, 3, 30)]
    )
    plan = _plan(
        bench,
        tmp_path,
        (_cell(bench, "p50-lenmid-low"), _cell(bench, "p50-lenmid-high")),
    )
    calls: list[tuple[str, int]] = []

    def hook(cell, group, rep):
        calls.append((group, rep))

    summary = bench.layered.run_layered_check(
        plan,
        engine_hook=hook,
        round_runner=_fake_runner(bench, tmp_path, n_completed=3),
        root=tmp_path / "bench-root",
    )
    # 两态两组都被拉起（调用序为档×组×轮）。
    assert {group for group, _ in calls} == set(bench.layered.LAYERED_GROUPS)
    report = json.loads((Path(summary["report_dir"]) / "report.json").read_text())
    for cell_id in ("p50-lenmid-low", "p50-lenmid-high"):
        cell_section = report["cells"][cell_id]
        layered = cell_section["groups"]["layered"]
        no_layered = cell_section["groups"]["no-layered"]
        # 层间组：层等待 4 条（引擎日志按轮时间窗解析），TTFT 与 prefill 等
        # 待分布出数；逐请求等待合计 [200,40,30,30] 的 p50 为 35；读法按层
        # 0 占 200/300 ≥ 0.6 判前几层集中。
        assert layered["n_wait_records"] == 4
        assert layered["ttft_p50_ms"] == pytest.approx(101.0)
        assert layered["prefill_wait_p50_ms"] == pytest.approx(35.0)
        # 层号键经 JSON 落盘为字符串（桶内 layer_no 字段保 int 读数）。
        assert {int(k) for k in layered["layer_distribution"]} == {0, 1, 2, 3}
        assert layered["distribution_reading"] == "front_concentrated"
        # 主干组同表：TTFT 出数，等待与分布列记空、读法 insufficient（无逐
        # 层读数，对照承载在 TTFT 列）。
        assert no_layered["ttft_p50_ms"] == pytest.approx(101.0)
        assert no_layered["n_wait_records"] == 0
        assert no_layered["layer_distribution"] == {}
        assert no_layered["distribution_reading"] == "insufficient"
        assert no_layered["prefill_wait_p50_ms"] is None


def test_run_layered_check_single_group_single_cell(bench, tmp_path, monkeypatch):
    # 冒烟切片口径：单格单组也成立，报告只含被跑的组，不补未被跑的组。
    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    _write_engine_log(bench, tmp_path, [(0, 0, 200)])
    plan = _plan(
        bench,
        tmp_path,
        (_cell(bench, "p50-lenmid-high"),),
        groups=("layered",),
    )
    calls: list[tuple[str, int]] = []

    def hook(cell, group, rep):
        calls.append((group, rep))

    summary = bench.layered.run_layered_check(
        plan,
        engine_hook=hook,
        round_runner=_fake_runner(bench, tmp_path, n_completed=3),
        root=tmp_path / "bench-root",
    )
    assert calls == [("layered", 1)]
    assert set(summary["cells"]) == {"p50-lenmid-high"}
    assert set(summary["cells"]["p50-lenmid-high"]["groups"]) == {"layered"}


def test_run_layered_check_terminates_on_count_mismatch(bench, tmp_path, monkeypatch):
    # 组间完成数不一致即终止：对照不成立，不产出报告。
    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    plan = _plan(
        bench,
        tmp_path,
        (_cell(bench, "p50-lenmid-low"), _cell(bench, "p50-lenmid-high")),
    )
    state = {"n": 3}

    def runner(cell, group, rep):
        state["n"] += 0 if group == "layered" else 1
        _write_round_artifacts(
            bench, tmp_path, group, cell.cell_id, n_completed=state["n"], rep=rep
        )
        return {
            "valid": True,
            "reasons": [],
            "run_dir": str(
                bench.config.round_dir("S", group, cell.cell_id, "warm", rep)
            ),
        }

    with pytest.raises(bench.layered.LayeredCheckError, match="完成数不一致"):
        bench.layered.run_layered_check(
            plan,
            engine_hook=lambda cell, group, rep: None,
            round_runner=runner,
            root=tmp_path / "bench-root",
        )


def test_run_layered_check_keeps_quarantine_rounds(bench, tmp_path, monkeypatch):
    # 轮判定沿用 recheck 口径：判定无效（落 quarantine）的轮照样进对照——
    # 低压档压力判定在 S 档为常态不过，组间完成数一致与轨迹指纹兜底。
    monkeypatch.setenv(bench.config.ENV_DATA_ROOT, str(tmp_path / "data"))
    plan = _plan(
        bench,
        tmp_path,
        (_cell(bench, "p50-lenmid-low"), _cell(bench, "p50-lenmid-high")),
    )

    def runner(cell, group, rep):
        _write_round_artifacts(
            bench, tmp_path, group, cell.cell_id, n_completed=3, rep=rep
        )
        return {
            "valid": False,
            "reasons": ["低压档要求队列非空占比低于 20%"],
            "run_dir": str(
                bench.config.round_dir("S", group, cell.cell_id, "warm", rep)
            ),
        }

    summary = bench.layered.run_layered_check(
        plan,
        engine_hook=lambda cell, group, rep: None,
        round_runner=runner,
        root=tmp_path / "bench-root",
    )
    assert set(summary["cells"]) == {"p50-lenmid-low", "p50-lenmid-high"}
    for cell_section in summary["cells"].values():
        for group in ("layered", "no-layered"):
            assert cell_section["groups"][group]["ttft_p50_ms"] == pytest.approx(101.0)


def test_report_dir_rejects_existing(bench, tmp_path):
    existing = tmp_path / "existing"
    existing.mkdir()
    plan = _plan(
        bench,
        tmp_path,
        (_cell(bench, "p50-lenmid-low"), _cell(bench, "p50-lenmid-high")),
    )
    with pytest.raises(RuntimeError, match="拒绝覆盖"):
        bench.layered.report_dir(tmp_path / "root", plan, explicit=existing)


# ---- --mode 取值统一与 warm 预热分支（D235） ----


def test_layered_plan_rejects_unknown_mode(bench, tmp_path):
    # mode 取值统一 cold / warm（D235）：构造期校验，非法取值拒绝编排。
    with pytest.raises(ValueError, match="cold/warm"):
        bench.layered.LayeredPlan(
            tier="S",
            cells=(_cell(bench, "p50-lenmid-low"),),
            model_path=tmp_path / "model",
            kv_pool_gib=2,
            replicas=1,
            port=8000,
            gateway="http://127.0.0.1:9000",
            engine_ports=(8000,),
            mode="hot",
            reps=1,
        )


def test_layered_check_mode_defaults_to_warm_and_rejects_hot(bench):
    # --mode 缺省 warm、cold/warm 合法、hot 被 argparse choices 拒绝。
    parser = bench.layered.build_parser()
    assert bench.layered.DEFAULT_LAYERCHECK_MODE == "warm"
    assert parser.parse_args(["--tier", "S"]).mode == "warm"
    assert parser.parse_args(["--tier", "S", "--mode", "warm"]).mode == "warm"
    assert parser.parse_args(["--tier", "S", "--mode", "cold"]).mode == "cold"
    with pytest.raises(SystemExit):
        parser.parse_args(["--tier", "S", "--mode", "hot"])


def test_make_round_runner_share_warmup_skips_second_group_warmup(
    bench, tmp_path, monkeypatch
):
    # 共用预热冒烟开关：share_warmup 时首臂照常预热写块，第二臂跳过预热
    # 直接吃首臂写入存储的块；正式轮与清单同步窗不受开关影响。
    plan = _plan(
        bench,
        tmp_path,
        (_cell(bench, "p50-lenmid-low"),),
        share_warmup=True,
    )
    warmup_groups: list[str] = []
    monkeypatch.setattr(
        bench.loadgen,
        "warmup_round",
        lambda spec: warmup_groups.append(spec.group),
    )
    run_groups: list[str] = []
    monkeypatch.setattr(
        bench.loadgen,
        "run_round",
        lambda spec: (
            run_groups.append(spec.group) or {"run_dir": str(tmp_path / "run")}
        ),
    )
    sleeps: list[float] = []
    monkeypatch.setattr(bench.layered, "time", SimpleNamespace(sleep=sleeps.append))
    runner = bench.layered.make_round_runner(plan)
    cell = _cell(bench, "p50-lenmid-low")
    runner(cell, "layered", 1)
    runner(cell, "no-layered", 1)
    # 首臂预热、第二臂跳过；两臂都走正式轮与同步窗。
    assert warmup_groups == ["layered"]
    assert run_groups == ["layered", "no-layered"]
    assert len(sleeps) == 2


# ---- connector 账本汇总（M1） ----


def _write_ledger(path, events):
    with open(path, "w", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps(event, ensure_ascii=False) + "\n")


def test_summarize_ledger_takes_last_lifecycle(bench, tmp_path):
    path = tmp_path / "connector_ledger.jsonl"
    _write_ledger(
        path,
        [
            {"t_ms": 100, "event": "register", "request_id": "r1", "blocks": 2},
            {"t_ms": 110, "event": "first_frame", "request_id": "r1", "blocks": 2},
            {"t_ms": 120, "event": "layer_ready", "request_id": "r1", "layer_no": 0},
            {
                "t_ms": 200,
                "event": "done",
                "request_id": "r1",
                "blocks": 2,
                "completed": 2,
                "failed": 0,
                "bytes": 128,
                "duration_ms": 100,
                "result": "ok",
            },
            {
                "t_ms": 300,
                "event": "admission",
                "request_id": "r1",
                "result": "admit",
                "blocks": 2,
                "queue_blocks": 0,
                "rate_bytes_per_ms": 5,
                "est_ms": 10,
                "remaining_ms": 500,
            },
            {"t_ms": 310, "event": "register", "request_id": "r1", "blocks": 2},
            {"t_ms": 330, "event": "first_frame", "request_id": "r1", "blocks": 2},
            {"t_ms": 340, "event": "layer_ready", "request_id": "r1", "layer_no": 0},
            {
                "t_ms": 360,
                "event": "done",
                "request_id": "r1",
                "blocks": 2,
                "completed": 2,
                "failed": 0,
                "bytes": 128,
                "duration_ms": 50,
                "result": "ok",
            },
            {
                "t_ms": 50,
                "event": "admission",
                "request_id": "r2",
                "result": "reject",
                "blocks": 2,
                "queue_blocks": 3,
                "rate_bytes_per_ms": 2,
                "est_ms": 700,
                "remaining_ms": 500,
                "reason": "queue_overrun",
            },
        ],
    )
    summary = bench.layered.summarize_ledger(path)
    assert summary["requests"] == 2
    assert summary["admitted"] == 1
    assert summary["rejected"] == 1
    assert summary["queue_overrun"] == 1
    assert summary["rate_bytes_per_ms_p50"] == 3.5
    assert summary["queue_blocks_p50"] == 1.5
    assert summary["queue_blocks_max"] == 3
    assert summary["est_ms_p50"] == 355
    assert summary["remaining_ms_p50"] == 500
    assert summary["first_frame_ms_p50"] == 20
    assert summary["first_layer_ms_p50"] == 30
    assert summary["done"] == 1
    assert summary["abort"] == 0
    assert summary["completed_blocks"] == 2
    assert summary["failed_blocks"] == 0
    assert summary["est_ms_gt_remaining_ms"] == 1


def test_summarize_ledger_missing_file_is_skipped(bench, tmp_path):
    summary = bench.layered.summarize_ledger(tmp_path / "missing.jsonl")
    assert "skipped" in summary
