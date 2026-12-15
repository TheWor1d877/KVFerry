"""钩子上报通路与聚合器测试（D88）。

通道是聚合随查询携带（D88）：打点喂进进程内聚合器，聚合三项由决策客户端
组装请求时携带。sink 与 clock 注入，不做真实 IO；覆盖打点字段、开关缺省
true 与关闭路径、sink 失败不阻塞请求路径、聚合器滑窗、调度循环挂接产生
上报、chunk 边界与批组成的调度输出提取。
"""

import threading
from types import SimpleNamespace

import pytest
from vllm.config.kv_transfer import KVTransferConfig
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole

import kvferry_connector.upstream as upstream
from kvferry_connector.hooks import (
    DEFAULT_HOOK_REPORT_ENABLED,
    HOOK_KIND_CHUNK,
    HOOK_KIND_STEP,
    HOOK_REPORT_ENABLED_KEY,
    HOOK_STEP_WINDOW,
    HookAggregator,
    HookReport,
    HookReporter,
    batch_composition,
    chunk_boundaries,
    emit_chunk_boundaries,
    emit_step,
    report_enabled,
)
from kvferry_connector.upstream import KVFerryConnector


class FakeClock:
    """可手动推进的单调时钟，返回毫秒（R54 口径）。"""

    def __init__(self, now: int = 1000) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


def make_reporter(reports, clock=None, enabled=True):
    return HookReporter(
        sink=lambda r: reports.append(r),
        enabled=enabled,
        clock=clock,
    )


def test_default_enabled_true():
    """开关缺省 true（D88）。"""
    assert DEFAULT_HOOK_REPORT_ENABLED is True
    assert HookReporter().enabled is True


def test_report_enabled_key_default():
    """配置键 hook_report_enabled 缺省 true，显式 false 关闭（D88）。"""
    assert report_enabled({}) is True
    assert report_enabled({HOOK_REPORT_ENABLED_KEY: False}) is False
    assert report_enabled({HOOK_REPORT_ENABLED_KEY: True}) is True
    assert report_enabled(None) is True


def test_step_report_fields():
    """step 推进各打一条上报，步时间取相邻推进间隔，批组成随报携带（D88）。"""
    reports = []
    clock = FakeClock(1000)
    reporter = make_reporter(reports, clock)
    reporter.on_step(decode_batch=4, prefill_tokens=1024)
    clock.advance(50)
    reporter.on_step(decode_batch=4, prefill_tokens=1024)
    assert len(reports) == 2
    first, second = reports
    assert first.kind == HOOK_KIND_STEP
    assert first.step_ms == 0
    assert first.monotonic_ms == 1000
    assert first.decode_batch == 4
    assert first.prefill_tokens == 1024
    assert second.step_ms == 50
    assert second.monotonic_ms == 1050


def test_chunk_report_fields():
    """prefill chunk 边界各打一条上报，字段为请求 id、段量与末端标记（D88）。"""
    reports = []
    clock = FakeClock(2000)
    reporter = make_reporter(reports, clock)
    reporter.on_chunk(
        request_id="req-1",
        chunk_tokens=512,
        final_chunk=False,
        decode_batch=2,
        prefill_tokens=512,
    )
    clock.advance(30)
    reporter.on_chunk(request_id="req-1", chunk_tokens=128, final_chunk=True)
    assert len(reports) == 2
    first, last = reports
    assert first.kind == HOOK_KIND_CHUNK
    assert first.request_id == "req-1"
    assert first.chunk_tokens == 512
    assert first.final_chunk is False
    assert first.decode_batch == 2
    assert last.final_chunk is True
    assert last.chunk_tokens == 128
    assert last.monotonic_ms == 2030


def test_disabled_sends_nothing():
    """关闭后不上报：不构造报文不调用 sink，步时间计次也不推进（D88）。"""
    reports = []
    reporter = make_reporter(reports, enabled=False)
    reporter.on_step(decode_batch=4)
    reporter.on_chunk(request_id="req-1", chunk_tokens=64, final_chunk=True)
    assert reports == []
    # 重新开启后首条 step 上报无前序间隔，不把关闭期间的推进算成步时间。
    reporter2 = make_reporter(reports, enabled=True)
    reporter2.on_step()
    assert len(reports) == 1
    assert reports[0].step_ms == 0


def test_sink_failure_does_not_block():
    """sink 抛异常不阻塞请求路径：打点入口不抛、后续上报继续（D88、R58）。"""
    calls = []

    def bad_sink(report: HookReport) -> None:
        calls.append(report.kind)
        raise RuntimeError("sink down")

    reporter = HookReporter(sink=bad_sink)
    reporter.on_step()
    reporter.on_chunk(request_id="req-1", chunk_tokens=64, final_chunk=True)
    assert calls == [HOOK_KIND_STEP, HOOK_KIND_CHUNK]


def test_sink_failure_does_not_block_concurrent():
    """钩子打点不阻塞请求路径：多请求并发打点互不阻塞且全部入收（D88、R58）。"""
    reports = []
    reporter = HookReporter(sink=reports.append)
    threads = [
        threading.Thread(target=reporter.on_step, kwargs=dict(decode_batch=i))
        for i in range(8)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5)
    assert len(reports) == 8


def test_chunk_boundaries_from_scheduler_output():
    """chunk 边界判定：覆盖到 prefill 末端的调度记 final，段中 chunk 否（D88）。"""
    mid = type("Req", (), {})()
    mid.req_id = "req-mid"
    mid.num_computed_tokens = 1024
    mid.prefill_token_ids = [0] * 4096
    tail = type("Req", (), {})()
    tail.req_id = "req-tail"
    tail.num_computed_tokens = 3072
    tail.prefill_token_ids = [0] * 4096
    output = type("Out", (), {})()
    output.scheduled_new_reqs = [mid, tail]
    output.num_scheduled_tokens = {"req-mid": 1024, "req-tail": 1024}
    boundaries = chunk_boundaries(output)
    assert [b.request_id for b in boundaries] == ["req-mid", "req-tail"]
    assert boundaries[0].chunk_tokens == 1024
    assert boundaries[0].final_chunk is False
    assert boundaries[1].final_chunk is True


def test_batch_composition_from_scheduler_output():
    """批组成提取：decode 请求数与 prefill 段量（D88）。"""
    new_req = type("Req", (), {})()
    new_req.req_id = "req-new"
    output = type("Out", (), {})()
    output.scheduled_new_reqs = [new_req]
    output.num_scheduled_tokens = {"req-new": 2048, "req-dec-a": 1, "req-dec-b": 1}
    output.total_num_scheduled_tokens = 2050
    batch = batch_composition(output)
    assert batch.decode_batch == 2
    assert batch.prefill_tokens == 2048


def test_emit_helpers_pass_composition():
    """组合入口把批组成同时带入 step 与 chunk 上报（D88）。"""
    reports = []
    reporter = make_reporter(reports)
    output = type("Out", (), {})()
    new_req = type("Req", (), {})()
    new_req.req_id = "req-new"
    new_req.num_computed_tokens = 1024
    new_req.prefill_token_ids = [0] * 2048
    output.scheduled_new_reqs = [new_req]
    output.num_scheduled_tokens = {"req-new": 1024}
    output.total_num_scheduled_tokens = 1024
    emit_step(reporter, output)
    emit_chunk_boundaries(reporter, output)
    assert len(reports) == 2
    step, chunk = reports
    assert step.kind == HOOK_KIND_STEP
    assert step.prefill_tokens == 1024
    assert step.decode_batch == 0
    assert chunk.kind == HOOK_KIND_CHUNK
    assert chunk.request_id == "req-new"
    assert chunk.final_chunk is True
    assert chunk.prefill_tokens == 1024


def test_degenerate_scheduler_output():
    """缺字段与空调度的调度输出按空处理，不抛异常（D88）。"""
    assert chunk_boundaries(None) == ()
    assert batch_composition(None).decode_batch == 0
    empty = type("Out", (), {})()
    empty.scheduled_new_reqs = []
    empty.num_scheduled_tokens = {}
    empty.total_num_scheduled_tokens = 0
    assert chunk_boundaries(empty) == ()
    batch = batch_composition(empty)
    assert batch.decode_batch == 0
    assert batch.prefill_tokens == 0


# --------------------------------------------------------------- 聚合器（D88）


def test_aggregator_sliding_window():
    """聚合器滑窗平均步时间、最近批组成，非正样本忽略（D88）。"""
    agg = HookAggregator()
    assert (agg.avg_step_ms(), agg.decode_batch(), agg.prefill_tokens()) == (0, 0, 0)
    for step in (40, 60, 50):
        agg.feed(
            HookReport(
                kind=HOOK_KIND_STEP,
                monotonic_ms=0,
                step_ms=step,
                decode_batch=8,
                prefill_tokens=1024,
            )
        )
    assert agg.avg_step_ms() == 50
    assert (agg.decode_batch(), agg.prefill_tokens()) == (8, 1024)
    # chunk 上报的批组成同样进聚合器（D88）。
    agg.feed(
        HookReport(
            kind=HOOK_KIND_CHUNK, monotonic_ms=0, decode_batch=2, prefill_tokens=4096
        )
    )
    assert (agg.decode_batch(), agg.prefill_tokens()) == (2, 4096)
    # 非正步时间样本不进窗口（D88）。
    agg.feed(HookReport(kind=HOOK_KIND_STEP, monotonic_ms=0, step_ms=0))
    assert agg.avg_step_ms() == 50


def test_aggregator_window_shift():
    """滑窗移出旧样本：近期平均取窗口末端样本（D88）。"""
    agg = HookAggregator()
    for _ in range(HOOK_STEP_WINDOW):
        agg.feed(HookReport(kind=HOOK_KIND_STEP, monotonic_ms=0, step_ms=100))
    assert agg.avg_step_ms() == 100
    for _ in range(HOOK_STEP_WINDOW):
        agg.feed(HookReport(kind=HOOK_KIND_STEP, monotonic_ms=0, step_ms=20))
    assert agg.avg_step_ms() == 20


def test_aggregator_p50_step_ms_odd_samples():
    """p50 步时间聚合，奇数样本取中间样本（D136）。"""
    agg = HookAggregator()
    assert agg.p50_step_ms() == 0.0
    for step in (40, 10, 50):
        agg.feed(HookReport(kind=HOOK_KIND_STEP, monotonic_ms=0, step_ms=step))
    assert agg.p50_step_ms() == 40.0


def test_aggregator_p50_step_ms_even_samples():
    """p50 步时间聚合，偶数样本取中间两值均值（D136）。"""
    agg = HookAggregator()
    for step in (40, 10, 50, 60):
        agg.feed(HookReport(kind=HOOK_KIND_STEP, monotonic_ms=0, step_ms=step))
    # 排序后 (10, 40, 50, 60)，中间两值 40 与 50 取均值。
    assert agg.p50_step_ms() == 45.0


def test_aggregator_p50_step_ms_window_and_zero_samples():
    """p50 与平均同窗取数：滑窗移出与非正样本忽略口径一致（D88、D136）。"""
    agg = HookAggregator()
    for _ in range(HOOK_STEP_WINDOW):
        agg.feed(HookReport(kind=HOOK_KIND_STEP, monotonic_ms=0, step_ms=100))
    assert agg.p50_step_ms() == 100.0
    assert agg.avg_step_ms() == 100
    # 滑窗移出最旧样本：窗口为 15 条 100 与 1 条 50，中位仍取 100（D88）。
    agg.feed(HookReport(kind=HOOK_KIND_STEP, monotonic_ms=0, step_ms=50))
    assert agg.p50_step_ms() == 100.0
    assert agg.avg_step_ms() == 97
    # 非正步时间样本不进窗口，p50 不受影响（D88）。
    agg.feed(HookReport(kind=HOOK_KIND_STEP, monotonic_ms=0, step_ms=0))
    assert agg.p50_step_ms() == 100.0


def test_aggregator_reporter_wiring():
    """聚合器作为打点器 sink 接线：打点即聚合，读数供请求携带（D88、D67）。"""
    agg = HookAggregator()
    reporter = HookReporter(sink=agg.feed, clock=FakeClock(1000))
    reporter.on_step()
    reporter.on_step(decode_batch=8, prefill_tokens=1024, now_ms=1050)
    assert agg.avg_step_ms() == 50
    assert (agg.decode_batch(), agg.prefill_tokens()) == (8, 1024)


# --------------------------------------------------------------- 调度循环挂接（D88）


@pytest.fixture
def clean_hub():
    """进程内装配中心隔离：挂接用例不残留 scheduler 侧连接线。"""
    upstream.reset_assembly_hub()
    yield
    upstream.reset_assembly_hub()


def _sched_output(new_reqs, scheduled, total):
    output = type("Out", (), {})()
    output.scheduled_new_reqs = new_reqs
    output.num_scheduled_tokens = scheduled
    output.total_num_scheduled_tokens = total
    return output


def _hook_connector(hooks, extra, clock=None):
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config={
            "model_identity": "Qwen/Qwen3-1.7B@r20261213",
            **extra,
        },
    )
    vllm_config = SimpleNamespace(
        kv_transfer_config=cfg,
        cache_config=SimpleNamespace(block_size=4),
    )
    return KVFerryConnector(
        vllm_config,
        KVConnectorRole.SCHEDULER,
        None,
        hooks=hooks,
        clock=clock,
        block_size=4,
    )


def test_connector_step_loop_feeds_aggregator(clean_hub):
    """调度循环挂接产生上报：build_connector_meta 每 step 打点喂进聚合器（D88）。"""
    agg = HookAggregator()
    clock = FakeClock(1000)
    connector = _hook_connector(
        agg, {"hook_report_enabled": True, "block_size": 4}, clock
    )
    new_req = type("Req", (), {})()
    new_req.req_id = "req-new"
    new_req.num_computed_tokens = 1024
    new_req.prefill_token_ids = [0] * 2048
    output = _sched_output([new_req], {"req-new": 1024}, 1024)
    connector.build_connector_meta(output)
    # 首条 step 上报无前序间隔，步时间不进窗口；chunk 边界把 prefill 段量带进聚合器。
    assert (agg.avg_step_ms(), agg.decode_batch(), agg.prefill_tokens()) == (0, 0, 1024)
    clock.advance(60)
    connector.build_connector_meta(output)
    assert agg.avg_step_ms() == 60
    assert agg.decode_batch() == 0


def test_connector_disabled_hooks_leave_aggregator_empty(clean_hub):
    """开关关闭后调度循环不打点不聚合：聚合器无数据，请求聚合值取零值（D88）。"""
    agg = HookAggregator()
    connector = _hook_connector(agg, {"hook_report_enabled": False, "block_size": 4})
    new_req = type("Req", (), {})()
    new_req.req_id = "req-new"
    new_req.num_computed_tokens = 0
    new_req.prefill_token_ids = [0] * 64
    connector.build_connector_meta(_sched_output([new_req], {"req-new": 64}, 64))
    assert (agg.avg_step_ms(), agg.decode_batch(), agg.prefill_tokens()) == (0, 0, 0)
