"""逐层等待出口测试（D111/D112/D114、D148/D149、R75）。

等待回调经 worker 角色 connector 注入驱动：注册期层名表换算层号，等待集合
取本步 meta 计划（层段数覆盖层号才等待，D148），层事件聚合器与块状态表注入
替身，时钟手动推进，不 sleep、不连网络。层事件由段回执驱动（D149），等待
出口打点字段按 11.1 日志节校验（打点不改变业务行为）。段粒度提前写（D149、
R49 同步段写）用带段就绪访问口的接收侧替身驱动，覆盖段就绪即写段记账、层
出口按段提前放行、请求级路径防双写与单层形态整块路径回归。
"""

import logging
from types import SimpleNamespace

import pytest
import torch
from vllm.config.compilation import CompilationMode, CUDAGraphMode
from vllm.config.kv_transfer import KVTransferConfig
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole

import kvferry_connector.upstream as upstream
from kvferry_connector.hooks import HookAggregator
from kvferry_connector.layer import LayerAggregator
from kvferry_connector.scheduler import AbortEvent
from kvferry_connector.state import BlockState, BlockTable
from kvferry_connector.upstream import (
    KVFerryConnector,
    KVFerryConnectorMetadata,
    KVFerryConnectorStats,
    LoadPlan,
)

BLOCK_SPAN = 64


class FakeClock:
    """可手动推进的单调时钟，返回毫秒。"""

    def __init__(self, now: int = 1000) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


class FakeBlockStates:
    """注入的块状态视图（D112）：读注入的块表，档位块数可注。"""

    def __init__(self, table: BlockTable, gear_blocks: int = 0) -> None:
        self._table = table
        self._gear_blocks = gear_blocks

    def state(self, request_id: str, block_id: str) -> str | None:
        record = self._table.get(request_id, block_id)
        return None if record is None else record.state.value

    def gear_blocks(self) -> int:
        return self._gear_blocks


def _worker_connector(
    aggregator: LayerAggregator,
    hooks: HookAggregator,
    *,
    block_states: FakeBlockStates | None = None,
    clock: FakeClock | None = None,
    poll_advance_ms: int = 0,
    layered: bool = True,
    compilation_config: SimpleNamespace | None = None,
) -> KVFerryConnector:
    now = clock or FakeClock()
    extra = {
        "block_size": 4,
        "model_identity": "Qwen/Qwen3-1.7B@r20261213",
    }
    if not layered:
        # D113 层间流水降级开关：关闭时等待回调直接返回。
        extra["layered_prefill_enabled"] = False
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config=extra,
    )
    fields: dict = {
        "kv_transfer_config": cfg,
        "cache_config": SimpleNamespace(block_size=4),
    }
    if compilation_config is not None:
        fields["compilation_config"] = compilation_config
    vllm_config = SimpleNamespace(**fields)
    poll = (lambda: now.advance(poll_advance_ms)) if poll_advance_ms else None
    return KVFerryConnector(
        vllm_config,
        KVConnectorRole.WORKER,
        None,
        hooks=hooks,
        clock=now,
        block_size=4,
        layer_aggregator=aggregator,
        block_states=block_states,
        layer_wait_poll=poll,
    )


def _register_layers(connector: KVFerryConnector) -> None:
    # 注册期层名表：kv_caches 键序即层序（D111）。
    connector.register_kv_caches(
        {
            "layer0": torch.zeros(2, BLOCK_SPAN, dtype=torch.uint8),
            "layer1": torch.zeros(2, BLOCK_SPAN, dtype=torch.uint8),
        }
    )


def _plan(
    request_id: str = "r1",
    hashes: tuple[str, ...] = ("h0", "h1"),
    *,
    num_layers: int = 1,
    deadlines: tuple[int, ...] = (1030, 1030),
    done: bool = False,
) -> LoadPlan:
    # D148 计划只带层段数：每块参与全部层段，缺省 1 即单层段形态（仅层 0
    # 等待）；0 表示主干形态，等待回调直接跳过。
    return LoadPlan(
        request_id=request_id,
        block_hashes=hashes,
        vllm_block_ids=(7, 8),
        block_seq_start=0,
        block_size=4,
        done=done,
        num_layers=num_layers,
        block_deadlines=deadlines,
    )


def _arm_meta(connector: KVFerryConnector, *plans: LoadPlan) -> None:
    connector.bind_connector_metadata(KVFerryConnectorMetadata(loads=plans))


def _seed_layer_event(
    aggregator: LayerAggregator, request_id: str, layer_no: int
) -> None:
    # 直接登记整层块数并喂齐段回执，产生层事件（D109/D149）。
    aggregator.register(request_id, layer_no, 1)
    aggregator.record(request_id, "assembled", layer_no, 0)


# ------------------------------------------------------- 层名换算（D111）


def test_layer_name_resolves_to_layer_no_and_wait_exits_assembled():
    aggregator = LayerAggregator()
    connector = _worker_connector(aggregator, HookAggregator())
    _register_layers(connector)
    _arm_meta(connector, _plan())
    _seed_layer_event(aggregator, "r1", 0)
    # D111 layer_name 经注册期层名表换算层号：layer0 换算层号 0，该层层事件
    # 已聚合齐，等待立即按装配齐出口返回。
    connector.wait_for_layer_load("layer0")


def test_unknown_layer_name_does_not_wait_or_record():
    aggregator = LayerAggregator()
    hooks = HookAggregator()
    clock = FakeClock()
    connector = _worker_connector(aggregator, hooks, clock=clock)
    _register_layers(connector)
    _arm_meta(connector, _plan(deadlines=(900, 900)))
    # 口径维持（D111）：层名不在注册期层名表内不等待、不记读数，层期限
    # 已过也不等待。
    connector.wait_for_layer_load("layer9")
    assert hooks.last_layer_no() == 0
    assert clock.now == 1000
    assert connector.drain_layer_waits() == []


# ------------------------------------------------------- 等待出口（D112）


def test_wait_returns_immediately_when_layer_assembled():
    aggregator = LayerAggregator()
    connector = _worker_connector(aggregator, HookAggregator())
    _register_layers(connector)
    _arm_meta(connector, _plan())
    _seed_layer_event(aggregator, "r1", 0)
    # D112 层内全部块装配齐时等待回调返回，零等待不计（D114）。
    connector.wait_for_layer_load("layer0")
    assert connector.drain_layer_waits() == []


def test_wait_exits_on_layer_deadline():
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(
        aggregator, HookAggregator(), clock=clock, poll_advance_ms=10
    )
    _register_layers(connector)
    _arm_meta(connector, _plan(deadlines=(1030, 1030)))
    # D112 层期限到期提前返回：期限 1030，轮询每轮推进 10ms，第 3 轮越过
    # 后进期限出口收敛轮询（20 × 10ms = 200ms，撤读时序闭合覆盖 tick 粒
    # 度），收敛期内无失败态按期限出口返回。
    connector.wait_for_layer_load("layer0")
    assert clock.now == 1230
    records = connector.drain_layer_waits()
    assert len(records) == 1
    assert records[0].exit_type == "deadline"
    assert records[0].wait_ms == 230


def test_wait_exits_when_block_recomputed_or_failed():
    aggregator = LayerAggregator()
    clock = FakeClock()
    table = BlockTable()
    table.register("r1", "h0", 0, "nodeA")
    table.register("r1", "h1", 1, "nodeA")
    view = FakeBlockStates(table)
    steps = iter([1, 1, 1])

    def poll() -> None:
        # 提前改判（D100）把未发起块置失败后层事件永不聚合齐，等待集合内
        # 块进失败态即提前返回（D112、11.1 竞态分支）。
        clock.advance(10)
        if next(steps, None) is not None:
            return
        table.transition("r1", "h0", BlockState.FAILED)

    connector = _worker_connector(aggregator, HookAggregator(), clock=clock)
    connector._layer_wait_poll = poll
    connector._block_states = view
    _register_layers(connector)
    _arm_meta(connector, _plan(deadlines=(90000, 90000)))
    connector.wait_for_layer_load("layer0")
    records = connector.drain_layer_waits()
    assert len(records) == 1
    assert records[0].exit_type == "failed"


def test_wait_checks_request_state_first():
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(
        aggregator, HookAggregator(), clock=clock, poll_advance_ms=10
    )
    _register_layers(connector)
    _arm_meta(connector, _plan(done=True, deadlines=(900, 900)))
    # D112 回调先判请求状态：请求已终态（撤读同样落终态计划）立即返回，
    # 不进等待循环。
    connector.wait_for_layer_load("layer0")
    assert clock.now == 1000
    assert connector.drain_layer_waits() == []


def test_decode_step_returns_immediately():
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(
        aggregator, HookAggregator(), clock=clock, poll_advance_ms=10
    )
    _register_layers(connector)
    # R75 decode 步直接返回：本步无 prefill 装配计划（meta 无 loads），
    # 该请求 KV 在 prefill 结束时已全部 resident。
    _arm_meta(connector)
    connector.wait_for_layer_load("layer0")
    assert clock.now == 1000
    assert connector.drain_layer_waits() == []


def test_wait_is_skipped_without_wait_view():
    connector = _worker_connector(LayerAggregator(), HookAggregator())
    connector._layer_aggregator = None
    _register_layers(connector)
    _arm_meta(connector, _plan(deadlines=(900, 900)))
    # 生产多进程装配下 worker 侧无调度器对象可注入，等待视图缺席时无等待
    # 量，直接返回（装配守卫同样拒绝命中，无层间请求进来）。
    connector.wait_for_layer_load("layer0")


def test_layered_prefill_disabled_skips_wait():
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(
        aggregator,
        HookAggregator(),
        clock=clock,
        poll_advance_ms=10,
        layered=False,
    )
    _register_layers(connector)
    _arm_meta(connector, _plan(deadlines=(900, 900)))
    # D113 开关关闭时下发的计划层段数记 0，等待回调直接返回。
    connector.wait_for_layer_load("layer0")
    assert clock.now == 1000
    assert connector.drain_layer_waits() == []


# ------------------------------------------- 段化计划等待（D148/D149）


def test_trunk_plan_num_layers_zero_skips_wait():
    # D148 计划层段数记 0 即主干形态：等待集合按层段数过滤后为空，等待回调
    # 直接返回，层期限已过也不等待。
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(
        aggregator, HookAggregator(), clock=clock, poll_advance_ms=10
    )
    _register_layers(connector)
    _arm_meta(connector, _plan(deadlines=(900, 900), num_layers=0))
    connector.wait_for_layer_load("layer0")
    assert clock.now == 1000
    assert connector.drain_layer_waits() == []


def test_layer_deadline_takes_min_across_blocks():
    # D112/D68 层期限取等待集合内全部块期限的最小值，不按层过滤：期限较紧
    # 的块决定层期限出口时刻（两块期限 5000 与 1030，出口按 1030 收敛）。
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(
        aggregator, HookAggregator(), clock=clock, poll_advance_ms=10
    )
    _register_layers(connector)
    _arm_meta(connector, _plan(deadlines=(5000, 1030)))
    connector.wait_for_layer_load("layer0")
    assert clock.now == 1230
    records = connector.drain_layer_waits()
    assert len(records) == 1
    assert records[0].exit_type == "deadline"
    assert records[0].wait_ms == 230


def test_layer_event_before_blocks_written_still_waits_for_write(hub):
    # D149/D64 段回执驱动的层事件先于块收齐产生时等待不返回：装配齐出口仍
    # 要求该层块已写进 HBM（写块确认按层段记账），块写完才按装配齐出口返回。
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(aggregator, HookAggregator(), clock=clock)
    payload = bytes((index * 5 + 1) % 251 for index in range(BLOCK_SPAN))
    fetch = FakeFetch(payload)
    _register_layers(connector)
    _bind_hub(hub, fetch)
    _arm_meta(connector, _plan(num_layers=2))
    aggregator.register("r1", 0, 2)
    rounds = iter(range(3))

    def poll() -> None:
        clock.advance(10)
        step = next(rounds, None)
        if step == 0:
            # 层 0 段回执喂齐先产生层事件，接收缓冲尚未到达。
            aggregator.record("r1", "h0", 0, clock())
            aggregator.record("r1", "h1", 0, clock())
            return
        # 计划两块参与全部层段：两块接收缓冲同时到达，写块确认逐层记账。
        fetch.blocks["h0"] = "done"
        fetch.blocks["h1"] = "done"

    connector._layer_wait_poll = poll
    connector.wait_for_layer_load("layer0")
    records = connector.drain_layer_waits()
    assert len(records) == 1
    assert records[0].exit_type == "assembled"
    assert records[0].wait_ms == 20
    # 块槽位内容与接收缓冲逐字节一致：等待出口返回时数据 resident。
    assert hub._regions, "HBM 区域未绑定"
    assert bytes(hub._regions[0].tensor[7].view(torch.uint8).tolist()) == payload


# ------------------------------------------------------- 撤读收尾（D112）


def test_abort_clears_layer_ledger_and_reading():
    aggregator = LayerAggregator()
    hooks = HookAggregator()
    connector = _worker_connector(aggregator, hooks)
    _register_layers(connector)
    _seed_layer_event(aggregator, "r1", 0)
    _seed_layer_event(aggregator, "r1", 1)
    hooks.set_layer_no(2)
    event = AbortEvent(
        request_id="r1",
        completed_block_ids=frozenset({"h0"}),
        prefix_depth=1,
        transferred_bytes=64,
    )
    # D112 撤读收尾清账：清空该请求的层事件账本与层号读数，读数清零口径
    # 对齐 D110 零值语义（prefill 未推进）。
    connector.on_request_abort(event)
    assert aggregator.snapshot("r1") == ()
    assert hooks.last_layer_no() == 0


# ------------------------------------------------------- 等待读数（D114）


def test_wait_duration_and_exit_type_recorded():
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(aggregator, HookAggregator(), clock=clock)
    _register_layers(connector)
    _arm_meta(connector, _plan())
    # 层事件在等待中段聚合齐：轮询推进 10ms 后喂入末块段回执（D149），
    # 等待回调按装配齐出口返回。

    def poll() -> None:
        clock.advance(10)
        aggregator.record("r1", "h1", 0, clock())

    connector._layer_wait_poll = poll
    aggregator.register("r1", 0, 2)
    aggregator.record("r1", "h0", 0, clock())
    connector.wait_for_layer_load("layer0")
    records = connector.drain_layer_waits()
    # D114 每条含请求 id、层序号、等待时长毫秒与出口类型，指标名
    # layer_wait_ms，单位毫秒。
    assert len(records) == 1
    record = records[0]
    assert record.request_id == "r1"
    assert record.layer_no == 0
    assert record.wait_ms == 10
    assert record.exit_type == "assembled"


def test_zero_wait_layer_not_recorded():
    aggregator = LayerAggregator()
    connector = _worker_connector(aggregator, HookAggregator())
    _register_layers(connector)
    _arm_meta(connector, _plan())
    _seed_layer_event(aggregator, "r1", 0)
    # D114 等待时长为零的层不计。
    connector.wait_for_layer_load("layer1")
    assert connector.drain_layer_waits() == []


def test_wait_exit_log_fields(caplog):
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(
        aggregator,
        HookAggregator(),
        clock=clock,
        block_states=FakeBlockStates(BlockTable(), gear_blocks=4),
        poll_advance_ms=10,
    )
    _register_layers(connector)
    _arm_meta(connector, _plan(deadlines=(1030, 1030)))
    with caplog.at_level(logging.INFO, logger="kvferry_connector.upstream"):
        connector.wait_for_layer_load("layer0")
    # 等待回调返回打点（11.1 日志节）：请求 id、层号、等待时长毫秒、出口
    # 类型与档位块数，打点不改变业务行为。
    lines = [
        record.getMessage()
        for record in caplog.records
        if "kvferry layer wait" in record.getMessage()
    ]
    assert len(lines) == 1
    line = lines[0]
    assert "request_id=r1" in line
    assert "layer_no=0" in line
    # 到期 30ms（轮询推进）+ 收敛轮询 200ms（撤读时序闭合）= 230ms。
    assert "wait_ms=230" in line
    assert "exit=deadline" in line
    assert "gear_blocks=4" in line


# ------------------------------------------------------- 引用保持


@pytest.mark.parametrize("layer_no", [0, 1])
def test_wait_views_are_referenced_from_connector(layer_no):
    # 等待视图注入后与 connector 同生命周期：同一实例贯穿等待回调与撤读
    # 收尾，测试替身注入口径与生产装配一致。
    aggregator = LayerAggregator()
    connector = _worker_connector(aggregator, HookAggregator())
    assert connector._layer_aggregator is aggregator
    _register_layers(connector)
    assert connector._layer_no_of(f"layer{layer_no}") == layer_no


# ------------------------------------------------------- 分段捕获（R74）


def _compilation_config(cudagraph_mode, *, mode=CompilationMode.VLLM_COMPILE):
    """构造引擎捕获配置替身：显式空 splitting_ops（解析期折叠后的形态）。"""
    return SimpleNamespace(
        splitting_ops=[],
        mode=mode,
        cudagraph_mode=cudagraph_mode,
        _attention_ops=["vllm::unified_attention_with_output"],
    )


def test_piecewise_capture_full_restored_to_full_and_piecewise():
    # R74 整图捕获形态：引擎解析期把 FULL_AND_PIECEWISE 折 FULL 且保持空
    # splitting_ops（eager_break_during_capture 对 FULL 段放行进图，重放丢
    # 等待），connector 补 attention 算子并回改捕获模式，等待点回到 prefill
    # 段间。
    cc = _compilation_config(CUDAGraphMode.FULL)
    _worker_connector(LayerAggregator(), HookAggregator(), compilation_config=cc)
    assert cc.splitting_ops == ["vllm::unified_attention_with_output"]
    assert cc.cudagraph_mode == CUDAGraphMode.FULL_AND_PIECEWISE


def test_piecewise_capture_non_compile_full_falls_to_none():
    # R74 非 VLLM_COMPILE 下 fx 分段结构不存在，回改 NONE（全 eager，等待
    # 点图外成立）。
    cc = _compilation_config(CUDAGraphMode.FULL, mode=CompilationMode.NONE)
    _worker_connector(LayerAggregator(), HookAggregator(), compilation_config=cc)
    assert cc.cudagraph_mode == CUDAGraphMode.NONE
    assert cc.splitting_ops == ["vllm::unified_attention_with_output"]


def test_piecewise_capture_keeps_graph_free_modes():
    # R74 无图（NONE）与 prefill 全 eager（FULL_DECODE_ONLY）形态等待点均
    # 在图外，只补 splitting_ops 不回改捕获模式。
    cc = _compilation_config(CUDAGraphMode.NONE)
    _worker_connector(LayerAggregator(), HookAggregator(), compilation_config=cc)
    assert cc.cudagraph_mode == CUDAGraphMode.NONE
    assert cc.splitting_ops == ["vllm::unified_attention_with_output"]
    cc2 = _compilation_config(CUDAGraphMode.FULL_DECODE_ONLY)
    _worker_connector(LayerAggregator(), HookAggregator(), compilation_config=cc2)
    assert cc2.cudagraph_mode == CUDAGraphMode.FULL_DECODE_ONLY
    assert cc2.splitting_ops == ["vllm::unified_attention_with_output"]


def test_piecewise_capture_unsupported_mode_disables_layered():
    # R74 无法保证等待点图外的未知形态：warning 并降级关闭层间流水回主干
    # async（D113）。
    cc = _compilation_config(CUDAGraphMode.PIECEWISE)
    connector = _worker_connector(
        LayerAggregator(), HookAggregator(), compilation_config=cc
    )
    assert connector._layered_prefill is False


# ------------------------------------------------------- 装配确认（D64）


@pytest.fixture()
def hub(monkeypatch):
    """每个用例独立的进程内装配中心，避免跨用例污染。"""
    fresh = upstream.AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", fresh)
    yield fresh
    fresh.reset()


class FakeFetch:
    """接收侧视图假实现：块状态按注入字典推进，数据为已知模式字节。"""

    def __init__(self, payload: bytes) -> None:
        self._payload = payload
        self.blocks: dict[str, str] = {}

    def block_bytes(self) -> int:
        return len(self._payload)

    def state(self, request_id: str, block_hash: str) -> str:
        return self.blocks.get(block_hash, "pending")

    def data(self, block_hash: str) -> memoryview | None:
        return memoryview(self._payload)


def _bind_hub(hub, fetch: FakeFetch) -> None:
    """接齐装配链路：HBM 区域 16 行覆盖计划槽位 (7, 8)，写块校验与读回
    比对同一口径。"""
    hub.bind_worker(
        {"layer0": torch.zeros(16, BLOCK_SPAN, dtype=torch.uint8)},
        SimpleNamespace(
            num_blocks=16,
            kv_cache_tensors=[
                SimpleNamespace(
                    layers=["layer0"],
                    offset=0,
                    layer_stride=16 * BLOCK_SPAN,
                    block_stride=BLOCK_SPAN,
                )
            ],
        ),
    )
    hub.bind_transfer(fetch=fetch)


def test_wait_assembles_blocks_before_assembled_exit(hub):
    # D64 装配回执语义：assembled 出口蕴含数据已写 HBM。层事件聚合齐
    # （D109）先于数据就绪时等待不返回，块写进 HBM 后才按装配齐出口返回。
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(aggregator, HookAggregator(), clock=clock)
    payload = bytes((index * 7 + 3) % 251 for index in range(BLOCK_SPAN))
    fetch = FakeFetch(payload)
    # 先注册层名表（register_kv_caches 会以 None 配置重绑 HBM），再绑接收
    # 侧与 HBM 区域，保证写块判定的区域就绪。
    _register_layers(connector)
    _bind_hub(hub, fetch)
    _arm_meta(connector, _plan())
    aggregator.register("r1", 0, 1)
    rounds = iter(range(2))

    def poll() -> None:
        clock.advance(10)
        if next(rounds, None) == 0:
            # 层事件聚合齐先于数据就绪：接收缓冲尚未到达。
            aggregator.record("r1", "h0", 0, clock())
            return
        # 计划两块同层：写块确认按该层全部块判定，两块接收缓冲同时到达。
        fetch.blocks["h0"] = "done"
        fetch.blocks["h1"] = "done"

    connector._layer_wait_poll = poll
    connector.wait_for_layer_load("layer0")
    records = connector.drain_layer_waits()
    assert len(records) == 1
    assert records[0].exit_type == "assembled"
    assert records[0].wait_ms == 20
    # 块槽位内容与接收缓冲逐字节一致：等待出口返回时数据 resident。区域
    # 张量是 int8 视图（装配解析按字节寻址），读回先转 uint8。
    assert hub._regions, "HBM 区域未绑定"
    assert bytes(hub._regions[0].tensor[7].view(torch.uint8).tolist()) == payload


def test_wait_exits_failed_when_write_block_fails(hub):
    # D64 装配回执语义：数据面异常（写块失败）按失败出口返回，请求级收尾
    # 由后续 step 的既有装配路径兜底（invalid_block_ids 重算通道）。等待
    # 时长非零计入 D114 记录。
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(aggregator, HookAggregator(), clock=clock)
    fetch = FakeFetch(bytes(BLOCK_SPAN))
    # 不绑 HBM 区域：write_block 无区域可写，恒失败。
    connector._hub.bind_transfer(fetch=fetch)
    _register_layers(connector)
    _arm_meta(connector, _plan())
    _seed_layer_event(aggregator, "r1", 0)
    rounds = iter(range(2))

    def poll() -> None:
        clock.advance(10)
        if next(rounds, None) == 1:
            fetch.blocks["h0"] = "done"

    connector._layer_wait_poll = poll
    connector.wait_for_layer_load("layer0")
    records = connector.drain_layer_waits()
    assert len(records) == 1
    assert records[0].exit_type == "failed"
    assert records[0].wait_ms == 20


# --------------------------------------------- 段粒度提前写（D149/R49）


class FakeSegmentFetch(FakeFetch):
    """带段粒度访问口的接收侧视图假实现（D149）：块级状态与整块数据沿用
    FakeFetch，段就绪集合按块注入，段字节从整块载荷按段偏移切片。"""

    def __init__(self, payload: bytes, num_layers: int = 2) -> None:
        super().__init__(payload)
        self._segment_bytes = len(payload) // num_layers
        self.segments: dict[str, set[int]] = {}

    def segment_received(self, block_hash: str, layer_no: int) -> bool:
        return layer_no in self.segments.get(block_hash, set())

    def segment_data(self, block_hash: str, layer_no: int) -> memoryview | None:
        if not self.segment_received(block_hash, layer_no):
            return None
        lo = layer_no * self._segment_bytes
        return memoryview(self._payload)[lo : lo + self._segment_bytes]


def test_ready_segments_written_and_recorded_before_block_done(hub):
    # D149 段就绪即写段（R49 同步段写）：块未收齐时先到的段先拷进 HBM 并
    # 单层记账，不等块内全部段收齐；剩余段与层事件到齐后按装配齐出口返回，
    # 块槽位按段落位与整块写逐字节一致，写齐的块登记防双写键。
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(aggregator, HookAggregator(), clock=clock)
    payload = bytes((index * 3 + 11) % 251 for index in range(BLOCK_SPAN))
    fetch = FakeSegmentFetch(payload)
    _register_layers(connector)
    _bind_hub(hub, fetch)
    _arm_meta(connector, _plan(num_layers=2))
    aggregator.register("r1", 0, 2)
    rounds = iter(range(2))

    def poll() -> None:
        clock.advance(10)
        step = next(rounds, None)
        if step == 0:
            # 块未收齐（接收缓冲 pending），块 h0 的层 0 段先到。
            fetch.segments["h0"] = {0}
            return
        # 剩余段与层 0 段回执到齐。
        fetch.segments["h0"] = {0, 1}
        fetch.segments["h1"] = {0, 1}
        aggregator.record("r1", "h0", 0, clock())
        aggregator.record("r1", "h1", 0, clock())

    connector._layer_wait_poll = poll
    connector.wait_for_layer_load("layer0")
    records = connector.drain_layer_waits()
    assert len(records) == 1
    assert records[0].exit_type == "assembled"
    assert bytes(hub._regions[0].tensor[7].view(torch.uint8).tolist()) == payload
    assert ("r1", "h0") in connector._segment_written_blocks
    assert ("r1", "h1") in connector._segment_written_blocks


def test_layer_exit_released_by_ready_segments_without_block_tail(hub):
    # D112/D149 层出口按段提前放行：层 0 两块的第 0 段写齐且层 0 事件聚合
    # 齐即返回，不等层 1 段（块尾）收齐；层 1 段槽位保持零字节。
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(aggregator, HookAggregator(), clock=clock)
    payload = bytes((index + 7) % 251 for index in range(BLOCK_SPAN))
    fetch = FakeSegmentFetch(payload)
    _register_layers(connector)
    _bind_hub(hub, fetch)
    _arm_meta(connector, _plan(num_layers=2, deadlines=(90000, 90000)))
    aggregator.register("r1", 0, 2)
    rounds = iter(range(2))

    def poll() -> None:
        clock.advance(10)
        step = next(rounds, None)
        if step == 0:
            fetch.segments["h0"] = {0}
            fetch.segments["h1"] = {0}
            aggregator.record("r1", "h0", 0, clock())
            aggregator.record("r1", "h1", 0, clock())
            return
        # 层 0 出口未按段放行才会轮到本轮轮询，执行即失败。
        pytest.fail("layer 0 exit should be released by ready segments")

    connector._layer_wait_poll = poll
    connector.wait_for_layer_load("layer0")
    records = connector.drain_layer_waits()
    assert len(records) == 1
    assert records[0].exit_type == "assembled"
    assert records[0].layer_no == 0
    half = BLOCK_SPAN // 2
    tensor = hub._regions[0].tensor[7].view(torch.uint8)
    assert bytes(tensor[:half].tolist()) == payload[:half]
    assert bytes(tensor[half:].tolist()) == bytes(half)


def test_whole_block_written_once_when_segment_ledger_flushed(hub):
    # 块收齐后段账本清空：逐层切片会把整块字节重拷每层一遍（28 倍拷贝，
    # 层等待逐层超期后整批重算）。按整块写一次并登记全部层段，后续层等待
    # 按防双写键直接放行，块槽位内容仍与载荷逐字节一致。
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(aggregator, HookAggregator(), clock=clock)
    payload = bytes((index * 5 + 9) % 251 for index in range(BLOCK_SPAN))
    fetch = FakeSegmentFetch(payload)
    _register_layers(connector)
    _bind_hub(hub, fetch)
    _arm_meta(connector, _plan(num_layers=2))
    aggregator.register("r1", 0, 2)
    fetch.blocks["h0"] = "done"
    fetch.blocks["h1"] = "done"
    aggregator.record("r1", "h0", 0, clock())
    aggregator.record("r1", "h1", 0, clock())

    connector.wait_for_layer_load("layer0")
    # 块与事件预喂齐时零时长按装配齐出口返回，零等待不计（D114）。
    assert connector.drain_layer_waits() == []
    assert bytes(hub._regions[0].tensor[7].view(torch.uint8).tolist()) == payload
    assert bytes(hub._regions[0].tensor[8].view(torch.uint8).tolist()) == payload
    assert ("r1", "h0") in connector._segment_written_blocks
    assert ("r1", "h1") in connector._segment_written_blocks


def test_request_level_path_skips_rewrite_for_segment_written_blocks(hub):
    # D149 防双写：等待侧已按段写齐的块，请求级完成路径不再整块重写；
    # 装配回执照记、请求按同步放行形态落定，防双写键随请求级终态清理。
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(aggregator, HookAggregator(), clock=clock)
    payload = bytes((index * 2 + 5) % 251 for index in range(BLOCK_SPAN))
    fetch = FakeSegmentFetch(payload)
    _register_layers(connector)
    _bind_hub(hub, fetch)
    _arm_meta(connector, _plan(num_layers=2))
    aggregator.register("r1", 0, 2)
    fetch.segments["h0"] = {0, 1}
    fetch.segments["h1"] = {0, 1}
    aggregator.record("r1", "h0", 0, clock())
    aggregator.record("r1", "h1", 0, clock())
    connector.wait_for_layer_load("layer0")

    # 等待侧写齐后换掉接收侧整块数据：请求级路径若整块重写会覆盖槽位。
    fetch._payload = bytes([0xFF]) * BLOCK_SPAN
    fetch.blocks["h0"] = "done"
    fetch.blocks["h1"] = "done"
    connector.bind_connector_metadata(
        KVFerryConnectorMetadata(
            loads=(
                LoadPlan(
                    request_id="r1",
                    block_hashes=("h0", "h1"),
                    vllm_block_ids=(7, 8),
                    block_seq_start=0,
                    block_size=4,
                    num_layers=2,
                ),
            )
        )
    )
    connector.start_load_kv(None)

    assert bytes(hub._regions[0].tensor[7].view(torch.uint8).tolist()) == payload
    assert bytes(hub._regions[0].tensor[8].view(torch.uint8).tolist()) == payload
    # 同步放行形态（D112/D138）不上报 finished_recving。
    _, recving = connector.get_finished(set())
    assert recving == set()
    assert connector._segment_written_blocks == set()


def test_single_layer_plan_keeps_whole_block_path(hub):
    # num_layers<=1 保持整块路径与层 0 哨兵记账（主干形态零回归）：接收侧
    # 视图具备段粒度访问口时单层计划不走段写分支，整块写落位且不登记防
    # 双写键，请求级路径维持既有整块重写口径。
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(aggregator, HookAggregator(), clock=clock)
    payload = bytes((index + 3) % 251 for index in range(BLOCK_SPAN))
    fetch = FakeSegmentFetch(payload)
    _register_layers(connector)
    _bind_hub(hub, fetch)
    _arm_meta(connector, _plan())
    aggregator.register("r1", 0, 2)
    fetch.segments["h0"] = {0}
    fetch.segments["h1"] = {0, 1}
    fetch.blocks["h0"] = "done"
    fetch.blocks["h1"] = "done"
    aggregator.record("r1", "h0", 0, clock())
    aggregator.record("r1", "h1", 0, clock())
    connector.wait_for_layer_load("layer0")
    # 块与事件预喂齐时等待零时长按装配齐出口返回，零等待不计（D114）。
    assert connector.drain_layer_waits() == []
    assert bytes(hub._regions[0].tensor[7].view(torch.uint8).tolist()) == payload
    assert connector._segment_written_blocks == set()


class LedgerFetch(FakeFetch):
    """带回执出口的接收侧视图：写块回执照记去重，供回执与写块对账断言。"""

    def __init__(self, payload: bytes) -> None:
        super().__init__(payload)
        self._seen: set[tuple[str, str]] = set()
        self._receipts: list[tuple[str, str]] = []

    def note_assembled(self, request_id: str, block_hash: str) -> None:
        key = (request_id, block_hash)
        if key not in self._seen:
            self._seen.add(key)
            self._receipts.append(key)

    def take_receipts(self) -> tuple[tuple[str, str], ...]:
        receipts = tuple(self._receipts)
        self._receipts.clear()
        return receipts


def test_receipts_reconcile_with_hbm_writes(hub):
    # 逐块装配回执与 HBM 写入逐条对账（D64）：请求级完成路径逐块把接收缓冲
    # 写进 HBM，每块写块成功恰好记一条装配回执，条目与写块一一对应；同块
    # 重复回执照记被去重；回执装进 KVFerryConnectorStats 随 worker stats 通道
    # 回流，调度侧 connector 逐条调接收端回执入口，转发条目与写块集合一致。
    aggregator = LayerAggregator()
    clock = FakeClock()
    connector = _worker_connector(aggregator, HookAggregator(), clock=clock)
    payload = bytes((index * 11 + 13) % 251 for index in range(BLOCK_SPAN))
    fetch = LedgerFetch(payload)
    _register_layers(connector)
    _bind_hub(hub, fetch)
    # 同步装配形态（worker_copy_streams=0 的生产分支）：写块与回执照记在同一
    # 装配路径逐块发生，回执出口挂在接收侧视图。
    connector._hub.set_copy_executor(None)
    _arm_meta(connector, _plan())
    fetch.blocks["h0"] = "done"
    fetch.blocks["h1"] = "done"

    connector.start_load_kv(None)

    # 两块写进 HBM（槽位内容与载荷逐字节一致），回执照记与写块集合逐条对账。
    assert bytes(hub._regions[0].tensor[7].view(torch.uint8).tolist()) == payload
    assert bytes(hub._regions[0].tensor[8].view(torch.uint8).tolist()) == payload
    receipts = fetch.take_receipts()
    assert receipts == (("r1", "h0"), ("r1", "h1"))
    # 同块重复回执照记被去重，不产生第二条。
    fetch.note_assembled("r1", "h0")
    assert fetch.take_receipts() == ()

    # 回执装进 stats 回流（D135），调度侧逐条调接收端回执入口（D64）。
    stats = KVFerryConnectorStats(assembly_receipts=receipts)
    forwarded: list[tuple[str, str]] = []
    fake_self = SimpleNamespace(
        _hub=SimpleNamespace(
            fetch=SimpleNamespace(
                complete_assembly_receipt=lambda rid, bid: forwarded.append((rid, bid))
            )
        )
    )
    upstream.KVFerryConnector._consume_assembly_receipts(fake_self, stats)
    assert forwarded == [("r1", "h0"), ("r1", "h1")]
