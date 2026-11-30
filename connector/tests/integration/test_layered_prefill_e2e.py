"""引擎侧端到端：piecewise 下逐层等待生效（99.3 对应行）。

默认跳过。设 KVFERRY_RUN_E2E=1 且本机有模型与显存时，起真实 vLLM 引擎
（捕获配置保持引擎默认 piecewise，等待点天然落在段间，R74）并挂载
KVFerryConnector，验证四件事：

- 逐层等待生效：命中请求的等待回调真实阻塞，每层等待记录含请求 id、层
  序号、等待时长毫秒与出口类型（D114），出口为装配齐（D112）；
- 每层等待分布落盘：等待读数按层序号逐条成记录，多层数条可聚合（M4
  bench 侧消费）；
- 层号上报到指令基线闭环：worker 读数经 get_kv_connector_stats 回流调度
  进程（D122），回流后指令基线取更新后的读数（D108）；
- pinned 退化下层间交付照常：共享中转区注册失败退 pageable（D60、R52）
  口径下，层间交付与输出语义不变。

用法：
    KVFERRY_RUN_E2E=1 pytest connector/tests/integration/test_layered_prefill_e2e.py -q
"""

import os
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[3]
MODEL = Path("/home/howardhe/models/Qwen2.5-0.5B-Instruct")

pytestmark = [
    pytest.mark.skipif(
        os.environ.get("KVFERRY_RUN_E2E") != "1",
        reason="端到端联调默认关闭，设 KVFERRY_RUN_E2E=1 开启",
    ),
    pytest.mark.skipif(not MODEL.exists(), reason=f"模型目录不存在: {MODEL}"),
]

# 128 个 token 覆盖 2 个 hash 块（vLLM 0.34 对该模型取 hash_block_size=64）。
PROMPT_TOKEN_IDS = [100 + (index % 200) for index in range(128)]
# 取回延迟压到单层计算时长量级：等待回调在层事件聚合齐前真实阻塞，等待
# 读数落在 D114 记录里而不是全部零值被丢弃。
SEND_DELAY_S = 0.05


def _cuda_ready() -> bool:
    try:
        import torch
    except Exception:
        return False
    if not torch.cuda.is_available():
        return False
    return torch.cuda.get_device_properties(0).total_memory >= 5 * 1024**3


class DemoEngine:
    """传输引擎副本：M6 调度器 + 哈希寻址数据面，带层号与撤读转发。

    与 test_hit_path_local 的差异：enqueue 按命中块层号下发（D108），调度
    器构造注入装配中心的层事件聚合器（D109 同实例贯通），撤读事件转发给
    connector 的 on_request_abort（D112 撤读收尾清账）。
    """

    def __init__(self, send_delay_s: float = 0.0, allocator=None) -> None:
        self.send_delay_s = send_delay_s
        self.allocator = allocator
        self._block_bytes = 0
        self.payloads: dict[str, bytes] = {}
        self.sent: list[str] = []
        self.bindings: list = []
        self.dones: list = []
        self.table = None
        self._buffer = None
        self._scheduler = None

    def ensure_scheduler(self, block_bytes: int) -> None:
        if self._scheduler is not None:
            return
        from kvferry_connector.buffer import PinnedPool
        from kvferry_connector.config import TransferConfig
        from kvferry_connector.scheduler import Scheduler
        from kvferry_connector.state import BlockTable
        from kvferry_connector.upstream import _ASSEMBLY_HUB

        self._block_bytes = block_bytes
        self.table = BlockTable()
        self._buffer = PinnedPool(
            4 * block_bytes,
            block_bytes,
            allocator=self.allocator,
        )
        hub = _ASSEMBLY_HUB

        def on_done(event) -> None:
            self.dones.append(event)
            connector = hub.scheduler_connector
            if connector is not None:
                connector.on_request_done(event)

        def on_abort(event) -> None:
            # D112 撤读收尾转发：connector 侧清层号读数与层账本（延迟解析，
            # 撤读时 connector 必已挂接）。
            connector = hub.scheduler_connector
            if connector is not None:
                connector.on_request_abort(event)

        self._scheduler = Scheduler(
            TransferConfig(inflight_blocks_cap=8),
            self.table,
            self._buffer,
            lambda: __import__("time").monotonic_ns() // 1_000_000,
            self._send,
            on_abort,
            on_done,
            8,
            layer_aggregator=hub.layer_aggregator,
        )

    def _send(self, block) -> None:
        self.sent.append(block.block_id)
        import threading

        timer = threading.Timer(SEND_DELAY_S or self.send_delay_s, self._complete, args=(block,))
        timer.daemon = True
        timer.start()

    def _complete(self, block) -> None:
        import time

        payload = self.payloads.get(block.block_id)
        if payload is None:
            payload = bytes(self._block_bytes)
            self.payloads[block.block_id] = payload
        self._scheduler.on_block_done(block.block_id, len(payload))
        time.sleep(0)

    # FetchView 与 BlockStateView 协议 ------------------------------------

    def block_bytes(self) -> int:
        return self._block_bytes

    def state(self, request_id: str, block_hash: str) -> str:
        from kvferry_connector.state import BlockState

        record = self.table.get(request_id, block_hash)
        if record is None:
            return "pending"
        # FetchView 口径："done" = 数据在接收缓冲就绪可装配。on_block_done
        # 同步模式一步置 ASSEMBLED（传输完成即装配完成），与已收（COMPLETED
        # 同值别名）同为就绪态；块表里已装配与失败是终态（R42）。
        if record.state in (BlockState.COMPLETED, BlockState.ASSEMBLED):
            return "done"
        if record.state is BlockState.FAILED:
            return "failed"
        return "pending"

    def data(self, block_hash: str) -> memoryview | None:
        payload = self.payloads.get(block_hash)
        return memoryview(payload) if payload is not None else None

    def tick(self) -> None:
        if self._scheduler is not None:
            self._scheduler.tick()


class DemoRegistrar:
    """命中登记回调：块字节数就绪后惰性建立 M6 调度器再登记，逐块层号
    随指令下发（D108），binding 记录供基线闭环断言。"""

    def __init__(self, engine: DemoEngine, source_node: str = "nodeA") -> None:
        self.engine = engine
        self.source_node = source_node

    def __call__(self, binding) -> None:
        from kvferry_connector.upstream import _ASSEMBLY_HUB

        self.engine.ensure_scheduler(_ASSEMBLY_HUB.block_bytes)
        self.engine.bindings.append(binding)
        layered = binding.block_layer_nos
        blocks = []
        for offset, seq in enumerate(
            range(binding.start_block, binding.start_block + binding.matched_blocks)
        ):
            deadline = (
                binding.block_deadlines[offset]
                if offset < len(binding.block_deadlines)
                else binding.deadline_ms
            )
            if layered:
                blocks.append(
                    (
                        binding.block_hashes[seq],
                        seq,
                        deadline,
                        layered[offset],
                    )
                )
            else:
                blocks.append((binding.block_hashes[seq], seq, deadline))
        self.engine._scheduler.enqueue(binding.request_id, blocks, self.source_node)
        self.engine._scheduler.tick()


class DemoLookup:
    """查询桩：arm 前一律未命中并记录哈希；arm 后按预置集合返回命中。"""

    def __init__(self) -> None:
        self.seen: list[list[str]] = []
        self.hit_prefixes: list[int] = []
        self.armed = False
        self.found: set[str] = set()

    def lookup(self, block_hashes):
        from kvferry_connector.lookup import LookupResult

        hashes = list(block_hashes)
        self.seen.append(hashes)
        if not self.armed:
            return [LookupResult(block_hash=h, found=False) for h in hashes]
        prefix = 0
        for block_hash in hashes:
            if block_hash not in self.found:
                break
            prefix += 1
        self.hit_prefixes.append(prefix)
        return [LookupResult(block_hash=h, found=h in self.found) for h in hashes]

    def arm(self, found: set[str]) -> None:
        self.found = set(found)
        self.armed = True


def _build_llm(extra_config: dict):
    from vllm import LLM

    return LLM(
        model=str(MODEL),
        # 捕获配置保持引擎默认 piecewise（99.3 命令注释口径）：attention
        # 算子默认图外，等待回调在段间 eager 区执行（R74）。
        gpu_memory_utilization=0.55,
        max_model_len=512,
        enable_prefix_caching=False,
        kv_transfer_config={
            "kv_connector": "KVFerryConnector",
            "kv_connector_module_path": "kvferry_connector.upstream",
            "kv_role": "kv_consumer",
            "kv_load_failure_policy": "recompute",
            "kv_connector_extra_config": extra_config,
        },
    )


def _arm_blocks(lookup: DemoLookup, engine: DemoEngine, hub, count: int = 1) -> None:
    """把第一条请求查询过的哈希前 count 块预置为命中块。

    部分命中（默认 1 块）：请求保留真实 prefill forward——全命中时剩余
    段为空，请求直接进 decode 整图（FULL_AND_PIECEWISE 的 decode 段），
    段间 eager 不执行，等待回调观察不到（R75 decode 段不插等待的引擎侧
    形态）；部分命中下剩余段走 piecewise prefill 分段，等待回调在段间
    被调。
    """
    keys = [block_hash for call in lookup.seen for block_hash in call]
    assert keys, "第一条请求没有触发命中查询"
    for key in keys[:count]:
        # 已知模式填充：全零占位无法区分数据就绪与槽位残留，payload 按
        # 哈希派生逐字节填充，装配后读 HBM 块槽位比对（D64 装配回执语义）。
        seed = int(key[:2], 16)
        engine.payloads[key] = bytes(
            (seed + index) % 251 for index in range(hub.block_bytes)
        )
    lookup.arm(set(keys[:count]))


def _wire_hub(engine: DemoEngine, lookup: DemoLookup):
    """把层号接线一并装配：层事件聚合器、块状态视图与层号注入源。"""
    from kvferry_connector.upstream import _ASSEMBLY_HUB

    hub = _ASSEMBLY_HUB
    hub.bind_transfer(
        registrar=DemoRegistrar(engine),
        fetch=engine,
        lookup=lookup,
        layer_aggregator=__import__(
            "kvferry_connector.layer", fromlist=["LayerAggregator"]
        ).LayerAggregator(),
        block_states=engine,
        layer_provider=lambda request, matched: tuple(range(matched)),
    )
    return hub


@pytest.mark.skipif(not _cuda_ready(), reason="无可用 CUDA 显存")
def test_layered_wait_effective_and_distributed(monkeypatch):
    monkeypatch.setenv("VLLM_ENABLE_V1_MULTIPROCESSING", "0")
    monkeypatch.syspath_prepend(str(REPO / "connector"))

    from vllm import SamplingParams

    from kvferry_connector.upstream import reset_assembly_hub

    reset_assembly_hub()
    engine = DemoEngine(send_delay_s=SEND_DELAY_S)
    lookup = DemoLookup()
    hub = _wire_hub(engine, lookup)

    llm = _build_llm({"deadline_ms": 30000})
    assert hub.scheduler_connector is not None, "KVFerryConnector 未挂接进引擎"
    worker = hub.worker_connector
    assert worker is not None and hub.worker_ready

    params = SamplingParams(max_tokens=8, temperature=0.0)
    prompt = [{"prompt_token_ids": PROMPT_TOKEN_IDS}]

    # 诊断探针：统计引擎等待回调的调用与分支走向（层名、换算层号、meta
    # 绑定态与计划数），跑完打印到 stdout 供定位。
    wait_calls: list[tuple] = []
    _orig_wait = worker.wait_for_layer_load

    # 数据就绪断言（D64 装配回执语义）：write_block 写块返回后立即读回比对，
    # 槽位内容与传输 payload 逐字节一致。generate 结束后命中块槽位可能被
    # decode 新块复用覆盖，事后读回不构成数据就绪证明。
    write_checks: list[bool] = []
    ordered = sorted(hub._regions, key=lambda region: region.base)
    assert ordered, "HBM 区域未绑定"
    _orig_write = hub.write_block

    def _spy_write(vllm_block_id, data):
        ok = _orig_write(vllm_block_id, data)
        if ok:
            snapshot = b"".join(
                bytes(
                    value & 0xFF
                    for value in region.tensor[vllm_block_id].tolist()
                )
                for region in ordered
            )

            write_checks.append(snapshot == bytes(data))
        return ok

    hub.write_block = _spy_write

    def _spy_wait(layer_name: str) -> None:
        has_meta = worker.has_connector_metadata()
        layer_no = worker._layer_no_of(layer_name)
        loads = -1
        if has_meta:
            meta = worker._get_connector_metadata()
            loads = len(getattr(meta, "loads", ()) or ())
        wait_calls.append((layer_name, layer_no, has_meta, loads))
        return _orig_wait(layer_name)

    worker.wait_for_layer_load = _spy_wait

    out1 = llm.generate(prompt, params)
    assert out1[0].outputs[0].text != ""
    assert not lookup.hit_prefixes
    # 引擎逐层回调确实经层名换算（D111）：miss 轮 24 层各调一次，层号与
    # kv_caches 键序一致，本步无装配计划（loads=0），回调无等待量直返。
    assert len(wait_calls) == 24
    assert wait_calls[0] == ("model.layers.0.self_attn.attn", 0, True, 0)
    wait_calls.clear()

    _arm_blocks(lookup, engine, hub)
    out2 = llm.generate(prompt, params)

    # 命中确实发生，且命中指令逐块带层号（D108）：1 块命中带层号 0。
    assert lookup.hit_prefixes and max(lookup.hit_prefixes) > 0
    assert engine.bindings, "命中请求未登记"
    assert engine.bindings[-1].block_layer_nos == (0,)
    assert engine.sent and engine.dones
    assert all(not event.failed_block_ids for event in engine.dones)

    # piecewise 下逐层等待生效（D112）：剩余段 prefill 的 24 层逐层回调，
    # 层 0 的等待真实阻塞到层事件聚合齐（取回延迟 50ms > 0），出口为
    # 装配齐；decode 段走整图不回调（R75 的引擎侧形态）。
    assert len(wait_calls) == 24, (
        f"命中轮等待回调未逐层调用: {len(wait_calls)} 次"
    )
    records = worker.drain_layer_waits()
    assembled = [r for r in records if r.exit_type == "assembled"]
    assert assembled, f"没有装配齐出口的等待记录: {records}"
    assert {r.layer_no for r in assembled} == {0}, "等待未落在指令层号上"
    assert all(r.wait_ms > 0 for r in assembled), "等待时长为零的层不应计入"
    assert all(r.request_id for r in assembled), "记录缺请求 id"
    # 每层等待分布落盘（D114）：按层序号逐条记录，可按层聚合分布。
    by_layer: dict[int, int] = {}
    for record in records:
        by_layer[record.layer_no] = (
            by_layer.get(record.layer_no, 0) + record.wait_ms
        )
    assert by_layer, "没有按层聚合出的等待分布"
    # 数据就绪（D64 装配回执语义）：等待期间写块真实发生，写块返回后槽位
    # 内容与传输 payload 逐字节一致（读回在写块返回时点完成，避开 decode
    # 块复用覆盖）。
    assert write_checks, "等待期间未发生写块"
    assert all(write_checks), "写块后槽位内容与传输 payload 不一致"
    # 层间交付语义不变：命中轮输出非空（温度为 0 的采样路径轮次稳定）。
    assert out2[0].outputs[0].text != ""


@pytest.mark.skipif(not _cuda_ready(), reason="无可用 CUDA 显存")
def test_layer_reading_roundtrip_updates_baseline(monkeypatch):
    monkeypatch.setenv("VLLM_ENABLE_V1_MULTIPROCESSING", "0")
    monkeypatch.syspath_prepend(str(REPO / "connector"))

    from vllm import SamplingParams

    from kvferry_connector.upstream import reset_assembly_hub

    reset_assembly_hub()
    engine = DemoEngine(send_delay_s=SEND_DELAY_S)
    lookup = DemoLookup()
    hub = _wire_hub(engine, lookup)

    llm = _build_llm({"deadline_ms": 30000})
    params = SamplingParams(max_tokens=8, temperature=0.0)
    prompt = [{"prompt_token_ids": PROMPT_TOKEN_IDS}]

    out1 = llm.generate(prompt, params)
    assert out1[0].outputs[0].text != ""
    _arm_blocks(lookup, engine, hub)
    out2 = llm.generate(prompt, params)
    assert out2[0].outputs[0].text != ""

    # D122 层号读数回流：worker 在等待回调处记读数，经 get_kv_connector_stats
    # 回流调度进程，调度侧 connector 在既有 stats 汇总消费点更新聚合器读数，
    # 调度侧读数大于零说明回流链路真实发生。
    scheduler_connector = hub.scheduler_connector
    reading = scheduler_connector._hooks.last_layer_no()
    assert reading > 0, "worker 层号读数未回流调度进程"
    # D108 基线闭环：第二轮命中指令的层号基线取下发时刻调度侧最新读数。
    baseline = engine.bindings[-1].layer_no_baseline
    assert baseline is not None and baseline > 0, "指令基线未取到回流后的读数"


@pytest.mark.skipif(not _cuda_ready(), reason="无可用 CUDA 显存")
def test_pinned_degraded_layer_delivery(monkeypatch):
    monkeypatch.setenv("VLLM_ENABLE_V1_MULTIPROCESSING", "0")
    monkeypatch.syspath_prepend(str(REPO / "connector"))

    # D60/R52 pinned 退化口径：cudaHostRegister 不可用时共享中转区退
    # pageable（_load_cudart 返回 None 模拟注册失败），层间交付照常。
    import kvferry_connector.buffer as buffer_mod

    monkeypatch.setattr(buffer_mod, "_load_cudart", lambda: None)
    from kvferry_connector.buffer import SharedPinnedAllocator

    allocator_holder: dict = {}

    def allocator(nbytes: int):
        alloc = allocator_holder.get("alloc")
        if alloc is None:
            alloc = SharedPinnedAllocator(4 * nbytes, pinned_fallback=True)
            allocator_holder["alloc"] = alloc
        return alloc.allocate(nbytes)

    from vllm import SamplingParams

    from kvferry_connector.upstream import reset_assembly_hub

    reset_assembly_hub()
    engine = DemoEngine(send_delay_s=SEND_DELAY_S, allocator=allocator)
    lookup = DemoLookup()
    hub = _wire_hub(engine, lookup)

    llm = _build_llm({"deadline_ms": 30000})
    params = SamplingParams(max_tokens=8, temperature=0.0)
    prompt = [{"prompt_token_ids": PROMPT_TOKEN_IDS}]

    out1 = llm.generate(prompt, params)
    assert out1[0].outputs[0].text != ""
    _arm_blocks(lookup, engine, hub)
    out2 = llm.generate(prompt, params)

    assert lookup.hit_prefixes and max(lookup.hit_prefixes) > 0
    assert engine.dones
    assert all(not event.failed_block_ids for event in engine.dones)
    # 退化形态下层间交付照常：等待出口仍为装配齐，输出非空。
    worker = hub.worker_connector
    records = worker.drain_layer_waits()
    assert records and any(r.exit_type == "assembled" for r in records)
    assert out2[0].outputs[0].text != ""