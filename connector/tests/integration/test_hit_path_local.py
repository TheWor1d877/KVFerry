"""命中路径与撤读路径联调（M7，可选）。

默认跳过。设 KVFERRY_RUN_E2E=1 时，在单进程引擎内装配传输引擎副本（M6
调度器 + 哈希寻址数据面），验证两条路径：

- 命中路径：预置块数据后，命中请求经 meta 装配计划把接收缓冲数据写进
  vLLM 块槽位，请求完成且失败集合为空；
- 撤读路径：期限压到取回耗时以下，传输引擎侧撤读（R41），D61 失败集合
  上报后 kv_load_failure_policy=recompute 全量重算，请求完成且输出与直接
  prefill 语义一致。

用法：
    KVFERRY_RUN_E2E=1 pytest connector/tests/integration/test_hit_path_local.py -q
"""

import os
import threading
import time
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


def _cuda_ready() -> bool:
    try:
        import torch
    except Exception:
        return False
    if not torch.cuda.is_available():
        return False
    return torch.cuda.get_device_properties(0).total_memory >= 5 * 1024**3


class DemoEngine:
    """传输引擎副本：M6 调度器 + 哈希寻址数据面。

    send_request 后按延迟把块置完成（真实时间线程），期限到期由 tick 撤读；
    state/data 查 BlockTable 与预置数据。块字节数在引擎构造后从装配中心读，
    之前保持未初始化，登记回调会先 ensure_scheduler。
    """

    def __init__(self, send_delay_s: float = 0.0) -> None:
        self.send_delay_s = send_delay_s
        self._block_bytes = 0
        self.payloads: dict[str, bytes] = {}
        self.sent: list[str] = []
        self.dones: list = []
        self.table = None
        self._buffer = None
        self._scheduler = None
        self._timers: list[threading.Timer] = []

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
        self._buffer = PinnedPool(4 * block_bytes, block_bytes)

        def on_done(event) -> None:
            self.dones.append(event)
            connector = _ASSEMBLY_HUB.scheduler_connector
            if connector is not None:
                connector.on_request_done(event)

        self._scheduler = Scheduler(
            TransferConfig(inflight_blocks_cap=8),
            self.table,
            self._buffer,
            lambda: time.monotonic_ns() // 1_000_000,
            self._send,
            lambda abort: None,
            on_done,
            8,
        )

    def _send(self, block) -> None:
        self.sent.append(block.block_id)
        if self.send_delay_s <= 0:
            self._complete(block)
        else:
            timer = threading.Timer(self.send_delay_s, self._complete, args=(block,))
            timer.daemon = True
            timer.start()
            self._timers.append(timer)

    def _complete(self, block) -> None:
        payload = self.payloads.get(block.block_id)
        if payload is None:
            payload = bytes(self._block_bytes)
            self.payloads[block.block_id] = payload
        self._scheduler.on_block_done(block.block_id, len(payload))

    # FetchView 协议 -----------------------------------------------------

    def block_bytes(self) -> int:
        return self._block_bytes

    def state(self, request_id: str, block_hash: str) -> str:
        from kvferry_connector.state import BlockState

        record = self.table.get(request_id, block_hash)
        if record is None:
            return "pending"
        if record.state is BlockState.COMPLETED:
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
    """命中登记回调：块字节数就绪后惰性建立 M6 调度器再登记。"""

    def __init__(self, engine: DemoEngine, source_node: str = "nodeA") -> None:
        self.engine = engine
        self.source_node = source_node

    def __call__(self, binding) -> None:
        from kvferry_connector.upstream import _ASSEMBLY_HUB

        self.engine.ensure_scheduler(_ASSEMBLY_HUB.block_bytes)
        blocks = [
            (binding.block_hashes[seq], seq, binding.deadline_ms)
            for seq in range(
                binding.start_block,
                binding.start_block + binding.matched_blocks,
            )
        ]
        self.engine._scheduler.enqueue(binding.request_id, blocks, self.source_node)
        self.engine._scheduler.tick()


class DemoLookup:
    """查询桩：arm 前一律未命中并记录哈希；arm 后按预置集合返回命中。

    hit_prefixes 记录 arm 后每次查询的连续命中块数，供断言命中确实发生。
    """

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
        enforce_eager=True,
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


def _arm_blocks(lookup: DemoLookup, engine: DemoEngine, hub) -> None:
    """把第一条请求查询过的哈希全部预置为命中块。"""
    keys = [block_hash for call in lookup.seen for block_hash in call]
    assert keys, "第一条请求没有触发命中查询"
    payload = bytes(hub.block_bytes)
    for key in keys:
        engine.payloads[key] = payload
    lookup.arm(set(keys))


@pytest.mark.skipif(not _cuda_ready(), reason="无可用 CUDA 显存")
def test_hit_request_assembles_external_blocks(monkeypatch):
    monkeypatch.setenv("VLLM_ENABLE_V1_MULTIPROCESSING", "0")
    monkeypatch.syspath_prepend(str(REPO / "connector"))

    from vllm import SamplingParams

    from kvferry_connector.upstream import _ASSEMBLY_HUB, reset_assembly_hub

    reset_assembly_hub()
    hub = _ASSEMBLY_HUB
    engine = DemoEngine(send_delay_s=0.0)
    lookup = DemoLookup()
    hub.bind_transfer(registrar=DemoRegistrar(engine), fetch=engine, lookup=lookup)

    llm = _build_llm({"deadline_ms": 30000})
    assert hub.scheduler_connector is not None, "KVFerryConnector 未挂接进引擎"
    assert hub.block_bytes and hub.block_bytes > 0, "worker 侧 HBM 未绑定"

    params = SamplingParams(max_tokens=8, temperature=0.0)
    prompt = [{"prompt_token_ids": PROMPT_TOKEN_IDS}]

    out1 = llm.generate(prompt, params)
    assert out1[0].outputs[0].text != ""
    assert lookup.seen and not lookup.hit_prefixes

    _arm_blocks(lookup, engine, hub)

    out2 = llm.generate(prompt, params)

    # 命中确实发生：arm 后查询返回的连续命中块数大于 0。
    assert lookup.hit_prefixes and max(lookup.hit_prefixes) > 0
    # 命中块真的走了传输：M6 登记并全部完成。
    assert engine.sent, "命中块未登记传输"
    assert engine.dones, "D61 事件未产出"
    # 失败集合为空，请求完成（generate 返回即代表请求收尾）。
    assert all(not event.failed_block_ids for event in engine.dones)
    assert out2[0].outputs[0].text != ""


@pytest.mark.skipif(not _cuda_ready(), reason="无可用 CUDA 显存")
def test_deadline_retract_recomputes_and_matches_prefill(monkeypatch):
    monkeypatch.setenv("VLLM_ENABLE_V1_MULTIPROCESSING", "0")
    monkeypatch.syspath_prepend(str(REPO / "connector"))

    from vllm import SamplingParams

    from kvferry_connector.upstream import _ASSEMBLY_HUB, reset_assembly_hub

    reset_assembly_hub()
    hub = _ASSEMBLY_HUB
    # 取回耗时 2 秒，期限压到 300 毫秒以下：必然撤读。
    engine = DemoEngine(send_delay_s=2.0)
    lookup = DemoLookup()
    hub.bind_transfer(registrar=DemoRegistrar(engine), fetch=engine, lookup=lookup)

    llm = _build_llm({"deadline_ms": 300})
    params = SamplingParams(max_tokens=8, temperature=0.0)
    prompt = [{"prompt_token_ids": PROMPT_TOKEN_IDS}]

    out1 = llm.generate(prompt, params)
    assert out1[0].outputs[0].text != ""

    _arm_blocks(lookup, engine, hub)
    out2 = llm.generate(prompt, params)

    # 撤读发生：D61 失败集合非空，前缀深度 0（截断点 = 第一个失败块）。
    assert engine.dones, "撤读路径没有产出 D61 事件"
    event = engine.dones[-1]
    assert event.failed_block_ids, "撤读未把在飞块置失败"
    assert event.prefix_depth == 0
    # recompute 全量重算：输出与直接 prefill 语义一致。
    assert out2[0].outputs[0].text == out1[0].outputs[0].text