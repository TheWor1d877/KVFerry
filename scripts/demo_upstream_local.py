"""上游联调脚本：起本机 vLLM，挂 KVFerryConnector 跑三条路径。

单进程引擎内装配传输引擎副本（调度器 + 哈希寻址数据面），三种场景：

- miss      未配置命中源，验证 connector 在真实引擎中加载且不阻塞请求；
- hit       预置块后跑命中请求，验证 meta 装配计划把接收缓冲数据写进
            vLLM 块槽位，请求完成且失败集合为空；
- retract   期限压到取回耗时以下（--send-delay 2 秒、--deadline 0.3 秒），
            撤读后按 kv_load_failure_policy=recompute 全量重算，请求完成
            且输出与直接 prefill 语义一致。

用法：
    source .venv/bin/activate
    python scripts/demo_upstream_local.py --scenario miss
    python scripts/demo_upstream_local.py --scenario hit
    python scripts/demo_upstream_local.py --scenario retract
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import threading
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
MODEL = Path("/home/howardhe/models/Qwen2.5-0.5B-Instruct")
MODEL_IDENTITY = "Qwen/Qwen3-1.7B@r20261213"
PROMPT_TOKEN_IDS = [100 + (index % 200) for index in range(128)]

sys.path.insert(0, str(REPO / "connector"))

from kvferry_connector.lookup import LookupResult  # noqa: E402
from kvferry_connector.scheduler import RequestDoneEvent  # noqa: E402


class DemoEngine:
    """传输引擎副本：调度器 + 哈希寻址数据面。

    send_request 后按延迟把块置完成（真实时间线程），期限到期由 tick 撤读；
    state/data 查 BlockTable 与预置数据。块字节数在引擎构造后从装配中心读。
    """

    def __init__(self, send_delay_s: float = 0.0) -> None:
        self.send_delay_s = send_delay_s
        self._block_bytes = 0
        self.payloads: dict[str, bytes] = {}
        self.sent: list[str] = []
        self.dones: list[RequestDoneEvent] = []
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
        self._buffer = PinnedPool(4 * block_bytes, block_bytes)

        def on_done(event: RequestDoneEvent) -> None:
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
        threading.Thread(target=self._tick_loop, daemon=True).start()

    def _tick_loop(self) -> None:
        while True:
            time.sleep(0.05)
            self.tick()

    def _send(self, blocks) -> None:
        for block in blocks:
            self.sent.append(block.block_id)
            if self.send_delay_s <= 0:
                self._complete(block)
            else:
                timer = threading.Timer(
                    self.send_delay_s, self._complete, args=(block,)
                )
                timer.daemon = True
                timer.start()

    def _complete(self, block) -> None:
        payload = self.payloads.get(block.block_id)
        if payload is None:
            payload = bytes(self._block_bytes)
            self.payloads[block.block_id] = payload
        self._scheduler.on_block_done(block.block_id, len(payload))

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
    """命中登记回调：块字节数就绪后惰性建立调度器再登记。"""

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
    """查询桩：arm 前一律未命中并记录哈希；arm 后按预置集合返回命中。"""

    def __init__(self) -> None:
        self.seen: list[list[str]] = []
        self.hit_prefixes: list[int] = []
        self.armed = False
        self.found: set[str] = set()

    def lookup(self, block_hashes):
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


def _print_outputs(outputs, generate_ms: float) -> None:
    for output in outputs:
        print(
            f"request_id={output.request_id} "
            f"prompt_tokens={len(output.prompt_token_ids)} "
            f"output_tokens={len(output.outputs[0].token_ids)} "
            f"generate_ms={generate_ms:.1f} text={output.outputs[0].text!r}"
        )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--model", default=str(MODEL))
    parser.add_argument("--max-tokens", type=int, default=8)
    parser.add_argument("--gpu-mem", type=float, default=0.55)
    parser.add_argument(
        "--scenario",
        choices=("miss", "hit", "retract"),
        default="miss",
        help="miss 未命中；hit 命中装配；retract 期限撤读重算",
    )
    parser.add_argument(
        "--send-delay",
        type=float,
        default=2.0,
        help="retract 场景的模拟取回耗时（秒）",
    )
    parser.add_argument(
        "--deadline-ms",
        type=int,
        default=300,
        help="retract 场景的块期限（毫秒），需小于取回耗时",
    )
    args = parser.parse_args()

    if not Path(args.model).exists():
        print(f"model not found: {args.model}")
        return 2

    # 单进程引擎让 scheduler 与 worker 两个角色共享装配中心接线。
    os.environ.setdefault("VLLM_ENABLE_V1_MULTIPROCESSING", "0")

    from kvferry_connector.upstream import _ASSEMBLY_HUB, reset_assembly_hub
    from vllm import LLM, SamplingParams

    logging.basicConfig(level=logging.INFO)
    reset_assembly_hub()

    hub = _ASSEMBLY_HUB
    engine: DemoEngine | None = None
    lookup = DemoLookup()
    extra_config: dict = {"model_identity": MODEL_IDENTITY}
    if args.scenario != "miss":
        engine = DemoEngine(
            send_delay_s=0.0 if args.scenario == "hit" else args.send_delay
        )
        hub.bind_transfer(registrar=DemoRegistrar(engine), fetch=engine, lookup=lookup)
        extra_config["deadline_ms"] = (
            30000 if args.scenario == "hit" else args.deadline_ms
        )

    llm = LLM(
        model=args.model,
        enforce_eager=True,
        gpu_memory_utilization=args.gpu_mem,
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
    connector = hub.scheduler_connector
    print(f"connector role=scheduler loaded={connector is not None}")
    print(f"assembly worker_ready={hub.worker_ready} block_bytes={hub.block_bytes}")

    sampling = SamplingParams(max_tokens=args.max_tokens, temperature=0.0)
    prompt = [{"prompt_token_ids": PROMPT_TOKEN_IDS}]

    started = time.monotonic()
    out1 = llm.generate(prompt, sampling)
    first_ms = (time.monotonic() - started) * 1000.0
    print("--- 第一条请求（直接 prefill / 未命中） ---")
    _print_outputs(out1, first_ms)
    print(f"lookup_calls={len(lookup.seen)} hit_prefixes={lookup.hit_prefixes}")

    if args.scenario == "miss":
        print(
            "result=miss_path_ok note=storage_addr not configured, "
            "every lookup misses; request completed locally"
        )
        return 0

    keys = [block_hash for call in lookup.seen for block_hash in call]
    payload = bytes(hub.block_bytes)
    for key in keys:
        engine.payloads[key] = payload
    lookup.arm(set(keys))
    print(f"armed blocks={len(keys)} payload_bytes={hub.block_bytes}")

    started = time.monotonic()
    out2 = llm.generate(prompt, sampling)
    second_ms = (time.monotonic() - started) * 1000.0
    print("--- 第二条请求（命中路径） ---")
    _print_outputs(out2, second_ms)
    print(f"lookup_calls={len(lookup.seen)} hit_prefixes={lookup.hit_prefixes}")
    if args.scenario == "retract":
        # 期限撤读由后台 tick 在请求完成后触发，主线程先等到事件落账。
        wait_until = time.monotonic() + args.send_delay + args.deadline_ms / 1000.0 + 2.0
        while not engine.dones and time.monotonic() < wait_until:
            time.sleep(0.05)
    print(f"transfer_sent={len(engine.sent)} done_events={len(engine.dones)}")

    if args.scenario == "hit":
        failed = [
            event.failed_block_ids for event in engine.dones if event.failed_block_ids
        ]
        assert lookup.hit_prefixes and max(lookup.hit_prefixes) > 0, "命中未发生"
        assert engine.sent, "命中块未登记传输"
        assert not failed, f"命中路径出现失败集合: {failed}"
        print("result=hit_path_ok note=external blocks assembled into vLLM slots")
        return 0

    # retract：期限撤读，D61 失败集合非空，recompute 全量重算。
    assert engine.dones, "撤读路径没有产出 D61 事件"
    event = engine.dones[-1]
    assert event.failed_block_ids, "撤读未把在飞块置失败"
    assert event.prefix_depth == 0, (
        f"截断点应为第一个失败块，prefix_depth={event.prefix_depth}"
    )
    same = out1[0].outputs[0].text == out2[0].outputs[0].text
    print(
        f"result=retract_path_ok failed_blocks={len(event.failed_block_ids)} "
        f"prefix_depth={event.prefix_depth} recompute_matches_prefill={same}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
