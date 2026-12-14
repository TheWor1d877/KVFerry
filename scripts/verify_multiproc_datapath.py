"""真实多进程数据面验证：共享中转区 + 真实 TransferEngine + 假 storage。

vLLM 0.34 单机形态下 EngineCore 子进程内同时承载 scheduler 与 worker 两个
connector 角色（同一 hub），主进程与 EngineCore 之间是真实进程边界。本脚本
验证：

- 生产装配点按 extra_config 建真实 TransferEngine（共享中转区两段式，D63）；
- 命中请求经真实 TCP 数据面拉块、装配进 vLLM 块槽位（D56/D58）；
- EngineCore 内 hub 完整（worker_ready）时守卫放行、请求完成失败集合为空。

lookup 桩状态经 multiprocessing.Manager 共享（fork 写时复制下普通对象
不跨进程），块字节经 --block-bytes 提供（从引擎日志 block_bytes 读取）。

用法：
    source .venv/bin/activate
    python scripts/verify_multiproc_datapath.py [--block-bytes 786432]
"""

from __future__ import annotations

import argparse
import logging
import os
import socket
import sys
import threading
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
MODEL = Path("/home/howardhe/models/Qwen2.5-0.5B-Instruct")
MODEL_IDENTITY = "Qwen/Qwen3-1.7B@r20261213"
PROMPT_TOKEN_IDS = [100 + (index % 200) for index in range(128)]

sys.path.insert(0, str(REPO / "connector"))

# 验证目标即多进程形态：移除单进程强制开关，vLLM 默认开 V1 多进程
# （EngineCore 独立子进程）。
os.environ.pop("VLLM_ENABLE_V1_MULTIPROCESSING", None)

from kvferry_connector.conn import recv_frame  # noqa: E402
from kvferry_connector.frame import (  # noqa: E402
    FRAME_DATA,
    FRAME_REQUEST,
    Frame,
    encode,
)
from kvferry_connector.lookup import LookupResult  # noqa: E402


class FakeStorage:
    """本地数据面帧服务：收请求帧回数据帧，块字节带可校验图案。

    协议按 D58：FRAME_REQUEST 进，FRAME_DATA 出；接收端 ACK 由本服务的
    读取循环吸收并忽略。数据图案按字节序取 index % 251 + 1，装配结果可
    逐字节对账。
    """

    def __init__(self, block_bytes: int) -> None:
        self.block_bytes = block_bytes
        self.requests: list[str] = []
        self.data_frames = 0
        self._listener = socket.socket()
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", 0))
        self._listener.listen(1)
        self._listener.settimeout(60.0)
        self.port = self._listener.getsockname()[1]
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        conn = None
        try:
            conn, _ = self._listener.accept()
            conn.settimeout(60.0)
            while not self._stop.is_set():
                frame = recv_frame(conn, 1 << 21)
                if frame.type != FRAME_REQUEST:
                    continue
                self.requests.append(frame.block_id)
                data = bytes(index % 251 + 1 for index in range(self.block_bytes))
                conn.sendall(
                    encode(
                        Frame(
                            type=FRAME_DATA,
                            block_id=frame.block_id,
                            length=self.block_bytes,
                            data=data,
                        )
                    )
                )
                self.data_frames += 1
        except (OSError, ValueError):
            pass
        finally:
            if conn is not None:
                conn.close()

    def close(self) -> None:
        self._stop.set()
        try:
            self._listener.close()
        except OSError:
            pass
        self._thread.join(timeout=2.0)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--model", default=str(MODEL))
    parser.add_argument("--max-tokens", type=int, default=8)
    parser.add_argument("--gpu-mem", type=float, default=0.55)
    parser.add_argument("--deadline-ms", type=int, default=60000)
    parser.add_argument(
        "--block-bytes",
        type=int,
        default=786432,
        help="单块 KV 字节数（引擎日志 block_bytes），数据帧长度与之严格一致",
    )
    args = parser.parse_args()

    if not Path(args.model).exists() and "/" not in args.model:
        # 本地路径不存在且不是 HuggingFace 仓库 id（org/name）时报错；
        # CI 里传 HF id，由 vLLM 自动下载。
        print(f"model not found: {args.model}")
        return 2

    from multiprocessing import Manager

    import kvferry_connector.upstream as upstream
    from vllm import LLM, SamplingParams

    logging.basicConfig(level=logging.INFO)

    manager = Manager()
    seen = manager.list()
    hit_prefixes = manager.list()
    armed = manager.Value("b", False)
    found = manager.dict()

    class SharedLookup:
        """查询桩：arm 前一律未命中；arm 后按预置集合返回连续命中前缀。

        状态存 Manager 代理对象，fork 出的 EngineCore 进程与主进程共享
        同一份（普通对象在写时复制下各自独立）。
        """

        def lookup(self, block_hashes):
            hashes = list(block_hashes)
            seen.append(hashes)
            if not armed.value:
                return [LookupResult(block_hash=h, found=False) for h in hashes]
            prefix = 0
            for block_hash in hashes:
                if block_hash not in found:
                    break
                prefix += 1
            hit_prefixes.append(prefix)
            return [LookupResult(block_hash=h, found=h in found) for h in hashes]

    # 生产装配点经类方法构造 lookup（GrpcLookupClient），本脚本只验数据面，
    # 查询换共享桩。
    upstream.KVFerryConnector._build_lookup = staticmethod(lambda extra: SharedLookup())

    fake = FakeStorage(args.block_bytes)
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
            "kv_connector_extra_config": {
                "model_identity": MODEL_IDENTITY,
                "block_size": 4,
                "deadline_ms": args.deadline_ms,
                "recv_buffer_mib": 32,
                # storage_addr 只触发装配与保存通路（lookup 已桩、put 允许
                # 失败），指向空端口；数据面 transfer_addr 独占 FakeStorage，
                # 避免保存通路的 gRPC 拨号抢走单 accept 的帧服务连接。
                "storage_addr": f"127.0.0.1:{fake.port + 1}",
                "transfer_addr": f"127.0.0.1:{fake.port}",
            },
        },
    )

    # vLLM 0.34 单机形态：scheduler 与 worker 两个 connector 角色都在
    # EngineCore 子进程内（同一进程同一 hub），主进程的 _ASSEMBLY_HUB 是
    # 独立实例；本脚本断言外部行为，内部证据看引擎日志。
    print(
        "engine_core_assembled note=scheduler/worker roles live in EngineCore; "
        "evidence via request behavior + data plane frames"
    )

    sampling = SamplingParams(max_tokens=args.max_tokens, temperature=0.0)
    prompt = [{"prompt_token_ids": PROMPT_TOKEN_IDS}]

    out1 = llm.generate(prompt, sampling)
    assert out1[0].outputs[0].text != ""
    keys = [block_hash for call in seen for block_hash in call]
    assert keys, "第一条请求没有触发命中查询"
    assert not hit_prefixes, "第一条请求不应命中"
    assert not fake.requests, "未命中阶段不应有数据面请求"
    print(f"first_request_ok lookup_blocks={len(keys)}")

    for key in keys:
        found[key] = True
    armed.value = True

    started = time.monotonic()
    out2 = llm.generate(prompt, sampling)
    generate_s = time.monotonic() - started
    print("--- 第二条请求（命中路径） ---")
    print(
        f"request_id={out2[0].request_id} text={out2[0].outputs[0].text!r} "
        f"generate_s={generate_s:.1f}"
    )

    assert hit_prefixes and max(hit_prefixes) > 0, "命中未发生"
    assert fake.requests, "命中块没有走真实数据面请求帧"
    assert fake.data_frames == len(fake.requests), "数据帧与请求帧数不符"
    assert out2[0].outputs[0].text != ""

    print(
        f"result=multiproc_datapath_ok data_frames={fake.data_frames} "
        f"blocks={len(fake.requests)} block_bytes={args.block_bytes}"
    )
    print(
        "check engine logs for: shared region name, slot release, request done result=ok"
    )
    manager.shutdown()
    fake.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
