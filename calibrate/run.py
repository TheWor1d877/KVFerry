"""标定命令入口：调度标定链路、落盘与退出码（D31）。"""

from __future__ import annotations

import argparse
import json
import os
import random
import re
import sys
import threading
import time
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

import config
import fetchbench
import interbench
import recompbench
import tables
import writebench

# D38：rpc_s 的探测请求为对 storage BlockStore 端点的一次真实块读（GetBlock），
# 探测块口径与满块写入、往返计时都在 interbench，main 只装配块口径。
_VLLM_COMPLETIONS_PATH = "/v1/completions"  # vLLM OpenAI 兼容 completions 端点
_VLLM_SLEEP_PATH = "/sleep"  # vLLM dev 管理端点：睡眠并丢弃 KV cache
_VLLM_WAKE_UP_PATH = "/wake_up"  # vLLM dev 管理端点：恢复推理服务
_HTTP_TIMEOUT_S = 600
_PREFILL_TOKEN_ID_LOW = 1000  # 随机 token id 区间下限，避开特殊 token 区段
_PREFILL_TOKEN_ID_HIGH = 30000  # 区间上限取常见词表的安全范围

_PRECISION_ELEMENT_BYTES = {
    "fp16": 2,
    "float16": 2,
    "half": 2,
    "bf16": 2,
    "bfloat16": 2,
    "fp8": 1,
    "float8": 1,
    "fp8_e4m3": 1,
    "fp8_e4m3fn": 1,
    "fp8_e5m2": 1,
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="run.py", description="代价表标定命令（D31）")
    parser.add_argument(
        "--out",
        default=str(Path.home() / "kvferry-bench" / "data" / "tables"),
        help="表库根目录（D31），缺省 ~/kvferry-bench/data/tables",
    )
    parser.add_argument("--engine", default=None, help="引擎端点")
    parser.add_argument(
        "--fetch-endpoint",
        default=None,
        help="storage BlockStore gRPC 端点，rpc_s 真实块读探测用（D38）",
    )
    parser.add_argument("--model-path", default=None, help="模型路径")
    parser.add_argument("--kv-precision", default="unknown", help="KV 精度口径")
    parser.add_argument(
        "--block-tokens", type=int, default=16, help="KV 块 token 数口径"
    )
    parser.add_argument(
        "--kv-bytes-per-token",
        type=float,
        default=None,
        help="每 token KV 字节数（可缺省，缺省按模型 config.json 推算，D37）",
    )
    parser.add_argument("--trace", default=None, help="定值扫描轨迹路径")
    parser.add_argument(
        "--nominal-file", default=None, help="路径到标称带宽的 JSON 映射"
    )
    parser.add_argument(
        "--remote-sink",
        default=None,
        help="tcp-remote 双机标定远端 sink 地址 HOST:PORT（D91），未配置跳过跨机行",
    )
    parser.add_argument(
        "--rdma-sink",
        default=None,
        help="RDMA 远端 sink 地址 HOST:PORT（D180），未配置跳过 RDMA 两行",
    )
    parser.add_argument(
        "--rdma-device",
        default=None,
        help="RDMA 探针设备名，缺省取首个 RDMA 设备（D237）",
    )
    parser.add_argument(
        "--rdma-gid-index",
        type=int,
        default=None,
        help="RDMA 探针 GID 索引，缺省取 GID 表首个 IPv4 mapped 项（D237）",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    table_root = Path(args.out).expanduser().resolve()
    # D36：标定命令与探针、被动聚合器同经该键定位表库根，测量块文件落在其下
    os.environ[config.ENV_COST_TABLE_ROOT] = str(table_root)
    try:
        # D37：每 token KV 字节显式值直接使用，缺省按模型 config.json 推算，
        # 推算不适用（MLA）且未显式指定时报错退出
        kv_bytes_per_token = _resolve_kv_bytes_per_token(args)
        # 引擎客户端先装配：端点缺失时早失败，不空跑 T1
        engine = _build_engine_client(args.engine)
        nominal = _load_nominal(args.nominal_file)
        # 工作点锚点：真实块字节按 block_tokens 乘每 token KV 字节折算，T1 最小档
        # 落在该字节上直测；不声明锚点时最小档按档位表首档，块的实测值会落到
        # 最小档以下被线性折算、丢掉带宽项（D27）
        fetchbench.set_block_bytes(
            args.block_tokens * int(kv_bytes_per_token),
        )
        # D91：跨机行双机实测，远端地址未配置时 build_t1 跳过 tcp-remote 不产出表行
        fetchbench.set_remote_sink(args.remote_sink)
        # D180/D237：RDMA 探针装配失败（pyverbs 不可用、设备枚举为空）按缺装置
        # 跳过 RDMA 两行，原因打 stderr，其余路径照常
        _wire_rdma_probe(args)
        # D250：装配期五级探测定档，gds 或 compat 注入 cuFile 真实现，
        # unavailable 不注入让 nvme-direct 行跳过；定档结果随 gds_mode 落盘
        gds_mode = _wire_direct_measure()
        print("采口径字段", file=sys.stderr)
        provenance = config.collect_provenance(
            args.engine or "",
            args.model_path or "unknown",
            args.kv_precision,
            args.block_tokens,
        )
        print("T1 传输标定", file=sys.stderr)
        # D180/D181：RDMA 行与 MR 注册耗时同一轮标定，行口径随实测环境标注（D236）
        t1, mr_registration = fetchbench.build_t1_with_mr(nominal)
        print("存储写标定", file=sys.stderr)
        # D39：写列标定紧跟 T1 读标定，同窗口冷态，不依赖引擎写路径；
        # 写方向标称带宽经 --nominal-file 的 nvme-write 键可选提供
        write_fit = writebench.build_write_fit(
            nominal.get(writebench.WRITE_ROW) if nominal else None
        )
        print("T2 重算标定", file=sys.stderr)
        t2 = recompbench.build_t2(engine)
        print("T3 干扰对测", file=sys.stderr)
        interbench.set_engine(engine)
        # D38：rpc_s 探测改真实块读，探测块口径按标定参数装配，与 storage
        # 节点 spec 一致才可读写（D44、D55）
        interbench._rpc_probe_spec = _rpc_probe_spec(kv_bytes_per_token, args)
        # D37：定值扫描重放的两笔账按显式或推算的每 token KV 字节换算
        interbench._REPLAY_KV_BYTES_PER_TOKEN = kv_bytes_per_token
        # T3 对测口径随部署定档：transfer_path=tcp 下走 tcp-loopback，
        # nvme-direct 需 cuFile/GDS，无 GDS 环境不可用（D38）
        t3_forward, t3_reverse = interbench.build_t3("tcp-loopback")
        cost_tables = tables.CostTables(
            version="",
            provenance=provenance,
            calibrated_at=datetime.now(UTC).isoformat(),
            t1=t1,
            t2=t2,
            t3_forward=t3_forward,
            t3_reverse=t3_reverse,
            t4={},
            tuned={},
            # D39：写上限落 T1 表文件的 t1_write 列组，取回与重算两笔账不用写方向数据
            t1_write={writebench.WRITE_ROW: write_fit},
            # D181：MR 注册耗时作为附加字段落 t1 表，不进拟合与固定开销
            mr_registration=mr_registration,
        )
        print("T4 开销实测", file=sys.stderr)
        cost_tables.t4 = interbench.measure_decision_overhead(
            cost_tables, args.fetch_endpoint
        )
        print("定值扫描", file=sys.stderr)
        cost_tables.tuned = interbench.sweep_tuned(
            Path(args.trace) if args.trace else None, cost_tables
        )
        # 版本目录落盘即注入链源头（TODO B 类条目二）：目录名是权威版本号，
        # 消费方（bench 的 cost_table_version、决策服务与取回组件）经
        # KVFERRY_COST_TABLE_ROOT 按版本读取，约定见 tables.py 顶部注释。
        final_dir = tables.write_version(table_root, cost_tables)
        # D242：定档三值随 t1 表文件顶层落盘
        _stamp_gds_mode(final_dir, gds_mode)
        print(f"落盘版本目录: {final_dir}", file=sys.stderr)
        return 0
    except Exception as exc:
        print(f"标定失败，退出码 1，不落版本目录: {exc}", file=sys.stderr)
        return 1


def _wire_rdma_probe(args: argparse.Namespace) -> None:
    """装配 RDMA 探针并注入 fetchbench 的测量、MR 注册与行口径三个注入点（D180、D236、D237）。"""
    fetchbench.set_rdma_sink(args.rdma_sink)
    if not (args.rdma_sink or "").strip():
        _clear_rdma_injections()
        return
    try:
        from rdma_probe import PyverbsProbe

        probe = PyverbsProbe(
            sink=args.rdma_sink,
            device=args.rdma_device,
            gid_index=args.rdma_gid_index,
        )
    except Exception as exc:
        print(f"跳过 RDMA 两行：探针装配失败，{exc}", file=sys.stderr)
        _clear_rdma_injections()
        return
    fetchbench.set_rdma_measure(probe.measure_block_times)
    fetchbench.set_mr_measure(probe.measure_mr_registration)
    fetchbench.set_rdma_caliber(probe.caliber)
    print(
        f"RDMA 探针已装配：设备 {probe.device}，GID 索引 {probe.gid_index}，"
        f"口径 {probe.caliber}",
        file=sys.stderr,
    )


def _clear_rdma_injections() -> None:
    """清空 RDMA 三个注入点，sink 未配置或探针装配失败时不残留上一轮注入（D180、D236）。"""
    fetchbench.set_rdma_measure(None)
    fetchbench.set_mr_measure(None)
    fetchbench.set_rdma_caliber(None)


def _wire_direct_measure() -> str:
    """装配期五级探测定档并注入 nvme-direct 行测量（D250）。

    gds 或 compat 注入 cuFile 真实现，unavailable 不注入、该行跳过（D242）；
    定档结果打一条提示走 stderr（logging.md 代价表节），返回定档三值随
    gds_mode 落盘。
    """
    # cufile.py 为共享模块，标定命令经 connector 包路径动态引入（D250），
    # 同 interbench 引 storage_pb2 既有做法
    connector_dir = Path(__file__).resolve().parents[1] / "connector"
    if str(connector_dir) not in sys.path:
        sys.path.insert(0, str(connector_dir))
    from kvferry_connector import cufile

    mode = cufile.detect_mode()
    reasons = cufile.probe_reasons()
    print(
        f"标定装配探测定档: probe_level={_probe_level(reasons)} "
        f"mode={mode} reason={_probe_stop_reason(reasons)}",
        file=sys.stderr,
    )
    fetchbench.set_gds_mode(mode)
    if mode in (cufile.MODE_GDS, cufile.MODE_COMPAT):
        fetchbench.set_direct_measure(fetchbench.measure_cufile_direct)
        print(
            f"nvme-direct 行测量已装配：cuFile 端到端，定档 {mode}（D250）",
            file=sys.stderr,
        )
    else:
        # D250：定档退 pinned 不注入、nvme-direct 行跳过；清注入不残留
        # 上一轮装配（同 RDMA 注入清理先例）
        fetchbench.set_direct_measure(None)
    return mode


def _probe_level(reasons: list[str]) -> int:
    """探测到达的级号（D243）：停级原因携 probe_level=N，全过取 5。"""
    for item in reasons:
        match = re.search(r"probe_level=(\d+)", item)
        if match:
            return int(match.group(1))
    return 5


def _probe_stop_reason(reasons: list[str]) -> str:
    """停级原因文本（D243）：全过为空串。"""
    for item in reasons:
        _, _, reason = item.partition("reason=")
        if reason:
            return reason
    return ""


def _stamp_gds_mode(final_dir: Path, gds_mode: str) -> None:
    """t1 表文件顶层落定档三值（D242）：版本目录产出即补写该字段并重算
    manifest，版本号与 sha256 校验不受影响（D29、D30）。"""
    path = final_dir / tables.T1_FILE
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["gds_mode"] = gds_mode
    tmp = final_dir / f"{tables.T1_FILE}.tmp"
    tmp.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    os.replace(tmp, path)
    tables.rewrite_manifest(final_dir)


class _VllmEngineClient:
    """vLLM OpenAI 兼容服务器的真实引擎客户端：端点交互全走 HTTP，不 import vllm 包。

    prefill_segment 与 decode_batch 经 /v1/completions 发请求；clear_kv_pool
    经 dev 管理端点 /sleep 与 /wake_up 清引擎 KV 池。
    """

    def __init__(self, endpoint: str) -> None:
        self._endpoint = (endpoint or "").strip().rstrip("/")

    def prefill_segment(self, prompt_tokens: int) -> tuple[int, float]:
        # 取法依据：非流式响应计总耗时（请求发起到响应接收的壁钟时长）、
        # usage 字段取 token 数；prompt 为全新随机 token id 序列保证引擎
        # 零命中，零命中下 usage.prompt_tokens 即实际计算 token 数，命中段
        # 不计入分母（D27）；max_tokens=1 的一步 decode 相对 prefill 量级可忽略
        payload = {
            "prompt": _random_token_ids(int(prompt_tokens)),
            "max_tokens": 1,
            "temperature": 0.0,
            "stream": False,
        }
        start = time.perf_counter()
        usage = _post_json(self._completions_url(), payload, _HTTP_TIMEOUT_S)
        elapsed = time.perf_counter() - start
        # vLLM 0.34 的 usage 嵌在响应体 usage 键下，老版本顶层直给，两形态兼容
        nested = usage.get("usage")
        if isinstance(nested, dict):
            usage = nested
        computed = int(usage.get("prompt_tokens", 0))
        if computed <= 0:
            raise RuntimeError("completions 响应 usage.prompt_tokens 非正（D27）")
        return computed, elapsed

    def decode_batch(self, batch: int, prompt_tokens: int) -> float:
        # decode 步时间：batch 路并发 max_tokens=1 请求，窗口耗时从并发发出
        # 计到全部响应返回；prompt_tokens=0 时按最短单 token prompt 发起
        if batch <= 0:
            raise ValueError(f"decode 批必须为正数: {batch}")
        payload = {
            "prompt": _random_token_ids(max(int(prompt_tokens), 1)),
            "max_tokens": 1,
            "temperature": 0.0,
            "stream": False,
        }
        url = self._completions_url()
        errors: list[BaseException] = []

        def send_one() -> None:
            try:
                _post_json(url, payload, _HTTP_TIMEOUT_S)
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=send_one) for _ in range(batch)]
        start = time.perf_counter()
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        elapsed = time.perf_counter() - start
        if errors:
            raise errors[0]
        return elapsed

    def clear_kv_pool(self) -> None:
        # 清引擎 KV 池走 /sleep 与 /wake_up 管理端点：两路由 vllm dev 路由提供，
        # 服务器须以环境变量 VLLM_SERVER_DEV_MODE=1 启动才挂载该组端点，且引擎
        # 须带 --enable-sleep-mode 启动；sleep level=1 丢弃 KV cache 并把权重
        # 挪到 CPU，wake_up 恢复推理服务。replica 部署未带 sleep mode 时端点
        # 404：无前缀缓存下请求结束即归还 KV 槽位，清池仅防污染，跳过不阻断
        try:
            _post_json(
                self._admin_url(_VLLM_SLEEP_PATH) + "?level=1", {}, _HTTP_TIMEOUT_S
            )
            _post_json(self._admin_url(_VLLM_WAKE_UP_PATH), {}, _HTTP_TIMEOUT_S)
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                raise
            print(
                "跳过清池：引擎未挂 dev 管理端点（无 --enable-sleep-mode），D27",
                file=sys.stderr,
            )

    def _completions_url(self) -> str:
        return self._endpoint + _VLLM_COMPLETIONS_PATH

    def _admin_url(self, path: str) -> str:
        return self._endpoint + path


def _rpc_probe_spec(
    kv_bytes_per_token: float, args: argparse.Namespace
) -> tuple[int, str, int, int]:
    # D38：rpc_s 探测块按标定口径构造，块字节取 block_tokens 乘每 token KV
    # 字节，对齐补齐标定侧无参数取 0；口径与 storage 节点 spec 不一致时由
    # 探测请求的口径校验拒收（D44、D55）
    bytes_per_token = int(kv_bytes_per_token)
    return (
        args.block_tokens * bytes_per_token,
        args.kv_precision,
        bytes_per_token,
        0,
    )


def _post_json(url: str, payload: dict, timeout_s: float) -> dict:
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=timeout_s) as response:
        return json.loads(response.read().decode("utf-8"))


def _random_token_ids(count: int) -> list[int]:
    return [
        random.randint(_PREFILL_TOKEN_ID_LOW, _PREFILL_TOKEN_ID_HIGH)
        for _ in range(count)
    ]


def _resolve_kv_bytes_per_token(args: argparse.Namespace) -> float:
    # D37：显式值直接使用不推算；未显式指定时按 --model-path 下 config.json
    # 推算；推算不适用且未显式指定时报错退出（由 main 以退出码 1 结束）
    if args.kv_bytes_per_token is not None:
        return float(args.kv_bytes_per_token)
    if not (args.model_path or "").strip():
        raise ValueError(
            "--kv-bytes-per-token 未指定且无 --model-path，"
            "每 token KV 字节数无从推算（D37）"
        )
    return _infer_kv_bytes_per_token(args.model_path)


def _infer_kv_bytes_per_token(model_path: str) -> float:
    # D37：每 token 字节数 = 2 × 层数 × KV 头数 × 每头维度 × 精度字节；
    # config 无 head_dim 时按 hidden_size 除以注意力头数；fp16 与 bf16 每元素
    # 2 字节、fp8 为 1 字节；含 kv_lora_rank（MLA 压缩特征）推算不适用
    payload = json.loads((Path(model_path) / "config.json").read_text(encoding="utf-8"))
    if "kv_lora_rank" in payload:
        raise ValueError(
            "模型 config.json 含 kv_lora_rank（MLA 压缩形态），"
            "每 token KV 字节数推算不适用，须显式指定（D37）"
        )
    layers = int(payload["num_hidden_layers"])
    kv_heads = int(payload.get("num_key_value_heads") or payload["num_attention_heads"])
    head_dim = payload.get("head_dim")
    if head_dim is None:
        head_dim = int(payload["hidden_size"]) // int(payload["num_attention_heads"])
    element_bytes = _precision_element_bytes(str(payload.get("torch_dtype", "")))
    return float(2 * layers * kv_heads * int(head_dim) * element_bytes)


def _precision_element_bytes(torch_dtype: str) -> int:
    key = torch_dtype.strip().lower()
    if key not in _PRECISION_ELEMENT_BYTES:
        raise ValueError(
            f"无法识别 KV 精度 {torch_dtype!r}，每 token KV 字节数推算不适用（D37）"
        )
    return _PRECISION_ELEMENT_BYTES[key]


def _load_nominal(path_text: str | None) -> dict[str, float] | None:
    if not path_text:
        return None
    payload = json.loads(Path(path_text).read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"标称带宽映射须为 JSON 对象: {path_text}")
    return {str(key): float(value) for key, value in payload.items()}


def _build_engine_client(engine_endpoint: str | None) -> _VllmEngineClient:
    if not (engine_endpoint or "").strip():
        raise ValueError("未提供 --engine 端点，T2 起各链路无法执行（D31）")
    return _VllmEngineClient(engine_endpoint)


if __name__ == "__main__":
    sys.exit(main())
