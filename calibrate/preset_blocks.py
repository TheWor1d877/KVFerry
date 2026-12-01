#!/usr/bin/env python3
"""向 storage 预置合法 KV 块的冒烟装置脚本。

背景与用途
==========
当前全系统没有组件写 KV 块（connector 的 save_kv_layer 留空是有意的分期决策，
下沉通路未接线），storage 数据文件只有 71 字节文件头，取回链路无块可读。
本脚本不改动产品代码，直接向 storage 发起 PutBlock 写入合法满块，供冒烟装置
的决策查询命中后走取回链路。

用法
====
    .venv/bin/python calibrate/preset_blocks.py \
        --spec-file /tmp/kvferry-smoke-spec.json \
        [--decision-log /home/howardhe/kvferry-bench/smoke/logs/decision.jsonl] \
        [--storage-addr 127.0.0.1:9100] [--node-id node-1] \
        [--limit 200] [--timeout-s 10] [--dry-run]

spec.json 预期字段
==================
与 storage/internal/spec 的 KVCacheSpec JSON 标签一致，恰好四字段：
    {"block_bytes": 4096, "kv_precision": "fp16",
     "bytes_per_token": 512, "alignment_pad": 0}
- block_bytes：正整数，块字节口径；PutBlock 的 block_data 长度必须精确等于它。
- kv_precision：存储支持集合内取值，当前为 "fp16" 或 "bf16"。
- bytes_per_token：正整数。
- alignment_pad：非负整数。
PutBlockRequest.spec 四字段必须与存储节点口径逐项一致（KVCacheSpec.Equal）。
storage 节点自身口径来自其启动配置的 spec 文件；本脚本的 --spec-file 必须传入
同一份口径，不一致会被 ValidatePut 以 InvalidArgument 拒收。

哈希来源与重放稳定性前提
========================
--decision-log 的 JSONL 逐行递归扫描全部字符串值，提取 64 位小写 hex 哈希，
校验与保序去重后作为预置集合。经核实，现有冒烟决策日志（全部 2469 行的
action 均为 recompute，字段集合不含块哈希）内没有块哈希，字面提取为零；
提取为零时兜底按每行 request_id 派生 sha256 确定性哈希（同轨迹重放时
request_id 稳定，派生值随之稳定；缺失 request_id 的行按整行文本派生）。
命中前提：预置哈希只有出现在决策查询装置上报的 prefix_hashes 里才会被决策
命中。本脚本预置的哈希配合「查询哈希与预置哈希同源」的探针式冒烟装置（决策
查询直接复用本脚本输出的哈希集合）可命中取回链路；真实 vLLM 引擎重放时自算
的块哈希由 token ids 决定，与本脚本派生值不同，不会命中，属预期外用法。

失败语义
========
- InvalidArgument：对应 ValidatePut 四项校验之一——spec 与节点口径不一致、
  block_hash 为空、block_data 长度不等于口径 block_bytes、块字节超过
  rpc_max_message_mb。脚本立即失败并打印请求 spec 对照与错误详情，显式提示
  是 spec 不对齐类问题，不静默跳过。
- Unavailable：存储节点未就绪或地址不可达，立即失败。
- 其余错误：带块哈希、错误码与详情中止。
自检：预置完成后逐哈希 LookupBlocks，输出命中与缺失统计；存在缺失时退出码 1。
--dry-run 只打印 spec 摘要、哈希来源与条数及示例，不发起 gRPC。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parents[1]
DEFAULT_DECISION_LOG = "/home/howardhe/kvferry-bench/smoke/logs/decision.jsonl"
DEFAULT_STORAGE_ADDR = "127.0.0.1:9100"
DEFAULT_NODE_ID = "node-1"
PROGRESS_EVERY = 200
BLOCK_STORE = "/kvferry.storage.v1.BlockStore"

HASH_RE = re.compile(r"[0-9a-f]{64}")
SPEC_FIELDS = ("block_bytes", "kv_precision", "bytes_per_token", "alignment_pad")
SUPPORTED_PRECISIONS = ("fp16", "bf16")


class PresetError(RuntimeError):
    """预置流程的可诊断失败：消息面向操作者，直接可读。"""


@dataclass(frozen=True)
class KvSpec:
    """storage 节点口径四项，与 KVCacheSpec 逐项对应。"""

    block_bytes: int
    kv_precision: str
    bytes_per_token: int
    alignment_pad: int

    def summary(self) -> str:
        return (
            f"block_bytes={self.block_bytes} kv_precision={self.kv_precision} "
            f"bytes_per_token={self.bytes_per_token} alignment_pad={self.alignment_pad}"
        )


def is_valid_hash(value: str) -> bool:
    """64 位小写 hex 判定，与 Go 侧 hex 编码口径一致。"""
    return bool(HASH_RE.fullmatch(value))


def parse_spec_file(path: str) -> KvSpec:
    """读 storage 口径文件并校验四字段，字段缺失或值不合法即报错。"""
    try:
        raw = Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise PresetError(f"spec 文件不可读：{path}（{exc}）") from exc
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise PresetError(f"spec 文件不是合法 JSON：{path}（{exc}）") from exc
    if not isinstance(data, dict):
        raise PresetError(f"spec 文件顶层须为 JSON 对象：{path}")
    missing = [field for field in SPEC_FIELDS if field not in data]
    if missing:
        raise PresetError(
            f"spec 文件缺字段 {missing}，预期恰好四字段 {list(SPEC_FIELDS)}：{path}"
        )
    try:
        spec = KvSpec(
            block_bytes=int(data["block_bytes"]),
            kv_precision=str(data["kv_precision"]),
            bytes_per_token=int(data["bytes_per_token"]),
            alignment_pad=int(data["alignment_pad"]),
        )
    except (TypeError, ValueError) as exc:
        raise PresetError(
            f"spec 字段类型不符（三个整数一个字符串）：{path}（{exc}）"
        ) from exc
    if spec.block_bytes <= 0:
        raise PresetError(f"block_bytes 须为正，got {spec.block_bytes}")
    if spec.bytes_per_token <= 0:
        raise PresetError(f"bytes_per_token 须为正，got {spec.bytes_per_token}")
    if spec.kv_precision not in SUPPORTED_PRECISIONS:
        raise PresetError(
            f"kv_precision {spec.kv_precision!r} 不在存储支持集合 {list(SUPPORTED_PRECISIONS)} 内"
        )
    if spec.alignment_pad < 0:
        raise PresetError(f"alignment_pad 不得为负，got {spec.alignment_pad}")
    return spec


def _iter_strings(value) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from _iter_strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from _iter_strings(item)


def _iter_records(path: Path):
    try:
        handle = path.open(encoding="utf-8")
    except OSError as exc:
        raise PresetError(f"决策日志不可读：{path}（{exc}）") from exc
    with handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                yield line


def _dedup(values) -> list[str]:
    seen: set[str] = set()
    ordered: list[str] = []
    for value in values:
        if value not in seen:
            seen.add(value)
            ordered.append(value)
    return ordered


def extract_hex_hashes(path: Path) -> list[str]:
    """逐行递归扫描 JSONL 全部字符串值，提取 64-hex 哈希，保序去重。"""
    candidates: list[str] = []
    for record in _iter_records(path):
        for value in _iter_strings(record):
            if is_valid_hash(value):
                candidates.append(value)
    return _dedup(candidates)


def derive_hashes(path: Path) -> list[str]:
    """按每行 request_id 派生确定性 64-hex 哈希，保序去重。

    同一 request_id 的派生值跨次运行稳定；缺失 request_id 的行按整行文本派生。
    """
    derived: list[str] = []
    for record in _iter_records(path):
        seed = record.get("request_id") if isinstance(record, dict) else None
        if not isinstance(seed, str) or not seed:
            seed = (
                record
                if isinstance(record, str)
                else json.dumps(record, ensure_ascii=False, sort_keys=True)
            )
        derived.append(hashlib.sha256(f"kvferry-preset:{seed}".encode()).hexdigest())
    return _dedup(derived)


def collect_hashes(path: Path, limit: int | None = None) -> tuple[list[str], str]:
    """组装预置哈希集合，返回（哈希列表，来源标注）。

    优先字面提取 64-hex；为零时兜底 request_id 派生；出口统一过 64-hex 校验，
    再按 limit 截断（limit 缺省保留全部）。
    """
    hashes = extract_hex_hashes(path)
    source = "日志提取"
    if not hashes:
        hashes = derive_hashes(path)
        source = "request_id 派生（日志无字面哈希）"
    hashes = [h for h in hashes if is_valid_hash(h)]
    if limit is not None:
        hashes = hashes[:limit]
    return hashes, source


class StorageClient:
    """BlockStore 的 PutBlock 与 LookupBlocks 薄客户端，gRPC 交互集中在此。"""

    def __init__(self, addr: str, timeout_s: float):
        try:
            import grpc
        except ImportError as exc:
            raise PresetError("预置块需要 grpcio（项目 .venv 已带）") from exc
        connector_dir = REPO_DIR / "connector"
        if str(connector_dir) not in sys.path:
            sys.path.insert(0, str(connector_dir))
        from kvferry_connector import storage_pb2

        self._pb = storage_pb2
        self._timeout_s = timeout_s
        self._channel = grpc.insecure_channel(
            addr,
            options=[
                ("grpc.max_send_message_length", -1),
                ("grpc.max_receive_message_length", -1),
            ],
        )
        self._put = self._channel.unary_unary(
            f"{BLOCK_STORE}/PutBlock",
            request_serializer=storage_pb2.PutBlockRequest.SerializeToString,
            response_deserializer=storage_pb2.PutBlockResponse.FromString,
        )
        self._lookup = self._channel.unary_unary(
            f"{BLOCK_STORE}/LookupBlocks",
            request_serializer=storage_pb2.LookupBlocksRequest.SerializeToString,
            response_deserializer=storage_pb2.LookupBlocksResponse.FromString,
        )

    @staticmethod
    def _kv_spec(pb, spec: KvSpec):
        return pb.KVSpec(
            block_bytes=spec.block_bytes,
            kv_precision=spec.kv_precision,
            bytes_per_token=spec.bytes_per_token,
            alignment_pad=spec.alignment_pad,
        )

    def put(self, node_id: str, block_hash: str, spec: KvSpec, data: bytes) -> None:
        """写入一个满块；任何 gRPC 失败转译为带诊断的 PresetError。"""
        request = self._pb.PutBlockRequest(
            node_id=node_id,
            block_hash=block_hash,
            spec=self._kv_spec(self._pb, spec),
            block_data=data,
        )
        try:
            self._put(request, timeout=self._timeout_s)
        except Exception as exc:
            raise PresetError(self._put_failure(block_hash, spec, exc)) from exc

    @staticmethod
    def _put_failure(block_hash: str, spec: KvSpec, exc: Exception) -> str:
        code_attr = getattr(exc, "code", None)
        raw_code = code_attr() if callable(code_attr) else None
        code = (
            getattr(raw_code, "name", str(raw_code))
            if raw_code is not None
            else "unknown"
        )
        detail_attr = getattr(exc, "details", None)
        detail = detail_attr() if callable(detail_attr) else ""
        lines = [f"PutBlock 失败 hash={block_hash} code={code} detail={detail}"]
        if code == "INVALID_ARGUMENT":
            lines += [
                "该错误码对应 ValidatePut 四项校验之一：",
                f"  - 请求 spec 与节点口径不一致（须逐项相等：{spec.summary()}）",
                "  - block_hash 为空",
                f"  - block_data 长度不等于口径 block_bytes（应恰为 {spec.block_bytes} 字节）",
                "  - 块字节超过 rpc_max_message_mb",
                "最常见原因是 --spec-file 与存储节点 spec 不对齐，请核对四字段后重试。",
            ]
        elif code == "UNAVAILABLE":
            lines.append(
                "存储节点未就绪或地址不可达，请确认 storage 已启动且 --storage-addr 正确。"
            )
        return "\n".join(lines)

    def lookup(self, hashes: list[str]) -> dict[str, bool]:
        """逐哈希查询登记状态，返回 hash 到 found 的映射。"""
        request = self._pb.LookupBlocksRequest(block_hashes=list(hashes))
        try:
            response = self._lookup(request, timeout=self._timeout_s)
        except Exception as exc:
            raise PresetError(f"LookupBlocks 失败：{exc}") from exc
        return {entry.block_hash: entry.found for entry in response.entries}

    def close(self) -> None:
        self._channel.close()


def run(args: argparse.Namespace) -> int:
    spec = parse_spec_file(args.spec_file)
    hashes, source = collect_hashes(Path(args.decision_log), args.limit)
    if not hashes:
        raise PresetError(
            f"决策日志无可预置哈希（提取与派生均为零）：{args.decision_log}"
        )
    print(f"[spec] {spec.summary()}")
    print(f"[hash] 来源={source} 条数={len(hashes)}")
    if args.dry_run:
        for value in hashes[:5]:
            print(f"[hash] 示例 {value}")
        print("[dry-run] 只做计划检查，未发起 gRPC")
        return 0

    client = StorageClient(args.storage_addr, args.timeout_s)
    try:
        # 块数据是裸 KV 字节，存储不校验语义；零填充满块即可通过 CRC 与长度校验。
        payload = b"\x00" * spec.block_bytes
        for index, value in enumerate(hashes, 1):
            client.put(args.node_id, value, spec, payload)
            if index % PROGRESS_EVERY == 0:
                print(f"[put] 已预置 {index}/{len(hashes)}")
        print(f"[put] 预置完成 {len(hashes)} 条")
        found = client.lookup(hashes)
        missing = [value for value in hashes if not found.get(value, False)]
        hit = len(hashes) - len(missing)
        print(f"[verify] lookup {len(hashes)} 条：命中 {hit}，缺失 {len(missing)}")
        for value in missing[:10]:
            print(f"[verify] missing {value}")
        return 0 if not missing else 1
    finally:
        client.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="向 storage 预置合法 KV 块的冒烟装置脚本（详见模块 docstring）",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--spec-file",
        required=True,
        help="storage 口径 JSON（四字段 block_bytes/kv_precision/bytes_per_token/alignment_pad），须与节点口径一致",
    )
    parser.add_argument(
        "--decision-log",
        default=DEFAULT_DECISION_LOG,
        help=f"决策 JSONL 日志路径，哈希来源（默认 {DEFAULT_DECISION_LOG}）",
    )
    parser.add_argument(
        "--storage-addr",
        default=DEFAULT_STORAGE_ADDR,
        help=f"storage gRPC 目标（默认 {DEFAULT_STORAGE_ADDR}）",
    )
    parser.add_argument(
        "--node-id",
        default=DEFAULT_NODE_ID,
        help=f"PutBlock 请求携带的节点标识（默认 {DEFAULT_NODE_ID}）",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="预置块数上限（默认全部提取到的哈希）",
    )
    parser.add_argument(
        "--timeout-s",
        type=float,
        default=10.0,
        help="单次 gRPC 调用超时秒数（默认 10）",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="只打印将预置的哈希数与 spec 摘要，不发起 gRPC",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.limit is not None and args.limit < 0:
        print("[error] --limit 不得为负", file=sys.stderr)
        return 2
    try:
        return run(args)
    except PresetError as exc:
        print(f"[error] {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
