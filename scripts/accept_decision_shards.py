#!/usr/bin/env python3
"""分片跨节点取回验收：真实决策服务 + 两个真实存储节点，两片分落两节点。

这条链路是本机唯一跑不到、只能到租机才能验的部分：存储把块事件上报决策，
决策按分片给出落点（ShardPlacement），连接器据此逐片取回再拼接。脚本把它变成本机
可执行的一次验收，输出逐项结论并给退出码，不再靠人到租机上读日志判断。

验收项：

1. 两片分别写入两个存储节点后，决策索引能查到该块（事件上报生效）；
2. 强制取回时响应携带两条分片落点，节点分别为写入的那两个节点；
3. 按决策给出的落点逐片取回，字节与写入一致；
4. 同机形态（replica_id 为空）下真实仲裁判取回，且取回账低于重算账。

第 4 项按合成代价表的 tcp-loopback 行算账；跨机形态下 tcp-remote 行的固定开销
可能让仲裁判重算，这是账目结论，不是链路故障，所以只在同机形态断言动作。

用法：
    python3 scripts/accept_decision_shards.py
    python3 scripts/accept_decision_shards.py --bin-dir /home/howardhe/kvf/bin \
        --json-out /home/howardhe/kvf/gpu-run/accept-shards.json

退出码：全部通过 0，任一项不过 1，装置起不来 2。
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
# 连接器包按仓库目录直接引入：本机与租机的可编辑安装形态不一致，脚本自带路径。
_CONNECTOR_DIR = REPO / "connector"
if str(_CONNECTOR_DIR) not in sys.path:
    sys.path.insert(0, str(_CONNECTOR_DIR))
LAYOUT_ID = "0123456789abcdef"
SHARDS = ((0, 0, 0), (0, 0, 1))
NODE_IDS = ("node-1", "node-2")

EXIT_OK = 0
EXIT_FAIL = 1
EXIT_SETUP = 2


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _wait_port(port: int, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1.0):
                return
        except OSError:
            time.sleep(0.2)
    raise TimeoutError(f"127.0.0.1:{port} 在 {timeout_s}s 内未就绪")


def _build_bins(out_dir: Path) -> dict[str, Path]:
    """构建决策与存储两个二进制；go 不在 PATH 时回退到 /usr/local/go/bin。"""
    go = shutil.which("go") or "/usr/local/go/bin/go"
    bins: dict[str, Path] = {}
    for name, pkg in (
        ("kvferry-decision", "./decision/cmd/kvferry-decision"),
        ("kvferry-storage", "./storage/cmd/kvferry-storage"),
    ):
        out = out_dir / name
        subprocess.run([go, "build", "-o", str(out), pkg], cwd=REPO, check=True, timeout=300)
        bins[name] = out
    return bins


def _tables(out_dir: Path) -> str:
    """按仓库唯一来源生成合成代价表，返回版本号。"""
    out_dir.mkdir(parents=True, exist_ok=True)
    proc = subprocess.run(
        ["bash", str(REPO / "scripts" / "start_local.sh"), "tables", str(out_dir)],
        capture_output=True,
        text=True,
        timeout=180,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"生成代价表失败：{proc.stderr.strip() or proc.stdout.strip()}")
    version = proc.stdout.strip().splitlines()[-1].strip()
    if not version:
        raise RuntimeError("生成代价表未打印版本号")
    return version


def _decision_env(tables_root: Path, version: str, spec: dict, record_path: Path) -> dict:
    """决策进程的环境：代价表、FORM 四键与覆盖自检开关。"""
    env = dict(os.environ)
    env.update(
        {
            "KVFERRY_COST_TABLE_ROOT": str(tables_root),
            "KVFERRY_COST_TABLE_VERSION": version,
            "KVFERRY_DECISION_RECORD_PATH": str(record_path),
            "KVFERRY_DECISION_FORM_BLOCK_BYTES": str(spec["block_bytes"]),
            "KVFERRY_DECISION_FORM_BYTES_PER_TOKEN": str(spec["bytes_per_token"]),
            "KVFERRY_DECISION_FORM_CHUNKED": "true",
            "KVFERRY_DECISION_FORM_KV_PRECISION": str(spec["kv_precision"]),
            "KVFERRY_DECISION_FORM_ALIGNMENT_PAD": str(spec["alignment_pad"]),
            "KVFERRY_DECISION_REQUIRED_PATHS": "dram,nvme-direct,tcp-loopback,tcp-remote",
            "KVFERRY_DECISION_STRICT_COST_TABLE": "1",
        }
    )
    return env


def _write_storage_config(path: Path, node_id: str, data_dir: Path, listen: int,
                          transfer: int, decision_endpoint: str) -> None:
    """存储节点配置：成员只含本机，事件上报指向决策，心跳压到 1 秒。"""
    path.write_text(
        "\n".join(
            [
                f"node_id: {node_id}",
                "role: remote",
                f'members: ["127.0.0.1:{listen}"]',
                f"decision_endpoint: {decision_endpoint}",
                f"data_dir: {data_dir}",
                "capacity_bytes: 268435456",
                "engine_endpoint: 127.0.0.1:0",
                f"listen: 127.0.0.1:{listen}",
                f"transfer_listen: 127.0.0.1:{transfer}",
                "transfer_path: tcp",
                "heartbeat_interval_s: 1",
            ]
        )
        + "\n",
        encoding="utf-8",
    )


def _write_spec(path: Path, spec: dict) -> None:
    path.write_text(json.dumps(spec) + "\n", encoding="utf-8")


class Proc:
    """一个子进程与它的日志文件句柄。"""

    def __init__(self, name: str, argv: list[str], env: dict, log_path: Path) -> None:
        self.name = name
        self.log_path = log_path
        logf = log_path.open("wb")
        self.proc = subprocess.Popen(argv, stdout=logf, stderr=subprocess.STDOUT, env=env)
        logf.close()

    def stop(self) -> None:
        if self.proc.poll() is not None:
            return
        self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()

    def tail(self, lines: int = 12) -> str:
        try:
            text = self.log_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return ""
        return "\n".join(text.strip().splitlines()[-lines:])


def _put_block(channel, node_id: str, spec_proto, key_proto, data: bytes) -> None:
    from kvferry_connector import storage_pb2

    stub = channel.unary_unary(
        "/kvferry.storage.v1.BlockStore/PutBlock",
        request_serializer=storage_pb2.PutBlockRequest.SerializeToString,
        response_deserializer=storage_pb2.PutBlockResponse.FromString,
    )
    stub(
        storage_pb2.PutBlockRequest(
            node_id=node_id, spec=spec_proto, block_data=data, block_key=key_proto
        ),
        timeout=20.0,
    )


def _get_block(channel, spec_proto, key_proto) -> bytes:
    from kvferry_connector import storage_pb2

    stub = channel.unary_unary(
        "/kvferry.storage.v1.BlockStore/GetBlock",
        request_serializer=storage_pb2.GetBlockRequest.SerializeToString,
        response_deserializer=storage_pb2.GetBlockResponse.FromString,
    )
    resp = stub(
        storage_pb2.GetBlockRequest(spec=spec_proto, block_key=key_proto), timeout=20.0
    )
    return bytes(resp.block_data)


def _payload(shard: tuple[int, int, int], block_bytes: int) -> bytes:
    seed = bytes([shard[2] * 16 + 7]) * 256
    return seed * (block_bytes // 256)


def run(args: argparse.Namespace) -> int:
    import grpc

    from kvferry_connector import decision_pb2, storage_pb2
    from kvferry_connector.decision import (
        ACTION_RETRIEVE,
        FORCE_ACTION_RETRIEVE,
        GrpcDecisionClient,
    )
    from kvferry_connector.layout import BlockKeyScope

    workdir = Path(tempfile.mkdtemp(prefix="kvferry-accept-shards-"))
    spec = {
        "block_bytes": args.block_bytes,
        "kv_precision": "fp16",
        "bytes_per_token": args.bytes_per_token,
        "alignment_pad": 0,
    }
    spec_path = workdir / "spec.json"
    _write_spec(spec_path, spec)
    spec_proto = storage_pb2.KVSpec(**spec)

    bins: dict[str, Path] = {}
    procs: list[Proc] = []
    failure: str = ""

    try:
        if args.bin_dir:
            bins = {
                "kvferry-decision": Path(args.bin_dir) / "kvferry-decision",
                "kvferry-storage": Path(args.bin_dir) / "kvferry-storage",
            }
            for path in bins.values():
                if not path.is_file():
                    raise RuntimeError(f"缺二进制 {path}")
        else:
            bins = _build_bins(workdir)

        if args.tables_root:
            tables_root = Path(args.tables_root)
            version = args.tables_version or max(p.name for p in tables_root.iterdir())
        else:
            tables_root = workdir / "tables"
            version = _tables(tables_root)

        dec_port, dec_admin = _free_port(), _free_port()
        dec_env = _decision_env(tables_root, version, spec, workdir / "decision-record.jsonl")
        procs.append(
            Proc(
                "decision",
                [
                    str(bins["kvferry-decision"]),
                    "-listen",
                    f"127.0.0.1:{dec_port}",
                    "-admin-listen",
                    f"127.0.0.1:{dec_admin}",
                    "-nodes",
                    ",".join(NODE_IDS),
                ],
                dec_env,
                workdir / "decision.log",
            )
        )
        _wait_port(dec_port, 30)

        decision_endpoint = f"127.0.0.1:{dec_port}"
        node_ports: dict[str, int] = {}
        for node_id in NODE_IDS:
            listen, transfer = _free_port(), _free_port()
            node_ports[node_id] = listen
            config = workdir / f"{node_id}.yaml"
            _write_storage_config(
                config, node_id, workdir / f"data-{node_id}", listen, transfer,
                decision_endpoint,
            )
            procs.append(
                Proc(
                    f"storage-{node_id}",
                    [
                        str(bins["kvferry-storage"]),
                        "--config",
                        str(config),
                        "--spec-file",
                        str(spec_path),
                    ],
                    dict(os.environ),
                    workdir / f"storage-{node_id}.log",
                )
            )
            _wait_port(listen, 30)

        scope = BlockKeyScope(LAYOUT_ID, (0, 0, 0), shards=SHARDS)
        chans = {
            node_id: grpc.insecure_channel(f"127.0.0.1:{node_ports[node_id]}")
            for node_id in NODE_IDS
        }
        block_hash = "a" * 64
        payloads = {shard: _payload(shard, args.block_bytes) for shard in SHARDS}
        for index, node_id in enumerate(NODE_IDS):
            _put_block(
                chans[node_id],
                node_id,
                spec_proto,
                scope.key_of(SHARDS[index], block_hash).to_proto(),
                payloads[SHARDS[index]],
            )

        dec_chan = grpc.insecure_channel(f"127.0.0.1:{dec_port}")
        client = GrpcDecisionClient(
            dec_chan, timeout_ms=2000, replica_id=args.replica_id, scope=scope
        )

        # 等事件上报落进决策索引：心跳压到 1 秒，给到 20 秒仍查不到即判失败。
        deadline = time.monotonic() + args.wait_s
        forced = None
        while time.monotonic() < deadline:
            forced = client.query(
                prefix_hashes=[block_hash],
                queue_length=0,
                force_action=FORCE_ACTION_RETRIEVE,
            )
            if forced.action == ACTION_RETRIEVE and forced.blocks:
                break
            time.sleep(0.5)

        results: list[dict] = []

        def check(name: str, ok: bool, detail: str) -> None:
            nonlocal failure
            results.append({"name": name, "ok": ok, "detail": detail})
            if not ok and not failure:
                failure = f"{name}：{detail}"

        placement_ok = bool(
            forced
            and forced.blocks
            and len(forced.blocks[0].shard_nodes) == len(SHARDS)
        )
        detail = "决策响应未携带两条分片落点"
        if placement_ok:
            got = dict(forced.blocks[0].shard_nodes)
            expect = {SHARDS[0]: NODE_IDS[0], SHARDS[1]: NODE_IDS[1]}
            placement_ok = got == expect
            detail = f"落点 {got}"
        check("分片落点上报", placement_ok, detail)

        readback_ok = placement_ok
        readback_detail = "跳过：落点未成"
        if placement_ok:
            got = dict(forced.blocks[0].shard_nodes)
            for shard, node_id in got.items():
                data = _get_block(
                    chans[node_id], spec_proto, scope.key_of(shard, block_hash).to_proto()
                )
                if data != payloads[shard]:
                    readback_ok = False
                    readback_detail = f"分片 {shard} 从 {node_id} 取回字节与写入不一致"
                    break
            if readback_ok:
                readback_detail = "两条分片按落点取回，字节一致"
        check("逐片取回", readback_ok, readback_detail)

        normal = client.query(prefix_hashes=[block_hash], queue_length=0)
        accounting_ok = normal.action == ACTION_RETRIEVE
        check(
            "同机仲裁判取回",
            accounting_ok,
            f"action={normal.action} reason={normal.reason or 'none'} "
            f"deadline_ms={normal.blocks[0].deadline_ms if normal.blocks else 0}",
        )

        verdict = {
            "ok": failure == "",
            "tables_version": version,
            "block_bytes": args.block_bytes,
            "bytes_per_token": args.bytes_per_token,
            "action": normal.action,
            "reason": normal.reason,
            "shard_nodes": detail if placement_ok else "",
            "results": results,
            "workdir": str(workdir),
        }
        if args.json_out:
            Path(args.json_out).write_text(
                json.dumps(verdict, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
            )
        for item in results:
            print(f"[{'通过' if item['ok'] else '不过'}] {item['name']}：{item['detail']}")
        if failure:
            print(f"验收未通过：{failure}", file=sys.stderr)
            for proc in procs:
                tail = proc.tail()
                if tail:
                    print(f"--- {proc.name} 日志尾 ---\n{tail}", file=sys.stderr)
            return EXIT_FAIL
        print("验收通过")
        if args.keep:
            print(f"装置目录保留：{workdir}")
        return EXIT_OK
    finally:
        for proc in procs:
            proc.stop()
        if not args.keep:
            shutil.rmtree(workdir, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="分片跨节点取回验收")
    parser.add_argument("--bin-dir", default="", help="已构建的二进制目录，空则现场 go build")
    parser.add_argument("--tables-root", default="", help="代价表根目录，空则现场生成")
    parser.add_argument("--tables-version", default="", help="代价表版本，空则取最新目录")
    parser.add_argument("--block-bytes", type=int, default=8192, help="单分片块字节")
    parser.add_argument("--bytes-per-token", type=int, default=512, help="每 token 字节")
    parser.add_argument("--replica-id", default="", help="查询携带的副本标识，空为同机形态")
    parser.add_argument("--wait-s", type=float, default=20.0, help="等事件上报的最长秒数")
    parser.add_argument("--json-out", default="", help="结论 JSON 落盘路径")
    parser.add_argument("--keep", action="store_true", help="保留装置目录与日志")
    args = parser.parse_args(argv)
    try:
        return run(args)
    except Exception as exc:  # 装置起不来按独立退出码，便于脚本区分
        print(f"验收装置起不来：{exc}", file=sys.stderr)
        return EXIT_SETUP


if __name__ == "__main__":
    sys.exit(main())
