#!/usr/bin/env python3
"""部署预检：起服务前核验跨组件配置一致性与代价表覆盖。

最近两轮租机各因一处装置缺陷白跑一轮：合成代价表缺 tcp-loopback 行，命中
期限算成零，决策恒判重算；connector 的 replica_id 与存储 node_id 不同名，
同机块被当成跨机块按 tcp-remote 行算账，同样恒判重算。两处缺陷都不在链路里，
只在装置配置里，链路日志只能看到「判重算」这一个结果，所以放在起服务前核验。

检查项：

1. 表覆盖：版本目录下的 t1_fetch.json 可读，必需路径行齐全。
2. 口径一致：dec.env 的 FORM 四键与 spec 文件逐项等值。
3. 装置同名：connector 的 replica_id、source_node 都与存储 node_id 同名。
4. 端点对齐：connector 的 storage_addr 与存储 listen 一致；dec.env 给了
   KVFERRY_DECISION_LISTEN 时再核 decision_addr。
5. 账目预演：给 --costcheck 时按声明的分片形态跑一次预演，要求判取回。

退出码：全部通过 0，任一检查不过 1，输入文件缺失或解析失败 2。

用法：
    python3 scripts/deploy_precheck.py --env gpu-run/dec.env \\
        --spec spec-mla576.json --connector engine-connector.json \\
        --storage single.yaml --costcheck bin/kvferry-costcheck --shards 1
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

EXIT_OK = 0
EXIT_FAIL = 1
EXIT_LOAD_ERROR = 2

# 表覆盖缺省要求的三条路径：任何部署都必须有的落盘与两条本机/跨机通路。
# 其余路径按硬件能力取舍，需要时用 --required-paths 或环境变量追加。
DEFAULT_REQUIRED_PATHS = ("dram", "nvme-direct", "tcp-loopback")

# FORM 四键与 spec 字段的对应关系：前者是决策侧口径声明，后者是同源 spec。
FORM_FIELDS = (
    ("KVFERRY_DECISION_FORM_BLOCK_BYTES", "block_bytes", int),
    ("KVFERRY_DECISION_FORM_BYTES_PER_TOKEN", "bytes_per_token", int),
    ("KVFERRY_DECISION_FORM_ALIGNMENT_PAD", "alignment_pad", int),
    ("KVFERRY_DECISION_FORM_KV_PRECISION", "kv_precision", str),
)


class LoadError(Exception):
    """输入文件缺失或格式非法：配置没读全，任何判断都没有意义。"""


def parse_env(path: Path) -> dict[str, str]:
    """读 KEY=VALUE 形态的环境文件：忽略空行与注释，不处理 export 前缀。"""
    values: dict[str, str] = {}
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise LoadError(f"读不到环境文件 {path}: {exc}") from exc
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def parse_flat_yaml(path: Path) -> dict[str, str]:
    """读扁平形态的 yaml：只取顶层 `键: 值`，列表与嵌套按原始字符串保留。

    存储配置在本装置里只用顶层标量字段（node_id、listen 等），不引入 yaml
    依赖，避免预检脚本自身多一个安装前提。
    """
    values: dict[str, str] = {}
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise LoadError(f"读不到存储配置 {path}: {exc}") from exc
    for line in text.splitlines():
        if not line or line[0].isspace() or line.lstrip().startswith("#"):
            continue
        key, sep, value = line.partition(":")
        if not sep:
            continue
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def load_json(path: Path, what: str) -> dict:
    """读 JSON 文件，缺失或格式非法一律按加载失败上抛。"""
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise LoadError(f"读不到{what} {path}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise LoadError(f"{what} {path} 不是合法 JSON: {exc}") from exc


def record(name: str, ok: bool, detail: str) -> dict:
    """一条检查结果；skip 记 ok=True 并在明细里标跳过，退出码不受影响。"""
    return {"name": name, "ok": ok, "detail": detail}


def check_table_coverage(
    env: dict[str, str], required: tuple[str, ...]
) -> list[dict]:
    """表覆盖：版本目录可读，t1_fetch.json 含全部必需路径行。"""
    root = env.get("KVFERRY_COST_TABLE_ROOT", "")
    version = env.get("KVFERRY_COST_TABLE_VERSION", "")
    if not root or not version:
        return [
            record(
                "表覆盖",
                False,
                "dec.env 缺 KVFERRY_COST_TABLE_ROOT 或 KVFERRY_COST_TABLE_VERSION",
            )
        ]
    table_path = Path(root) / version / "t1_fetch.json"
    try:
        table = load_json(table_path, "代价表")
    except LoadError as exc:
        return [record("表覆盖", False, str(exc))]
    paths = table.get("t1") if isinstance(table, dict) else None
    if not isinstance(paths, dict):
        return [record("表覆盖", False, f"{table_path} 缺 t1 段，取不到路径行")]
    missing = [name for name in required if name not in paths]
    if missing:
        return [
            record(
                "表覆盖",
                False,
                f"t1_fetch.json 缺行 {','.join(missing)}（缺行时该路径期限算成零，"
                "命中恒判重算）",
            )
        ]
    return [record("表覆盖", True, f"{len(paths)} 行，必需 {len(required)} 行齐")]


def check_form_consistency(env: dict[str, str], spec: dict) -> list[dict]:
    """口径一致：FORM 四键与 spec 逐项等值。"""
    out: list[dict] = []
    for env_key, spec_key, cast in FORM_FIELDS:
        raw = env.get(env_key)
        if raw is None:
            out.append(record("口径一致", False, f"dec.env 缺 {env_key}"))
            continue
        if spec_key not in spec:
            out.append(record("口径一致", False, f"spec 缺 {spec_key}"))
            continue
        try:
            form_value = cast(raw)
        except ValueError:
            out.append(
                record("口径一致", False, f"{env_key}={raw} 不是合法 {cast.__name__}")
            )
            continue
        spec_value = spec[spec_key]
        if form_value != spec_value:
            out.append(
                record(
                    "口径一致",
                    False,
                    f"{env_key}={form_value} 与 spec {spec_key}={spec_value} 不等值",
                )
            )
    if not out:
        out.append(record("口径一致", True, "FORM 四键与 spec 等值"))
    return out


def check_same_node(
    connector_extra: dict, storage: dict
) -> list[dict]:
    """装置同名：connector 的 replica_id、source_node 与存储 node_id 同名。

    不同名时决策把同机块判成跨机块，按 tcp-remote 行算账，取回代价被高估，
    命中恒判重算。
    """
    node_id = storage.get("node_id", "")
    if not node_id:
        return [record("装置同名", False, "存储配置缺 node_id")]
    out: list[dict] = []
    for key in ("replica_id", "source_node"):
        if key not in connector_extra:
            out.append(record("装置同名", False, f"connector 缺 {key}"))
            continue
        value = str(connector_extra[key])
        if value != node_id:
            out.append(
                record(
                    "装置同名",
                    False,
                    f"connector {key}={value} 与存储 node_id={node_id} 不同名"
                    "（同机块会按跨机行算账，命中恒判重算）",
                )
            )
    if not out:
        out.append(record("装置同名", True, f"replica_id、source_node 均为 {node_id}"))
    return out


def check_endpoints(
    env: dict[str, str], connector_extra: dict, storage: dict
) -> list[dict]:
    """端点对齐：connector 指向的地址与两侧监听一致。"""
    out: list[dict] = []
    storage_listen = storage.get("listen", "")
    storage_addr = str(connector_extra.get("storage_addr", ""))
    if not storage_listen:
        out.append(record("端点对齐", False, "存储配置缺 listen"))
    elif storage_addr != storage_listen:
        out.append(
            record(
                "端点对齐",
                False,
                f"connector storage_addr={storage_addr} 与存储 listen={storage_listen} 不一致",
            )
        )
    decision_listen = env.get("KVFERRY_DECISION_LISTEN", "")
    decision_addr = str(connector_extra.get("decision_addr", ""))
    if not decision_listen:
        out.append(record("端点对齐", True, "跳过 decision_addr：dec.env 未给 KVFERRY_DECISION_LISTEN"))
    elif decision_addr != decision_listen:
        out.append(
            record(
                "端点对齐",
                False,
                f"connector decision_addr={decision_addr} 与决策监听={decision_listen} 不一致",
            )
        )
    if not out:
        out.append(record("端点对齐", True, f"storage_addr 与 listen 均为 {storage_listen}"))
    return out


def check_accounting(
    costcheck: str,
    env: dict[str, str],
    spec: dict,
    shards: int,
    blocks: int,
    prefill: int,
    queue_delay_ms: int,
    path: str,
) -> dict:
    """账目预演：按声明的形态跑一次预演，要求判取回（退出码 0）。"""
    if not costcheck:
        return record("账目预演", True, "跳过：未给 --costcheck")
    root = env.get("KVFERRY_COST_TABLE_ROOT", "")
    version = env.get("KVFERRY_COST_TABLE_VERSION", "")
    cmd = [
        costcheck,
        "-root",
        root,
        "-version",
        version,
        "-blocks",
        str(blocks),
        "-shards",
        str(shards),
        "-block-bytes",
        str(spec.get("block_bytes", 0)),
        "-bytes-per-token",
        str(spec.get("bytes_per_token", 0)),
        "-prefill",
        str(prefill),
        "-queue-delay-ms",
        str(queue_delay_ms),
        "-path",
        path,
    ]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    except OSError as exc:
        return record("账目预演", False, f"预演命令起不来：{exc}")
    except subprocess.TimeoutExpired:
        return record("账目预演", False, "预演命令超时")
    tail = (proc.stdout or proc.stderr).strip().splitlines()
    summary = tail[-1] if tail else ""
    if proc.returncode == 0:
        return record("账目预演", True, f"判取回：{summary}")
    if proc.returncode == 2:
        return record("账目预演", False, f"表加载或覆盖校验失败：{summary}")
    return record("账目预演", False, f"判重算或不可取回：{summary}")


def run_checks(args: argparse.Namespace) -> list[dict]:
    """按输入文件跑全部检查项，返回结果清单。"""
    env = parse_env(Path(args.env))
    spec = load_json(Path(args.spec), "spec 文件")
    connector = load_json(Path(args.connector), "connector 配置")
    storage = parse_flat_yaml(Path(args.storage))

    extra = connector.get("kv_connector_extra_config")
    if not isinstance(extra, dict):
        raise LoadError(f"connector 配置缺 kv_connector_extra_config: {args.connector}")

    required = tuple(
        name.strip()
        for name in (
            args.required_paths
            or env.get("KVFERRY_DECISION_REQUIRED_PATHS", "")
            or ",".join(DEFAULT_REQUIRED_PATHS)
        ).split(",")
        if name.strip()
    )

    results: list[dict] = []
    results.extend(check_table_coverage(env, required))
    results.extend(check_form_consistency(env, spec))
    results.extend(check_same_node(extra, storage))
    results.extend(check_endpoints(env, extra, storage))
    results.append(
        check_accounting(
            args.costcheck,
            env,
            spec,
            args.shards,
            args.blocks,
            args.prefill,
            args.queue_delay_ms,
            args.path,
        )
    )
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="部署预检：跨组件配置一致性与代价表覆盖")
    parser.add_argument("--env", required=True, help="dec.env 环境文件")
    parser.add_argument("--spec", required=True, help="spec 文件（block_bytes 等同源口径）")
    parser.add_argument("--connector", required=True, help="engine-connector 配置 JSON")
    parser.add_argument("--storage", required=True, help="存储配置 yaml")
    parser.add_argument("--costcheck", default="", help="kvferry-costcheck 二进制路径，空则跳过预演")
    parser.add_argument("--shards", type=int, default=1, help="预演用的分片数：复制布局 1，分片布局取 TP 宽度")
    parser.add_argument("--blocks", type=int, default=32, help="预演块数")
    parser.add_argument("--prefill", type=int, default=512, help="预演提示长度")
    parser.add_argument("--queue-delay-ms", type=int, default=0, help="预演排队时延")
    parser.add_argument("--path", default="tcp-loopback", help="预演按哪条路径行算账")
    parser.add_argument("--required-paths", default="", help="必需路径行，逗号分隔")
    args = parser.parse_args(argv)

    try:
        results = run_checks(args)
    except LoadError as exc:
        print(f"预检加载失败：{exc}", file=sys.stderr)
        return EXIT_LOAD_ERROR

    failed = 0
    for item in results:
        mark = "通过" if item["ok"] else "不过"
        print(f"[{mark}] {item['name']}：{item['detail']}")
        if not item["ok"]:
            failed += 1
    if failed:
        print(f"预检未通过：{failed} 项", file=sys.stderr)
        return EXIT_FAIL
    print("预检通过")
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
