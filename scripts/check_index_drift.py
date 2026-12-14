"""决策索引与存储块登记的漂移检查（D280）。

从存储节点管理端点 /admin/blocks 按 after 游标翻页取全部块哈希，从决策服务
/admin/index 取同一节点的索引哈希，比对两个集合。仅用标准库。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

DEFAULT_LIMIT = 1000


def _http_get_json(url: str, timeout: float) -> dict:
    with urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _bearer_fetch(token: str):
    """返回带 Bearer 头的 2 参数取数函数（D286）。"""

    def fetch(url, timeout):
        request = Request(url, headers={"Authorization": f"Bearer {token}"})
        with urlopen(request, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))

    return fetch


def _base_url(addr: str) -> str:
    if addr.startswith("http://") or addr.startswith("https://"):
        return addr.rstrip("/")
    return "http://" + addr.rstrip("/")


def diff_sets(storage_hashes, index_hashes) -> dict:
    """比对两个哈希集合，返回四项差异与两侧计数（D280）。"""
    storage = set(storage_hashes)
    idx = set(index_hashes)
    missing = sorted(storage - idx)
    extra = sorted(idx - storage)
    return {
        "missing_in_index": missing,
        "extra_in_index": extra,
        "drift": sorted(set(missing) | set(extra)),
        "storage_count": len(storage),
        "index_count": len(idx),
    }


def fetch_storage_hashes(
    addr, timeout=5.0, fetch=_http_get_json, limit=DEFAULT_LIMIT, token=""
):
    """按 after 游标翻页拉全部块哈希，count 小于 limit 即到末页（D280）；token
    非空时带 Bearer 头（D316）。"""
    if token:
        fetch = _bearer_fetch(token)
    base = _base_url(addr)
    hashes = []
    after = ""
    while True:
        query = urlencode({"after": after, "limit": str(limit)})
        payload = fetch(f"{base}/admin/blocks?{query}", timeout)
        blocks = payload.get("blocks") or []
        for block in blocks:
            block_hash = block.get("block_hash")
            if block_hash:
                hashes.append(block_hash)
        if len(blocks) < limit:
            break
        last = blocks[-1].get("block_hash") or ""
        if not last or last == after:
            break
        after = last
    return hashes


def fetch_index_hashes(decision, node, timeout=5.0, fetch=_http_get_json, token=""):
    """拉决策侧节点索引哈希（D280）；token 非空时带 Bearer 头（D286）。"""
    if token:
        fetch = _bearer_fetch(token)
    query = urlencode({"node": node})
    payload = fetch(f"{_base_url(decision)}/admin/index?{query}", timeout)
    return payload.get("hashes") or []


def parse_node_map(raw) -> dict:
    """解析 addr=node 形式的节点名映射，逗号分隔。"""
    mapping = {}
    for part in (raw or "").split(","):
        part = part.strip()
        if not part:
            continue
        if "=" not in part:
            raise ValueError(f"node map entry must be addr=node, got {part!r}")
        addr, name = part.split("=", 1)
        mapping[addr.strip()] = name.strip()
    return mapping


def resolve_node(addr, node_map, node=""):
    """确定存储地址对应的决策节点名：显式映射优先，其次单节点模式，缺省取地址。"""
    if addr in (node_map or {}):
        return node_map[addr]
    return node or addr


def load_storage_addrs(storage, storage_list):
    """合并 --storage 与 --storage-list，后者可为文件路径或逗号分隔串。"""
    addrs = []
    for addr in storage or []:
        addr = addr.strip()
        if addr:
            addrs.append(addr)
    if storage_list:
        path = Path(storage_list)
        if path.is_file():
            lines = path.read_text(encoding="utf-8").splitlines()
        else:
            lines = storage_list.split(",")
        for line in lines:
            item = line.strip()
            if item and not item.startswith("#"):
                addrs.append(item)
    deduped = []
    for addr in addrs:
        if addr not in deduped:
            deduped.append(addr)
    return deduped


def check_drift(
    storage_addrs,
    decision,
    timeout=5.0,
    node="",
    node_map=None,
    fetch=_http_get_json,
    decision_token="",
    storage_token="",
):
    """逐存储节点拉两侧哈希并汇总比对（D280）；两侧 token 非空时分别带 Bearer
    头（D286、D316）。"""
    storage_hashes = []
    index_hashes = []
    for addr in storage_addrs:
        name = resolve_node(addr, node_map, node)
        storage_hashes.extend(
            fetch_storage_hashes(addr, timeout, fetch, token=storage_token)
        )
        index_hashes.extend(fetch_index_hashes(decision, name, timeout, fetch, decision_token))
    return diff_sets(storage_hashes, index_hashes)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="决策索引与存储块登记漂移检查")
    parser.add_argument("--storage", action="append", default=[], help="存储节点管理地址，可重复")
    parser.add_argument("--storage-list", default="", help="存储地址文件或逗号分隔串")
    parser.add_argument("--decision", required=True, help="决策服务管理地址")
    parser.add_argument("--timeout", type=float, default=5.0, help="单次请求超时秒数")
    parser.add_argument("--node", default="", help="单节点模式下的决策节点名")
    parser.add_argument("--node-map", default="", help="存储地址到决策节点名的映射，addr=node 逗号分隔")
    parser.add_argument(
        "--decision-token",
        default=os.environ.get("KVFERRY_DECISION_ADMIN_TOKEN", ""),
        help="决策管理端点 Bearer token，缺省读 KVFERRY_DECISION_ADMIN_TOKEN（D286）",
    )
    parser.add_argument(
        "--storage-token",
        default=os.environ.get("KVFERRY_STORAGE_ADMIN_TOKEN", ""),
        help="存储管理端点 Bearer token，缺省读 KVFERRY_STORAGE_ADMIN_TOKEN（D316）",
    )
    args = parser.parse_args(argv)

    addrs = load_storage_addrs(args.storage, args.storage_list)
    if not addrs:
        parser.error("at least one --storage or --storage-list is required")
    if args.node and len(addrs) != 1:
        parser.error("--node applies to single storage address only")
    try:
        result = check_drift(
            addrs,
            args.decision,
            args.timeout,
            args.node,
            parse_node_map(args.node_map),
            decision_token=args.decision_token,
            storage_token=args.storage_token,
        )
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print(f"drift check failed: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 1 if result["drift"] else 0


if __name__ == "__main__":
    sys.exit(main())
