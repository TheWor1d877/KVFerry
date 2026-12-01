"""实验改表工具：修改既有版本目录内的表字段并重算 manifest 校验记录（D133、R89）。"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import tables


def parse_value(raw: str) -> object:
    # 值按 JSON 解析，解析失败按原字符串保留（D133）
    try:
        return json.loads(raw)
    except ValueError:
        return raw


def split_spec(spec: str) -> tuple[str, list[str], str]:
    spec_part, sep, raw_value = spec.partition("=")
    if not sep or not spec_part or not raw_value:
        raise ValueError(f"--set 格式须为 表文件名:点分字段路径=值: {spec!r}")
    file_part, colon, field_part = spec_part.partition(":")
    if not colon or not file_part or not field_part:
        raise ValueError(f"--set 格式须为 表文件名:点分字段路径=值: {spec!r}")
    return file_part, field_part.split("."), raw_value


def apply_edits(
    version_dir: Path, specs: list[str]
) -> tuple[dict[str, dict], list[tuple[str, str, object, object]]]:
    # 原子性：全部改动先在内存完成，任一 spec 失败即抛错，目录不落盘（D133）
    payloads = {
        name: tables._read_json(version_dir / name) for name in tables.TABLE_FILES
    }
    changes: list[tuple[str, str, object, object]] = []
    for spec in specs:
        file_part, keys, raw_value = split_spec(spec)
        if file_part not in payloads:
            raise ValueError(
                f"未知表文件名 {file_part!r}，可选 {', '.join(tables.TABLE_FILES)}"
            )
        node = payloads[file_part]
        for key in keys[:-1]:
            if not isinstance(node.get(key), dict):
                raise ValueError(f"字段路径中途缺失或非对象: {spec!r}")
            node = node[key]
        leaf = keys[-1]
        if leaf not in node:
            raise ValueError(f"字段不存在: {spec!r}")
        old = node[leaf]
        new = parse_value(raw_value)
        node[leaf] = new
        changes.append((file_part, ".".join(keys), old, new))
    return payloads, changes


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="修改既有版本目录内的表字段并重算 manifest（实验改表用，D133）"
    )
    parser.add_argument("--dir", required=True, type=Path, help="表版本目录")
    parser.add_argument(
        "--set",
        dest="edits",
        action="append",
        default=[],
        metavar="表文件名:点分字段路径=值",
        help="改动项，可重复；值按 JSON 解析，解析失败按字符串",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="只打印将改动各处的旧值与新值，不写任何文件",
    )
    args = parser.parse_args(argv)
    version_dir = args.dir.expanduser().resolve()
    try:
        # 改前先校验基线目录合法，在合法基线上改（D133）
        tables.verify_dir(version_dir, version_dir.name)
        if not args.edits:
            raise ValueError("未提供 --set 改动项")
        payloads, changes = apply_edits(version_dir, args.edits)
    except (ValueError, RuntimeError, OSError) as exc:
        print(f"改表失败: {exc}", file=sys.stderr)
        return 1
    for file_part, field_path, old, new in changes:
        print(
            f"{file_part} {field_path}: "
            f"{json.dumps(old, ensure_ascii=False)} -> {json.dumps(new, ensure_ascii=False)}"
        )
    if args.dry_run:
        print("dry-run：未落盘")
        return 0
    try:
        for name, payload in payloads.items():
            tables._write_file(version_dir / name, tables._json_text(payload))
        manifest = tables.rewrite_manifest(version_dir)
        # 改后自检：产物须能通过既有目录校验（D133）
        tables.verify_dir(version_dir, version_dir.name)
    except (RuntimeError, OSError) as exc:
        print(f"改表失败: {exc}", file=sys.stderr)
        return 1
    for name, entry in manifest["files"].items():
        print(f"manifest {name}: version={entry['version']} sha256={entry['sha256']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
