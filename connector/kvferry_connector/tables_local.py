"""包内自含表装载兜底（D302）。

calibrate/tables.py 随仓库发布，引擎容器里 connector 是 pip 安装（site-packages
下无 calibrate 目录），完整装载实现不可定位；本模块按同一版本解析与校验口径
（D29、D30）最小装载准入能力（T1）与反向基线（T3）两处读数，只读用到的表
文件。日志键值与 baseline 的完整装载同口径：表不可用记 table_missing，行缺失
记 row_missing 与 cell_missing，缺行不抛异常退空（D92 缺行口径）。
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from pathlib import Path

logger = logging.getLogger(__name__)

# 与 calibrate/tables.py 同名约定（D29、D30）：本模块只读 t1 与 t3 两张表。
T1_FILE = "t1_fetch.json"
T3_FILE = "t3_interference.json"
MANIFEST_FILE = "manifest.json"

# 版本目录名与 unknown 口径（D29、D30）：unknown 取表根下字典序最新版本目录，
# 声明了版本直接用同名目录。
_DIR_NAME_RE = re.compile(r"^\d{8}T\d{6}Z$")
_UNKNOWN = "unknown"

# 反向子表在飞块数 0 的行即基线行（D94），与 baseline.BASELINE_ROW_BLOCKS 同值。
_BASELINE_ROW_BLOCKS = 0


def load_t1_fit(
    table_root: str | Path, declared_version: str, path: str
) -> tuple[float, float, float, float, bool]:
    """读 T1 该路径行的 p25 带宽、p25 固定开销与最小档直测（D302）。

    返回 (bandwidth_gib_s_p25, fixed_cost_s_p25, min_block_s_p25,
    min_block_mib, ok)；表不可用或行缺失时读数为零且 ok=False，失败已按口径
    记日志。
    """
    root = Path(table_root)
    try:
        version_dir = _resolve_version_dir(root, declared_version)
        payload = _verified_payload(version_dir, declared_version, T1_FILE)
        body = payload.get("t1", {}).get(path)
    except Exception as exc:
        logger.warning(
            "kvferry admission capacity target=t1 root=%s version=%s path=%s "
            "result=table_missing error=%s",
            str(root),
            declared_version,
            path,
            exc,
        )
        return 0.0, 0.0, 0.0, 0.0, False
    if not isinstance(body, dict):
        logger.warning(
            "kvferry admission capacity target=t1 root=%s version=%s path=%s "
            "result=row_missing",
            str(root),
            declared_version,
            path,
        )
        return 0.0, 0.0, 0.0, 0.0, False
    try:
        return (
            float(body["bandwidth_gib_s_p25"]),
            float(body["fixed_cost_s_p25"]),
            float(body["min_block_s_p25"]),
            float(body["min_block_mib"]),
            True,
        )
    except (KeyError, TypeError, ValueError) as exc:
        logger.warning(
            "kvferry admission capacity target=t1 root=%s version=%s path=%s "
            "result=table_missing error=%s",
            str(root),
            declared_version,
            path,
            exc,
        )
        return 0.0, 0.0, 0.0, 0.0, False


def load_t3_baseline(
    table_root: str | Path, declared_version: str, decode_batch: int
) -> float | None:
    """读 T3 反向子表 0 行该 decode 批档的静态基线，单位秒（D94、D302）。

    表不可用、0 行缺该批格或读数非正时返回 None，失败已按口径记日志（D92
    缺行口径）。
    """
    root = Path(table_root)
    try:
        version_dir = _resolve_version_dir(root, declared_version)
        payload = _verified_payload(version_dir, declared_version, T3_FILE)
        row = payload.get("t3_reverse", {}).get(str(_BASELINE_ROW_BLOCKS))
    except Exception as exc:
        logger.warning(
            "kvferry baseline load target=t3_reverse root=%s version=%s "
            "result=table_missing error=%s",
            str(root),
            declared_version,
            exc,
        )
        return None
    if not isinstance(row, dict):
        logger.warning(
            "kvferry baseline load target=t3_reverse root=%s version=%s row=%d "
            "result=row_missing",
            str(root),
            declared_version,
            _BASELINE_ROW_BLOCKS,
        )
        return None
    value = row.get(str(decode_batch))
    if value is None or float(value) <= 0:
        logger.warning(
            "kvferry baseline load target=t3_reverse root=%s version=%s "
            "decode_batch=%d result=cell_missing",
            str(root),
            declared_version,
            decode_batch,
        )
        return None
    return float(value)


def _resolve_version_dir(table_root: Path, declared_version: str) -> Path:
    """版本目录解析（D29、D30）：unknown 取字典序最新，声明版本用同名目录。"""
    if declared_version != _UNKNOWN:
        version_dir = table_root / declared_version
        if not version_dir.is_dir():
            raise RuntimeError(f"声明的版本目录不存在: {version_dir}（D30、D36）")
        return version_dir
    try:
        candidates = sorted(
            (
                p
                for p in table_root.iterdir()
                if p.is_dir() and _DIR_NAME_RE.fullmatch(p.name)
            ),
            key=lambda p: p.name,
        )
    except OSError as exc:
        raise RuntimeError(f"表库根目录不可读: {table_root}（D36）") from exc
    if not candidates:
        raise RuntimeError(f"表库根目录下没有版本目录: {table_root}")
    return candidates[-1]


def _verified_payload(version_dir: Path, declared_version: str, name: str) -> dict:
    """读单张表并按 manifest 校验（D29、D30）：manifest.version 与目录名一致、
    文件 sha256 与 manifest 记录一致、表内 version 与 manifest 记录一致；声明
    版本时表内 version 还须与声明一致（D30）。"""
    manifest = _read_json(version_dir / MANIFEST_FILE)
    if manifest.get("version") != version_dir.name:
        raise RuntimeError(
            f"manifest 目录版本号 {manifest.get('version')!r} 与目录名 "
            f"{version_dir.name!r} 不一致（D29）"
        )
    files = manifest.get("files")
    if not isinstance(files, dict) or not isinstance(files.get(name), dict):
        raise RuntimeError(f"manifest 缺少 {name} 记录（D29）")
    entry = files[name]
    payload = _read_json(version_dir / name)
    if _sha256_file(version_dir / name) != entry.get("sha256"):
        raise RuntimeError(f"{name} SHA-256 与 manifest 记录不一致（D29）")
    if payload.get("version") != entry.get("version"):
        raise RuntimeError(f"{name} version 与 manifest 记录不一致（D29）")
    if declared_version != _UNKNOWN and payload.get("version") != declared_version:
        raise RuntimeError(
            f"{name} 内 version {payload.get('version')!r} 与声明版本 "
            f"{declared_version!r} 不一致，拒绝加载（D30）"
        )
    return payload


def _read_json(path: Path) -> dict:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise RuntimeError(f"文件不可读: {path}") from exc
    try:
        payload = json.loads(text)
    except ValueError as exc:
        raise RuntimeError(f"文件不是合法 JSON: {path}") from exc
    if not isinstance(payload, dict):
        raise RuntimeError(f"文件顶层不是 JSON 对象: {path}")
    return payload


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()