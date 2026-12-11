"""表内存结构、版本目录落盘与加载校验（D26、D27、D28、D29）。"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import time
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path

import config

T1_FILE = "t1_fetch.json"
T2_FILE = "t2_recompute.json"
T3_FILE = "t3_interference.json"
T4_FILE = "t4_decision.json"
TUNED_FILE = "tuned.json"
MANIFEST_FILE = "manifest.json"
TABLE_FILES = (T1_FILE, T2_FILE, T3_FILE, T4_FILE, TUNED_FILE)

# 版本目录约定（D29、D30，TODO B 类条目二）：表库根（KVFERRY_COST_TABLE_ROOT）
# 下每个版本一个目录，目录名为 UTC 时刻 YYYYMMDDTHHMMSSZ；目录内固定五张表
# t1_fetch/t2_recompute/t3_interference/t4_decision/tuned.json 加 manifest.json，
# manifest.version 与目录名逐字一致，各表文件内 version 也与目录名一致（D30）。
# 产出只增不改：write_version 只落新目录，旧版本目录永不回写。
# 消费方（bench、决策服务、取回组件）按版本读取：显式声明了版本号
# （KVFERRY_COST_TABLE_VERSION）就打开同名目录，缺文件即报错退回（D30、D36）；
# 声明为 unknown 就按目录名字典序取最新。bench 的 run_meta.json 依同口径回填
# cost_table_version：表库根下能发现版本目录就记最新目录名，发现不了记 unknown，
# 不掩盖缺失——unknown 正是决策侧「表缺失退回」的语义基础（D30、D36）。
_DIR_NAME_RE = re.compile(r"^\d{8}T\d{6}Z$")
_UNKNOWN = "unknown"
_COLLISION_RETRIES = 3
_GIB_BYTES = 1024**3
_MIB_BYTES = 1024**2
# D236：带行口径字段的两行，旧版本目录缺 caliber 键时按 hardware 兼容加载
_CALIBER_ROWS = ("rdma-hbm", "rdma-pinned")
# 最小档直测与带宽拟合的自洽容差：按拟合 p25 带宽折算的最小档时间，最多只能比
# 实测快一倍，即实测隐含带宽不超过拟合带宽的两倍。实测明显快于拟合说明两处测的
# 不是同一条链路（典型是探针没走真实接收侧的校验与拷贝），这样的表会把块耗时估
# 成微秒级、把取回账估小两个数量级，写表与装载两端都拒绝（D27）。
_MIN_BLOCK_IMPLIED_BW_RATIO = 2.0


@dataclass(frozen=True)
class PathFit:
    bandwidth_gib_s_median: float
    bandwidth_gib_s_p25: float
    fixed_cost_s_median: float
    fixed_cost_s_p25: float
    min_block_mib: float  # 最小档字节折算的 MiB，可为小数（工作点锚点不保证整 MiB）
    min_block_s_median: float  # 最小档实测耗时，秒
    min_block_s_p25: float
    caliber: str | None = None  # D236：行口径 hardware 或 soft-roce，非 RDMA 行为空


@dataclass(frozen=True)
class RecomputeCell:
    per_token_s_median: float
    per_token_s_p25: float


@dataclass(frozen=True)
class MrRegistration:
    # D181：MR 注册耗时单独记录，供核对注册一次性，不进 PathFit 拟合与固定开销
    elapsed_s_median: float
    bytes: int


@dataclass
class CostTables:
    version: str
    provenance: config.Provenance
    calibrated_at: str  # ISO 8601 UTC 时刻
    t1: dict[str, PathFit]  # 键为路径名，值为拟合参数与最小档直测值
    t2: dict[str, dict[int, RecomputeCell]]  # 外层键为口径，内层键为长度档（token 数）
    t3_forward: dict[
        int, dict[int, float]
    ]  # 外层键为 decode 批，内层键为 prefill 段量（token 数，0 为纯计算列），值为折扣
    t3_reverse: dict[
        int, dict[int, float]
    ]  # 外层键为在飞块数（0 为基线行，存无干扰 decode 步时间秒，D94），内层键为 decode 批，值为增幅
    t4: dict[str, float]  # lookup_s 与 rpc_s 两键
    tuned: dict[str, float]  # hysteresis、gate_pct、concurrency_cap 三键
    t1_write: dict[str, PathFit] = field(
        default_factory=dict
    )  # 写方向列：数据目录顺序写拟合参数与最小档直测值（D39），无写行时为空
    mr_registration: MrRegistration | None = None  # D181：MR 注册耗时附加字段

    @classmethod
    def load(cls, table_root: Path, declared_version: str) -> CostTables:
        version_dir = _resolve_version_dir(table_root, declared_version)
        payloads: dict[str, dict] = {}
        for name in TABLE_FILES:
            payload = _read_json(version_dir / name)
            if (
                declared_version != _UNKNOWN
                and payload.get("version") != declared_version
            ):
                raise RuntimeError(
                    f"{name} 内 version {payload.get('version')!r} 与声明版本 "
                    f"{declared_version!r} 不一致，拒绝加载（D30）"
                )
            payloads[name] = payload
        manifest = _read_json(version_dir / MANIFEST_FILE)
        if manifest.get("version") != version_dir.name:
            raise RuntimeError(
                f"manifest 目录版本号 {manifest.get('version')!r} 与目录名 "
                f"{version_dir.name!r} 不一致（D29）"
            )
        manifest_files = manifest.get("files")
        if not isinstance(manifest_files, dict):
            raise RuntimeError(
                f"manifest 缺少文件记录（D29）: {version_dir / MANIFEST_FILE}"
            )
        for name in TABLE_FILES:
            entry = manifest_files.get(name)
            if not isinstance(entry, dict):
                raise RuntimeError(f"manifest 缺少 {name} 记录（D29）")
            if _sha256_file(version_dir / name) != entry.get("sha256"):
                raise RuntimeError(f"{name} SHA-256 与 manifest 记录不一致（D29）")
            if payloads[name].get("version") != entry.get("version"):
                raise RuntimeError(f"{name} version 与 manifest 记录不一致（D29）")
        head = payloads[T1_FILE]
        provenance = config.Provenance(
            gpu_name=str(head["gpu_name"]),
            nic=str(head["nic"]),
            pcie_topology=str(head["pcie_topology"]),
            driver_version=str(head["driver_version"]),
            engine_version=str(head["engine_version"]),
            model=str(head["model"]),
            kv_precision=str(head["kv_precision"]),
            block_tokens=int(head["block_tokens"]),
            acs_status=str(head.get("acs_status", _UNKNOWN)),
        )
        t1 = {path: _load_path_fit(path, body) for path, body in head["t1"].items()}
        # 写方向列缺省空：旧版本目录无 t1_write 键时按空列加载（D39）
        t1_write = {
            path: _load_path_fit(path, body)
            for path, body in head.get("t1_write", {}).items()
        }
        # 装载自洽校验：与写表同一判据，坏表在装载期拒绝而不是带着偏差算账（D27）
        check_t1_consistency(t1)
        check_t1_consistency(t1_write)
        mr_payload = head.get("mr_registration")
        mr_registration = (
            MrRegistration(**mr_payload) if isinstance(mr_payload, dict) else None
        )
        t2 = {
            mode: {int(length): RecomputeCell(**cell) for length, cell in cells.items()}
            for mode, cells in payloads[T2_FILE]["t2"].items()
        }
        t3_payload = payloads[T3_FILE]
        t3_forward = {
            int(batch): {int(chunk): float(value) for chunk, value in row.items()}
            for batch, row in t3_payload["t3_forward"].items()
        }
        # 0 行基线键与增幅行同构，经同一 int 转换还原（D94）
        t3_reverse = {
            int(blocks): {int(batch): float(value) for batch, value in row.items()}
            for blocks, row in t3_payload["t3_reverse"].items()
        }
        t4 = {str(key): float(value) for key, value in payloads[T4_FILE]["t4"].items()}
        tuned = {
            str(key): float(value)
            for key, value in payloads[TUNED_FILE]["tuned"].items()
        }
        return cls(
            version=str(manifest["version"]),
            provenance=provenance,
            calibrated_at=str(head["calibrated_at"]),
            t1=t1,
            t2=t2,
            t3_forward=t3_forward,
            t3_reverse=t3_reverse,
            t4=t4,
            tuned=tuned,
            t1_write=t1_write,
            mr_registration=mr_registration,
        )

    # 查询统一走 p25（R16）；返回值不含排队延迟，排队延迟由调用方按快照叠加（R20）；
    # 未标定路径返回 None，调用方按缺行把该路径登记块退回重算并记缺行事件（D92、R62）
    def lookup_fetch(self, path: str, fetch_bytes: int) -> float | None:
        fit = self.t1.get(path)
        if fit is None:
            return None
        min_block_bytes = fit.min_block_mib * _MIB_BYTES
        # 最小档就是真实工作点：等于最小档的块用直测值，低于最小档按直测值线性
        # 折算（零字节零耗时，同为直测口径），高于最小档才用带宽项（D27）
        if fetch_bytes <= min_block_bytes:
            return fit.min_block_s_p25 * (fetch_bytes / min_block_bytes)
        return (
            fetch_bytes / (fit.bandwidth_gib_s_p25 * _GIB_BYTES) + fit.fixed_cost_s_p25
        )

    def lookup_recompute(self, mode: str, computed_tokens: int) -> float:
        ladder_map = self.t2.get(mode)
        if ladder_map is None:
            raise RuntimeError(f"T2 无该口径: {mode}")
        ladder = sorted(ladder_map)
        if not ladder:
            raise RuntimeError(f"T2 口径 {mode} 无长度档")
        direct = ladder[-1]
        if computed_tokens >= direct:
            return ladder_map[direct].per_token_s_p25 * computed_tokens
        if computed_tokens <= ladder[0]:
            return ladder_map[ladder[0]].per_token_s_p25 * computed_tokens
        lo = max(k for k in ladder if k <= computed_tokens)
        hi = min(k for k in ladder if k >= computed_tokens)
        per_lo = ladder_map[lo].per_token_s_p25
        per_hi = ladder_map[hi].per_token_s_p25
        if hi == lo:
            per = per_lo
        else:
            per = per_lo + (per_hi - per_lo) * ((computed_tokens - lo) / (hi - lo))
        return per * computed_tokens


def write_version(table_root: Path, tables: CostTables) -> Path:
    # 落盘前自洽校验：最小档直测与带宽拟合必须描述同一条链路，不带着偏差写表（D27）
    check_t1_consistency(tables.t1)
    check_t1_consistency(tables.t1_write)
    table_root.mkdir(parents=True, exist_ok=True)
    for attempt in range(_COLLISION_RETRIES + 1):
        dirname = _format_timestamp(_now_utc())
        final = table_root / dirname
        if final.exists():
            if attempt == _COLLISION_RETRIES:
                raise RuntimeError(f"版本目录名连续撞名: {dirname}（D29）")
            time.sleep(1)
            continue
        staging = table_root / f".{dirname}.tmp"
        try:
            staging.mkdir()
            tables.version = dirname  # 按 D30：表文件 version 与目录版本号一致
            manifest_files: dict[str, dict[str, str]] = {}
            for name, payload in _table_payloads(tables).items():
                _write_file(staging / name, _json_text(payload))
                manifest_files[name] = {
                    "version": str(payload["version"]),
                    "sha256": _sha256_file(staging / name),
                }
            manifest = {"version": dirname, "files": manifest_files}
            _write_file(staging / MANIFEST_FILE, _json_text(manifest))
            _fsync_dir(staging)
            os.rename(staging, final)
            return final
        except Exception:
            shutil.rmtree(staging, ignore_errors=True)
            raise
    raise RuntimeError("write_version 未产出版本目录")


def verify_dir(version_dir: Path, declared_version: str) -> None:
    if not _DIR_NAME_RE.fullmatch(version_dir.name):
        raise RuntimeError(f"目录名不符合版本号格式: {version_dir.name}（D29）")
    try:
        datetime.strptime(version_dir.name, "%Y%m%dT%H%M%SZ")
    except ValueError:
        raise RuntimeError(
            f"目录名不是合法 UTC 时刻: {version_dir.name}（D29）"
        ) from None
    manifest_path = version_dir / MANIFEST_FILE
    if not manifest_path.is_file():
        raise RuntimeError(f"manifest 缺失: {manifest_path}（D29）")
    manifest = _read_json(manifest_path)
    if manifest.get("version") != version_dir.name:
        raise RuntimeError(
            f"manifest 目录版本号 {manifest.get('version')!r} 与目录名 "
            f"{version_dir.name!r} 不一致（D29）"
        )
    if declared_version != _UNKNOWN and declared_version != version_dir.name:
        raise RuntimeError(
            f"声明版本 {declared_version!r} 与目录版本 {version_dir.name!r} 不一致（D30）"
        )
    manifest_files = manifest.get("files")
    if not isinstance(manifest_files, dict):
        raise RuntimeError(f"manifest 缺少文件记录（D29）: {manifest_path}")
    for name in TABLE_FILES:
        entry = manifest_files.get(name)
        if not isinstance(entry, dict):
            raise RuntimeError(f"manifest 缺少 {name} 记录（D29）")
        table_path = version_dir / name
        if not table_path.is_file():
            raise RuntimeError(f"表文件缺失: {table_path}（D29）")
        if _sha256_file(table_path) != entry.get("sha256"):
            raise RuntimeError(f"{name} SHA-256 与 manifest 记录不一致（D29）")


def rewrite_manifest(version_dir: Path) -> dict[str, dict[str, str]]:
    # 对既有版本目录逐表重算 SHA-256 并重写 manifest.json（D133）；表读取、
    # 哈希与落盘沿用 write_version 同一组函数，两处不另立算法（R89）
    manifest_files: dict[str, dict[str, str]] = {}
    for name in TABLE_FILES:
        payload = _read_json(version_dir / name)
        manifest_files[name] = {
            "version": str(payload["version"]),
            "sha256": _sha256_file(version_dir / name),
        }
    manifest = {"version": version_dir.name, "files": manifest_files}
    _write_file(version_dir / MANIFEST_FILE, _json_text(manifest))
    return manifest


def check_t1_consistency(t1: dict[str, PathFit]) -> None:
    """校验 T1 各行最小档直测与带宽拟合自洽（D27）：取值为正，且最小档实测隐含
    带宽不超过拟合 p25 带宽的容差倍数；违反即抛错，写表与装载两端共用同一判据。"""
    for path, fit in t1.items():
        _check_path_fit(path, fit)


def _check_path_fit(path: str, fit: PathFit) -> None:
    if fit.min_block_mib <= 0 or fit.bandwidth_gib_s_p25 <= 0:
        raise RuntimeError(f"T1 行 {path} 最小档字节或带宽非正，拒绝（D27）")
    if fit.min_block_s_p25 <= 0 or fit.min_block_s_median <= 0:
        raise RuntimeError(f"T1 行 {path} 最小档实测耗时非正，拒绝（D27）")
    min_block_bytes = fit.min_block_mib * _MIB_BYTES
    implied = min_block_bytes / fit.min_block_s_p25
    limit = fit.bandwidth_gib_s_p25 * _GIB_BYTES * _MIN_BLOCK_IMPLIED_BW_RATIO
    if implied > limit:
        raise RuntimeError(
            f"T1 行 {path} 最小档实测与带宽拟合不自洽：{fit.min_block_mib:g} MiB 实测 "
            f"{fit.min_block_s_p25:.6f}s 隐含 {implied / _GIB_BYTES:.3f} GiB/s，超过拟合 "
            f"p25 带宽 {fit.bandwidth_gib_s_p25:.3f} GiB/s 的 "
            f"{_MIN_BLOCK_IMPLIED_BW_RATIO:g} 倍，两处测的不是同一条链路，拒绝（D27）"
        )


def _load_path_fit(path: str, body: dict) -> PathFit:
    fit = PathFit(**body)
    if fit.caliber is None and path in _CALIBER_ROWS:
        # D236：两行缺 caliber 键按 hardware 兼容加载，旧版本目录不拒绝
        return replace(fit, caliber="hardware")
    return fit


def _pathfit_payload(fit: PathFit) -> dict:
    # D236：口径为空的行对象不写 caliber 键
    payload = asdict(fit)
    if payload.get("caliber") is None:
        payload.pop("caliber", None)
    return payload


def _resolve_version_dir(table_root: Path, declared_version: str) -> Path:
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


def _table_payloads(tables: CostTables) -> dict[str, dict[str, object]]:
    provenance = tables.provenance
    base: dict[str, object] = {
        "version": tables.version,
        "calibrated_at": tables.calibrated_at,
        "gpu_name": provenance.gpu_name,
        "nic": provenance.nic,
        "pcie_topology": provenance.pcie_topology,
        "driver_version": provenance.driver_version,
        "engine_version": provenance.engine_version,
        "model": provenance.model,
        "kv_precision": provenance.kv_precision,
        "block_tokens": provenance.block_tokens,
        "acs_status": provenance.acs_status,
    }
    return {
        T1_FILE: {
            **base,
            "t1": {path: _pathfit_payload(fit) for path, fit in tables.t1.items()},
            "t1_write": {
                path: _pathfit_payload(fit) for path, fit in tables.t1_write.items()
            },
            # D181：MR 注册耗时落 t1 表附加字段，不进拟合与固定开销
            "mr_registration": (
                asdict(tables.mr_registration)
                if tables.mr_registration is not None
                else None
            ),
        },
        T2_FILE: {
            **base,
            "t2": {
                mode: {length: asdict(cell) for length, cell in cells.items()}
                for mode, cells in tables.t2.items()
            },
        },
        T3_FILE: {
            **base,
            "t3_forward": tables.t3_forward,
            "t3_reverse": tables.t3_reverse,
        },
        T4_FILE: {**base, "t4": tables.t4},
        TUNED_FILE: {**base, "tuned": tables.tuned},
    }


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


def _write_file(path: Path, text: str) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(text)
        handle.flush()
        os.fsync(handle.fileno())


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _now_utc() -> datetime:
    return datetime.now(UTC)


def _format_timestamp(moment: datetime) -> str:
    return moment.strftime("%Y%m%dT%H%M%SZ")


def _json_text(payload: dict[str, object]) -> str:
    return json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
