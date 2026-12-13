"""decode 步时间基线：静态行读入、运行时自估与测量异常兜底（D98、R68）。

基线三处分工（D98）：初值取代价表反向子表在飞块数 0 行的静态值（D94）；
运行期在飞块数为 0 且窗口增幅低于恢复阈值时把窗口步时间融进自估估计，窗口
增幅达恢复阈值即冻结，冻结期不融进任何窗口读数；实测窗口均值对静态基线连续
3 个窗口偏离超过 5 倍判测量异常，增幅判定退回静态值并记测量异常事件，次数与
倍数沿用决策开销健康检查现行取值（D90）。表不可用时静态值退 None（D92 缺行
口径），自估独立工作；表库根环境变量未设置时报错拒绝启动（D36）。

事件日志沿用 connector 既有 logging 打点，结构化字段对齐 docs/logging.md 与
8.1 传输引擎日志公共字段表（expected/observed/ratio/consecutive/result），
不另建事件流。
"""

from __future__ import annotations

import logging
import math
import os
import sys
import threading
from dataclasses import dataclass
from pathlib import Path

from . import tables_local

logger = logging.getLogger(__name__)

# 表库定位环境变量：表库根必填（D36），声明版本未设置按 unknown（D30）。
COST_TABLE_ROOT_ENV = "KVFERRY_CONNECTOR_COST_TABLE_ROOT"
COST_TABLE_VERSION_ENV = "KVFERRY_CONNECTOR_COST_TABLE_VERSION"
VERSION_UNKNOWN = "unknown"

# 反向子表在飞块数 0 的行即基线行，行内存无干扰 decode 步时间，单位秒（D94）。
BASELINE_ROW_BLOCKS = 0

# 取回路径静态能力口径（D27、R16）：决策侧 local 来源映射到 tcp-loopback
# （D91），准入与期限必须取同一行，否则两侧带宽口径不一致（P13）。
FETCH_CAPACITY_PATH = "tcp-loopback"

# 测量异常门槛（D98）：连续 3 个窗口对静态基线偏离超过 5 倍判测量异常；次数
# 与倍数沿用决策开销健康检查现行取值（D90 overhead_anomaly_consecutive/ratio）。
MEASURE_ANOMALY_CONSECUTIVE = 3
MEASURE_ANOMALY_RATIO = 5.0

# 自估融合权重（D98 未定融合算法）：新窗口均值与旧估计各占一半，基线跟随
# 负载又不被单窗噪声主导；构造参数可覆盖。
DEFAULT_BLEND = 0.5


def _tables_module():
    """导入 calibrate/tables.py，返回其模块（含 CostTables 加载接口）。

    calibrate 目录不是 Python 包（无 __init__.py），tables.py 顶部按顶层名
    import config，先把 calibrate 目录插进 sys.path 再 import；仓库内运行按
    本文件位置上溯两级定位 calibrate。已加载时经 sys.modules 返回同一模块。
    """
    cal_dir = Path(__file__).resolve().parents[2] / "calibrate"
    if str(cal_dir) not in sys.path:
        sys.path.insert(0, str(cal_dir))
    try:
        import tables  # 顶层导入 calibrate/tables.py（目录非包）
    except ImportError as exc:
        raise RuntimeError(f"calibrate 表库代码不可定位: {cal_dir}") from exc
    return tables


def load_static_baseline(
    decode_batch: int = 1,
    table_root: str | None = None,
    version: str | None = None,
) -> float | None:
    """读 T3 反向子表 0 行该 decode 批档的静态基线，单位秒（D94、D98）。

    表库根取参数或 KVFERRY_CONNECTOR_COST_TABLE_ROOT，未设置时报错拒绝启动（D36 必填
    口径）；版本取参数或 KVFERRY_CONNECTOR_COST_TABLE_VERSION，未设置按 unknown 取最新
    （D30）。加载走 calibrate.tables 的 CostTables.load，表目录缺失、文件
    不可读、版本校验不过或 0 行缺该 decode 批格时退 None 并记缺行日志（D92
    缺行口径：缺行不抛异常），基线以纯自估模式继续工作（R68：日常判定用
    运行时自估，静态值是初值与兜底锚，无锚时兜底不激活）。
    """
    root = table_root if table_root is not None else os.environ.get(COST_TABLE_ROOT_ENV)
    if not root:
        raise RuntimeError(f"{COST_TABLE_ROOT_ENV} 未设置（D36）")
    declared = (
        version
        if version is not None
        else os.environ.get(COST_TABLE_VERSION_ENV, VERSION_UNKNOWN)
    )
    try:
        module = _tables_module()
        tables = module.CostTables.load(Path(root), declared)
        row = tables.t3_reverse.get(BASELINE_ROW_BLOCKS)
    except Exception as exc:
        # 完整装载不可用时经包内装载模块兜底（D302）：calibrate 实现随仓库发
        # 布，pip 安装的容器里不可定位；兜底按同一版本与校验口径读数，失败已
        # 记日志。表目录缺失、文件不可读、版本不一致与结构异常同归表不可用
        # （D92 缺行口径）：退 None 不抛。
        logger.warning(
            "kvferry baseline load target=t3_reverse root=%s version=%s "
            "result=table_missing error=%s",
            root,
            declared,
            exc,
        )
        return tables_local.load_t3_baseline(root, declared, decode_batch)
    if row is None:
        logger.warning(
            "kvferry baseline load target=t3_reverse root=%s version=%s row=%d "
            "result=row_missing",
            root,
            declared,
            BASELINE_ROW_BLOCKS,
        )
        return None
    value = row.get(decode_batch)
    if value is None or value <= 0:
        logger.warning(
            "kvferry baseline load target=t3_reverse root=%s version=%s "
            "decode_batch=%d result=cell_missing",
            root,
            declared,
            decode_batch,
        )
        return None
    return float(value)


def load_fetch_capacity_bytes_per_ms(
    path: str = FETCH_CAPACITY_PATH,
    table_root: str | None = None,
    version: str | None = None,
) -> int | None:
    """读 T1 该路径 p25 带宽作为静态能力上限，字节/毫秒（D27、R16、P13）。

    P13 口径：准入排空时间必须与决策期限用同一份静态能力。决策侧取 T1 路径
    行带宽（local 映射 tcp-loopback，D91）；本函数按同一行返回 p25 带宽，
    调用方再减运行时窗口的聚合占用得到剩余资源。表库根未设置、表不可用或
    路径缺行时返回 None，调用方退回运行时窗口与低端兜底（不挡引擎加载）。
    """
    root = table_root if table_root is not None else os.environ.get(COST_TABLE_ROOT_ENV)
    if not root:
        return None
    declared = (
        version
        if version is not None
        else os.environ.get(COST_TABLE_VERSION_ENV, VERSION_UNKNOWN)
    )
    try:
        module = _tables_module()
        tables = module.CostTables.load(Path(root), declared)
        fit = tables.t1.get(path)
    except Exception as exc:
        # 完整装载不可用时经包内装载模块兜底（D302）：兜底按同一版本与校验
        # 口径读 T1 行，失败已记日志；换算保持同一口径（字节/毫秒）。
        logger.warning(
            "kvferry admission capacity target=t1 root=%s version=%s path=%s "
            "result=table_missing error=%s",
            root,
            declared,
            path,
            exc,
        )
        bandwidth_gib_s, _, _, _, ok = tables_local.load_t1_fit(root, declared, path)
        if not ok or bandwidth_gib_s <= 0:
            return None
        return int(bandwidth_gib_s * (1024**3) / 1000)
    if fit is None:
        logger.warning(
            "kvferry admission capacity target=t1 root=%s version=%s path=%s "
            "result=row_missing",
            root,
            declared,
            path,
        )
        return None
    bandwidth_gib_s = float(fit.bandwidth_gib_s_p25)
    if bandwidth_gib_s <= 0:
        return None
    return int(bandwidth_gib_s * (1024**3) / 1000)


@dataclass(frozen=True)
class WindowVerdict:
    """一个观测窗口的基线判定读数（D98）。

    baseline_s 是本窗增幅判定用的基线：测量异常期退静态值，其余取自估估计；
    frozen 与 anomaly 是冻结与测量异常状态；updated 表示本窗是否融进了窗口
    均值；increase_pct 是窗口均值对判定基线的相对增幅百分比（D97）。
    """

    baseline_s: float | None
    frozen: bool
    anomaly: bool
    updated: bool
    increase_pct: float | None


class StepTimeBaseline:
    """decode 步时间基线状态机（D98、R68）：自估、冻结与测量异常兜底。

    窗口经 observe_window 推进：增幅达 recover_pct 即冻结，冻结期不融进任何
    窗口读数；在飞块数为 0 且增幅低于 recover_pct 时融进并解冻；在飞非零的
    窗口基线不动。实测窗口均值对静态基线连续 anomaly_consecutive 窗超过
    anomaly_ratio 倍判测量异常，判定退静态值；窗口均值回到门槛内恢复自估
    （与 D90 恢复语义同构）。无静态初值时纯自估工作，兜底无锚不激活。
    并发：全部状态在锁内迁移，回路线程单点调用之外多线程接线同样安全。
    """

    def __init__(
        self,
        static_s: float | None,
        recover_pct: float,
        *,
        blend: float = DEFAULT_BLEND,
        anomaly_ratio: float = MEASURE_ANOMALY_RATIO,
        anomaly_consecutive: int = MEASURE_ANOMALY_CONSECUTIVE,
    ) -> None:
        if static_s is not None and static_s <= 0:
            raise ValueError(f"static baseline must be positive, got {static_s}")
        if recover_pct <= 0:
            raise ValueError(f"recover_pct must be positive, got {recover_pct}")
        if not 0 < blend <= 1:
            raise ValueError(f"blend must be in (0, 1], got {blend}")
        if anomaly_ratio <= 0:
            raise ValueError(f"anomaly_ratio must be positive, got {anomaly_ratio}")
        if anomaly_consecutive <= 0:
            raise ValueError(
                f"anomaly_consecutive must be positive, got {anomaly_consecutive}"
            )
        self._lock = threading.Lock()
        self._static = static_s
        self._recover_pct = recover_pct
        self._blend = blend
        self._ratio = anomaly_ratio
        self._consecutive = anomaly_consecutive
        # 自估估计初值即静态值（D98 初值分工）；无静态初值时从运行期窗口积累。
        self._estimate = static_s
        self._frozen = False
        self._anomaly = False
        self._anomaly_streak = 0

    def observe_window(
        self, window_mean_s: float, inflight_blocks: int = 0
    ) -> WindowVerdict:
        """推进一个观测窗口（D98）：判定冻结与融进，兜底计数同窗推进。"""
        if not math.isfinite(window_mean_s) or window_mean_s <= 0:
            raise ValueError(f"window mean must be positive, got {window_mean_s}")
        if inflight_blocks < 0:
            raise ValueError(
                f"inflight_blocks must be non-negative, got {inflight_blocks}"
            )
        updated = False
        with self._lock:
            # 兜底偏离计数对静态基线（D98）：只看虚高方向，与 D90 实测对基准
            # 的判据同构；无静态锚时兜底不激活，纯自估工作。
            if self._static is not None:
                if window_mean_s > self._static * self._ratio:
                    self._anomaly_streak += 1
                    if self._anomaly_streak >= self._consecutive and not self._anomaly:
                        self._anomaly = True
                        # 测量异常事件（D98）：expected/observed 对齐代价表
                        # expire 事件字段（D35），ratio/consecutive 对齐决策
                        # 测量异常事件读数（D90），result 对齐 8.1 公共字段表。
                        logger.warning(
                            "kvferry baseline anomaly expected=%.6g observed=%.6g "
                            "ratio=%.2f consecutive=%d result=measurement_anomaly",
                            self._static,
                            window_mean_s,
                            window_mean_s / self._static,
                            self._anomaly_streak,
                        )
                else:
                    self._anomaly_streak = 0
                    # 实测回到门槛内恢复自估判定（D98，与 D90 恢复同构）。
                    self._anomaly = False

            # 增幅取窗口均值对判定基线的相对偏差（D97）；异常期判定退静态值。
            base = self._static if self._anomaly else self._estimate
            increase_pct = (
                None
                if base is None or base <= 0
                else (window_mean_s / base - 1.0) * 100.0
            )

            if self._anomaly:
                pass  # 异常期窗口读数不可信：不融进，冻结状态不动。
            elif increase_pct is not None and increase_pct >= self._recover_pct:
                # 增幅达恢复阈值即有干扰嫌疑：基线冻结（D98）。
                self._frozen = True
            elif inflight_blocks == 0:
                # 在飞为 0 且增幅低于恢复阈值：融进窗口均值并解冻（D98）。
                self._frozen = False
                if self._estimate is None:
                    self._estimate = window_mean_s
                else:
                    self._estimate = (
                        self._estimate * (1.0 - self._blend)
                        + window_mean_s * self._blend
                    )
                updated = True
            # 其余（在飞非零且增幅低于阈值）：基线不动，冻结状态保持。

            return WindowVerdict(
                baseline_s=self._static if self._anomaly else self._estimate,
                frozen=self._frozen,
                anomaly=self._anomaly,
                updated=updated,
                increase_pct=increase_pct,
            )

    def judgment_baseline(self) -> float | None:
        """本窗判定应使用的基线：异常期退静态值，其余取自估估计（D98）。"""
        with self._lock:
            return self._static if self._anomaly else self._estimate

    @property
    def static_s(self) -> float | None:
        """静态基线初值（D98）。"""
        return self._static

    @property
    def estimate_s(self) -> float | None:
        """当前自估估计（D98）。"""
        return self._estimate

    @property
    def frozen(self) -> bool:
        """基线是否冻结（D98）。"""
        return self._frozen

    @property
    def anomaly(self) -> bool:
        """是否处于测量异常退静态（D98）。"""
        return self._anomaly
