"""干扰回路控制律：decode 步时间窗口统计与升降档判定（M2，D97、R67）。

decode 步时间按步累积进观测窗口，凑满 control_window_steps 步算一次均值；
均值经 StepTimeBaseline 推进基线状态机得增幅读数，增幅落降档区（大于
decode_gate_pct）连续 control_debounce_windows 个窗口降一档，落恢复区
（低于 decode_recover_pct）连续同数窗口升一档，落迟滞区档位不动且两向
连击都中断（D97 迟滞区口径）。升降档都按满额 concurrency_step_frac 逐级
走（R67 对称逐级），单次步进与最低档 concurrency_min_frac 由
scheduler.set_gear_frac 收口，本组件只传一档目标，档位下限行为以 setter
为准。窗口计数与连击状态在本组件单点维护，回路线程单点调用，不与调度
线程共享内部状态；跨线程交互只经 set_gear_frac/gear 的调度器锁（D96）。

与基线兜底的衔接顺序：每窗先经 baseline.observe_window 推进基线状态机
（自估融合、冻结、测量异常退静态都在基线侧单点完成，D98），回路只消费
返回的增幅读数判定三区，不自行判兜底；测量异常期增幅已按静态锚计算。

打点两处（10.1 日志表，口径沿用 connector 既有 logging 组件）：每次越阈
一条 threshold 日志（窗口增幅、阈值、连续窗口数），每次实际调档一条
change 日志（档位块数、满额块数、变化方向、当前增幅）；迟滞区窗口不越阈
不打点，到底或到顶后档位读数不变也不打 change。
"""

from __future__ import annotations

import logging
import math
from collections.abc import Callable

from .baseline import StepTimeBaseline
from .config import TransferConfig
from .scheduler import Scheduler

logger = logging.getLogger(__name__)


class ControlLoop:
    """decode 步时间观测窗口与升降档控制律（D97、R67）。

    inflight_provider 供基线自估的融进判定（D98），缺省恒 0；接线方注入
    调度器在飞读数。on_gear_change 在每次实际调档后回调，签名为（变化方向、
    档位块数、满额块数、生效比例），M3 档位上报客户端经此挂接。
    """

    def __init__(
        self,
        scheduler: Scheduler,
        baseline: StepTimeBaseline,
        cfg: TransferConfig,
        *,
        inflight_provider: Callable[[], int] | None = None,
        on_gear_change: Callable[[str, int, int, float], None] | None = None,
    ) -> None:
        self._scheduler = scheduler
        self._baseline = baseline
        self._gate_pct = cfg.decode_gate_pct
        self._recover_pct = cfg.decode_recover_pct
        self._window_steps = cfg.control_window_steps
        self._debounce = cfg.control_debounce_windows
        self._step_frac = cfg.concurrency_step_frac
        self._inflight = inflight_provider or (lambda: 0)
        self._on_change = on_gear_change
        self._steps: list[float] = []
        self._down_streak = 0
        self._up_streak = 0

    def record_step(self, step_time_s: float) -> None:
        """喂一步 decode 步时间（秒）；窗口凑满即判定一次（D97）。

        单位秒，与反向子表基线行同口径（D94）；判定后窗口清空开新窗。
        """
        if not math.isfinite(step_time_s) or step_time_s <= 0:
            raise ValueError(
                f"decode step time must be positive finite, got {step_time_s}"
            )
        self._steps.append(step_time_s)
        if len(self._steps) < self._window_steps:
            return
        window_mean_s = sum(self._steps) / len(self._steps)
        self._steps.clear()
        self._on_window(window_mean_s)

    def _on_window(self, window_mean_s: float) -> None:
        # 基线先行：自估融合、冻结与测量异常兜底都在基线状态机内单点完成
        # （D98），回路只消费增幅读数，不自行判兜底。
        verdict = self._baseline.observe_window(window_mean_s, self._inflight())
        increase_pct = verdict.increase_pct
        if increase_pct is None:
            # 判定基线未建立（纯自估首窗之前）：无增幅读数，不动档。
            return
        if increase_pct > self._gate_pct:
            # 降档区：增幅超过 decode_gate_pct（D97），计降档连击。
            self._up_streak = 0
            self._down_streak += 1
            logger.info(
                "kvferry gear threshold zone=down increase_pct=%.2f "
                "threshold=%.2f consecutive=%d",
                increase_pct,
                self._gate_pct,
                self._down_streak,
            )
            if self._down_streak >= self._debounce:
                self._adjust(-1, increase_pct)
        elif increase_pct < self._recover_pct:
            # 恢复区：增幅低于 decode_recover_pct（D97），计升档连击。
            self._down_streak = 0
            self._up_streak += 1
            logger.info(
                "kvferry gear threshold zone=up increase_pct=%.2f "
                "threshold=%.2f consecutive=%d",
                increase_pct,
                self._recover_pct,
                self._up_streak,
            )
            if self._up_streak >= self._debounce:
                self._adjust(1, increase_pct)
        else:
            # 迟滞区（recover_pct 到 gate_pct 之间）：档位不变，两向连击
            # 都中断（D97 迟滞区判定）。
            self._down_streak = 0
            self._up_streak = 0

    def _adjust(self, direction: int, increase_pct: float) -> None:
        """连击达 debounce 调一档；步进与最低档由 setter 收口（R67、D96）。"""
        _, frac_before = self._scheduler.gear()
        target = frac_before + direction * self._step_frac
        gear_blocks, frac_after = self._scheduler.set_gear_frac(target)
        # 连击清零：每调一格留出一个窗口观察效果（10.0 干扰回路节）；
        # 到底或到顶后读数不变，不打 change 日志，下一轮连击再试。
        if direction > 0:
            self._up_streak = 0
        else:
            self._down_streak = 0
        if frac_after == frac_before:
            return
        full_blocks = self._scheduler.full_cap()
        action = "up" if direction > 0 else "down"
        logger.info(
            "kvferry gear change direction=%s gear_blocks=%d full_blocks=%d "
            "increase_pct=%.2f",
            action,
            gear_blocks,
            full_blocks,
            increase_pct,
        )
        if self._on_change is not None:
            self._on_change(action, gear_blocks, full_blocks, frac_after)