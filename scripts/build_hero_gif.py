#!/usr/bin/env python3
"""KVFerry 标题区动画：一条请求走完 KV 块的完整生命周期。

画面是一张链路图，不是分层平铺：八个组件用线段连成控制链与数据链——
控制链 Gateway → Decision service → P cluster → D cluster，数据链
P cluster ↓ Transmission engine ↓ Local block storage → Remote block storage。

叙事是同一个会话的两次请求：第一次进来时块还没算，六段全部重算，算完
写进本地存储，其中一段被逐出沉到远层、一段直接丢弃；第二次进来时决策
服务判命中，五段从近层与远层取回、一段缺失原地重算，装配好的 KV 交给
decode 集群出 token。

本脚本只出 PNG 序列与 GIF/WebM。中间帧与产物默认落在仓库外。

用法：
    ~/venv-3.14/bin/python scripts/build_hero_gif.py --preview
    ~/venv-3.14/bin/python scripts/build_hero_gif.py --out-dir <dir>
"""

from __future__ import annotations

import argparse
import math
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass, field

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

# ---------------------------------------------------------------- 视觉常量

# 语义色：灰=未激活，浅蓝=冷端工作，深蓝=重端工作，紫=本体搬运，浅紫=搬运完成。
C_INACTIVE = "#d7dbe1"
C_BASE = "#6f6f6f"
C_COOL = "#6fa9e0"
C_HOT = "#1f5f9e"
C_SELF = "#5b2a82"
C_SUB = "#a973d1"
C_GRID = "#eef1f5"
C_AXIS = "#d7dbe1"
C_INK = "#1f2430"
C_SUBTLE = "#5f6773"
C_WHITE = "#ffffff"

FACE_CTRL = "#f7f3fb"   # 控制面：网关、决策服务、代价表
FACE_DATA = "#f4f8fc"   # 数据面：P 集群、D 集群、传输引擎
FACE_STORE = "#ffffff"  # 存储面：本地与远端块存储
EDGE_CTRL = "#d9c9ea"
EDGE_DATA = "#cfdeef"
EDGE_STORE = C_AXIS

FONT = "Noto Sans"

W, H = 800.0, 500.0

# 组件框：(x0, y0, x1, y1)
BOX = {
    "gateway": (16.0, 336.0, 126.0, 378.0),
    "decision": (16.0, 246.0, 186.0, 314.0),
    "cost": (16.0, 150.0, 156.0, 198.0),
    "pcluster": (346.0, 264.0, 526.0, 388.0),
    "dcluster": (596.0, 264.0, 786.0, 388.0),
    "te": (346.0, 186.0, 526.0, 234.0),
    "local": (346.0, 106.0, 526.0, 154.0),
    "remote": (596.0, 106.0, 786.0, 154.0),
}

HUD_Y = 404.0
TL_Y = 26.0

# P cluster 内部
P_TRACK_Y = 296.0
P_TRACK_H = 24.0
P_HBM_Y = 336.0
P_HBM_H = 20.0
SEG_N = 6

# D cluster 内部
D_KV_Y = 296.0
D_KV_H = 24.0
D_TOK_Y = 340.0

# 存储框内格子行
CELL_Y = 114.0
CELL_H = 12.0

# 传输引擎内的水平通道：写入走上面一条，取回走下面一条
TE_LANE = 200.0

# 速度（逻辑像素/秒）。远端路径长且慢，明显慢于本地。
SPEED_LOCAL = 370.0
SPEED_REMOTE = 240.0

DURATION = 20.0
FREEZE_AT = 16.4

TTFT_P50 = 551
GAIN_PCT = "11.6%"

# 段落划分：六段里四段留在本地、一段沉远层、一段被丢弃
SEG_SINK = 2
SEG_DISCARD = 3
SEG_LOCAL = (0, 1, 4, 5)

# 分镜
ACTS = [
    (0.0, 2.5, "arrival"),
    (2.5, 9.2, "first request"),
    (9.2, 16.4, "reuse"),
    (16.4, 20.0, "settled"),
]


# ---------------------------------------------------------------- 数据模型


@dataclass
class Req:
    rid: int
    t_arrive: float
    t_decide: float
    t_at_p: float
    t_done: float
    action: str


@dataclass
class Block:
    bid: int
    kind: str  # write | sink | discard | fetch_local | fetch_remote
    t0: float
    t1: float
    path: list
    color: str
    seg: int = -1


@dataclass
class Scene:
    reqs: list = field(default_factory=list)
    blocks: list = field(default_factory=list)
    seg_log: dict = field(default_factory=dict)   # (rid, seg) -> [(kind, t_start, t_end)]
    local_cells: dict = field(default_factory=dict)  # seg -> (t_on, t_off)
    remote_cells: dict = field(default_factory=dict)
    tokens: list = field(default_factory=list)   # (t0, t1)
    kv_events: list = field(default_factory=list)  # (t0, t1, "fill"/"clear")
    cost_pulse: list = field(default_factory=list)  # (t0, t1)


def bx(key: str) -> tuple:
    return BOX[key]


def inner_x(key: str, pad: float = 12.0) -> tuple:
    x0, _y0, x1, _y1 = BOX[key]
    return x0 + pad, x1 - pad


def path_len(path: list) -> float:
    return sum(
        math.hypot(path[i + 1][0] - path[i][0], path[i + 1][1] - path[i][1])
        for i in range(len(path) - 1)
    )


def seg_x(seg: int) -> float:
    """P cluster 里第 seg 段的横坐标。"""
    a, b = inner_x("pcluster")
    w = (b - a) / SEG_N
    return a + w * (seg + 0.5)


def store_cell_x(key: str, seg: int) -> float:
    """存储框里第 seg 个格子的横坐标。"""
    a, b = inner_x(key)
    w = (b - a) / SEG_N
    return a + w * (seg + 0.5)


def p_hbm_y() -> float:
    return P_HBM_Y + P_HBM_H / 2


def cell_y() -> float:
    return CELL_Y + CELL_H / 2


def path_to_local(seg: int) -> list:
    """从 P cluster 的 HBM 落到本地存储格：一条垂直瀑布线。"""
    x = seg_x(seg)
    return [
        (x, p_hbm_y()),
        (x, BOX["pcluster"][3]),
        (x, TE_LANE),
        (x, cell_y()),
    ]


def path_fetch_local(seg: int) -> list:
    """从本地存储格回到 P cluster 的 HBM：与写入同一条路的反向。"""
    x = seg_x(seg)
    return [
        (x, cell_y()),
        (x, TE_LANE),
        (x, p_hbm_y()),
    ]


def path_to_remote(seg: int) -> list:
    """写入本地后再被逐出，横着沉到远端存储格。"""
    p = path_to_local(seg)
    return p + [(store_cell_x("remote", seg), cell_y())]


def path_fetch_remote(seg: int) -> list:
    """从远端存储格一路取回到 P cluster 的 HBM。"""
    x = seg_x(seg)
    return [
        (store_cell_x("remote", seg), cell_y()),
        (x, cell_y()),
        (x, TE_LANE),
        (x, p_hbm_y()),
    ]


def build_scene() -> Scene:
    sc = Scene()

    # ---------------- 第一次请求：无命中，六段全部重算 ----------------
    r1 = Req(rid=1, t_arrive=0.4, t_decide=1.6, t_at_p=3.0, t_done=7.6, action="recompute")
    sc.reqs.append(r1)
    sc.cost_pulse.append((1.6, 2.4))

    prefill_t0 = 4.0
    seg_step = 0.42

    for s in range(SEG_N):
        t_start = prefill_t0 + s * seg_step
        t_end = t_start + seg_step
        sc.seg_log[(1, s)] = [("C", t_start, t_end)]

    # 四段留在本地存储
    for s in SEG_LOCAL:
        t_start = prefill_t0 + s * seg_step
        t_end = t_start + seg_step
        path = path_to_local(s)
        dur = path_len(path) / SPEED_LOCAL
        sc.blocks.append(Block(100 + s, "write", t_end, t_end + dur, path, C_SELF, seg=s))
        sc.local_cells[s] = (t_end + dur, 1e9)
        sc.seg_log[(1, s)].append(("R", t_end + dur, 1e9))

    # 一段沉到远端
    s = SEG_SINK
    t_end = prefill_t0 + s * seg_step + seg_step
    path = path_to_remote(s)
    dur = path_len(path) / SPEED_REMOTE
    t_local = t_end + path_len(path_to_local(s)) / SPEED_LOCAL
    sc.blocks.append(Block(200, "sink", t_end, t_end + dur, path, C_HOT, seg=s))
    sc.local_cells[s] = (t_local, t_end + dur)
    sc.remote_cells[s] = (t_end + dur, 1e9)
    sc.seg_log[(1, s)].append(("R", t_local, t_end + dur))
    sc.seg_log[(1, s)].append(("X", t_end + dur, 1e9))

    # 一段算完直接丢弃
    s = SEG_DISCARD
    t_end = prefill_t0 + s * seg_step + seg_step
    sc.blocks.append(
        Block(
            201,
            "discard",
            t_end,
            t_end + 0.9,
            [(seg_x(s), p_hbm_y())],
            C_INACTIVE,
            seg=s,
        )
    )
    sc.seg_log[(1, s)].append(("X", t_end, 1e9))

    # 第一轮装配好的 KV 交给 D 集群出 token
    sc.kv_events.append((7.6, 8.1, "fill"))
    sc.tokens.append((8.2, 9.0))

    # ---------------- 第二次请求：命中，取回复用 ----------------
    r2 = Req(rid=2, t_arrive=9.4, t_decide=10.4, t_at_p=11.0, t_done=14.8, action="fetch")
    sc.reqs.append(r2)
    sc.cost_pulse.append((10.4, 11.2))

    # 四段从本地存储取回（快）
    for k, s in enumerate(SEG_LOCAL):
        t0 = 11.5 + k * 0.2
        path = path_fetch_local(s)
        dur = path_len(path) / SPEED_LOCAL
        sc.blocks.append(Block(300 + k, "fetch_local", t0, t0 + dur, path, C_SELF, seg=s))
        sc.local_cells[s] = (sc.local_cells[s][0], t0)
        sc.seg_log[(2, s)] = [("S", t0, t0 + dur)]

    # 一段从远端存储取回（远，路径长，明显更慢）
    s = SEG_SINK
    t0 = 11.7
    path = path_fetch_remote(s)
    dur = path_len(path) / SPEED_REMOTE
    sc.blocks.append(Block(400, "fetch_remote", t0, t0 + dur, path, C_HOT, seg=s))
    sc.remote_cells[s] = (sc.remote_cells[s][0], t0)
    sc.seg_log[(2, s)] = [("S", t0, t0 + dur)]

    # 缺失的一段原地重算
    s = SEG_DISCARD
    sc.seg_log[(2, s)] = [("C", 13.9, 14.7), ("R", 14.7, 1e9)]

    # 第二轮装配好的 KV 交给 D 集群出 token
    sc.kv_events.append((14.8, 14.9, "clear"))
    sc.kv_events.append((14.9, 15.4, "fill"))
    sc.tokens.append((15.4, 16.2))

    return sc


# ---------------------------------------------------------------- 绘制工具


def desat(color: str, amount: float = 0.62) -> tuple:
    c = matplotlib.colors.to_rgb(color)
    g = 0.299 * c[0] + 0.587 * c[1] + 0.114 * c[2]
    return tuple(v + (g - v) * amount for v in c)


def rbox(ax, x, y, w, h, fc, ec=C_AXIS, lw=0.7, r=5.0, alpha=1.0, z=1, ls="-"):
    p = FancyBboxPatch(
        (x + r, y + r),
        max(w - 2 * r, 0.1),
        max(h - 2 * r, 0.1),
        boxstyle=f"round,pad={r},rounding_size={r}",
        linewidth=lw,
        edgecolor=ec,
        facecolor=fc,
        alpha=alpha,
        zorder=z,
        linestyle=ls,
    )
    ax.add_patch(p)
    return p


def arrow(ax, p0, p1, color, lw=1.0, z=3, ms=7):
    a = FancyArrowPatch(
        p0,
        p1,
        arrowstyle="-|>",
        mutation_scale=ms,
        linewidth=lw,
        color=color,
        shrinkA=0,
        shrinkB=5,
        zorder=z,
    )
    ax.add_patch(a)
    return a


def polyline(ax, pts, color, lw=1.0, z=3, ls="-"):
    if len(pts) < 2:
        return
    ax.plot(
        [p[0] for p in pts],
        [p[1] for p in pts],
        color=color,
        lw=lw,
        zorder=z,
        linestyle=ls,
        solid_capstyle="butt",
    )


def label(
    ax,
    x,
    y,
    text,
    size=7.0,
    color=C_INK,
    weight="normal",
    ha="left",
    va="center",
    z=6,
    alpha=1.0,
):
    ax.text(
        x,
        y,
        text,
        fontsize=size,
        color=color,
        fontweight=weight,
        ha=ha,
        va=va,
        zorder=z,
        family=FONT,
        alpha=alpha,
    )


def card(ax, key, title, face, edge, size=8.0, z=2, alpha=1.0):
    x0, y0, x1, y1 = BOX[key]
    rbox(ax, x0 + 1.6, y0 - 1.8, x1 - x0, y1 - y0, "#0b1020", ec="#0b1020", lw=0, r=5, alpha=0.055, z=z - 1)
    rbox(ax, x0, y0, x1 - x0, y1 - y0, face, ec=edge, lw=0.8, r=5, z=z, alpha=alpha)
    label(ax, x0 + 10, y1 - 13, title, size=size, color=C_INK, weight="bold", z=z + 1, alpha=alpha)


def link(ax, pts, color, ls="-", lw=1.0, z=1, head=True):
    polyline(ax, pts, color, lw=lw, z=z, ls=ls)
    if head and len(pts) >= 2:
        arrow(ax, pts[-2], pts[-1], color, lw=lw, z=z + 1, ms=7)


# ---------------------------------------------------------------- 帧计算


def block_u(b: Block, t: float) -> float | None:
    if t < b.t0 or t > b.t1:
        return None
    span = b.t1 - b.t0
    return 0.0 if span <= 0 else (t - b.t0) / span


def block_pos(b: Block, u: float) -> tuple:
    pts = b.path
    if len(pts) == 1:
        return pts[0]
    segs = [
        math.hypot(pts[i + 1][0] - pts[i][0], pts[i + 1][1] - pts[i][1])
        for i in range(len(pts) - 1)
    ]
    total = sum(segs) or 1.0
    d = u * total
    acc = 0.0
    for i, ln in enumerate(segs):
        if d <= acc + ln or i == len(segs) - 1:
            f = 0.0 if ln <= 0 else (d - acc) / ln
            a, b2 = pts[i], pts[i + 1]
            return (a[0] + (b2[0] - a[0]) * f, a[1] + (b2[1] - a[1]) * f)
        acc += ln
    return pts[-1]


ax_glob = None


def chunk(b: Block, pos: tuple, hot: bool, z=5, fade=1.0):
    """带底边的厚度感块。"""
    col = b.color if hot else desat(b.color)
    rbox(ax_glob, pos[0] - 7.5, pos[1] - 6.5, 15, 13, col, ec=col, lw=0, r=3, z=z, alpha=fade)
    rbox(
        ax_glob,
        pos[0] - 7.5,
        pos[1] - 4.5,
        15,
        11,
        col,
        ec=C_WHITE,
        lw=0.7,
        r=3,
        z=z + 1,
        alpha=fade,
    )


def active_budget(sc: Scene, t: float):
    """同一时刻最多 3 个元素保持高亮，其余降饱和。"""
    moving = [b for b in sc.blocks if b.t0 <= t <= b.t1]
    reqs = [r for r in sc.reqs if r.t_arrive <= t <= r.t_done]
    hot = set(id(b) for b in moving[:3])
    left = 3 - len(hot)
    hot_req = set(id(r) for r in reqs[: max(left, 0)])
    return moving, reqs, hot, hot_req


def hud_values(sc: Scene, t: float):
    inflight = sum(1 for b in sc.blocks if b.t0 <= t <= b.t1)
    queued = sum(1 for r in sc.reqs if r.t_arrive <= t <= r.t_done)
    reused = 0
    for s in SEG_LOCAL:
        if s in sc.local_cells and sc.local_cells[s][1] <= t:
            reused += 1
    if SEG_SINK in sc.remote_cells and sc.remote_cells[SEG_SINK][1] <= t:
        reused += 1
    return inflight, queued, reused


def stage_of(t: float) -> str:
    for a, b, nm in ACTS:
        if a <= t < b:
            return nm
    return ACTS[-1][2]


def seg_kind_at(sc: Scene, seg: int, t: float) -> tuple:
    """返回该段在时刻 t 的状态 (kind, t_start, t_end)。"""
    best = None
    for (_rid, s), entries in sc.seg_log.items():
        if s != seg:
            continue
        for kind, t0, t1 in entries:
            if t0 <= t and (best is None or t0 > best[1]):
                best = (kind, t0, t1)
    return best if best else ("", 0.0, 0.0)


def kv_on(sc: Scene, t: float) -> bool:
    """D cluster 里的 KV 缓存当前是否在位。"""
    state = False
    for t0, t1, act in sc.kv_events:
        if t0 <= t < t1:
            state = act == "fill"
        elif t >= t1:
            state = act == "fill"
    return state


# ---------------------------------------------------------------- 单帧绘制


def draw_frame(ax, sc: Scene, t: float):
    global ax_glob
    ax_glob = ax

    ax.set_xlim(0, W)
    ax.set_ylim(0, H)
    ax.axis("off")
    ax.set_facecolor(C_WHITE)

    fade = min(1.0, t / 1.3)
    moving, reqs, hot_blocks, hot_reqs = active_budget(sc, t)

    gx0, gy0, gx1, gy1 = BOX["gateway"]
    dx0, dy0, dx1, dy1 = BOX["decision"]
    cx0, cy0, cx1, cy1 = BOX["cost"]
    px0, py0, px1, py1 = BOX["pcluster"]
    qx0, qy0, qx1, qy1 = BOX["dcluster"]
    tx0, ty0, tx1, ty1 = BOX["te"]
    lx0, ly0, lx1, ly1 = BOX["local"]
    rx0, ry0, rx1, ry1 = BOX["remote"]

    # ---------- 静态连线 ----------
    # 网关 -> 决策服务
    link(ax, [(gx0 + 55.0, gy0), (gx0 + 55.0, dy1)], desat(C_SELF, 0.25), lw=1.0, z=1)
    # 决策服务 -> 代价表（点线）
    link(ax, [(dx0 + 70.0, dy0), (dx0 + 70.0, cy1)], desat(C_SELF, 0.45), ls=(0, (1.5, 2.5)), lw=0.9, z=1)
    # 决策服务 -> P 集群（虚线）
    link(
        ax,
        [(dx1, 280.0), (px0, 280.0)],
        desat(C_SELF, 0.25),
        ls=(0, (4, 3)),
        lw=1.0,
        z=1,
    )
    # P 集群 -> D 集群：KV 交接
    link(ax, [(px1, 308.0), (qx0, 308.0)], desat(C_SELF, 0.25), lw=1.1, z=1)
    # P 集群 -> 传输引擎 -> 本地存储（竖直层级线）
    lane_x = seg_x(0)
    link(ax, [(lane_x, py0), (lane_x, ty1)], desat(C_BASE, 0.4), lw=1.0, z=1)
    link(ax, [(lane_x, ty0), (lane_x, ly1)], desat(C_BASE, 0.4), lw=1.0, z=1)
    # 本地存储 -> 远端存储
    link(ax, [(lx1, cell_y()), (rx0, cell_y())], desat(C_BASE, 0.4), lw=1.0, z=1)

    # ---------- 组件卡片 ----------
    card(ax, "gateway", "Gateway", FACE_CTRL, EDGE_CTRL, z=2, alpha=fade)
    card(ax, "decision", "Decision service", FACE_CTRL, EDGE_CTRL, size=8.0, z=2, alpha=fade)
    card(ax, "cost", "Cost table", FACE_CTRL, EDGE_CTRL, size=7.5, z=2, alpha=fade)
    card(ax, "pcluster", "P cluster", FACE_DATA, EDGE_DATA, z=2, alpha=fade)
    card(ax, "dcluster", "D cluster", FACE_DATA, EDGE_DATA, z=2, alpha=fade)
    card(ax, "te", "Transmission engine", FACE_DATA, EDGE_DATA, size=7.5, z=2, alpha=fade)
    card(ax, "local", "Local block storage", FACE_STORE, EDGE_STORE, z=2, alpha=fade)
    card(ax, "remote", "Remote block storage", FACE_STORE, EDGE_STORE, z=2, alpha=fade)

    # ---------- P cluster 内部 ----------
    inner_a, inner_b = inner_x("pcluster")
    seg_w = (inner_b - inner_a) / SEG_N
    for s in range(SEG_N):
        sx = inner_a + s * seg_w
        kind, t_start, t_end = seg_kind_at(sc, s, t)

        # 上一行：算过的段
        if kind == "C" and t <= t_end:
            fc = C_COOL
        elif kind == "X":
            fc = C_GRID
        elif kind == "":
            fc = C_GRID
        else:
            fc = "#cfe2f3"
        rbox(ax, sx + 1.5, P_TRACK_Y, seg_w - 3, P_TRACK_H, fc, ec=C_WHITE, lw=0.6, r=2.5, z=3)

        # 下一行：HBM 里的驻留状态
        hbm_fc = C_GRID
        hbm_ec = C_WHITE
        if kind == "C" and t <= t_end:
            hbm_fc = C_COOL
        elif kind == "R":
            hbm_fc = C_SUB
        elif kind == "S":
            hbm_fc = C_SUB
        elif kind == "X":
            hbm_fc = C_GRID
            hbm_ec = C_INACTIVE
        rbox(ax, sx + 3, P_HBM_Y, seg_w - 6, P_HBM_H, hbm_fc, ec=hbm_ec, lw=0.6, r=2, z=4)

        if kind == "X":
            cx = sx + seg_w / 2
            mid = P_HBM_Y + P_HBM_H / 2
            polyline(
                ax,
                [(cx - 3.2, mid - 3.2), (cx + 3.2, mid + 3.2)],
                desat(C_BASE, 0.15),
                lw=1.0,
                z=5,
            )
            polyline(
                ax,
                [(cx - 3.2, mid + 3.2), (cx + 3.2, mid - 3.2)],
                desat(C_BASE, 0.15),
                lw=1.0,
                z=5,
            )
        if kind == "S":
            cx = sx + seg_w / 2
            mid = P_HBM_Y + P_HBM_H / 2
            arrow(ax, (cx, mid + 7.0), (cx, mid + 1.5), C_SUB, lw=1.0, z=5, ms=6)

    # ---------- 存储框格子 ----------
    for key, cells in (("local", sc.local_cells), ("remote", sc.remote_cells)):
        a, b = inner_x(key)
        w = (b - a) / SEG_N
        for i in range(SEG_N):
            gx = a + i * w
            on = False
            if i in cells:
                t_on, t_off = cells[i]
                on = t_on <= t < t_off
            fc = C_SUB if on else C_GRID
            rbox(ax, gx + 1.5, CELL_Y, w - 3, CELL_H, fc, ec=C_WHITE, lw=0.5, r=2, z=3)

    # ---------- D cluster 内的 KV 与 token ----------
    d_inner_a, d_inner_b = inner_x("dcluster")
    d_w = (d_inner_b - d_inner_a) / SEG_N
    for i in range(SEG_N):
        gx = d_inner_a + i * d_w
        fc = C_SUB if kv_on(sc, t) else C_GRID
        rbox(ax, gx + 1.5, D_KV_Y, d_w - 3, D_KV_H, fc, ec=C_WHITE, lw=0.6, r=2.5, z=3)

    for (t0, t1) in sc.tokens:
        if t0 <= t <= t1:
            n = 6
            for i in range(n):
                u = (t - t0) / max(t1 - t0, 1e-6)
                if u < i / n:
                    continue
                x = d_inner_a + 4 + (i / n) * (d_inner_b - d_inner_a - 8)
                rbox(ax, x, D_TOK_Y, 11, 11, C_SELF, ec=C_WHITE, lw=0.6, r=2.5, z=4)

    # ---------- 在途块 ----------
    for b in moving:
        u = block_u(b, t)
        if u is None:
            continue
        pos = block_pos(b, u)
        fade_b = 1.0
        if b.kind == "discard":
            fade_b = max(0.0, 1.0 - (t - b.t0) / max(b.t1 - b.t0, 1e-6))
        hot = id(b) in hot_blocks
        chunk(b, pos, hot, z=5, fade=fade_b)

    # ---------- 请求方块沿控制链走 ----------
    for r in sc.reqs:
        if r.t_arrive > t:
            continue
        hot = id(r) in hot_reqs
        col = C_SELF if hot else desat(C_SELF)
        if r.t_arrive <= t < r.t_decide:
            u = min(1.0, (t - r.t_arrive) / 0.8)
            pts = [(8.0, 357.0), (gx0 + 55.0, 357.0), (gx0 + 55.0, dy1 + 6.0)]
            total = path_len(pts)
            d = u * total
            acc = 0.0
            pos = pts[-1]
            for i in range(len(pts) - 1):
                ln = math.hypot(pts[i + 1][0] - pts[i][0], pts[i + 1][1] - pts[i][1])
                if d <= acc + ln or i == len(pts) - 2:
                    f = 0.0 if ln <= 0 else (d - acc) / ln
                    a, b2 = pts[i], pts[i + 1]
                    pos = (a[0] + (b2[0] - a[0]) * f, a[1] + (b2[1] - a[1]) * f)
                    break
                acc += ln
            rbox(ax, pos[0] - 8, pos[1] - 8, 16, 16, col, ec=C_WHITE, lw=0.7, r=3, z=6)
        elif r.t_decide <= t < r.t_at_p:
            # 决策中：动作徽标
            if r.action == "recompute":
                txt, bc = "recompute", C_COOL
                tw = 54
            else:
                txt, bc = "fetch", C_SUB
                tw = 34
            if not hot:
                bc = desat(bc)
            bx0 = dx0 + 12
            rbox(ax, bx0, dy0 + 12, tw, 17, C_WHITE, ec=bc, lw=1.0, r=3, z=7)
            label(ax, bx0 + tw / 2, dy0 + 20.5, txt, size=6.6, color=bc, ha="center", weight="bold", z=8)
            rbox(ax, bx0 + tw + 9, dy0 + 12, 16, 16, col, ec=C_WHITE, lw=0.7, r=3, z=7)
        elif r.t_at_p <= t < r.t_at_p + 0.8:
            u = (t - r.t_at_p) / 0.8
            pts = [(dx1, 280.0), (px0, 280.0)]
            total = path_len(pts)
            d = u * total
            acc = 0.0
            pos = pts[-1]
            for i in range(len(pts) - 1):
                ln = math.hypot(pts[i + 1][0] - pts[i][0], pts[i + 1][1] - pts[i][1])
                if d <= acc + ln or i == len(pts) - 2:
                    f = 0.0 if ln <= 0 else (d - acc) / ln
                    a, b2 = pts[i], pts[i + 1]
                    pos = (a[0] + (b2[0] - a[0]) * f, a[1] + (b2[1] - a[1]) * f)
                    break
                acc += ln
            rbox(ax, pos[0] - 8, pos[1] - 8, 16, 16, col, ec=C_WHITE, lw=0.7, r=3, z=6)

    # ---------- 代价表被查 ----------
    for (t0, t1) in sc.cost_pulse:
        if t0 <= t <= t1:
            rbox(ax, cx0, cy0, cx1 - cx0, cy1 - cy0, "#efe6f8", ec=C_SELF, lw=1.2, r=5, z=4)
            label(ax, cx0 + 10, cy1 - 13, "Cost table", size=7.5, color=C_INK, weight="bold", z=6)

    # ---------- KV 交给 D cluster ----------
    for t0, t1, act in sc.kv_events:
        if act != "fill" or not (t0 <= t <= t1):
            continue
        u = (t - t0) / max(t1 - t0, 1e-6)
        for k in range(4):
            f = u * 4 - k
            if 0.0 <= f <= 1.0:
                x = px1 + (qx0 - px1) * f
                rbox(ax, x - 7, 302.0, 14, 12, C_SELF, ec=C_WHITE, lw=0.6, r=2.5, z=6)

    # ---------- HUD ----------
    inflight, queued, reused = hud_values(sc, t)
    for hx, val, cap in (
        (20.0, str(inflight), "blocks in flight"),
        (150.0, str(queued), "queue depth"),
        (280.0, str(reused), "blocks reused"),
    ):
        label(ax, hx, HUD_Y + 22, val, size=13.0, color=C_INK, weight="bold")
        label(ax, hx, HUD_Y + 9, cap, size=6.5, color=C_SUBTLE)

    label(ax, 786.0, HUD_Y + 22, stage_of(t), size=8.5, color=C_SELF, weight="bold", ha="right")
    label(ax, 786.0, HUD_Y + 9, "one session, two requests", size=6.5, color=C_SUBTLE, ha="right")

    # ---------- 时间轴 ----------
    if t >= 1.4:
        polyline(ax, [(20, TL_Y), (786, TL_Y)], C_AXIS, lw=0.8, z=1)
        for a, _b, nm in ACTS:
            x = 20 + (a / DURATION) * 766
            polyline(ax, [(x, TL_Y - 3.5), (x, TL_Y + 3.5)], C_AXIS, lw=0.9, z=1)
            label(ax, x + 4, TL_Y - 9, nm, size=6.0, color=C_SUBTLE)
        cur = 20 + (min(t, DURATION) / DURATION) * 766
        polyline(ax, [(20, TL_Y), (cur, TL_Y)], C_SELF, lw=1.4, z=2)

    # ---------- 末帧信息卡 ----------
    if t >= FREEZE_AT:
        card_x0, card_y0, card_x1, card_y1 = 600.0, 166.0, 786.0, 250.0
        rbox(ax, card_x0 + 1.6, card_y0 - 1.8, card_x1 - card_x0, card_y1 - card_y0, "#0b1020", ec="#0b1020", lw=0, r=5, alpha=0.055, z=7)
        rbox(ax, card_x0, card_y0, card_x1 - card_x0, card_y1 - card_y0, C_WHITE, ec=C_SELF, lw=1.0, r=5, z=8, alpha=0.97)
        label(ax, card_x0 + 14, card_y1 - 18, "this batch", size=6.8, color=C_SUBTLE, z=9)
        label(ax, card_x0 + 14, card_y1 - 38, f"TTFT P50 {TTFT_P50} ms", size=9.0, color=C_INK, weight="bold", z=9)
        label(ax, card_x0 + 14, card_y0 + 14, f"-{GAIN_PCT} vs native", size=8.5, color=C_SELF, weight="bold", z=9)


# ---------------------------------------------------------------- 渲染


def render(scene: Scene, out_dir: str, n_frames: int, fps: float, duration: float, dpi: int):
    frames_dir = os.path.join(out_dir, "frames")
    if os.path.isdir(frames_dir):
        shutil.rmtree(frames_dir)
    os.makedirs(frames_dir, exist_ok=True)

    fig = plt.figure(figsize=(W / 100.0, H / 100.0), dpi=dpi)
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_facecolor(C_WHITE)

    for i in range(n_frames):
        t = min(i / fps, duration)
        ax.clear()
        ax.set_facecolor(C_WHITE)
        draw_frame(ax, scene, t)
        fig.savefig(os.path.join(frames_dir, f"f{i:04d}.png"), dpi=dpi, facecolor=C_WHITE)
    plt.close(fig)
    return frames_dir


def encode(frames_dir: str, out_dir: str, fps: float, name: str):
    gif = os.path.join(out_dir, f"{name}.gif")
    subprocess.run(
        [
            "ffmpeg", "-y", "-loglevel", "error",
            "-framerate", str(fps),
            "-i", os.path.join(frames_dir, "f%04d.png"),
            "-vf",
            "split[a][b];[a]palettegen=stats_mode=diff:max_colors=200[p];"
            "[b][p]paletteuse=dither=bayer:bayer_scale=3:diff_mode=rectangle",
            "-loop", "0", gif,
        ],
        check=True,
    )
    webm = os.path.join(out_dir, f"{name}.webm")
    subprocess.run(
        [
            "ffmpeg", "-y", "-loglevel", "error",
            "-framerate", str(fps),
            "-i", os.path.join(frames_dir, "f%04d.png"),
            "-c:v", "libvpx-vp9", "-b:v", "0", "-crf", "32", "-pix_fmt", "yuv420p",
            webm,
        ],
        check=True,
    )
    return gif, webm


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", default=os.path.expanduser("~/Downloads/kvferry-gifbuild"))
    ap.add_argument("--duration", type=float, default=DURATION)
    ap.add_argument("--fps", type=float, default=15.0)
    ap.add_argument("--dpi", type=int, default=150)
    ap.add_argument("--preview", action="store_true", help="试片：4 秒 800x500 10fps")
    ap.add_argument("--frames-only", action="store_true")
    args = ap.parse_args()

    if args.preview:
        args.duration = 4.0
        args.fps = 10.0
        args.dpi = 100

    os.makedirs(args.out_dir, exist_ok=True)
    scene = build_scene()
    n = int(round(args.duration * args.fps))
    frames = render(scene, args.out_dir, n, args.fps, args.duration, args.dpi)
    print(f"frames: {n} -> {frames}")

    if not args.frames_only:
        gif, webm = encode(frames, args.out_dir, args.fps, "kvferry-flow")
        for p in (gif, webm):
            print(f"{p}  {os.path.getsize(p) / 1024 / 1024:.2f} MB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
