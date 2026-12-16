#!/usr/bin/env python3
"""KVFerry 标题区动画：一条请求走完 KV 块的完整生命周期。

画面是一张链路图，不是分层平铺：八个组件用线段连成控制链与数据链——
控制链 Gateway → Decision service → P cluster → D cluster，数据链
P cluster ↓ Transmission engine ↓ Local block storage → Remote block storage。

每个组件框里画出它内部真正在做的事：网关有会话表与路由扇出，决策服务
有三条决策时机与两笔账的算式，代价表有 T1–T4 四行价格，P/D 集群有
HBM 与 KV 池，传输引擎有队列与两条数据通路，两个存储有段文件格位。

叙事是同一个会话的两次请求：第一次进来时块还没算，六段全部重算，算完
写进本地存储，其中一段被逐出沉到远层、一段直接丢弃；第二次进来时决策
服务判命中，五段从近层与远层取回、一段缺失原地重算，装配好的 KV 交给
decode 集群出 token。取回是复制：存储里的原件留在原位，取回的副本进
HBM。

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

# 组件内部小件的语义色
C_CHIP = "#ffffff"      # 内部小格底色
C_CHIP_EDGE = C_AXIS
C_FILL_P = "#f0e4f8"    # 决策服务内部：命中候选
C_FILL_HIT = "#d8c2ea"  # 决策服务内部：命中的块
C_FILL_MISS = "#e8e2ee"  # 决策服务内部：缺失的块
C_FILL_T = "#e2f1ee"    # 代价表内部：价格行
C_FILL_T_HOT = "#cdeae4"  # 代价表内部：本次查到的行
C_FILL_Q = "#e3edf7"    # 传输引擎内部：队列条目
C_FILL_BUSY = "#dce9f7"  # 决策服务内部：正在算的块
C_FILL_TAKEN = "#b98ddb"  # 决策服务内部：已取回的块

FONT = "Noto Sans"

W, H = 800.0, 500.0

# 组件框：(x0, y0, x1, y1)
BOX = {
    "gateway": (16.0, 320.0, 192.0, 388.0),
    "decision": (16.0, 200.0, 192.0, 308.0),
    "cost": (16.0, 100.0, 192.0, 188.0),
    "pcluster": (346.0, 258.0, 526.0, 392.0),
    "dcluster": (596.0, 258.0, 786.0, 392.0),
    "te": (346.0, 176.0, 526.0, 244.0),
    "local": (346.0, 92.0, 526.0, 162.0),
    "remote": (596.0, 92.0, 786.0, 162.0),
}

# 请求进入网关的竖直走廊：留出这条通道，网关内部内容从 x=48 起排。
GATEWAY_LANE_X = 30.0

# 图例与说明卡：左列与数据面之间的空档。
NOTE_CARD = (196.0, 100.0, 338.0, 244.0)

HUD_Y = 404.0
TL_Y = 26.0

# P cluster 内部
P_TRACK_Y = 300.0
P_TRACK_H = 24.0
P_HBM_Y = 340.0
P_HBM_H = 20.0
SEG_N = 6

# D cluster 内部
D_KV_Y = 300.0
D_KV_H = 24.0
D_TOK_Y = 344.0

# 存储框内格子行
CELL_Y = 126.0
CELL_H = 13.0

# 传输引擎内的水平通道：写入走上面一条，取回走下面一条
TE_LANE = 194.0

# 速度（逻辑像素/秒）。远端路径长且慢，明显慢于本地。
SPEED_LOCAL = 370.0
SPEED_REMOTE = 240.0

DURATION = 20.0
FREEZE_AT = 19.4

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
    (16.4, 20.0, "non-contiguous hit"),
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
    bit_log: dict = field(default_factory=dict)    # (rid, seg) -> [(t_start, t_end, state)]
    local_cells: dict = field(default_factory=dict)  # seg -> (t_on, t_off)
    remote_cells: dict = field(default_factory=dict)
    tokens: list = field(default_factory=list)   # (t0, t1)
    kv_events: list = field(default_factory=list)  # (t0, t1, "fill"/"clear")
    cost_pulse: list = field(default_factory=list)  # (t0, t1)


def add_bit(sc: Scene, rid: int, seg: int, t0: float, t1: float, state: str):
    """记一条逐块命中位图的状态变化。

    state 取值：idle 本轮不用、hit 在某一层里命中、taken 已取回、
    miss 这一块没有、busy 正在重算、ready 在位但本轮不取、gone 已被丢弃。
    """
    sc.bit_log.setdefault((rid, seg), []).append((t0, t1, state))


def bitmap_state(sc: Scene, seg: int, t: float) -> str:
    """当前请求在时刻 t 看到的这一块的状态。"""
    rid = 0
    for r in sc.reqs:
        if r.t_arrive <= t:
            rid = r.rid
    if rid == 0:
        return "idle"
    best = None
    for (r_id, s), entries in sc.bit_log.items():
        if s != seg or r_id != rid:
            continue
        for t0, _t1, state in entries:
            if t0 <= t and (best is None or t0 > best[0]):
                best = (t0, state)
    return best[1] if best else "idle"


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
        add_bit(sc, 1, s, t_start, t_end, "busy")

    # 四段留在本地存储
    for s in SEG_LOCAL:
        t_start = prefill_t0 + s * seg_step
        t_end = t_start + seg_step
        path = path_to_local(s)
        dur = path_len(path) / SPEED_LOCAL
        sc.blocks.append(Block(100 + s, "write", t_end, t_end + dur, path, C_SELF, seg=s))
        # 写完就一直留在本地存储：后面取回走的是复制，原件不动。
        sc.local_cells[s] = (t_end + dur, 1e9)
        sc.seg_log[(1, s)].append(("R", t_end + dur, 1e9))
        add_bit(sc, 1, s, t_end + dur, 1e9, "ready")

    # 一段沉到远端
    s = SEG_SINK
    t_end = prefill_t0 + s * seg_step + seg_step
    path = path_to_remote(s)
    dur = path_len(path) / SPEED_REMOTE
    t_local = t_end + path_len(path_to_local(s)) / SPEED_LOCAL
    sc.blocks.append(Block(200, "sink", t_end, t_end + dur, path, C_HOT, seg=s))
    # 这一段是被逐出搬走的，本地那份会没，远端那份留到结束。
    sc.local_cells[s] = (t_local, t_end + dur)
    sc.remote_cells[s] = (t_end + dur, 1e9)
    sc.seg_log[(1, s)].append(("R", t_local, t_end + dur))
    sc.seg_log[(1, s)].append(("X", t_end + dur, 1e9))
    add_bit(sc, 1, s, t_local, 1e9, "ready")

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
    add_bit(sc, 1, s, t_end, 1e9, "gone")

    # 第一轮装配好的 KV 交给 D 集群出 token
    sc.kv_events.append((7.6, 8.1, "fill"))
    sc.tokens.append((8.2, 9.0))

    # ---------------- 第二次请求：命中，取回复用 ----------------
    # 取回是复制：存储里的原件留在原位，副本搬到 HBM。
    # 所以 local_cells / remote_cells 的 off 时间取「副本出发」而非「原件消失」。
    r2 = Req(rid=2, t_arrive=9.4, t_decide=10.4, t_at_p=11.0, t_done=14.8, action="fetch")
    sc.reqs.append(r2)
    sc.cost_pulse.append((10.4, 11.2))

    # 位图：四段在近层命中，一段在远层命中，一段缺失
    for s in SEG_LOCAL:
        add_bit(sc, 2, s, r2.t_arrive, 1e9, "hit")
    add_bit(sc, 2, SEG_SINK, r2.t_arrive, 1e9, "hit")
    add_bit(sc, 2, SEG_DISCARD, r2.t_arrive, 13.9, "miss")

    # 四段从本地存储取回（快）。取回是复制：存储里的原件留在原位。
    for k, s in enumerate(SEG_LOCAL):
        t0 = 11.5 + k * 0.2
        path = path_fetch_local(s)
        dur = path_len(path) / SPEED_LOCAL
        sc.blocks.append(Block(300 + k, "fetch_local", t0, t0 + dur, path, C_SELF, seg=s))
        sc.seg_log[(2, s)] = [("S", t0, t0 + dur)]
        add_bit(sc, 2, s, t0, 1e9, "taken")

    # 一段从远端存储取回（远，路径长，明显更慢）。原件同样留在远端。
    s = SEG_SINK
    t0 = 11.7
    path = path_fetch_remote(s)
    dur = path_len(path) / SPEED_REMOTE
    sc.blocks.append(Block(400, "fetch_remote", t0, t0 + dur, path, C_HOT, seg=s))
    sc.seg_log[(2, s)] = [("S", t0, t0 + dur)]
    add_bit(sc, 2, s, t0, 1e9, "taken")

    # 缺失的一段原地重算
    s = SEG_DISCARD
    sc.seg_log[(2, s)] = [("C", 13.9, 14.7), ("R", 14.7, 1e9)]
    add_bit(sc, 2, s, 13.9, 14.7, "busy")
    add_bit(sc, 2, s, 14.7, 1e9, "ready")

    # 第二轮装配好的 KV 交给 D 集群出 token
    sc.kv_events.append((14.8, 14.9, "clear"))
    sc.kv_events.append((14.9, 15.4, "fill"))
    sc.tokens.append((15.4, 16.2))

    # ---------------- 非连续命中 ----------------
    # 段 3 缺失，段 4/5 仍在近层：命中位图不再连续，段 3 之后逐块判定，
    # 而不是整段截断。这是 KVFerry 与引擎自带前缀缓存的关键差别。
    # 第三次请求只带三段进 P 集群：段 0/1 取回、段 3 重算、段 4/5 取回。
    r3 = Req(rid=3, t_arrive=17.2, t_decide=17.9, t_at_p=18.4, t_done=19.4, action="mixed")
    sc.reqs.append(r3)
    sc.cost_pulse.append((17.9, 18.4))

    # 位图：这一轮只需要后面三段。段 3 缺失，段 4/5 照样命中。
    for s in (0, 1, SEG_SINK):
        add_bit(sc, 3, s, r3.t_arrive, 1e9, "idle")
    add_bit(sc, 3, SEG_DISCARD, r3.t_arrive, 18.6, "miss")
    for s in (4, 5):
        add_bit(sc, 3, s, r3.t_arrive, 1e9, "hit")

    # 非连续命中块：段 4 与段 5 从本地复制出来（原件仍在）
    for k, s in enumerate((4, 5)):
        t0 = 18.5 + k * 0.16
        path = path_fetch_local(s)
        dur = path_len(path) / SPEED_LOCAL
        sc.blocks.append(Block(500 + k, "fetch_local", t0, t0 + dur, path, C_SUB, seg=s))
        sc.seg_log[(3, s)] = [("S", t0, t0 + dur)]
        add_bit(sc, 3, s, t0, 1e9, "taken")

    # 段 3 缺失，段 2 仍沉在远层。
    # 命中位图上段 3 先是空的（X），随后原地重算补上。
    sc.seg_log[(3, SEG_DISCARD)] = [
        ("X", 17.2, 18.6),
        ("C", 18.6, 19.1),
        ("R", 19.1, 1e9),
    ]
    add_bit(sc, 3, SEG_DISCARD, 18.6, 19.1, "busy")
    add_bit(sc, 3, SEG_DISCARD, 19.1, 1e9, "ready")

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


def polyline(ax, pts, color, lw=1.0, z=3, ls="-", alpha=1.0):
    if len(pts) < 2:
        return
    ax.plot(
        [p[0] for p in pts],
        [p[1] for p in pts],
        color=color,
        lw=lw,
        zorder=z,
        linestyle=ls,
        alpha=alpha,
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


def card(ax, key, title, face, edge, size=8.0, z=2, alpha=1.0, title_dy=13.0):
    x0, y0, x1, y1 = BOX[key]
    rbox(ax, x0 + 1.6, y0 - 1.8, x1 - x0, y1 - y0, "#0b1020", ec="#0b1020", lw=0, r=5, alpha=0.055, z=z - 1)
    rbox(ax, x0, y0, x1 - x0, y1 - y0, face, ec=edge, lw=0.8, r=5, z=z, alpha=alpha)
    label(ax, x0 + 10, y1 - title_dy, title, size=size, color=C_INK, weight="bold", z=z + 1, alpha=alpha)


def sub_label(ax, x, y, text, size=5.6, color=C_SUBTLE, ha="left", weight="normal", z=4, alpha=1.0):
    """组件框内的小标题。"""
    label(ax, x, y, text, size=size, color=color, ha=ha, weight=weight, z=z, alpha=alpha)


def mini_bar(ax, x, y, w, h, frac, color, z=4, alpha=1.0):
    """一条小进度条：底槽加填充。"""
    rbox(ax, x, y, w, h, C_GRID, ec=C_CHIP_EDGE, lw=0.4, r=1.2, z=z, alpha=alpha)
    if frac > 0:
        rbox(ax, x, y, max(w * frac, 1.2), h, color, ec=color, lw=0, r=1.2, z=z + 1, alpha=alpha)


def draw_note_card(ax, sc: Scene, t: float, z: int, alpha: float):
    """左列与数据面之间的说明卡：图例，加上非连续命中的说明。"""
    x0, y0, x1, y1 = NOTE_CARD
    rbox(ax, x0 + 1.6, y0 - 1.8, x1 - x0, y1 - y0, "#0b1020", ec="#0b1020", lw=0, r=5, alpha=0.05, z=z)
    rbox(ax, x0, y0, x1 - x0, y1 - y0, C_WHITE, ec=C_AXIS, lw=0.8, r=5, z=z + 1, alpha=alpha)
    label(ax, x0 + 12, y1 - 12, "legend", size=6.4, color=C_INK, weight="bold",
          z=z + 2, alpha=alpha)

    items = (
        (C_SUB, "block copied out of a tier"),
        (C_HOT, "far tier / evicted"),
        (C_COOL, "prefill compute"),
        (C_GRID, "not resident"),
        (C_SELF, "request and control"),
    )
    for i, (col, txt) in enumerate(items):
        yy = y1 - 26 - i * 11.0
        rbox(ax, x0 + 12, yy - 3.0, 12, 6.0, col, ec=C_CHIP_EDGE, lw=0.5, r=1.2,
             z=z + 2, alpha=alpha)
        label(ax, x0 + 30, yy, txt, size=5.4, color=C_SUBTLE, va="center",
              z=z + 2, alpha=alpha)

    # 非连续命中：命中位图中间缺了一块，后面几块照样取
    if t < 16.4:
        return
    a_nc = min(1.0, (t - 16.4) / 0.6)
    polyline(ax, [(x0 + 12, y1 - 84), (x1 - 12, y1 - 84)], C_AXIS, lw=0.8, z=z + 2, alpha=alpha)
    label(ax, x0 + 12, y1 - 94, "non-contiguous hit", size=6.6, color=C_SELF,
          weight="bold", z=z + 2, alpha=a_nc)
    label(ax, x0 + 12, y1 - 106, "block 3 is gone from the near tier,",
          size=5.4, color=C_SUBTLE, va="center", z=z + 2, alpha=a_nc)
    label(ax, x0 + 12, y1 - 117, "blocks 4 and 5 are still reused.",
          size=5.4, color=C_SUBTLE, va="center", z=z + 2, alpha=a_nc)

    # 一条示意用的命中位图
    for s in range(SEG_N):
        bx = x0 + 12 + s * 14.0
        if s == SEG_DISCARD:
            fc, ec = C_FILL_MISS, C_CHIP_EDGE
        elif s in (4, 5):
            fc, ec = C_FILL_TAKEN, C_SELF
        else:
            fc, ec = C_CHIP, C_CHIP_EDGE
        rbox(ax, bx, y0 + 14, 11, 8.0, fc, ec=ec, lw=0.5, r=1.2, z=z + 2, alpha=a_nc)
        if s == SEG_DISCARD:
            polyline(ax, [(bx + 3.0, y0 + 16.0), (bx + 8.0, y0 + 20.0)],
                     desat(C_BASE, 0.1), lw=0.9, z=z + 3, alpha=a_nc)
            polyline(ax, [(bx + 3.0, y0 + 20.0), (bx + 8.0, y0 + 16.0)],
                     desat(C_BASE, 0.1), lw=0.9, z=z + 3, alpha=a_nc)


def draw_gateway_inner(ax, sc: Scene, t: float, z: int, alpha: float):
    """网关内部：会话表，每个会话扇出到三个副本。"""
    x0, y0, x1, y1 = BOX["gateway"]
    ix = 48.0
    iw = x1 - ix - 12.0

    sub_label(ax, ix, y1 - 26, "session", size=5.2, z=z + 1, alpha=alpha)
    sub_label(ax, ix + 62, y1 - 26, "replicas", size=5.2, z=z + 1, alpha=alpha)

    # 三个会话槽，当前活跃的那个高亮
    active = 0 if t < 9.0 else (1 if t < 17.0 else 2)
    for i in range(3):
        sy = y1 - 40 - i * 9.0
        act = i == active
        fc = C_FILL_HIT if act else C_CHIP
        rbox(ax, ix, sy, 44, 7.0, fc, ec=C_SELF if act else C_CHIP_EDGE,
             lw=0.7 if act else 0.4, r=1.5, z=z + 1, alpha=alpha)
        label(ax, ix + 3.5, sy + 3.5, f"req-{i + 1}", size=4.6,
              color=C_SELF if act else C_SUBTLE, va="center",
              weight="bold" if act else "normal", z=z + 2, alpha=alpha)

        # 扇出到三个副本
        for j in range(3):
            dx = ix + 62 + j * 15.0
            rbox(ax, ix + 46, sy + 3.0, 12, 1.2, C_CHIP_EDGE, ec=C_CHIP_EDGE,
                 lw=0, r=0.6, z=z + 1, alpha=alpha)
            hot = act and j == 0
            fc = C_FILL_HIT if hot else C_CHIP
            rbox(ax, dx, sy + 0.8, 9, 5.4, fc, ec=C_SELF if hot else C_CHIP_EDGE,
                 lw=0.7 if hot else 0.4, r=1.4, z=z + 1, alpha=alpha)


def draw_decision_inner(ax, sc: Scene, t: float, z: int, alpha: float):
    """决策服务内部：三条决策时机 + 逐块命中位图 + 两笔账。"""
    x0, y0, x1, y1 = BOX["decision"]
    ix = x0 + 9
    iw = x1 - x0 - 18

    # 上部：三条决策时机，当前触发的那条高亮
    for i, nm in enumerate(("arrival", "eviction", "reactivate")):
        my = y1 - 29 - i * 10.0
        # 第一次与第二次请求走 arrival；eviction 在中段亮起
        hot = (i == 0 and (0.4 <= t <= 1.7 or 9.4 <= t <= 10.5 or 17.2 <= t <= 18.0)) or (
            i == 1 and 5.0 <= t <= 6.4
        )
        fc = C_FILL_HIT if hot else C_CHIP
        tw = 100.0
        rbox(ax, ix, my, tw, 7.4, fc, ec=C_SELF if hot else C_CHIP_EDGE,
             lw=0.7 if hot else 0.4, r=1.5, z=z + 1, alpha=alpha)
        label(ax, ix + 3, my + 3.7, nm, size=4.5, color=C_SELF if hot else C_SUBTLE,
              va="center", weight="bold" if hot else "normal", z=z + 2, alpha=alpha)
        # 右侧标出这一条的作用
        note = ("miss / hit" if i == 0 else ("write back" if i == 1 else "reuse"))
        label(ax, ix + tw - 3, my + 3.7, note, size=4.2, color=C_SUBTLE,
              va="center", ha="right", z=z + 2, alpha=alpha)

    # 中部：逐块位图——当前请求里每一块处在什么状态
    sub_label(ax, ix, y1 - 60, "per-block bitmap", size=5.2, z=z + 1, alpha=alpha)
    bw = (iw - 5) / SEG_N
    for s in range(SEG_N):
        bx = ix + s * bw
        state = bitmap_state(sc, s, t)
        fc = {
            "idle": C_CHIP,
            "hit": C_FILL_HIT,
            "taken": C_FILL_TAKEN,
            "miss": C_FILL_MISS,
            "gone": C_FILL_MISS,
            "busy": C_FILL_BUSY,
            "ready": C_FILL_P,
        }.get(state, C_CHIP)
        ec = C_SELF if state == "taken" else C_CHIP_EDGE
        rbox(ax, bx + 0.6, y1 - 76, bw - 1.2, 8.0, fc, ec=ec,
             lw=0.7 if state == "taken" else 0.4, r=1.2, z=z + 1, alpha=alpha)
        if state in ("miss", "gone"):
            cx = bx + bw / 2
            cy = y1 - 72
            polyline(ax, [(cx - 3.0, cy - 2.6), (cx + 3.0, cy + 2.6)],
                     desat(C_BASE, 0.1), lw=1.0, z=z + 2)
            polyline(ax, [(cx - 3.0, cy + 2.6), (cx + 3.0, cy - 2.6)],
                     desat(C_BASE, 0.1), lw=1.0, z=z + 2)

    # 下部：两笔账
    sub_label(ax, ix, y0 + 22, "two accounts", size=5.2, z=z + 1, alpha=alpha)
    frac = 0.0
    for (t0, t1) in sc.cost_pulse:
        if t0 <= t <= t1:
            frac = (t - t0) / max(t1 - t0, 1e-6)
    for i, (nm, col) in enumerate((("fetch", C_SUB), ("recompute", C_COOL))):
        bx = ix + (0.0 if i == 0 else 50.0)
        bw2 = 46.0 if i == 0 else 62.0
        rbox(ax, bx, y0 + 4, bw2, 9.0, C_CHIP, ec=C_CHIP_EDGE, lw=0.4, r=1.5, z=z + 1, alpha=alpha)
        label(ax, bx + 3, y0 + 8.5, nm, size=4.5, color=col, va="center",
              weight="bold", z=z + 2, alpha=alpha)
        # 账值条：正在做决策时涨起来
        if frac > 0:
            mini_bar(ax, bx + bw2 - 22, y0 + 7.2, 18, 2.6, frac, col, z=z + 2, alpha=alpha)


def draw_cost_inner(ax, sc: Scene, t: float, z: int, alpha: float):
    """代价表内部：T1–T4 四行价格，查询时命中的行亮起。"""
    x0, y0, x1, y1 = BOX["cost"]
    ix = x0 + 9
    iw = x1 - x0 - 18
    rows = (("T1", "fetch bw"), ("T2", "recompute"), ("T3", "interference"), ("T4", "overhead"))
    hot_row = False
    for (t0, t1) in sc.cost_pulse:
        if t0 <= t <= t1:
            hot_row = True
    for i, (tid, nm) in enumerate(rows):
        ry = y1 - 32 - i * 10.5
        hot = hot_row and i in (0, 1)
        fc = C_FILL_T_HOT if hot else C_FILL_T
        rbox(ax, ix, ry, iw, 8.6, fc, ec=C_SELF if hot else C_CHIP_EDGE,
             lw=0.7 if hot else 0.4, r=1.5, z=z + 1, alpha=alpha)
        label(ax, ix + 3, ry + 4.3, tid, size=4.6, color=C_SELF if hot else C_SUBTLE,
              va="center", weight="bold", z=z + 2, alpha=alpha)
        label(ax, ix + 16, ry + 4.3, nm, size=4.4, color=C_SUBTLE, va="center", z=z + 2, alpha=alpha)
        # 价格条：长度代表该行的量级
        lens = (0.82, 0.55, 0.38, 0.18)
        mini_bar(ax, ix + iw - 34, ry + 3.0, 30, 2.6, lens[i], C_SELF if hot else "#9fb3c8",
                 z=z + 2, alpha=alpha)
    sub_label(ax, ix, y0 + 12, "bound to this machine", size=5.2, z=z + 1, alpha=alpha)


def draw_te_inner(ax, sc: Scene, t: float, z: int, alpha: float):
    """传输引擎内部：优先级队列 + 两条数据通路。"""
    x0, y0, x1, y1 = BOX["te"]
    ix = x0 + 9
    iw = x1 - x0 - 18

    # 队列：按优先级排的几条，条数随在途块数变化
    inflight = sum(1 for b in sc.blocks if b.t0 <= t <= b.t1)
    n = min(6, inflight + 1)
    qw = (iw - 10) / 6.0
    for i in range(6):
        qx = ix + i * qw
        on = i < n
        fc = C_FILL_Q if on else C_CHIP
        rbox(ax, qx + 0.8, y1 - 33, qw - 2.4, 7.4, fc,
             ec=C_SELF if on else C_CHIP_EDGE, lw=0.6 if on else 0.4, r=1.4, z=z + 1, alpha=alpha)

    # 两条数据通路
    for i, (nm, col) in enumerate((("TCP", "#2f7fb5"), ("RDMA", C_HOT))):
        px = ix + i * (iw / 2.0)
        rbox(ax, px + 1, y1 - 47, iw / 2.0 - 4, 9, C_CHIP, ec=col, lw=0.8, r=1.6, z=z + 1, alpha=alpha)
        label(ax, px + iw / 4.0, y1 - 42.5, nm, size=4.8, color=col, ha="center",
              va="center", weight="bold", z=z + 2, alpha=alpha)

    # 搬运计数：在途块数
    sub_label(ax, ix, y0 + 9, "in flight", size=5.2, z=z + 1, alpha=alpha)
    label(ax, ix + 38, y0 + 9, str(inflight), size=6.2, color=C_INK,
          weight="bold", z=z + 2, alpha=alpha)


def draw_store_inner(ax, sc: Scene, t: float, key: str, cells: dict, z: int, alpha: float):
    """存储内部：段文件格位上方的索引计数。"""
    x0, y0, x1, y1 = BOX[key]
    on = sum(1 for i in cells if cells[i][0] <= t < cells[i][1])
    sub_label(ax, x0 + 10, y1 - 46, "segment files", size=5.2, color=C_SUBTLE, z=z + 1, alpha=alpha)
    label(ax, x1 - 10, y1 - 46, f"{on} block" + ("s" if on != 1 else ""), size=5.4, color=C_SUBTLE,
          ha="right", weight="bold", z=z + 1, alpha=alpha)


def draw_pcluster_inner(ax, sc: Scene, t: float, z: int, alpha: float):
    """P cluster 内部：HBM 行 + 算过与否的 track 行。"""
    x0, y0, x1, y1 = BOX["pcluster"]
    sub_label(ax, x0 + 10, P_HBM_Y + P_HBM_H + 4, "HBM", size=5.4, color=C_SUBTLE, z=z + 1, alpha=alpha)
    sub_label(ax, x0 + 10, P_TRACK_Y - 4, "prefill", size=5.4, color=C_SUBTLE, z=z + 1, alpha=alpha)


def draw_dcluster_inner(ax, sc: Scene, t: float, z: int, alpha: float):
    """D cluster 内部：KV 池行 + token 行。"""
    x0, y0, x1, y1 = BOX["dcluster"]
    sub_label(ax, x0 + 10, D_TOK_Y + 11 + 3, "tokens", size=5.4, color=C_SUBTLE, z=z + 1, alpha=alpha)
    sub_label(ax, x0 + 10, D_KV_Y + D_KV_H + 3, "KV pool", size=5.4, color=C_SUBTLE, z=z + 1, alpha=alpha)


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
    reused = {
        b.seg
        for b in sc.blocks
        if b.kind in ("fetch_local", "fetch_remote") and b.t1 <= t and b.seg >= 0
    }
    return inflight, queued, len(reused)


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
    link(ax, [(GATEWAY_LANE_X, gy0), (GATEWAY_LANE_X, dy1)], desat(C_SELF, 0.25), lw=1.0, z=1)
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
    card(ax, "local", "Local block storage", FACE_STORE, EDGE_STORE, z=2, alpha=fade, title_dy=58.0)
    card(ax, "remote", "Remote block storage", FACE_STORE, EDGE_STORE, z=2, alpha=fade, title_dy=58.0)

    # ---------- 组件内部细节 ----------
    draw_note_card(ax, sc, t, z=3, alpha=fade)
    draw_gateway_inner(ax, sc, t, z=3, alpha=fade)
    draw_decision_inner(ax, sc, t, z=3, alpha=fade)
    draw_cost_inner(ax, sc, t, z=3, alpha=fade)
    draw_te_inner(ax, sc, t, z=3, alpha=fade)
    draw_store_inner(ax, sc, t, "local", sc.local_cells, z=3, alpha=fade)
    draw_store_inner(ax, sc, t, "remote", sc.remote_cells, z=3, alpha=fade)
    draw_pcluster_inner(ax, sc, t, z=3, alpha=fade)
    draw_dcluster_inner(ax, sc, t, z=3, alpha=fade)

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

    # ---------- 非连续命中标注 ----------
    # 命中位图出现缺口时，在缺口下方点出「这一块没有」。
    if 17.0 <= t <= 19.0:
        alpha_nc = min(1.0, (t - 17.0) / 0.4)
        if t > 18.8:
            alpha_nc = max(0.0, 1.0 - (t - 18.8) / 0.2)
        gap_a, gap_b = seg_x(SEG_DISCARD) - seg_w / 2, seg_x(SEG_DISCARD) + seg_w / 2
        ky = P_TRACK_Y - 13
        polyline(ax, [(gap_a, ky), (gap_b, ky)], C_SELF, lw=1.2, ls=(0, (2.5, 2.0)), z=6, alpha=alpha_nc)
        polyline(ax, [(gap_a, ky), (gap_a, ky + 4)], C_SELF, lw=1.0, z=6, alpha=alpha_nc)
        polyline(ax, [(gap_b, ky), (gap_b, ky + 4)], C_SELF, lw=1.0, z=6, alpha=alpha_nc)
        label(
            ax,
            (gap_a + gap_b) / 2,
            ky - 8,
            "this block is gone",
            size=5.4,
            color=C_SELF,
            ha="center",
            weight="bold",
            z=7,
            alpha=alpha_nc,
        )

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

    # ---------- 取回是复制：原件留在格位，副本在往外搬 ----------
    for b in moving:
        if b.kind not in ("fetch_local", "fetch_remote") or b.seg < 0:
            continue
        key = "local" if b.kind == "fetch_local" else "remote"
        cells = sc.local_cells if key == "local" else sc.remote_cells
        if b.seg not in cells:
            continue
        cx = store_cell_x(key, b.seg)
        rbox(ax, cx - 10, CELL_Y - 3, 20, CELL_H + 6, "none", ec=C_SUB, lw=0.9, r=3, z=6)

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
            pts = [(8.0, 356.0), (GATEWAY_LANE_X, 356.0), (GATEWAY_LANE_X, dy1 + 6.0)]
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
                txt, bc, tw, ts = "recompute", C_COOL, 50.0, 6.2
            elif r.action == "mixed":
                txt, bc, tw, ts = "fetch+recompute", C_SELF, 68.0, 5.2
            else:
                txt, bc, tw, ts = "fetch", C_SUB, 34.0, 6.4
            if not hot:
                bc = desat(bc)
            bx0 = dx1 - 4 - tw
            rbox(ax, bx0, dy1 - 27, tw, 17, C_WHITE, ec=bc, lw=1.0, r=3, z=7)
            label(ax, bx0 + tw / 2, dy1 - 18.5, txt, size=ts, color=bc, ha="center",
                  weight="bold", z=8)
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
    label(ax, 786.0, HUD_Y + 9, "one session, three requests", size=6.5, color=C_SUBTLE, ha="right")

    # ---------- 时间轴 ----------
    if t >= 1.4:
        polyline(ax, [(20, TL_Y), (786, TL_Y)], C_AXIS, lw=0.8, z=1)
        for a, _b, nm in ACTS:
            x = 20 + (a / DURATION) * 766
            polyline(ax, [(x, TL_Y - 3.5), (x, TL_Y + 3.5)], C_AXIS, lw=0.9, z=1)
            label(ax, x + 4, TL_Y - 9, nm, size=6.0, color=C_SUBTLE)
        cur = 20 + (min(t, DURATION) / DURATION) * 766
        polyline(ax, [(20, TL_Y), (cur, TL_Y)], C_SELF, lw=1.4, z=2)

    # ---------- 末帧状态条 ----------
    # 不放性能对比框：画面讲机制，成绩在 README 的结果节。
    if t >= FREEZE_AT:
        bx0, by0, bx1, by1 = 596.0, 166.0, 786.0, 250.0
        rbox(ax, bx0 + 1.6, by0 - 1.8, bx1 - bx0, by1 - by0, "#0b1020", ec="#0b1020", lw=0, r=5, alpha=0.055, z=7)
        rbox(ax, bx0, by0, bx1 - bx0, by1 - by0, C_WHITE, ec=C_SELF, lw=1.0, r=5, z=8, alpha=0.97)
        label(ax, bx0 + 14, by1 - 18, "third request", size=6.8, color=C_SUBTLE, z=9)
        label(ax, bx0 + 14, by1 - 34, "2 reused, 1 recomputed", size=8.2, color=C_INK, weight="bold", z=9)
        # 三个小格：近层取回、原地重算、远层没动
        tags = (("near tier", C_SUB), ("recompute", C_COOL), ("far tier", C_HOT))
        tw = 52.0
        for i, (txt, col) in enumerate(tags):
            x = bx0 + 14 + i * (tw + 4)
            rbox(ax, x, by0 + 12, tw, 17, C_WHITE, ec=col, lw=1.0, r=3, z=9)
            label(ax, x + tw / 2, by0 + 20.5, txt, size=6.4, color=col, ha="center", weight="bold", z=10)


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
