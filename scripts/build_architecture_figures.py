#!/usr/bin/env python3
"""生成 KVFerry 架构总览图（英文与中文两版）。

画法参考 TrainCache 的架构图：手写 SVG，不经过任何排版工具，浏览器与
GitHub 直接打开就是最终效果。版式要点：

- 宽幅画布，左上角标题加一行说明
- 四个分区，各有一个主色与浅底色
- 分区内是白色卡片：图标、标题、说明文字（按卡片宽度自动折行）
- 箭头按语义配色，图例放在底部
- 两种语言共用一套版式，只有文案不同

用法：
    python3 scripts/build_architecture_figures.py
    python3 scripts/build_architecture_figures.py --out-dir <dir>
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys

# ---------------------------------------------------------------- 画布与配色

W = 1800.0
MARGIN = 25.0
GAP = 18.0
PANEL_W = 424.0
TITLE_Y = 92.0

INK = "#0F172A"
BODY = "#475569"
MUTED = "#64748B"
LINE = "#CBD5E1"

BLUE = "#2563EB"
PURPLE = "#7C3AED"
ORANGE = "#EA580C"
GREEN = "#059669"
GREY = "#64748B"

FONT_STACK = "'Noto Sans CJK SC','PingFang SC','Microsoft YaHei','Inter',Arial,sans-serif"


def esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


# ---------------------------------------------------------------- 文字度量与折行

def text_width(s: str, size: float) -> float:
    """估算一段文字的像素宽度：中文按一个字宽，英文按半个字宽。"""
    w = 0.0
    for ch in s:
        w += (1.0 if ord(ch) > 0x2E80 else 0.52) * size
    return w


def wrap(s: str, size: float, max_w: float) -> list:
    """按可用宽度折行：英文优先在空格处断，中文按字断。"""
    lines = []
    cur = ""
    cur_w = 0.0
    for ch in s:
        cw = (1.0 if ord(ch) > 0x2E80 else 0.52) * size
        if cur and cur_w + cw > max_w:
            if " " in cur and ch != " ":
                idx = cur.rfind(" ")
                lines.append(cur[:idx])
                cur = cur[idx + 1:] + ch
            else:
                lines.append(cur)
                cur = ch
            cur_w = text_width(cur, size)
        else:
            cur += ch
            cur_w += cw
    if cur:
        lines.append(cur)
    return lines


# ---------------------------------------------------------------- 图标

def icon(name: str, x: float, y: float, size: float, color: str) -> str:
    """24x24 视口里的线性图标，锚点在左上角。"""
    k = size / 24.0
    head = (
        f'<g transform="translate({x:.1f},{y:.1f}) scale({k:.4f})" '
        f'fill="none" stroke="{color}" stroke-width="1.6" '
        f'stroke-linecap="round" stroke-linejoin="round">'
    )

    def p(d: str) -> str:
        return f'<path d="{d}"/>'

    def c(cx: float, cy: float, r: float) -> str:
        return f'<circle cx="{cx}" cy="{cy}" r="{r}"/>'

    if name == "gateway":
        body = p("M4 12h4") + p("M8 12C12 12 13 5 20 5") + p("M8 12h12") + p("M8 12C12 12 13 19 20 19")
        body += c(3.4, 12, 1.6) + c(20, 5, 1.6) + c(20, 12, 1.6) + c(20, 19, 1.6)
    elif name == "decision":
        body = c(12, 12, 8.2) + p("M8 12.2l2.9 3 5.2-6.2")
    elif name == "table":
        body = p("M3.5 5.5h17v13h-17z") + p("M3.5 10h17M3.5 14.5h17") + p("M10 5.5v13")
    elif name == "gauge":
        body = p("M4 17a8 8 0 1 1 16 0") + p("M12 17l4.5-5") + p("M2.8 17h18.4")
    elif name == "chip":
        body = p("M7 7h10v10H7z") + p("M10 3v4M14 3v4M10 17v4M14 17v4")
        body += p("M3 10h4M3 14h4M17 10h4M17 14h4")
    elif name == "exchange":
        body = p("M4 9h13l-3.2-3.2") + p("M20 15H7l3.2 3.2")
    elif name == "plug":
        body = p("M9 3v6M15 3v6") + p("M6 9h12v3a6 6 0 0 1-12 0z") + p("M12 18v3")
    elif name == "overlap":
        body = p("M3.5 4.5h10v10h-10z") + p("M10.5 9.5h10v10h-10z")
    elif name == "disk":
        body = p("M3.5 7.5h17v9h-17z") + p("M3.5 11.5h17") + c(15.5, 14.6, 1.1)
    elif name == "cloud":
        body = p("M7 18.5h10a4.2 4.2 0 0 0 .6-8.4A6 6 0 0 0 6 11.5a3.6 3.6 0 0 0 1 7z")
    elif name == "ruler":
        body = p("M4 7.5h9") + p("M17.5 7.5h2.5") + p("M4 12h4.5") + p("M13 12h7") + p("M4 16.5h12")
        body += c(15, 7.5, 2.1) + c(10.5, 12, 2.1) + c(18, 16.5, 2.1)
    elif name == "patch":
        body = p("M12 3l8 4.5v9L12 21l-8-4.5v-9z") + p("M12 12l8-4.5M12 12v9M12 12L4 7.5")
    elif name == "layers":
        body = p("M4 8h16M4 12h16M4 16h16") + p("M4 8l-2 2 2 2") + p("M20 16l2 2-2 2")
    elif name == "stages":
        body = p("M3 12h5") + p("M8 12l4-4v8z") + p("M12 12h5") + p("M17 12l4-4v8z")
    else:
        body = p("M4 12h16")
    return head + body + "</g>"


# ---------------------------------------------------------------- 图元

def rect(x, y, w, h, rx=8.0, fill="#FFFFFF", stroke=None, sw=1.0, extra="") -> str:
    s = f'<rect x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}" rx="{rx:.1f}" fill="{fill}"'
    if stroke:
        s += f' stroke="{stroke}" stroke-width="{sw:.1f}"'
    return s + extra + "/>"


def text(x, y, s, size=11.0, fill=BODY, weight="normal", anchor="start", cls="", extra="") -> str:
    c = f' class="{cls}"' if cls else ""
    return (
        f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size:.1f}" fill="{fill}" '
        f'font-weight="{weight}" text-anchor="{anchor}"{c}{extra}>{esc(s)}</text>'
    )


def line(x0, y0, x1, y1, color=LINE, sw=1.4, dash=None, marker=None) -> str:
    d = f' stroke-dasharray="{dash}"' if dash else ""
    m = f' marker-end="url(#{marker})"' if marker else ""
    return (
        f'<line x1="{x0:.1f}" y1="{y0:.1f}" x2="{x1:.1f}" y2="{y1:.1f}" '
        f'stroke="{color}" stroke-width="{sw:.1f}"{d}{m}/>'
    )


def poly(pts, color=LINE, sw=1.4, dash=None, marker=None) -> str:
    d = f' stroke-dasharray="{dash}"' if dash else ""
    m = f' marker-end="url(#{marker})"' if marker else ""
    pts_s = " ".join(f"{x:.1f},{y:.1f}" for x, y in pts)
    return (
        f'<polyline points="{pts_s}" fill="none" stroke="{color}" '
        f'stroke-width="{sw:.1f}"{d}{m}/>'
    )


def arrow_label(x, y, s, color, anchor="middle", size=9.5) -> str:
    """箭头标签：先铺一块白底，再写彩色文字，压在卡片上也读得清。"""
    w = text_width(s, size)
    if anchor == "middle":
        rx = x - w / 2.0 - 3.0
    elif anchor == "end":
        rx = x - w - 3.0
    else:
        rx = x + 3.0
    s_out = rect(rx, y - size * 0.9, w + 6.0, size * 1.45, rx=3.0, fill="#FFFFFF",
                 extra=' fill-opacity="0.88"')
    s_out += text(x, y, s, size=size, fill=color, anchor=anchor)
    return s_out


# ---------------------------------------------------------------- 卡片内容

PANELS = [
    {
        "no": "1",
        "color": "#4F46E5",
        "tint": "#FFFFFF",
        "title": {"en": "Control plane", "zh": "控制面"},
        "sub": {
            "en": "gateway, decision service, cost table, runtime snapshot",
            "zh": "网关、决策服务、代价表、运行时快照",
        },
        "cards": [
            {
                "id": "gateway",
                "icon": "gateway",
                "at": (0, 0),
                "span": 2,
                "title": {"en": "Gateway", "zh": "网关"},
                "lines": {
                    "en": ["forwards session_id and the policy fields, routes deterministically, no inference"],
                    "zh": ["透传 session_id 与策略字段，执行确定性路由，不做推理"],
                },
            },
            {
                "id": "decision",
                "icon": "decision",
                "at": (1, 1),
                "title": {"en": "Decision service", "zh": "决策服务"},
                "lines": {
                    "en": ["table lookup and arithmetic on the request path"],
                    "zh": ["在请求路径上查表与算术"],
                },
            },
            {
                "id": "cost",
                "icon": "table",
                "at": (0, 1),
                "title": {"en": "Cost table", "zh": "代价表"},
                "lines": {
                    "en": ["bandwidth, compute, overhead, interference"],
                    "zh": ["带宽、算力、固定开销、干扰系数"],
                },
            },
            {
                "id": "policy",
                "icon": "patch",
                "at": (0, 2),
                "title": {"en": "Session policy", "zh": "会话策略"},
                "lines": {
                    "en": ["pin, must_fetch, release", "session-level block protection"],
                    "zh": ["pin、must_fetch、release", "会话级块保护"],
                },
            },
            {
                "id": "snapshot",
                "icon": "gauge",
                "at": (1, 2),
                "title": {"en": "Runtime snapshot", "zh": "运行时快照"},
                "lines": {
                    "en": ["in-flight bandwidth, queue depth", "SM use, memory and KV watermark"],
                    "zh": ["在途带宽、队列深度", "SM 利用率、显存与 KV 水位"],
                },
            },
        ],
    },
    {
        "no": "2",
        "color": "#7C3AED",
        "tint": "#FFFFFF",
        "title": {"en": "Data plane", "zh": "数据面"},
        "sub": {
            "en": "engine replica, connector, transfer engine, overlap execution",
            "zh": "引擎副本、取回组件、传输引擎、重叠执行",
        },
        "cards": [
            {
                "id": "replica",
                "icon": "chip",
                "at": (0, 0),
                "span": 2,
                "title": {"en": "Engine replica", "zh": "引擎副本"},
                "lines": {
                    "en": ["prefill and decode, KVConnector mounted, core engine untouched"],
                    "zh": ["prefill 与 decode，挂 KVConnector，不改引擎核心"],
                },
                "nested": {
                    "icon": "plug",
                    "title": {"en": "Connector", "zh": "取回组件"},
                    "lines": {
                        "en": ["hit query answers with an async flag"],
                        "zh": ["命中查询返回异步标记"],
                    },
                },
            },
            {
                "id": "transfer",
                "icon": "exchange",
                "at": (1, 1),
                "title": {"en": "Transfer engine", "zh": "传输引擎"},
                "lines": {
                    "en": ["priority queue, block reads", "RDMA and TCP"],
                    "zh": ["优先级队列、块读", "RDMA 与 TCP"],
                },
            },
            {
                "id": "overlap",
                "icon": "overlap",
                "at": (0, 1),
                "title": {"en": "Overlap execution", "zh": "重叠执行"},
                "lines": {
                    "en": ["other requests keep computing", "while one waits for its blocks"],
                    "zh": ["一个请求等待取回时", "其余请求照常计算"],
                },
            },
            {
                "id": "assemble",
                "icon": "stages",
                "at": (0, 2),
                "span": 2,
                "title": {"en": "Assembly", "zh": "装配"},
                "lines": {
                    "en": [
                        "blocks land in HBM on a stream outside inference, then the request joins prefill and skips the hit segments"
                    ],
                    "zh": [
                        "块在推理之外的流上落进 HBM，随后请求排进 prefill 并跳过命中段"
                    ],
                },
            },
        ],
    },
    {
        "no": "3",
        "color": "#EA580C",
        "tint": "#FFFFFF",
        "title": {"en": "Storage", "zh": "存储面"},
        "sub": {
            "en": "local node on the host, far node on separate machines",
            "zh": "本地节点与副本同机，远端节点独立部署",
        },
        "cards": [
            {
                "id": "local",
                "icon": "disk",
                "at": (0, 0),
                "span": 2,
                "title": {"en": "Local block storage", "zh": "本地块存储"},
                "lines": {
                    "en": ["segment files on disk, read and write by block, serves local hits"],
                    "zh": ["段文件落盘，按块读写，服务本地命中"],
                },
            },
            {
                "id": "remote",
                "icon": "cloud",
                "at": (0, 1),
                "title": {"en": "Remote block storage", "zh": "远端块存储"},
                "lines": {
                    "en": ["consistent hash ring over far nodes"],
                    "zh": ["远端节点组成一致性哈希环"],
                },
            },
            {
                "id": "tiering",
                "icon": "layers",
                "at": (1, 1),
                "title": {"en": "Tiering", "zh": "层级沉降"},
                "lines": {
                    "en": ["one retention call, then LRU"],
                    "zh": ["保留决策定一次去向，之后按 LRU"],
                },
            },
            {
                "id": "index",
                "icon": "gauge",
                "at": (0, 2),
                "span": 2,
                "title": {"en": "Block index and heartbeat", "zh": "块索引与心跳"},
                "lines": {
                    "en": [
                        "storage nodes report block inventory and heartbeats; the decision service keeps the index and the KV form index in one process"
                    ],
                    "zh": [
                        "存储节点上报块清单与心跳，决策服务把块索引与 KV 形态索引放在同一进程"
                    ],
                },
            },
        ],
    },
    {
        "no": "4",
        "color": "#059669",
        "tint": "#FFFFFF",
        "title": {"en": "Offline and fallback", "zh": "离线与降级"},
        "sub": {
            "en": "calibrator, upstream patch, degradation path",
            "zh": "标定工具、上游改动、降级路径",
        },
        "cards": [
            {
                "id": "calibrator",
                "icon": "ruler",
                "at": (0, 0),
                "title": {"en": "Calibrator", "zh": "标定工具"},
                "lines": {
                    "en": ["four cost tables on the target machine"],
                    "zh": ["在目标机器跑四张代价表"],
                },
            },
            {
                "id": "patch",
                "icon": "patch",
                "at": (1, 0),
                "title": {"en": "Upstream patch", "zh": "上游改动"},
                "lines": {
                    "en": ["core patch does block-level bookkeeping"],
                    "zh": ["核心最小补丁只做块级记账"],
                },
            },
            {
                "id": "degrade",
                "icon": "exchange",
                "at": (0, 1),
                "span": 2,
                "title": {"en": "Degradation", "zh": "降级路径"},
                "lines": {
                    "en": [
                        "no RDMA on the host: switch to TCP, instruction and completion semantics unchanged. Cost table missing, drifted or too costly: fall back to recompute."
                    ],
                    "zh": [
                        "机器无 RDMA 时切 TCP，传输指令与完成事件语义不变；代价表缺失、漂移或开销超标时退回重算"
                    ],
                },
            },
        ],
    },
]

STAGES = [
    {
        "icon": "stages",
        "title": {"en": "Engine semantics", "zh": "引擎语义"},
        "lines": {
            "en": ["contiguous prefix hit", "a missing block ends the hit count"],
            "zh": ["连续前缀命中", "遇到首个缺失块便不再统计"],
        },
    },
    {
        "icon": "stages",
        "title": {"en": "Block-level decision", "zh": "块级决策"},
        "lines": {
            "en": ["recompute the missing block and prefetch the later ones"],
            "zh": ["重算缺失块的同时预取后续块"],
        },
    },
    {
        "icon": "stages",
        "title": {"en": "Assembly", "zh": "装配"},
        "lines": {
            "en": ["later blocks wait for their dependency, then get used"],
            "zh": ["后续块等前序依赖补齐，补齐后继续使用"],
        },
    },
]

LEGEND = [
    (BLUE, "request and decision", "请求与决策", None),
    (PURPLE, "KV block data", "KV 块数据", None),
    (ORANGE, "fallback read and overflow", "回退读与下沉", None),
    (GREEN, "calibration output", "标定产物", None),
]

# ---------------------------------------------------------------- 版式

PAD = 14.0
TITLE_H = 26.0
LINE_H = 14.0


def card_lines(card: dict, lang: str, width: float) -> list:
    """卡片正文按可用宽度折行。"""
    out = []
    for ln in card["lines"][lang]:
        out.extend(wrap(ln, 10.0, width))
    return out


def card_height(card: dict, lang: str, width: float) -> float:
    lines = card_lines(card, lang, width)
    return TITLE_H + 16.0 + LINE_H * len(lines) + 14.0


def card_svg(card: dict, lang: str, x: float, y: float, w: float, h: float, color: str) -> str:
    s = rect(x, y, w, h, rx=9.0, fill="#FFFFFF", stroke=color, sw=1.0,
             extra=' stroke-opacity="0.32" filter="url(#sh)"')
    s += rect(x + 12, y + 12, 24, 24, rx=7.0, fill=color, extra=' fill-opacity="0.10"')
    s += icon(card["icon"], x + 15, y + 15, 18.0, color)
    s += text(x + 46, y + 29, card["title"][lang], size=12.5, fill=INK, weight="bold")

    nested = card.get("nested")
    body_w = w - PAD * 2
    if nested:
        body_w = w - (w * 0.46) - 20.0 - PAD
    ty = y + TITLE_H + 16.0
    for ln in card_lines(card, lang, body_w):
        s += text(x + PAD, ty, ln, size=10.0, fill=BODY)
        ty += LINE_H

    if nested:
        nw = w * 0.46
        nh = 52.0
        nx = x + w - nw - 12.0
        ny = y + 12.0
        s += rect(nx, ny, nw, nh, rx=8.0, fill="#FAFAFE", stroke=color, sw=1.0,
                  extra=' stroke-opacity="0.35"')
        s += rect(nx + 10, ny + 10, 18, 18, rx=5.0, fill=color, extra=' fill-opacity="0.10"')
        s += icon(nested["icon"], nx + 12.5, ny + 12.5, 13.0, color)
        s += text(nx + 36, ny + 24, nested["title"][lang], size=11.0, fill=INK, weight="bold")
        for i, ln in enumerate(wrap(nested["lines"][lang][0], 9.0, nw - 46.0)):
            s += text(nx + 36, ny + 38 + i * 12.0, ln, size=9.0, fill=BODY)
    return s


# ---------------------------------------------------------------- 生成

def build_svg(lang: str) -> str:
    inner_w = PANEL_W - 36.0
    col_w = (inner_w - 14.0) / 2.0

    def width_of(card: dict) -> float:
        return inner_w if card.get("span", 1) == 2 else col_w

    # 先按内容算每个分区的高度，再取统一高度
    placed = {}
    max_content = 0.0
    for i, panel in enumerate(PANELS):
        px = MARGIN + i * (PANEL_W + GAP)
        rows = {}
        for card in panel["cards"]:
            rows.setdefault(card["at"][1], []).append(card)
        y = 62.0
        items = []
        for r in sorted(rows):
            cards = rows[r]
            ch = max(card_height(c, lang, width_of(c)) for c in cards)
            for c in cards:
                span = c.get("span", 1)
                cx = 18.0 + c["at"][0] * (col_w + 14.0)
                cw = col_w if span == 1 else inner_w
                items.append((c, px + cx, TITLE_Y + y, cw, ch))
            y += ch + 26.0
        placed[panel["no"]] = items
        max_content = max(max_content, y - 26.0)

    ph = max_content + 24.0

    # 底部条与图例
    stage_title_y = TITLE_Y + ph + 48.0
    strip_y = stage_title_y + 16.0
    strip_h = 86.0
    legend_y = strip_y + strip_h + 38.0
    height = legend_y + 30.0

    out = []
    out.append(
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W:.0f} {height:.0f}" '
        f'width="{W:.0f}" height="{height:.0f}" role="img" '
        f'aria-label="{"KVFerry 架构总览" if lang == "zh" else "KVFerry architecture"}">'
    )
    out.append("<defs>")
    out.append(
        '<filter id="sh" x="-20%" y="-20%" width="140%" height="160%">'
        '<feDropShadow dx="0" dy="2" stdDeviation="2.2" flood-color="#0F172A" flood-opacity="0.07"/>'
        "</filter>"
    )
    for color in (BLUE, PURPLE, ORANGE, GREEN, GREY):
        out.append(
            f'<marker id="m{color.lstrip("#")}" viewBox="0 0 10 10" refX="9" refY="5" '
            f'markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">'
            f'<path d="M0 0 L10 5 L0 10 z" fill="{color}"/></marker>'
        )
    out.append("</defs>")
    out.append(
        "<style>"
        f"text{{font-family:{FONT_STACK};}}"
        ".el{paint-order:stroke;stroke:#FFFFFF;stroke-width:3.4px;stroke-linejoin:round}"
        "</style>"
    )
    out.append(f'<rect x="0" y="0" width="100%" height="100%" fill="#FFFFFF"/>')

    # 标题
    title = "KVFerry 架构总览" if lang == "zh" else "KVFerry architecture"
    sub = (
        "网关做接入与路由，决策服务在请求路径上比较取回与重算，块在存储层之间按块搬运。"
        if lang == "zh"
        else "The gateway admits and routes, the decision service compares fetch against recompute on the request path, and blocks move between storage tiers."
    )
    out.append(text(MARGIN, 38, title, size=21.0, fill=INK, weight="bold"))
    out.append(text(MARGIN, 64, sub, size=11.0, fill=BODY))

    # 分区
    for i, panel in enumerate(PANELS):
        px = MARGIN + i * (PANEL_W + GAP)
        color = panel["color"]
        out.append(rect(px, TITLE_Y, PANEL_W, ph, rx=12.0, fill=panel["tint"], stroke=color,
                        sw=1.0, extra=' stroke-opacity="0.30"'))
        out.append(rect(px + 18, TITLE_Y + 16, 3, 14, rx=1.5, fill=color))
        out.append(text(px + 28, TITLE_Y + 28, panel["no"], size=13.0, fill=color, weight="bold"))
        out.append(text(px + 44, TITLE_Y + 28, panel["title"][lang], size=13.5, fill=INK, weight="bold"))
        out.append(text(px + 18, TITLE_Y + 46, panel["sub"][lang], size=10.0, fill=MUTED))
        for card, cx, cy, cw, ch in placed[panel["no"]]:
            out.append(card_svg(card, lang, cx, cy, cw, ch, color))

    # ---------------- 箭头 ----------------
    rects = {}
    for panel_no, items in placed.items():
        for c, cx, cy, cw, ch in items:
            rects[c["id"]] = (cx, cy, cw, ch)

    def rr(cid: str) -> tuple:
        return rects[cid]

    p1x = MARGIN
    p2x = MARGIN + (PANEL_W + GAP)
    p3x = MARGIN + 2 * (PANEL_W + GAP)
    p4x = MARGIN + 3 * (PANEL_W + GAP)

    gx, gy, gw, gh = rr("gateway")
    ex, ey, ew, eh = rr("replica")
    dx, dy, dw, dh = rr("decision")
    tx, ty, tw, th = rr("transfer")
    lx, ly, lw2, lh = rr("local")
    rx, ry, rw, rh = rr("remote")
    cax, cay, caw, cah = rr("calibrator")
    ctx, cty, ctw, cth = rr("cost")

    ar = []
    # 网关 -> 引擎副本：面板间隙里横穿
    ar.append(line(gx + gw, gy + 26, ex - 6, ey + 26, color=BLUE, sw=1.6, marker="m2563EB"))
    ar.append(arrow_label((gx + gw + ex) / 2, gy + 18,
                           "request + session_id" if lang == "en" else "请求 + session_id", BLUE))
    # 决策服务 <-> 取回组件：面板边界之间，不穿卡片
    ar.append(line(dx + dw, dy + 20, p2x - 6, dy + 20, color=BLUE, sw=1.6, marker="m2563EB"))
    ar.append(line(p2x - 6, dy + 42, dx + dw, dy + 42, color=BLUE, sw=1.6, marker="m2563EB"))
    ar.append(arrow_label((dx + dw + p2x) / 2, dy + 12,
                           "connector → decision" if lang == "en" else "取回组件 → 决策服务", BLUE))
    ar.append(arrow_label((dx + dw + p2x) / 2, dy + 56,
                           "decision → connector" if lang == "en" else "决策服务 → 取回组件", BLUE))
    # 引擎副本 -> 传输引擎
    ar.append(line(tx + tw / 2, ey + eh, tx + tw / 2, ty - 6, color=PURPLE, sw=1.6, marker="m7C3AED"))
    ar.append(arrow_label(tx + tw / 2 + 8, (ey + eh + ty) / 2 + 3,
                           "KV blocks" if lang == "en" else "KV 块", PURPLE, anchor="start"))
    # 传输引擎 -> 本地存储
    ar.append(line(tx + tw, ty + th / 2, lx - 6, ly + lh / 2, color=PURPLE, sw=1.6, marker="m7C3AED"))
    ar.append(arrow_label(lx + 10, ly + lh - 10,
                           "block read" if lang == "en" else "块读", PURPLE, anchor="start"))
    # 本地存储 -> 远端存储
    ar.append(line(rx + rw / 2, ly + lh, rx + rw / 2, ry - 6, color=ORANGE, sw=1.6, marker="mEA580C"))
    ar.append(arrow_label(rx + rw / 2 + 8, (ly + lh + ry) / 2 + 3,
                           "fallback read" if lang == "en" else "回退读", ORANGE, anchor="start"))
    # 标定工具 -> 代价表：沿底部走线，从面板左侧绕进去
    lane_x = p1x - 11.0
    lane_y = TITLE_Y + ph + 16.0
    ar.append(
        poly(
            [
                (cax, cay + cah / 2),
                (p4x - 10.0, cay + cah / 2),
                (p4x - 10.0, lane_y),
                (lane_x, lane_y),
                (lane_x, cty + cth / 2),
                (ctx - 6, cty + cth / 2),
            ],
            color=GREEN,
            sw=1.5,
            dash="5 3",
            marker="m059669",
        )
    )
    ar.append(arrow_label(lane_x + 96, lane_y - 8,
                           "cost table + version" if lang == "en" else "代价表与版本", GREEN))
    out.extend(ar)

    # ---------------- 底部：非连续命中三段 ----------------
    stage_title = (
        "非连续命中：缺失块不再截断后续命中"
        if lang == "zh"
        else "Non-contiguous hit: a missing block no longer truncates the later hits"
    )
    out.append(text(MARGIN, stage_title_y, stage_title, size=13.0, fill=INK, weight="bold"))
    out.append(
        rect(MARGIN, strip_y, W - 2 * MARGIN, strip_h, rx=12.0, fill="#FFFFFF", stroke=BLUE,
             sw=1.0, extra=' stroke-opacity="0.28"')
    )
    sw_total = W - 2 * MARGIN - 36.0
    stage_w = (sw_total - 2 * 16.0) / 3.0
    for i, stage in enumerate(STAGES):
        sx0 = MARGIN + 18.0 + i * (stage_w + 16.0)
        out.append(rect(sx0, strip_y + 12.0, stage_w, strip_h - 24.0, rx=9.0, fill="#FFFFFF",
                        stroke=BLUE, sw=1.0, extra=' stroke-opacity="0.30"'))
        out.append(rect(sx0 + 12, strip_y + 24, 22, 22, rx=6.0, fill=BLUE, extra=' fill-opacity="0.10"'))
        out.append(icon(stage["icon"], sx0 + 14.5, strip_y + 26.5, 17.0, BLUE))
        out.append(text(sx0 + 42, strip_y + 40, stage["title"][lang], size=12.0, fill=INK, weight="bold"))
        ty2 = strip_y + 58.0
        for ln in stage["lines"][lang]:
            for part in wrap(ln, 10.0, stage_w - 56.0):
                out.append(text(sx0 + 42, ty2, part, size=10.0, fill=BODY))
                ty2 += 13.0
        if i < 2:
            ax = sx0 + stage_w + 8.0
            out.append(line(ax - 6, strip_y + strip_h / 2, ax + 6, strip_y + strip_h / 2,
                            color=BLUE, sw=1.6, marker="m2563EB"))

    # ---------------- 图例 ----------------
    out.append(text(MARGIN, legend_y + 4, "Legend" if lang == "en" else "图例",
                    size=10.5, fill=MUTED, weight="bold"))
    lx2 = MARGIN + 52.0
    for color, en, zh, dash in LEGEND:
        out.append(line(lx2, legend_y, lx2 + 22, legend_y, color=color, sw=2.2, dash=dash,
                        marker="m" + color.lstrip("#")))
        out.append(text(lx2 + 30, legend_y + 3.6, zh if lang == "zh" else en, size=10.5, fill=MUTED))
        lx2 += 30.0 + text_width(zh if lang == "zh" else en, 10.5) + 26.0

    out.append("</svg>")
    return "\n".join(out)


# ---------------------------------------------------------------- 落盘

def render_png(svg_path: str, png_path: str) -> bool:
    cmd = ["cairosvg", "-o", png_path, "-s", "1.5", svg_path]
    try:
        subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        return True
    except (OSError, subprocess.CalledProcessError):
        return False


def main() -> int:
    ap = argparse.ArgumentParser(description="生成 KVFerry 架构总览图")
    ap.add_argument("--out-dir", default=None, help="产物目录，默认 docs/assets")
    ap.add_argument("--no-png", action="store_true", help="只出 SVG")
    args = ap.parse_args()

    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    out_dir = args.out_dir or os.path.join(repo_root, "docs", "assets")
    os.makedirs(out_dir, exist_ok=True)

    name = "kvferry-architecture"
    for lang in ("en", "zh"):
        svg_path = os.path.join(out_dir, f"{name}.{lang}.svg")
        with open(svg_path, "w", encoding="utf-8") as f:
            f.write(build_svg(lang))
        print(f"  {svg_path} ({os.path.getsize(svg_path)} bytes)")
        if not args.no_png:
            png_path = os.path.join(out_dir, f"{name}.{lang}.png")
            if render_png(svg_path, png_path):
                print(f"  {png_path} ({os.path.getsize(png_path)} bytes)")
            else:
                print(f"  跳过 PNG：{png_path}（cairosvg 不可用）", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
