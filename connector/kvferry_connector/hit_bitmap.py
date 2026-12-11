"""非连续命中的块位图与驻留段（D262、D263）。

位图口径：长度取 ceil(n_blocks/8) 字节，第 i 位对应块 i，字节内低位在前；
位为 1 表示该块驻留，为 0 表示缺失。模块为纯 Python，不依赖 vLLM 与包外
模块，供命中查询入口导入。
"""

from __future__ import annotations

from dataclasses import dataclass


def _bitmap_len(n_blocks: int) -> int:
    return (max(0, n_blocks) + 7) // 8


def _set_bit(words: bytearray, index: int) -> None:
    if 0 <= index < len(words) * 8:
        words[index // 8] |= 1 << (index % 8)


def _get_bit(bitmap: "HitBitmap", index: int) -> bool:
    if index < 0 or index >= bitmap.n_blocks:
        return False
    byte = index // 8
    if byte >= len(bitmap.words):
        return False
    return bool(bitmap.words[byte] & (1 << (index % 8)))


class BitmapVersionCounter:
    """位图版本计数（D262）：实例内单调计数，初值 1，失败扫描不推进。

    current() 返回下一个将发出的版本号，next() 发出当前版本后递增；
    不从时钟取值，重启或换实例不回退。
    """

    def __init__(self) -> None:
        self._value = 1

    def next(self) -> int:
        version = self._value
        self._value += 1
        return version

    def current(self) -> int:
        return self._value


@dataclass(frozen=True)
class HitBitmap:
    """一次命中扫描的块位图与版本。

    words 为字节串，第 i 位对应块 i（字节内低位在前）；n_blocks 是本次
    扫描的前缀块数；version 是位图版本，失败扫描取 0。
    """

    words: bytes
    n_blocks: int
    version: int


@dataclass(frozen=True)
class ResidentSegment:
    """前缀内一段连续驻留或缺失块（D263）。

    start_block 为前缀内绝对块号，block_count 为正整数；action 缺省取
    unspecified，缺失段固定取 recompute；deadline_ms 为绝对单调毫秒，
    未决为 0。
    """

    start_block: int
    block_count: int
    action: str = "unspecified"
    deadline_ms: int = 0


def scan_hit_bitmap(
    results: object, start_block: int, version: int
) -> HitBitmap:
    """从 start_block 扫到结果末尾，按 found 置位，遇缺失不中断（D262）。

    results 逐项带 found 属性；n_blocks 取结果长度，start_block 之前的
    位保持为 0。
    """
    items = list(results)  # type: ignore[arg-type]
    n_blocks = len(items)
    words = bytearray(_bitmap_len(n_blocks))
    for index in range(max(0, start_block), n_blocks):
        if getattr(items[index], "found", False):
            _set_bit(words, index)
    return HitBitmap(words=bytes(words), n_blocks=n_blocks, version=int(version))


def all_miss_bitmap(n_blocks: int) -> HitBitmap:
    """全零位图：查询失败或超时按全未命中处理，版本取 0（D262）。"""
    return HitBitmap(words=bytes(_bitmap_len(n_blocks)), n_blocks=max(0, n_blocks), version=0)


def resident_block_numbers(bitmap: HitBitmap) -> tuple[int, ...]:
    """按块号升序返回位图为 1 的块号。"""
    limit = min(bitmap.n_blocks, len(bitmap.words) * 8)
    return tuple(index for index in range(limit) if _get_bit(bitmap, index))


def build_resident_segments(
    bitmap: HitBitmap, start_block: int
) -> tuple[ResidentSegment, ...]:
    """把位图连续 1 段转成驻留段列表（D263）。

    段按起始块号升序、段间不重叠；start_block 之前的位不登记。
    """
    segments: list[ResidentSegment] = []
    run_start: int | None = None
    limit = bitmap.n_blocks
    for index in range(max(0, start_block), limit + 1):
        hit = index < limit and _get_bit(bitmap, index)
        if hit and run_start is None:
            run_start = index
        elif not hit and run_start is not None:
            segments.append(
                ResidentSegment(
                    start_block=run_start, block_count=index - run_start
                )
            )
            run_start = None
    return tuple(segments)


def sum_resident_tokens(segments: tuple[ResidentSegment, ...], block_size: int) -> int:
    """各驻留段 block_count × block_size 求和，供各读点使用（D263）。"""
    return sum(segment.block_count * block_size for segment in segments)


def contiguous_prefix_bitmap(bitmap: HitBitmap, start_block: int) -> HitBitmap:
    """截到从 start_block 起的连续驻留前缀（开关关闭路径，D268）。

    位图版本与总块数保持不变；首个缺失块之后的驻留位清零，使外部命中
    回到引擎原生的连续前缀语义。
    """
    end = max(0, start_block)
    while end < bitmap.n_blocks and _get_bit(bitmap, end):
        end += 1
    words = bytearray(len(bitmap.words))
    for index in range(max(0, start_block), end):
        _set_bit(words, index)
    return HitBitmap(words=bytes(words), n_blocks=bitmap.n_blocks, version=bitmap.version)


def missing_segments(
    bitmap: HitBitmap, start_block: int
) -> tuple[ResidentSegment, ...]:
    """返回位图为 0 的连续段，action 固定取 recompute（D263）。"""
    segments: list[ResidentSegment] = []
    run_start: int | None = None
    limit = bitmap.n_blocks
    for index in range(max(0, start_block), limit + 1):
        miss = index < limit and not _get_bit(bitmap, index)
        if miss and run_start is None:
            run_start = index
        elif not miss and run_start is not None:
            segments.append(
                ResidentSegment(
                    start_block=run_start,
                    block_count=index - run_start,
                    action="recompute",
                )
            )
            run_start = None
    return tuple(segments)
