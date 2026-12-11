"""跳段扫描、位图与驻留段纯函数（D262、D263）。

纯 CPU 用例，直接构造查询结果，不依赖 vLLM 与 connector 运行期。
"""

from kvferry_connector.hit_bitmap import (
    BitmapVersionCounter,
    ResidentSegment,
    all_miss_bitmap,
    build_resident_segments,
    missing_segments,
    resident_block_numbers,
    scan_hit_bitmap,
    sum_resident_tokens,
)


class _Result:
    def __init__(self, found: bool) -> None:
        self.found = found


def _bit(bitmap, index: int) -> int:
    return (bitmap.words[index // 8] >> (index % 8)) & 1


def test_middle_hole_keeps_remaining_hits():
    """100 块缺第 2 块：位图标记 99 块驻留，扫描不中断。"""
    results = [_Result(index != 2) for index in range(100)]
    bitmap = scan_hit_bitmap(results, 0, 1)

    assert bitmap.n_blocks == 100
    assert len(bitmap.words) == 13  # ceil(100/8)
    assert len(resident_block_numbers(bitmap)) == 99
    assert _bit(bitmap, 2) == 0
    assert _bit(bitmap, 1) == 1
    assert _bit(bitmap, 99) == 1
    # 字节内低位在前：块 0 与块 1 落在同一字节的低两位。
    assert bitmap.words[0] & 0b11 == 0b11


def test_version_counter_is_monotonic():
    counter = BitmapVersionCounter()
    assert counter.current() == 1
    first = counter.next()
    second = counter.next()
    assert (first, second) == (1, 2)
    assert second > first
    assert counter.current() == 3


def test_failed_scan_is_all_zero_and_does_not_advance():
    counter = BitmapVersionCounter()
    before = counter.current()
    bitmap = all_miss_bitmap(100)

    assert bitmap.words == bytes(13)
    assert bitmap.n_blocks == 100
    assert bitmap.version == 0
    assert resident_block_numbers(bitmap) == ()
    assert counter.current() == before


def test_full_hit_and_all_miss_boundaries():
    full = scan_hit_bitmap([_Result(True)] * 8, 0, 2)
    assert full.words == b"\xff"
    assert build_resident_segments(full, 0) == (
        ResidentSegment(start_block=0, block_count=8),
    )
    assert missing_segments(full, 0) == ()
    assert sum_resident_tokens(build_resident_segments(full, 0), 16) == 128

    empty = all_miss_bitmap(0)
    assert empty.words == b""
    assert empty.n_blocks == 0
    assert resident_block_numbers(empty) == ()
    assert build_resident_segments(empty, 0) == ()

    all_miss = scan_hit_bitmap([_Result(False)] * 100, 0, 1)
    assert resident_block_numbers(all_miss) == ()
    assert missing_segments(all_miss, 0) == (
        ResidentSegment(start_block=0, block_count=100, action="recompute"),
    )


def test_scan_ignores_blocks_before_start():
    results = [_Result(True)] * 6
    bitmap = scan_hit_bitmap(results, 4, 3)

    assert resident_block_numbers(bitmap) == (4, 5)
    assert _bit(bitmap, 0) == 0
    assert _bit(bitmap, 3) == 0


def test_alternating_hits_yield_ceil_half_segments():
    """交替命中与缺失时段数为 ceil(N/2)（最坏形态，D263）。"""
    n_blocks = 101
    results = [_Result(index % 2 == 0) for index in range(n_blocks)]
    bitmap = scan_hit_bitmap(results, 0, 1)

    resident = build_resident_segments(bitmap, 0)
    assert len(resident) == (n_blocks + 1) // 2 == 51
    assert all(segment.block_count == 1 for segment in resident)
    assert [segment.start_block for segment in resident] == list(range(0, 101, 2))


def test_segment_sums_are_disjoint_and_ordered():
    results = [_Result(index % 3 != 1) for index in range(20)]
    bitmap = scan_hit_bitmap(results, 0, 1)

    resident = build_resident_segments(bitmap, 0)
    missing = missing_segments(bitmap, 0)
    covered = []
    for segment in resident:
        covered.extend(range(segment.start_block, segment.start_block + segment.block_count))
    assert len(covered) == len(set(covered)) == len(resident_block_numbers(bitmap))
    assert sum_resident_tokens(resident, 16) == len(covered) * 16

    # 驻留段与缺失段按块号升序、互不重叠，合起来覆盖整个前缀。
    partition = sorted(
        [(s.start_block, s.block_count) for s in resident]
        + [(s.start_block, s.block_count) for s in missing]
    )
    cursor = 0
    for start, count in partition:
        assert start == cursor
        cursor += count
    assert cursor == 20
    assert all(segment.action == "recompute" for segment in missing)
