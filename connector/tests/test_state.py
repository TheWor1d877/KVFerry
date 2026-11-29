"""块状态五态与快照测试（M4，R42/D61）。"""

import pytest

from kvferry_connector.state import (
    BlockState,
    BlockTable,
    RequestState,
)


def _table_with_four_blocks() -> BlockTable:
    table = BlockTable()
    for seq, block_id in enumerate(["b0", "b1", "b2", "b3"]):
        table.register("r1", block_id, seq, "nodeA", 1000 + seq)
    return table


def _assemble(table: BlockTable, request_id: str, block_id: str, nbytes: int = 0):
    """把一个在飞块推进到已装配：先已收，再装配完成。"""
    table.transition(
        request_id, block_id, BlockState.RECEIVED, transferred_bytes=nbytes
    )
    table.transition(request_id, block_id, BlockState.ASSEMBLED)


def test_register_defaults_to_not_sent():
    table = _table_with_four_blocks()
    record = table.get("r1", "b0")
    assert record is not None
    assert record.state is BlockState.NOT_SENT
    assert record.transferred_bytes == 0
    assert record.deadline_ms == 1000


def test_duplicate_register_raises():
    table = _table_with_four_blocks()
    with pytest.raises(ValueError):
        table.register("r1", "b0", 0, "nodeA")


def test_forward_migration_not_sent_to_inflight_to_received():
    table = _table_with_four_blocks()
    table.transition("r1", "b0", BlockState.INFLIGHT)
    assert table.get("r1", "b0").state is BlockState.INFLIGHT
    table.transition("r1", "b0", BlockState.COMPLETED, transferred_bytes=8)
    record = table.get("r1", "b0")
    assert record.state is BlockState.COMPLETED
    assert record.transferred_bytes == 8


def test_failure_from_not_sent_and_inflight():
    table = _table_with_four_blocks()
    table.transition("r1", "b0", BlockState.FAILED)
    table.transition("r1", "b1", BlockState.INFLIGHT)
    table.transition("r1", "b1", BlockState.FAILED)
    assert table.get("r1", "b0").state is BlockState.FAILED
    assert table.get("r1", "b1").state is BlockState.FAILED


@pytest.mark.parametrize(
    ("from_state", "to_state"),
    [

        (BlockState.COMPLETED, BlockState.INFLIGHT),
        (BlockState.FAILED, BlockState.COMPLETED),
        (BlockState.INFLIGHT, BlockState.NOT_SENT),
    ],
)
def test_illegal_migrations_raise(from_state, to_state):
    table = _table_with_four_blocks()
    if from_state is BlockState.COMPLETED:
        table.transition("r1", "b0", BlockState.INFLIGHT)
        table.transition("r1", "b0", BlockState.COMPLETED)
    elif from_state is BlockState.FAILED:
        table.transition("r1", "b0", BlockState.FAILED)
    elif from_state is BlockState.INFLIGHT:
        table.transition("r1", "b0", BlockState.INFLIGHT)
    with pytest.raises(ValueError):
        table.transition("r1", "b0", to_state)


def test_duplicate_confirm_only_accumulates_bytes():
    table = _table_with_four_blocks()
    table.transition("r1", "b0", BlockState.INFLIGHT)
    table.transition("r1", "b0", BlockState.COMPLETED, transferred_bytes=8)
    table.transition("r1", "b0", BlockState.COMPLETED, transferred_bytes=4)
    record = table.get("r1", "b0")
    assert record.state is BlockState.COMPLETED
    assert record.transferred_bytes == 12


def test_snapshot_completed_failed_sets():
    table = _table_with_four_blocks()
    for block_id in ("b0", "b1", "b3"):
        table.transition("r1", block_id, BlockState.INFLIGHT)
        _assemble(table, "r1", block_id)
    table.transition("r1", "b2", BlockState.FAILED)

    snap = table.snapshot("r1")
    assert snap.completed_block_ids == frozenset({"b0", "b1", "b3"})
    assert snap.failed_block_ids == frozenset({"b2"})


def test_prefix_depth_stops_at_middle_failure():
    table = _table_with_four_blocks()
    for block_id in ("b0", "b1", "b3"):
        table.transition("r1", block_id, BlockState.INFLIGHT)
        _assemble(table, "r1", block_id)
    table.transition("r1", "b2", BlockState.FAILED)

    # b0、b1 连续装配完成，b2 失败截断，b3 虽完成也不计入前缀。
    assert table.snapshot("r1").prefix_depth == 2


def test_prefix_depth_all_completed():
    table = _table_with_four_blocks()
    for seq in range(4):
        block_id = f"b{seq}"
        table.transition("r1", block_id, BlockState.INFLIGHT)
        _assemble(table, "r1", block_id)
    assert table.snapshot("r1").prefix_depth == 4


def test_snapshot_filters_by_request():
    table = _table_with_four_blocks()
    table.register("r2", "x0", 0, "nodeB")
    table.transition("r2", "x0", BlockState.FAILED)
    assert table.snapshot("r2").failed_block_ids == frozenset({"x0"})
    assert "x0" not in table.snapshot("r1").failed_block_ids


def test_same_block_id_registered_in_two_requests():
    table = BlockTable()
    table.register("r1", "b0", 0, "nodeA")
    table.register("r2", "b0", 0, "nodeB")
    assert len(table) == 2

    table.transition("r1", "b0", BlockState.INFLIGHT)
    table.transition("r1", "b0", BlockState.COMPLETED, transferred_bytes=8)
    assert table.get("r1", "b0").state is BlockState.COMPLETED
    assert table.get("r2", "b0").state is BlockState.NOT_SENT

    table.transition("r2", "b0", BlockState.FAILED)
    assert table.get("r1", "b0").state is BlockState.COMPLETED
    assert table.get("r2", "b0").state is BlockState.FAILED


def test_snapshot_isolated_across_requests_sharing_block_ids():
    table = BlockTable()
    table.register("r1", "b0", 0, "nodeA")
    table.register("r1", "b1", 1, "nodeA")
    table.register("r2", "b0", 1, "nodeB")
    table.register("r2", "b1", 0, "nodeB")

    table.transition("r1", "b0", BlockState.INFLIGHT)
    _assemble(table, "r1", "b0")
    table.transition("r2", "b0", BlockState.FAILED)

    snap1 = table.snapshot("r1")
    assert snap1.completed_block_ids == frozenset({"b0"})
    assert snap1.failed_block_ids == frozenset()
    assert snap1.prefix_depth == 1

    # r2 的块序 0 是 b1（未完成），b0 失败不改变同请求的完成集合与前缀。
    snap2 = table.snapshot("r2")
    assert snap2.completed_block_ids == frozenset()
    assert snap2.failed_block_ids == frozenset({"b0"})
    assert snap2.prefix_depth == 0


def test_request_state_values_are_stable():
    assert RequestState.REGISTERED.value == "registered"
    assert RequestState.FETCHING.value == "fetching"
    assert RequestState.ABORTED.value == "aborted"
    assert RequestState.ENDED.value == "ended"


def test_unknown_block_transition_raises():
    table = BlockTable()
    with pytest.raises(KeyError):
        table.transition("r1", "missing", BlockState.INFLIGHT)


def test_completed_alias_is_received():
    assert BlockState.COMPLETED is BlockState.RECEIVED


def test_received_then_assembled_forward():
    table = _table_with_four_blocks()
    table.transition("r1", "b0", BlockState.INFLIGHT)
    table.transition("r1", "b0", BlockState.RECEIVED, transferred_bytes=8)
    assert table.get("r1", "b0").state is BlockState.RECEIVED
    table.transition("r1", "b0", BlockState.ASSEMBLED)
    record = table.get("r1", "b0")
    assert record.state is BlockState.ASSEMBLED
    assert record.transferred_bytes == 8


def test_assembled_is_terminal():
    table = _table_with_four_blocks()
    table.transition("r1", "b0", BlockState.INFLIGHT)
    _assemble(table, "r1", "b0")
    for to_state in (BlockState.FAILED, BlockState.INFLIGHT, BlockState.NOT_SENT):
        with pytest.raises(ValueError):
            table.transition("r1", "b0", to_state)


def test_received_can_fail_on_abort():
    table = _table_with_four_blocks()
    table.transition("r1", "b0", BlockState.INFLIGHT)
    table.transition("r1", "b0", BlockState.RECEIVED)
    table.transition("r1", "b0", BlockState.FAILED)
    assert table.get("r1", "b0").state is BlockState.FAILED


def test_late_assembled_after_failed_is_dropped():
    table = _table_with_four_blocks()
    table.transition("r1", "b0", BlockState.INFLIGHT)
    table.transition("r1", "b0", BlockState.FAILED)
    table.transition("r1", "b0", BlockState.ASSEMBLED)
    assert table.get("r1", "b0").state is BlockState.FAILED


def test_snapshot_counts_only_assembled_as_done():
    table = _table_with_four_blocks()
    table.transition("r1", "b0", BlockState.INFLIGHT)
    table.transition("r1", "b0", BlockState.RECEIVED)
    table.transition("r1", "b1", BlockState.INFLIGHT)
    _assemble(table, "r1", "b1")
    table.transition("r1", "b2", BlockState.INFLIGHT)

    snap = table.snapshot("r1")
    # 已收未装配不计入完成集合，前缀在 b0 处停止。
    assert snap.completed_block_ids == frozenset({"b1"})
    assert snap.prefix_depth == 0