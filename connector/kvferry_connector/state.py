"""块状态表与请求状态（M4，R42/D64）。

块状态只向前推进；请求状态由 M6 的撤读与竞态处理使用。本模块只提供状态迁移与
快照，不决定调度顺序，也不做撤读判定。块表以 (request_id, block_id) 为键，
同一块 id 可以属于多个请求（前缀复用）。
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from enum import StrEnum


class BlockState(StrEnum):
    """块五态（R42），取稳定字符串作日志与比较的标识。

    已收由数据面完成驱动，已装配由 worker 回执驱动（D64），已装配与失败均为
    终态。COMPLETED 是已收的旧名，作为同值别名保留。
    """

    NOT_SENT = "not_sent"
    INFLIGHT = "inflight"
    RECEIVED = "received"
    ASSEMBLED = "assembled"
    FAILED = "failed"
    COMPLETED = "received"


class RequestState(StrEnum):
    """请求级四态，处理撤读与迟到完成事件的竞态。"""

    REGISTERED = "registered"
    FETCHING = "fetching"
    ABORTED = "aborted"
    ENDED = "ended"


# 允许的前向迁移集合；同态自迁移表示重复确认，只累计字节、不改状态。
# 已收可进已装配，撤读时也可并入失败；已装配与失败都不复活；失败块收到
# 装配回执按迟到事件丢弃。
_ALLOWED = {
    BlockState.NOT_SENT: frozenset(
        {BlockState.INFLIGHT, BlockState.FAILED, BlockState.NOT_SENT}
    ),
    BlockState.INFLIGHT: frozenset(
        {BlockState.RECEIVED, BlockState.FAILED, BlockState.INFLIGHT}
    ),
    BlockState.RECEIVED: frozenset(
        {BlockState.ASSEMBLED, BlockState.FAILED, BlockState.RECEIVED}
    ),
    BlockState.ASSEMBLED: frozenset({BlockState.ASSEMBLED}),
    BlockState.FAILED: frozenset({BlockState.FAILED}),
}

# 完成口径：只有已装配计入完成集合与前缀深度，已收未装配不计（D61）。
_DONE = frozenset({BlockState.ASSEMBLED})


@dataclass
class BlockRecord:
    """单块状态记录。deadline_ms 为绝对单调时钟毫秒，缺省表示未设期限。

    layer_no 是块层序号（D108），None 表示主干形态。
    """

    block_id: str
    request_id: str
    block_seq: int
    source_node: str
    deadline_ms: int | None = None
    layer_no: int | None = None
    state: BlockState = BlockState.NOT_SENT
    transferred_bytes: int = 0


@dataclass(frozen=True)
class BlockSnapshot:
    """单请求块状态快照，供请求级上报使用（D61）。"""

    completed_block_ids: frozenset[str]
    failed_block_ids: frozenset[str]
    prefix_depth: int


class BlockTable:
    """按 (request_id, block_id) 记请求、块序、来源、期限、状态与已传字节的表。"""

    def __init__(self) -> None:
        self._records: dict[tuple[str, str], BlockRecord] = {}

    def __len__(self) -> int:
        return len(self._records)

    def register(
        self,
        request_id: str,
        block_id: str,
        block_seq: int,
        source_node: str,
        deadline_ms: int | None = None,
        layer_no: int | None = None,
    ) -> BlockRecord:
        """登记一个未发起的块，返回记录副本。

        键取 (request_id, block_id)，同一块 id 可分别登记到不同请求；同一请求内
        重复登记同一块 id 时报错，避免静默覆盖。layer_no 是块层序号（D108），
        None 表示主干形态。
        """
        key = (request_id, block_id)
        if key in self._records:
            raise ValueError(
                f"block {block_id!r} already registered for request {request_id!r}"
            )
        record = BlockRecord(
            block_id=block_id,
            request_id=request_id,
            block_seq=block_seq,
            source_node=source_node,
            deadline_ms=deadline_ms,
            layer_no=layer_no,
        )
        self._records[key] = record
        return replace(record)

    def get(self, request_id: str, block_id: str) -> BlockRecord | None:
        """按 (request_id, block_id) 取记录副本；不存在返回 None。"""
        record = self._records.get((request_id, block_id))
        return None if record is None else replace(record)

    def transition(
        self,
        request_id: str,
        block_id: str,
        to_state: BlockState,
        transferred_bytes: int = 0,
    ) -> BlockState:
        """推进块状态并累计已传字节，返回迁移后的状态。

        非法迁移抛 ValueError；重复确认（同态自迁移）只累加字节，状态保持不变。
        已并入失败集合的块再收到装配回执属迟到事件（R42），丢弃不迁移，返回
        当前状态。
        """
        record = self._records.get((request_id, block_id))
        if record is None:
            raise KeyError(
                f"block {block_id!r} is not registered for request {request_id!r}"
            )
        if record.state is BlockState.FAILED and to_state is BlockState.ASSEMBLED:
            return record.state
        if to_state not in _ALLOWED[record.state]:
            raise ValueError(
                f"illegal transition {record.state.value}->{to_state.value} "
                f"for block {block_id!r} in request {request_id!r}"
            )
        if transferred_bytes:
            record.transferred_bytes += transferred_bytes
        record.state = to_state
        return record.state

    def snapshot(self, request_id: str) -> BlockSnapshot:
        """返回指定请求的完成块集合、失败块集合与按块序的连续前缀深度。

        完成集合按已装配计，已收未装配的块不计；失败集合记失败态的块。前缀
        从块序 0 起连续数出已装配的块，遇到第一个非已装配块（含失败、已收
        未装配、在飞与未发起）停止，中间失败会截断前缀。不同请求各自成表，
        前缀深度不跨请求混算。
        """
        records = [
            r for r in self._records.values() if r.request_id == request_id
        ]
        completed = frozenset(r.block_id for r in records if r.state in _DONE)
        failed = frozenset(r.block_id for r in records if r.state is BlockState.FAILED)
        by_seq = {r.block_seq: r for r in records}
        depth = 0
        while True:
            record = by_seq.get(depth)
            if record is None or record.state not in _DONE:
                break
            depth += 1
        return BlockSnapshot(
            completed_block_ids=completed,
            failed_block_ids=failed,
            prefix_depth=depth,
        )