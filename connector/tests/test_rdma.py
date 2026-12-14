"""RDMA 数据通道：通道装配、条带化、落点选择、回执与撤读、CRC 比对（D185、D184、R118、R119）。"""

import threading
import time
from types import SimpleNamespace

import pytest

from kvferry_connector.buffer import Slot
from kvferry_connector.config import TransferConfig
from kvferry_connector.frame import crc32c
from kvferry_connector.lookup import LookupResult
from kvferry_connector.rdma import (
    LANDING_HBM,
    LANDING_HOST,
    HbmStagingPool,
    LoopbackVerbs,
    RdmaChannel,
    RdmaError,
    RdmaQpGroup,
    RdmaTransferEngine,
    TopologyProbe,
    select_landing,
)

BLOCK_BYTES = 64 * 1024
RKEY = 42
HALF = BLOCK_BYTES // 2


def _h(index: int) -> str:
    return f"{index:064x}"


def _remote_for(
    hashes: list[str],
) -> tuple[dict[int, bytes], dict[str, int], dict[str, int]]:
    """远端注册内存模拟：块哈希到地址与源端 CRC 的映射（D184、R118）。"""
    remote: dict[int, bytes] = {}
    addrs: dict[str, int] = {}
    crcs: dict[str, int] = {}
    for index, block_hash in enumerate(hashes):
        data = bytes([index]) * BLOCK_BYTES
        addr = 0x1000 + index * BLOCK_BYTES
        remote[addr] = data
        addrs[block_hash] = addr
        crcs[block_hash] = crc32c(data)
    return remote, addrs, crcs


def _reader(remote: dict[int, bytes]):
    def read(addr: int, rkey: int, length: int) -> bytes | None:
        if rkey != RKEY:
            return None
        data = remote.get(addr)
        return data[:length] if data is not None else None

    return read


def _slot(index: int) -> Slot:
    return Slot(index, memoryview(bytearray(BLOCK_BYTES)))


class _ManualProvider:
    """测试槽供给：按块 id 返回预造槽，等价调度器出队预占的槽（D63）。"""

    def __init__(self, slots: dict[str, Slot]) -> None:
        self._slots = slots

    def __call__(self, block_id: str) -> Slot | None:
        return self._slots.get(block_id)


class _Recorder:
    """通道完成与失败回调记录，任一终态触发事件。"""

    def __init__(self) -> None:
        self.completed: list[tuple[str, str, int, bytes]] = []
        self.failed: list[tuple[str, str, str]] = []
        self.event = threading.Event()

    def on_complete(
        self, block_id: str, request_id: str, slot: Slot, nbytes: int
    ) -> None:
        self.completed.append((block_id, request_id, nbytes, bytes(slot.view[:nbytes])))
        self.event.set()

    def on_failed(self, block_id: str, request_id: str, reason: str) -> None:
        self.failed.append((block_id, request_id, reason))
        self.event.set()


class _AllowDirectProbe(TopologyProbe):
    """拓扑允许 GPUDirect RDMA 的探针替身（D185、R119）。"""

    def direct_hbm_allowed(self) -> bool:
        return True


class _DenyDirectProbe(TopologyProbe):
    """拓扑不允许直落显存的探针替身，回环形态缺省口径。"""

    def direct_hbm_allowed(self) -> bool:
        return False


class _AcsInterceptProbe(_AllowDirectProbe):
    """ACS 重路由拦截 P2P 直写的探针替身（R119）。"""

    def acs_intercepts(self) -> bool:
        return True


class _FakeReceipt:
    """回执客户端替身：记录读完成回执与撤读通知（D184）。"""

    def __init__(self) -> None:
        self.completes: list[tuple[str, list[str], str]] = []
        self.aborts: list[tuple[str, list[str]]] = []
        self.fail = False

    def complete_read(self, request_id: str, block_ids: list[str], status: str) -> bool:
        if self.fail:
            return False
        self.completes.append((request_id, list(block_ids), status))
        return True

    def abort_read(self, request_id: str, block_ids: list[str]) -> bool:
        if self.fail:
            return False
        self.aborts.append((request_id, list(block_ids)))
        return True

    def close(self) -> None:
        pass


class _FakeLookup:
    """批量查询替身：命中项携带注册地址、rkey 与源端 CRC（D57、D184）。"""

    def __init__(self, addrs: dict[str, int], crcs: dict[str, int]) -> None:
        self._addrs = addrs
        self._crcs = crcs

    def lookup(self, hashes: list[str]) -> list[LookupResult]:
        return [
            LookupResult(
                block_hash=h,
                found=True,
                block_bytes=BLOCK_BYTES,
                mem_addr=self._addrs[h],
                rkey=RKEY,
                source_crc=self._crcs[h],
            )
            for h in hashes
        ]


def _make_channel(
    reader,
    slots: list[Slot],
    *,
    qp_count: int = 2,
    threshold: int = 0,
    verify_crc: bool = True,
    provider: _ManualProvider | None = None,
    recorder: _Recorder | None = None,
    exchange_addr="peer:9101",
) -> tuple[RdmaChannel, LoopbackVerbs, _Recorder]:
    device = LoopbackVerbs(reader)
    recorder = recorder or _Recorder()
    channel = RdmaChannel(
        device=device,
        qp_count=qp_count,
        exchange_addr=exchange_addr,
        stripe_threshold_bytes=threshold,
        poll_batch=8,
        block_bytes=BLOCK_BYTES,
        slot_views=[slot.view for slot in slots],
        slot_provider=provider or _ManualProvider({}),
        on_complete=recorder.on_complete,
        on_failed=recorder.on_failed,
        verify_crc=verify_crc,
    )
    return channel, device, recorder


def _make_engine(
    hashes: list[str],
    *,
    qp_count: int = 2,
    threshold_mib: int = 64,
    hbm_mib: int | None = None,
    probe: TopologyProbe | None = None,
    receipt: _FakeReceipt | None = None,
    cap: int | None = None,
    done_events: list | None = None,
    abort_events: list | None = None,
):
    remote, addrs, crcs = _remote_for(hashes)
    device = LoopbackVerbs(_reader(remote))
    lookup = _FakeLookup(addrs, crcs)
    receipt = receipt if receipt is not None else _FakeReceipt()
    copies: list[tuple[str, bytes]] = []
    cfg = TransferConfig(
        transfer_path="rdma",
        recv_buffer_mib=1,
        inflight_blocks_cap=cap,
        rdma_qp_count=qp_count,
        rdma_stripe_threshold_mib=threshold_mib,
        rdma_hbm_pool_mib=hbm_mib,
        rdma_ack_timeout_ms=100,
    )
    engine = RdmaTransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr="127.0.0.1:9101",
        lookup=lookup,
        cfg=cfg,
        block_bytes=BLOCK_BYTES,
        device=device,
        topology=probe,
        receipt=receipt,
        hbm_device_copy=(lambda view, block_id: copies.append((block_id, bytes(view)))),
        on_abort=(abort_events.append if abort_events is not None else None),
        on_request_done=(done_events.append if done_events is not None else None),
    )
    return engine, device, receipt, remote


def _binding(request_id: str, hashes: list[str]) -> SimpleNamespace:
    return SimpleNamespace(
        request_id=request_id,
        block_hashes=tuple(hashes),
        block_size=16,
        start_block=0,
        matched_blocks=len(hashes),
        # 占位路径替身（D56）：无逐块期限与逐块来源，期限回退 deadline_ms。
        block_deadlines=(),
        block_nodes=(),
        source_node="sn-0",
        deadline_ms=None,
    )


def _wait_until(predicate, timeout_s: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return predicate()


# ------------------------------------------------------------- 通道装配


def test_channel_registers_mrs_once_and_posts_without_registration():
    """QP 数取配置、MR 每槽一次随组注册，传输路径无注册调用（D185）。"""
    slots = [_slot(i) for i in range(4)]
    remote, addrs, _ = _remote_for(["a", "b"])
    provider = _ManualProvider({"a": slots[0], "b": slots[1]})
    channel, device, recorder = _make_channel(
        _reader(remote), slots, qp_count=2, provider=provider
    )
    assert channel.qp_count == 2
    assert channel.mr_count == 4
    assert channel.group_count == 0

    channel.start()
    try:
        channel.read_block(
            request_id="r1",
            block_id="a",
            source_node="sn-0",
            remote_addr=addrs["a"],
            rkey=RKEY,
            crc=None,
        )
        assert recorder.event.wait(5)
        # 首次对接来源节点装配一组：QP 按配置数建立，MR 每槽注册一次（D185）。
        assert channel.group_count == 1
        assert device.mr_registrations == 4
        channel.read_block(
            request_id="r2",
            block_id="b",
            source_node="sn-0",
            remote_addr=addrs["b"],
            rkey=RKEY,
            crc=None,
        )
        assert _wait_until(lambda: len(recorder.completed) == 2)
        # 传输路径上 MR 注册不发生，复用既有组，注册计数不变（D185）。
        assert channel.group_count == 1
        assert device.mr_registrations == 4
    finally:
        channel.close()


def test_channel_shares_group_for_same_peer():
    """同一对端的多个来源节点共用一组：不重复建 QP 与 MR，也不重复改写同一
    storage QP（D185）。"""
    slots = [_slot(i) for i in range(2)]
    remote, addrs, _ = _remote_for(["a", "b"])
    provider = _ManualProvider({"a": slots[0], "b": slots[1]})
    channel, device, recorder = _make_channel(
        _reader(remote),
        slots,
        qp_count=2,
        provider=provider,
        exchange_addr="peer:9101",
    )
    channel.start()
    try:
        channel.read_block(
            request_id="r1",
            block_id="a",
            source_node="sn-0",
            remote_addr=addrs["a"],
            rkey=RKEY,
            crc=None,
        )
        assert recorder.event.wait(5)
        channel.read_block(
            request_id="r2",
            block_id="b",
            source_node="sn-1",
            remote_addr=addrs["b"],
            rkey=RKEY,
            crc=None,
        )
        assert _wait_until(lambda: len(recorder.completed) == 2)
        assert channel.group_count == 1
        assert device.mr_registrations == 2
    finally:
        channel.close()


def test_channel_groups_qps_by_peer_address():
    """不同对端各建一组：QP 与 MR 各自装配，READ 落对应组的 QP（D185）。"""
    slots = [_slot(i) for i in range(2)]
    remote, addrs, _ = _remote_for(["a", "b"])
    provider = _ManualProvider({"a": slots[0], "b": slots[1]})
    peers = {"sn-0": "peer-a:9101", "sn-1": "peer-b:9101"}
    channel, device, recorder = _make_channel(
        _reader(remote),
        slots,
        qp_count=2,
        provider=provider,
        exchange_addr=lambda node: peers[node],
    )
    channel.start()
    try:
        channel.read_block(
            request_id="r1",
            block_id="a",
            source_node="sn-0",
            remote_addr=addrs["a"],
            rkey=RKEY,
            crc=None,
        )
        assert recorder.event.wait(5)
        channel.read_block(
            request_id="r2",
            block_id="b",
            source_node="sn-1",
            remote_addr=addrs["b"],
            rkey=RKEY,
            crc=None,
        )
        assert _wait_until(lambda: len(recorder.completed) == 2)
        assert channel.group_count == 2
        assert device.mr_registrations == 4
        # 段落到对应组的 QP：sn-0 组占 [0, 2)，sn-1 组占 [2, 4)。
        sn1_logs = [log for log in device.read_log if log[1] == addrs["b"]]
        assert {log[0] for log in sn1_logs} == {2, 3}
    finally:
        channel.close()


def test_read_block_single_segment():
    """不超阈值单段读完，落点数据与远端一致（D185）。"""
    slots = [_slot(0)]
    remote, addrs, _ = _remote_for(["a"])
    provider = _ManualProvider({"a": slots[0]})
    channel, device, recorder = _make_channel(
        _reader(remote), slots, qp_count=2, threshold=BLOCK_BYTES, provider=provider
    )
    channel.start()
    try:
        channel.read_block(
            request_id="r",
            block_id="a",
            source_node="sn-0",
            remote_addr=addrs["a"],
            rkey=RKEY,
            crc=None,
        )
        assert recorder.event.wait(5)
        assert recorder.failed == []
        block_id, request_id, nbytes, payload = recorder.completed[0]
        assert (block_id, request_id, nbytes) == ("a", "r", BLOCK_BYTES)
        assert payload == remote[addrs["a"]]
        assert device.read_log == [(0, addrs["a"], 0, BLOCK_BYTES, "ok")]
    finally:
        channel.close()


def test_read_block_stripe_aggregates_segments():
    """超阈值按 QP 数拆段，完成按段聚合回块（D185）。"""
    slots = [_slot(0)]
    remote, addrs, _ = _remote_for(["a"])
    provider = _ManualProvider({"a": slots[0]})
    channel, device, recorder = _make_channel(
        _reader(remote), slots, qp_count=2, threshold=0, provider=provider
    )
    channel.start()
    try:
        channel.read_block(
            request_id="r",
            block_id="a",
            source_node="sn-0",
            remote_addr=addrs["a"],
            rkey=RKEY,
            crc=None,
        )
        assert recorder.event.wait(5)
        assert recorder.failed == []
        _, _, nbytes, payload = recorder.completed[0]
        assert nbytes == BLOCK_BYTES
        assert payload == remote[addrs["a"]]
        # 两段分别 post 到两个 QP，偏移与长度按均分拆分（D185）。
        assert [(log[0], log[2], log[3]) for log in device.read_log] == [
            (0, 0, HALF),
            (1, HALF, HALF),
        ]
        assert len(recorder.completed) == 1
    finally:
        channel.close()


def test_split_segments_single_qp_splits_above_wr_cap():
    """单 QP 且块超 2 GiB 也拆段，段长不超过单 WR 上限（R140）。"""
    channel, _, _ = _make_channel(
        _reader({}), [_slot(0)], qp_count=1, threshold=BLOCK_BYTES
    )
    total = 3 * 1024**3
    assert channel._split_segments(total) == [
        (0, 2 * 1024**3),
        (2 * 1024**3, 1024**3),
    ]


def test_split_segments_caps_length_and_covers_block():
    """多 QP 时按 QP 均分但段长不超过 2 GiB，段覆盖完整块（R140）。"""
    channel, _, _ = _make_channel(
        _reader({}), [_slot(0)], qp_count=2, threshold=BLOCK_BYTES
    )
    # 均分 2.5 GiB 被上限截到 2 GiB，末尾 1 GiB 覆盖完整块。
    assert channel._split_segments(5 * 1024**3) == [
        (0, 2 * 1024**3),
        (2 * 1024**3, 2 * 1024**3),
        (4 * 1024**3, 1024**3),
    ]


def test_split_segments_keeps_small_block_whole():
    """不超过阈值且不超过单 WR 上限的小块整段 post（D185、R140）。"""
    channel, _, _ = _make_channel(
        _reader({}), [_slot(0)], qp_count=2, threshold=BLOCK_BYTES
    )
    assert channel._split_segments(BLOCK_BYTES) == [(0, BLOCK_BYTES)]


def test_segment_failure_fails_whole_block():
    """任一段失败整块失败，其余段完成按迟到丢弃（D185）。"""
    slots = [_slot(0)]
    remote, addrs, _ = _remote_for(["a"])

    def reader(addr: int, rkey: int, length: int) -> bytes | None:
        # 第二段读失败，模拟远端拒绝（D185）。
        if length == HALF:
            return None
        return _reader(remote)(addr, rkey, length)

    provider = _ManualProvider({"a": slots[0]})
    channel, _device, recorder = _make_channel(
        reader, slots, qp_count=2, threshold=0, provider=provider
    )
    channel.start()
    try:
        channel.read_block(
            request_id="r",
            block_id="a",
            source_node="sn-0",
            remote_addr=addrs["a"],
            rkey=RKEY,
            crc=None,
        )
        assert recorder.event.wait(5)
        assert recorder.failed == [("a", "r", "read_error")]
        assert recorder.completed == []

    finally:
        channel.close()


def test_crc_mismatch_fails_block():
    """源端 CRC 不符整块失败（R118）。"""
    slots = [_slot(0)]
    remote, addrs, _ = _remote_for(["a"])
    provider = _ManualProvider({"a": slots[0]})
    channel, _device, recorder = _make_channel(
        _reader(remote), slots, qp_count=1, threshold=BLOCK_BYTES, provider=provider
    )
    channel.start()
    try:
        channel.read_block(
            request_id="r",
            block_id="a",
            source_node="sn-0",
            remote_addr=addrs["a"],
            rkey=RKEY,
            crc=0xDEADBEEF,
        )
        assert recorder.event.wait(5)
        assert recorder.failed == [("a", "r", "crc_mismatch")]
        assert recorder.completed == []
    finally:
        channel.close()


def test_crc_match_completes_block():
    """源端 CRC 相符块完成，比对只用随地址交换捎带的值（R118）。"""
    slots = [_slot(0)]
    remote, addrs, crcs = _remote_for(["a"])
    provider = _ManualProvider({"a": slots[0]})
    channel, _device, recorder = _make_channel(
        _reader(remote), slots, qp_count=1, threshold=BLOCK_BYTES, provider=provider
    )
    channel.start()
    try:
        channel.read_block(
            request_id="r",
            block_id="a",
            source_node="sn-0",
            remote_addr=addrs["a"],
            rkey=RKEY,
            crc=crcs["a"],
        )
        assert recorder.event.wait(5)
        assert recorder.failed == []
        assert recorder.completed[0][2] == BLOCK_BYTES
    finally:
        channel.close()


def test_abort_request_withdraws_pending_completions():
    """撤读逐 QP 撤未完成的段，完成事件不再上抛（D184）。"""
    slots = [_slot(0)]
    remote, addrs, _ = _remote_for(["a"])
    provider = _ManualProvider({"a": slots[0]})
    channel, device, recorder = _make_channel(
        _reader(remote), slots, qp_count=2, threshold=BLOCK_BYTES, provider=provider
    )
    try:
        # 不起轮询线程：完成事件滞留队列，等价未完成段（D184）。
        channel.read_block(
            request_id="r",
            block_id="a",
            source_node="sn-0",
            remote_addr=addrs["a"],
            rkey=RKEY,
            crc=None,
        )
        withdrawn = channel.abort_request("r", "sn-0")
        assert withdrawn == {"a"}
        assert device.poll(10, timeout_s=0.0) == []
        assert recorder.completed == [] and recorder.failed == []
        channel.abort_request("other", "sn-0")
        assert device.poll(10, timeout_s=0.0) == []
        # 撤读后整组 stale，下次取用重建 QP 组并重走 start_group 交换。
        group = channel.group_of("sn-0")
        assert group is not None and group.stale
        old_indices = [qp.index for qp in group.qps]
        rebuilt = channel.ensure_group("sn-0")
        assert rebuilt is group and not rebuilt.stale
        assert [qp.index for qp in rebuilt.qps] != old_indices
        # 旧组 QP 已在设备上销毁，不是留到 close。
        assert device.closed_groups[-1] == old_indices
    finally:
        channel.close()


def test_ensure_group_builds_once_under_concurrency(monkeypatch):
    """同一 exchange_addr 的 check-then-create 串行化，只建一组（D185）。"""
    device = LoopbackVerbs(None)
    calls = {"n": 0}
    entered = threading.Event()
    release = threading.Event()
    original = device.start_group

    def slow_start(source, addr, count):
        calls["n"] += 1
        entered.set()
        assert release.wait(2)
        return original(source, addr, count)

    monkeypatch.setattr(device, "start_group", slow_start)
    channel = RdmaChannel(
        device=device,
        qp_count=1,
        exchange_addr="peer:9101",
        stripe_threshold_bytes=0,
        poll_batch=8,
        block_bytes=BLOCK_BYTES,
        slot_views=[],
        slot_provider=lambda _block: None,
        on_complete=lambda *_args: None,
        on_failed=lambda *_args: None,
        verify_crc=False,
    )
    results: list[RdmaQpGroup] = []
    first = threading.Thread(target=lambda: results.append(channel.ensure_group("sn-0")))
    first.start()
    assert entered.wait(2)
    second = threading.Thread(target=lambda: results.append(channel.ensure_group("sn-0")))
    second.start()
    time.sleep(0.05)
    release.set()
    first.join(2)
    second.join(2)
    try:
        assert calls["n"] == 1
        assert len(results) == 2 and results[0] is results[1]
    finally:
        channel.close()


def test_group_reestablish_failure_fails_block_without_raising(monkeypatch):
    """重交换失败按块 RDMA 失败返回，不冒泡到 tick（D185）。"""
    slots = [_slot(0)]
    remote, addrs, _ = _remote_for(["a"])
    provider = _ManualProvider({"a": slots[0]})
    channel, device, recorder = _make_channel(
        _reader(remote), slots, qp_count=1, threshold=BLOCK_BYTES, provider=provider
    )
    try:
        channel.ensure_group("sn-0")
        channel.abort_request("r", "sn-0")
        assert channel.group_of("sn-0").stale

        def boom(*_args, **_kwargs):
            raise RdmaError("exchange down")

        monkeypatch.setattr(device, "start_group", boom)
        channel.read_block(
            request_id="r2",
            block_id="a",
            source_node="sn-0",
            remote_addr=addrs["a"],
            rkey=RKEY,
            crc=None,
        )
        assert recorder.failed and recorder.failed[0][:2] == ("a", "r2")
        assert recorder.failed[0][2].startswith("group_failed:")

        # 组已标记不可用，后续块快速失败且仍不外抛。
        channel.read_block(
            request_id="r3",
            block_id="a",
            source_node="sn-0",
            remote_addr=addrs["a"],
            rkey=RKEY,
            crc=None,
        )
        assert [item[1] for item in recorder.failed] == ["r2", "r3"]
    finally:
        channel.close()


# ------------------------------------------------------------- 落点选择


def test_landing_defaults_to_host_without_pool():
    """显存中转池未装配固定主机中转（D185、R119）。"""
    assert select_landing(_AllowDirectProbe(), None) == LANDING_HOST


def test_landing_selects_host_when_topology_denies_direct():
    """拓扑不支持直落显存时主机中转，复用共享 pinned 中转区（R119）。"""
    pool = HbmStagingPool(BLOCK_BYTES * 4, BLOCK_BYTES)
    assert select_landing(_DenyDirectProbe(), pool) == LANDING_HOST


def test_landing_selects_hbm_with_direct_topology():
    """拓扑允许且 ACS 不拦截时直落显存（D185、R119）。"""
    pool = HbmStagingPool(BLOCK_BYTES * 4, BLOCK_BYTES)
    assert select_landing(_AllowDirectProbe(), pool) == LANDING_HBM


def test_landing_selects_host_when_acs_intercepts():
    """ACS 重路由使 P2P 直写不可靠，落主机中转（R119）。"""
    pool = HbmStagingPool(BLOCK_BYTES * 4, BLOCK_BYTES)
    assert select_landing(_AcsInterceptProbe(), pool) == LANDING_HOST


# ------------------------------------------------------------- 引擎集成


def test_engine_completes_blocks_and_sends_receipt():
    """取回两块完成并发读完成回执（D185、D184、R118）。"""
    hashes = [_h(0), _h(1)]
    done_events: list = []
    engine, _device, receipt, remote = _make_engine(hashes, done_events=done_events)
    try:
        engine.register(_binding("req-1", hashes))
        engine.tick()
        assert _wait_until(lambda: len(done_events) == 1)
        event = done_events[0]
        assert event.completed_block_ids == frozenset(hashes)
        assert event.failed_block_ids == frozenset()
        for index, block_hash in enumerate(hashes):
            assert engine.state("req-1", block_hash) == "done"
            payload = engine.data(block_hash)
            assert payload is not None
            assert bytes(payload) == remote[0x1000 + index * BLOCK_BYTES]
        # 请求结束发读完成回执，字段为 request_id、block_ids 与 status（D184）。
        assert receipt.completes == [("req-1", hashes, "ok")]
        assert receipt.aborts == []
    finally:
        engine.close()


def test_engine_stripes_reads_by_qp_count():
    """条带阈值压到 0 时按 QP 数拆段聚合（D185）。"""
    hashes = [_h(0)]
    done_events: list = []
    engine, device, _receipt, _remote = _make_engine(
        hashes, threshold_mib=0, done_events=done_events
    )
    try:
        engine.register(_binding("req-1", hashes))
        engine.tick()
        assert _wait_until(lambda: len(done_events) == 1)
        offsets = {log[2] for log in device.read_log}
        assert offsets == {0, HALF}
        assert len(device.read_log) == 2
    finally:
        engine.close()


def test_receipt_failure_falls_back_to_rkey_overdue():
    """回执发送失败不重试，存储节点按 rkey 超期兜底回收（D60、D184）。"""
    hashes = [_h(0)]
    done_events: list = []
    receipt = _FakeReceipt()
    receipt.fail = True
    engine, _device, _receipt_ref, _remote = _make_engine(
        hashes, receipt=receipt, done_events=done_events
    )
    try:
        engine.register(_binding("req-1", hashes))
        engine.tick()
        assert _wait_until(lambda: len(done_events) == 1)
        assert receipt.completes == []
        assert done_events[0].completed_block_ids == frozenset(hashes)
    finally:
        engine.close()


def test_engine_abort_sends_abort_read_and_fails_pending():
    """撤读逐 QP 撤未完成段并同步通知存储节点（D184）。"""
    hashes = [_h(0), _h(1)]
    done_events: list = []
    abort_events: list = []
    engine, _device, receipt, _remote = _make_engine(
        hashes, cap=1, done_events=done_events, abort_events=abort_events
    )
    try:
        engine.register(_binding("req-1", hashes))
        engine.tick()
        assert _wait_until(lambda: engine.state("req-1", hashes[0]) == "done")
        engine.scheduler.abort_request("req-1", "deadline")
        assert _wait_until(lambda: bool(abort_events))
        event = abort_events[0]
        # 已装配块收进完成集合，未发起块并入失败集合（D59）。
        assert event.completed_block_ids == frozenset([hashes[0]])
        assert event.failed_block_ids == frozenset([hashes[1]])
        assert engine.state("req-1", hashes[1]) == "failed"
        # 撤读通知携带该请求全部暂存块（D184）；请求级终态另发失败回执。
        assert receipt.aborts == [("req-1", hashes)]
        assert receipt.completes == [("req-1", hashes, "failed")]
        assert _wait_until(lambda: len(done_events) == 1)
    finally:
        engine.close()


def test_engine_completes_when_lookup_entry_omits_source_crc():
    """LookupEntry 未捎带 source_crc 时完成不走整块 CRC 比对（D200、R118）。"""
    hashes = [_h(0)]
    done_events: list = []
    remote, addrs, _ = _remote_for(hashes)
    device = LoopbackVerbs(_reader(remote))
    lookup = SimpleNamespace(
        lookup=lambda hs: [
            LookupResult(
                block_hash=h,
                found=True,
                block_bytes=BLOCK_BYTES,
                mem_addr=addrs[h],
                rkey=RKEY,
                source_crc=None,
            )
            for h in hs
        ]
    )
    cfg = TransferConfig(
        transfer_path="rdma",
        recv_buffer_mib=1,
        rdma_qp_count=1,
        rdma_ack_timeout_ms=100,
    )
    engine = RdmaTransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr="127.0.0.1:9101",
        lookup=lookup,
        cfg=cfg,
        block_bytes=BLOCK_BYTES,
        device=device,
        receipt=_FakeReceipt(),
        on_request_done=done_events.append,
    )
    try:
        engine.register(_binding("req-1", hashes))
        engine.tick()
        assert _wait_until(lambda: len(done_events) == 1)
        assert done_events[0].completed_block_ids == frozenset(hashes)
        assert done_events[0].failed_block_ids == frozenset()
    finally:
        engine.close()


def test_register_rejects_blocks_without_address():
    """暂存未完成不回地址，登记按失败上报（D184）。"""
    hashes = [_h(0)]
    device = LoopbackVerbs(None)
    cfg = TransferConfig(
        transfer_path="rdma",
        recv_buffer_mib=1,
        rdma_qp_count=1,
        rdma_ack_timeout_ms=100,
    )
    lookup = SimpleNamespace(
        lookup=lambda hs: [
            LookupResult(block_hash=h, found=True, block_bytes=BLOCK_BYTES) for h in hs
        ]
    )
    engine = RdmaTransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr="127.0.0.1:9101",
        lookup=lookup,
        cfg=cfg,
        block_bytes=BLOCK_BYTES,
        device=device,
        receipt=_FakeReceipt(),
    )
    try:
        with pytest.raises(RuntimeError, match="rdma address"):
            engine.register(_binding("req-1", hashes))
    finally:
        engine.close()


def test_engine_defaults_qp_count_to_one():
    """缺省 QP 数与存储侧 DefaultRDMAQPCount 对齐为 1（D60、R142）。"""
    hashes = [_h(0)]
    remote, _addrs, _crcs = _remote_for(hashes)
    cfg = TransferConfig(transfer_path="rdma", recv_buffer_mib=1)
    engine = RdmaTransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr="127.0.0.1:9101",
        lookup=SimpleNamespace(lookup=lambda hs: []),
        cfg=cfg,
        block_bytes=BLOCK_BYTES,
        device=LoopbackVerbs(_reader(remote)),
        receipt=_FakeReceipt(),
    )
    try:
        assert engine.rdma_channel is not None
        assert engine.rdma_channel.qp_count == 1
    finally:
        engine.close()


def test_engine_hbm_landing_copies_on_device():
    """直落显存档读进显存中转池并设备内拷进 KV 块（D185、R119）。"""
    hashes = [_h(0)]
    done_events: list = []
    engine, _device, receipt, _remote = _make_engine(
        hashes, hbm_mib=1, probe=_AllowDirectProbe(), done_events=done_events
    )
    try:
        assert engine.landing_mode == LANDING_HBM
        engine.register(_binding("req-1", hashes))
        engine.tick()
        assert _wait_until(lambda: len(done_events) == 1)
        # CPU 不接触落点数据（R118 原因口径），data() 不返回快照；设备内
        # 拷贝的字节一致性由 test_engine_copies_visible_in_copies_list 覆盖。
        assert engine.data(hashes[0]) is None
        assert receipt.completes == [("req-1", hashes, "ok")]
        assert done_events[0].completed_block_ids == frozenset(hashes)
    finally:
        engine.close()


def test_engine_copies_visible_in_copies_list():
    """直落显存档的设备内拷贝回调收到与远端一致的字节（R119）。"""
    hashes = [_h(0)]
    done_events: list = []
    copies: list[tuple[str, bytes]] = []
    remote, addrs, crcs = _remote_for(hashes)
    device = LoopbackVerbs(_reader(remote))
    cfg = TransferConfig(
        transfer_path="rdma",
        recv_buffer_mib=1,
        rdma_qp_count=1,
        rdma_stripe_threshold_mib=BLOCK_BYTES,
        rdma_hbm_pool_mib=1,
        rdma_ack_timeout_ms=100,
    )
    engine = RdmaTransferEngine(
        storage_addr="127.0.0.1:9100",
        transfer_addr="127.0.0.1:9101",
        lookup=_FakeLookup(addrs, crcs),
        cfg=cfg,
        block_bytes=BLOCK_BYTES,
        device=device,
        topology=_AllowDirectProbe(),
        receipt=_FakeReceipt(),
        hbm_device_copy=lambda view, block_id: copies.append((block_id, bytes(view))),
        on_request_done=done_events.append,
    )
    try:
        engine.register(_binding("req-1", hashes))
        engine.tick()
        assert _wait_until(lambda: len(done_events) == 1)
        assert copies == [(hashes[0], remote[addrs[hashes[0]]])]
    finally:
        engine.close()


def test_engine_host_landing_by_default_probe():
    """回环形态缺省探针下落主机中转，快照供 data() 查询（R119）。"""
    hashes = [_h(0)]
    done_events: list = []
    engine, _device, _receipt, remote = _make_engine(
        hashes, probe=_DenyDirectProbe(), hbm_mib=1, done_events=done_events
    )
    try:
        assert engine.landing_mode == LANDING_HOST
        engine.register(_binding("req-1", hashes))
        engine.tick()
        assert _wait_until(lambda: len(done_events) == 1)
        payload = engine.data(hashes[0])
        assert payload is not None
        assert bytes(payload) == remote[0x1000]
    finally:
        engine.close()
