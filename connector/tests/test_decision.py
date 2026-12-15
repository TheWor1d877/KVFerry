"""决策客户端测试（D67/D68/D69/D70/R58/D56）。

call 与 clock 注入，gRPC 与时钟不真连；upstream 接线用假 lookup 与真
DecisionClient（call 注入假响应），覆盖三动作路径、超时降级与未配置降级。
"""

import logging
from types import SimpleNamespace

import grpc
import pytest
import torch
from vllm.config.kv_transfer import KVTransferConfig
from vllm.distributed.kv_transfer.kv_connector.v1 import KVConnectorRole
from vllm.sampling_params import SamplingParams
from vllm.v1.core.kv_cache_manager import KVCacheBlocks
from vllm.v1.core.kv_cache_utils import KVCacheBlock
from vllm.v1.kv_cache_interface import (
    FullAttentionSpec,
    KVCacheConfig,
    KVCacheGroupSpec,
)
from vllm.v1.request import Request

import kvferry_connector.upstream as upstream
from kvferry_connector import decision_pb2, storage_pb2
from kvferry_connector.decision import (
    ACTION_NOT_RETRIEVABLE,
    ACTION_RECOMPUTE,
    ACTION_RETRIEVE,
    DEFAULT_DECISION_RPC_TIMEOUT_MS,
    FORCE_ACTION_RECOMPUTE,
    FORCE_ACTION_RETRIEVE,
    DecisionClient,
    DecisionWarmup,
    GrpcDecisionClient,
    _parse,
)
from kvferry_connector.layout import BlockKeyScope, LayoutError
from kvferry_connector.lookup import LookupResult
from kvferry_connector.scheduler import ScheduledBlock
from kvferry_connector.upstream import (
    AssemblyHub,
    Binding,
    BindingPhase,
    KVFerryConnector,
    SchedulerRegistrar,
)

BLOCK_SIZE = 4

# 块键两段（D312）：决策查询与保留查询按它与逐块三段键同序展开。
SCOPE = BlockKeyScope("0123456789abcdef", (0, 0, 0))


class FakeClock:
    """可手动推进的单调时钟，返回毫秒。"""

    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


class FakeDecisionCall:
    """注入的决策调用：回放预设响应或抛错，记录请求与超时。"""

    def __init__(self, response=None, error=None) -> None:
        self.response = response
        self.error = error
        self.requests: list = []
        self.timeouts: list[float] = []

    def __call__(self, request, timeout):
        self.requests.append(request)
        self.timeouts.append(timeout)
        if self.error is not None:
            raise self.error
        return self.response


class FakeLookup:
    """命中查询假实现，记录调用供断言决策路径不再直查存储节点。"""

    def __init__(self, found: set[str]) -> None:
        self.found = found
        self.calls: list[list[str]] = []

    def lookup(self, block_hashes):
        hashes = list(block_hashes)
        self.calls.append(hashes)
        return [LookupResult(block_hash=h, found=h in self.found) for h in hashes]


class _DeadlineExceeded(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.DEADLINE_EXCEEDED


class _Unavailable(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.UNAVAILABLE


class _RecordingChannel:
    """记录 unary_unary 注册的方法名与调用参数的假 channel。"""

    def __init__(self) -> None:
        self.methods: list[str] = []
        self.calls: list[tuple] = []
        self.metadatas: list = []
        self.response = None

    def unary_unary(self, method, request_serializer=None, response_deserializer=None):
        self.methods.append(method)

        def invoke(request, timeout=None, metadata=None):
            self.calls.append((request, timeout))
            self.metadatas.append(metadata)
            return self.response

        return invoke


def _response(action, groups=(), reason=""):
    resp = decision_pb2.DecisionQueryResponse(action=action, reason=reason)
    for layer, blocks in groups:
        entry_group = resp.layer_blocks.add(layer=layer)
        for item in blocks:
            entry = entry_group.blocks.add()
            if len(item) == 3:
                block_hash, deadline_ms, node_id = item
                entry.node_id = node_id
            else:
                block_hash, deadline_ms = item
            entry.block_key.CopyFrom(SCOPE.key(block_hash).to_proto())
            entry.deadline_ms = deadline_ms
    return resp


def _hashes(count: int) -> list[bytes]:
    return [bytes([index]) * 32 for index in range(count)]


def _found(hashes: list[bytes]) -> set[str]:
    """命中扫描要求的驻留块集合：按决策响应给出的块构造。"""
    return {block_hash.hex() for block_hash in hashes}


def _real_request(request_id: str, hashes: list[bytes]) -> Request:
    return Request(
        request_id=request_id,
        prompt_token_ids=list(range(len(hashes) * BLOCK_SIZE + 1)),
        sampling_params=SamplingParams(max_tokens=2),
        pooling_params=None,
        block_hashes=list(hashes),
    )


def _real_blocks(block_ids: list[int]) -> KVCacheBlocks:
    return KVCacheBlocks(([KVCacheBlock(block_id=block_id) for block_id in block_ids],))


class _DummyFetch:
    """守卫测试用的占位接收侧视图。"""

    def block_bytes(self) -> int:
        return 64

    def state(self, request_id: str, block_hash: str) -> str:
        return "pending"

    def data(self, block_hash: str) -> memoryview | None:
        return None


@pytest.fixture()
def hub(monkeypatch):
    """每个用例独立的进程内装配中心，避免跨用例污染。"""
    fresh = AssemblyHub()
    monkeypatch.setattr(upstream, "_ASSEMBLY_HUB", fresh)
    yield fresh
    fresh.reset()


def _arm_hub(hub: AssemblyHub, *, registrar=None) -> None:
    hub.bind_worker(
        {"layer0": torch.zeros(8, 64, dtype=torch.uint8)},
        SimpleNamespace(
            num_blocks=8,
            kv_cache_tensors=[
                SimpleNamespace(
                    layers=["layer0"], offset=0, layer_stride=8 * 64, block_stride=64
                )
            ],
        ),
    )
    hub.bind_transfer(registrar=registrar, fetch=_DummyFetch())


def _make_connector(
    *,
    decision=None,
    queue_length_provider=None,
    lookup=None,
    registrar=lambda binding: None,
    clock=None,
    block_size: int = BLOCK_SIZE,
    extra_config: dict | None = None,
    force_action=None,
    drop_config_field: str | None = None,
) -> KVFerryConnector:
    extra = {
        "block_size": block_size,
        "model_identity": "Qwen/Qwen3-1.7B@r20261213",
    }
    if extra_config:
        extra.update(extra_config)
    cfg = KVTransferConfig(
        kv_connector="KVFerryConnector",
        kv_role="kv_consumer",
        kv_connector_extra_config=extra,
    )
    vllm_config = SimpleNamespace(
        kv_transfer_config=cfg,
        cache_config=SimpleNamespace(block_size=block_size, cache_dtype="auto"),
        model_config=SimpleNamespace(
            model="/models/test",
            dtype=torch.bfloat16,
            hf_config=SimpleNamespace(
                architectures=["LlamaForCausalLM"],
                num_hidden_layers=2,
                num_attention_heads=4,
                num_key_value_heads=2,
                head_dim=8,
            ),
        ),
        parallel_config=SimpleNamespace(
            tensor_parallel_size=1,
            pipeline_parallel_size=1,
            decode_context_parallel_size=1,
        ),
        attention_config=SimpleNamespace(backend=None, backend_per_kind={}),
    )
    # 引擎形态的 KV 缓存配置：布局指纹从中推导，块键三段才齐（D312）。
    kv_cache_config = KVCacheConfig(
        num_blocks=8,
        kv_cache_tensors=[],
        kv_cache_groups=[
            KVCacheGroupSpec(
                layer_names=["model.layers.0"],
                kv_cache_spec=FullAttentionSpec(
                    block_size=block_size,
                    num_kv_heads=2,
                    head_size=8,
                    dtype=torch.bfloat16,
                    max_tp_shards=1,
                ),
            )
        ],
        hash_block_size=block_size,
    )
    if drop_config_field is not None:
        delattr(vllm_config, drop_config_field)
    return KVFerryConnector(
        vllm_config,
        KVConnectorRole.SCHEDULER,
        kv_cache_config,
        lookup=lookup,
        decision=decision,
        queue_length_provider=queue_length_provider,
        registrar=registrar,
        clock=clock,
        block_size=block_size,
        force_action=force_action,
        hash_to_id=upstream._hash_to_text,
    )


# --------------------------------------------------------------- 请求组装（D67）


def test_connector_refuses_startup_when_layout_field_missing(hub):
    """布局推导取不到必需字段时拒绝启动并点名字段（D312）。"""
    _arm_hub(hub)

    with pytest.raises(LayoutError, match="attention_config"):
        _make_connector(drop_config_field="attention_config")


def test_request_carries_decision_fields():
    call = FakeDecisionCall(
        _response(decision_pb2.DECISION_ACTION_RECOMPUTE, reason="arithmetic")
    )
    client = DecisionClient(call, scope=SCOPE)
    outcome = client.query(
        prefix_hashes=["h1", "h2"],
        queue_length=3,
        request_id="r1",
        session="s1",
        trace_id="t1",
    )

    request = call.requests[0]
    # D67 前缀按三段键逐块携带，不再并行发裸哈希链。
    assert [key.block_hash for key in request.block_keys] == ["h1", "h2"]
    assert request.queue_length == 3  # D67 等待队列长度
    assert request.last_callback_ms == 0  # D67 上一次回调耗时，首请求为 0
    assert (request.trace_id, request.request_id, request.session) == ("t1", "r1", "s1")
    # decision_rpc_timeout_ms 缺省 100ms（D69）。
    assert call.timeouts == [DEFAULT_DECISION_RPC_TIMEOUT_MS / 1000.0]
    assert outcome.action == ACTION_RECOMPUTE and outcome.reason == "arithmetic"


def test_request_carries_hook_aggregates():
    """钩子聚合三项随请求携带（D88）：显式值直填，缺省零值表示无数据。"""
    call = FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_RECOMPUTE))
    client = DecisionClient(call, scope=SCOPE)
    client.query(
        prefix_hashes=["h1"],
        queue_length=1,
        last_avg_step_ms=50,
        last_decode_batch=8,
        last_prefill_tokens=1024,
    )
    request = call.requests[0]
    assert request.last_avg_step_ms == 50
    assert request.last_decode_batch == 8
    assert request.last_prefill_tokens == 1024
    client.query(prefix_hashes=["h2"], queue_length=1)
    request = call.requests[1]
    assert (
        request.last_avg_step_ms,
        request.last_decode_batch,
        request.last_prefill_tokens,
    ) == (0, 0, 0)


def test_request_carries_step_p50_ms():
    """步时间 p50 随请求携带（D136）：显式值直填，缺省零值表示无 p50 样本。"""
    call = FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_RECOMPUTE))
    client = DecisionClient(call, scope=SCOPE)
    client.query(prefix_hashes=["h1"], queue_length=1, last_step_p50_ms=1.37)
    assert call.requests[0].last_step_p50_ms == 1.37
    client.query(prefix_hashes=["h2"], queue_length=1)
    assert call.requests[1].last_step_p50_ms == 0


def test_callback_duration_lags_one_beat():
    clock = FakeClock(1000)
    calls: list = []

    def call(request, timeout):
        calls.append(request)
        clock.advance(12)  # 本次决策回调耗时 12ms
        return _response(decision_pb2.DECISION_ACTION_RECOMPUTE)

    client = DecisionClient(call, scope=SCOPE, clock=clock)
    client.query(prefix_hashes=["h1"], queue_length=0)
    assert client.last_callback_ms == 12

    client.query(prefix_hashes=["h1"], queue_length=0)

    # 请求携带上一拍测得的回调耗时（D67、D75）。
    assert calls[0].last_callback_ms == 0
    assert calls[1].last_callback_ms == 12


def test_callback_duration_keeps_submillisecond_precision():
    """回调耗时亚毫秒粒度（D136）：1.37ms 以毫秒小数记账，不被整毫秒截断。"""
    clock = FakeClock(1000)
    calls: list = []

    def call(request, timeout):
        calls.append(request)
        clock.advance(1.37)  # 本次决策回调耗时 1.37ms
        return _response(decision_pb2.DECISION_ACTION_RECOMPUTE)

    client = DecisionClient(call, scope=SCOPE, clock=clock)
    client.query(prefix_hashes=["h1"], queue_length=0)
    assert client.last_callback_ms == pytest.approx(1.37)

    client.query(prefix_hashes=["h1"], queue_length=0)

    assert calls[0].last_callback_ms == 0
    assert calls[1].last_callback_ms == pytest.approx(1.37)


def test_callback_timeout_duration_keeps_submillisecond_precision():
    """超时路径回调耗时同样保留毫秒小数（D75、D136）。"""
    clock = FakeClock(1000)
    calls: list = []

    def call(request, timeout):
        calls.append(request)
        clock.advance(0.5)
        raise TimeoutError("deadline exceeded")

    client = DecisionClient(call, scope=SCOPE, clock=clock)
    client.query(prefix_hashes=["h1"], queue_length=0)
    client.query(prefix_hashes=["h1"], queue_length=0)

    assert calls[1].last_callback_ms == 0.5


def test_timeout_duration_also_recorded_for_next_beat():
    clock = FakeClock(1000)
    calls: list = []

    def call(request, timeout):
        calls.append(request)
        clock.advance(150)
        raise TimeoutError("deadline exceeded")

    client = DecisionClient(call, scope=SCOPE, clock=clock)
    client.query(prefix_hashes=["h1"], queue_length=0)
    client.query(prefix_hashes=["h1"], queue_length=0)

    assert calls[1].last_callback_ms == 150  # 超时耗时同样计入下一拍（D75）


# --------------------------------------------------------------- 超时与不可达（D69、R58）


def test_timeout_returns_recompute_without_retry():
    calls: list = []

    def call(request, timeout):
        calls.append(request)
        raise TimeoutError("deadline exceeded")

    outcome = DecisionClient(call, scope=SCOPE).query(prefix_hashes=["h1"], queue_length=0)

    assert len(calls) == 1  # 不重试（D69）
    assert outcome.action == ACTION_RECOMPUTE and not outcome.blocks


def test_grpc_deadline_exceeded_counts_as_timeout():
    call = FakeDecisionCall(error=_DeadlineExceeded())
    outcome = DecisionClient(call, scope=SCOPE).query(prefix_hashes=["h1"], queue_length=0)

    assert outcome.action == ACTION_RECOMPUTE and outcome.reason == "timeout"


def test_unavailable_returns_recompute():
    call = FakeDecisionCall(error=_Unavailable())
    outcome = DecisionClient(call, scope=SCOPE).query(prefix_hashes=["h1"], queue_length=0)

    assert outcome.action == ACTION_RECOMPUTE and outcome.reason == "unavailable"


def test_timeout_logs_decision_timeout(caplog):
    def call(request, timeout):
        raise TimeoutError("deadline exceeded")

    client = DecisionClient(call, scope=SCOPE)
    with caplog.at_level(logging.WARNING, logger="kvferry_connector.decision"):
        client.query(
            prefix_hashes=["h1"], queue_length=0, request_id="r1", trace_id="t1"
        )

    record = caplog.records[-1]
    assert record.levelno == logging.WARNING
    message = record.getMessage()
    # 决策调用超时打点（9.1）：trace_id、request_id、reason、result。
    assert "result=timeout" in message
    assert "request_id=r1" in message and "trace_id=t1" in message


def test_query_logs_decision_query_fields(caplog):
    clock = FakeClock(100)
    call = FakeDecisionCall(
        _response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            groups=(
                (storage_pb2.BLOCK_LAYER_LOCAL, (("h1", 5000), ("h2", 5000))),
                (storage_pb2.BLOCK_LAYER_REMOTE, (("h3", 5100),)),
            ),
        )
    )
    client = DecisionClient(call, scope=SCOPE, clock=clock)
    with caplog.at_level(logging.INFO, logger="kvferry_connector.decision"):
        client.query(
            prefix_hashes=["h1", "h2", "h3"],
            queue_length=1,
            request_id="r1",
            session="s1",
            trace_id="t1",
        )
    clock.advance(7)

    record = caplog.records[-1]
    message = record.getMessage()
    # 决策查询返回打点（9.1）：trace_id、request_id、session、action、
    # prefix_depth、layer、duration_ms、result。
    assert "action=retrieve" in message and "prefix_depth=3" in message
    assert "layer=local,remote" in message and "result=ok" in message
    assert "session=s1" in message and "request_id=r1" in message


# --------------------------------------------------------------- 响应解析（D68、D70）


def test_retrieve_flattens_layer_blocks_in_prefix_order():
    call = FakeDecisionCall(
        _response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            groups=(
                (
                    storage_pb2.BLOCK_LAYER_LOCAL,
                    (("h1", 5000, "node-a"), ("h2", 5000, "node-a")),
                ),
                (storage_pb2.BLOCK_LAYER_REMOTE, (("h3", 5100, "node-b"),)),
            ),
        )
    )
    outcome = DecisionClient(call, scope=SCOPE).query(
        prefix_hashes=["h1", "h2", "h3"], queue_length=1
    )

    assert outcome.action == ACTION_RETRIEVE
    # 块顺序即前缀深度顺序，逐块期限与来源节点随块携带（D68、R54）。
    assert [b.block_hash for b in outcome.blocks] == ["h1", "h2", "h3"]
    assert [b.deadline_ms for b in outcome.blocks] == [5000, 5000, 5100]
    assert [b.node_id for b in outcome.blocks] == ["node-a", "node-a", "node-b"]
    assert outcome.layers == (("h1", "local"), ("h2", "local"), ("h3", "remote"))


# 分片布局（D312）：请求携带布局分片集，响应按块给出逐分片来源。
SHARD_SCOPE = BlockKeyScope(
    "0123456789abcdef", (0, 0, 0), ((0, 0, 0), (0, 0, 1))
)


def test_request_carries_layout_shard_set():
    """查询请求携带布局分片集（D312）：决策侧据它把逻辑块展开查索引。"""
    call = FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_RECOMPUTE))
    DecisionClient(call, scope=SHARD_SCOPE).query(prefix_hashes=["h1"], queue_length=1)

    request = call.requests[0]
    assert [
        (shard.pp_rank, shard.dcp_rank, shard.tp_rank) for shard in request.shards
    ] == [(0, 0, 0), (0, 0, 1)]


def test_response_carries_per_shard_source_nodes():
    """响应逐块带全部分片的来源节点（D312）：分片可落不同存储节点。"""
    response = decision_pb2.DecisionQueryResponse(
        action=decision_pb2.DECISION_ACTION_RETRIEVE
    )
    group = response.layer_blocks.add(layer=storage_pb2.BLOCK_LAYER_LOCAL)
    entry = group.blocks.add(deadline_ms=900)
    entry.block_key.CopyFrom(SHARD_SCOPE.key_of((0, 0, 0), "h1").to_proto())
    for shard, node in (((0, 0, 0), "node-a"), ((0, 0, 1), "node-b")):
        placement = entry.shards.add(node_id=node)
        placement.shard_id.CopyFrom(
            storage_pb2.ShardId(pp_rank=shard[0], dcp_rank=shard[1], tp_rank=shard[2])
        )

    outcome = DecisionClient(FakeDecisionCall(response), scope=SHARD_SCOPE).query(
        prefix_hashes=["h1"], queue_length=1
    )

    assert outcome.action == ACTION_RETRIEVE
    assert outcome.blocks[0].shard_nodes == (
        ((0, 0, 0), "node-a"),
        ((0, 0, 1), "node-b"),
    )


def test_recompute_carries_reason_and_not_retrievable_has_none():
    recompute = DecisionClient(
        FakeDecisionCall(
            _response(decision_pb2.DECISION_ACTION_RECOMPUTE, reason="deadline_short")
        ),
        scope=SCOPE,
    ).query(prefix_hashes=["h1"], queue_length=0)
    not_retrievable = DecisionClient(
        FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_NOT_RETRIEVABLE)),
        scope=SCOPE,
    ).query(prefix_hashes=["h1"], queue_length=0)

    # 原因只在重算时非空，不可取回为空（D68）；不可取回是正常裁决（D70）。
    assert recompute.action == ACTION_RECOMPUTE and recompute.reason == "deadline_short"
    assert not_retrievable.action == ACTION_NOT_RETRIEVABLE
    assert not_retrievable.reason == "" and not not_retrievable.blocks


def test_retrieve_without_blocks_degrades_to_recompute():
    outcome = DecisionClient(
        FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_RETRIEVE)),
        scope=SCOPE,
    ).query(prefix_hashes=["h1"], queue_length=0)

    assert outcome.action == ACTION_RECOMPUTE and outcome.reason == "empty_block_list"


def test_unspecified_action_degrades_to_recompute():
    outcome = DecisionClient(
        FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_UNSPECIFIED)),
        scope=SCOPE,
    ).query(prefix_hashes=["h1"], queue_length=0)

    assert outcome.action == ACTION_RECOMPUTE and outcome.reason == "unknown_action"


def test_grpc_decision_client_targets_query_method():
    channel = _RecordingChannel()
    channel.response = _response(decision_pb2.DECISION_ACTION_RECOMPUTE)
    client = GrpcDecisionClient(channel, timeout_ms=250, scope=SCOPE)
    outcome = client.query(prefix_hashes=["h1"], queue_length=2)

    assert channel.methods == [
        "/kvferry.decision.v1.DecisionQuery/QueryDecision",
        "/kvferry.decision.v1.DecisionQuery/QueryRetention",
    ]
    request, timeout = channel.calls[0]
    assert [key.block_hash for key in request.block_keys] == ["h1"]
    assert request.queue_length == 2
    assert timeout == 0.25
    assert outcome.action == ACTION_RECOMPUTE


# --------------------------------------------------------------- upstream 接线


def test_upstream_decision_retrieve_builds_binding_from_block_list(hub):
    _arm_hub(hub)
    hashes = _hashes(3)
    keys = [h.hex() for h in hashes]
    lookup = FakeLookup(_found(hashes[:2]))
    call = FakeDecisionCall(
        _response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            groups=(
                (storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000), (keys[1], 5100))),
            ),
        )
    )
    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        queue_length_provider=lambda: 2,
        lookup=lookup,
        clock=FakeClock(0),
    )
    request = _real_request("r1", hashes)

    tokens, is_async = connector.get_num_new_matched_tokens(request, 0)

    assert (tokens, is_async) == (8, False)  # D112 层间流水同步放行口径
    # 先扫描存储建位图，再带位图与驻留段发决策查询。
    assert lookup.calls == [keys]
    decision_request = call.requests[0]
    # 块标识只有三段键一条来源，同序展开前缀，调度侧分片取 (0, 0, 0)（D312）。
    assert [key.block_hash for key in decision_request.block_keys] == keys
    assert {key.layout_id for key in decision_request.block_keys} == {SCOPE.layout_id}
    assert {
        (key.shard_id.pp_rank, key.shard_id.dcp_rank, key.shard_id.tp_rank)
        for key in decision_request.block_keys
    } == {(0, 0, 0)}
    assert decision_request.queue_length == 2
    assert decision_request.bitmap_blocks == len(keys)
    assert decision_request.hit_bitmap == b"\x03"
    # 位图 miss 块以单块段随查询发出（D303）：块 2 本机 miss（sink 下沉远端），
    # 决策按跨机候选裁决进段。
    assert tuple(
        (segment.start_block, segment.block_count)
        for segment in decision_request.segments
    ) == ((0, 2), (2, 1))

    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)

    binding = connector._bindings["r1"]
    assert binding.phase is BindingPhase.TRANSFERRING
    assert binding.mappings[0].block_hash == keys[0]
    # 决策输出的逐块期限随块下发（D56、D68）。
    assert binding.block_deadlines == (5000, 5100)


def test_upstream_decision_deadlines_reattach_to_alloc_clock(hub):
    """块期限在传输登记时重锚到登记时刻（D214）。

    决策期限锚在决策查询时刻；查询与传输登记之间隔着 vLLM 调度放行
    （update_state_after_alloc），等待期内传输未开始、重算也未开始。登记
    时以锚点取出相对预算再重锚，决策下发的预算不被调度等待吃掉，入队即
    过期的立即撤读不再发生。
    """
    _arm_hub(hub)
    hashes = _hashes(3)
    keys = [h.hex() for h in hashes]
    clock = FakeClock(2000)
    call = FakeDecisionCall(
        _response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            groups=(
                (storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000), (keys[1], 5100))),
            ),
        )
    )
    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE, clock=FakeClock(1000)),
        lookup=FakeLookup(_found(hashes[:2])),
        clock=clock,
    )
    request = _real_request("r1", hashes)

    tokens, is_async = connector.get_num_new_matched_tokens(request, 0)
    assert (tokens, is_async) == (8, False)

    # 决策到登记之间引擎调度等待 3 秒：预算取查询锚点差值 3000/3100ms，
    # 登记时刻 5000 重锚为 8000/8100。
    clock.advance(3000)
    connector.update_state_after_alloc(request, _real_blocks([7, 8]), 8)

    binding = connector._bindings["r1"]
    assert binding.deadline_ms == 8000
    assert binding.block_deadlines == (8000, 8100)


def test_upstream_decision_excludes_hbm_hit_prefix(hub):
    _arm_hub(hub)
    hashes = _hashes(4)
    keys = [h.hex() for h in hashes]
    call = FakeDecisionCall(
        _response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            groups=(
                (storage_pb2.BLOCK_LAYER_LOCAL, ((keys[1], 5000), (keys[2], 5000))),
            ),
        )
    )
    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE),
        lookup=FakeLookup(_found(hashes[1:3])),
        clock=FakeClock(),
    )
    request = _real_request("r1", hashes)

    tokens, is_async = connector.get_num_new_matched_tokens(request, BLOCK_SIZE)

    assert (tokens, is_async) == (8, False)  # D112 层间流水同步放行口径
    # HBM 已命中的前缀不进决策查询（D67）：prefix 只含剩余两块。
    assert [key.block_hash for key in call.requests[0].block_keys] == keys[1:]


def test_upstream_decision_recompute_returns_zero(hub):
    _arm_hub(hub)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    lookup = FakeLookup(set(keys))
    call = FakeDecisionCall(
        _response(decision_pb2.DECISION_ACTION_RECOMPUTE, reason="deadline_short")
    )
    connector = _make_connector(decision=DecisionClient(call, scope=SCOPE), lookup=lookup)
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    # 先扫描存储建位图，再由决策动作决定是否取回。
    assert lookup.calls == [keys]


def test_upstream_decision_not_retrievable_returns_zero(hub):
    _arm_hub(hub)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    lookup = FakeLookup(set(keys))
    call = FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_NOT_RETRIEVABLE))
    connector = _make_connector(decision=DecisionClient(call, scope=SCOPE), lookup=lookup)
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    assert lookup.calls == [keys]


def test_upstream_decision_timeout_returns_zero(hub):
    _arm_hub(hub)
    hashes = _hashes(2)
    calls: list = []

    def call(request, timeout):
        calls.append(request)
        raise TimeoutError("deadline exceeded")

    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE), lookup=FakeLookup(_found(hashes))
    )
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    assert len(calls) == 1  # 超时不重试不阻塞，请求走重算（D69、R58）


def test_upstream_decision_hash_mismatch_returns_zero(hub):
    _arm_hub(hub)
    hashes = _hashes(2)
    call = FakeDecisionCall(
        _response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            groups=((storage_pb2.BLOCK_LAYER_LOCAL, (("wrong-hash", 5000),)),),
        )
    )
    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE), lookup=FakeLookup(_found(hashes))
    )
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)


def test_upstream_decision_blocks_truncated_to_remaining_tokens(hub):
    _arm_hub(hub)
    hashes = _hashes(4)
    keys = [h.hex() for h in hashes]
    call = FakeDecisionCall(
        _response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            groups=((storage_pb2.BLOCK_LAYER_LOCAL, tuple((k, 5000) for k in keys)),),
        )
    )
    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE),
        lookup=FakeLookup(_found(hashes)),
        clock=FakeClock(),
    )
    request = SimpleNamespace(
        request_id="r1",
        block_hashes=hashes,
        num_tokens=10,  # 10 token 只够 2 块
    )

    tokens, is_async = connector.get_num_new_matched_tokens(request, 0)

    assert (tokens, is_async) == (8, False)  # D112 层间流水同步放行口径


def test_upstream_decision_carries_per_block_nodes(hub):
    _arm_hub(hub)
    hashes = _hashes(4)
    keys = [h.hex() for h in hashes]
    call = FakeDecisionCall(
        _response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            groups=(
                (
                    storage_pb2.BLOCK_LAYER_LOCAL,
                    ((keys[0], 5000, "node-a"), (keys[1], 5000, "node-a")),
                ),
                (storage_pb2.BLOCK_LAYER_LOCAL, ((keys[2], 5000, "node-b"),)),
            ),
        )
    )
    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE),
        lookup=FakeLookup(_found(hashes[:3])),
        clock=FakeClock(),
    )
    request = _real_request("r1", hashes)

    tokens, is_async = connector.get_num_new_matched_tokens(request, 0)

    assert (tokens, is_async) == (12, False)  # D112 层间流水同步放行口径
    connector.update_state_after_alloc(request, _real_blocks([7, 8, 9]), 12)

    binding = connector._bindings["r1"]
    # 决策响应的来源节点随块解析（D68），供调度登记按节点拆条（D56）。
    assert binding.block_nodes == ("node-a", "node-a", "node-b")


def test_upstream_decision_carries_must_fetch_policy(hub):
    """kvferry_policy=must_fetch 的请求策略随决策查询携带承诺标记（D126、D84）。"""
    _arm_hub(hub)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    call = FakeDecisionCall(
        _response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            groups=((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
        )
    )
    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE), lookup=FakeLookup(_found(hashes[:1]))
    )
    request = _real_request("r1", hashes)
    request.kv_transfer_params = {"kvferry_policy": "must_fetch"}

    assert connector.get_num_new_matched_tokens(request, 0) == (
        4,
        False,
    )  # D112 层间流水同步放行口径

    assert call.requests[0].must_fetch is True


def test_upstream_decision_must_fetch_defaults_false(hub):
    """pin 与 release 不构成承诺（D126），缺省键同样不携带；pin 随查询携带
    会话策略（D295），release 在入口短路发解除信号（D296）。"""
    _arm_hub(hub)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    call = FakeDecisionCall(
        _response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            groups=((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
        )
    )
    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE),
        lookup=FakeLookup(_found(hashes[:1])),
        clock=FakeClock(),
    )

    request = _real_request("r-pin", hashes)
    request.kv_transfer_params = {"kvferry_policy": "pin"}
    assert connector.get_num_new_matched_tokens(request, 0) == (
        4,
        False,
    )  # D112 层间流水同步放行口径

    request = _real_request("r-none", hashes)
    assert connector.get_num_new_matched_tokens(request, 0) == (
        4,
        False,
    )  # D112 层间流水同步放行口径

    request = _real_request("r-release", hashes)
    request.kv_transfer_params = {"kvferry_policy": "release"}
    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)

    # pin 走命中查询携带 PIN 策略，缺省走命中查询落 UNSPECIFIED，两笔 must_fetch
    # 都是 False（D126）；release 只发一笔空前缀信号查询（D296）。
    assert [req.must_fetch for req in call.requests] == [False, False, False]
    assert call.requests[0].session_policy == decision_pb2.SESSION_POLICY_PIN
    assert call.requests[1].session_policy == decision_pb2.SESSION_POLICY_UNSPECIFIED
    assert call.requests[2].session_policy == decision_pb2.SESSION_POLICY_RELEASE
    assert list(call.requests[2].block_keys) == []


def test_upstream_release_without_decision_is_silent(hub):
    """未配置决策客户端时 release 请求静默放行（D296）：返回无外部命中，不发
    查询不报错，解除由闲置清扫与节点侧 pin TTL 兜底（D256）。"""
    _arm_hub(hub)
    hashes = _hashes(2)
    connector = _make_connector(lookup=FakeLookup(_found(hashes[:1])))
    request = _real_request("r-release", hashes)
    request.kv_transfer_params = {"kvferry_policy": "release"}

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)


def test_upstream_decision_carries_force_action_from_extra_config(hub):
    """kv_connector_extra_config 注入的强制取回旁路动作随决策查询携带（D125）。

    bench 强制对照组（fetch-all）经装配层 extra_config 下发，决策侧跳过仲裁
    直接输出动作并标 bypass。
    """
    _arm_hub(hub)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    call = FakeDecisionCall(
        _response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            groups=((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
        )
    )
    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE),
        lookup=FakeLookup(_found(hashes[:1])),
        extra_config={"force_action": decision_pb2.FORCE_ACTION_RETRIEVE},
    )
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (
        4,
        False,
    )  # D112 层间流水同步放行口径

    assert call.requests[0].force_action == decision_pb2.FORCE_ACTION_RETRIEVE


def test_upstream_decision_carries_force_action_recompute_param(hub):
    """构造参数注入的强制重算旁路动作随决策查询携带（D125）。"""
    _arm_hub(hub)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    call = FakeDecisionCall(
        _response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            groups=((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
        )
    )
    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE),
        lookup=FakeLookup(_found(hashes[:1])),
        force_action=decision_pb2.FORCE_ACTION_RECOMPUTE,
    )
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (
        4,
        False,
    )  # D112 层间流水同步放行口径

    assert call.requests[0].force_action == decision_pb2.FORCE_ACTION_RECOMPUTE


def test_upstream_decision_force_action_defaults_unspecified(hub):
    """未注入 force_action 时查询不带旁路动作（kvferry 组走真实仲裁，D125）。"""
    _arm_hub(hub)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    call = FakeDecisionCall(
        _response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            groups=((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
        )
    )
    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE),
        lookup=FakeLookup(_found(hashes[:1])),
        clock=FakeClock(),
    )
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (
        4,
        False,
    )  # D112 层间流水同步放行口径

    assert call.requests[0].force_action == decision_pb2.FORCE_ACTION_UNSPECIFIED


def test_upstream_decision_assembly_carries_replica_id_from_extra_config(
    hub, monkeypatch
):
    """kv_connector_extra_config 的 replica_id 随装配后的决策查询携带（D67、D117）。

    装配处与 gear_reporter 的 replica_id 同源取键（D99），档位读数按副本标识
    取槽（D116）；决策客户端经 _build_decision 从 extra_config 取值传入。
    """
    _arm_hub(hub)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    channel = _RecordingChannel()
    channel.response = _response(
        decision_pb2.DECISION_ACTION_RETRIEVE,
        groups=((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
    )
    monkeypatch.setattr(upstream.grpc, "insecure_channel", lambda address: channel)
    connector = _make_connector(
        lookup=FakeLookup(_found(hashes[:1])),
        extra_config={
            "decision_addr": "127.0.0.1:1",
            "replica_id": "replica-1",
            "layered_prefill_enabled": False,
        },
        clock=FakeClock(),
    )
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (4, True)

    request_pb, _ = channel.calls[0]
    assert request_pb.replica_id == "replica-1"
    # 装配出的决策客户端与连接器共用构造期推得的块键两段（D312）。
    assert connector._scope is not None
    assert connector._scope.shard_id == (0, 0, 0)
    assert connector._decision._scope == connector._scope
    assert [key.layout_id for key in request_pb.block_keys] == [
        connector._scope.layout_id
    ] * len(keys)


def test_upstream_decision_assembly_replica_id_defaults_empty(hub, monkeypatch):
    """未配置 replica_id 键时决策查询副本标识为空（D116：空标识按满额缺省口径）。"""
    _arm_hub(hub)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    channel = _RecordingChannel()
    channel.response = _response(
        decision_pb2.DECISION_ACTION_RETRIEVE,
        groups=((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
    )
    monkeypatch.setattr(upstream.grpc, "insecure_channel", lambda address: channel)
    connector = _make_connector(
        lookup=FakeLookup(_found(hashes[:1])),
        extra_config={"decision_addr": "127.0.0.1:1", "layered_prefill_enabled": False},
        clock=FakeClock(),
    )
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (4, True)

    request_pb, _ = channel.calls[0]
    assert request_pb.replica_id == ""


def test_upstream_force_action_retrieve_walks_recompute_on_fallback(hub):
    """强制取回但决策侧枚举不可行退回重算：响应为重算无块列表，连接器走重算不取回（D125）。

    decision 侧旁路枚举判不可取回时退回重算语义直接输出重算，不制造空块列表
    响应；connector 按重算动作走引擎原生路径，空块列表 decision_zero 放弃取回
    分支不再被旁路场景触发。
    """
    _arm_hub(hub)
    hashes = _hashes(2)
    call = FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_RECOMPUTE))
    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE),
        lookup=FakeLookup(_found(hashes)),
        extra_config={"force_action": decision_pb2.FORCE_ACTION_RETRIEVE},
    )
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    assert call.requests[0].force_action == decision_pb2.FORCE_ACTION_RETRIEVE


def test_upstream_force_action_recompute_walks_recompute(hub):
    """强制重算旁路：决策输出重算无块列表，连接器照常走重算（D125 recompute 旁路无需块列表）。"""
    _arm_hub(hub)
    hashes = _hashes(2)
    call = FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_RECOMPUTE))
    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE),
        lookup=FakeLookup(_found(hashes)),
        extra_config={"force_action": decision_pb2.FORCE_ACTION_RECOMPUTE},
    )
    request = _real_request("r1", hashes)

    assert connector.get_num_new_matched_tokens(request, 0) == (0, False)
    assert call.requests[0].force_action == decision_pb2.FORCE_ACTION_RECOMPUTE


def test_upstream_without_decision_addr_keeps_storage_lookup(hub):
    _arm_hub(hub)
    hashes = _hashes(2)
    keys = [h.hex() for h in hashes]
    lookup = FakeLookup(set(keys))
    connector = _make_connector(lookup=lookup)
    request = _real_request("r1", hashes)

    tokens, is_async = connector.get_num_new_matched_tokens(request, 0)

    # 未配置 decision_addr：直查存储节点，占位决策命中多少取多少（向后兼容）。
    assert (tokens, is_async) == (8, False)  # D112 层间流水同步放行口径
    assert lookup.calls == [keys]
    assert connector._decision is None


# --------------------------------------------------------------- 逐块期限进调度（D56）


def test_scheduler_registrar_passes_per_block_deadlines():
    enqueued: list[tuple[str, list, str]] = []

    class _FakeScheduler:
        def enqueue(self, request_id, blocks, source_node):
            enqueued.append((request_id, list(blocks), source_node))

        def tick(self):
            pass

    binding = Binding(
        request_id="r1",
        block_hashes=("h1", "h2"),
        block_size=BLOCK_SIZE,
        start_block=0,
        matched_blocks=2,
        source_node="node-a",
        deadline_ms=9999,
        block_deadlines=(5000, 5100),
        num_computed_tokens=0,
        external_tokens=8,
    )
    SchedulerRegistrar(_FakeScheduler(), "node-a")(binding)

    request_id, blocks, source_node = enqueued[0]
    # 块序即前缀深度顺序，决策输出的逐块期限随块下发（D56、D68）。
    assert blocks == [("h1", 0, 5000), ("h2", 1, 5100)]
    assert source_node == "node-a"


def test_scheduler_registrar_splits_commands_by_source_node():
    enqueued: list[tuple[str, list, str]] = []

    class _FakeScheduler:
        def enqueue(self, request_id, blocks, source_node):
            enqueued.append((request_id, list(blocks), source_node))

        def tick(self):
            pass

    binding = Binding(
        request_id="r1",
        block_hashes=("h1", "h2", "h3"),
        block_size=BLOCK_SIZE,
        start_block=0,
        matched_blocks=3,
        source_node="node-a",
        deadline_ms=5000,
        block_deadlines=(5000, 5000, 5000),
        block_nodes=("node-a", "node-a", "node-b"),
        num_computed_tokens=0,
        external_tokens=12,
    )
    SchedulerRegistrar(_FakeScheduler(), "node-a")(binding)

    # 两节点拆成两条指令，request_id 同值（D56、D71）。
    assert [(rid, node) for rid, _, node in enqueued] == [
        ("r1", "node-a"),
        ("r1", "node-b"),
    ]
    # 组内块序保持前缀深度顺序，各指令块期限同值（D56、D68、D71）。
    assert enqueued[0][1] == [("h1", 0, 5000), ("h2", 1, 5000)]
    assert enqueued[1][1] == [("h3", 2, 5000)]


def test_scheduler_registrar_empty_node_falls_back_to_source(hub=None):
    enqueued: list[tuple[str, list, str]] = []

    class _FakeScheduler:
        def enqueue(self, request_id, blocks, source_node):
            enqueued.append((request_id, list(blocks), source_node))

        def tick(self):
            pass

    binding = Binding(
        request_id="r1",
        block_hashes=("h1", "h2"),
        block_size=BLOCK_SIZE,
        start_block=0,
        matched_blocks=2,
        source_node="node-a",
        deadline_ms=5000,
        block_deadlines=(5000, 5000),
        block_nodes=("", ""),
        num_computed_tokens=0,
        external_tokens=8,
    )
    SchedulerRegistrar(_FakeScheduler(), "node-a")(binding)

    # 来源节点空串回退统一来源节点，合并为一条指令（D56）。
    assert len(enqueued) == 1
    assert enqueued[0] == ("r1", [("h1", 0, 5000), ("h2", 1, 5000)], "node-a")


def test_scheduler_registrar_falls_back_to_binding_deadline():
    enqueued: list[tuple[str, list, str]] = []

    class _FakeScheduler:
        def enqueue(self, request_id, blocks, source_node):
            enqueued.append((request_id, list(blocks), source_node))

        def tick(self):
            pass

    binding = Binding(
        request_id="r1",
        block_hashes=("h1",),
        block_size=BLOCK_SIZE,
        start_block=0,
        matched_blocks=1,
        source_node="node-a",
        deadline_ms=7000,
        num_computed_tokens=0,
        external_tokens=4,
    )
    SchedulerRegistrar(_FakeScheduler(), "node-a")(binding)

    _, blocks, _ = enqueued[0]
    # 无逐块期限时沿用统一期限（未配置决策地址的占位路径）。
    assert blocks == [("h1", 0, 7000)]


def test_scheduler_registrar_blocks_match_scheduled_block_shape():
    enqueued: list[tuple[str, list, str]] = []

    class _FakeScheduler:
        def enqueue(self, request_id, blocks, source_node):
            enqueued.append((request_id, list(blocks), source_node))

        def tick(self):
            pass

    binding = Binding(
        request_id="r1",
        block_hashes=("h0", "h1", "h2"),
        block_size=BLOCK_SIZE,
        start_block=1,
        matched_blocks=2,
        source_node="node-a",
        deadline_ms=9999,
        block_deadlines=(5000, 5100),
        num_computed_tokens=4,
        external_tokens=8,
    )
    SchedulerRegistrar(_FakeScheduler(), "node-a")(binding)

    _, blocks, _ = enqueued[0]
    specs = [
        ScheduledBlock(
            block_id=block_id,
            request_id="r1",
            block_seq=seq,
            source_node="node-a",
            deadline_ms=deadline,
        )
        for block_id, seq, deadline in blocks
    ]
    assert [s.block_seq for s in specs] == [1, 2]
    assert [s.deadline_ms for s in specs] == [5000, 5100]


# ------------------------------------------------------- 升温指令解析（D103、9.3 缺口）


def test_warmup_instruction_parsed():
    """响应携带的升温指令解析进 DecisionOutcome（D103、D65）：三字段逐项断言。

    动作取重算：取回动作且块列表为空时 _parse 提前退回重算，不带 warmup。
    """
    resp = _response(decision_pb2.DECISION_ACTION_RECOMPUTE, reason="arithmetic")
    item = resp.warmup.add()
    item.source_node = "node-a"
    item.block_keys.extend(SCOPE.protos(["aa", "bb"]))
    item.rate_limit_mbps = 300

    outcome = _parse(resp)

    assert outcome.warmup == (DecisionWarmup("node-a", ("aa", "bb"), 300),)


def test_warmup_absent_parses_empty():
    """响应不携带升温指令时解析为空序列（D68：有则携带，无则空）。"""
    outcome = _parse(
        _response(decision_pb2.DECISION_ACTION_RECOMPUTE, reason="deadline_short")
    )

    assert outcome.warmup == ()


def test_warmup_entries_parse_in_order_per_source_node():
    """升温指令按来源节点拆条多条携带时逐条保序解析（D103、D56、D65）。"""
    resp = _response(decision_pb2.DECISION_ACTION_RECOMPUTE, reason="arithmetic")
    first = resp.warmup.add()
    first.source_node = "node-a"
    first.block_keys.extend(SCOPE.protos(["aa", "bb"]))
    first.rate_limit_mbps = 300
    second = resp.warmup.add()
    second.source_node = "node-b"
    second.block_keys.extend(SCOPE.protos(["cc"]))
    second.rate_limit_mbps = 0

    outcome = _parse(resp)

    assert outcome.warmup == (
        DecisionWarmup("node-a", ("aa", "bb"), 300),
        DecisionWarmup("node-b", ("cc",), 0),
    )


def test_retrieve_response_carries_blocks_and_warmup():
    """取回响应与升温指令同响应共存时各归各位（D68、R59、D103）。"""
    resp = _response(
        decision_pb2.DECISION_ACTION_RETRIEVE,
        groups=((storage_pb2.BLOCK_LAYER_LOCAL, (("h1", 5000),)),),
    )
    item = resp.warmup.add()
    item.source_node = "node-a"
    item.block_keys.extend(SCOPE.protos(["aa"]))
    item.rate_limit_mbps = 300

    outcome = _parse(resp)

    assert outcome.action == ACTION_RETRIEVE
    assert [b.block_hash for b in outcome.blocks] == ["h1"]
    assert outcome.warmup == (DecisionWarmup("node-a", ("aa",), 300),)


def test_warmup_blank_entry_passes_through_proto_defaults():
    """升温指令条目缺字段时按 proto3 缺省值原样透传，解析不做字段校验（D103）。

    rate_limit_mbps=0 的口径是未携带按链路能力发送（D66），空来源节点与空哈希
    列表同样原样进入 DecisionOutcome，由消费方决定处置。
    """
    resp = _response(decision_pb2.DECISION_ACTION_RECOMPUTE, reason="arithmetic")
    resp.warmup.add()

    outcome = _parse(resp)

    assert outcome.warmup == (DecisionWarmup("", (), 0),)


def test_warmup_dropped_on_unknown_action_early_return():
    """未知动作提前退回重算时，响应即使携带升温指令也不解析（R58）。"""
    resp = _response(decision_pb2.DECISION_ACTION_UNSPECIFIED)
    item = resp.warmup.add()
    item.source_node = "node-a"
    item.block_keys.extend(SCOPE.protos(["aa"]))
    item.rate_limit_mbps = 300
    assert len(resp.warmup) == 1  # 前置：响应确实携带升温指令

    outcome = _parse(resp)

    assert outcome.action == ACTION_RECOMPUTE and outcome.reason == "unknown_action"
    assert outcome.warmup == ()


def test_warmup_dropped_on_empty_block_list_early_return():
    """取回动作且块列表为空提前退回重算时，升温指令不随降级结果携带。"""
    resp = _response(decision_pb2.DECISION_ACTION_RETRIEVE)
    item = resp.warmup.add()
    item.source_node = "node-a"
    item.block_keys.extend(SCOPE.protos(["aa"]))
    item.rate_limit_mbps = 300
    assert len(resp.warmup) == 1  # 前置：响应确实携带升温指令

    outcome = _parse(resp)

    assert outcome.action == ACTION_RECOMPUTE and outcome.reason == "empty_block_list"
    assert outcome.warmup == ()


# ------------------------------------------------------- 副本标识组装（D67、D117）


def test_query_request_carries_replica_id():
    """查询组装携带副本标识（D67、D117）：构造注入的标识随请求原样携带。"""
    call = FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_RECOMPUTE))
    DecisionClient(call, replica_id="replica-0", scope=SCOPE).query(
        prefix_hashes=["h1"], queue_length=1
    )

    assert call.requests[0].replica_id == "replica-0"


def test_query_request_carries_must_fetch_and_force_action():
    """must_fetch 与 force_action 随查询携带（D126、D125）：缺省不构成承诺不旁路。"""
    call = FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_RECOMPUTE))
    client = DecisionClient(call, scope=SCOPE)

    client.query(prefix_hashes=["h1"], queue_length=1)
    request = call.requests[0]
    assert request.must_fetch is False
    assert request.force_action == decision_pb2.FORCE_ACTION_UNSPECIFIED

    client.query(
        prefix_hashes=["h1"],
        queue_length=1,
        must_fetch=True,
        force_action=FORCE_ACTION_RECOMPUTE,
    )
    request = call.requests[1]
    assert request.must_fetch is True
    assert request.force_action == decision_pb2.FORCE_ACTION_RECOMPUTE


def test_query_request_carries_force_action_retrieve():
    """强制取回旁路动作随查询携带（D125），旁路响应只带动作（R80）。"""
    call = FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_RETRIEVE))
    DecisionClient(call, scope=SCOPE).query(
        prefix_hashes=["h1"], queue_length=1, force_action=FORCE_ACTION_RETRIEVE
    )

    assert call.requests[0].force_action == decision_pb2.FORCE_ACTION_RETRIEVE


def test_query_and_retention_carry_only_block_keys():
    """块标识只有三段键一条来源（D312）：查询带前缀键，保留查询带逐出块键。"""
    call = FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_RECOMPUTE))
    retention_call = FakeDecisionCall(
        decision_pb2.RetentionQueryResponse(
            directives=[
                decision_pb2.RetentionDirective(
                    block_key=SCOPE.key("h1").to_proto(),
                    action=decision_pb2.RETENTION_ACTION_DROP,
                )
            ]
        )
    )
    client = DecisionClient(call, scope=SCOPE, retention_call=retention_call)

    client.query(prefix_hashes=["h1", "h2"], queue_length=1)
    query_pb = call.requests[0]
    assert [
        (key.layout_id, key.shard_id.tp_rank, key.block_hash)
        for key in query_pb.block_keys
    ] == [(SCOPE.layout_id, 0, "h1"), (SCOPE.layout_id, 0, "h2")]

    client.query_retention(session="s1", block_hashes=["h1", "h2"])
    retention_pb = retention_call.requests[0]
    assert [
        (key.layout_id, key.shard_id.tp_rank, key.block_hash)
        for key in retention_pb.block_keys
    ] == [(SCOPE.layout_id, 0, "h1"), (SCOPE.layout_id, 0, "h2")]


@pytest.mark.parametrize("method", ["query", "retention"])
def test_queries_without_layout_refuse_to_send(method):
    """缺布局与分片时三段键不齐，查询拒绝出网（D312）：不退回裸哈希口径。"""
    call = FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_RECOMPUTE))
    client = DecisionClient(call, retention_call=call)

    with pytest.raises(LayoutError):
        if method == "query":
            client.query(prefix_hashes=["h1"], queue_length=0)
        else:
            client.query_retention(session="s1", block_hashes=["h1"])

    assert call.requests == []


def test_query_request_replica_id_defaults_empty():
    """缺省构造时请求副本标识为空（D116：空标识按满额缺省口径取槽）。"""
    call = FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_RECOMPUTE))
    DecisionClient(call, scope=SCOPE).query(prefix_hashes=["h1"], queue_length=1)

    assert call.requests[0].replica_id == ""


def test_upstream_decision_carries_inflight_bytes_per_ms(hub):
    """_decision_plan 把传输引擎速率窗口的实测聚合速率随查询携带（D88、D100）：
    接收视图提供 inflight_bytes_per_ms 出口时直填；无出口（降级形态）按零值
    保持现状口径。速率窗口记录全部请求的聚合搬运速率，即「在途占用」分母
    口径，不做按请求拆分。"""

    class _RateFetch(_DummyFetch):
        def inflight_bytes_per_ms(self) -> int:
            return 200000

    keys = [h.hex() for h in _hashes(4)]
    call = FakeDecisionCall(
        _response(
            decision_pb2.DECISION_ACTION_RETRIEVE,
            groups=((storage_pb2.BLOCK_LAYER_LOCAL, ((keys[0], 5000),)),),
        )
    )
    _arm_hub(hub)
    connector = _make_connector(
        decision=DecisionClient(call, scope=SCOPE), lookup=FakeLookup(_found(_hashes(4)))
    )
    hub.bind_transfer(fetch=_RateFetch())
    request = _real_request("r1", _hashes(4))

    connector.get_num_new_matched_tokens(request, 0)

    assert call.requests[0].inflight_bytes_per_ms == 200000

    call_no_rate = FakeDecisionCall(
        _response(decision_pb2.DECISION_ACTION_RECOMPUTE, reason="arithmetic")
    )
    connector = _make_connector(
        decision=DecisionClient(call_no_rate, scope=SCOPE),
        lookup=FakeLookup(_found(_hashes(4))),
    )
    hub.bind_transfer(fetch=_DummyFetch())
    request = _real_request("r2", _hashes(4))

    connector.get_num_new_matched_tokens(request, 0)

    assert call_no_rate.requests[0].inflight_bytes_per_ms == 0


def test_query_request_carries_inflight_bytes_per_ms():
    """在途取回的窗口聚合速率随请求组装（D88 快照随查询携带）：显式值直填，
    缺省零值表示无数据或无在途传输，决策侧保持现状口径。"""
    call = FakeDecisionCall(_response(decision_pb2.DECISION_ACTION_RECOMPUTE))
    client = DecisionClient(call, scope=SCOPE)

    client.query(prefix_hashes=["h1"], queue_length=1)
    assert call.requests[0].inflight_bytes_per_ms == 0

    client.query(prefix_hashes=["h1"], queue_length=1, inflight_bytes_per_ms=200000)
    assert call.requests[1].inflight_bytes_per_ms == 200000


def test_grpc_decision_client_carries_token():
    """决策查询与保留查询都附 Bearer metadata（D315）。"""
    channel = _RecordingChannel()
    channel.response = _response(decision_pb2.DECISION_ACTION_RECOMPUTE)
    client = GrpcDecisionClient(channel, timeout_ms=250, token="rpc-token", scope=SCOPE)
    client.query(prefix_hashes=["h1"], queue_length=2)

    assert channel.metadatas[0] == (("authorization", "Bearer rpc-token"),)


def test_grpc_decision_client_carries_replica_id():
    """gRPC 客户端构造注入的副本标识随请求组装（D67、D117）。"""
    channel = _RecordingChannel()
    channel.response = _response(decision_pb2.DECISION_ACTION_RECOMPUTE)
    client = GrpcDecisionClient(
        channel, timeout_ms=250, replica_id="replica-1", scope=SCOPE
    )
    client.query(prefix_hashes=["h1"], queue_length=2)

    request, _ = channel.calls[0]
    assert request.replica_id == "replica-1"


# --------------------------------------------------------------- 保留查询（D129、D76）


def _retention_response(rows) -> decision_pb2.RetentionQueryResponse:
    resp = decision_pb2.RetentionQueryResponse()
    for block_hash, action, confidence, layer in rows:
        d = resp.directives.add()
        d.block_key.CopyFrom(SCOPE.key(block_hash).to_proto())
        d.action = action
        d.confidence = confidence
        d.layer = layer
    return resp


def test_retention_query_request_carries_fields():
    call = FakeDecisionCall(
        _retention_response(
            [
                (
                    "h1",
                    decision_pb2.RETENTION_ACTION_KEEP_LOCAL,
                    decision_pb2.RETENTION_CONFIDENCE_HIGH,
                    storage_pb2.BLOCK_LAYER_LOCAL,
                ),
                (
                    "h2",
                    decision_pb2.RETENTION_ACTION_SINK_REMOTE,
                    decision_pb2.RETENTION_CONFIDENCE_LOW,
                    storage_pb2.BLOCK_LAYER_REMOTE,
                ),
                (
                    "h3",
                    decision_pb2.RETENTION_ACTION_DROP,
                    decision_pb2.RETENTION_CONFIDENCE_MID,
                    storage_pb2.BLOCK_LAYER_UNSPECIFIED,
                ),
            ]
        )
    )
    client = DecisionClient(call, scope=SCOPE, retention_call=call)
    outcome = client.query_retention(
        session="s1", block_hashes=["h1", "h2", "h3"], near_usage=0.6, trace_id="t1"
    )

    request = call.requests[0]
    assert request.session == "s1"
    assert [key.block_hash for key in request.block_keys] == ["h1", "h2", "h3"]
    assert request.near_usage == pytest.approx(0.6)
    assert request.trace_id == "t1"
    assert [d.action for d in outcome.directives] == [
        "keep_local",
        "sink_remote",
        "drop",
    ]
    assert [d.confidence for d in outcome.directives] == ["high", "low", "mid"]
    assert [d.layer for d in outcome.directives] == ["local", "remote", ""]


def test_retention_query_timeout_sinks_all_blocks():
    """保留决策调用超时逐块沉远层（D79）：低档保守动作不丢弃。"""
    call = FakeDecisionCall(error=TimeoutError())
    client = DecisionClient(call, scope=SCOPE, retention_call=call)
    outcome = client.query_retention(session="s1", block_hashes=["h1", "h2"])

    assert [d.action for d in outcome.directives] == ["sink_remote", "sink_remote"]
    assert all(
        d.confidence == "low" and d.layer == "remote" for d in outcome.directives
    )


def test_retention_query_unavailable_sinks_all_blocks():
    """保留决策调用不可达逐块沉远层（D79、R58）：不重试不阻塞。"""
    call = FakeDecisionCall(error=_Unavailable())
    client = DecisionClient(call, scope=SCOPE, retention_call=call)
    outcome = client.query_retention(session="s1", block_hashes=["h1"])

    assert [d.action for d in outcome.directives] == ["sink_remote"]
    assert outcome.directives[0].confidence == "low"


def test_retention_query_unknown_action_sinks_block():
    """未知动作值按保守口径落沉远层（D79），不让异常响应阻塞驱逐路径。"""
    call = FakeDecisionCall(
        _retention_response(
            [
                (
                    "h1",
                    99,
                    decision_pb2.RETENTION_CONFIDENCE_MID,
                    storage_pb2.BLOCK_LAYER_REMOTE,
                )
            ]
        )
    )
    client = DecisionClient(call, scope=SCOPE, retention_call=call)
    outcome = client.query_retention(session="s1", block_hashes=["h1"])

    assert outcome.directives[0].action == "sink_remote"


def test_retention_query_without_channel_sinks_all_blocks():
    """保留查询通道未配置按 D79 沉远层，决策查询通道不被误用。"""
    call = FakeDecisionCall(None)
    client = DecisionClient(call, scope=SCOPE)
    outcome = client.query_retention(session="s1", block_hashes=["h1"])

    assert call.requests == []
    assert [d.action for d in outcome.directives] == ["sink_remote"]


def test_retention_query_empty_blocks_skips_call():
    call = FakeDecisionCall(None)
    client = DecisionClient(call, scope=SCOPE, retention_call=call)
    outcome = client.query_retention(session="s1", block_hashes=[])

    assert outcome.directives == ()
    assert call.requests == []


def test_grpc_decision_client_targets_retention_method():
    """保留查询与决策查询同服务同监听（D73、D129），方法路径各一。"""
    channel = _RecordingChannel()
    channel.response = _retention_response(
        [
            (
                "h1",
                decision_pb2.RETENTION_ACTION_SINK_REMOTE,
                decision_pb2.RETENTION_CONFIDENCE_LOW,
                storage_pb2.BLOCK_LAYER_REMOTE,
            )
        ]
    )
    client = GrpcDecisionClient(channel, timeout_ms=250, scope=SCOPE)
    outcome = client.query_retention(session="s1", block_hashes=["h1"])

    assert channel.methods == [
        "/kvferry.decision.v1.DecisionQuery/QueryDecision",
        "/kvferry.decision.v1.DecisionQuery/QueryRetention",
    ]
    request, timeout = channel.calls[0]
    assert request.session == "s1"
    assert [key.block_hash for key in request.block_keys] == ["h1"]
    assert timeout == 0.25
    assert outcome.directives[0].action == "sink_remote"


# ------------------------------------------------------- save 回调侧接线（D129、D76）


def test_upstream_on_blocks_evicted_sends_retention_query():
    call = FakeDecisionCall(
        _retention_response(
            [
                (
                    "h1",
                    decision_pb2.RETENTION_ACTION_KEEP_LOCAL,
                    decision_pb2.RETENTION_CONFIDENCE_HIGH,
                    storage_pb2.BLOCK_LAYER_LOCAL,
                )
            ]
        )
    )
    connector = _make_connector(decision=DecisionClient(call, scope=SCOPE, retention_call=call))
    connector.on_blocks_evicted("s1", ["h1"], near_usage=0.4)

    request = call.requests[0]
    assert request.session == "s1"
    assert [key.block_hash for key in request.block_keys] == ["h1"]
    assert request.near_usage == pytest.approx(0.4)


def test_upstream_on_blocks_evicted_without_decision_is_silent():
    """未配置决策地址时没有决策服务也就没有保留决策（D76），静默返回不抛。"""
    connector = _make_connector(decision=None)

    connector.on_blocks_evicted("s1", ["h1"])


def test_upstream_on_blocks_evicted_empty_hashes_skips_query():
    call = FakeDecisionCall(None)
    connector = _make_connector(decision=DecisionClient(call, scope=SCOPE, retention_call=call))

    connector.on_blocks_evicted("s1", [])

    assert call.requests == []


def test_upstream_on_blocks_evicted_no_sink_dispatch_on_connector():
    """connector 侧职责按 R86 止于查询发送与逐块指令解析，sink_remote 的真实
    下发由决策服务在保留查询响应外主动派发（D76）：响应含下沉指令时 connector
    也只发出保留查询本身，无 SinkBlock 下发请求。"""
    call = FakeDecisionCall(
        _retention_response(
            [
                (
                    "h1",
                    decision_pb2.RETENTION_ACTION_SINK_REMOTE,
                    decision_pb2.RETENTION_CONFIDENCE_LOW,
                    storage_pb2.BLOCK_LAYER_REMOTE,
                )
            ]
        )
    )
    connector = _make_connector(decision=DecisionClient(call, scope=SCOPE, retention_call=call))
    connector.on_blocks_evicted("s1", ["h1"], near_usage=0.3)

    assert len(call.requests) == 1
    assert isinstance(call.requests[0], decision_pb2.RetentionQueryRequest)
    assert [key.block_hash for key in call.requests[0].block_keys] == ["h1"]


def test_request_carries_bitmap_segments_fields():
    """位图、块数、版本与段范围随请求携带（D262、D263、D264）：段接受映射
    与属性对象，旧调用不传时保持零值。"""
    call = FakeDecisionCall(
        decision_pb2.DecisionQueryResponse(
            action=decision_pb2.DECISION_ACTION_RETRIEVE
        )
    )
    client = DecisionClient(call, scope=SCOPE)
    client.query(
        prefix_hashes=["h0", "h1"],
        queue_length=0,
        hit_bitmap=b"\x03",
        bitmap_blocks=2,
        bitmap_version=5,
        segments=[
            {"start_block": 0, "block_count": 1},
            SimpleNamespace(start_block=1, block_count=1),
        ],
    )
    request = call.requests[0]
    assert request.hit_bitmap == b"\x03"
    assert request.bitmap_blocks == 2
    assert request.bitmap_version == 5
    assert [(seg.start_block, seg.block_count) for seg in request.segments] == [
        (0, 1),
        (1, 1),
    ]


def test_response_segments_parsed_with_deadline_layer_and_version():
    """响应段解析为 DecisionOutcome.segments（D264）：动作取 retrieve 或
    recompute，期限、来源层与位图版本原样保留，段存在时 retrieve 不降级。"""
    response = decision_pb2.DecisionQueryResponse(
        action=decision_pb2.DECISION_ACTION_RETRIEVE
    )
    response.segments.add(
        start_block=0,
        block_count=2,
        action=decision_pb2.SEGMENT_ACTION_RETRIEVE,
        deadline_ms=1500,
        layer="remote",
        bitmap_version=9,
    )
    response.segments.add(
        start_block=2,
        block_count=2,
        action=decision_pb2.SEGMENT_ACTION_RECOMPUTE,
        bitmap_version=9,
    )
    outcome = DecisionClient(FakeDecisionCall(response), scope=SCOPE).query(
        prefix_hashes=["h0", "h1", "h2", "h3"], queue_length=0
    )
    assert outcome.action == ACTION_RETRIEVE
    assert len(outcome.segments) == 2
    first, second = outcome.segments
    assert (first.start_block, first.block_count) == (0, 2)
    assert first.action == "retrieve"
    assert first.deadline_ms == 1500
    assert first.layer == "remote"
    assert first.bitmap_version == 9
    assert second.action == "recompute"
    assert second.deadline_ms == 0
