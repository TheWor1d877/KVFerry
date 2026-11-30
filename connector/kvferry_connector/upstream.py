"""上游适配与命中装配（M7/M8，D56/D59/D61/D85/R41/R42/R37）。

scheduler 侧（SCHEDULER 角色）做四件事：查询外部命中并登记候选、确认块槽位
映射后把传输登记进 M6 调度器、把装配计划经 build_connector_meta 下发给
worker、把 D61 请求级事件翻译成上游的完成与失败集合。

worker 侧（WORKER 角色）做三件事：register_kv_caches 把 vLLM 的 KV 张量绑定
进本进程装配中心、start_load_kv 按 meta 计划从传输引擎接收缓冲把块数据写进
HBM 块槽位、经 get_transfer_results 与 get_block_ids_with_load_errors 回流
完成、失败请求与失败块。

跨进程状态一律走 KVConnectorMetadata（vLLM 原生 pickle 通道），不建模块级
全局事件表。同进程装配接线（HBM 张量、接收缓冲、登记入口）由 AssemblyHub
承载：多进程引擎下 worker 的绑定发生在 worker 进程，scheduler 进程内的
hub 永远缺 worker 一侧，命中守卫按未装配拒绝命中，不再静默失效；单进程
引擎下两侧接线齐备，命中路径完整可用。

多 KV cache 组（HMA）不支持：本类不声明 SupportsHMA，命中守卫对多组模型
拒绝命中；块级失败上报路径（invalid_block_ids）在 vLLM 调度器里也只支持
单组（scheduler.py 的 _handle_invalid_blocks 对多组直接报错）。单组注意力
模型明确支持。

一次请求生命周期只给一次外部取回机会：取回失败（撤读或装配前置失败）后
上游按 kv_load_failure_policy 重算，重算请求不再外部命中，避免取回失败
循环。
"""

from __future__ import annotations

import logging
import threading
import time
import weakref
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Protocol

import grpc
import torch
from vllm.distributed.kv_transfer.kv_connector.v1.base import (
    KVConnectorBase_V1,
    KVConnectorMetadata,
    KVConnectorRole,
    KVConnectorTransferResults,
)
from vllm.distributed.kv_transfer.kv_connector.v1.metrics import KVConnectorStats
from vllm.v1.outputs import KVConnectorOutput

from .baseline import StepTimeBaseline, load_static_baseline
from .config import TransferConfig, validate_config
from .conn import StepStatsHub
from .control import ControlLoop
from .decision import (
    ACTION_RETRIEVE,
    DEFAULT_DECISION_RPC_TIMEOUT_MS,
    FORCE_ACTION_UNSPECIFIED,
    DecisionClient,
    GrpcDecisionClient,
)
from .hooks import (
    HookAggregator,
    HookReporter,
    emit_chunk_boundaries,
    emit_step,
    report_enabled,
)
from .lookup import GrpcLookupClient, LookupResult
from .report import (
    FETCH_FAILURE_KIND_BINDING_FAILED,
    FETCH_FAILURE_KIND_DEADLINE_MISSED,
    FETCH_FAILURE_KIND_OTHER,
    FETCH_FAILURE_KIND_WORKER_REPORT_FAILED,
    FETCH_STATUS_FAILED,
    GrpcReportClient,
    ReportClient,
)
from .scheduler import RequestDoneEvent, Scheduler

logger = logging.getLogger(__name__)

# 默认期限是占位值，真实值由决策层随指令下发（D56）。M7 只做联通，不改上游。
DEFAULT_DEADLINE_MS = 5000
# 读不到 vLLM 配置时的兜底块大小；vLLM 正常路径总会提供 cache_config.block_size。
DEFAULT_BLOCK_SIZE = 16

# 策略随请求携带在 kv_transfer_params 的 n 键，网关只透传不解释（5.0）；
# 取值 pin、must_fetch、release 三值（2 架构），语义三值不变。connector 只
# 消费 must_fetch 承诺语义：随决策查询携带（D126），其余值与缺省按非承诺。
POLICY_KEY = "n"
POLICY_MUST_FETCH = "must_fetch"

# stats 装配开关键（99.0 stats 接线）：布尔，缺省 true，与 hook_report_enabled
# 同模式（D88）。关闭时调度进程侧不装配 StepStatsHub，get_kv_connector_stats
# 返回 None，引擎按空 stats 跳过聚合。
STEP_STATS_ENABLED_KEY = "step_stats_enabled"
DEFAULT_STEP_STATS_ENABLED = True

# 回路口径七键（D97、10.2）：kv_connector_extra_config 解析，值类型按表转换，
# 缺省按 TransferConfig 默认值；非法组合由 validate_config 在装配期报错。
_CONTROL_CFG_KEYS: dict[str, type] = {
    "decode_gate_pct": float,
    "decode_recover_pct": float,
    "control_window_steps": int,
    "control_debounce_windows": int,
    "concurrency_step_frac": float,
    "concurrency_min_frac": float,
    "gear_report_heartbeat_ms": int,
}


def _monotonic_ms() -> int:
    """传输引擎与决策记录共用同一台机器的单调时钟毫秒，避免墙钟跳变。"""
    return time.monotonic_ns() // 1_000_000


def _hash_to_text(block_hash: object) -> str:
    """vLLM 的块哈希是 bytes，存储侧块 id 是字符串，默认取十六进制。

    长度按 32 字节哈希算正好 64 个字符，与数据帧的块 id 定长槽上限一致（D58）。
    """
    if isinstance(block_hash, (bytes, bytearray, memoryview)):
        return bytes(block_hash).hex()
    return str(block_hash)


def _step_stats_enabled(extra: dict[str, Any]) -> bool:
    """从 connector extra_config 解析 stats 装配开关（99.0）：缺省 true。"""
    return bool(extra.get(STEP_STATS_ENABLED_KEY, DEFAULT_STEP_STATS_ENABLED))


def _build_control_config(extra: dict[str, Any]) -> TransferConfig:
    """从 extra_config 解析回路口径七键（D97），缺省按 TransferConfig 默认值。

    配置非法在装配期报错（配置错误早失败）：引擎加载期即暴露写错的口径键，
    不留到运行期窗口判定才失败。
    """
    values = {
        key: convert(extra[key])
        for key, convert in _CONTROL_CFG_KEYS.items()
        if key in extra
    }
    cfg = TransferConfig(**values)
    validate_config(cfg)
    return cfg


class LookupProtocol(Protocol):
    """批量查询的最小接口，便于测试注入，不绑定 gRPC 实现。"""

    def lookup(self, block_hashes: Sequence[str]) -> list[LookupResult]: ...


class _MissLookup:
    """未配置 storage 地址时的降级实现：一律未命中，不取回、不发起传输。

    calls 记录每次查询的块哈希，供联调断言 connector 确实被调用。
    """

    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def lookup(self, block_hashes: Sequence[str]) -> list[LookupResult]:
        hashes = list(block_hashes)
        self.calls.append(hashes)
        return [LookupResult(block_hash=h, found=False) for h in hashes]


@dataclass(frozen=True)
class BlockMapping:
    """一个外部命中块与 vLLM 分配块槽位的对应关系。"""

    block_hash: str
    vllm_block_id: int
    block_seq: int


class BindingPhase(StrEnum):
    """一次命中登记的生命周期。

    PENDING：已返回命中数，等 update_state_after_alloc 确认块槽位；
    TRANSFERRING：映射已建立、传输已登记进 M6 调度器；
    DONE：请求级终态（全完成或撤读），含 D61 事件或 worker 回流结论；
    FAILED：装配前置失败（映射校验不符或登记异常），无传输或传输未发起。
    """

    PENDING = "pending"
    TRANSFERRING = "transferring"
    DONE = "done"
    FAILED = "failed"


@dataclass
class Binding:
    """一次命中登记（scheduler 侧状态，留在 connector 实例内）。

    block_hashes 是完整请求块序的哈希文本；外部命中块从 start_block 起连续
    matched_blocks 个。external_tokens 是幂等返回值，重复查询直接回放。
    """

    request_id: str
    block_hashes: tuple[str, ...]
    block_size: int
    start_block: int
    matched_blocks: int
    source_node: str
    deadline_ms: int
    num_computed_tokens: int
    external_tokens: int
    # 决策输出的逐块期限（D68）；空时统一用 deadline_ms（D56 同请求各块同值）。
    block_deadlines: tuple[int, ...] = ()
    # 决策输出的逐块来源节点（D68）；空串回退统一来源节点，跨节点拆条以此分组（D56）。
    block_nodes: tuple[str, ...] = ()
    phase: BindingPhase = BindingPhase.PENDING
    mappings: list[BlockMapping] = field(default_factory=list)
    done_event: RequestDoneEvent | None = None


@dataclass(frozen=True)
class LoadPlan:
    """一个请求的装配计划，scheduler 侧经 meta 下发给 worker。

    done 为 False 时 worker 从传输引擎接收缓冲逐块查状态装配；done 为 True
    时 scheduler 侧已知请求级终态（D61 已到或装配前置失败），worker 不再查
    缓冲，直接上报完成与失败。
    """

    request_id: str
    block_hashes: tuple[str, ...]
    vllm_block_ids: tuple[int, ...]
    block_seq_start: int
    block_size: int
    done: bool = False
    failed_hashes: tuple[str, ...] = ()


@dataclass
class _AsyncLoad:
    """一个请求的异步装配在飞状态（worker 侧）。

    submitted 记录已提交拷贝的块槽位，避免每 step 重复提交；remaining 是尚未
    回调的拷贝数；waiting 为真表示还有块没到终态、本 step 先等下一 step。
    """

    plan: LoadPlan
    submitted: set[int] = field(default_factory=set)
    remaining: int = 0
    failed: list[str] = field(default_factory=list)
    waiting: bool = True
    index: dict[int, str] = field(default_factory=dict)


@dataclass
class KVFerryConnectorMetadata(KVConnectorMetadata):
    """scheduler 到 worker 的 meta：本 step 的装配计划集合。

    结构对齐 simple_cpu_offload_connector 的做法：纯数据 dataclass，随
    SchedulerOutput 经 vLLM 的 pickle 通道跨进程传递。
    """

    loads: tuple[LoadPlan, ...] = ()


class KVFerryConnectorStats(KVConnectorStats):
    """decode 步时间容器（99.0 stats 接线、10.1 decode 步时间挂点）。

    每步一个实例携带一步读数，引擎在调度器侧把 worker 与调度器两侧实例
    aggregate 出区间累计，reduce 出区间均值。data 两键：
    decode_step_time_seconds_sum 与 decode_step_count，单位秒，与反向子表
    基线行同口径（D94）。
    """

    def __init__(self, step_time_s: float) -> None:
        super().__init__(
            data={
                "decode_step_time_seconds_sum": float(step_time_s),
                "decode_step_count": 1,
            }
        )

    def reset(self) -> None:
        self.data = {"decode_step_time_seconds_sum": 0.0, "decode_step_count": 0}

    def aggregate(self, other: KVConnectorStats) -> KVConnectorStats:
        merged = KVFerryConnectorStats.__new__(KVFerryConnectorStats)
        merged.data = {
            "decode_step_time_seconds_sum": self.data.get(
                "decode_step_time_seconds_sum", 0.0
            )
            + other.data.get("decode_step_time_seconds_sum", 0.0),
            "decode_step_count": self.data.get("decode_step_count", 0)
            + other.data.get("decode_step_count", 0),
        }
        return merged

    def reduce(self) -> dict[str, int | float]:
        count = self.data.get("decode_step_count", 0)
        total = self.data.get("decode_step_time_seconds_sum", 0.0)
        return {"decode_step_time_seconds_avg": total / count if count else 0.0}

    def is_empty(self) -> bool:
        return self.data.get("decode_step_count", 0) == 0


class FetchView(Protocol):
    """传输引擎接收侧视图：worker 按 request_id 与块哈希查状态与数据。

    state 取 pending、done、failed；data 只在 done 时返回块字节。可选
    tick()：worker 每 step 驱动一次，供传输引擎做期限判定与撤读（R41，
    上游只有每 step 轮询的请求级快照）。
    """

    def block_bytes(self) -> int: ...

    def state(self, request_id: str, block_hash: str) -> str: ...

    def data(self, block_hash: str) -> memoryview | None: ...


class _Region:
    """一段 HBM 区域视图。tensor 形状 [num_blocks, span]，base 是本区域在
    块数据内的字节基偏移。"""

    __slots__ = ("tensor", "base")

    def __init__(self, tensor: torch.Tensor, base: int) -> None:
        self.tensor = tensor
        self.base = base


class AssemblyHub:
    """进程内装配接线点（单例）。

    只承载同进程对象引用：worker 侧 connector 绑定 HBM 张量区域，传输引擎
    装配方绑定登记入口、接收侧视图与 lookup 实现。scheduler 侧 connector
    以「worker 与传输引擎两侧接线是否齐备」作为命中守卫。本类不做 IPC：
    不跨进程传对象；跨进程状态全部走 KVConnectorMetadata。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._regions: list[_Region] = []
        self._registrar: Callable[[Binding], None] | None = None
        self._fetch: FetchView | None = None
        self._lookup: LookupProtocol | None = None
        self._scheduler_connector: weakref.ref | None = None
        self._worker_connector: weakref.ref | None = None
        self._copy_executor: Callable[..., Any] | None = None
        self._shared_region_name: str | None = None
        self._transfer_scheduler: Scheduler | None = None

    # ------------------------------------------------------------- 绑定

    def bind_transfer(
        self,
        *,
        registrar: Callable[[Binding], None] | None = None,
        fetch: FetchView | None = None,
        lookup: LookupProtocol | None = None,
    ) -> None:
        """传输引擎装配方接线（demo 与联调装置使用）。"""
        with self._lock:
            if registrar is not None:
                self._registrar = registrar
            if fetch is not None:
                self._fetch = fetch
            if lookup is not None:
                self._lookup = lookup

    def unbind_transfer(self) -> None:
        with self._lock:
            self._registrar = None
            self._fetch = None
            self._lookup = None

    def bind_worker(
        self, kv_caches: dict[str, torch.Tensor], kv_cache_config: Any
    ) -> None:
        """worker 侧 HBM 绑定：把 kv_caches 切成 [num_blocks, span] 区域视图。

        解析失败时保持未绑定状态，命中守卫继续拒绝命中。
        """
        regions = self._resolve_regions(kv_caches, kv_cache_config)
        with self._lock:
            self._regions = regions
        if not regions:
            logger.warning("kvferry assembly hub bind_worker resolved no regions")

    def unbind_worker(self) -> None:
        with self._lock:
            self._regions = []

    def reset(self) -> None:
        with self._lock:
            self._regions = []
            self._registrar = None
            self._fetch = None
            self._lookup = None
            self._scheduler_connector = None
            self._worker_connector = None
            self._copy_executor = None
            self._shared_region_name = None
            self._transfer_scheduler = None

    def note_scheduler_connector(self, connector: KVFerryConnector) -> None:
        with self._lock:
            self._scheduler_connector = weakref.ref(connector)

    def note_worker_connector(self, connector: KVFerryConnector) -> None:
        with self._lock:
            self._worker_connector = weakref.ref(connector)

    # ------------------------------------------------------------- 查询

    @property
    def worker_ready(self) -> bool:
        """worker 侧 HBM 是否已绑定本进程。

        多进程引擎下 scheduler 进程内的本实例永远缺这一侧，命中守卫据此
        拒绝命中；单进程引擎下 worker 初始化后即就绪。
        """
        with self._lock:
            return bool(self._regions)

    @property
    def transfer_ready(self) -> bool:
        with self._lock:
            return self._registrar is not None and self._fetch is not None

    @property
    def shared_ready(self) -> bool:
        """共享 pinned 中转区是否已就绪（跨进程装配前置，D63）。"""
        with self._lock:
            return self._shared_region_name is not None

    def note_shared_region(self, name: str) -> None:
        """登记共享 pinned 中转区名，供命中守卫判定装配前置就绪。"""
        with self._lock:
            self._shared_region_name = name

    def note_transfer_scheduler(self, scheduler: Scheduler) -> None:
        """登记 M6 传输调度器实例，档位回路延迟解析用（生产装配接线点）。

        M6 调度器由传输装配方在命中登记时惰性创建，scheduler 角色构造期
        通常不存在：stats 装配先建回路，档位判定经 _DeferredGearScheduler
        在调度器登记后再解析真实实例。
        """
        with self._lock:
            self._transfer_scheduler = scheduler

    @property
    def transfer_scheduler(self) -> Scheduler | None:
        with self._lock:
            return self._transfer_scheduler

    def set_copy_executor(self, executor: Callable[..., Any] | None) -> None:
        """注入 worker 侧异步拷贝执行器（签名见 write_block_async）。

        执行器为 None 时装配走同步拷贝；注入后装配走传输 stream 异步拷贝，
        回调驱动装配完成（R49）。
        """
        with self._lock:
            self._copy_executor = executor

    @property
    def copy_executor(self) -> Callable[..., Any] | None:
        with self._lock:
            return self._copy_executor

    @property
    def registrar(self) -> Callable[[Binding], None] | None:
        with self._lock:
            return self._registrar

    @property
    def fetch(self) -> FetchView | None:
        with self._lock:
            return self._fetch

    @property
    def lookup(self) -> LookupProtocol | None:
        with self._lock:
            return self._lookup

    @property
    def scheduler_connector(self) -> KVFerryConnector | None:
        ref = self._scheduler_connector
        return ref() if ref is not None else None

    @property
    def worker_connector(self) -> KVFerryConnector | None:
        ref = self._worker_connector
        return ref() if ref is not None else None

    @property
    def block_bytes(self) -> int | None:
        """一个 vLLM 块的全部 KV 字节数；未绑定时为 None。"""
        with self._lock:
            return self._block_span()

    # ------------------------------------------------------------- 装配

    def write_block(self, vllm_block_id: int, data: memoryview | bytes) -> bool:
        """把一个 vLLM 块的全部 KV 字节写进 HBM 块槽位。

        区域按层序或打包布局覆盖块数据的字节区间；长度不符拒绝写入。
        copy_to_hbm 装配回调与 worker 装配路径共用本方法（index_copy_ 的
        逐块等价实现）。
        """
        with self._lock:
            regions = list(self._regions)
        if not regions:
            return False
        payload = memoryview(data)
        span_total = max(region.base + region.tensor.shape[1] for region in regions)
        if len(payload) != span_total:
            logger.warning(
                "assembly write_block block_id=%d bytes=%d want=%d result=length_mismatch",
                vllm_block_id,
                len(payload),
                span_total,
            )
            return False
        for region in regions:
            segment = payload[region.base : region.base + region.tensor.shape[1]]
            src = torch.frombuffer(bytearray(segment), dtype=torch.int8)
            region.tensor[vllm_block_id].copy_(src)
        return True

    def write_block_async(
        self,
        vllm_block_id: int,
        data: memoryview | bytes,
        on_done: Callable[[int, bool], None],
    ) -> Any:
        """异步写入一个块，拷贝完成后回调 on_done(块槽位, 是否成功)。

        没有注入执行器时退回同步 write_block 并立即回调，行为与同步路径一致；
        注入执行器时由执行器在传输 stream 上拷贝并按 CUDA event 完成回调（R49）。
        """
        executor = self._copy_executor
        if executor is None:
            ok = self.write_block(vllm_block_id, data)
            on_done(vllm_block_id, ok)
            return None
        return executor(vllm_block_id, memoryview(data), on_done)

    def _block_span(self) -> int | None:
        if not self._regions:
            return None
        return max(region.base + region.tensor.shape[1] for region in self._regions)

    @staticmethod
    def _resolve_regions(
        kv_caches: dict[str, torch.Tensor], kv_cache_config: Any
    ) -> list[_Region]:
        """按 kv_cache_tensors 的布局把 KV 张量切成块区域视图。

        解析逻辑与 simple_kv_offload worker 的做法一致：每层的块 b 起点在
        offset + l * layer_stride + b * block_stride。层主导布局每层一个
        区域；打包布局一个块的全部层页连续，整块一次写入。只支持单组
        模型（一条记录覆盖多层或多条单层记录按序拼接）。
        """
        if not kv_caches or kv_cache_config is None:
            return []
        num_blocks = int(getattr(kv_cache_config, "num_blocks", 0) or 0)
        tensors = getattr(kv_cache_config, "kv_cache_tensors", None)
        if num_blocks <= 0 or not tensors:
            return []
        regions: list[_Region] = []
        seen: set[tuple] = set()
        for record in tensors:
            name = next((n for n in record.layers if n in kv_caches), None)
            if name is None:
                continue
            cache = kv_caches[name]
            block_bytes = int(record.block_stride)
            blocks_span = num_blocks * block_bytes
            num_layers = len(record.layers)
            layer_outermost = int(record.layer_stride) >= blocks_span
            raw = torch.empty(0, dtype=torch.int8, device=cache.device).set_(
                cache.untyped_storage()
            )
            start = int(record.offset)
            if layer_outermost:
                # 每层一个独立区域，层序对应块数据内的字节区间。
                for layer_index in range(num_layers):
                    layer_start = start + layer_index * int(record.layer_stride)
                    key = (str(raw.device), raw.data_ptr(), layer_start, blocks_span)
                    if key in seen:
                        continue
                    seen.add(key)
                    region = raw[layer_start : layer_start + blocks_span].view(
                        num_blocks, block_bytes
                    )
                    regions.append(_Region(region, layer_index * block_bytes))
            else:
                # 打包布局：一个块的全部层页连续，整块一次写入。
                key = (str(raw.device), raw.data_ptr(), start, blocks_span)
                if key in seen:
                    continue
                seen.add(key)
                region = raw[start : start + blocks_span].view(num_blocks, block_bytes)
                regions.append(_Region(region, 0))
        return regions


# 进程内装配中心。跨进程不共享：每个进程一个实例，多进程引擎下 scheduler
# 进程内的实例缺 worker 一侧，命中守卫按未装配拒绝。
_ASSEMBLY_HUB = AssemblyHub()


def reset_assembly_hub() -> None:
    """清空进程内装配接线，测试隔离用。"""
    _ASSEMBLY_HUB.reset()


class _DeferredGearScheduler:
    """档位回路对 M6 调度器的延迟解析套件（生产装配降级口径）。

    ControlLoop 判定窗口均值时经 gear/set_gear_frac/full_cap 调整并发档位，
    而 M6 调度器由传输装配方在命中登记时惰性创建，scheduler 角色构造期通常
    不存在。本类实现回路的最小调度器接口：经装配中心的登记点解析真实调度器，
    解析不到时按档位不变降级——窗口判定照常推进（threshold 日志与连击计数
    不缺），只不实际调档，stats 旁路绝不抛异常影响引擎调度循环。
    """

    def __init__(self, hub: AssemblyHub) -> None:
        self._hub = hub

    def gear(self) -> tuple[int, float]:
        scheduler = self._hub.transfer_scheduler
        if scheduler is None:
            return 0, 1.0
        return scheduler.gear()

    def set_gear_frac(self, target_frac: float) -> tuple[int, float]:
        scheduler = self._hub.transfer_scheduler
        if scheduler is None:
            # 档位不变口径：返回值与 gear() 同值，回路判定 frac_after 等于
            # frac_before，不打 change 日志也不触发档位上报回调。
            return 0, 1.0
        return scheduler.set_gear_frac(target_frac)

    def full_cap(self) -> int:
        scheduler = self._hub.transfer_scheduler
        return scheduler.full_cap() if scheduler is not None else 0


class SchedulerRegistrar:
    """把外部命中块登记进 M6 调度器，作为 connector 的登记回调。

    只登记命中块：未命中块不发起传输，由 vLLM 按 external_tokens 之后重算。
    块序沿用完整请求的块序，保证 D61 的前缀深度与上游截断点同一口径。
    """

    def __init__(self, scheduler: Scheduler, source_node: str | None = None) -> None:
        self._scheduler = scheduler
        self._source_node = source_node

    def __call__(self, binding: Binding) -> None:
        end = binding.start_block + binding.matched_blocks
        deadlines = binding.block_deadlines
        nodes = binding.block_nodes
        source_node = self._source_node or binding.source_node
        if not nodes:
            # 未配置决策地址的占位路径：单来源节点一条指令（D56）。
            blocks = []
            for offset, seq in enumerate(range(binding.start_block, end)):
                deadline = (
                    deadlines[offset] if offset < len(deadlines) else binding.deadline_ms
                )
                # 块序即前缀深度顺序，逐块期限随块下发（D56、D68）。
                blocks.append((binding.block_hashes[seq], seq, deadline))
            self._scheduler.enqueue(binding.request_id, blocks, source_node)
            self._scheduler.tick()
            return
        # 决策输出逐块带来源节点（D68）：按节点拆成多条指令，request_id 与各块
        # 期限取同值，组内块序保持前缀深度顺序（D56、D71、D68）。
        groups: dict[str, list] = {}
        for offset, seq in enumerate(range(binding.start_block, end)):
            node = nodes[offset] or source_node
            deadline = (
                deadlines[offset] if offset < len(deadlines) else binding.deadline_ms
            )
            groups.setdefault(node, []).append(
                (binding.block_hashes[seq], seq, deadline)
            )
        for node, blocks in groups.items():
            self._scheduler.enqueue(binding.request_id, blocks, node)
        self._scheduler.tick()


class KVFerryConnector(KVConnectorBase_V1):
    """KVFerry 的 vLLM v1 适配器（M7：meta 通道 + 命中装配）。

    构造签名必须接受 kv_cache_config 并传给 super().__init__，这是外部模块
    connector 的加载要求（factory.py 的 supports_kw 检查）。额外依赖全部以
    关键字参数注入，vLLM 只传前三个位置参数，不影响生产加载；联调装置经
    AssemblyHub 接线，不需要在构造参数里传传输引擎。
    """

    @property
    def requires_kv_delivery(self) -> bool:
        # 仅消费远端块，不做保存；丢一次取回只是回退重算，不算必须送达。
        return False

    def may_load_async(self, request: Any) -> bool:
        # get_num_new_matched_tokens 命中时返回异步标记，让调度器先放行后续步骤。
        return True

    def __init__(
        self,
        vllm_config: Any,
        role: KVConnectorRole,
        kv_cache_config: Any = None,
        *,
        lookup: LookupProtocol | None = None,
        decision: DecisionClient | None = None,
        force_action: int | None = None,
        report: ReportClient | None = None,
        hooks: HookAggregator | None = None,
        queue_length_provider: Callable[[], int] | None = None,
        decide: Callable[[Any, int], int] | None = None,
        deadline_provider: Callable[[int], int] | None = None,
        registrar: Callable[[Binding], None] | None = None,
        clock: Callable[[], int] | None = None,
        block_size: int | None = None,
        hash_to_id: Callable[[object], str] | None = None,
        stats: StepStatsHub | None = None,
    ) -> None:
        super().__init__(vllm_config, role, kv_cache_config)

        self._hub = _ASSEMBLY_HUB
        extra: dict[str, Any] = dict(
            getattr(self._kv_transfer_config, "kv_connector_extra_config", None) or {}
        )
        self._clock = clock or _monotonic_ms
        # stats 聚合点（99.0 stats 接线、10.1 decode 步时间挂点）：显式注入
        # 优先（联调装置口径）；未注入时调度进程侧按 extra_config 开关
        # （step_stats_enabled，缺省启用）在构造期生产装配，worker 角色实例
        # 不装配，get_kv_connector_stats 返回 None。
        self._stats_call_ms: int | None = None
        if stats is not None:
            self._stats = stats
        elif role == KVConnectorRole.SCHEDULER and _step_stats_enabled(extra):
            self._stats = self._build_step_stats_hub(extra)
        else:
            self._stats = None
        self._hash_to_id = hash_to_id or _hash_to_text
        self._deadline_ms = int(extra.get("deadline_ms", DEFAULT_DEADLINE_MS))
        self._source_node = str(extra.get("source_node", ""))
        self._block_size = self._resolve_block_size(block_size, extra, vllm_config)
        self._hash_block_size = self._resolve_hash_block_size()
        self._num_groups = self._resolve_num_groups()
        self._lookup = lookup or self._hub.lookup or self._build_lookup(extra)
        # force_action 旁路动作（D125）：强制对照组由 bench 装配层经
        # kv_connector_extra_config 的 force_action 键下发，vLLM 加载路径与显式
        # 参数两通道，显式参数优先；0（UNSPECIFIED）即不旁路，决策查询走真实
        # 仲裁。非法值由决策服务拒绝（D125），本侧原样透传。
        if force_action is None:
            configured = extra.get("force_action")
            force_action = (
                int(configured)
                if configured is not None
                else FORCE_ACTION_UNSPECIFIED
            )
        self._force_action = int(force_action)
        # 配置 decision_addr 时建决策客户端；未配置保持直查存储节点的既有行为。
        self._decision = (
            decision if decision is not None else self._build_decision(extra)
        )
        # 完成上报客户端（M8，D85）：与决策查询同地址同监听（D73）。
        self._report = report if report is not None else self._build_report(extra)
        # 钩子聚合与打点（D88）：聚合随查询携带，聚合器作为打点器的 sink，
        # 开关按 extra_config 的 hook_report_enabled 解析（缺省 true）。
        self._hooks = hooks if hooks is not None else HookAggregator()
        self._hook_reporter = HookReporter(
            sink=self._hooks.feed, enabled=report_enabled(extra), clock=self._clock
        )
        self._queue_length = queue_length_provider or (lambda: 0)
        self._decide = decide or self._default_decide
        self._deadline_provider = deadline_provider or (
            lambda now_ms: now_ms + self._deadline_ms
        )
        self._registrar = registrar

        # scheduler 侧状态：一次命中登记的生命周期，全部留在本实例内。
        self._bindings: dict[str, Binding] = {}
        self._bindings_lock = threading.Lock()
        # 已回填的请求 id：每请求一次回填调用（M8 计划条目，D85）。
        self._completion_reported: set[str] = set()
        # worker 侧状态：装配结果与上报集合。
        self._reported: set[str] = set()
        self._finished_recving: set[str] = set()
        self._failed_reqs: set[str] = set()
        self._failed_blocks: set[int] = set()
        self._async: dict[str, _AsyncLoad] = {}

        if role == KVConnectorRole.SCHEDULER:
            self._hub.note_scheduler_connector(self)

        logger.info(
            "kvferry upstream init role=%s block_size=%d hash_block_size=%s "
            "kv_groups=%s deadline_ms=%d source_node=%s",
            role.name,
            self._block_size,
            self._hash_block_size,
            self._num_groups,
            self._deadline_ms,
            self._source_node or "none",
        )

    # ---------------------------------------------------------- 配置解析

    @staticmethod
    def _resolve_block_size(
        block_size: int | None, extra: dict[str, Any], vllm_config: Any
    ) -> int:
        """块大小优先取注入值，其次 extra_config，最后 vLLM 的缓存配置。"""
        if block_size is not None:
            return block_size
        configured = extra.get("block_size")
        if configured is not None:
            return int(configured)
        cache_config = getattr(vllm_config, "cache_config", None)
        resolved = getattr(cache_config, "block_size", None)
        if isinstance(resolved, int) and resolved > 0:
            return resolved
        return DEFAULT_BLOCK_SIZE

    def _resolve_hash_block_size(self) -> int:
        """从 vLLM 配置读 hash_block_size（Request.block_hashes 的粒度）。

        engine 解析后的 kv_cache_config.hash_block_size 是权威值；测试注入
        未带该字段时回退调度块大小。换算口径：命中块数乘 hash_block_size。
        """
        resolved = getattr(self._kv_cache_config, "hash_block_size", None)
        if isinstance(resolved, int) and resolved > 0:
            return resolved
        return self._block_size

    def _resolve_num_groups(self) -> int | None:
        groups = getattr(self._kv_cache_config, "kv_cache_groups", None)
        if groups is None:
            # 测试注入的 kv_cache_config 不带组信息，按单组处理。
            return None
        return len(groups)

    @staticmethod
    def _build_lookup(extra: dict[str, Any]) -> LookupProtocol:
        """有 storage 地址时走 gRPC 批量查询，否则降级为全未命中。"""
        address = extra.get("storage_addr")
        if not address:
            logger.warning(
                "kvferry upstream storage_addr not configured, every lookup misses"
            )
            return _MissLookup()
        timeout_ms = int(extra.get("lookup_timeout_ms", 500))
        return GrpcLookupClient(grpc.insecure_channel(str(address)), timeout_ms=timeout_ms)

    @staticmethod
    def _build_decision(extra: dict[str, Any]) -> DecisionClient | None:
        """配置 decision_addr 时建决策客户端；未配置返回 None。

        decision_rpc_timeout_ms 缺省 100（D69），键与地址同在 extra_config。
        replica_id 是本副本标识（D67、D117），键与 gear_reporter 的装配处同源
        （D99），档位读数按它取槽（D116）；未配置传空串按满额缺省口径，不
        新造缺省值。
        """
        address = extra.get("decision_addr")
        if not address:
            return None
        timeout_ms = int(
            extra.get("decision_rpc_timeout_ms", DEFAULT_DECISION_RPC_TIMEOUT_MS)
        )
        replica_id = str(extra.get("replica_id", ""))
        return GrpcDecisionClient(
            grpc.insecure_channel(str(address)),
            timeout_ms=timeout_ms,
            replica_id=replica_id,
        )

    @staticmethod
    def _build_report(extra: dict[str, Any]) -> ReportClient | None:
        """配置 decision_addr 时建完成上报客户端，与决策查询同监听（D73）。

        未配置决策地址时没有决策服务也就没有决策记录可回填（D93），返回
        None 不上报。
        """
        address = extra.get("decision_addr")
        if not address:
            return None
        timeout_ms = int(
            extra.get("decision_rpc_timeout_ms", DEFAULT_DECISION_RPC_TIMEOUT_MS)
        )
        return GrpcReportClient(
            grpc.insecure_channel(str(address)), timeout_ms=timeout_ms
        )

    def _build_step_stats_hub(self, extra: dict[str, Any]) -> StepStatsHub:
        """生产装配 StepStatsHub（99.0 stats 接线、10.3 缺口表 stats 挂点）。

        vLLM 加载路径只传三个位置参数，stats 显式参数为 None：调度进程侧在
        构造期建基线、档位回路与引擎步时间读数三件套，经 get_kv_connector_stats
        每步转发。静态基线经表库读取，表库根未设置或表不可用时退纯自估模式
        （D92、R68），可观测旁路不挡引擎加载；回路口径七键按 extra_config
        解析（D97）；档位回路对 M6 调度器的依赖经装配中心延迟解析
        （_DeferredGearScheduler），调度器登记前窗口判定按档位不动降级。
        在飞块数读数装配方暂缺，按无负载窗口口径（0）处理，与 10.3 注入
        装置一致。
        """
        cfg = _build_control_config(extra)
        static_s = self._load_baseline_static_s()
        loop = ControlLoop(
            _DeferredGearScheduler(self._hub),
            StepTimeBaseline(static_s, cfg.decode_recover_pct),
            cfg,
            inflight_provider=lambda: 0,
        )
        logger.info(
            "kvferry stats hub assembled window_steps=%d debounce=%d baseline=%s "
            "result=ready",
            cfg.control_window_steps,
            cfg.control_debounce_windows,
            "static" if static_s is not None else "self_estimate",
        )
        return StepStatsHub(loop, self._step_interval_s)

    @staticmethod
    def _load_baseline_static_s() -> float | None:
        """读表库反向子表 0 行静态基线（D94）；表库根未配置退纯自估（D92）。

        KVFERRY_COST_TABLE_ROOT 未设置时 load_static_baseline 按表库必填报错
        （D36）：stats 聚合点是可观测旁路，按纯自估模式继续（R68），不挡
        引擎加载；表库根已设置但表不可用时 load_static_baseline 内部已退
        None 并记缺行日志。
        """
        try:
            return load_static_baseline()
        except RuntimeError:
            logger.warning(
                "kvferry stats hub baseline root_unconfigured "
                "result=self_estimate_only"
            )
            return None

    def _step_interval_s(self) -> float | None:
        """引擎 decode 计时的 connector 侧读数：相邻两次 stats 钩子的时钟差。

        vLLM 调度循环每步恰好调用一次 get_kv_connector_stats（stats 汇总点，
        在 connector 状态更新之后），步间隔与引擎 step 推进同频同相；首步无
        前值返回 None，时钟未推进的非正间隔同样返回 None——0 不是实测读数，
        本步不喂窗不上报，引擎按空 stats 跳过聚合。
        """
        now = self._clock()
        last = self._stats_call_ms
        self._stats_call_ms = now
        if last is None:
            return None
        interval_s = (now - last) / 1000.0
        return interval_s if interval_s > 0 else None

    def set_registrar(self, registrar: Callable[[Binding], None] | None) -> None:
        """构造后接入 M6 调度器，避免 connector 与 scheduler 的构造顺序成环。"""
        self._registrar = registrar

    # ---------------------------------------------------------- scheduler 侧

    @staticmethod
    def _default_decide(request: Any, matched_blocks: int) -> int:
        """默认决策：命中多少块就取回多少块。决策算术由后续里程碑接入。"""
        return matched_blocks

    @staticmethod
    def _session_of(request: Any) -> str:
        return str(getattr(request, "session_id", "") or "")

    @staticmethod
    def _must_fetch_of(request: Any) -> bool:
        """must_fetch 策略解析（D126）：kv_transfer_params 的 n 键取 must_fetch。

        pin 与 release 不构成承诺，键缺省与未知取值同样按非承诺处理；策略
        三值语义不变（2 架构），connector 只把承诺标记透传给决策查询。
        """
        params = getattr(request, "kv_transfer_params", None)
        if not isinstance(params, dict):
            return False
        return params.get(POLICY_KEY) == POLICY_MUST_FETCH

    @staticmethod
    def _trace_id_of(request: Any, request_id: str) -> str:
        return str(getattr(request, "trace_id", "") or "") or request_id

    def _lookup_plan(
        self,
        request: Any,
        request_id: str,
        hashes: tuple[str, ...],
        start_block: int,
        block_size: int,
        num_computed_tokens: int,
    ) -> tuple[int, tuple[int, ...], tuple[str, ...], int] | None:
        """未配置决策地址的既有路径：直查存储节点，命中多少取多少（占位）。"""
        results = self._lookup.lookup(hashes)
        matched = 0
        for result in results[start_block:]:
            if not result.found:
                break
            matched += 1

        num_tokens = getattr(request, "num_tokens", None)
        if isinstance(num_tokens, int) and num_tokens > 0:
            remaining = max(0, num_tokens - num_computed_tokens)
            matched = min(matched, remaining // block_size)

        if matched <= 0:
            logger.info(
                "kvferry upstream lookup request_id=%s blocks=%d matched=0 "
                "external_tokens=0 prefix_depth=%d result=miss",
                request_id,
                len(hashes),
                start_block,
            )
            return None

        decided = int(self._decide(request, matched))
        decided = min(max(decided, 0), matched)
        if decided <= 0:
            logger.info(
                "kvferry upstream lookup request_id=%s blocks=%d matched=%d "
                "external_tokens=0 prefix_depth=%d result=decision_zero",
                request_id,
                len(hashes),
                matched,
                start_block,
            )
            return None

        deadline_ms = int(self._deadline_provider(self._clock()))
        return decided, (), (), deadline_ms

    def _decision_plan(
        self,
        request: Any,
        request_id: str,
        hashes: tuple[str, ...],
        start_block: int,
        block_size: int,
        num_computed_tokens: int,
        *,
        must_fetch: bool = False,
    ) -> tuple[int, tuple[int, ...], tuple[str, ...], int] | None:
        """决策查询路径：HBM 已命中前缀不进决策查询（D67），剩余前缀发查询。

        动作是取回时块列表给出取回块序、逐块期限与来源节点（D68、D56）；动作是
        重算或不可取回、以及超时降级时返回 None，请求走正常 prefill。
        must_fetch 是请求策略的承诺标记（D126），随查询携带进决策记录（D84）。
        force_action 是组级旁路动作（D125）：强制对照组随每次查询携带，决策
        跳过仲裁直接输出指定动作并标 bypass；0 即不旁路走真实仲裁（kvferry 组）。
        """
        prefix = hashes[start_block:]
        if not prefix:
            return None
        outcome = self._decision.query(
            prefix_hashes=prefix,
            queue_length=int(self._queue_length()),
            request_id=request_id,
            session=self._session_of(request),
            trace_id=self._trace_id_of(request, request_id),
            # 钩子聚合三项随查询携带（D88）：零值表示无数据（D88）。
            last_avg_step_ms=self._hooks.avg_step_ms(),
            last_decode_batch=self._hooks.decode_batch(),
            last_prefill_tokens=self._hooks.prefill_tokens(),
            force_action=self._force_action,
            must_fetch=must_fetch,
        )
        if outcome.action != ACTION_RETRIEVE:
            logger.info(
                "kvferry upstream lookup request_id=%s blocks=%d matched=0 "
                "external_tokens=0 prefix_depth=%d result=decision_%s reason=%s",
                request_id,
                len(hashes),
                start_block,
                outcome.action,
                outcome.reason or "none",
            )
            return None
        blocks = outcome.blocks
        num_tokens = getattr(request, "num_tokens", None)
        if isinstance(num_tokens, int) and num_tokens > 0:
            remaining = max(0, num_tokens - num_computed_tokens)
            blocks = blocks[: remaining // block_size]
        if not blocks:
            logger.info(
                "kvferry upstream lookup request_id=%s blocks=%d matched=0 "
                "external_tokens=0 prefix_depth=%d result=decision_zero",
                request_id,
                len(hashes),
                start_block,
            )
            return None
        if tuple(b.block_hash for b in blocks) != tuple(prefix[: len(blocks)]):
            # 块顺序即前缀深度顺序（D68）：对不上按重算，不装配错块。
            logger.warning(
                "kvferry upstream decision request_id=%s blocks=%d "
                "prefix_depth=%d result=decision_hash_mismatch",
                request_id,
                len(blocks),
                start_block,
            )
            return None
        deadlines = tuple(b.deadline_ms for b in blocks)
        nodes = tuple(b.node_id for b in blocks)
        return len(blocks), deadlines, nodes, min(deadlines)

    @staticmethod
    def _request_id(request: Any) -> str:
        request_id = getattr(request, "request_id", None)
        return str(request_id) if request_id is not None else ""

    def _hit_guard_reason(self) -> str | None:
        """返回拒绝命中的原因；None 表示装配链路就绪。

        registrar、装配回调与进程模式三者任一未就绪都不返回命中：返回
        命中却无法装配会让调度器在 WAITING_FOR_REMOTE_KVS 永久等待。
        多进程引擎的进程模式由 worker 绑定检查覆盖：worker 绑定发生在
        worker 进程，scheduler 进程内的 hub 缺这一侧。
        """
        if self._num_groups is not None and self._num_groups > 1:
            return "multi_group"
        if self._registrar is None and self._hub.registrar is None:
            return "registrar"
        if self._hub.fetch is None:
            return "fetch"
        if not (self._hub.worker_ready or self._hub.shared_ready):
            return "assembly"
        return None

    def get_num_new_matched_tokens(
        self, request: Any, num_computed_tokens: int
    ) -> tuple[int | None, bool]:
        """查询外部命中并登记候选；命中时返回异步加载标记。

        external_tokens 只覆盖从 num_computed_tokens 起连续的命中块，遇到
        第一个未命中块即停止（base.py 要求只取实际可用的最大前缀）。返回
        0 时必须是同步语义 (0, False)，避免调度器等待一个不会到来的完成
        事件。同一请求重复查询按幂等回放原结果，不重复查询、不重复登记。

        真正的传输登记推迟到 update_state_after_alloc：上游回退时清理候选
        登记，不产孤儿传输。
        """
        request_id = self._request_id(request)
        with self._bindings_lock:
            binding = self._bindings.get(request_id)
        if binding is not None:
            if binding.phase in (BindingPhase.PENDING, BindingPhase.TRANSFERRING):
                logger.info(
                    "kvferry upstream lookup request_id=%s external_tokens=%d "
                    "phase=%s result=idempotent",
                    request_id,
                    binding.external_tokens,
                    binding.phase.value,
                )
                return binding.external_tokens, True
            # DONE/FAILED：一次请求只给一次外部取回机会，重算走本地计算。
            logger.info(
                "kvferry upstream lookup request_id=%s phase=%s "
                "external_tokens=0 result=already_settled",
                request_id,
                binding.phase.value,
            )
            return 0, False

        guard = self._hit_guard_reason()
        if guard is not None:
            logger.warning(
                "kvferry upstream hit guard request_id=%s reason=%s result=miss",
                request_id,
                guard,
            )
            return 0, False

        raw_hashes = list(getattr(request, "block_hashes", None) or [])
        hashes = tuple(self._hash_to_id(block_hash) for block_hash in raw_hashes)
        block_size = self._hash_block_size
        start_block = max(0, num_computed_tokens // block_size)

        if not hashes or start_block >= len(hashes):
            logger.info(
                "kvferry upstream lookup request_id=%s blocks=%d matched=0 "
                "external_tokens=0 prefix_depth=%d result=no_block",
                request_id,
                len(hashes),
                start_block,
            )
            return 0, False

        if self._decision is not None:
            # 配置 decision_addr：命中查询先调决策服务（D67），决策输出替代
            # 「命中多少取多少」占位（D68）；超时按重算（D69、R58）。must_fetch
            # 承诺标记随查询携带（D126）。
            plan = self._decision_plan(
                request,
                request_id,
                hashes,
                start_block,
                block_size,
                num_computed_tokens,
                must_fetch=self._must_fetch_of(request),
            )
        else:
            plan = self._lookup_plan(
                request, request_id, hashes, start_block, block_size, num_computed_tokens
            )
        if plan is None:
            return 0, False
        matched, deadlines, nodes, deadline_ms = plan
        external_tokens = matched * block_size
        binding = Binding(
            request_id=request_id,
            block_hashes=hashes,
            block_size=block_size,
            start_block=start_block,
            matched_blocks=matched,
            source_node=self._source_node,
            deadline_ms=deadline_ms,
            block_deadlines=deadlines,
            block_nodes=nodes,
            num_computed_tokens=num_computed_tokens,
            external_tokens=external_tokens,
        )
        with self._bindings_lock:
            # 并发重入以首个查询为准，保持幂等。
            self._bindings.setdefault(request_id, binding)

        logger.info(
            "kvferry upstream lookup request_id=%s blocks=%d matched=%d "
            "external_tokens=%d prefix_depth=%d deadline_ms=%d result=hit",
            request_id,
            len(hashes),
            matched,
            external_tokens,
            start_block,
            deadline_ms,
        )
        return external_tokens, True

    def update_state_after_alloc(
        self, request: Any, blocks: Any, num_external_tokens: int
    ):
        """把 vLLM 分配的块槽位映射到外部命中块；此处才真正登记传输。

        blocks 是该请求的全部分配块（scheduler.py 传 get_blocks(request_id)），
        外部命中块从 start_block 起，与其块序一一对应。上游回退
        （num_external_tokens=0）时清理候选登记，不产孤儿传输。长度或块序
        不符时不做尾部猜测，不映射并按失败处理。
        """
        request_id = self._request_id(request)
        with self._bindings_lock:
            binding = self._bindings.get(request_id)
            if binding is None:
                return
            if num_external_tokens <= 0:
                # 上游回退（partial_tail 分支等）：清理候选登记。
                if binding.phase is BindingPhase.PENDING:
                    del self._bindings[request_id]
                    logger.info(
                        "kvferry upstream alloc request_id=%s external_tokens=%d "
                        "result=retracted",
                        request_id,
                        num_external_tokens,
                    )
                return
            if binding.phase is not BindingPhase.PENDING:
                # TRANSFERRING 重复确认幂等；终态不动。
                return

            count = min(
                num_external_tokens // binding.block_size,
                binding.matched_blocks,
            )
            if count <= 0:
                del self._bindings[request_id]
                logger.warning(
                    "kvferry upstream alloc request_id=%s external_tokens=%d "
                    "result=retracted",
                    request_id,
                    num_external_tokens,
                )
                return

            mappings, mismatch = self._map_blocks(binding, blocks, count)
            if mismatch is not None:
                self._settle_failed_locked(binding, mismatch)
                return
            # 先落映射与占位状态再放锁：登记回调可能同步触发 D61 回调
            # （期限立即到期时撤读链路会回到 on_request_done），回调需要
            # 重新拿本锁，不能在锁内调用。
            binding.mappings = mappings
            binding.phase = BindingPhase.TRANSFERRING

        registrar = self._registrar or self._hub.registrar
        try:
            registrar(binding)
        except Exception as exc:  # 传输登记失败不能让引擎崩，按失败处理。
            with self._bindings_lock:
                self._settle_failed_locked(binding, f"register_error:{exc}")
            logger.warning(
                "kvferry upstream register failed request_id=%s blocks=%d "
                "prefix_depth=%d result=register_error error=%s",
                request_id,
                binding.matched_blocks,
                binding.start_block,
                exc,
            )
            return

        logger.info(
            "kvferry upstream alloc request_id=%s mapped_blocks=%d "
            "prefix_depth=%d result=mapped",
            request_id,
            len(mappings),
            binding.start_block,
        )

    def _settle_failed_locked(self, binding: Binding, reason: str) -> None:
        """装配前置失败：不映射（或回滚映射），按失败处理并下发终态计划。"""
        binding.phase = BindingPhase.FAILED
        binding.mappings = []
        binding.done_event = RequestDoneEvent(
            request_id=binding.request_id,
            completed_block_ids=frozenset(),
            failed_block_ids=frozenset(
                binding.block_hashes[
                    binding.start_block : binding.start_block + binding.matched_blocks
                ]
            ),
            prefix_depth=0,
            transferred_bytes=0,
        )
        logger.warning(
            "kvferry upstream alloc request_id=%s reason=%s result=plan_failed",
            binding.request_id,
            reason,
        )

    @staticmethod
    def _map_blocks(
        binding: Binding, blocks: Any, count: int
    ) -> tuple[list[BlockMapping], str | None]:
        """把命中块映射到 vLLM 块槽位；块序与长度不符时返回失败原因。

        上游给的是该请求的全部块槽位，命中块从 binding.start_block 起与其
        块序一一对应；不满足时按失败处理，不做尾部对齐猜测。
        """
        try:
            groups = blocks.get_block_ids()
        except AttributeError:
            return [], "no_block_ids"
        if len(groups) != 1:
            return [], "multi_group"
        group = list(groups[0])
        start = binding.start_block
        if start + count > len(group):
            return [], "block_seq_mismatch"
        mappings = [
            BlockMapping(
                block_hash=binding.block_hashes[start + index],
                vllm_block_id=int(group[start + index]),
                block_seq=start + index,
            )
            for index in range(count)
        ]
        return mappings, None

    def build_connector_meta(self, scheduler_output: Any) -> KVConnectorMetadata:
        """构建本 step 的装配计划 meta，经 vLLM 通道传给 worker。

        调度循环挂点是本回调：每 step 打一条 step 推进上报喂进聚合器，chunk
        边界按调度输出判定后各打一条（D88）；开关关闭时不打点不聚合（D88）。
        """
        emit_step(self._hook_reporter, scheduler_output, now_ms=self._clock())
        emit_chunk_boundaries(
            self._hook_reporter, scheduler_output, now_ms=self._clock()
        )
        plans: list[LoadPlan] = []
        with self._bindings_lock:
            for binding in self._bindings.values():
                if binding.phase is BindingPhase.PENDING:
                    continue
                plans.append(self._plan_of(binding))
        return KVFerryConnectorMetadata(loads=tuple(plans))

    def _plan_of(self, binding: Binding) -> LoadPlan:
        mapped = bool(binding.mappings)
        if mapped:
            hashes = tuple(m.block_hash for m in binding.mappings)
            ids = tuple(m.vllm_block_id for m in binding.mappings)
        else:
            hashes = tuple(
                binding.block_hashes[
                    binding.start_block : binding.start_block + binding.matched_blocks
                ]
            )
            ids = ()
        failed: tuple[str, ...] = ()
        if binding.phase is BindingPhase.FAILED:
            event = binding.done_event
            failed = tuple(event.failed_block_ids) if event else hashes
        elif binding.phase is BindingPhase.DONE:
            event = binding.done_event
            failed = tuple(event.failed_block_ids) if event else ()
        return LoadPlan(
            request_id=binding.request_id,
            block_hashes=hashes,
            vllm_block_ids=ids,
            block_seq_start=binding.start_block,
            block_size=binding.block_size,
            done=binding.phase in (BindingPhase.DONE, BindingPhase.FAILED),
            failed_hashes=failed,
        )

    def _report_completion(
        self,
        request_id: str,
        completed_ms: int,
        *,
        fetch_ok: bool,
        fetch_status: int | None = None,
        fetch_failure_kind: int | None = None,
    ) -> None:
        """经 report.py 回填一次取回完成（D85），每请求一次，失败静默。

        时机口径：上报点选在请求级终态落定处一次携带 D85 字段（终态一次
        上报），依据有二——M8 计划条目「每条请求级事件对应一次回填调用」；
        D93 回填按请求 id 定位重写整行，completed_ms 与 ttft_ms 同次落盘，拆
        两次上报会把中间态 TTFT 写成占位假值。取回产出标记按 D107：完成块
        集合非空为真，装配前置失败与零产出失败为假，completed_ms 是终态
        时刻，成败由产出标记区分。取回结果成败按 D85：终态失败（装配前置
        失败、零产出终态失败含期限错过撤读）随报文携带失败值，违约判定据
        此触发（D126）；产出非空的终态与成功路径保持旧口径不携带成败（D85
        未携带按旧口径只看产出标记，D107 产出真不能记失败）。失败原因细分
        按 D128：只在成败为失败时随报文携带，成功路径不携带，细分取值由各
        失败路径判定。TTFT 产生晚于
        装配完成（首 token 在 prefill 之后），connector 钩子集内拿不到引擎
        首 token 时刻（vLLM v1 的 TTFT 统计不在 Request 对象上），ttft_ms
        以 0 占位，待进度钩子（D88，M9）接入后在此触发点补齐。
        """
        if self._report is None or request_id in self._completion_reported:
            return
        self._completion_reported.add(request_id)
        # 时刻取单调时钟毫秒（R54）。上报失败静默（D85、R55）：ReportClient
        # 内部吞 RPC 异常，这里再兜底一层，上报旁路不影响取回链路。
        try:
            self._report.report(
                request_id, completed_ms, 0, fetch_ok, fetch_status, fetch_failure_kind
            )
        except Exception as exc:
            logger.warning(
                "kvferry report completion request_id=%s reason=%s result=failed",
                request_id,
                exc,
            )

    def on_request_done(self, event: RequestDoneEvent) -> None:
        """接收 M6 的 D61 请求级事件（传输线程回调），登记请求级终态。

        失败请求同样登记；重复事件直接丢弃（幂等），不重复计入失败块。
        """
        with self._bindings_lock:
            binding = self._bindings.get(event.request_id)
            if binding is None:
                logger.info(
                    "kvferry upstream done request_id=%s result=unknown_request",
                    event.request_id,
                )
                return
            if binding.done_event is not None:
                logger.info(
                    "kvferry upstream duplicate request_id=%s result=duplicate",
                    event.request_id,
                )
                return
            binding.done_event = event
            binding.phase = BindingPhase.DONE
        logger.info(
            "kvferry upstream done request_id=%s completed=%d failed=%d "
            "prefix_depth=%d bytes=%d result=done",
            event.request_id,
            len(event.completed_block_ids),
            len(event.failed_block_ids),
            event.prefix_depth,
            event.transferred_bytes,
        )
        # 请求级事件（D61）后触发回填（D85）：completed_ms 取终态落定时刻，
        # 取回产出标记按完成块集合是否非空取值（D107）。完成集合为空且失败
        # 集合非空是终态失败（期限错过撤读等，D85、D126），成败随报文携带
        # 失败值；产出非空的终态与成功路径保持旧口径不携带成败（D85、D107）。
        # 失败原因细分按 D128：零产出失败且终态时刻已过块期限即期限错过撤读
        # （同请求各块期限同值取最早期限，D56），其余零产出失败按其他细分。
        failure_kind = None
        if event.failed_block_ids and not event.completed_block_ids:
            deadline = (
                min(binding.block_deadlines)
                if binding.block_deadlines
                else binding.deadline_ms
            )
            failure_kind = (
                FETCH_FAILURE_KIND_DEADLINE_MISSED
                if self._clock() >= deadline
                else FETCH_FAILURE_KIND_OTHER
            )
        self._report_completion(
            event.request_id,
            self._clock(),
            fetch_ok=bool(event.completed_block_ids),
            fetch_status=(
                FETCH_STATUS_FAILED
                if event.failed_block_ids and not event.completed_block_ids
                else None
            ),
            fetch_failure_kind=failure_kind,
        )

    def get_kv_connector_stats(self) -> KVConnectorStats | None:
        """上报本步 decode 步时间（99.0 stats 接线、10.1 decode 步时间挂点）。

        经 StepStatsHub.collect() 读一次步时间测量并喂进回路窗口（D97），
        读数包装进 KVFerryConnectorStats 返回；hub 未装配或本步无读数返回
        None，引擎侧按空 stats 跳过聚合。stats 是可观测旁路：聚合链路异常
        静默降级返回 None（R55 上报旁路同口径），不影响取回与调度主链路。
        """
        if self._stats is None:
            return None
        try:
            step_s = self._stats.collect()
        except Exception as exc:
            logger.warning("kvferry stats collect result=failed error=%s", exc)
            return None
        if step_s is None:
            return None
        return KVFerryConnectorStats(step_s)

    def update_connector_output(self, connector_output: KVConnectorOutput):
        """消费 worker 回流：把已上报终态的请求在 scheduler 侧落终态。

        worker 上报后调度器会放行或重算请求；binding 不落终态的话，重算
        请求再次调度时会因幂等分支重复返回命中，请求二次进入等待并卡死。
        """
        recved = set(connector_output.finished_recving or ())
        failed = set(connector_output.failed_recving or ())
        for request_id in recved:
            settled_failed = False
            failure_kind = None
            with self._bindings_lock:
                binding = self._bindings.get(request_id)
                if binding is None:
                    continue
                if binding.phase is BindingPhase.TRANSFERRING:
                    binding.phase = (
                        BindingPhase.FAILED if request_id in failed else BindingPhase.DONE
                    )
                    settled_failed = request_id in failed
                    if settled_failed:
                        # worker 回执失败（D61 未经本实例或 worker 装配失败）：
                        # 细分按 worker 回执失败携带（D128）。
                        failure_kind = FETCH_FAILURE_KIND_WORKER_REPORT_FAILED
                elif binding.phase is BindingPhase.FAILED and request_id in failed:
                    # 装配前置失败的终态已在登记时落定（无映射无传输），worker
                    # 对终态计划直报失败的回流在此收口触发回填（D85、D126）；
                    # 细分按装配前置失败携带（D128）。
                    settled_failed = True
                    failure_kind = FETCH_FAILURE_KIND_BINDING_FAILED
                else:
                    continue
            logger.info(
                "kvferry upstream recv settled request_id=%s failed=%s result=%s",
                request_id,
                settled_failed,
                "worker_failed" if settled_failed else "worker_done",
            )
            # worker 回执终态兜底触发回填（D64→D85）：跨进程两段式回执下
            # D61 事件不经本实例时，回流落终态是唯一终态信号。产出标记按
            # D107：worker 回执失败的请求完成块集合为空，取假值；请求级
            # 终态失败成败随报文携带失败值（D85、D126），细分按失败路径
            # 携带（D128），成功路径不携带。
            self._report_completion(
                request_id,
                self._clock(),
                fetch_ok=not settled_failed,
                fetch_status=FETCH_STATUS_FAILED if settled_failed else None,
                fetch_failure_kind=failure_kind,
            )

    def request_finished(
        self, request: Any, block_ids: list[int]
    ) -> tuple[bool, dict[str, Any] | None]:
        """请求结束，释放登记；不接管块释放，重复调用幂等。"""
        request_id = self._request_id(request)
        with self._bindings_lock:
            self._bindings.pop(request_id, None)
        self._async.pop(request_id, None)
        self._completion_reported.discard(request_id)
        logger.info(
            "kvferry upstream request finished request_id=%s blocks=%d result=cleanup",
            request_id,
            len(block_ids or ()),
        )
        return False, None

    # ------------------------------------------------------------- worker 侧

    def register_kv_caches(self, kv_caches: dict[str, torch.Tensor]) -> None:
        """worker 侧 HBM 绑定：把 vLLM 的 KV 张量暴露给装配中心。"""
        self._hub.bind_worker(kv_caches, self._kv_cache_config)
        self._hub.note_worker_connector(self)
        logger.info(
            "kvferry upstream worker registered kv_caches=%d regions_ready=%s",
            len(kv_caches or {}),
            self._hub.worker_ready,
        )

    def unregister_kv_caches(self) -> None:
        self._hub.unbind_worker()

    def start_load_kv(self, forward_context: Any, **kwargs: Any) -> None:
        """按 meta 装配计划，把接收缓冲里的块数据写进 vLLM 块槽位。

        每 step 轮询：请求级快照未终态时本 step 不上报，等下一 step（R41）。
        """
        fetch = self._hub.fetch
        if fetch is not None:
            tick = getattr(fetch, "tick", None)
            if callable(tick):
                # 每 step 驱动传输引擎的期限判定与撤读。
                tick()
        if not self.has_connector_metadata():
            return
        meta = self._get_connector_metadata()
        if not isinstance(meta, KVFerryConnectorMetadata):
            return
        for plan in meta.loads:
            self._process_plan(plan)
        executor = self._hub.copy_executor
        poll = getattr(executor, "poll", None)
        if callable(poll):
            # 事件式执行器按 step 轮询完成情况，驱动拷贝回调。
            poll()

    def _process_plan(self, plan: LoadPlan) -> None:
        request_id = plan.request_id
        if request_id in self._reported:
            return
        if self._hub.copy_executor is not None:
            self._process_plan_async(plan)
            return
        if plan.done:
            # scheduler 侧已知的请求级终态（D61 或装配前置失败），直接上报。
            self._finalize(plan, plan.failed_hashes)
            return
        fetch = self._hub.fetch
        if fetch is None:
            # 装配层未就绪：本 step 不上报，等下一 step 轮询。
            return
        failed: list[str] = []
        for block_hash, vllm_block_id in zip(
            plan.block_hashes, plan.vllm_block_ids, strict=False
        ):
            state = fetch.state(request_id, block_hash)
            if state == "done":
                data = fetch.data(block_hash)
                if data is None or not self._hub.write_block(vllm_block_id, data):
                    failed.append(block_hash)
            elif state == "failed":
                failed.append(block_hash)
            else:
                # 还有块在途：请求级快照未终态，本 step 不放行。
                return
        self._finalize(plan, tuple(failed))

    def _process_plan_async(self, plan: LoadPlan) -> None:
        """异步装配分支：逐块提交传输 stream 拷贝，回调到齐后落定请求。"""
        request_id = plan.request_id
        if plan.done:
            # 请求级终态先到：丢弃未完成异步记录，避免迟到回调重复落定。
            self._async.pop(request_id, None)
            self._finalize(plan, plan.failed_hashes)
            return
        fetch = self._hub.fetch
        if fetch is None:
            return
        record = self._async.get(request_id)
        if record is None:
            record = _AsyncLoad(plan=plan)
            self._async[request_id] = record
        record.index.update(
            zip(plan.block_hashes, plan.vllm_block_ids, strict=False)
        )
        for block_hash, vllm_block_id in zip(
            plan.block_hashes, plan.vllm_block_ids, strict=False
        ):
            if vllm_block_id in record.submitted:
                continue
            state = fetch.state(request_id, block_hash)
            if state == "done":
                data = fetch.data(block_hash)
                if data is None:
                    record.submitted.add(vllm_block_id)
                    record.failed.append(block_hash)
                    continue
                record.submitted.add(vllm_block_id)
                record.remaining += 1
                self._hub.write_block_async(
                    vllm_block_id,
                    data,
                    self._make_copy_callback(request_id),
                )
            elif state == "failed":
                record.submitted.add(vllm_block_id)
                record.failed.append(block_hash)
            else:
                # 还有块在途：本 step 先等下一 step 再提交剩余块。
                return
        record.waiting = False
        self._maybe_finalize_async(request_id)

    def _make_copy_callback(
        self, request_id: str
    ) -> Callable[[int, bool], None]:
        def _done(vllm_block_id: int, ok: bool) -> None:
            record = self._async.get(request_id)
            if record is None:
                return
            record.remaining -= 1
            if not ok:
                block_hash = next(
                    (h for h, slot in record.index.items() if slot == vllm_block_id),
                    None,
                )
                if block_hash is not None:
                    record.failed.append(block_hash)
            self._maybe_finalize_async(request_id)

        return _done

    def _maybe_finalize_async(self, request_id: str) -> None:
        if request_id in self._reported:
            return
        record = self._async.get(request_id)
        if record is None or record.waiting or record.remaining > 0:
            return
        self._async.pop(request_id, None)
        self._finalize(
            record.plan, tuple(record.failed), index=record.index
        )

    def _finalize(
        self,
        plan: LoadPlan,
        failed_hashes: tuple[str, ...],
        index: dict[int, str] | None = None,
    ) -> None:
        """请求级终态落定：完成集合与失败集合进入 worker 上报通道。"""
        request_id = plan.request_id
        self._reported.add(request_id)
        self._finished_recving.add(request_id)
        if failed_hashes:
            self._failed_reqs.add(request_id)
            mapping = (
                index
                if index is not None
                else dict(zip(plan.block_hashes, plan.vllm_block_ids, strict=False))
            )
            for block_hash in failed_hashes:
                block_id = mapping.get(block_hash)
                if block_id is not None:
                    self._failed_blocks.add(block_id)
            logger.warning(
                "kvferry upstream load request_id=%s failed_blocks=%d "
                "blocks=%d result=failed",
                request_id,
                len(failed_hashes),
                len(plan.block_hashes),
            )
        else:
            logger.info(
                "kvferry upstream load request_id=%s blocks=%d result=assembled",
                request_id,
                len(plan.block_hashes),
            )

    def wait_for_layer_load(self, layer_name: str) -> None:
        # 装配在 start_load_kv 同步完成，无需逐层等待。
        return

    def save_kv_layer(
        self, layer_name: str, kv_layer: Any, attn_metadata: Any, **kwargs: Any
    ) -> None:
        # 消费端不保存 KV。
        return

    def wait_for_save(self) -> None:
        return

    def on_blocks_evicted(
        self,
        session: str,
        block_hashes: Sequence[str],
        near_usage: float = 0.0,
    ) -> None:
        """save 回调侧的保留决策触发点（D129、D76）：KV 从 HBM 逐出时发保留查询。

        vLLM v1 的块驱逐发生在引擎 KVCacheManager 内部，KVConnectorBase_V1 没有
        驱逐前拦截钩子，save_kv_layer 与 wait_for_save 是保存方向的钩子而非驱逐
        通知，本连接器的这两个钩子一直是空实现；驱逐点由装置或后续 vLLM 驱逐
        钩子接线后调用本方法。查询携带会话编号、逐出块哈希清单与近层当前占用
        比例（D129），逐块处置指令的对应动作是留近层跳过驱逐、沉远层触发下沉、
        丢弃放行驱逐（D129）；下沉流程（D76）在存储节点侧执行，连接器没有 HBM
        块写远层的通道，跳过驱逐也没有驱逐拦截点，动作逐块打点记录，真实执行
        留接线（R86）。查询失败或超时客户端按 D79 逐块沉远层返回，不阻塞驱逐
        路径。未配置决策地址时没有决策服务也就没有保留决策（D76），直接返回。
        """
        if self._decision is None or not session or not block_hashes:
            return
        outcome = self._decision.query_retention(
            session=session,
            block_hashes=block_hashes,
            near_usage=near_usage,
        )
        for d in outcome.directives:
            logger.info(
                "kvferry retention directive session=%s block_hash=%s action=%s "
                "confidence=%s layer=%s result=dispatched",
                session,
                d.block_hash,
                d.action,
                d.confidence,
                d.layer,
            )

    def get_finished(
        self, finished_req_ids: set[str]
    ) -> tuple[set[str], set[str]]:
        """返回 (finished_sending, finished_recving)。

        D61 请求级事件或接收侧快照终态一到就把请求放进 finished_recving，
        即使含失败块；重复终态计划由 _reported 去重，绝不重复上报。
        """
        recving = set(self._finished_recving)
        self._finished_recving.clear()
        for request_id in finished_req_ids or ():
            self._reported.discard(request_id)
            self._failed_reqs.discard(request_id)
        return set(), recving

    def get_transfer_results(
        self, finished_req_ids: set[str]
    ) -> KVConnectorTransferResults:
        """失败请求同时进 failed_recving，不只靠 invalid_block_ids 兜底。

        KVOutputAggregator 只上报 finished_recving 与 failed_recving 的交集，
        所以失败请求必须同时出现在两个集合里。
        """
        sending, recving = self.get_finished(finished_req_ids)
        failed = self._failed_reqs & recving
        self._failed_reqs -= failed
        return KVConnectorTransferResults(
            finished_sending=set(sending or ()),
            finished_recving=set(recving or ()),
            failed_recving=failed,
        )

    def get_block_ids_with_load_errors(self) -> set[int]:
        """返回本 step 待上报的失败块 id 集合，与 D61 失败集合同一映射。

        失败哈希按请求独立映射（LoadPlan 自带哈希到槽位的对应），跨请求
        不互串。
        """
        errors = set(self._failed_blocks)
        self._failed_blocks.clear()
        if errors:
            logger.warning(
                "kvferry upstream block errors blocks=%d result=load_error",
                len(errors),
            )
        return errors

    def shutdown(self) -> None:
        self._async.clear()
        self._hub.unbind_worker()