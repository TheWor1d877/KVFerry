"""传输引擎配置键与默认值（D60）。"""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import grpc

# transfer_path 的合法取值；rdma 走 verbs 通道，装配期探测不到设备或依赖时
# 按装配失败拒绝，不回退 TCP（D121、D185）。
VALID_PATHS = ("tcp", "rdma")

# 模型身份配置键（D322）：取值 name@revision，必填，缺省或非法在装配期拒绝。
MODEL_IDENTITY_KEY = "model_identity"


class ConfigError(ValueError):
    """配置取值非法。"""


@dataclass(frozen=True)
class ModelIdentity:
    """模型身份（D322）：名字与修订号，文本形式为 name@revision。"""

    name: str
    revision: str

    def __str__(self) -> str:
        return f"{self.name}@{self.revision}"


def parse_model_identity(
    raw: object, *, key: str = MODEL_IDENTITY_KEY
) -> ModelIdentity:
    """解析 name@revision（D322）：取最后一个 @ 分段，两段非空且不含空白。

    非字符串、缺 @、名字或修订号为空、含 NUL 或空白字符时抛 ConfigError，
    错误信息带配置键名。
    """
    if not isinstance(raw, str):
        raise ConfigError(f"{key} must be a string, got {raw!r}")
    if any(char == "\x00" or char.isspace() for char in raw):
        raise ConfigError(f"{key} must not contain NUL or whitespace, got {raw!r}")
    name, separator, revision = raw.rpartition("@")
    if not separator or not name or not revision:
        raise ConfigError(f"{key} must be in name@revision form, got {raw!r}")
    return ModelIdentity(name=name, revision=revision)


def model_identity_from_extra(extra: Mapping[str, Any]) -> ModelIdentity:
    """从 kv_connector_extra_config 读取并解析模型身份（D322），缺失即拒绝。"""
    if MODEL_IDENTITY_KEY not in extra:
        raise ConfigError(f"{MODEL_IDENTITY_KEY} is required")
    return parse_model_identity(extra[MODEL_IDENTITY_KEY])


# 写块通路七键的环境变量注入名（D143、D221）：env 名到 kv_connector_extra_config
# 键名一一对应，键集与 upstream 的 _SAVE_CFG_KEYS 相同。部署清单把七键写成
# 容器环境变量，connector 解析走同一键名；两份定义键集不一致时口径漂移。
SAVE_ENV_KEYS: dict[str, str] = {
    "KVFERRY_PUT_KV_ENABLED": "put_kv_enabled",
    "KVFERRY_KV_SPEC_BLOCK_BYTES": "kv_spec_block_bytes",
    "KVFERRY_KV_SPEC_PRECISION": "kv_spec_precision",
    "KVFERRY_KV_SPEC_BYTES_PER_TOKEN": "kv_spec_bytes_per_token",
    "KVFERRY_KV_SPEC_ALIGNMENT_PAD": "kv_spec_alignment_pad",
    "KVFERRY_PUT_KV_CONCURRENCY": "put_kv_concurrency",
    "KVFERRY_PUT_KV_TIMEOUT_MS": "put_kv_timeout_ms",
}

# 七键取值类型（D143）：开关取布尔，口径四项与并发、超时取整数或字符串。
SAVE_ENV_TYPES: dict[str, type] = {
    "put_kv_enabled": bool,
    "kv_spec_block_bytes": int,
    "kv_spec_precision": str,
    "kv_spec_bytes_per_token": int,
    "kv_spec_alignment_pad": int,
    "put_kv_concurrency": int,
    "put_kv_timeout_ms": int,
}


def _parse_env_value(key: str, raw: str) -> object:
    """按七键类型解析环境变量文本，非法值抛 ConfigError。"""
    convert = SAVE_ENV_TYPES[key]
    if convert is bool:
        text = raw.strip().lower()
        if text in ("1", "true", "yes", "on"):
            return True
        if text in ("0", "false", "no", "off"):
            return False
        raise ConfigError(f"{key} must be a bool, got {raw!r}")
    if convert is int:
        try:
            return int(raw)
        except ValueError:
            raise ConfigError(f"{key} must be an integer, got {raw!r}") from None
    return raw


def save_config_from_env(
    environ: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """从 KVFERRY_* 环境变量读写块通路七键（D143、D221）。

    只返回已设置的键，缺省与必填口径留给 connector 的写块通路装配：块字节
    未注入时按引擎缓存布局推导（D143），推导不出时写块通路不装配。值类型按
    SAVE_ENV_TYPES 转换，非法值在装配期抛 ConfigError，与 extra_config 解析
    同一早失败口径。
    """
    env = os.environ if environ is None else environ
    parsed: dict[str, Any] = {}
    for env_name, key in SAVE_ENV_KEYS.items():
        raw = env.get(env_name)
        if raw is None or raw == "":
            continue
        parsed[key] = _parse_env_value(key, raw)
    return parsed


def merge_save_env(
    extra: Mapping[str, Any], environ: Mapping[str, str] | None = None
) -> dict[str, Any]:
    """把七键环境变量合并进 kv_connector_extra_config，env 同名键优先（D221）。

    显式环境变量覆盖 extra_config 的同名键：部署清单以 env 为口径来源，
    加载期改 env 即改装配口径；未设置的键保留 extra_config 原值，不注入
    空值（空串按未设置处理）。
    """
    merged = dict(extra)
    merged.update(save_config_from_env(environ))
    return merged


@dataclass(frozen=True)
class TransferConfig:
    """传输配置键：引擎六键缺省按 D60，档位与控制律七键缺省按 D97。

    inflight_blocks_cap 为 None 表示尚未标定，装配时读取标定产出的并发上限；
    取整数时表示显式指定在飞块数上限。pinned_fallback 为 True 时，中转区
    pinned 分配失败退 pageable 内存继续取回（R52）。七键口径：decode_gate_pct
    是 decode 步时间增幅降档阈值，与标定干扰闸门同值同口径；decode_recover_pct
    是增幅回落升档阈值；control_window_steps 是观测窗口步数；
    control_debounce_windows 是连续越阈窗口数；concurrency_step_frac 是升降档
    步进占满额比例；concurrency_min_frac 是最低档占满额比例；
    gear_report_heartbeat_ms 是档位心跳间隔（D97）。rate_window_ms 是搬运速率
    滑动窗口时长（D100），None 表示尚未标定，生效值回落构造注入，取整数时
    表示显式指定窗口时长。layered_prefill_enabled 关闭时指令不带层序号字段，
    按整请求交付（D113）。
    """

    transfer_path: str = "tcp"
    # 模型身份（D322）：块 ID 按模型命名空间，装配期必填。
    model_identity: ModelIdentity | None = None
    inflight_blocks_cap: int | None = None
    rate_limit_mbps: int = 0
    lookup_timeout_ms: int = 500
    recv_buffer_mib: int = 64
    pinned_fallback: bool = True
    # D113 层间流水降级开关，connector 自有配置键。
    layered_prefill_enabled: bool = True
    # 档位与控制律七键（D97），10.0 口径表逐键对应。
    decode_gate_pct: float = 5.0
    decode_recover_pct: float = 2.0
    control_window_steps: int = 20
    control_debounce_windows: int = 3
    concurrency_step_frac: float = 0.25
    # D178：最低档位比例由八分之一上调到四分之一。第五跑实测 flip-ahead 时
    # 档位已降到最低档（满额 73 块取 9 块），最后一批 9 块差几毫秒被改判；
    # 上调后最低档为满额四分之一，最低在途块数翻倍。
    concurrency_min_frac: float = 0.25
    gear_report_heartbeat_ms: int = 1000
    # 搬运速率滑动窗口时长（D100）：None 表示尚未标定，生效值回落构造注入，
    # 注入缺省为 scheduler 模块常量；取整数时表示显式指定窗口时长。
    rate_window_ms: int | None = None
    # RDMA 数据通道五键（D60）：qp 数与显存池容量缺省取标定值，标定产出前
    # None 表示未标定，生效值回落 rdma 模块常量；rdma_hbm_pool_mib 未标定或
    # 取 0 时显存中转池不装配，接收落点固定主机中转（R119）。
    rdma_qp_count: int | None = None
    rdma_stripe_threshold_mib: int = 64
    rdma_cq_poll_batch: int = 32
    rdma_hbm_pool_mib: int | None = None
    rdma_ack_timeout_ms: int | None = None
    # RDMA 设备与交换五键（D184、D185）：设备名空串取第一台；端口号取 1..255；
    # gid_index 取 0 表示扫 IPv4-mapped 项自动选择，显式非零直接使用；
    # mtu_bytes 未设置取端口 active_mtu，设置时与端口值取较小；交换地址空串
    # 取数据面 transfer_addr。
    rdma_device: str = ""
    rdma_port_num: int = 1
    rdma_gid_index: int = 0
    rdma_mtu_bytes: int | None = None
    rdma_exchange_addr: str = ""
    # GDS 直连两键（D244、D245）：开关缺省 true，关闭时直连读通道不装配、
    # 取回落既有 pinned 通路；池容量缺省 None 走 KV 池容量推导，显式配置
    # 必须为正整数。
    direct_read_enabled: bool = True
    direct_hbm_pool_mib: int | None = None
    # 非连续命中开关（D268）：缺省 true；false 时回连续前缀与整块交付。
    non_contiguous_hit_enabled: bool = True
    # 存储节点 mTLS 三项与静态 token（D283）：文件路径缺省空串，三项同配或
    # 全空；token 非空时每个存储 gRPC 调用附 authorization: Bearer <token>。
    storage_tls_ca_file: str = ""
    storage_tls_cert_file: str = ""
    storage_tls_key_file: str = ""
    storage_token: str = ""


# GDS 直连两键的 kv_connector_extra_config 解析表（D244、D245）：键名与
# TransferConfig 字段一一对应，非法值装配期抛 ConfigError，与回路口径七键
# 同一早失败口径。
DIRECT_CFG_KEYS: dict[str, type] = {
    "direct_read_enabled": bool,
    "direct_hbm_pool_mib": int,
}


def direct_config_from_extra(extra: Mapping[str, Any]) -> dict[str, Any]:
    """从 kv_connector_extra_config 解析 GDS 直连两键（D244、D245）。

    只返回已设置的键；direct_read_enabled 非布尔、direct_hbm_pool_mib 非整数
    在解析期抛 ConfigError，取值域校验（正整数或未设置）由 validate_config
    在装配期统一执行。
    """
    values: dict[str, Any] = {}
    for key, convert in DIRECT_CFG_KEYS.items():
        if key not in extra:
            continue
        raw = extra[key]
        if convert is bool:
            if not isinstance(raw, bool):
                raise ConfigError(f"{key} must be a bool, got {raw!r}")
            values[key] = raw
        else:
            try:
                values[key] = int(raw)
            except (TypeError, ValueError):
                raise ConfigError(f"{key} must be an integer, got {raw!r}") from None
    return values


NON_CONTIGUOUS_HIT_ENV = "KVFERRY_NON_CONTIGUOUS_HIT_ENABLED"

# 决策 RPC token 配置键与环境变量（D315）：env 优先于 extra_config，token
# 非空时决策查询、完成上报、档位与探针上报都附 authorization: Bearer。
DECISION_TOKEN_KEY = "decision_token"
DECISION_TOKEN_ENV = "KVFERRY_DECISION_TOKEN"

# 存储 token 环境变量（D316）：与 extra_config 的 storage_token 同义，env
# 优先；该 token 同时用于存储 gRPC 调用与数据通道鉴权首帧。
STORAGE_TOKEN_ENV = "KVFERRY_STORAGE_TOKEN"

# 存储节点安全四键（D283）：transfer_path 之外的独立配置，不参与运输引擎
# 装配；键值从 kv_connector_extra_config 读取，token 可经环境变量注入
# （D316），缺省空串。
STORAGE_SECURITY_CFG_KEYS: tuple[str, ...] = (
    "storage_tls_ca_file",
    "storage_tls_cert_file",
    "storage_tls_key_file",
    "storage_token",
)

# 存储 gRPC 单条消息上限（D144）：64 MiB 是发送端约定值。存储服务端接收上限
# 由其 rpc_max_message_mb 推导（缺省 10，加 1 MiB 余量），两侧口径不联动，
# 块字节超过服务端接收上限时调大存储侧该键。
STORAGE_MAX_MESSAGE_BYTES = 64 * 1024 * 1024


def storage_security_from_extra(
    extra: Mapping[str, Any], environ: Mapping[str, str] | None = None
) -> dict[str, Any]:
    """从 kv_connector_extra_config 解析存储安全四键（D283、D316）。

    只返回已设置的键；取值必须是字符串，非字符串抛 ConfigError。环境变量
    KVFERRY_STORAGE_TOKEN 非空时覆盖 storage_token 原值。文件路径同配校验在
    validate_config 统一执行。
    """
    values: dict[str, Any] = {}
    for key in STORAGE_SECURITY_CFG_KEYS:
        if key not in extra:
            continue
        raw = extra[key]
        if not isinstance(raw, str):
            raise ConfigError(f"{key} must be a string, got {raw!r}")
        values[key] = raw
    env = os.environ if environ is None else environ
    token = env.get(STORAGE_TOKEN_ENV)
    if token is not None and token != "":
        values["storage_token"] = token
    return values


def decision_token_from_extra(
    extra: Mapping[str, Any], environ: Mapping[str, str] | None = None
) -> str:
    """解析决策 RPC token（D315）：env 优先于 extra_config，缺省空串。"""
    env = os.environ if environ is None else environ
    token = env.get(DECISION_TOKEN_ENV)
    if token is not None and token != "":
        return token
    raw = extra.get(DECISION_TOKEN_KEY, "")
    if not isinstance(raw, str):
        raise ConfigError(f"{DECISION_TOKEN_KEY} must be a string, got {raw!r}")
    return raw


def storage_security_config_from_extra(
    extra: Mapping[str, Any], environ: Mapping[str, str] | None = None
) -> TransferConfig:
    """构造只带存储安全四键的 TransferConfig，供各存储通道装配复用（D283、D316）。"""
    cfg = TransferConfig(**storage_security_from_extra(extra, environ))
    validate_config(cfg)
    return cfg


def _storage_attr(cfg: TransferConfig | Mapping[str, Any] | None, key: str) -> str:
    if cfg is None:
        return ""
    if isinstance(cfg, Mapping):
        value = cfg.get(key, "")
    else:
        value = getattr(cfg, key, "")
    return str(value or "")


def storage_metadata(
    cfg: TransferConfig | Mapping[str, Any] | None,
) -> Sequence[tuple[str, str]]:
    """返回存储调用的 gRPC metadata（D283）：token 非空时附 Bearer 头。"""
    token = _storage_attr(cfg, "storage_token")
    if not token:
        return ()
    return (("authorization", f"Bearer {token}"),)


def build_storage_channel(
    address: str, cfg: TransferConfig | Mapping[str, Any] | None
) -> grpc.Channel:
    """按存储安全配置建立通道（D283）：三项全空走明文，否则用 CA 与客户端
    证书做 mTLS。
    """
    options = [
        ("grpc.max_send_message_length", STORAGE_MAX_MESSAGE_BYTES),
        ("grpc.max_receive_message_length", STORAGE_MAX_MESSAGE_BYTES),
    ]
    ca_file = _storage_attr(cfg, "storage_tls_ca_file")
    cert_file = _storage_attr(cfg, "storage_tls_cert_file")
    key_file = _storage_attr(cfg, "storage_tls_key_file")
    if not (ca_file or cert_file or key_file):
        return grpc.insecure_channel(address, options=options)
    with open(ca_file, "rb") as fh:
        root_certificates = fh.read()
    with open(cert_file, "rb") as fh:
        certificate_chain = fh.read()
    with open(key_file, "rb") as fh:
        private_key = fh.read()
    credentials = grpc.ssl_channel_credentials(
        root_certificates=root_certificates,
        private_key=private_key,
        certificate_chain=certificate_chain,
    )
    return grpc.secure_channel(address, credentials, options=options)


def non_contiguous_hit_from_extra(
    extra: Mapping[str, Any], environ: Mapping[str, str] | None = None
) -> bool:
    """解析非连续命中开关（D268）：env 优先，缺省 true，非布尔拒绝启动。

    env 只接受 true/false（大小写不敏感）；extra_config 值必须是布尔。
    非法取值抛 ConfigError，与既有配置早失败口径一致。
    """
    env = os.environ if environ is None else environ
    raw = env.get(NON_CONTIGUOUS_HIT_ENV)
    if raw is not None and raw != "":
        text = raw.strip().lower()
        if text not in ("true", "false"):
            raise ConfigError(
                f"{NON_CONTIGUOUS_HIT_ENV} must be true or false, got {raw!r}"
            )
        return text == "true"
    value = extra.get("non_contiguous_hit_enabled", True)
    if not isinstance(value, bool):
        raise ConfigError(
            f"non_contiguous_hit_enabled must be a bool, got {value!r}"
        )
    return value


@dataclass(frozen=True)
class NonContiguousHitConfig:
    """非连续命中开关（D268）。"""

    enabled: bool = True

    @classmethod
    def from_extra(
        cls, extra: Mapping[str, Any], environ: Mapping[str, str] | None = None
    ) -> "NonContiguousHitConfig":
        return cls(enabled=non_contiguous_hit_from_extra(extra, environ))


def validate_config(cfg: TransferConfig) -> None:
    """校验配置取值，非法时抛 ConfigError；合法时返回 None。"""
    if cfg.transfer_path not in VALID_PATHS:
        raise ConfigError(
            f"transfer_path must be one of {VALID_PATHS}, got {cfg.transfer_path!r}"
        )
    if cfg.model_identity is not None and not isinstance(
        cfg.model_identity, ModelIdentity
    ):
        raise ConfigError(
            "model_identity must be a ModelIdentity or None, "
            f"got {cfg.model_identity!r}"
        )
    if cfg.inflight_blocks_cap is not None and cfg.inflight_blocks_cap <= 0:
        raise ConfigError(
            f"inflight_blocks_cap must be positive or None, got {cfg.inflight_blocks_cap}"
        )
    if cfg.rate_limit_mbps < 0:
        raise ConfigError(
            f"rate_limit_mbps must be non-negative, got {cfg.rate_limit_mbps}"
        )
    if cfg.lookup_timeout_ms <= 0:
        raise ConfigError(
            f"lookup_timeout_ms must be positive, got {cfg.lookup_timeout_ms}"
        )
    if cfg.recv_buffer_mib <= 0:
        raise ConfigError(
            f"recv_buffer_mib must be positive, got {cfg.recv_buffer_mib}"
        )
    if not isinstance(cfg.pinned_fallback, bool):
        raise ConfigError(
            f"pinned_fallback must be a bool, got {cfg.pinned_fallback!r}"
        )
    if not isinstance(cfg.layered_prefill_enabled, bool):
        raise ConfigError(
            f"layered_prefill_enabled must be a bool, "
            f"got {cfg.layered_prefill_enabled!r}"
        )  # 七键校验（D97）：阈值与窗口数为正，步进与最低档比例落在 (0, 1] 且
    # 最低档不超过步进，否则降到最低档的单步调整会超步进。
    if cfg.decode_gate_pct <= 0:
        raise ConfigError(
            f"decode_gate_pct must be positive, got {cfg.decode_gate_pct}"
        )
    if cfg.decode_recover_pct <= 0:
        raise ConfigError(
            f"decode_recover_pct must be positive, got {cfg.decode_recover_pct}"
        )
    if cfg.control_window_steps <= 0:
        raise ConfigError(
            f"control_window_steps must be positive, got {cfg.control_window_steps}"
        )
    if cfg.control_debounce_windows <= 0:
        raise ConfigError(
            f"control_debounce_windows must be positive, "
            f"got {cfg.control_debounce_windows}"
        )
    if not (0 < cfg.concurrency_min_frac <= cfg.concurrency_step_frac <= 1.0):
        raise ConfigError(
            "concurrency_step_frac and concurrency_min_frac must satisfy "
            "0 < min_frac <= step_frac <= 1.0, got "
            f"step_frac={cfg.concurrency_step_frac} min_frac={cfg.concurrency_min_frac}"
        )
    if cfg.gear_report_heartbeat_ms <= 0:
        raise ConfigError(
            f"gear_report_heartbeat_ms must be positive, "
            f"got {cfg.gear_report_heartbeat_ms}"
        )
    if cfg.rate_window_ms is not None and cfg.rate_window_ms <= 0:
        raise ConfigError(
            f"rate_window_ms must be positive or None, got {cfg.rate_window_ms}"
        )
    # RDMA 五键校验（D60）：未标定键取 None 或正整数，阈值允许 0 表示全部条带化。
    if cfg.rdma_qp_count is not None and cfg.rdma_qp_count <= 0:
        raise ConfigError(
            f"rdma_qp_count must be positive or None, got {cfg.rdma_qp_count}"
        )
    if cfg.rdma_stripe_threshold_mib < 0:
        raise ConfigError(
            f"rdma_stripe_threshold_mib must be non-negative, "
            f"got {cfg.rdma_stripe_threshold_mib}"
        )
    if cfg.rdma_cq_poll_batch <= 0:
        raise ConfigError(
            f"rdma_cq_poll_batch must be positive, got {cfg.rdma_cq_poll_batch}"
        )
    if cfg.rdma_hbm_pool_mib is not None and cfg.rdma_hbm_pool_mib <= 0:
        raise ConfigError(
            f"rdma_hbm_pool_mib must be positive or None, got {cfg.rdma_hbm_pool_mib}"
        )
    if cfg.rdma_ack_timeout_ms is not None and cfg.rdma_ack_timeout_ms <= 0:
        raise ConfigError(
            f"rdma_ack_timeout_ms must be positive or None, got {cfg.rdma_ack_timeout_ms}"
        )
    # RDMA 设备与交换五键校验（D184、D185）：设备名与交换地址取字符串；端口号
    # 为正整数；gid_index 取非负整数，0 表示自动；mtu_bytes 取正整数或未设置。
    if not isinstance(cfg.rdma_device, str):
        raise ConfigError(f"rdma_device must be a string, got {cfg.rdma_device!r}")
    if not isinstance(cfg.rdma_exchange_addr, str):
        raise ConfigError(
            f"rdma_exchange_addr must be a string, got {cfg.rdma_exchange_addr!r}"
        )
    if not 1 <= cfg.rdma_port_num <= 255:
        raise ConfigError(
            f"rdma_port_num must be in [1, 255], got {cfg.rdma_port_num}"
        )
    if cfg.rdma_gid_index < 0:
        raise ConfigError(
            "rdma_gid_index must be non-negative (0 selects automatically), "
            f"got {cfg.rdma_gid_index}"
        )
    if cfg.rdma_mtu_bytes is not None and cfg.rdma_mtu_bytes <= 0:
        raise ConfigError(
            f"rdma_mtu_bytes must be positive or None, got {cfg.rdma_mtu_bytes}"
        )
    # GDS 直连两键校验（D244、D245）：开关非布尔拒绝，池容量取零或负拒绝、
    # 未设置走 KV 池容量推导。
    if not isinstance(cfg.direct_read_enabled, bool):
        raise ConfigError(
            f"direct_read_enabled must be a bool, got {cfg.direct_read_enabled!r}"
        )
    if cfg.direct_hbm_pool_mib is not None and cfg.direct_hbm_pool_mib <= 0:
        raise ConfigError(
            f"direct_hbm_pool_mib must be positive or None, got {cfg.direct_hbm_pool_mib}"
        )
    # 存储安全三项校验（D283）：CA、证书、私钥同配或全空，部分配置拒绝启动。
    storage_tls_files = (
        cfg.storage_tls_ca_file,
        cfg.storage_tls_cert_file,
        cfg.storage_tls_key_file,
    )
    configured = [bool(path) for path in storage_tls_files]
    if any(configured) and not all(configured):
        raise ConfigError(
            "storage_tls_ca_file, storage_tls_cert_file and "
            "storage_tls_key_file must be configured together"
        )
