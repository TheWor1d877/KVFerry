"""传输引擎配置键与默认值（D60）。"""

from __future__ import annotations

from dataclasses import dataclass

# transfer_path 的合法取值；rdma 在第一版是空实现。
VALID_PATHS = ("tcp", "rdma")


class ConfigError(ValueError):
    """配置取值非法。"""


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


def validate_config(cfg: TransferConfig) -> None:
    """校验配置取值，非法时抛 ConfigError；合法时返回 None。"""
    if cfg.transfer_path not in VALID_PATHS:
        raise ConfigError(
            f"transfer_path must be one of {VALID_PATHS}, got {cfg.transfer_path!r}"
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
        raise ConfigError(f"recv_buffer_mib must be positive, got {cfg.recv_buffer_mib}")
    if not isinstance(cfg.pinned_fallback, bool):
        raise ConfigError(
            f"pinned_fallback must be a bool, got {cfg.pinned_fallback!r}"
        )
    if not isinstance(cfg.layered_prefill_enabled, bool):
        raise ConfigError(
            f"layered_prefill_enabled must be a bool, "
            f"got {cfg.layered_prefill_enabled!r}"
        )    # 七键校验（D97）：阈值与窗口数为正，步进与最低档比例落在 (0, 1] 且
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
