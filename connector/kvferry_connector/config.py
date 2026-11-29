"""传输引擎配置键与默认值（D60）。"""

from __future__ import annotations

from dataclasses import dataclass

# transfer_path 的合法取值；rdma 在第一版是空实现。
VALID_PATHS = ("tcp", "rdma")


class ConfigError(ValueError):
    """配置取值非法。"""


@dataclass(frozen=True)
class TransferConfig:
    """六个配置键，缺省值按 D60。

    inflight_blocks_cap 为 None 表示尚未标定，装配时读取标定产出的并发上限；
    取整数时表示显式指定在飞块数上限。pinned_fallback 为 True 时，中转区
    pinned 分配失败退 pageable 内存继续取回（R52）。
    """

    transfer_path: str = "tcp"
    inflight_blocks_cap: int | None = None
    rate_limit_mbps: int = 0
    lookup_timeout_ms: int = 500
    recv_buffer_mib: int = 64
    pinned_fallback: bool = True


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