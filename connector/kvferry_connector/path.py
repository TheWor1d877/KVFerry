"""数据通道路径选择（D60）。

tcp 复用既有连接与帧实现；rdma 走 verbs 的 RDMA READ，装配期按注入的探测
判定放行：系统探测失败按装配失败拒绝，不静默退化成 TCP
（D121）。切换开关不改变指令与完成事件的字段（D56），TCP 行为也不受影响。
"""

from __future__ import annotations

import logging
from collections.abc import Callable

from .config import TransferConfig, validate_config

logger = logging.getLogger(__name__)


class RdmaUnavailable(RuntimeError):
    """RDMA 通道装配失败：verbs 不可用。切到 rdma 的装配按此错误拒绝，
    不静默退化成 TCP（D121）。"""


def _system_verbs_available() -> bool:
    """探测系统 verbs 运行时：无 pyverbs 或枚举不到 IB 设备返回 False（D185）。"""
    try:
        from pyverbs import device as _pd
    except ImportError:
        return False
    try:
        return bool(_pd.device_list())
    except Exception:
        return False


class RdmaTransport:
    """RDMA 数据通道运行期防线；send 与 recv 一律抛 RdmaUnavailable。

    RDMA 数据面的真实实现在 rdma 模块（D185）；本类防绕过装配直接使用
    TCP 收发口拿 rdma 当 TCP 用。
    """

    def __init__(self, cfg: TransferConfig) -> None:
        self._cfg = cfg

    def path(self) -> str:
        """返回 rdma，供装配方记录 path 字段。"""
        return "rdma"

    def send(self, *_args: object, **_kwargs: object) -> None:
        """运行期防线：固定抛 RdmaUnavailable，阻止把 rdma 当 TCP 收发口用。"""
        raise RdmaUnavailable("rdma transport not implemented: send")

    def recv(self, *_args: object, **_kwargs: object) -> None:
        """运行期防线：固定抛 RdmaUnavailable，阻止把 rdma 当 TCP 收发口用。"""
        raise RdmaUnavailable("rdma transport not implemented: recv")


def select_path(
    cfg: TransferConfig,
    *,
    verbs_available: Callable[[], bool] | None = None,
) -> str:
    """校验配置并返回数据通道路径；非法值抛 ConfigError。

    rdma 路径装配期按探测判定放行（D185）：注入探测优先于系统探测，系统
    探测失败抛 RdmaUnavailable（尽早失败），不静默退化成 TCP，避免配置与
    实际路径不一致（D60、D121）。
    """
    # 复用 config 模块的唯一校验入口，避免两处对合法取值各写一份判据（D60）。
    validate_config(cfg)
    if cfg.transfer_path == "rdma":
        probe = (
            verbs_available if verbs_available is not None else _system_verbs_available
        )
        if not probe():
            logger.warning(
                "transfer path unavailable: path=rdma result=rdma_unavailable"
            )
            raise RdmaUnavailable(
                "transfer_path=rdma: verbs channel unavailable, refusing assembly"
            )
    logger.info("transfer path selected: path=%s", cfg.transfer_path)
    return cfg.transfer_path
