"""数据通道路径选择（D60）。

M9 只落路径开关：tcp 复用既有连接与帧实现，rdma 先给空实现，真实通道留待后续
章节。切换开关不改变指令与完成事件的字段（D56），TCP 行为也不受影响。
"""

from __future__ import annotations

import logging

from .config import TransferConfig, validate_config

logger = logging.getLogger(__name__)


class RdmaUnavailable(RuntimeError):
    """RDMA 通道尚未实现。切到 rdma 的调用按此错误上报，不静默退化成 TCP。"""


class RdmaTransport:
    """RDMA 数据通道空实现；send 与 recv 一律抛 RdmaUnavailable。

    装配期由 select_path 拦截 rdma 并抛 RdmaUnavailable，本类保留作运行期
    防线，防止绕过装配直接使用。
    """

    def __init__(self, cfg: TransferConfig) -> None:
        self._cfg = cfg

    def path(self) -> str:
        """返回 rdma，供装配方记录 path 字段。"""
        return "rdma"

    def send(self, *_args: object, **_kwargs: object) -> None:
        """空实现，固定抛 RdmaUnavailable。"""
        raise RdmaUnavailable("rdma transport not implemented: send")

    def recv(self, *_args: object, **_kwargs: object) -> None:
        """空实现，固定抛 RdmaUnavailable。"""
        raise RdmaUnavailable("rdma transport not implemented: recv")


def select_path(cfg: TransferConfig) -> str:
    """校验配置并返回数据通道路径，只返回 tcp；非法值抛 ConfigError。

    rdma 当前是空实现，装配期直接抛 RdmaUnavailable（尽早失败），不静默
    退化成 TCP，避免配置与实际路径不一致（D60）。
    """
    # 复用 config 模块的唯一校验入口，避免两处对合法取值各写一份判据（D60）。
    validate_config(cfg)
    if cfg.transfer_path == "rdma":
        logger.warning("transfer path unavailable: path=rdma result=rdma_unavailable")
        raise RdmaUnavailable(
            "transfer_path=rdma: rdma transport not implemented, refusing assembly"
        )
    logger.info("transfer path selected: path=%s", cfg.transfer_path)
    return cfg.transfer_path
