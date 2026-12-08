"""connector 日志接入：把 kvferry_connector 的 logger 挂进 vLLM 日志体系。

vLLM 的日志由 vllm.logger 经 dictConfig 配置：名为 "vllm" 的顶层 logger
持有 StreamHandler 与 vLLM formatter，propagate=False。connector 在
EngineCore 子进程与主进程都会被加载，此前各子模块 logger 未经配置，记录
传到 root 后无 handler，Python lastResort 只输出 WARNING 级以上，构造期
关键 info 日志（upstream init、transfer engine assembled、decision query、
lookup 结果）全部丢失，取回链路在决策查询之前的终止位置不可观测。

接入方式：包 __init__ 时调用 setup_logging()，复用 "vllm" 顶层 logger
已配置的 handler（连同 formatter），propagate 关闭防重复输出；vLLM 尚未
配置（单测、独立脚本）时回落 logging.basicConfig(INFO)，经 root handler
输出。只查 logging 层级表，不 import vllm，不改变 vLLM 自身日志配置。
"""

from __future__ import annotations

import logging

_PACKAGE_LOGGER_NAME = "kvferry_connector"

# 幂等标志：setup_logging 只在首次调用时生效，重复调用不重复挂 handler。
_configured = False


def _vllm_handlers() -> list[logging.Handler]:
    """返回 vllm 顶层 logger 已配置的 handler；未配置时返回空表。"""
    return list(logging.getLogger("vllm").handlers)


def setup_logging() -> None:
    """接入 vLLM 日志体系；幂等，重复调用无副作用。

    vLLM 已配置时复用其 handler 与 formatter（propagate 关闭防重复）；
    未配置时回落 logging.basicConfig(INFO) 经 root 输出。级别 INFO 起步，
    DEBUG 不开。宿主已给包顶层 logger 挂 handler 时不再接管。
    """
    global _configured
    if _configured:
        return
    logger = logging.getLogger(_PACKAGE_LOGGER_NAME)
    if logger.handlers:
        _configured = True
        return
    handlers = _vllm_handlers()
    if handlers:
        for handler in handlers:
            logger.addHandler(handler)
        logger.propagate = False
    else:
        logging.basicConfig(level=logging.INFO)
    logger.setLevel(logging.INFO)
    _configured = True


def reset_for_tests() -> None:
    """恢复未配置状态并摘除 setup_logging 挂的 handler，仅供测试使用。"""
    global _configured
    _configured = False
    logger = logging.getLogger(_PACKAGE_LOGGER_NAME)
    logger.handlers.clear()
    logger.setLevel(logging.NOTSET)
    logger.propagate = True
