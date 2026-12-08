"""connector 日志接入测试：vLLM handler 复用、fallback 与幂等。"""

import io
import logging

import pytest

from kvferry_connector import logging_setup


@pytest.fixture()
def clean_logging():
    """保存并恢复 vllm 与 kvferry_connector logger 的日志状态，防跨用例污染。"""
    vllm_logger = logging.getLogger("vllm")
    pkg_logger = logging.getLogger("kvferry_connector")
    saved = (
        list(vllm_logger.handlers),
        vllm_logger.propagate,
        vllm_logger.level,
        list(pkg_logger.handlers),
        pkg_logger.propagate,
        pkg_logger.level,
    )
    vllm_logger.handlers.clear()
    pkg_logger.handlers.clear()
    pkg_logger.propagate = True
    pkg_logger.setLevel(logging.NOTSET)
    logging_setup.reset_for_tests()
    yield
    (
        vllm_handlers,
        vllm_propagate,
        vllm_level,
        pkg_handlers,
        pkg_propagate,
        pkg_level,
    ) = saved
    vllm_logger.handlers[:] = vllm_handlers
    vllm_logger.propagate = vllm_propagate
    vllm_logger.level = vllm_level
    pkg_logger.handlers[:] = pkg_handlers
    pkg_logger.propagate = pkg_propagate
    pkg_logger.level = pkg_level
    logging_setup.reset_for_tests()


def test_reuses_vllm_handlers(clean_logging):
    """vLLM 已配置时复用其 handler，propagate 关闭防重复输出。"""
    handler = logging.Handler()
    logging.getLogger("vllm").addHandler(handler)
    logging_setup.setup_logging()
    pkg_logger = logging.getLogger("kvferry_connector")
    assert handler in pkg_logger.handlers
    assert pkg_logger.propagate is False
    assert pkg_logger.level == logging.INFO


def test_setup_logging_is_idempotent(clean_logging):
    """重复调用不重复挂 handler。"""
    handler = logging.Handler()
    logging.getLogger("vllm").addHandler(handler)
    logging_setup.setup_logging()
    logging_setup.setup_logging()
    logging_setup.setup_logging()
    pkg_logger = logging.getLogger("kvferry_connector")
    assert len(pkg_logger.handlers) == 1


def test_falls_back_when_vllm_unconfigured(clean_logging):
    """vLLM 未配置时回落：propagate 保持 True，经 root 输出，级别 INFO。"""
    pkg_logger = logging.getLogger("kvferry_connector")
    logging_setup.setup_logging()
    assert pkg_logger.handlers == []
    assert pkg_logger.propagate is True
    assert pkg_logger.level == logging.INFO


def test_skips_when_host_already_configured(clean_logging):
    """宿主已给包顶层 logger 挂 handler 时不再接管。"""
    pkg_logger = logging.getLogger("kvferry_connector")
    existing = logging.Handler()
    pkg_logger.addHandler(existing)
    logging_setup.setup_logging()
    assert pkg_logger.handlers == [existing]
    assert pkg_logger.propagate is True


def test_records_flow_through_reused_handler(clean_logging):
    """子模块 logger 经层级冒泡到包顶层复用的 handler 输出一次。"""
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(logging.Formatter("%(name)s %(message)s"))
    logging.getLogger("vllm").addHandler(handler)
    logging_setup.setup_logging()
    logging.getLogger("kvferry_connector.upstream").info("flow check")
    assert "kvferry_connector.upstream flow check" in stream.getvalue()
