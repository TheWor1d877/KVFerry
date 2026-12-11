"""KVFerry non-contiguous hit extension for vLLM."""

from __future__ import annotations

import importlib
import importlib.util
import logging
import os
import time
from typing import Final

LOGGER = logging.getLogger("kvferry_vllm_ext")

ENV_SWITCH: Final = "KVFERRY_NON_CONTIGUOUS_HIT_ENABLED"
EXT_VERSION: Final = "0.1.0"

_REGISTERED = False


class VersionMismatchError(RuntimeError):
    """Raised when no target-state implementation exists for the running vLLM."""


def _attach_log_handlers(logger: logging.Logger) -> None:
    """把扩展日志接到 vLLM 已配置的 handler；vLLM 未配置时回落 root。"""
    if logger.handlers:
        return
    handlers = list(logging.getLogger("vllm").handlers)
    if handlers:
        for handler in handlers:
            logger.addHandler(handler)
        logger.propagate = False
        logger.setLevel(logging.INFO)
    else:
        logging.basicConfig(level=logging.INFO)


def _read_enabled() -> bool:
    raw = os.environ.get(ENV_SWITCH)
    if raw is None:
        return True
    value = raw.strip().lower()
    if value == "true":
        return True
    if value == "false":
        return False
    raise ValueError(f"{ENV_SWITCH} must be 'true' or 'false', got {raw!r}")


def _version_dir(vllm_version: str) -> str:
    parts = vllm_version.split(".")
    if len(parts) < 2 or not parts[0].isdigit() or not parts[1].isdigit():
        raise VersionMismatchError(f"unsupported vLLM version: {vllm_version!r}")
    return f"vllm_{parts[0]}_{parts[1]}"


def _log_startup(
    enabled: bool, vllm_version: str, result: str, reason: str = ""
) -> None:
    """启动事件（D272）：request_id 空串，块字段为 0。"""
    LOGGER.info(
        "event=non_contiguous_startup t_ms=%d request_id= reason=%s "
        "bitmap_version=0 start_block=0 block_count=0 action= "
        "vllm_version=%s ext_version=%s enabled=%s result=%s",
        int(time.monotonic() * 1000),
        reason,
        vllm_version,
        EXT_VERSION,
        "true" if enabled else "false",
        result,
    )


def register() -> None:
    """Load the target-state implementation for the running vLLM version."""
    global _REGISTERED
    if _REGISTERED:
        return

    _attach_log_handlers(LOGGER)
    enabled = _read_enabled()
    if not enabled:
        _log_startup(False, "", "ok")
        _REGISTERED = True
        return

    import vllm

    vllm_version = getattr(vllm, "__version__", "")
    module_name = f"{__name__}.{_version_dir(vllm_version)}"
    if importlib.util.find_spec(module_name) is None:
        _log_startup(True, vllm_version, "startup_failed", "version_mismatch")
        raise VersionMismatchError(
            f"kvferry_vllm_ext {EXT_VERSION} does not support vLLM {vllm_version}; "
            f"expected a directory named {_version_dir(vllm_version)}"
        )

    LOGGER.info(
        "kvferry_vllm_ext enabled=%s vllm_version=%s ext_version=%s",
        enabled,
        vllm_version,
        EXT_VERSION,
    )
    importlib.import_module(module_name).install()
    _REGISTERED = True
    _log_startup(True, vllm_version, "ok")
