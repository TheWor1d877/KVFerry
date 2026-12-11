"""Target-state implementation for vLLM 0.34.x."""

from __future__ import annotations

import logging

from kvferry_vllm_ext.vllm_0_34 import target_state

LOGGER = logging.getLogger("kvferry_vllm_ext.vllm_0_34")

TARGET_VERSION = "0.34"

_installed = False


def install() -> None:
    """Load the 0.34 target-state implementation into the running engine."""
    global _installed
    if _installed:
        return
    target_state.install()
    _installed = True
    LOGGER.info("kvferry_vllm_ext target state for vLLM %s loaded", TARGET_VERSION)
