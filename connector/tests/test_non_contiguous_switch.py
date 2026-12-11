"""非连续命中开关（D268、R152、R154）。

覆盖缺省 true、extra_config false、env 覆盖、非布尔拒绝，以及开关关闭
时位图截到连续前缀的行为。
"""

from __future__ import annotations

import threading
from types import SimpleNamespace

import pytest

from kvferry_connector.config import (
    ConfigError,
    NonContiguousHitConfig,
    TransferConfig,
    non_contiguous_hit_from_extra,
    validate_config,
)
from kvferry_connector.hit_bitmap import (
    contiguous_prefix_bitmap,
    resident_block_numbers,
    scan_hit_bitmap,
)
from kvferry_connector.upstream import KVFerryConnector


def _scan(found: list[bool]):
    results = [SimpleNamespace(found=item) for item in found]
    return scan_hit_bitmap(results, 0, 3)


def test_default_is_true():
    assert non_contiguous_hit_from_extra({}, environ={}) is True
    assert NonContiguousHitConfig.from_extra({}, environ={}).enabled is True
    assert TransferConfig().non_contiguous_hit_enabled is True
    validate_config(TransferConfig())


def test_extra_false_disables():
    assert (
        non_contiguous_hit_from_extra(
            {"non_contiguous_hit_enabled": False}, environ={}
        )
        is False
    )


def test_env_overrides_extra():
    assert (
        non_contiguous_hit_from_extra(
            {"non_contiguous_hit_enabled": False},
            environ={"KVFERRY_NON_CONTIGUOUS_HIT_ENABLED": "true"},
        )
        is True
    )
    assert (
        non_contiguous_hit_from_extra(
            {"non_contiguous_hit_enabled": True},
            environ={"KVFERRY_NON_CONTIGUOUS_HIT_ENABLED": "false"},
        )
        is False
    )


@pytest.mark.parametrize("raw", ["1", "yes", "on", "maybe", ""])
def test_env_rejects_non_boolean(raw):
    if raw == "":
        # 空串按未设置处理，回落 extra / 缺省。
        assert (
            non_contiguous_hit_from_extra(
                {}, environ={"KVFERRY_NON_CONTIGUOUS_HIT_ENABLED": raw}
            )
            is True
        )
        return
    with pytest.raises(ConfigError):
        non_contiguous_hit_from_extra(
            {}, environ={"KVFERRY_NON_CONTIGUOUS_HIT_ENABLED": raw}
        )


def test_extra_rejects_non_boolean():
    with pytest.raises(ConfigError):
        non_contiguous_hit_from_extra(
            {"non_contiguous_hit_enabled": "false"}, environ={}
        )


def test_switch_off_truncates_to_contiguous_prefix():
    # 块 0、2、3 驻留，块 1 缺失。
    bitmap = _scan([True, False, True, True])
    assert resident_block_numbers(bitmap) == (0, 2, 3)
    truncated = contiguous_prefix_bitmap(bitmap, 0)
    assert resident_block_numbers(truncated) == (0,)
    assert truncated.n_blocks == bitmap.n_blocks
    assert truncated.version == bitmap.version


def test_switch_off_keeps_local_prefix_start():
    # 从块 1 起扫描：块 1 驻留、块 2 缺失。
    bitmap = _scan([False, True, False, True])
    truncated = contiguous_prefix_bitmap(bitmap, 1)
    assert resident_block_numbers(truncated) == (1,)


def test_connector_returns_none_when_disabled():
    connector = object.__new__(KVFerryConnector)
    connector._non_contiguous_hit_enabled = False
    connector._bindings = {}
    connector._bindings_lock = threading.Lock()
    assert connector.get_non_contiguous_hit("req") is None
