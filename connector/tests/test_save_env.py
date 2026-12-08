"""写块通路七键的环境变量注入与合并（D143、D221）。"""

import pytest

from kvferry_connector.config import (
    SAVE_ENV_KEYS,
    SAVE_ENV_TYPES,
    ConfigError,
    merge_save_env,
    save_config_from_env,
)

SAVE_KEYS = {
    "put_kv_enabled",
    "kv_spec_block_bytes",
    "kv_spec_precision",
    "kv_spec_bytes_per_token",
    "kv_spec_alignment_pad",
    "put_kv_concurrency",
    "put_kv_timeout_ms",
}


def test_env_key_table_covers_d143_seven_keys():
    assert set(SAVE_ENV_KEYS.values()) == SAVE_KEYS
    assert set(SAVE_ENV_TYPES) == SAVE_KEYS
    assert len(SAVE_ENV_KEYS) == 7


def test_save_config_from_env_empty_returns_empty():
    assert save_config_from_env({}) == {}
    assert save_config_from_env({"KVFERRY_PUT_KV_ENABLED": ""}) == {}


def test_save_config_from_env_parses_types():
    parsed = save_config_from_env(
        {
            "KVFERRY_PUT_KV_ENABLED": "false",
            "KVFERRY_KV_SPEC_BLOCK_BYTES": "1835008",
            "KVFERRY_KV_SPEC_PRECISION": "fp16",
            "KVFERRY_KV_SPEC_ALIGNMENT_PAD": "0",
            "KVFERRY_PUT_KV_CONCURRENCY": "4",
            "KVFERRY_PUT_KV_TIMEOUT_MS": "9000",
        }
    )
    assert parsed["put_kv_enabled"] is False
    assert parsed["kv_spec_block_bytes"] == 1835008
    assert parsed["kv_spec_precision"] == "fp16"
    assert parsed["kv_spec_alignment_pad"] == 0
    assert parsed["put_kv_concurrency"] == 4
    assert parsed["put_kv_timeout_ms"] == 9000


@pytest.mark.parametrize("raw", ["1", "true", "yes", "on"])
def test_save_config_from_env_bool_true_words(raw):
    assert save_config_from_env({"KVFERRY_PUT_KV_ENABLED": raw}) == {
        "put_kv_enabled": True
    }


@pytest.mark.parametrize("raw", ["0", "false", "no", "off"])
def test_save_config_from_env_bool_false_words(raw):
    assert save_config_from_env({"KVFERRY_PUT_KV_ENABLED": raw}) == {
        "put_kv_enabled": False
    }


def test_save_config_from_env_invalid_bool_raises():
    with pytest.raises(ConfigError):
        save_config_from_env({"KVFERRY_PUT_KV_ENABLED": "maybe"})


def test_save_config_from_env_invalid_int_raises():
    with pytest.raises(ConfigError):
        save_config_from_env({"KVFERRY_KV_SPEC_BLOCK_BYTES": "1.5"})


def test_merge_save_env_overrides_same_key_from_extra():
    extra = {"put_kv_enabled": True, "kv_spec_block_bytes": 1048576}
    merged = merge_save_env(
        extra,
        {
            "KVFERRY_PUT_KV_ENABLED": "0",
            "KVFERRY_KV_SPEC_BLOCK_BYTES": "1835008",
        },
    )
    assert merged["put_kv_enabled"] is False
    assert merged["kv_spec_block_bytes"] == 1835008


def test_merge_save_env_keeps_extra_when_env_unset():
    extra = {"put_kv_enabled": True, "storage_addr": "10.0.0.11:9100"}
    merged = merge_save_env(extra, {})
    assert merged == extra
    assert merged is not extra


def test_merge_save_env_keeps_non_save_keys():
    merged = merge_save_env(
        {"decision_addr": "kvferry-decision:9200", "put_kv_enabled": True},
        {"KVFERRY_PUT_KV_CONCURRENCY": "8"},
    )
    assert merged["decision_addr"] == "kvferry-decision:9200"
    assert merged["put_kv_enabled"] is True
    assert merged["put_kv_concurrency"] == 8
