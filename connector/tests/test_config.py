"""传输引擎配置键的默认值与校验（D60）。"""

import pytest

from kvferry_connector import config as config_module
from kvferry_connector.config import (
    MODEL_IDENTITY_KEY,
    ConfigError,
    ModelIdentity,
    TransferConfig,
    build_storage_channel,
    decision_token_from_extra,
    direct_config_from_extra,
    model_identity_from_extra,
    parse_model_identity,
    storage_metadata,
    storage_security_config_from_extra,
    storage_security_from_extra,
    validate_config,
)


def test_defaults_match_d60():
    cfg = TransferConfig()
    assert cfg.transfer_path == "tcp"
    assert cfg.inflight_blocks_cap is None
    assert cfg.rate_limit_mbps == 0
    assert cfg.lookup_timeout_ms == 500
    assert cfg.recv_buffer_mib == 64
    validate_config(cfg)


def test_path_validation():
    validate_config(TransferConfig(transfer_path="rdma"))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(transfer_path="udp"))


def test_numeric_validation():
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(inflight_blocks_cap=0))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(rate_limit_mbps=-1))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(lookup_timeout_ms=0))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(recv_buffer_mib=0))


def test_pinned_fallback_default_true():
    assert TransferConfig().pinned_fallback is True


def test_non_contiguous_hit_default_true():
    assert TransferConfig().non_contiguous_hit_enabled is True
    validate_config(TransferConfig(non_contiguous_hit_enabled=False))


def test_pinned_fallback_must_be_bool():
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(pinned_fallback="yes"))  # type: ignore[arg-type]


def test_rate_window_ms_default_none():
    cfg = TransferConfig()
    # None 表示标定产出前不设窗口值，生效值回落构造注入（D100 契约键）。
    assert cfg.rate_window_ms is None
    validate_config(cfg)


def test_rate_window_ms_validation():
    validate_config(TransferConfig(rate_window_ms=2000))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(rate_window_ms=0))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(rate_window_ms=-1))


def test_layered_prefill_default_true():
    # D113 层间流水降级开关缺省 true。
    assert TransferConfig().layered_prefill_enabled is True


def test_layered_prefill_must_be_bool():
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(layered_prefill_enabled="on"))  # type: ignore[arg-type]


def test_rdma_keys_defaults():
    """RDMA 五键缺省（D60）：未标定键 None，阈值与轮询批量取缺省值。"""
    cfg = TransferConfig()
    assert cfg.rdma_qp_count is None
    assert cfg.rdma_stripe_threshold_mib == 64
    assert cfg.rdma_cq_poll_batch == 32
    assert cfg.rdma_hbm_pool_mib is None
    assert cfg.rdma_ack_timeout_ms is None
    validate_config(cfg)


def test_rdma_keys_validation():
    validate_config(
        TransferConfig(
            rdma_qp_count=4,
            rdma_stripe_threshold_mib=0,
            rdma_cq_poll_batch=1,
            rdma_hbm_pool_mib=256,
            rdma_ack_timeout_ms=75000,
        )
    )
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(rdma_qp_count=0))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(rdma_stripe_threshold_mib=-1))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(rdma_cq_poll_batch=0))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(rdma_hbm_pool_mib=0))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(rdma_ack_timeout_ms=0))



def test_rdma_exchange_keys_defaults():
    """RDMA 设备与交换五键缺省（D184、D185）：设备名与交换地址空串、端口 1、
    gid_index 0 自动、mtu 未设置取端口 active。"""
    cfg = TransferConfig()
    assert cfg.rdma_device == ""
    assert cfg.rdma_port_num == 1
    assert cfg.rdma_gid_index == 0
    assert cfg.rdma_mtu_bytes is None
    assert cfg.rdma_exchange_addr == ""
    validate_config(cfg)


def test_rdma_exchange_keys_validation():
    """五键取值校验（D184、D185）：端口取 1..255，mtu 取正，gid_index 非负且 0 合法。"""
    validate_config(
        TransferConfig(
            rdma_device="mlx5_0",
            rdma_port_num=2,
            rdma_gid_index=3,
            rdma_mtu_bytes=4096,
            rdma_exchange_addr="10.0.0.2:9101",
        )
    )
    validate_config(
        TransferConfig(
            rdma_device="mlx5_0",
            rdma_port_num=1,
            rdma_gid_index=0,
            rdma_mtu_bytes=None,
            rdma_exchange_addr="",
        )
    )
    validate_config(TransferConfig(rdma_port_num=255))
    with pytest.raises(ConfigError, match="rdma_port_num"):
        validate_config(TransferConfig(rdma_port_num=0))
    with pytest.raises(ConfigError, match="rdma_port_num"):
        validate_config(TransferConfig(rdma_port_num=256))
    with pytest.raises(ConfigError, match="rdma_gid_index"):
        validate_config(TransferConfig(rdma_gid_index=-1))
    with pytest.raises(ConfigError, match="rdma_mtu_bytes"):
        validate_config(TransferConfig(rdma_mtu_bytes=0))
    with pytest.raises(ConfigError, match="rdma_device"):
        validate_config(TransferConfig(rdma_device=1))  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="rdma_exchange_addr"):
        validate_config(TransferConfig(rdma_exchange_addr=1))  # type: ignore[arg-type]

def test_direct_keys_defaults():
    """GDS 直连两键缺省（D244、D245）：开关缺省 true，池容量缺省走推导。"""
    cfg = TransferConfig()
    assert cfg.direct_read_enabled is True
    assert cfg.direct_hbm_pool_mib is None
    validate_config(cfg)


def test_direct_read_enabled_must_be_bool():
    """direct_read_enabled 非布尔拒绝（D244）。"""
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(direct_read_enabled="yes"))  # type: ignore[arg-type]


def test_direct_hbm_pool_mib_validation():
    """direct_hbm_pool_mib 取零或负拒绝，正整数与未设置合法（D245）。"""
    validate_config(TransferConfig(direct_hbm_pool_mib=256))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(direct_hbm_pool_mib=0))
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(direct_hbm_pool_mib=-1))


def test_direct_config_from_extra():
    """两键经 kv_connector_extra_config 注入（D244、D245）：只收已设置键，
    非法值解析期抛 ConfigError。"""
    assert direct_config_from_extra({}) == {}
    assert direct_config_from_extra(
        {"direct_read_enabled": False, "direct_hbm_pool_mib": 128}
    ) == {"direct_read_enabled": False, "direct_hbm_pool_mib": 128}
    with pytest.raises(ConfigError):
        direct_config_from_extra({"direct_read_enabled": "true"})
    with pytest.raises(ConfigError):
        direct_config_from_extra({"direct_hbm_pool_mib": "abc"})


def test_storage_security_defaults():
    """存储安全四键缺省空串（D283）。"""
    cfg = TransferConfig()
    assert cfg.storage_tls_ca_file == ""
    assert cfg.storage_tls_cert_file == ""
    assert cfg.storage_tls_key_file == ""
    assert cfg.storage_token == ""
    validate_config(cfg)


def test_storage_tls_files_must_be_configured_together():
    """存储 TLS 三项同配（D283）：部分配置拒绝，全配通过。"""
    with pytest.raises(ConfigError):
        validate_config(TransferConfig(storage_tls_ca_file="/tmp/ca.crt"))
    with pytest.raises(ConfigError):
        validate_config(
            TransferConfig(
                storage_tls_cert_file="/tmp/client.crt",
                storage_tls_key_file="/tmp/client.key",
            )
        )
    validate_config(
        TransferConfig(
            storage_tls_ca_file="/tmp/ca.crt",
            storage_tls_cert_file="/tmp/client.crt",
            storage_tls_key_file="/tmp/client.key",
        )
    )


def test_storage_security_from_extra():
    """四键从 kv_connector_extra_config 读取（D283）：只收已设置键，非字符串报错。"""
    assert storage_security_from_extra({}) == {}
    assert storage_security_from_extra(
        {"storage_token": "token-a", "storage_tls_ca_file": "/tmp/ca.crt"}
    ) == {"storage_token": "token-a", "storage_tls_ca_file": "/tmp/ca.crt"}
    with pytest.raises(ConfigError):
        storage_security_from_extra({"storage_token": 1})

    cfg = storage_security_config_from_extra(
        {
            "storage_token": "token-a",
            "storage_tls_ca_file": "/tmp/ca.crt",
            "storage_tls_cert_file": "/tmp/client.crt",
            "storage_tls_key_file": "/tmp/client.key",
        }
    )
    assert cfg.storage_token == "token-a"
    assert cfg.storage_tls_ca_file == "/tmp/ca.crt"


def test_decision_token_from_extra(monkeypatch):
    """决策 RPC token（D315）：extra_config 读取，环境变量优先，缺省空串。"""
    assert decision_token_from_extra({}) == ""
    assert decision_token_from_extra({"decision_token": "extra-token"}) == "extra-token"
    with pytest.raises(ConfigError):
        decision_token_from_extra({"decision_token": 1})
    assert (
        decision_token_from_extra(
            {"decision_token": "extra-token"},
            environ={"KVFERRY_DECISION_TOKEN": "env-token"},
        )
        == "env-token"
    )


def test_storage_token_environment_overrides_extra():
    """存储 token 环境变量（D316）：非空时覆盖 extra_config 的 storage_token。"""
    assert storage_security_from_extra(
        {"storage_token": "extra-token"},
        environ={"KVFERRY_STORAGE_TOKEN": "env-token"},
    ) == {"storage_token": "env-token"}
    assert storage_security_from_extra(
        {"storage_token": "extra-token"}, environ={}
    ) == {"storage_token": "extra-token"}


def test_storage_metadata():
    """token 非空时附 authorization Bearer 头（D283）。"""
    assert storage_metadata(None) == ()
    assert storage_metadata(TransferConfig()) == ()
    assert storage_metadata(TransferConfig(storage_token="token-a")) == (
        ("authorization", "Bearer token-a"),
    )


def test_build_storage_channel_dispatch(tmp_path, monkeypatch):
    """四项全空走明文通道，配置 TLS 三项走 secure_channel（D283）。"""
    calls = []

    def fake_insecure(address, options=None):
        calls.append(("insecure", address))
        return object()

    def fake_secure(address, credentials, options=None):
        calls.append(("secure", address))
        return object()

    monkeypatch.setattr(config_module.grpc, "insecure_channel", fake_insecure)
    monkeypatch.setattr(config_module.grpc, "secure_channel", fake_secure)

    build_storage_channel("127.0.0.1:9100", TransferConfig(storage_token="token-a"))
    assert calls[-1] == ("insecure", "127.0.0.1:9100")

    ca = tmp_path / "ca.crt"
    cert = tmp_path / "client.crt"
    key = tmp_path / "client.key"
    for path in (ca, cert, key):
        path.write_bytes(b"dummy")
    cfg = TransferConfig(
        storage_tls_ca_file=str(ca),
        storage_tls_cert_file=str(cert),
        storage_tls_key_file=str(key),
    )
    build_storage_channel("127.0.0.1:9100", cfg)
    assert calls[-1] == ("secure", "127.0.0.1:9100")


def test_parse_model_identity_valid():
    """name@revision 按最后一个 @ 分段（D313）。"""
    identity = parse_model_identity("Qwen/Qwen3-1.7B@r20261213")
    assert identity == ModelIdentity(name="Qwen/Qwen3-1.7B", revision="r20261213")
    assert str(identity) == "Qwen/Qwen3-1.7B@r20261213"
    assert parse_model_identity("org/model@tag@revision") == ModelIdentity(
        name="org/model@tag", revision="revision"
    )


@pytest.mark.parametrize(
    "raw",
    [None, 123, "", "no-at", "@revision", "name@", "na me@revision", "name@rev ision"],
)
def test_parse_model_identity_invalid(raw):
    """缺失分段、非字符串或含空白时拒绝（D313），错误信息带配置键名。"""
    with pytest.raises(ConfigError, match=MODEL_IDENTITY_KEY):
        parse_model_identity(raw)


def test_model_identity_from_extra_required():
    """extra_config 缺 model_identity 时拒绝（D313），不给默认值。"""
    with pytest.raises(ConfigError, match="model_identity is required"):
        model_identity_from_extra({})
    identity = model_identity_from_extra({"model_identity": "Qwen/Qwen3-1.7B@r1"})
    assert identity.revision == "r1"


def test_transfer_config_model_identity_type():
    """TransferConfig 字段只接受 ModelIdentity 或 None（D313）。"""
    identity = ModelIdentity(name="Qwen/Qwen3-1.7B", revision="r1")
    validate_config(TransferConfig(model_identity=identity))
    with pytest.raises(ConfigError, match="model_identity"):
        validate_config(
            TransferConfig(model_identity="Qwen/Qwen3-1.7B@r1")  # type: ignore[arg-type]
        )
