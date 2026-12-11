from __future__ import annotations

import types

import pytest

import kvferry_vllm_ext as ext


@pytest.fixture(autouse=True)
def _reset_registered():
    ext._REGISTERED = False
    yield
    ext._REGISTERED = False


def test_switch_defaults_to_true(monkeypatch):
    monkeypatch.delenv(ext.ENV_SWITCH, raising=False)
    assert ext._read_enabled() is True


def test_switch_false(monkeypatch):
    monkeypatch.setenv(ext.ENV_SWITCH, "false")
    assert ext._read_enabled() is False


def test_switch_rejects_non_boolean(monkeypatch):
    monkeypatch.setenv(ext.ENV_SWITCH, "yes")
    with pytest.raises(ValueError):
        ext._read_enabled()


def test_version_dir_uses_major_and_minor():
    assert ext._version_dir("0.34.0") == "vllm_0_34"
    assert ext._version_dir("0.34.0rc1") == "vllm_0_34"


def test_version_dir_rejects_malformed_version():
    with pytest.raises(ext.VersionMismatchError):
        ext._version_dir("dev")


def test_false_switch_does_not_load_version_dir(monkeypatch):
    monkeypatch.setenv(ext.ENV_SWITCH, "false")
    calls = []
    monkeypatch.setattr(ext.importlib, "import_module", lambda name: calls.append(name))
    ext.register()
    assert calls == []
    assert ext._REGISTERED is True


def test_missing_version_dir_raises(monkeypatch):
    monkeypatch.delenv(ext.ENV_SWITCH, raising=False)
    import vllm

    monkeypatch.setattr(vllm, "__version__", "9.9.9")
    with pytest.raises(ext.VersionMismatchError):
        ext.register()


def test_matching_version_loads_and_installs(monkeypatch):
    monkeypatch.delenv(ext.ENV_SWITCH, raising=False)
    calls = []
    fake = types.SimpleNamespace(install=lambda: calls.append("install"))
    monkeypatch.setattr(ext.importlib, "import_module", lambda name: fake)
    ext.register()
    assert calls == ["install"]
    assert ext._REGISTERED is True


def test_register_is_idempotent(monkeypatch):
    monkeypatch.delenv(ext.ENV_SWITCH, raising=False)
    calls = []
    monkeypatch.setattr(ext, "_read_enabled", lambda: calls.append("read") or True)
    fake = types.SimpleNamespace(install=lambda: calls.append("install"))
    monkeypatch.setattr(ext.importlib, "import_module", lambda name: fake)
    ext.register()
    ext.register()
    assert calls == ["read", "install"]
