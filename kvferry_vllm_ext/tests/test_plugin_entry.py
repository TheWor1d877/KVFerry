from __future__ import annotations

import importlib.metadata
from pathlib import Path

import kvferry_vllm_ext as ext

PACKAGE_ROOT = Path(ext.__file__).resolve().parent


def _entry_point():
    entry_points = importlib.metadata.entry_points(group="vllm.general_plugins")
    return next((ep for ep in entry_points if ep.name == "kvferry_vllm_ext"), None)


def test_entry_point_is_declared():
    entry_point = _entry_point()
    assert entry_point is not None
    assert entry_point.value == "kvferry_vllm_ext:register"


def test_entry_point_loads_register():
    entry_point = _entry_point()
    assert entry_point is not None
    assert callable(entry_point.load())


def test_register_only_runs_once(monkeypatch):
    ext._REGISTERED = False
    monkeypatch.setenv(ext.ENV_SWITCH, "false")
    calls = []
    monkeypatch.setattr(ext, "_read_enabled", lambda: calls.append("read") or False)
    ext.register()
    ext.register()
    assert calls == ["read"]


def test_package_does_not_import_connector():
    sources = [
        PACKAGE_ROOT / "__init__.py",
        PACKAGE_ROOT / "vllm_0_34" / "__init__.py",
    ]
    for source in sources:
        assert "kvferry_connector" not in source.read_text(encoding="utf-8")
