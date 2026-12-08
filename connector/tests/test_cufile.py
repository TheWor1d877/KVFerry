"""cuFile 五级探测与三态定档（D243）。"""

from types import SimpleNamespace

import pytest

from kvferry_connector import cufile
from kvferry_connector.cufile import (
    MODE_COMPAT,
    MODE_GDS,
    MODE_UNAVAILABLE,
    CUfileDescr_t,
    CUfileDrvProps_t,
    CuFileError,
    CUfileError_t,
    CUfileHandle_t,
    ProbeEnv,
    detect_mode,
    probe_reasons,
)


class _FakeSymbol:
    """可绑定的假库符号：argtypes 与 restype 可赋值，调用返回预设值。"""

    def __init__(self, result: CUfileError_t | None = None) -> None:
        self.argtypes: list[object] = []
        self.restype: object = None
        self.result = result if result is not None else CUfileError_t(0, 0)

    def __call__(self, *_args: object) -> CUfileError_t:
        return self.result


_CUFILE_ENTRY_SYMBOLS = (
    "cuFileDriverOpen",
    "cuFileHandleRegister",
    "cuFileBufRegister",
    "cuFileRead",
    "cuFileBufDeregister",
    "cuFileHandleDeregister",
    "cuFileDriverClose",
)


def _fake_cdll(props_symbol: str = "cuFileGetDriverProperties") -> SimpleNamespace:
    """带七入口与指定属性读取符号的假 CDLL 对象，供 CuFileLib 走候选回退路径。"""
    lib = SimpleNamespace()
    for name in _CUFILE_ENTRY_SYMBOLS:
        setattr(lib, name, _FakeSymbol())
    setattr(lib, props_symbol, _FakeSymbol())
    return lib


_NVME_SUPPORTED = 1 << 4
_ALLOW_COMPAT = 1 << 1


def _props_with(status: int, control: int) -> CUfileDrvProps_t:
    """dstatusflags 与 dcontrolflags 取指定位读数的驱动属性出参（D243）。"""
    props = CUfileDrvProps_t()
    props.nvfs.dstatusflags = status
    props.nvfs.dcontrolflags = control
    return props


def _bit_env(status: int, control: int) -> ProbeEnv:
    """前四级替身通过、五级走真实 _probe_properties 位判据的注入源（D243）。"""
    return ProbeEnv(
        module_present=lambda: True,
        device_nodes=lambda: [0],
        load_library=lambda: SimpleNamespace(
            driver_properties=lambda: _props_with(status, control)
        ),
        driver_open=lambda _lib: None,
        read_properties=cufile._probe_properties,
        driver_close=lambda _lib: None,
    )


def _pass_env(mode: str) -> ProbeEnv:
    """五级全过的替身探测源，第五级定档取 mode。"""
    return ProbeEnv(
        module_present=lambda: True,
        device_nodes=lambda: [0],
        load_library=lambda: object(),
        driver_open=lambda _lib: None,
        read_properties=lambda _lib: mode,
        driver_close=lambda _lib: None,
    )


def _stop_env(level: int) -> ProbeEnv:
    """前 level-1 级通过、第 level 级失败的替身探测源（D243 逐级停级）。"""

    def module_present() -> bool:
        return level > 1

    def device_nodes() -> list[int]:
        return [] if level == 2 else [0]

    def load_library() -> object:
        if level == 3:
            raise CuFileError("libcufile.so.1 不可加载")
        return object()

    def driver_open(_lib: object) -> None:
        if level == 4:
            raise CuFileError("cuFileDriverOpen 返回非零")

    def read_properties(_lib: object) -> str:
        if level == 5:
            raise CuFileError("cuFileDriverGetProperties 读不出属性")
        return MODE_GDS

    return ProbeEnv(
        module_present=module_present,
        device_nodes=device_nodes,
        load_library=load_library,
        driver_open=driver_open,
        read_properties=read_properties,
        driver_close=lambda _lib: None,
    )


def test_all_levels_pass_sets_gds():
    assert detect_mode(_pass_env(MODE_GDS)) == MODE_GDS
    assert probe_reasons() == []


def test_nvme_flag_set_sets_gds():
    """dstatusflags 的 NVMe 支持位非零定档 gds（D243 位判据）。"""
    assert detect_mode(_bit_env(_NVME_SUPPORTED, 0)) == MODE_GDS
    assert probe_reasons() == []


def test_compat_flag_with_zero_nvme_sets_compat():
    """NVMe 支持位为零而 ALLOW_COMPAT_MODE 置位定档 compat（D243 位判据）。"""
    assert detect_mode(_bit_env(0, _ALLOW_COMPAT)) == MODE_COMPAT
    assert probe_reasons() == []


def test_zero_flags_stops_level5():
    """NVMe 支持位为零且 ALLOW_COMPAT_MODE 未置位停级五退 pinned（D243）。"""
    assert detect_mode(_bit_env(0, 0)) == MODE_UNAVAILABLE
    reasons = probe_reasons()
    assert len(reasons) == 1
    assert reasons[0].startswith("probe_level=5 ")
    assert "NVMe 支持位为零" in reasons[0]
    assert "ALLOW_COMPAT_MODE 未置位" in reasons[0]


def test_module_missing_stops_at_level_1():
    assert detect_mode(_stop_env(1)) == MODE_UNAVAILABLE
    assert probe_reasons() == ["probe_level=1 reason=nvidia_fs 内核模块未加载"]


def test_no_device_node_stops_at_level_2():
    assert detect_mode(_stop_env(2)) == MODE_UNAVAILABLE
    reasons = probe_reasons()
    assert len(reasons) == 1
    assert reasons[0].startswith("probe_level=2 ")
    assert "nvidia-fsN" in reasons[0]


def test_library_missing_stops_at_level_3():
    assert detect_mode(_stop_env(3)) == MODE_UNAVAILABLE
    reasons = probe_reasons()
    assert len(reasons) == 1
    assert reasons[0].startswith("probe_level=3 ")
    assert "libcufile" in reasons[0]


def test_driver_open_fail_stops_at_level_4():
    assert detect_mode(_stop_env(4)) == MODE_UNAVAILABLE
    reasons = probe_reasons()
    assert len(reasons) == 1
    assert reasons[0].startswith("probe_level=4 ")
    assert "cuFileDriverOpen" in reasons[0]


def test_properties_unreadable_stops_at_level_5():
    assert detect_mode(_stop_env(5)) == MODE_UNAVAILABLE
    reasons = probe_reasons()
    assert len(reasons) == 1
    assert reasons[0].startswith("probe_level=5 ")
    assert "cuFileDriverGetProperties" in reasons[0]


def test_three_modes_mutually_exclusive():
    modes = [
        detect_mode(_pass_env(MODE_GDS)),
        detect_mode(_pass_env(MODE_COMPAT)),
        detect_mode(_stop_env(1)),
    ]
    assert len(set(modes)) == 3
    assert set(modes) == {MODE_GDS, MODE_COMPAT, MODE_UNAVAILABLE}
    assert detect_mode(_pass_env(MODE_GDS)) == MODE_GDS
    assert detect_mode(_pass_env(MODE_COMPAT)) == MODE_COMPAT
    assert detect_mode(_stop_env(5)) == MODE_UNAVAILABLE


def test_struct_layout_matches_installed_headers():
    props = CUfileDrvProps_t()
    props.nvfs.major_version = 1
    props.nvfs.dstatusflags = 3
    assert props.nvfs.major_version == 1
    assert props.nvfs.dstatusflags == 3
    err = CUfileError_t(0, 0)
    assert err.err == 0
    descr = CUfileDescr_t(type=1, fd=7)
    assert descr.type == 1
    assert descr.fd == 7
    handle = CUfileHandle_t()
    handle.descr = descr
    assert handle.descr.fd == 7


def test_so1_missing_falls_back_to_so0(monkeypatch):
    """libcufile.so.1 缺失时回退 libcufile.so.0 生效（D243 三级候选回退）。"""
    loaded: list[str] = []

    def fake_cdll(soname: str):
        if soname == "libcufile.so.1":
            raise OSError(f"{soname} 缺失")
        loaded.append(soname)
        return _fake_cdll()

    monkeypatch.setattr(cufile, "_cdll", fake_cdll)
    lib = cufile.CuFileLib()
    assert lib.soname == "libcufile.so.0"
    assert loaded == ["libcufile.so.0"]

    env = ProbeEnv(
        module_present=lambda: True,
        device_nodes=lambda: [0],
        load_library=cufile.CuFileLib,
        driver_open=lambda _lib: None,
        read_properties=lambda _lib: MODE_GDS,
        driver_close=lambda _lib: None,
    )
    assert detect_mode(env) == MODE_GDS
    assert probe_reasons() == []


def test_all_candidates_fail_stops_level3_with_candidates(monkeypatch):
    """三候选全失败停级三级，原因携候选清单（D243 三级）。"""

    def fake_cdll(soname: str):
        raise OSError(f"{soname} 缺失")

    monkeypatch.setattr(cufile, "_cdll", fake_cdll)
    env = ProbeEnv(
        module_present=lambda: True,
        device_nodes=lambda: [0],
        load_library=cufile.CuFileLib,
        driver_open=lambda _lib: None,
        read_properties=lambda _lib: MODE_GDS,
        driver_close=lambda _lib: None,
    )
    assert detect_mode(env) == MODE_UNAVAILABLE
    reasons = probe_reasons()
    assert len(reasons) == 1
    assert reasons[0].startswith("probe_level=3 ")
    for candidate in cufile._LIBCUFILE_CANDIDATES:
        assert candidate in reasons[0]


def test_props_symbol_falls_back_to_driver_get_properties(monkeypatch):
    """属性读取符号 cuFileGetDriverProperties 缺失时解析 cuFileDriverGetProperties（D243 五级）。"""

    def fake_cdll(soname: str):
        if soname == "libcufile.so.1":
            raise OSError(f"{soname} 缺失")
        return _fake_cdll(props_symbol="cuFileDriverGetProperties")

    monkeypatch.setattr(cufile, "_cdll", fake_cdll)
    lib = cufile.CuFileLib()
    assert lib.soname == "libcufile.so.0"
    assert lib.props_symbol == "cuFileDriverGetProperties"
    props = lib.driver_properties()
    assert props.nvfs.major_version == 0


def test_candidate_without_props_symbol_falls_back_to_next(monkeypatch):
    """候选加载成功但属性符号缺失时回退下一候选（D243 三级）。"""
    loaded: list[str] = []

    def fake_cdll(soname: str):
        loaded.append(soname)
        if soname == "libcufile.so.1":
            raise OSError(f"{soname} 缺失")
        if soname == "libcufile.so.0":
            return SimpleNamespace()
        return _fake_cdll()

    monkeypatch.setattr(cufile, "_cdll", fake_cdll)
    lib = cufile.CuFileLib()
    assert lib.soname == "libcufile.so"
    assert loaded == ["libcufile.so.1", "libcufile.so.0", "libcufile.so"]


def test_zero_flags_props_raises():
    """两标志位均零时 _probe_properties 抛位判据不成立（D243 失败语义）。"""
    lib = SimpleNamespace(driver_properties=lambda: _props_with(0, 0))
    with pytest.raises(CuFileError, match="NVMe 支持位为零"):
        cufile._probe_properties(lib)


def test_detect_mode_stops_level5_on_zero_flags(monkeypatch):
    """GDS 2.x 装机形态（两标志位零）下五级走通停级五退 pinned（D243）。"""
    monkeypatch.setattr(cufile, "_cdll", lambda _soname: _fake_cdll())
    env = ProbeEnv(
        module_present=lambda: True,
        device_nodes=lambda: [0],
        load_library=cufile._probe_load,
        driver_open=cufile._probe_driver_open,
        read_properties=cufile._probe_properties,
        driver_close=cufile._probe_close,
    )
    assert detect_mode(env) == MODE_UNAVAILABLE
    reasons = probe_reasons()
    assert len(reasons) == 1
    assert reasons[0].startswith("probe_level=5 ")
    assert "NVMe 支持位为零" in reasons[0]
