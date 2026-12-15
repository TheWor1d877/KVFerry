package costtable

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
)

// almostEq 是浮点近似相等判据，对齐 arbitrate_test 口径。
func almostEq(a, b float64) bool {
	return math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b))
}

// baseFit 是 T1 路径行桩值：p25 带宽 2 GiB/s、p25 固定开销 100 微秒（D27）。
func baseFit() map[string]any {
	return map[string]any{
		"bandwidth_gib_s_median": 2.5,
		"bandwidth_gib_s_p25":    2.0,
		"fixed_cost_s_median":    1.5e-4,
		"fixed_cost_s_p25":       1.0e-4,
		"min_block_mib":          8,
		"min_block_s_median":     0.012,
		"min_block_s_p25":        0.01,
	}
}

// fixtureFiles 组一套自洽最小表（D26、D27、D28）：T1 三条路径行加写列、
// T2 两口径五档、T3 正反两子表、T4 两键、tuned 三键。
func fixtureFiles(version string) map[string]map[string]any {
	base := func() map[string]any {
		return map[string]any{
			"version":        version,
			"calibrated_at":  "2026-01-01T00:00:00Z",
			"gpu_name":       "test-gpu",
			"nic":            "test-nic",
			"pcie_topology":  "test-topo",
			"driver_version": "test-driver",
			"engine_version": "test-engine",
			"model":          "test-model",
			"kv_precision":   "fp16",
			"block_tokens":   16,
		}
	}
	// 正向折扣随 decode 批与 prefill 段量递减，反向增幅随两坐标递增，
	// 与 6.0 干扰对测的物理方向一致，供 R17 取整方向断言。
	t3f := map[string]any{
		"1": map[string]any{"0": 1.0, "512": 0.95, "1024": 0.9},
		"2": map[string]any{"0": 0.98, "512": 0.93, "1024": 0.88},
		"4": map[string]any{"0": 0.96, "512": 0.91, "1024": 0.86},
	}
	// 反向行 0 是基线行，存无干扰步时间秒而非增幅比值（D94、R64），
	// 其余行增幅随两坐标递增，供取整方向与基线行剔除断言。
	t3r := map[string]any{
		"0": map[string]any{"1": 0.018, "2": 0.032, "4": 0.035},
		"1": map[string]any{"1": 1.0, "2": 1.1, "4": 1.2},
		"2": map[string]any{"1": 1.05, "2": 1.15, "4": 1.25},
		"4": map[string]any{"1": 1.1, "2": 1.2, "4": 1.3},
	}
	t2cell := func(per float64) map[string]any {
		return map[string]any{"per_token_s_median": per * 1.2, "per_token_s_p25": per}
	}
	t2 := map[string]any{
		"prefill-only": map[string]any{
			"1024": t2cell(1.5e-6), "4096": t2cell(2.5e-6), "16384": t2cell(3.5e-6),
			"32768": t2cell(4.5e-6), "65536": t2cell(5.5e-6),
		},
		"mixed": map[string]any{
			"1024": t2cell(2.0e-6), "4096": t2cell(3.0e-6), "16384": t2cell(4.0e-6),
			"32768": t2cell(5.0e-6), "65536": t2cell(6.0e-6),
		},
	}
	return map[string]map[string]any{
		t1File:    merge(base(), map[string]any{"t1": map[string]any{"dram": baseFit(), "nvme-direct": baseFit(), "tcp-remote": baseFit()}, "t1_write": map[string]any{"nvme-write": baseFit()}}),
		t2File:    merge(base(), map[string]any{"t2": t2}),
		t3File:    merge(base(), map[string]any{"t3_forward": t3f, "t3_reverse": t3r}),
		t4File:    merge(base(), map[string]any{"t4": map[string]any{"lookup_s": 1e-5, "rpc_s": 2e-4}}),
		tunedFile: merge(base(), map[string]any{"tuned": map[string]any{"hysteresis": 0.8, "gate_pct": 5.0, "concurrency_cap": 8.0}}),
	}
}

// writeVersionDir 把一套表落成版本目录并按 D29 生成哈希自洽的 manifest；
// mutate 在表文件落盘前调整内容，mutateManifest 在 manifest 落盘前调整内容。
func writeVersionDir(t *testing.T, root, version string, mutate func(map[string]map[string]any), mutateManifest func(map[string]any)) string {
	t.Helper()
	files := fixtureFiles(version)
	if mutate != nil {
		mutate(files)
	}
	dir := filepath.Join(root, version)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	manifestFiles := map[string]any{}
	for _, name := range tableFiles {
		data, err := json.MarshalIndent(files[name], "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		content := append(data, '\n')
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o644); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(content)
		manifestFiles[name] = map[string]any{"version": version, "sha256": hex.EncodeToString(sum[:])}
	}
	manifest := map[string]any{"version": version, "files": manifestFiles}
	if mutateManifest != nil {
		mutateManifest(manifest)
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, manifestFile), append(data, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// writeFixture 独立临时表库根加单版本目录，返回根目录与版本号。
func writeFixture(t *testing.T, mutate func(map[string]map[string]any), mutateManifest func(map[string]any)) (root, version string) {
	t.Helper()
	root = t.TempDir()
	version = "20260101T000101Z"
	writeVersionDir(t, root, version, mutate, mutateManifest)
	return root, version
}

func merge(base, extra map[string]any) map[string]any {
	out := make(map[string]any, len(base)+len(extra))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

// TestLoadAndVersionCheck 断言五份表文件与顶层字段装载成功（D26、D29）。
func TestLoadAndVersionCheck(t *testing.T) {
	root, version := writeFixture(t, nil, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatalf("装载失败: %v", err)
	}
	if tb.Version != version {
		t.Fatalf("版本号 %s 与声明 %s 不一致", tb.Version, version)
	}
	if tb.CalibratedAt != "2026-01-01T00:00:00Z" {
		t.Fatalf("calibrated_at %s 不符（D26）", tb.CalibratedAt)
	}
	if tb.Provenance.Model != "test-model" || tb.Provenance.BlockTokens != 16 ||
		tb.Provenance.KVPrecision != "fp16" || tb.Provenance.GPUName != "test-gpu" {
		t.Fatalf("口径字段不符（D26）: %+v", tb.Provenance)
	}
}

// TestLoadRejectsVersionMismatch 断言表文件 version 与声明不一致拒绝加载（D30）。
func TestLoadRejectsVersionMismatch(t *testing.T) {
	root, version := writeFixture(t, func(files map[string]map[string]any) {
		files[t2File]["version"] = "20260101T999999Z"
	}, nil)
	_, err := Load(root, version)
	if err == nil || !strings.Contains(err.Error(), "D30") {
		t.Fatalf("期望 D30 拒绝加载，实得: %v", err)
	}
}

// TestLoadRowsWithCaliberKeyLoadAndQuery 覆盖 T1 行口径字段的读取兼容（D183、D236）：
// rdma 行带 caliber 键时装载不报错，行值照常进查询，决策对口径取值不做行为区分；
// 行缺 caliber 键的旧版本目录照常装载。两分支共用同一套表值口径，装载后经
// FetchPath 对账同一行值。
func TestLoadRowsWithCaliberKeyLoadAndQuery(t *testing.T) {
	for _, withCaliber := range []struct {
		name string
		set  bool
	}{
		{name: "带 caliber 键", set: true},
		{name: "缺 caliber 键旧表", set: false},
	} {
		t.Run(withCaliber.name, func(t *testing.T) {
			root, version := writeFixture(t, func(files map[string]map[string]any) {
				row := map[string]any{}
				for k, v := range baseFit() {
					row[k] = v
				}
				if withCaliber.set {
					// D236：行口径字段随实测环境标注，本分支给 soft-roce 取值。
					row["caliber"] = "soft-roce"
				}
				files[t1File]["t1"] = map[string]any{
					"dram":        baseFit(),
					"rdma-pinned": row,
				}
			}, nil)
			tb, err := Load(root, version)
			if err != nil {
				t.Fatalf("装载失败: %v", err)
			}
			bw, fixed, ok := tb.FetchPath(arbitrate.PathRDMAPinned)
			if !ok {
				t.Fatalf("rdma-pinned 行缺表值（D92）")
			}
			if !almostEq(bw, 2.0*1024*1024*1024) || !almostEq(fixed, 1.0e-4) {
				t.Errorf("rdma-pinned 行值 = (%v, %v), want (2GiB/s, 1e-4)", bw, fixed)
			}
		})
	}
}

// TestLoadRejectsTamperedFile 断言文件内容与 manifest 哈希不符拒绝加载（D29）。
func TestLoadRejectsTamperedFile(t *testing.T) {
	root, version := writeFixture(t, nil, nil)
	// 篡改内容保留 version 字段：D30 校验通过后由 SHA-256 校验拦截（D29）。
	if err := os.WriteFile(filepath.Join(root, version, t4File), []byte("{\"version\": \""+version+"\"}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := Load(root, version)
	if err == nil || !strings.Contains(err.Error(), "SHA-256") {
		t.Fatalf("期望 SHA-256 校验失败，实得: %v", err)
	}
}

// TestLoadRejectsManifestVersionMismatch 断言 manifest 版本号与目录名不一致拒绝加载（D29）。
func TestLoadRejectsManifestVersionMismatch(t *testing.T) {
	root, version := writeFixture(t, nil, func(m map[string]any) {
		m["version"] = "20260101T888888Z"
	})
	_, err := Load(root, version)
	if err == nil || !strings.Contains(err.Error(), "D29") {
		t.Fatalf("期望 D29 拒绝加载，实得: %v", err)
	}
}

// TestLoadUnknownResolvesLatest 断言未声明版本按目录名字典序取最新（D30）。
func TestLoadUnknownResolvesLatest(t *testing.T) {
	root := t.TempDir()
	writeVersionDir(t, root, "20260101T000001Z", nil, nil)
	writeVersionDir(t, root, "20260101T000201Z", nil, nil)
	tb, err := Load(root, "unknown")
	if err != nil {
		t.Fatalf("unknown 装载失败: %v", err)
	}
	if tb.Version != "20260101T000201Z" {
		t.Fatalf("期望最新目录，实得: %s", tb.Version)
	}
}

// TestLoadMissingRoot 断言根目录未设置、根目录不存在与声明目录不存在均报错（D36）。
func TestLoadMissingRoot(t *testing.T) {
	if _, err := Load("", "unknown"); err == nil {
		t.Fatal("根目录未设置应报错（D36）")
	}
	if _, err := Load(filepath.Join(t.TempDir(), "nope"), "unknown"); err == nil {
		t.Fatal("根目录不存在应报错（D36）")
	}
	root, _ := writeFixture(t, nil, nil)
	if _, err := Load(root, "20991231T235959Z"); err == nil {
		t.Fatal("声明版本目录不存在应报错（D36）")
	}
}

// TestLoadRejectsBrokenStructure 断言表结构不齐拒绝加载（D27、D28）。
func TestLoadRejectsBrokenStructure(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(map[string]map[string]any)
	}{
		{"T2缺口径", func(files map[string]map[string]any) {
			delete(files[t2File]["t2"].(map[string]any), "mixed")
		}},
		{"T1空表", func(files map[string]map[string]any) {
			files[t1File]["t1"] = map[string]any{}
		}},
		{"T3行不同构", func(files map[string]map[string]any) {
			files[t3File]["t3_forward"].(map[string]any)["2"].(map[string]any)["2048"] = 0.5
		}},
		{"T4缺键", func(files map[string]map[string]any) {
			delete(files[t4File]["t4"].(map[string]any), "rpc_s")
		}},
		{"tuned缺键", func(files map[string]map[string]any) {
			delete(files[tunedFile]["tuned"].(map[string]any), "hysteresis")
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root, version := writeFixture(t, tc.mutate, nil)
			if _, err := Load(root, version); err == nil {
				t.Fatalf("%s 应拒绝加载", tc.name)
			}
		})
	}
}

// TestFetchPathValues 断言 p25 带宽换算字节每秒、固定开销为秒值（D27、R16）。
func TestFetchPathValues(t *testing.T) {
	root, version := writeFixture(t, nil, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatal(err)
	}
	bw, fixed, ok := tb.FetchPath(arbitrate.PathDRAM)
	if !ok {
		t.Fatal("已标定路径不应缺行（D92）")
	}
	if !almostEq(bw, 2.0*float64(giB)) {
		t.Fatalf("带宽 %v 不等于 p25 换算值（R16）", bw)
	}
	if !almostEq(fixed, 1.0e-4) {
		t.Fatalf("固定开销 %v 不等于 p25 值（R16）", fixed)
	}
}

// TestFetchMinBlockValues 断言最小档字节数与 p25 直测耗时按表值返回（D27、R16）。
func TestFetchMinBlockValues(t *testing.T) {
	root, version := writeFixture(t, nil, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatal(err)
	}
	minBytes, minSec, ok := tb.FetchMinBlock(arbitrate.PathDRAM)
	if !ok || minBytes != 8<<20 || !almostEq(minSec, 0.01) {
		t.Fatalf("最小档 = (%d, %v, %v), want (8388608, 0.01, true)", minBytes, minSec, ok)
	}
	if _, _, ok := tb.FetchMinBlock(arbitrate.PathNVMeStaged); ok {
		t.Fatal("fixture 未标定路径不应有最小档")
	}
}

// TestFetchPathMissingRow 断言未标定路径返回缺行信号不抛错（D92、R62），
// 并断言单机装置下 tcp-remote 无表行查即缺行（D91）。
func TestFetchPathMissingRow(t *testing.T) {
	root, version := writeFixture(t, func(files map[string]map[string]any) {
		delete(files[t1File]["t1"].(map[string]any), string(arbitrate.PathNVMeStaged))
	}, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatal(err)
	}
	bw, fixed, ok := tb.FetchPath(arbitrate.PathNVMeStaged)
	if ok || bw != 0 || fixed != 0 {
		t.Fatalf("未标定路径应返回缺行信号（D92）: %v %v %v", bw, fixed, ok)
	}
	if _, _, ok := tb.FetchPath(arbitrate.PathTCPRemote); !ok {
		t.Fatal("双机产出场景 tcp-remote 行应可查（D91）")
	}

	singleRoot, singleVersion := writeFixture(t, func(files map[string]map[string]any) {
		delete(files[t1File]["t1"].(map[string]any), string(arbitrate.PathTCPRemote))
	}, nil)
	single, err := Load(singleRoot, singleVersion)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, ok := single.FetchPath(arbitrate.PathTCPRemote); ok {
		t.Fatal("单机装置 tcp-remote 无表行应缺行（D91）")
	}
}

// TestTokenTimeInterpolation 断言档间插值、边界档与直测档口径（D27、R16）。
func TestTokenTimeInterpolation(t *testing.T) {
	root, version := writeFixture(t, nil, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatal(err)
	}
	mid := 3.0e-6 + (4.0e-6-3.0e-6)*float64(8192-4096)/float64(16384-4096)
	cases := []struct {
		tokens int64
		want   float64
	}{
		{512, 2.0e-6},    // 低于最低档按最低档值
		{1024, 2.0e-6},   // 格点
		{8192, mid},      // 相邻档线性插值
		{65536, 6.0e-6},  // 直测档
		{100000, 6.0e-6}, // 超直测档不外推
		{0, 0},
		{-5, 0},
	}
	for _, tc := range cases {
		if got := tb.TokenTime(tc.tokens); !almostEq(got, tc.want) {
			t.Fatalf("TokenTime(%d) = %v，期望 %v", tc.tokens, got, tc.want)
		}
	}
}

// TestForwardDiscountRounding 断言格点直取、格间保守取整不插值、超范围钳制与
// 纯计算列（D28、R17、R19）。
func TestForwardDiscountRounding(t *testing.T) {
	root, version := writeFixture(t, nil, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name          string
		batch, tokens int
		want          float64
	}{
		{"格点直取", 2, 512, 0.93},
		{"纯计算列", 1, 0, 1.0},
		{"格间保守取整", 3, 768, 0.86}, // 取整到行4列1024，插值会得 0.87
		{"零段量落格间", 3, 100, 0.91}, // 列取512、行取4
		{"超范围钳制", 8, 2048, 0.86},
		{"下界钳制", 0, 0, 1.0},
	}
	for _, tc := range cases {
		if got := tb.ForwardDiscount(tc.batch, tc.tokens); !almostEq(got, tc.want) {
			t.Fatalf("%s: ForwardDiscount(%d,%d) = %v，期望 %v", tc.name, tc.batch, tc.tokens, got, tc.want)
		}
	}
}

// TestBackwardBoostRounding 断言格间取增幅更高格与超范围钳制（D28、R17）。
func TestBackwardBoostRounding(t *testing.T) {
	root, version := writeFixture(t, nil, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name            string
		inflight, batch int
		want            float64
	}{
		{"格点直取", 2, 4, 1.25},
		{"格间取增幅更高格", 3, 3, 1.3},
		{"下界格点", 1, 1, 1.0},
		{"超范围钳制", 16, 32, 1.3},
		{"下界钳制", 0, 0, 1.0},
		// 0 行存步时间不存增幅，查询跳过基线行按下界增幅行取值（D94、R64）
		{"基线行跳过", 0, 2, 1.1},
	}
	for _, tc := range cases {
		if got := tb.BackwardBoost(tc.inflight, tc.batch); !almostEq(got, tc.want) {
			t.Fatalf("%s: BackwardBoost(%d,%d) = %v，期望 %v", tc.name, tc.inflight, tc.batch, got, tc.want)
		}
	}
}

// TestHysteresisBand 断言迟滞带宽定值取自 tuned 表（D72）。
func TestHysteresisBand(t *testing.T) {
	root, version := writeFixture(t, nil, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatal(err)
	}
	if !almostEq(tb.HysteresisBand(), 0.8) {
		t.Fatalf("迟滞带宽 %v 不等于 tuned 定值（D72）", tb.HysteresisBand())
	}
}

// TestLoadConfigDefaults 断言九键缺省值与版本缺省 unknown（D30、D32）。
func TestLoadConfigDefaults(t *testing.T) {
	cfg, err := LoadConfig(func(string) string { return "" })
	if err == nil {
		t.Fatal("根目录未设置应报错（D36）")
	}
	env := map[string]string{EnvCostTableRoot: "/tmp/tables"}
	cfg, err = LoadConfig(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ProbeIntervalSec != 30 || cfg.ProbeBlockMib != 64 || cfg.DriftThresholdPct != 20 ||
		cfg.DriftTriggerConsecutive != 3 || cfg.DriftSampleMin != 100 ||
		cfg.DriftWindowMinSec != 60 || cfg.DriftWindowMaxSec != 1800 ||
		cfg.OverheadAnomalyConsecutive != 3 || cfg.OverheadAnomalyRatio != 5 {
		t.Fatalf("九键缺省值不符（D32）: %+v", cfg)
	}
	if cfg.DeclaredVersion != "unknown" {
		t.Fatalf("版本未设置应按 unknown（D30）: %s", cfg.DeclaredVersion)
	}
}

// TestLoadConfigOverrides 断言 KVFERRY_ 键逐键覆盖（D30、D32）。
func TestLoadConfigOverrides(t *testing.T) {
	env := map[string]string{
		EnvCostTableRoot:              "/tmp/tables",
		EnvCostTableVersion:           "20260101T000101Z",
		EnvProbeIntervalS:             "45",
		EnvProbeBlockMib:              "128",
		EnvDriftThresholdPct:          "25.5",
		EnvDriftTriggerConsecutive:    "5",
		EnvDriftSampleMin:             "200",
		EnvDriftWindowMinS:            "90",
		EnvDriftWindowMaxS:            "3600",
		EnvOverheadAnomalyConsecutive: "4",
		EnvOverheadAnomalyRatio:       "6.5",
	}
	cfg, err := LoadConfig(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Root != "/tmp/tables" || cfg.DeclaredVersion != "20260101T000101Z" {
		t.Fatalf("表库定位不符（D30、D36）: %+v", cfg)
	}
	if cfg.ProbeIntervalSec != 45 || cfg.ProbeBlockMib != 128 || cfg.DriftThresholdPct != 25.5 ||
		cfg.DriftTriggerConsecutive != 5 || cfg.DriftSampleMin != 200 ||
		cfg.DriftWindowMinSec != 90 || cfg.DriftWindowMaxSec != 3600 ||
		cfg.OverheadAnomalyConsecutive != 4 || cfg.OverheadAnomalyRatio != 6.5 {
		t.Fatalf("逐键覆盖不符（D32）: %+v", cfg)
	}
}

// TestLoadConfigRejectsInvalid 断言非数字与非正数报错（D32）。
func TestLoadConfigRejectsInvalid(t *testing.T) {
	cases := []struct {
		key, val string
	}{
		{EnvProbeIntervalS, "abc"},
		{EnvProbeIntervalS, "0"},
		{EnvProbeIntervalS, "-3"},
		{EnvOverheadAnomalyRatio, "abc"},
		{EnvOverheadAnomalyRatio, "-1"},
		{EnvDriftThresholdPct, "0"},
	}
	for _, tc := range cases {
		env := map[string]string{EnvCostTableRoot: "/tmp", tc.key: tc.val}
		if _, err := LoadConfig(func(k string) string { return env[k] }); err == nil {
			t.Fatalf("%s=%q 应报错（D32）", tc.key, tc.val)
		}
	}
}

// TestLoadConfigRootRequired 断言根目录未设置报错并回指 D36。
func TestLoadConfigRootRequired(t *testing.T) {
	_, err := LoadConfig(func(string) string { return "" })
	if err == nil || !strings.Contains(err.Error(), "D36") {
		t.Fatalf("期望 D36 报错，实得: %v", err)
	}
}

// TestOverheadBaselineQueries 覆盖 T4 两键基准查询（D28、D90）：装载后按键取
// 桩值 lookup_s=1e-5 与 rpc_s=2e-4。
func TestOverheadBaselineQueries(t *testing.T) {
	root, version := writeFixture(t, nil, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatalf("装载失败: %v", err)
	}
	lookup, ok := tb.OverheadLookupSec()
	if !ok || !almostEq(lookup, 1e-5) {
		t.Errorf("lookup_s = (%v, %v), want (1e-05, true)", lookup, ok)
	}
	rpc, ok := tb.OverheadRPCSec()
	if !ok || !almostEq(rpc, 2e-4) {
		t.Errorf("rpc_s = (%v, %v), want (2e-04, true)", rpc, ok)
	}
}

// TestLoadRejectsInconsistentMinBlock 断言最小档直测与带宽拟合不自洽的表拒绝
// 加载（D27）：8 MiB 实测 0.15ms 隐含约 52 GiB/s，远超拟合 p25 带宽 2 GiB/s，
// 说明两处不是同一条链路，这种表会把块耗时估成微秒级。
func TestLoadRejectsInconsistentMinBlock(t *testing.T) {
	root, version := writeFixture(t, func(files map[string]map[string]any) {
		row := files[t1File]["t1"].(map[string]any)["dram"].(map[string]any)
		row["min_block_s_p25"] = 1.5e-4
		row["min_block_s_median"] = 1.4e-4
	}, nil)
	if _, err := Load(root, version); err == nil {
		t.Fatal("最小档与带宽不自洽应拒绝加载（D27）")
	}
}

// TestLoadAcceptsFractionalMinBlock 断言最小档按真实块字节（小数 MiB）加载，
// 字节数按四舍五入还原，等于最小档的块走直测值（D27）。
func TestLoadAcceptsFractionalMinBlock(t *testing.T) {
	root, version := writeFixture(t, func(files map[string]map[string]any) {
		row := files[t1File]["t1"].(map[string]any)["dram"].(map[string]any)
		row["min_block_mib"] = 7.0
		row["min_block_s_p25"] = 0.012
		row["min_block_s_median"] = 0.013
	}, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatal(err)
	}
	minBytes, minSec, ok := tb.FetchMinBlock(arbitrate.PathDRAM)
	if !ok || minBytes != 7<<20 || !almostEq(minSec, 0.012) {
		t.Fatalf("最小档 = (%d, %v, %v), want (%d, 0.012, true)", minBytes, minSec, ok, 7<<20)
	}
}

// 路径行缺口只在验证方声明后计入（D92、D91）：单机装置下 tcp-remote 行不产出，
// 空集时不得把它算成缺口，否则正常装置会被启动自检挡在门外。
func TestCoverageRequiresOnlyDeclaredPaths(t *testing.T) {
	root, version := writeFixture(t, func(files map[string]map[string]any) {
		delete(files[t1File]["t1"].(map[string]any), "tcp-remote")
	}, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatal(err)
	}
	if gaps := tb.Coverage(); len(gaps) != 0 {
		t.Fatalf("空集缺口 = %v, want 空", gaps)
	}
	gaps := tb.Coverage(arbitrate.PathTCPRemote, arbitrate.PathDRAM)
	if len(gaps) != 1 || !strings.Contains(gaps[0], string(arbitrate.PathTCPRemote)) {
		t.Fatalf("声明后缺口 = %v, want 仅 tcp-remote", gaps)
	}
}
