// Package costtable 装载 calibrate 产出的代价表版本目录并提供决策查表值
// （D26、D27、D28）：版本目录与 manifest 校验沿用 calibrate 装载口径（D29），
// 版本注入经 KVFERRY_COST_TABLE_VERSION（D30），表库根目录经
// KVFERRY_COST_TABLE_ROOT（D36）。查询统一 25% 分位数（R16），未标定路径
// 返回缺行信号（D92），跨机行键 tcp-remote 单机装置不产出（D91），回环行
// 不进决策查询（R63）。
package costtable

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
)

// 表库版本目录的文件构成（D26、D29）。
const (
	t1File       = "t1_fetch.json"
	t2File       = "t2_recompute.json"
	t3File       = "t3_interference.json"
	t4File       = "t4_decision.json"
	tunedFile    = "tuned.json"
	manifestFile = "manifest.json"
)

// tableFiles 是五份表文件的落盘清单（D26）。
var tableFiles = [...]string{t1File, t2File, t3File, t4File, tunedFile}

// t3BaselineRow 是 T3 反向子表的基线行：存无干扰 decode 步时间，不存增幅比值，
// 不进增幅查询与插值（D94、R64）。
const t3BaselineRow = 0

// 版本目录名格式与 unknown 声明（D29、D30）。
var dirNameRE = regexp.MustCompile(`^\d{8}T\d{6}Z$`)

const versionUnknown = "unknown"

// T2 口径键与重算账口径：重算账取混批口径（D27 两口径之一，6.1 lookup 口径）。
const (
	recomputeModePrefillOnly = "prefill-only"
	recomputeModeMixed       = "mixed"
)

// tuned 定值键（D28、D72）。
const (
	tunedHysteresis     = "hysteresis"
	tunedGatePct        = "gate_pct"
	tunedConcurrencyCap = "concurrency_cap"
)

// T4 定值键（D28）。
const (
	t4LookupS = "lookup_s"
	t4RPCS    = "rpc_s"
)

// Provenance 是表文件顶层的八个口径字段（D26）。
type Provenance struct {
	GPUName       string `json:"gpu_name"`
	NIC           string `json:"nic"`
	PCIeTopology  string `json:"pcie_topology"`
	DriverVersion string `json:"driver_version"`
	EngineVersion string `json:"engine_version"`
	Model         string `json:"model"`
	KVPrecision   string `json:"kv_precision"`
	BlockTokens   int    `json:"block_tokens"`
}

// PathFit 是 T1 一条路径行的拟合参数与最小档直测值，median 与 p25 各一套（D27）。
// MinBlockMib 是最小档字节折算的 MiB，工作点锚点可能不是整 MiB，按小数记。
type PathFit struct {
	BandwidthGiBSMedian float64 `json:"bandwidth_gib_s_median"`
	BandwidthGiBSP25    float64 `json:"bandwidth_gib_s_p25"`
	FixedCostSMedian    float64 `json:"fixed_cost_s_median"`
	FixedCostSP25       float64 `json:"fixed_cost_s_p25"`
	MinBlockMib         float64 `json:"min_block_mib"`
	MinBlockSMedian     float64 `json:"min_block_s_median"`
	MinBlockSP25        float64 `json:"min_block_s_p25"`
}

// RecomputeCell 是 T2 一个格的每 token 时间两份分位（D27）。
type RecomputeCell struct {
	PerTokenSMedian float64 `json:"per_token_s_median"`
	PerTokenSP25    float64 `json:"per_token_s_p25"`
}

// Tables 是装载后的代价表（D26）：查询方法实现 arbitrate.Tables（R16、D92）。
// 装载后只读，查询无需加锁。
type Tables struct {
	Version      string     // 目录版本号（D29、D30）
	CalibratedAt string     // ISO 8601 UTC 时刻（D26）
	Provenance   Provenance // 八个口径字段（D26）

	t1        map[string]PathFit               // T1 路径行（D27）；键含 tcp-remote（D91）
	t1Write   map[string]PathFit               // T1 写方向列（D39），无写行时为空
	t2        map[string]map[int]RecomputeCell // T2 口径 → 长度档（D27）
	t3Forward map[int]map[int]float64          // T3 正向：decode 批 → prefill 段量，0 为纯计算列（D28、R19）
	t3Reverse map[int]map[int]float64          // T3 反向：在飞块数 → decode 批（D28）
	t4        map[string]float64               // T4 两键（D28）
	tuned     map[string]float64               // tuned 三键（D28、D72）
}

// Load 装载表库根下声明版本的版本目录（D30、D36）：declaredVersion 非 unknown
// 时任一表文件内 version 与声明不一致即拒绝加载（D30），并按 manifest 核对
// 目录版本号与逐文件 SHA-256（D29）；declaredVersion 为 unknown 或空时按目录名
// 字典序取最新版本目录（D30）。表结构与定值键不齐时同样拒绝加载（D27、D28）。
func Load(root, declaredVersion string) (*Tables, error) {
	if root == "" {
		return nil, fmt.Errorf("表库根目录未设置（D36）")
	}
	if declaredVersion == "" {
		declaredVersion = versionUnknown // D30
	}
	dir, err := resolveVersionDir(root, declaredVersion)
	if err != nil {
		return nil, err
	}
	payloads := make(map[string]map[string]any, len(tableFiles))
	for _, name := range tableFiles {
		payload, err := readJSON(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		v, _ := payload["version"].(string)
		if declaredVersion != versionUnknown && v != declaredVersion {
			return nil, fmt.Errorf("%s 内 version %v 与声明版本 %s 不一致，拒绝加载（D30）", name, payload["version"], declaredVersion)
		}
		payloads[name] = payload
	}
	if err := checkManifest(dir, payloads); err != nil {
		return nil, err
	}
	return parseTables(dir, payloads)
}

// resolveVersionDir 定位版本目录（D30、D36）：声明版本非 unknown 时打开同名
// 目录；unknown 时按目录名字典序取最新版本目录，对齐 calibrate 装载口径。
func resolveVersionDir(root, declaredVersion string) (string, error) {
	if declaredVersion != versionUnknown {
		dir := filepath.Join(root, declaredVersion)
		if fi, err := os.Stat(dir); err != nil || !fi.IsDir() {
			return "", fmt.Errorf("声明的版本目录不存在: %s（D30、D36）", dir)
		}
		return dir, nil
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return "", fmt.Errorf("表库根目录不可读: %s（D36）", root)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() && dirNameRE.MatchString(e.Name()) {
			names = append(names, e.Name())
		}
	}
	if len(names) == 0 {
		return "", fmt.Errorf("表库根目录下没有版本目录: %s（D36）", root)
	}
	slices.Sort(names)
	return filepath.Join(root, names[len(names)-1]), nil
}

// checkManifest 按 D29 核对：manifest 版本号与目录名逐字一致，五份表文件各记
// version 与 SHA-256，且与实际文件内容一致。
func checkManifest(dir string, payloads map[string]map[string]any) error {
	manifest, err := readJSON(filepath.Join(dir, manifestFile))
	if err != nil {
		return err
	}
	dirName := filepath.Base(dir)
	if v, _ := manifest["version"].(string); v != dirName {
		return fmt.Errorf("manifest 目录版本号 %v 与目录名 %s 不一致（D29）", manifest["version"], dirName)
	}
	files, ok := manifest["files"].(map[string]any)
	if !ok {
		return fmt.Errorf("manifest 缺少文件记录（D29）: %s", filepath.Join(dir, manifestFile))
	}
	for _, name := range tableFiles {
		entry, ok := files[name].(map[string]any)
		if !ok {
			return fmt.Errorf("manifest 缺少 %s 记录（D29）", name)
		}
		sum, err := sha256File(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		if entry["sha256"] != sum {
			return fmt.Errorf("%s SHA-256 与 manifest 记录不一致（D29）", name)
		}
		if entry["version"] != payloads[name]["version"] {
			return fmt.Errorf("%s version 与 manifest 记录不一致（D29）", name)
		}
	}
	return nil
}

// parseTables 解析五份表并校验结构：T1 非空、T2 两口径齐且各档非空、T3 正反
// 子表非空且行列同构、T4 两键与 tuned 三键齐（D27、D28），任一不齐拒绝加载。
func parseTables(dir string, payloads map[string]map[string]any) (*Tables, error) {
	head := payloads[t1File]
	var prov Provenance
	if err := decodeInto(head, &prov); err != nil {
		return nil, fmt.Errorf("%s 口径字段无效（D26）: %w", t1File, err)
	}
	t := &Tables{
		Version:      filepath.Base(dir),
		CalibratedAt: strField(head["calibrated_at"]),
		Provenance:   prov,
	}
	var err error
	if t.t1, err = parsePathFits(head["t1"]); err != nil {
		return nil, fmt.Errorf("%s t1: %w", t1File, err)
	}
	if len(t.t1) == 0 {
		return nil, fmt.Errorf("%s 无路径行（D27）", t1File)
	}
	if raw, ok := head["t1_write"]; ok {
		if t.t1Write, err = parsePathFits(raw); err != nil {
			return nil, fmt.Errorf("%s t1_write: %w", t1File, err)
		}
	} else {
		t.t1Write = map[string]PathFit{} // 旧版本目录无写列时按空装载（D39）
	}

	t2Payload, err := decodeTable(payloads[t2File], "t2")
	if err != nil {
		return nil, fmt.Errorf("%s: %w", t2File, err)
	}
	t.t2 = make(map[string]map[int]RecomputeCell, len(t2Payload))
	for _, mode := range []string{recomputeModePrefillOnly, recomputeModeMixed} {
		raw, ok := t2Payload[mode]
		if !ok {
			return nil, fmt.Errorf("%s 缺口径 %s（D27）", t2File, mode)
		}
		var cells map[int]RecomputeCell
		if err := decodeInto(raw, &cells); err != nil || len(cells) == 0 {
			return nil, fmt.Errorf("%s 口径 %s 无有效长度档（D27）", t2File, mode)
		}
		t.t2[mode] = cells
	}

	if err := decodeInto(payloads[t3File]["t3_forward"], &t.t3Forward); err != nil || len(t.t3Forward) == 0 {
		return nil, fmt.Errorf("%s t3_forward 无效（D28）", t3File)
	}
	if err := decodeInto(payloads[t3File]["t3_reverse"], &t.t3Reverse); err != nil || len(t.t3Reverse) == 0 {
		return nil, fmt.Errorf("%s t3_reverse 无效（D28）", t3File)
	}
	if err := checkGridUniform(t.t3Forward, t3File+" t3_forward"); err != nil {
		return nil, err
	}
	if err := checkGridUniform(t.t3Reverse, t3File+" t3_reverse"); err != nil {
		return nil, err
	}
	// D94、R64：0 行存步时间不存增幅比值，不进增幅查询与插值，
	// 加载后从反向子表剔除，查询端只面对增幅行。
	delete(t.t3Reverse, t3BaselineRow)

	if err := decodeInto(payloads[t4File]["t4"], &t.t4); err != nil {
		return nil, fmt.Errorf("%s t4 无效（D28）: %w", t4File, err)
	}
	for _, key := range []string{t4LookupS, t4RPCS} {
		if _, ok := t.t4[key]; !ok {
			return nil, fmt.Errorf("%s 缺 %s（D28）", t4File, key)
		}
	}
	if err := decodeInto(payloads[tunedFile]["tuned"], &t.tuned); err != nil {
		return nil, fmt.Errorf("%s tuned 无效（D28）: %w", tunedFile, err)
	}
	for _, key := range []string{tunedHysteresis, tunedGatePct, tunedConcurrencyCap} {
		if _, ok := t.tuned[key]; !ok {
			return nil, fmt.Errorf("%s 缺 %s（D28）", tunedFile, key)
		}
	}
	return t, nil
}

// checkGridUniform 校验子表每行的列键集一致（D28 规则网格），查询取格不缺格。
func checkGridUniform(rows map[int]map[int]float64, what string) error {
	var want []int
	for _, cols := range rows {
		keys := sortedKeys(cols)
		if len(keys) == 0 {
			return fmt.Errorf("%s 存在空行（D28）", what)
		}
		if want == nil {
			want = keys
			continue
		}
		if !slices.Equal(want, keys) {
			return fmt.Errorf("%s 行列键集不同构（D28）", what)
		}
	}
	return nil
}

// minBlockImpliedBWRatio 是最小档直测与带宽拟合的自洽容差（D27）：按拟合 p25
// 带宽折算的最小档时间最多只能比实测快一倍，即实测隐含带宽不超过拟合带宽的
// 两倍。实测明显快于拟合说明两处不是同一条链路（典型是探针没走真实接收侧的
// 校验与拷贝），这种表会把块耗时估成微秒级，取回账估小两个数量级，装载期拒绝。
const minBlockImpliedBWRatio = 2.0

// parsePathFits 解析 T1 的路径行集合（D27），逐行校验最小档与带宽自洽。
func parsePathFits(raw any) (map[string]PathFit, error) {
	rows, ok := raw.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("不是 JSON 对象（D26）")
	}
	fits := make(map[string]PathFit, len(rows))
	for path, body := range rows {
		var fit PathFit
		if err := decodeInto(body, &fit); err != nil {
			return nil, fmt.Errorf("路径 %s 拟合参数无效: %w", path, err)
		}
		if err := checkPathFit(path, fit); err != nil {
			return nil, err
		}
		fits[path] = fit
	}
	return fits, nil
}

// checkPathFit 校验一行最小档直测与带宽拟合同源自洽（D27）：取值为正，且最小档
// 实测隐含带宽不超过拟合 p25 带宽的容差倍数；calibrate 侧写表用同一判据。
func checkPathFit(path string, fit PathFit) error {
	if fit.MinBlockMib <= 0 || fit.BandwidthGiBSP25 <= 0 {
		return fmt.Errorf("路径 %s 最小档字节或带宽非正，拒绝加载（D27）", path)
	}
	if fit.MinBlockSP25 <= 0 || fit.MinBlockSMedian <= 0 {
		return fmt.Errorf("路径 %s 最小档实测耗时非正，拒绝加载（D27）", path)
	}
	minBlockBytes := fit.MinBlockMib * float64(1<<20)
	implied := minBlockBytes / fit.MinBlockSP25
	limit := fit.BandwidthGiBSP25 * float64(giB) * minBlockImpliedBWRatio
	if implied > limit {
		return fmt.Errorf(
			"路径 %s 最小档实测与带宽拟合不自洽：%.3g MiB 实测 %.6fs 隐含 %.3f GiB/s，超过拟合 p25 带宽 %.3f GiB/s 的 %.0f 倍，两处不是同一条链路，拒绝加载（D27）",
			path, fit.MinBlockMib, fit.MinBlockSP25, implied/float64(giB),
			fit.BandwidthGiBSP25, minBlockImpliedBWRatio,
		)
	}
	return nil
}

// decodeTable 取 payload 下指定键的对象字段（D26 顶层结构）。
func decodeTable(payload any, key string) (map[string]any, error) {
	m, ok := payload.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%s 顶层不是 JSON 对象（D26）", key)
	}
	sub, ok := m[key].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("缺 %s 对象（D26）", key)
	}
	return sub, nil
}

func readJSON(path string) (map[string]any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("文件不可读: %s（D26、D29）", path)
	}
	var payload map[string]any
	if err := json.Unmarshal(data, &payload); err != nil {
		return nil, fmt.Errorf("文件不是合法 JSON 对象: %s（D26）", path)
	}
	return payload, nil
}

func sha256File(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("文件不可读: %s（D29）", path)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

// decodeInto 经 JSON 往返把松散结构收进目标类型（D26、D27 落盘形态）。
func decodeInto(v any, out any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

func strField(v any) string {
	s, _ := v.(string)
	return s
}
