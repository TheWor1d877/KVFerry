package costtable

import (
	"fmt"
	"strconv"
)

// 环境变量键（D30、D32、D36）：九个配置键以 KVFERRY_ 前缀注入。
const (
	EnvCostTableRoot    = "KVFERRY_COST_TABLE_ROOT"    // 表库根目录，必填（D36）
	EnvCostTableVersion = "KVFERRY_COST_TABLE_VERSION" // 声明版本，未设置按 unknown（D30）

	EnvProbeIntervalS             = "KVFERRY_PROBE_INTERVAL_S"             // probe_interval_s（D32）
	EnvProbeBlockMib              = "KVFERRY_PROBE_BLOCK_MIB"              // probe_block_mib（D32）
	EnvDriftThresholdPct          = "KVFERRY_DRIFT_THRESHOLD_PCT"          // drift_threshold_pct（D32）
	EnvDriftTriggerConsecutive    = "KVFERRY_DRIFT_TRIGGER_CONSECUTIVE"    // drift_trigger_consecutive（D32）
	EnvDriftSampleMin             = "KVFERRY_DRIFT_SAMPLE_MIN"             // drift_sample_min（D32）
	EnvDriftWindowMinS            = "KVFERRY_DRIFT_WINDOW_MIN_S"           // drift_window_min_s（D32）
	EnvDriftWindowMaxS            = "KVFERRY_DRIFT_WINDOW_MAX_S"           // drift_window_max_s（D32）
	EnvOverheadAnomalyConsecutive = "KVFERRY_OVERHEAD_ANOMALY_CONSECUTIVE" // overhead_anomaly_consecutive（D32、D90）
	EnvOverheadAnomalyRatio       = "KVFERRY_OVERHEAD_ANOMALY_RATIO"       // overhead_anomaly_ratio（D32、D90）
)

// D32 九键缺省值。
const (
	defaultProbeIntervalS             = 30
	defaultProbeBlockMib              = 64
	defaultDriftThresholdPct          = 20
	defaultDriftTriggerConsecutive    = 3
	defaultDriftSampleMin             = 100
	defaultDriftWindowMinS            = 60
	defaultDriftWindowMaxS            = 1800
	defaultOverheadAnomalyConsecutive = 3
	defaultOverheadAnomalyRatio       = 5
)

// Config 是表库定位与 D32 九键的运行时取值：探针与被动统计消费漂移六键，
// 决策开销降级消费 overhead 两键（D32、D90）。
type Config struct {
	Root                       string  // 表库根目录（D36）
	DeclaredVersion            string  // 声明版本，unknown 表示未声明（D30）
	ProbeIntervalSec           int     // probe_interval_s（D32）
	ProbeBlockMib              int     // probe_block_mib（D32）
	DriftThresholdPct          float64 // drift_threshold_pct（D32）
	DriftTriggerConsecutive    int     // drift_trigger_consecutive（D32）
	DriftSampleMin             int     // drift_sample_min（D32）
	DriftWindowMinSec          int     // drift_window_min_s（D32）
	DriftWindowMaxSec          int     // drift_window_max_s（D32）
	OverheadAnomalyConsecutive int     // overhead_anomaly_consecutive（D32、D90）
	OverheadAnomalyRatio       float64 // overhead_anomaly_ratio（D32、D90）
}

// LoadConfig 读环境变量：未设置键填缺省值，已设置键逐键覆盖（D32）；已设值
// 非数字或非正数报错；表库根目录未设置报错（D36）；版本未设置按 unknown（D30）。
// getenv 注入取值函数，生产装配传 os.Getenv。
func LoadConfig(getenv func(string) string) (Config, error) {
	cfg := Config{
		Root:                       getenv(EnvCostTableRoot),
		DeclaredVersion:            versionUnknown,
		ProbeIntervalSec:           defaultProbeIntervalS,
		ProbeBlockMib:              defaultProbeBlockMib,
		DriftThresholdPct:          defaultDriftThresholdPct,
		DriftTriggerConsecutive:    defaultDriftTriggerConsecutive,
		DriftSampleMin:             defaultDriftSampleMin,
		DriftWindowMinSec:          defaultDriftWindowMinS,
		DriftWindowMaxSec:          defaultDriftWindowMaxS,
		OverheadAnomalyConsecutive: defaultOverheadAnomalyConsecutive,
		OverheadAnomalyRatio:       defaultOverheadAnomalyRatio,
	}
	if cfg.Root == "" {
		return Config{}, fmt.Errorf("%s 未设置（D36）", EnvCostTableRoot)
	}
	if v := getenv(EnvCostTableVersion); v != "" {
		cfg.DeclaredVersion = v // D30
	}
	intOverlays := []struct {
		key string
		dst *int
	}{
		{EnvProbeIntervalS, &cfg.ProbeIntervalSec},
		{EnvProbeBlockMib, &cfg.ProbeBlockMib},
		{EnvDriftTriggerConsecutive, &cfg.DriftTriggerConsecutive},
		{EnvDriftSampleMin, &cfg.DriftSampleMin},
		{EnvDriftWindowMinS, &cfg.DriftWindowMinSec},
		{EnvDriftWindowMaxS, &cfg.DriftWindowMaxSec},
		{EnvOverheadAnomalyConsecutive, &cfg.OverheadAnomalyConsecutive},
	}
	for _, o := range intOverlays {
		v, set, err := envInt(getenv, o.key)
		if err != nil {
			return Config{}, err
		}
		if set {
			*o.dst = v
		}
	}
	floatOverlays := []struct {
		key string
		dst *float64
	}{
		{EnvDriftThresholdPct, &cfg.DriftThresholdPct},
		{EnvOverheadAnomalyRatio, &cfg.OverheadAnomalyRatio},
	}
	for _, o := range floatOverlays {
		v, set, err := envFloat(getenv, o.key)
		if err != nil {
			return Config{}, err
		}
		if set {
			*o.dst = v
		}
	}
	return cfg, nil
}

// envInt 读整型环境变量：已设值非数字或非正数报错（D32）。
func envInt(getenv func(string) string, key string) (int, bool, error) {
	v := getenv(key)
	if v == "" {
		return 0, false, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 0, false, fmt.Errorf("%s=%q 不是正整数（D32）", key, v)
	}
	return n, true, nil
}

// envFloat 读浮点环境变量：已设值非数字或非正数报错（D32）。
func envFloat(getenv func(string) string, key string) (float64, bool, error) {
	v := getenv(key)
	if v == "" {
		return 0, false, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || f <= 0 {
		return 0, false, fmt.Errorf("%s=%q 不是正数（D32）", key, v)
	}
	return f, true, nil
}
