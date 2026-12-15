package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Entry 是单个配置键的生效值与来源，/admin/config 端点与启动打点输出使用。
// Layer 记来源层（L0 代码缺省、L2 集群段 ConfigMap、L3 命令行 --set），Source
// 记来源文件或覆盖入口。
type Entry struct {
	Key    string `json:"key"`
	Value  any    `json:"value"`
	Layer  string `json:"layer"`
	Source string `json:"source"`
}

// 来源层与来源取值：配置文件经集群段 ConfigMap 注入属 L2，--set 覆盖属运行期
// L3，两处都未写入的键取代码缺省 L0。
const (
	layerDefault = "L0"
	layerFile    = "L2"
	layerSet     = "L3"

	sourceDefault = "代码缺省"
	sourceSet     = "--set"
)

// Config 是网关运行配置，字段口径见 D16、D21 与 D314。
type Config struct {
	Listen           string
	Upstreams        []string
	ProbeInterval    time.Duration
	ProbeThreshold   int
	ProbeTimeout     time.Duration
	ProbePath        string
	DrillEventsPath  string
	AuthTokenFile    string
	EngineAPIKeyFile string
}

type fileConfig struct {
	Listen    string           `yaml:"listen"`
	Upstreams []string         `yaml:"upstreams"`
	Probe     fileProbeConfig  `yaml:"probe"`
	Drill     fileDrillConfig  `yaml:"drill"`
	Auth      fileAuthConfig   `yaml:"auth"`
	Engine    fileEngineConfig `yaml:"engine"`
}

type fileAuthConfig struct {
	TokenFile string `yaml:"token_file"`
}

type fileEngineConfig struct {
	APIKeyFile string `yaml:"api_key_file"`
}

type fileDrillConfig struct {
	EventsPath string `yaml:"events_path"`
}

type fileProbeConfig struct {
	Interval  string `yaml:"interval"`
	Threshold *int   `yaml:"threshold"`
	Timeout   string `yaml:"timeout"`
	Path      string `yaml:"path"`
}

func defaults() Config {
	return Config{
		Listen:         ":9000",
		ProbeInterval:  time.Second,
		ProbeThreshold: 3,
		ProbeTimeout:   time.Second,
		ProbePath:      "/health",
	}
}

// Load 解析 YAML 配置文件并套用命令行覆盖，返回生效配置与每个键的来源条目，
// 全程不做网络访问（D16）。
func Load(path string, overrides []string) (Config, []Entry, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, nil, fmt.Errorf("read config: %w", err)
	}

	var fc fileConfig
	if err := yaml.Unmarshal(raw, &fc); err != nil {
		return Config{}, nil, fmt.Errorf("parse config: %w", err)
	}

	cfg := defaults()
	// fromFile 记配置文件写值的键，供来源条目区分文件层与代码缺省；--set
	// 覆盖的键在套用后单独收集，来源以后套用的层为准。
	fromFile := map[string]bool{}

	if fc.Listen != "" {
		cfg.Listen = fc.Listen
		fromFile["listen"] = true
	}
	if len(fc.Upstreams) > 0 {
		cfg.Upstreams = append([]string(nil), fc.Upstreams...)
		fromFile["upstreams"] = true
	}
	if fc.Probe.Interval != "" {
		d, err := time.ParseDuration(fc.Probe.Interval)
		if err != nil {
			return Config{}, nil, fmt.Errorf("parse probe.interval: %w", err)
		}
		cfg.ProbeInterval = d
		fromFile["probe.interval"] = true
	}
	if fc.Probe.Threshold != nil {
		cfg.ProbeThreshold = *fc.Probe.Threshold
		fromFile["probe.threshold"] = true
	}
	if fc.Probe.Timeout != "" {
		d, err := time.ParseDuration(fc.Probe.Timeout)
		if err != nil {
			return Config{}, nil, fmt.Errorf("parse probe.timeout: %w", err)
		}
		cfg.ProbeTimeout = d
		fromFile["probe.timeout"] = true
	}
	if fc.Probe.Path != "" {
		cfg.ProbePath = fc.Probe.Path
		fromFile["probe.path"] = true
	}
	if fc.Drill.EventsPath != "" {
		cfg.DrillEventsPath = fc.Drill.EventsPath
		fromFile["drill.events_path"] = true
	}
	if fc.Auth.TokenFile != "" {
		cfg.AuthTokenFile = fc.Auth.TokenFile
		fromFile["auth.token_file"] = true
	}
	if fc.Engine.APIKeyFile != "" {
		cfg.EngineAPIKeyFile = fc.Engine.APIKeyFile
		fromFile["engine.api_key_file"] = true
	}

	for _, ov := range overrides {
		if err := applyOverride(&cfg, ov); err != nil {
			return Config{}, nil, err
		}
	}
	setKeys := map[string]bool{}
	for _, ov := range overrides {
		if key, _, ok := strings.Cut(ov, "="); ok {
			setKeys[strings.TrimSpace(key)] = true
		}
	}

	if len(cfg.Upstreams) == 0 {
		return Config{}, nil, errors.New("upstreams is required")
	}
	if cfg.ProbeThreshold <= 0 {
		return Config{}, nil, errors.New("probe.threshold must be greater than 0")
	}
	if cfg.DrillEventsPath == "" {
		return Config{}, nil, errors.New("drill.events_path is required")
	}
	if cfg.AuthTokenFile == "" {
		return Config{}, nil, errors.New("auth.token_file is required")
	}
	if cfg.EngineAPIKeyFile == "" {
		return Config{}, nil, errors.New("engine.api_key_file is required")
	}

	return cfg, resolveEntries(cfg, fromFile, setKeys, path), nil
}

// resolveEntries 按固定键序构造来源条目：--set 覆盖的键记 L3，配置文件写值的
// 键记 L2 且来源文件为 --config 指向的路径，其余记 L0 代码缺省。
func resolveEntries(cfg Config, fromFile, setKeys map[string]bool, path string) []Entry {
	entry := func(key string, value any) Entry {
		switch {
		case setKeys[key]:
			return Entry{Key: key, Value: value, Layer: layerSet, Source: sourceSet}
		case fromFile[key]:
			return Entry{Key: key, Value: value, Layer: layerFile, Source: path}
		default:
			return Entry{Key: key, Value: value, Layer: layerDefault, Source: sourceDefault}
		}
	}
	return []Entry{
		entry("listen", cfg.Listen),
		entry("upstreams", cfg.Upstreams),
		entry("probe.interval", cfg.ProbeInterval.String()),
		entry("probe.threshold", cfg.ProbeThreshold),
		entry("probe.timeout", cfg.ProbeTimeout.String()),
		entry("probe.path", cfg.ProbePath),
		entry("drill.events_path", cfg.DrillEventsPath),
		entry("auth.token_file", cfg.AuthTokenFile),
		entry("engine.api_key_file", cfg.EngineAPIKeyFile),
	}
}

// Compact 把来源条目压成 key=value 空格连接的紧凑串，启动打点输出使用；Secret
// 类值由条目构造方负责脱敏。
func Compact(entries []Entry) string {
	parts := make([]string, 0, len(entries))
	for _, e := range entries {
		parts = append(parts, e.Key+"="+compactValue(e.Value))
	}
	return strings.Join(parts, " ")
}

func compactValue(v any) string {
	switch t := v.(type) {
	case []string:
		return strings.Join(t, ",")
	default:
		return fmt.Sprint(t)
	}
}

func applyOverride(cfg *Config, raw string) error {
	key, value, ok := strings.Cut(raw, "=")
	if !ok {
		return fmt.Errorf("invalid override %q: want key=value", raw)
	}
	key = strings.TrimSpace(key)
	value = strings.TrimSpace(value)

	switch key {
	case "listen":
		cfg.Listen = value
	case "upstreams":
		parts := strings.Split(value, ",")
		nodes := make([]string, 0, len(parts))
		for _, part := range parts {
			part = strings.TrimSpace(part)
			if part != "" {
				nodes = append(nodes, part)
			}
		}
		cfg.Upstreams = nodes
	case "probe.interval":
		d, err := time.ParseDuration(value)
		if err != nil {
			return fmt.Errorf("parse probe.interval: %w", err)
		}
		cfg.ProbeInterval = d
	case "probe.threshold":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse probe.threshold: %w", err)
		}
		cfg.ProbeThreshold = n
	case "probe.timeout":
		d, err := time.ParseDuration(value)
		if err != nil {
			return fmt.Errorf("parse probe.timeout: %w", err)
		}
		cfg.ProbeTimeout = d
	case "probe.path":
		cfg.ProbePath = value
	case "drill.events_path":
		cfg.DrillEventsPath = value
	case "auth.token_file":
		cfg.AuthTokenFile = value
	case "engine.api_key_file":
		cfg.EngineAPIKeyFile = value
	default:
		return fmt.Errorf("unknown override key %q", key)
	}

	return nil
}
