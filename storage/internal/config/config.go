package config

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// DefaultEventBufferCapacity 是事件环形缓冲容量的缺省值（D171）：与
// event.DefaultCapacity 同值，取值口径为正式跑最大单轮事件量乘安全系数。
const DefaultEventBufferCapacity = 65536

// DefaultRDMAStagingPinPct 是 RDMA 暂存占读缓存比例的缺省上限（D182）。
const DefaultRDMAStagingPinPct = 50

// Config 是存储节点运行配置，字段口径见 D42。
type Config struct {
	NodeID              string
	DecisionEndpoint    string
	DataDir             string
	CapacityBytes       int64
	EngineEndpoint      string
	Listen              string
	ReadCacheBytes      int64
	NVMEWatermarkPct    int
	HeartbeatIntervalS  int
	DownAfterS          int
	SaveRateRatio       float64
	PinQuotaBytes       int64
	PinTTLS             int64
	ManifestShardBlocks int
	RemoteNodes         []string
	RPCMaxMessageMB     int
	AuditIntervalS      int
	AuditSamplePct      int
	AuditMaxMbps        int
	// EventBufferCapacity 是事件环形缓冲容量（D171），条数口径；取值按正式跑
	// 最大单轮事件量乘安全系数，缺省 DefaultEventBufferCapacity。
	EventBufferCapacity int
	// TransferPath 是数据通道路径，取 tcp 或 rdma（D60）。RDMA 当前为空实现，
	// 开关只影响选择结果，不改 TCP 行为。
	TransferPath string
	// TransferListen 是数据通道监听地址，与 gRPC 监听分开（D57、D58）。双实例
	// 演练时两个进程各取不同端口，gRPC 与数据通道也各取不同端口。
	TransferListen string
	// RateLimitMbps 是数据帧令牌桶限速（D60），0 表示关闭；只作用于数据通道，
	// 控制面批量查询与完成事件不经过令牌桶。
	RateLimitMbps int
	// RDMAStagingPinPct 是 RDMA 暂存占读缓存容量的比例上限（D182），缺省 50。
	// 到达上限时 LookupBlocks 延迟回地址。
	RDMAStagingPinPct int
}

type fileConfig struct {
	NodeID              string   `yaml:"node_id"`
	DecisionEndpoint    string   `yaml:"decision_endpoint"`
	DataDir             string   `yaml:"data_dir"`
	CapacityBytes       *int64   `yaml:"capacity_bytes"`
	EngineEndpoint      string   `yaml:"engine_endpoint"`
	Listen              string   `yaml:"listen"`
	ReadCacheBytes      *int64   `yaml:"read_cache_bytes"`
	NVMEWatermarkPct    *int     `yaml:"nvme_watermark_pct"`
	HeartbeatIntervalS  *int     `yaml:"heartbeat_interval_s"`
	DownAfterS          *int     `yaml:"down_after_s"`
	SaveRateRatio       *float64 `yaml:"save_rate_ratio"`
	PinQuotaBytes       *int64   `yaml:"pin_quota_bytes"`
	PinTTLS             *int64   `yaml:"pin_ttl_s"`
	ManifestShardBlocks *int     `yaml:"manifest_shard_blocks"`
	RemoteNodes         []string `yaml:"remote_nodes"`
	RPCMaxMessageMB     *int     `yaml:"rpc_max_message_mb"`
	AuditIntervalS      *int     `yaml:"audit_interval_s"`
	AuditSamplePct      *int     `yaml:"audit_sample_pct"`
	AuditMaxMbps        *int     `yaml:"audit_max_mbps"`
	EventBufferCapacity *int     `yaml:"event_buffer_capacity"`
	// 空串表示未配置，缺省值由 defaults 补 tcp；与其余字符串键的用法一致。
	TransferPath string `yaml:"transfer_path"`
	// 空串表示未配置，缺省值由 defaults 补 :9101；数据通道监听与 gRPC 分开。
	TransferListen string `yaml:"transfer_listen"`
	RateLimitMbps  *int   `yaml:"rate_limit_mbps"`
	// 空值表示未配置，缺省值由 defaults 补 50；RDMA 暂存占读缓存比例上限（D182）。
	RDMAStagingPinPct *int `yaml:"rdma_staging_pin_pct"`
}

func defaults() Config {
	return Config{
		Listen:              ":9100",
		ReadCacheBytes:      64 << 30,
		NVMEWatermarkPct:    90,
		HeartbeatIntervalS:  30,
		DownAfterS:          30,
		SaveRateRatio:       0.5,
		PinQuotaBytes:       0,
		PinTTLS:             86400,
		ManifestShardBlocks: 4096,
		RemoteNodes:         []string{},
		RPCMaxMessageMB:     10,
		AuditIntervalS:      3600,
		AuditSamplePct:      1,
		AuditMaxMbps:        128,
		EventBufferCapacity: DefaultEventBufferCapacity,
		TransferPath:        "tcp",
		// 数据通道缺省监听与 gRPC 的 :9100 相邻，双实例各自改端口不冲突。
		TransferListen: ":9101",
		RateLimitMbps:  0,
		// RDMA 暂存缺省占读缓存一半，到达上限时延迟回地址（D182）。
		RDMAStagingPinPct: DefaultRDMAStagingPinPct,
	}
}

// Load 解析 YAML 配置文件，五项必填缺失时返回列出全部缺失键名的错误（D42）。
func Load(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}

	var fc fileConfig
	if err := yaml.Unmarshal(raw, &fc); err != nil {
		return Config{}, fmt.Errorf("parse config: %w", err)
	}

	cfg := defaults()

	if fc.NodeID != "" {
		cfg.NodeID = fc.NodeID
	}
	if fc.DecisionEndpoint != "" {
		cfg.DecisionEndpoint = fc.DecisionEndpoint
	}
	if fc.DataDir != "" {
		cfg.DataDir = fc.DataDir
	}
	if fc.CapacityBytes != nil {
		cfg.CapacityBytes = *fc.CapacityBytes
	}
	if fc.EngineEndpoint != "" {
		cfg.EngineEndpoint = fc.EngineEndpoint
	}
	if fc.Listen != "" {
		cfg.Listen = fc.Listen
	}
	if fc.ReadCacheBytes != nil {
		cfg.ReadCacheBytes = *fc.ReadCacheBytes
	}
	if fc.NVMEWatermarkPct != nil {
		cfg.NVMEWatermarkPct = *fc.NVMEWatermarkPct
	}
	if fc.HeartbeatIntervalS != nil {
		cfg.HeartbeatIntervalS = *fc.HeartbeatIntervalS
	}
	if fc.DownAfterS != nil {
		cfg.DownAfterS = *fc.DownAfterS
	}
	if fc.SaveRateRatio != nil {
		cfg.SaveRateRatio = *fc.SaveRateRatio
	}
	if fc.PinQuotaBytes != nil {
		cfg.PinQuotaBytes = *fc.PinQuotaBytes
	}
	if fc.PinTTLS != nil {
		cfg.PinTTLS = *fc.PinTTLS
	}
	if fc.ManifestShardBlocks != nil {
		cfg.ManifestShardBlocks = *fc.ManifestShardBlocks
	}
	if len(fc.RemoteNodes) > 0 {
		cfg.RemoteNodes = append([]string(nil), fc.RemoteNodes...)
	}
	if fc.RPCMaxMessageMB != nil {
		cfg.RPCMaxMessageMB = *fc.RPCMaxMessageMB
	}
	if fc.AuditIntervalS != nil {
		cfg.AuditIntervalS = *fc.AuditIntervalS
	}
	if fc.AuditSamplePct != nil {
		cfg.AuditSamplePct = *fc.AuditSamplePct
	}
	if fc.AuditMaxMbps != nil {
		cfg.AuditMaxMbps = *fc.AuditMaxMbps
	}
	if fc.EventBufferCapacity != nil {
		cfg.EventBufferCapacity = *fc.EventBufferCapacity
	}
	if fc.TransferPath != "" {
		cfg.TransferPath = fc.TransferPath
	}
	if fc.TransferListen != "" {
		cfg.TransferListen = fc.TransferListen
	}
	if fc.RateLimitMbps != nil {
		cfg.RateLimitMbps = *fc.RateLimitMbps
	}
	if fc.RDMAStagingPinPct != nil {
		cfg.RDMAStagingPinPct = *fc.RDMAStagingPinPct
	}

	var missing []string
	if cfg.NodeID == "" {
		missing = append(missing, "node_id")
	}
	if cfg.DecisionEndpoint == "" {
		missing = append(missing, "decision_endpoint")
	}
	if cfg.DataDir == "" {
		missing = append(missing, "data_dir")
	}
	if cfg.CapacityBytes <= 0 {
		missing = append(missing, "capacity_bytes")
	}
	if cfg.EngineEndpoint == "" {
		missing = append(missing, "engine_endpoint")
	}
	if len(missing) > 0 {
		return Config{}, fmt.Errorf("missing required config keys: %s", strings.Join(missing, ", "))
	}

	if cfg.SaveRateRatio < 0 || cfg.SaveRateRatio > 1 {
		return Config{}, fmt.Errorf("save_rate_ratio must be in [0, 1], got %v", cfg.SaveRateRatio)
	}

	// 取值只允许 tcp 或 rdma，不做大小写归一，避免配置里的笔误被悄悄接受（D60）。
	if cfg.TransferPath != "tcp" && cfg.TransferPath != "rdma" {
		return Config{}, fmt.Errorf("transfer_path must be tcp or rdma, got %q", cfg.TransferPath)
	}

	// 限速取非负整数，0 表示关闭；负值无意义，拒绝而不是按 0 处理（D60）。
	if cfg.RateLimitMbps < 0 {
		return Config{}, fmt.Errorf("rate_limit_mbps must be non-negative, got %d", cfg.RateLimitMbps)
	}

	// 事件环形缓冲容量必须为正整数（D171）：0 与负值无意义，显式配置非法值
	// 拒绝，不静默兜底。
	if cfg.EventBufferCapacity <= 0 {
		return Config{}, fmt.Errorf("event_buffer_capacity must be positive, got %d", cfg.EventBufferCapacity)
	}

	// 暂存比例取 [0, 100] 的百分数（D182）：越界拒绝，0 表示不允许暂存。
	if cfg.RDMAStagingPinPct < 0 || cfg.RDMAStagingPinPct > 100 {
		return Config{}, fmt.Errorf("rdma_staging_pin_pct must be in [0, 100], got %d", cfg.RDMAStagingPinPct)
	}

	return cfg, nil
}
