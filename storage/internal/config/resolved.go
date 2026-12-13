package config

import (
	"fmt"
	"sort"
	"strings"
	"time"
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

// 来源层与来源取值：配置文件与 spec 文件经集群段 ConfigMap 注入属 L2，--set
// 覆盖属运行期 L3，两处都未写入的键取代码缺省 L0。取值导出，装配方补充条目
// （spec-file 来源）时复用同一口径。
const (
	LayerDefault = "L0"
	LayerFile    = "L2"
	LayerSet     = "L3"

	SourceDefault = "代码缺省"
	SourceSet     = "--set"
)

// resolvedEntries 按 YAML 键名字母序构造全部配置键的来源条目：--set 覆盖的键
// 记 L3，配置文件写值的键记 L2 且来源文件为 --config 指向的路径，其余记 L0
// 代码缺省。auth_tokens 的值来自内联映射与 token 文件合并，内联未写而 token
// 文件配置时来源记 token 文件路径。remote_token 与 auth_tokens 是 Secret 类
// 值，值脱敏为 ***，auth_tokens 输出租户名单，token 原文不落输出。
func resolvedEntries(cfg Config, path string, present func(string) bool, overrideHit map[string]bool) []Entry {
	values := configValues(cfg)
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	entries := make([]Entry, 0, len(keys))
	for _, key := range keys {
		e := Entry{Key: key, Value: values[key], Layer: LayerDefault, Source: SourceDefault}
		switch {
		case overrideHit[key]:
			e.Layer, e.Source = LayerSet, SourceSet
		case present(key):
			e.Layer, e.Source = LayerFile, path
		}
		if key == "auth_tokens" && e.Layer == LayerFile && !present("auth_tokens") && cfg.AuthTokensFile != "" {
			e.Source = cfg.AuthTokensFile
		}
		entries = append(entries, e)
	}
	return entries
}

// configValues 给出 YAML 键名到生效值的映射：与 fileConfig 的键名一一对应，
// Secret 类值在构造处脱敏，auth_tokens 输出租户名单。
func configValues(cfg Config) map[string]any {
	tenants := make([]string, 0, len(cfg.AuthTokens))
	for _, tenant := range cfg.AuthTokens {
		tenants = append(tenants, tenant)
	}
	sort.Strings(tenants)
	return map[string]any{
		"audit_interval_s":          cfg.AuditIntervalS,
		"audit_max_mbps":            cfg.AuditMaxMbps,
		"audit_sample_pct":          cfg.AuditSamplePct,
		"auth_required":             cfg.AuthRequired,
		"auth_tokens":               tenants,
		"auth_tokens_file":          cfg.AuthTokensFile,
		"block_ttl_s":               cfg.BlockTTLS,
		"capacity_bytes":            cfg.CapacityBytes,
		"data_dir":                  cfg.DataDir,
		"decision_endpoint":         cfg.DecisionEndpoint,
		"direct_read_enabled":       cfg.DirectRead,

		"engine_endpoint":           cfg.EngineEndpoint,
		"event_buffer_capacity":     cfg.EventBufferCapacity,
		"heartbeat_interval_s":      cfg.HeartbeatIntervalS,
		"listen":                    cfg.Listen,
		"manifest_shard_blocks":     cfg.ManifestShardBlocks,
		"members":                   cfg.Members,
		"min_ack":                   cfg.MinAck,
		"node_id":                   cfg.NodeID,
		"nvme_watermark_pct":        cfg.NVMEWatermarkPct,
		"pin_grace_period":          cfg.PinGracePeriod.String(),
		"pin_quota_bytes":           cfg.PinQuotaBytes,
		"pin_ttl_s":                 cfg.PinTTLS,
		"probe_fail_threshold":      cfg.ProbeFailThreshold,
		"probe_interval_s":          cfg.ProbeIntervalS,
		"probe_mode":                cfg.ProbeMode,
		"probe_success_threshold":   cfg.ProbeSuccessThreshold,
		"rate_limit_mbps":           cfg.RateLimitMbps,
		"read_cache_bytes":          cfg.ReadCacheBytes,
		"remote_entry":              cfg.RemoteEntry,
		"remote_token":              maskSecret(cfg.RemoteToken),
		"replication_factor":        cfg.ReplicationFactor,
		"rdma_cq_poll_batch":        cfg.RDMACQPollBatch,
		"rdma_hbm_pool_mib":         cfg.RDMAHBMPoolMIB,
		"rdma_qp_count":             cfg.RDMAQPCount,
		"rdma_staging_pin_pct":      cfg.RDMAStagingPinPct,
		"rdma_stripe_threshold_mib": cfg.RDMAStripeThresholdMIB,
		"role":                      cfg.Role,
		"rpc_max_message_mb":        cfg.RPCMaxMessageMB,
		"save_rate_ratio":           cfg.SaveRateRatio,
		"t1_table_path":             cfg.T1TablePath,
		"tls_ca_file":               cfg.TLSCAFile,
		"tls_cert_file":             cfg.TLSCertFile,
		"tls_client_cert_file":      cfg.TLSClientCertFile,
		"tls_client_key_file":       cfg.TLSClientKeyFile,
		"tls_key_file":              cfg.TLSKeyFile,
		"transfer_listen":           cfg.TransferListen,
		"transfer_path":             cfg.TransferPath,
		"tenant_quotas":             cfg.TenantQuotas,
	}
}

// maskSecret 把 Secret 类值脱敏为 ***，空值保持空串。
func maskSecret(v string) string {
	if v == "" {
		return ""
	}
	return "***"
}

// Compact 把来源条目压成 key=value 空格连接的紧凑串，启动打点输出使用；Secret
// 类值已在条目构造处脱敏。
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
	case map[string]int64:
		keys := make([]string, 0, len(t))
		for key := range t {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		pairs := make([]string, 0, len(t))
		for _, key := range keys {
			pairs = append(pairs, fmt.Sprintf("%s:%d", key, t[key]))
		}
		return strings.Join(pairs, ",")
	case time.Duration:
		return t.String()
	default:
		return fmt.Sprint(v)
	}
}
