package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/TheWor1d877/KVFerry/storage/internal/event"
)

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "storage.yaml")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

const baseRequired = `
node_id: node-1
decision_endpoint: "localhost:9200"
data_dir: /tmp/kvferry-data
capacity_bytes: 1073741824
engine_endpoint: "localhost:9300"
`

// fullRequired 是合法本地角色配置：用入口地址下沉与回源，不建环（D281）。
const fullRequired = baseRequired + `
role: local
remote_entry:
  - "127.0.0.1:9100"
`

// remoteRequired 是合法远端角色配置：members 含本机，副本数与最少确认数在范围内。
const remoteRequired = baseRequired + `
role: remote
members:
  - "node-1:9100"
  - "node-2:9100"
replication_factor: 2
min_ack: 1
`

func TestDefaults(t *testing.T) {
	cfg, err := Load(writeConfig(t, fullRequired))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Listen != ":9100" {
		t.Errorf("listen = %q, want :9100", cfg.Listen)
	}
	if cfg.ReadCacheBytes != 64<<30 {
		t.Errorf("read_cache_bytes = %d, want %d", cfg.ReadCacheBytes, int64(64<<30))
	}
	if cfg.NVMEWatermarkPct != 90 {
		t.Errorf("nvme_watermark_pct = %d, want 90", cfg.NVMEWatermarkPct)
	}
	if cfg.HeartbeatIntervalS != 30 {
		t.Errorf("heartbeat_interval_s = %d, want 30", cfg.HeartbeatIntervalS)
	}
	if cfg.DownAfterS != 30 {
		t.Errorf("down_after_s = %d, want 30", cfg.DownAfterS)
	}
	// save_rate_ratio 未配置取 0 限速关闭（D253），写入按盘能力执行。
	if cfg.SaveRateRatio != 0 {
		t.Errorf("save_rate_ratio = %v, want 0 (limiter off)", cfg.SaveRateRatio)
	}
	// 段 pin 超期宽限缺省 30s（D254）。
	if cfg.PinGracePeriod != DefaultPinGracePeriod {
		t.Errorf("pin_grace_period = %s, want %s", cfg.PinGracePeriod, DefaultPinGracePeriod)
	}
	if cfg.PinQuotaBytes != 0 {
		t.Errorf("pin_quota_bytes = %d, want 0", cfg.PinQuotaBytes)
	}
	if cfg.PinTTLS != 86400 {
		t.Errorf("pin_ttl_s = %d, want 86400", cfg.PinTTLS)
	}
	// block_ttl_s 未配置取 0，TTL 释放关闭（D278）。
	if cfg.BlockTTLS != 0 {
		t.Errorf("block_ttl_s = %d, want 0 (disabled)", cfg.BlockTTLS)
	}
	if cfg.ManifestShardBlocks != 4096 {
		t.Errorf("manifest_shard_blocks = %d, want 4096", cfg.ManifestShardBlocks)
	}
	if cfg.Role != RoleLocal {
		t.Errorf("role = %q, want %q", cfg.Role, RoleLocal)
	}
	if len(cfg.RemoteEntry) != 1 || cfg.RemoteEntry[0] != "127.0.0.1:9100" {
		t.Errorf("remote_entry = %v, want one entry", cfg.RemoteEntry)
	}
	if len(cfg.Members) != 0 {
		t.Errorf("members = %v, want empty", cfg.Members)
	}
	// replication_factor 与 min_ack 未配置取 1（D281）。
	if cfg.ReplicationFactor != 1 {
		t.Errorf("replication_factor = %d, want 1", cfg.ReplicationFactor)
	}
	if cfg.MinAck != 1 {
		t.Errorf("min_ack = %d, want 1", cfg.MinAck)
	}
	if cfg.RPCMaxMessageMB != 10 {
		t.Errorf("rpc_max_message_mb = %d, want 10", cfg.RPCMaxMessageMB)
	}
	if cfg.AuditIntervalS != 3600 {
		t.Errorf("audit_interval_s = %d, want 3600", cfg.AuditIntervalS)
	}
	if cfg.AuditSamplePct != 1 {
		t.Errorf("audit_sample_pct = %d, want 1", cfg.AuditSamplePct)
	}
	if cfg.AuditMaxMbps != 128 {
		t.Errorf("audit_max_mbps = %d, want 128", cfg.AuditMaxMbps)
	}
	if cfg.TransferListen != ":9101" {
		t.Errorf("transfer_listen = %q, want :9101", cfg.TransferListen)
	}
	if cfg.RateLimitMbps != 0 {
		t.Errorf("rate_limit_mbps = %d, want 0 (disabled)", cfg.RateLimitMbps)
	}
	if cfg.EventBufferCapacity != DefaultEventBufferCapacity {
		t.Errorf("event_buffer_capacity = %d, want %d", cfg.EventBufferCapacity, DefaultEventBufferCapacity)
	}
	if cfg.RDMAStagingPinPct != 50 {
		t.Errorf("rdma_staging_pin_pct = %d, want 50", cfg.RDMAStagingPinPct)
	}
	if cfg.RDMAQPCount != DefaultRDMAQPCount {
		t.Errorf("rdma_qp_count = %d, want %d", cfg.RDMAQPCount, DefaultRDMAQPCount)
	}
	if cfg.RDMACQPollBatch != DefaultRDMACQPollBatch {
		t.Errorf("rdma_cq_poll_batch = %d, want %d", cfg.RDMACQPollBatch, DefaultRDMACQPollBatch)
	}
	if cfg.RDMAStripeThresholdMIB != DefaultRDMAStripeThresholdMIB {
		t.Errorf("rdma_stripe_threshold_mib = %d, want %d", cfg.RDMAStripeThresholdMIB, DefaultRDMAStripeThresholdMIB)
	}
	if cfg.RDMAHBMPoolMIB != DefaultRDMAHBMPoolMIB {
		t.Errorf("rdma_hbm_pool_mib = %d, want %d", cfg.RDMAHBMPoolMIB, DefaultRDMAHBMPoolMIB)
	}
	if cfg.ProbeMode != DefaultProbeMode {
		t.Errorf("probe_mode = %q, want %q", cfg.ProbeMode, DefaultProbeMode)
	}
	if cfg.ProbeIntervalS != DefaultProbeIntervalS {
		t.Errorf("probe_interval_s = %d, want %d", cfg.ProbeIntervalS, DefaultProbeIntervalS)
	}
	if cfg.ProbeFailThreshold != DefaultProbeFailThreshold {
		t.Errorf("probe_fail_threshold = %d, want %d", cfg.ProbeFailThreshold, DefaultProbeFailThreshold)
	}
	if cfg.ProbeSuccessThreshold != DefaultProbeSuccessThreshold {
		t.Errorf("probe_success_threshold = %d, want %d", cfg.ProbeSuccessThreshold, DefaultProbeSuccessThreshold)
	}
	if DefaultEventBufferCapacity != event.DefaultCapacity {
		t.Errorf("DefaultEventBufferCapacity = %d, want %d to match event.DefaultCapacity (D171)", DefaultEventBufferCapacity, event.DefaultCapacity)
	}
}

// TestBlockTTLSExplicitAndInvalid 覆盖 block_ttl_s（D278）：显式正值生效，
// 负值在 Load 阶段按键名报错。
func TestBlockTTLSExplicitAndInvalid(t *testing.T) {
	cfg, err := Load(writeConfig(t, fullRequired+"\nblock_ttl_s: 120\n"))
	if err != nil {
		t.Fatalf("load explicit: %v", err)
	}
	if cfg.BlockTTLS != 120 {
		t.Errorf("block_ttl_s = %d, want 120", cfg.BlockTTLS)
	}

	_, err = Load(writeConfig(t, fullRequired+"\nblock_ttl_s: -1\n"))
	if err == nil {
		t.Fatal("negative block_ttl_s must be rejected")
	}
	if !strings.Contains(err.Error(), "block_ttl_s") {
		t.Errorf("error %q should name block_ttl_s", err)
	}
}

// TestRoleRemoteValid 覆盖合法远端角色（D281）：成员、副本数与最少确认数生效。
func TestRoleRemoteValid(t *testing.T) {
	cfg, err := Load(writeConfig(t, remoteRequired))
	if err != nil {
		t.Fatalf("load remote: %v", err)
	}
	if cfg.Role != RoleRemote {
		t.Errorf("role = %q, want %q", cfg.Role, RoleRemote)
	}
	if len(cfg.Members) != 2 {
		t.Errorf("members = %v, want 2", cfg.Members)
	}
	if cfg.ReplicationFactor != 2 || cfg.MinAck != 1 {
		t.Errorf("replication_factor/min_ack = %d/%d, want 2/1", cfg.ReplicationFactor, cfg.MinAck)
	}
}

// TestRoleViolations 覆盖角色配置的全部违规类别（D281）：每类均拒绝，且本地与远端
// 的多项违并在一次错误里全部列出。
func TestRoleViolations(t *testing.T) {
	for _, tc := range []struct {
		name    string
		content string
		wants   []string
	}{
		{
			name:    "missing role",
			content: baseRequired,
			wants:   []string{"role must be"},
		},
		{
			name:    "unknown role",
			content: baseRequired + "\nrole: bogus\n",
			wants:   []string{"role must be"},
		},
		{
			name:    "local with members",
			content: fullRequired + "\nmembers:\n  - \"node-1:9100\"\n",
			wants:   []string{"members is not allowed"},
		},
		{
			name:    "local with replication_factor",
			content: fullRequired + "\nreplication_factor: 1\n",
			wants:   []string{"replication_factor is not allowed"},
		},
		{
			name:    "local with min_ack",
			content: fullRequired + "\nmin_ack: 1\n",
			wants:   []string{"min_ack is not allowed"},
		},
		{
			name: "local lists all violations",
			content: baseRequired + `
role: local
remote_entry: []
members: []
replication_factor: 1
min_ack: 1
`,
			wants: []string{
				"members is not allowed",
				"replication_factor is not allowed",
				"min_ack is not allowed",
				"remote_entry must list 1 to 2",
			},
		},
		{
			name:    "local with too many entries",
			content: baseRequired + "\nrole: local\nremote_entry: [\"a:9100\", \"b:9100\", \"c:9100\"]\n",
			wants:   []string{"remote_entry must list 1 to 2"},
		},
		{
			name:    "remote with remote_entry",
			content: remoteRequired + "\nremote_entry: [\"a:9100\"]\n",
			wants:   []string{"remote_entry is not allowed"},
		},
		{
			name:    "remote with empty members",
			content: baseRequired + "\nrole: remote\nmembers: []\n",
			wants:   []string{"members must not be empty"},
		},
		{
			name: "remote with duplicate member",
			content: baseRequired + `
role: remote
members:
  - "node-1:9100"
  - "node-1:9100"
`,
			wants: []string{"duplicate entry"},
		},
		{
			name: "remote without self",
			content: baseRequired + `
role: remote
members:
  - "node-9:9100"
  - "node-8:9100"
`,
			wants: []string{"must contain this node"},
		},
		{
			name: "remote replication_factor out of range",
			content: baseRequired + `
role: remote
members:
  - "node-1:9100"
  - "node-2:9100"
replication_factor: 3
`,
			wants: []string{"replication_factor must be in [1, 2]"},
		},
		{
			name: "remote min_ack out of range",
			content: baseRequired + `
role: remote
members:
  - "node-1:9100"
  - "node-2:9100"
replication_factor: 2
min_ack: 3
`,
			wants: []string{"min_ack must be in [1, 2]"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(writeConfig(t, tc.content))
			if err == nil {
				t.Fatalf("config should be rejected")
			}
			for _, want := range tc.wants {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q should contain %q", err.Error(), want)
				}
			}
		})
	}
}

// TestRDMAChannelKeysExplicitAndInvalid 覆盖 RDMA 数据通道四个配置键（D60）：
// 显式取值生效；三个数值键的正整数约束拒绝 0 与负值；显存池容量非负、0 表示
// 未配置，消费方为取回组件（R119）。
func TestRDMAChannelKeysExplicitAndInvalid(t *testing.T) {
	content := fullRequired + "\nrdma_qp_count: 4\nrdma_cq_poll_batch: 16\n" +
		"rdma_stripe_threshold_mib: 8\nrdma_hbm_pool_mib: 128\n"
	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.RDMAQPCount != 4 {
		t.Errorf("rdma_qp_count = %d, want 4", cfg.RDMAQPCount)
	}
	if cfg.RDMACQPollBatch != 16 {
		t.Errorf("rdma_cq_poll_batch = %d, want 16", cfg.RDMACQPollBatch)
	}
	if cfg.RDMAStripeThresholdMIB != 8 {
		t.Errorf("rdma_stripe_threshold_mib = %d, want 8", cfg.RDMAStripeThresholdMIB)
	}
	if cfg.RDMAHBMPoolMIB != 128 {
		t.Errorf("rdma_hbm_pool_mib = %d, want 128", cfg.RDMAHBMPoolMIB)
	}

	cases := []struct {
		key   string
		value string
	}{
		{"rdma_qp_count", "0"},
		{"rdma_qp_count", "-2"},
		{"rdma_cq_poll_batch", "0"},
		{"rdma_cq_poll_batch", "-1"},
		{"rdma_stripe_threshold_mib", "0"},
		{"rdma_stripe_threshold_mib", "-64"},
		{"rdma_hbm_pool_mib", "-1"},
	}
	for _, tc := range cases {
		line := "\n" + tc.key + ": " + tc.value + "\n"
		_, err := Load(writeConfig(t, fullRequired+line))
		if err == nil {
			t.Errorf("%s %s should be rejected", tc.key, tc.value)
		} else if !strings.Contains(err.Error(), tc.key) {
			t.Errorf("error %q should mention %s", err.Error(), tc.key)
		}
	}
}

// TestRDMAStagingPinPctExplicitAndInvalid 覆盖暂存比例键（D182）：显式取值生效，
// 越界值拒绝，不静默兜底。
func TestRDMAStagingPinPctExplicitAndInvalid(t *testing.T) {
	cfg, err := Load(writeConfig(t, fullRequired+"\nrdma_staging_pin_pct: 30\n"))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.RDMAStagingPinPct != 30 {
		t.Errorf("rdma_staging_pin_pct = %d, want 30", cfg.RDMAStagingPinPct)
	}
	for _, value := range []string{"-1", "101"} {
		_, err := Load(writeConfig(t, fullRequired+"\nrdma_staging_pin_pct: "+value+"\n"))
		if err == nil {
			t.Errorf("rdma_staging_pin_pct %s should be rejected", value)
		} else if !strings.Contains(err.Error(), "rdma_staging_pin_pct") {
			t.Errorf("error %q should mention rdma_staging_pin_pct", err.Error())
		}
	}
}

// TestEventBufferCapacityExplicitAndInvalid 覆盖事件环形缓冲容量键（D171）：
// 显式取值生效，0 与负值非法拒绝，不静默兜底。
func TestEventBufferCapacityExplicitAndInvalid(t *testing.T) {
	content := fullRequired + "\nevent_buffer_capacity: 32768\n"
	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.EventBufferCapacity != 32768 {
		t.Errorf("event_buffer_capacity = %d, want 32768", cfg.EventBufferCapacity)
	}
	for _, value := range []string{"0", "-1"} {
		bad := fullRequired + "\nevent_buffer_capacity: " + value + "\n"
		_, err = Load(writeConfig(t, bad))
		if err == nil {
			t.Errorf("event_buffer_capacity %s should be rejected", value)
		} else if !strings.Contains(err.Error(), "event_buffer_capacity") {
			t.Errorf("error %q should mention event_buffer_capacity", err.Error())
		}
	}
}

// TestProbeKeysExplicitAndInvalid 覆盖盘探测四项键（D190）：显式取值生效，方式
// 取值越界与周期、阈值的 0 与负值拒绝，不静默兜底。
func TestProbeKeysExplicitAndInvalid(t *testing.T) {
	content := fullRequired + "\nprobe_mode: stat\nprobe_interval_s: 60\nprobe_fail_threshold: 5\nprobe_success_threshold: 2\n"
	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.ProbeMode != "stat" {
		t.Errorf("probe_mode = %q, want stat", cfg.ProbeMode)
	}
	if cfg.ProbeIntervalS != 60 {
		t.Errorf("probe_interval_s = %d, want 60", cfg.ProbeIntervalS)
	}
	if cfg.ProbeFailThreshold != 5 {
		t.Errorf("probe_fail_threshold = %d, want 5", cfg.ProbeFailThreshold)
	}
	if cfg.ProbeSuccessThreshold != 2 {
		t.Errorf("probe_success_threshold = %d, want 2", cfg.ProbeSuccessThreshold)
	}
	for _, bad := range []string{
		"probe_mode: udp",
		"probe_interval_s: 0",
		"probe_interval_s: -1",
		"probe_fail_threshold: 0",
		"probe_fail_threshold: -3",
		"probe_success_threshold: 0",
		"probe_success_threshold: -3",
	} {
		_, err := Load(writeConfig(t, fullRequired+"\n"+bad+"\n"))
		if err == nil {
			t.Errorf("config with %q should be rejected", bad)
		}
	}
}

func TestMissingRequired(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    []string
	}{
		{
			name:    "all missing",
			content: "listen: :9100\n",
			want:    []string{"node_id", "decision_endpoint", "data_dir", "capacity_bytes", "engine_endpoint"},
		},
		{
			name:    "node_id missing",
			content: "decision_endpoint: d\ndata_dir: /tmp\ncapacity_bytes: 1\nengine_endpoint: e\n",
			want:    []string{"node_id"},
		},
		{
			name:    "capacity_bytes missing",
			content: "node_id: n\ndecision_endpoint: d\ndata_dir: /tmp\nengine_endpoint: e\n",
			want:    []string{"capacity_bytes"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Load(writeConfig(t, tt.content))
			if err == nil {
				t.Fatal("load should fail")
			}
			for _, key := range tt.want {
				if !strings.Contains(err.Error(), key) {
					t.Errorf("error %q should contain missing key %q", err.Error(), key)
				}
			}
		})
	}
}

func TestSaveRateRatioOutOfRange(t *testing.T) {
	for _, ratio := range []string{"-0.1", "1.1"} {
		content := fullRequired + "\nsave_rate_ratio: " + ratio + "\n"
		_, err := Load(writeConfig(t, content))
		if err == nil {
			t.Errorf("save_rate_ratio %s should be rejected", ratio)
		} else if !strings.Contains(err.Error(), "save_rate_ratio") {
			t.Errorf("error %q should mention save_rate_ratio", err.Error())
		}
	}
}

func TestTransferPathDefaultsToTCP(t *testing.T) {
	cfg, err := Load(writeConfig(t, fullRequired))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.TransferPath != "tcp" {
		t.Errorf("transfer_path = %q, want tcp", cfg.TransferPath)
	}
}

func TestTransferPathExplicitRDMA(t *testing.T) {
	content := fullRequired + "\ntransfer_path: rdma\n"
	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.TransferPath != "rdma" {
		t.Errorf("transfer_path = %q, want rdma", cfg.TransferPath)
	}
}

func TestTransferPathRejectsUnknown(t *testing.T) {
	for _, path := range []string{"udp", "TCP", "rdma ", "infiniband"} {
		content := fullRequired + "\ntransfer_path: \"" + path + "\"\n"
		_, err := Load(writeConfig(t, content))
		if err == nil {
			t.Errorf("transfer_path %q should be rejected", path)
		} else if !strings.Contains(err.Error(), "transfer_path") {
			t.Errorf("error %q should mention transfer_path", err.Error())
		}
	}
}

func TestReadCacheBytesZero(t *testing.T) {
	content := fullRequired + "\nread_cache_bytes: 0\n"
	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.ReadCacheBytes != 0 {
		t.Errorf("read_cache_bytes = %d, want 0 (explicit zero disables cache)", cfg.ReadCacheBytes)
	}
}
func TestTransferListenExplicit(t *testing.T) {
	// 双实例演练时 gRPC 与数据通道各占一个端口，两个进程配置互不冲突。
	content := fullRequired + "\ntransfer_listen: 127.0.0.1:9201\n"
	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.TransferListen != "127.0.0.1:9201" {
		t.Errorf("transfer_listen = %q, want 127.0.0.1:9201", cfg.TransferListen)
	}
}

func TestRateLimitMbpsExplicitAndNegative(t *testing.T) {
	content := fullRequired + "\nrate_limit_mbps: 200\n"
	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.RateLimitMbps != 200 {
		t.Errorf("rate_limit_mbps = %d, want 200", cfg.RateLimitMbps)
	}

	negative := fullRequired + "\nrate_limit_mbps: -1\n"
	_, err = Load(writeConfig(t, negative))
	if err == nil {
		t.Error("negative rate_limit_mbps should be rejected")
	} else if !strings.Contains(err.Error(), "rate_limit_mbps") {
		t.Errorf("error %q should mention rate_limit_mbps", err.Error())
	}
}

// TestLoadT1WriteBandwidth 覆盖 T1 产物写方向 p25 装载（D253、D39）：t1_write 列组
// nvme-write 行的 bandwidth_gib_s_p25 可读，缺文件与缺行按错误返回。
func TestLoadT1WriteBandwidth(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "t1_fetch.json")
	body := `{"t1_write": {"nvme-write": {"bandwidth_gib_s_p25": 0.65, "fixed_cost_s_p25": 0.001}}}`
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("write t1 fixture: %v", err)
	}
	p25, err := LoadT1WriteBandwidth(path)
	if err != nil {
		t.Fatalf("load t1 write bandwidth: %v", err)
	}
	if p25 != 0.65 {
		t.Errorf("p25 = %v, want 0.65", p25)
	}
	if _, err := LoadT1WriteBandwidth(filepath.Join(dir, "missing.json")); err == nil {
		t.Error("missing t1 file accepted, want error")
	}
	noRow := filepath.Join(dir, "no-row.json")
	if err := os.WriteFile(noRow, []byte(`{"t1_write": {}}`), 0o644); err != nil {
		t.Fatalf("write no-row fixture: %v", err)
	}
	if _, err := LoadT1WriteBandwidth(noRow); err == nil {
		t.Error("t1 table without nvme-write row accepted, want error")
	}
}

// TestSaveRateMbps 覆盖写方向 p25 与比例的限速速率折算（D253）：GiB/s 按二进制
// 进制换算 Mbps 后乘比例四舍五入，比例关闭折算为 0。
func TestSaveRateMbps(t *testing.T) {
	// 0.65 GiB/s × 0.5 = 0.325 GiB/s ≈ 2791.73 Mbps，四舍五入取 2792。
	if got := SaveRateMbps(0.65, 0.5); got != 2792 {
		t.Errorf("SaveRateMbps(0.65, 0.5) = %d, want 2792", got)
	}
	if got := SaveRateMbps(0.65, 0); got != 0 {
		t.Errorf("SaveRateMbps with closed ratio = %d, want 0", got)
	}
}

func TestSecurityDefaults(t *testing.T) {
	cfg, err := Load(writeConfig(t, fullRequired))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.AuthRequired {
		t.Error("auth_required default = true, want false")
	}
	if len(cfg.AuthTokens) != 0 {
		t.Errorf("auth_tokens default = %v, want empty", cfg.AuthTokens)
	}
	if len(cfg.TenantQuotas) != 0 {
		t.Errorf("tenant_quotas default = %v, want empty", cfg.TenantQuotas)
	}
	if cfg.TLSCertFile != "" || cfg.TLSKeyFile != "" || cfg.TLSCAFile != "" {
		t.Errorf("tls defaults = %q %q %q, want empty", cfg.TLSCertFile, cfg.TLSKeyFile, cfg.TLSCAFile)
	}
}

func TestTLSFilesMustBeConfiguredTogether(t *testing.T) {
	for _, tc := range []struct {
		name    string
		extra   string
		missing []string
	}{
		{"cert only", "tls_cert_file: /tmp/server.crt\n", []string{"tls_key_file", "tls_ca_file"}},
		{"cert and key", "tls_cert_file: /tmp/server.crt\ntls_key_file: /tmp/server.key\n", []string{"tls_ca_file"}},
		{"key only", "tls_key_file: /tmp/server.key\n", []string{"tls_cert_file", "tls_ca_file"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(writeConfig(t, fullRequired+tc.extra))
			if err == nil {
				t.Fatal("partial tls config accepted, want error")
			}
			for _, key := range tc.missing {
				if !strings.Contains(err.Error(), key) {
					t.Errorf("error %q does not name missing key %s", err, key)
				}
			}
		})
	}
}

// TestTLSClientFiles 覆盖独立客户端证书配置（D283）：两项同配或全空，单配
// 报错；独立客户端证书要求 tls_ca_file；成对配置正常装载。
func TestTLSClientFiles(t *testing.T) {
	for _, tc := range []struct {
		name  string
		extra string
		want  string
	}{
		{"cert only", "tls_client_cert_file: /tmp/client.crt\n", "tls_client_key_file"},
		{"key only", "tls_client_key_file: /tmp/client.key\n", "tls_client_cert_file"},
		{"missing ca", "tls_client_cert_file: /tmp/client.crt\ntls_client_key_file: /tmp/client.key\n", "tls_ca_file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(writeConfig(t, fullRequired+tc.extra))
			if err == nil {
				t.Fatal("partial client tls config accepted, want error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q does not name %s", err, tc.want)
			}
		})
	}

	cfg, err := Load(writeConfig(t, fullRequired+`
tls_cert_file: /tmp/server.crt
tls_key_file: /tmp/server.key
tls_ca_file: /tmp/ca.crt
tls_client_cert_file: /tmp/client.crt
tls_client_key_file: /tmp/client.key
`))
	if err != nil {
		t.Fatalf("load with client certificate: %v", err)
	}
	if cfg.TLSClientCertFile != "/tmp/client.crt" || cfg.TLSClientKeyFile != "/tmp/client.key" {
		t.Errorf("client tls = %q %q, want configured paths", cfg.TLSClientCertFile, cfg.TLSClientKeyFile)
	}
}

func TestAuthTokensInlineAndFile(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "tokens.yaml")
	if err := os.WriteFile(tokenFile, []byte("file-token: tenant-b\n"), 0o644); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	cfg, err := Load(writeConfig(t, fullRequired+`
auth_required: true
auth_tokens:
  inline-token: tenant-a
auth_tokens_file: `+tokenFile+"\n"))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !cfg.AuthRequired {
		t.Error("auth_required = false, want true")
	}
	want := map[string]string{"inline-token": "tenant-a", "file-token": "tenant-b"}
	if len(cfg.AuthTokens) != len(want) {
		t.Fatalf("auth_tokens = %v, want %v", cfg.AuthTokens, want)
	}
	for token, tenant := range want {
		if cfg.AuthTokens[token] != tenant {
			t.Errorf("auth_tokens[%q] = %q, want %q", token, cfg.AuthTokens[token], tenant)
		}
	}
}

func TestAuthTokensDuplicateAcrossInlineAndFile(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "tokens.yaml")
	if err := os.WriteFile(tokenFile, []byte("dup-token: tenant-b\n"), 0o644); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	_, err := Load(writeConfig(t, fullRequired+`
auth_tokens:
  dup-token: tenant-a
auth_tokens_file: `+tokenFile+"\n"))
	if err == nil {
		t.Fatal("duplicate token accepted, want error")
	}
	if !strings.Contains(err.Error(), "inline") {
		t.Errorf("error %q does not mention inline conflict", err)
	}
}

func TestAuthTokenEmptyValuesRejected(t *testing.T) {
	if _, err := Load(writeConfig(t, fullRequired+"auth_tokens:\n  \"\": tenant-a\n")); err == nil {
		t.Error("empty token accepted, want error")
	}
	if _, err := Load(writeConfig(t, fullRequired+"auth_tokens:\n  token-a: \"\"\n")); err == nil {
		t.Error("empty tenant accepted, want error")
	}
}

func TestAuthRequiredRequiresWhitelist(t *testing.T) {
	_, err := Load(writeConfig(t, fullRequired+"auth_required: true\n"))
	if err == nil {
		t.Fatal("auth_required without tokens accepted, want error")
	}
	if !strings.Contains(err.Error(), "auth_required") {
		t.Errorf("error %q does not mention auth_required", err)
	}
}

func TestAuthTokensMissingFileTolerance(t *testing.T) {
	// 可选 Secret 缺失时挂载为空目录（D283）：不校验时按空白名单启动。
	cfg, err := Load(writeConfig(t, fullRequired+"auth_tokens_file: /nonexistent/tokens.yaml\n"))
	if err != nil {
		t.Fatalf("missing token file without auth_required: %v", err)
	}
	if len(cfg.AuthTokens) != 0 {
		t.Errorf("auth_tokens = %v, want empty", cfg.AuthTokens)
	}
	// 开启校验后空白名单必须报错，缺文件同样报错。
	if _, err := Load(writeConfig(t, fullRequired+"auth_required: true\nauth_tokens_file: /nonexistent/tokens.yaml\n")); err == nil {
		t.Fatal("missing token file with auth_required accepted, want error")
	}
}

func TestTenantQuotas(t *testing.T) {
	cfg, err := Load(writeConfig(t, fullRequired+"tenant_quotas:\n  tenant-a: 1048576\n  tenant-b: 0\n"))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.TenantQuotas["tenant-a"] != 1048576 {
		t.Errorf("tenant_quotas[tenant-a] = %d, want 1048576", cfg.TenantQuotas["tenant-a"])
	}
	if _, ok := cfg.TenantQuotas["tenant-b"]; !ok {
		t.Error("tenant_quotas[tenant-b] missing")
	}
	if _, err := Load(writeConfig(t, fullRequired+"tenant_quotas:\n  tenant-a: -1\n")); err == nil {
		t.Error("negative tenant quota accepted, want error")
	}
	if _, err := Load(writeConfig(t, fullRequired+"tenant_quotas:\n  \"\": 1\n")); err == nil {
		t.Error("empty tenant quota key accepted, want error")
	}
}
