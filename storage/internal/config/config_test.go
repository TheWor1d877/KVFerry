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

// fullRequiredNoAuth 是合法本地角色配置：用入口地址下沉与回源，不建环（D281），
// 不写鉴权键，供鉴权默认值与 token 装配用例自行追加。
const fullRequiredNoAuth = baseRequired + `
role: local
remote_entry:
  - "127.0.0.1:9100"
`

// fullRequired 在本地角色配置上带一条静态 token：鉴权缺省开启（D316），
// 不关心鉴权的用例用它作为合法配置。
const fullRequired = fullRequiredNoAuth + `
auth_tokens:
  - test-token
`

// remoteRequired 是合法远端角色配置：members 含本机，副本数与最少确认数在
// 范围内，带一条静态 token 满足缺省鉴权。
const remoteRequired = baseRequired + `
role: remote
members:
  - "node-1:9100"
  - "node-2:9100"
replication_factor: 2
min_ack: 1
auth_tokens:
  - test-token
`

func TestDefaults(t *testing.T) {
	cfg, _, err := Load(writeConfig(t, fullRequired), nil)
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
	if cfg.RDMADevice != "" {
		t.Errorf("rdma_device = %q, want empty (first device)", cfg.RDMADevice)
	}
	if cfg.RDMAPortNum != DefaultRDMAPortNum {
		t.Errorf("rdma_port_num = %d, want %d", cfg.RDMAPortNum, DefaultRDMAPortNum)
	}
	if cfg.RDMAGIDIndex != DefaultRDMAGIDIndex {
		t.Errorf("rdma_gid_index = %d, want %d", cfg.RDMAGIDIndex, DefaultRDMAGIDIndex)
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

// TestTransferListenDerivedFromListen 覆盖数据通道监听（D60）：未显式配置时
// 按 gRPC 监听端口加一推导，连接器按 storage_addr 端口加一推数据面地址才能对上。
func TestTransferListenDerivedFromListen(t *testing.T) {
	cfg, _, err := Load(writeConfig(t, fullRequired+"\nlisten: 127.0.0.1:19100\n"), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.TransferListen != "127.0.0.1:19101" {
		t.Errorf("transfer_listen = %q, want 127.0.0.1:19101", cfg.TransferListen)
	}

	cfg, _, err = Load(writeConfig(t, fullRequired+"\nlisten: 127.0.0.1:19100\ntransfer_listen: 127.0.0.1:20101\n"), nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.TransferListen != "127.0.0.1:20101" {
		t.Errorf("显式 transfer_listen 被覆盖成 %q", cfg.TransferListen)
	}
}

// TestBlockTTLSExplicitAndInvalid 覆盖 block_ttl_s（D278）：显式正值生效，
// 负值在 Load 阶段按键名报错。
func TestBlockTTLSExplicitAndInvalid(t *testing.T) {
	cfg, _, err := Load(writeConfig(t, fullRequired+"\nblock_ttl_s: 120\n"), nil)
	if err != nil {
		t.Fatalf("load explicit: %v", err)
	}
	if cfg.BlockTTLS != 120 {
		t.Errorf("block_ttl_s = %d, want 120", cfg.BlockTTLS)
	}

	_, _, err = Load(writeConfig(t, fullRequired+"\nblock_ttl_s: -1\n"), nil)
	if err == nil {
		t.Fatal("negative block_ttl_s must be rejected")
	}
	if !strings.Contains(err.Error(), "block_ttl_s") {
		t.Errorf("error %q should name block_ttl_s", err)
	}
}

// TestRoleRemoteValid 覆盖合法远端角色（D281）：成员、副本数与最少确认数生效。
func TestRoleRemoteValid(t *testing.T) {
	cfg, _, err := Load(writeConfig(t, remoteRequired), nil)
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
			_, _, err := Load(writeConfig(t, tc.content), nil)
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
	cfg, _, err := Load(writeConfig(t, content), nil)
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
		_, _, err := Load(writeConfig(t, fullRequired+line), nil)
		if err == nil {
			t.Errorf("%s %s should be rejected", tc.key, tc.value)
		} else if !strings.Contains(err.Error(), tc.key) {
			t.Errorf("error %q should mention %s", err.Error(), tc.key)
		}
	}
}

// TestRDMAVerbsLocationKeysExplicitAndInvalid 覆盖设备、端口与 GID 索引三个键
// （D310）：显式取值生效；越界端口、负 GID 与非字符串设备名按键名报错。
func TestRDMAVerbsLocationKeysExplicitAndInvalid(t *testing.T) {
	content := fullRequired + "\nrdma_device: \"mlx5_1\"\nrdma_port_num: 2\nrdma_gid_index: 3\n"
	cfg, _, err := Load(writeConfig(t, content), nil)
	if err != nil {
		t.Fatalf("load explicit: %v", err)
	}
	if cfg.RDMADevice != "mlx5_1" {
		t.Errorf("rdma_device = %q, want mlx5_1", cfg.RDMADevice)
	}
	if cfg.RDMAPortNum != 2 {
		t.Errorf("rdma_port_num = %d, want 2", cfg.RDMAPortNum)
	}
	if cfg.RDMAGIDIndex != 3 {
		t.Errorf("rdma_gid_index = %d, want 3", cfg.RDMAGIDIndex)
	}

	for _, value := range []string{"0", "-1", "256"} {
		_, _, err := Load(writeConfig(t, fullRequired+"\nrdma_port_num: "+value+"\n"), nil)
		if err == nil {
			t.Errorf("rdma_port_num %s should be rejected", value)
		} else if !strings.Contains(err.Error(), "rdma_port_num") {
			t.Errorf("error %q should mention rdma_port_num", err.Error())
		}
	}
	if _, _, err := Load(writeConfig(t, fullRequired+"\nrdma_gid_index: -1\n"), nil); err == nil {
		t.Errorf("rdma_gid_index -1 should be rejected")
	} else if !strings.Contains(err.Error(), "rdma_gid_index") {
		t.Errorf("error %q should mention rdma_gid_index", err.Error())
	}
	if _, _, err := Load(writeConfig(t, fullRequired+"\nrdma_device: 0\n"), nil); err == nil {
		t.Errorf("non-string rdma_device should be rejected")
	} else if !strings.Contains(err.Error(), "rdma_device") {
		t.Errorf("error %q should mention rdma_device", err.Error())
	}
}

// TestRDMAStagingPinPctExplicitAndInvalid 覆盖暂存比例键（D182）：显式取值生效，
// 越界值拒绝，不静默兜底。
func TestRDMAStagingPinPctExplicitAndInvalid(t *testing.T) {
	cfg, _, err := Load(writeConfig(t, fullRequired+"\nrdma_staging_pin_pct: 30\n"), nil)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.RDMAStagingPinPct != 30 {
		t.Errorf("rdma_staging_pin_pct = %d, want 30", cfg.RDMAStagingPinPct)
	}
	for _, value := range []string{"-1", "101"} {
		_, _, err := Load(writeConfig(t, fullRequired+"\nrdma_staging_pin_pct: "+value+"\n"), nil)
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
	cfg, _, err := Load(writeConfig(t, content), nil)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.EventBufferCapacity != 32768 {
		t.Errorf("event_buffer_capacity = %d, want 32768", cfg.EventBufferCapacity)
	}
	for _, value := range []string{"0", "-1"} {
		bad := fullRequired + "\nevent_buffer_capacity: " + value + "\n"
		_, _, err = Load(writeConfig(t, bad), nil)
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
	cfg, _, err := Load(writeConfig(t, content), nil)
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
		_, _, err := Load(writeConfig(t, fullRequired+"\n"+bad+"\n"), nil)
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
			_, _, err := Load(writeConfig(t, tt.content), nil)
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
		_, _, err := Load(writeConfig(t, content), nil)
		if err == nil {
			t.Errorf("save_rate_ratio %s should be rejected", ratio)
		} else if !strings.Contains(err.Error(), "save_rate_ratio") {
			t.Errorf("error %q should mention save_rate_ratio", err.Error())
		}
	}
}

func TestTransferPathDefaultsToTCP(t *testing.T) {
	cfg, _, err := Load(writeConfig(t, fullRequired), nil)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.TransferPath != "tcp" {
		t.Errorf("transfer_path = %q, want tcp", cfg.TransferPath)
	}
}

func TestTransferPathExplicitRDMA(t *testing.T) {
	content := fullRequired + "\ntransfer_path: rdma\n"
	cfg, _, err := Load(writeConfig(t, content), nil)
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
		_, _, err := Load(writeConfig(t, content), nil)
		if err == nil {
			t.Errorf("transfer_path %q should be rejected", path)
		} else if !strings.Contains(err.Error(), "transfer_path") {
			t.Errorf("error %q should mention transfer_path", err.Error())
		}
	}
}

func TestReadCacheBytesZero(t *testing.T) {
	content := fullRequired + "\nread_cache_bytes: 0\n"
	cfg, _, err := Load(writeConfig(t, content), nil)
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
	cfg, _, err := Load(writeConfig(t, content), nil)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.TransferListen != "127.0.0.1:9201" {
		t.Errorf("transfer_listen = %q, want 127.0.0.1:9201", cfg.TransferListen)
	}
}

func TestRateLimitMbpsExplicitAndNegative(t *testing.T) {
	content := fullRequired + "\nrate_limit_mbps: 200\n"
	cfg, _, err := Load(writeConfig(t, content), nil)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.RateLimitMbps != 200 {
		t.Errorf("rate_limit_mbps = %d, want 200", cfg.RateLimitMbps)
	}

	negative := fullRequired + "\nrate_limit_mbps: -1\n"
	_, _, err = Load(writeConfig(t, negative), nil)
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
	cfg, _, err := Load(writeConfig(t, fullRequired), nil)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !cfg.AuthRequired {
		t.Error("auth_required default = false, want true")
	}
	if len(cfg.AuthTokens) != 1 || cfg.AuthTokens[0] != "test-token" {
		t.Errorf("auth_tokens = %v, want [test-token]", cfg.AuthTokens)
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
			_, _, err := Load(writeConfig(t, fullRequired+tc.extra), nil)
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
			_, _, err := Load(writeConfig(t, fullRequired+tc.extra), nil)
			if err == nil {
				t.Fatal("partial client tls config accepted, want error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %q does not name %s", err, tc.want)
			}
		})
	}

	cfg, _, err := Load(writeConfig(t, fullRequired+`
tls_cert_file: /tmp/server.crt
tls_key_file: /tmp/server.key
tls_ca_file: /tmp/ca.crt
tls_client_cert_file: /tmp/client.crt
tls_client_key_file: /tmp/client.key
`), nil)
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
	if err := os.WriteFile(tokenFile, []byte("- file-token\n"), 0o644); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	cfg, _, err := Load(writeConfig(t, fullRequiredNoAuth+`
auth_required: true
auth_tokens:
  - inline-token
auth_tokens_file: `+tokenFile+"\n"), nil)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !cfg.AuthRequired {
		t.Error("auth_required = false, want true")
	}
	want := []string{"inline-token", "file-token"}
	if len(cfg.AuthTokens) != len(want) {
		t.Fatalf("auth_tokens = %v, want %v", cfg.AuthTokens, want)
	}
	for i, token := range want {
		if cfg.AuthTokens[i] != token {
			t.Errorf("auth_tokens[%d] = %q, want %q", i, cfg.AuthTokens[i], token)
		}
	}
}

func TestAuthTokensDuplicateAcrossInlineAndFile(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "tokens.yaml")
	if err := os.WriteFile(tokenFile, []byte("- dup-token\n"), 0o644); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	_, _, err := Load(writeConfig(t, fullRequiredNoAuth+`
auth_tokens:
  - dup-token
auth_tokens_file: `+tokenFile+"\n"), nil)
	if err == nil {
		t.Fatal("duplicate token accepted, want error")
	}
	if !strings.Contains(err.Error(), "inline") {
		t.Errorf("error %q does not mention inline conflict", err)
	}
}

func TestAuthTokenEmptyValuesRejected(t *testing.T) {
	if _, _, err := Load(writeConfig(t, fullRequiredNoAuth+"auth_tokens:\n  - \"\"\n"), nil); err == nil {
		t.Error("empty token accepted, want error")
	}
}

func TestAuthRequiredRequiresWhitelist(t *testing.T) {
	_, _, err := Load(writeConfig(t, fullRequiredNoAuth+"auth_required: true\n"), nil)
	if err == nil {
		t.Fatal("auth_required without tokens accepted, want error")
	}
	if !strings.Contains(err.Error(), "auth_required") {
		t.Errorf("error %q does not mention auth_required", err)
	}
}

func TestAuthTokensMissingFileTolerance(t *testing.T) {
	// 显式关闭鉴权时 Secret 文件缺失按空白名单启动（D283、D316）。
	cfg, _, err := Load(writeConfig(t, fullRequiredNoAuth+"auth_required: false\nauth_tokens_file: /nonexistent/tokens.yaml\n"), nil)
	if err != nil {
		t.Fatalf("missing token file with auth_required false: %v", err)
	}
	if len(cfg.AuthTokens) != 0 {
		t.Errorf("auth_tokens = %v, want empty", cfg.AuthTokens)
	}
	// 缺省开启鉴权时空白名单必须报错，缺文件同样报错。
	if _, _, err := Load(writeConfig(t, fullRequiredNoAuth+"auth_tokens_file: /nonexistent/tokens.yaml\n"), nil); err == nil {
		t.Fatal("missing token file with default auth accepted, want error")
	}
}

// TestSetOverridesHitMissAndRepeat 覆盖 --set 覆盖行为：命中键覆盖文件值，未覆盖
// 键保持文件值，同键重复 --set 后者胜。
func TestSetOverridesHitMissAndRepeat(t *testing.T) {
	content := fullRequired + "\nlisten: \":9200\"\nheartbeat_interval_s: 45\n"
	cfg, _, err := Load(writeConfig(t, content), []string{"heartbeat_interval_s=60"})
	if err != nil {
		t.Fatalf("load with override: %v", err)
	}
	if cfg.HeartbeatIntervalS != 60 {
		t.Errorf("heartbeat_interval_s = %d, want 60 (overridden)", cfg.HeartbeatIntervalS)
	}
	if cfg.Listen != ":9200" {
		t.Errorf("listen = %q, want :9200 (kept from file)", cfg.Listen)
	}

	cfg, _, err = Load(writeConfig(t, content), []string{"heartbeat_interval_s=60", "heartbeat_interval_s=90"})
	if err != nil {
		t.Fatalf("load with repeated override: %v", err)
	}
	if cfg.HeartbeatIntervalS != 90 {
		t.Errorf("heartbeat_interval_s = %d, want 90 (last one wins)", cfg.HeartbeatIntervalS)
	}
}

// TestSetOverridesTypeAndUnknownKey 覆盖 --set 报错路径：缺等号、类型不合法与
// 未知键都拒绝启动；未知键报错列出全部白名单键，不含排除的凭据键。
func TestSetOverridesTypeAndUnknownKey(t *testing.T) {
	_, _, err := Load(writeConfig(t, fullRequired), []string{"heartbeat_interval_s=abc"})
	if err == nil {
		t.Fatal("non-integer heartbeat_interval_s accepted, want error")
	}
	if !strings.Contains(err.Error(), "parse heartbeat_interval_s") {
		t.Errorf("error %q should name parse heartbeat_interval_s", err)
	}

	_, _, err = Load(writeConfig(t, fullRequired), []string{"no-equals-sign"})
	if err == nil {
		t.Fatal("override without equals accepted, want error")
	}
	if !strings.Contains(err.Error(), "want key=value") {
		t.Errorf("error %q should mention want key=value", err)
	}

	_, _, err = Load(writeConfig(t, fullRequired), []string{"bogus_key=1"})
	if err == nil {
		t.Fatal("unknown override key accepted, want error")
	}
	if !strings.Contains(err.Error(), "unknown override key") {
		t.Errorf("error %q should name unknown override key", err)
	}
	for _, key := range overrideKeys {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error %q should list available key %s", err, key)
		}
	}
	for _, excluded := range []string{"auth_tokens", "remote_token"} {
		if strings.Contains(err.Error(), excluded) {
			t.Errorf("error %q must not offer excluded key %s", err, excluded)
		}
	}
}

// TestSetOverridesListAndBoolKeys 覆盖列表与布尔键的覆盖形态：逗号分隔串与
// true/false 写法与 YAML 语义一致。
func TestSetOverridesListAndBoolKeys(t *testing.T) {
	cfg, _, err := Load(writeConfig(t, fullRequired), []string{"remote_entry=10.0.0.1:9100, 10.0.0.2:9100"})
	if err != nil {
		t.Fatalf("load with remote_entry override: %v", err)
	}
	if len(cfg.RemoteEntry) != 2 || cfg.RemoteEntry[0] != "10.0.0.1:9100" || cfg.RemoteEntry[1] != "10.0.0.2:9100" {
		t.Errorf("remote_entry = %v, want two entries", cfg.RemoteEntry)
	}

	cfg, _, err = Load(writeConfig(t, fullRequired), []string{"direct_read_enabled=true"})
	if err != nil {
		t.Fatalf("load with direct_read_enabled override: %v", err)
	}
	if !cfg.DirectRead {
		t.Error("direct_read_enabled = false, want true")
	}
}

// TestSetOverridesRoleKeysGuarded 覆盖角色专属键的禁止校验对覆盖值同样生效：
// 本地角色经 --set 写 members 与写 YAML 一样拒绝（D281）。
func TestSetOverridesRoleKeysGuarded(t *testing.T) {
	_, _, err := Load(writeConfig(t, fullRequired), []string{"members=node-1:9100"})
	if err == nil {
		t.Fatal("members override on local role accepted, want error")
	}
	if !strings.Contains(err.Error(), "members is not allowed") {
		t.Errorf("error %q should name members violation", err)
	}
}

// overrideSampleValues 给白名单每个键一个合法示例值，供白名单一致性测试逐键套用。
var overrideSampleValues = map[string]string{
	"audit_interval_s":    "600",
	"audit_max_mbps":      "64",
	"audit_sample_pct":    "5",
	"auth_required":       "true",
	"block_ttl_s":         "120",
	"capacity_bytes":      "2147483648",
	"decision_endpoint":   "localhost:9201",
	"direct_read_enabled": "true",

	"engine_endpoint":           "localhost:9301",
	"event_buffer_capacity":     "8192",
	"heartbeat_interval_s":      "15",
	"listen":                    ":9102",
	"manifest_shard_blocks":     "2048",
	"members":                   "node-1:9100",
	"min_ack":                   "1",
	"node_id":                   "node-2",
	"nvme_watermark_pct":        "85",
	"pin_grace_period":          "45s",
	"pin_quota_bytes":           "1048576",
	"pin_ttl_s":                 "3600",
	"probe_fail_threshold":      "5",
	"probe_interval_s":          "10",
	"probe_mode":                "stat",
	"probe_success_threshold":   "2",
	"rate_limit_mbps":           "200",
	"read_cache_bytes":          "1073741824",
	"remote_entry":              "127.0.0.1:9100",
	"replication_factor":        "1",
	"rdma_cq_poll_batch":        "16",
	"rdma_device":               "mlx5_0",
	"rdma_gid_index":            "1",
	"rdma_hbm_pool_mib":         "64",
	"rdma_port_num":             "2",
	"rdma_qp_count":             "2",
	"rdma_staging_pin_pct":      "30",
	"rdma_stripe_threshold_mib": "32",
	"role":                      "local",
	"rpc_max_message_mb":        "8",
	"save_rate_ratio":           "0.3",
	"t1_table_path":             "/tmp/t1.json",
	"tls_ca_file":               "/tmp/ca.crt",
	"tls_cert_file":             "/tmp/server.crt",
	"tls_client_cert_file":      "/tmp/client.crt",
	"tls_client_key_file":       "/tmp/client.key",
	"tls_key_file":              "/tmp/server.key",
	"transfer_listen":           ":9103",
	"transfer_path":             "tcp",
}

// TestSetOverridesCoverWhitelist 覆盖白名单一致性：清单里的每个键都按示例值被
// applyOverride 接受，键集合与 switch 分支不漂移。
func TestSetOverridesCoverWhitelist(t *testing.T) {
	if len(overrideSampleValues) != len(overrideKeys) {
		t.Fatalf("sample values = %d, want %d to cover every whitelist key", len(overrideSampleValues), len(overrideKeys))
	}
	for _, key := range overrideKeys {
		value, ok := overrideSampleValues[key]
		if !ok {
			t.Fatalf("sample value missing for key %s", key)
		}
		_, _, err := Load(writeConfig(t, fullRequired), []string{key + "=" + value})
		if err != nil && strings.Contains(err.Error(), "unknown override key") {
			t.Errorf("key %s listed in overrideKeys but rejected as unknown: %v", key, err)
		}
	}
}

func TestResolvedEntries(t *testing.T) {
	path := writeConfig(t, fullRequiredNoAuth+"\nlisten: :9200\nauth_tokens:\n  - token-a\n")
	_, entries, err := Load(path, []string{"probe_interval_s=45"})
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	byKey := map[string]Entry{}
	for _, e := range entries {
		byKey[e.Key] = e
	}
	e := byKey["listen"]
	if e.Layer != "L2" || e.Source != path || e.Value != ":9200" {
		t.Errorf("listen entry = %+v, want L2 with config file path", e)
	}
	e = byKey["probe_interval_s"]
	if e.Layer != "L3" || e.Source != "--set" || e.Value != 45 {
		t.Errorf("probe_interval_s entry = %+v, want L3 with --set", e)
	}

	// 设备定位三键的 resolved 出口取代码缺省：空设备名、端口 1、GID 0。
	if e = byKey["rdma_device"]; e.Layer != "L0" || e.Value != "" {
		t.Errorf("rdma_device entry = %+v, want L0 empty", e)
	}
	if e = byKey["rdma_port_num"]; e.Layer != "L0" || e.Value != DefaultRDMAPortNum {
		t.Errorf("rdma_port_num entry = %+v, want L0 %d", e, DefaultRDMAPortNum)
	}
	if e = byKey["rdma_gid_index"]; e.Layer != "L0" || e.Value != DefaultRDMAGIDIndex {
		t.Errorf("rdma_gid_index entry = %+v, want L0 %d", e, DefaultRDMAGIDIndex)
	}

	// Secret 类值脱敏：remote_token 输出 ***；auth_tokens 输出等长列表，逐项
	// 脱敏为 ***，token 原文不落条目。
	e = byKey["auth_tokens"]
	tokens, ok := e.Value.([]string)
	if !ok || len(tokens) != 1 || tokens[0] != "***" {
		t.Errorf("auth_tokens entry = %+v, want masked token list", e)
	}
	if e.Layer != "L2" || e.Source != path {
		t.Errorf("auth_tokens entry = %+v, want L2 with config file path", e)
	}
	e = byKey["remote_token"]
	if e.Value != "" {
		t.Errorf("remote_token entry value = %v, want empty when unset", e.Value)
	}
}

// TestResolvedEntriesAuthTokensFileOnly 仅经 token 文件配置 auth_tokens 时，条目
// 来源记 L2 且 source 指向 token 文件，而非代码缺省。
func TestResolvedEntriesAuthTokensFileOnly(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "tokens.yaml")
	if err := os.WriteFile(tokenFile, []byte("- file-token\n"), 0o644); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	path := writeConfig(t, fullRequiredNoAuth+"auth_tokens_file: "+tokenFile+"\n")
	_, entries, err := Load(path, nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	byKey := map[string]Entry{}
	for _, e := range entries {
		byKey[e.Key] = e
	}
	e := byKey["auth_tokens"]
	tokens, ok := e.Value.([]string)
	if !ok || len(tokens) != 1 || tokens[0] != "***" {
		t.Errorf("auth_tokens entry = %+v, want masked token list", e)
	}
	if e.Layer != "L2" || e.Source != tokenFile {
		t.Errorf("auth_tokens entry = %+v, want L2 with token file path %q", e, tokenFile)
	}
}

func TestCompactMasksAndJoins(t *testing.T) {
	entries := []Entry{
		{Key: "role", Value: "local", Layer: "L2", Source: "config.yaml"},
		{Key: "remote_token", Value: "***", Layer: "L2", Source: "config.yaml"},
		{Key: "auth_tokens", Value: []string{"***", "***"}, Layer: "L2", Source: "config.yaml"},
	}
	got := Compact(entries)
	want := "role=local remote_token=*** auth_tokens=***,***"
	if got != want {
		t.Errorf("Compact = %q, want %q", got, want)
	}
}
