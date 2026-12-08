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

const fullRequired = `
node_id: node-1
decision_endpoint: "localhost:9200"
data_dir: /tmp/kvferry-data
capacity_bytes: 1073741824
engine_endpoint: "localhost:9300"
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
	if cfg.ManifestShardBlocks != 4096 {
		t.Errorf("manifest_shard_blocks = %d, want 4096", cfg.ManifestShardBlocks)
	}
	if len(cfg.RemoteNodes) != 0 {
		t.Errorf("remote_nodes = %v, want empty", cfg.RemoteNodes)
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
