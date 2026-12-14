package server

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"

	"github.com/TheWor1d877/KVFerry/storage/internal/blocktest"
	"github.com/TheWor1d877/KVFerry/storage/internal/manifest"
	"github.com/TheWor1d877/KVFerry/storage/internal/spec"
	"github.com/TheWor1d877/KVFerry/storage/internal/startup"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

const testProbeCapacity = 256 * 4096

func probeCfg(fail, success int) DiskProbeConfig {
	return DiskProbeConfig{
		Mode:             ProbeModeRead,
		Interval:         time.Hour,
		FailThreshold:    fail,
		SuccessThreshold: success,
	}
}

func probeBlockData(hash string) []byte {
	data := make([]byte, 64)
	for i := range data {
		data[i] = hash[i%len(hash)]
	}
	return data
}

// fakeSetter 记录健康状态联动调用序列，events 通道供 Run 循环测试事件驱动等待。
type fakeSetter struct {
	mu       sync.Mutex
	statuses []grpc_health_v1.HealthCheckResponse_ServingStatus
	events   chan grpc_health_v1.HealthCheckResponse_ServingStatus
}

func (f *fakeSetter) SetServingStatus(_ string, st grpc_health_v1.HealthCheckResponse_ServingStatus) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statuses = append(f.statuses, st)
	if f.events != nil {
		select {
		case f.events <- st:
		default:
		}
	}
}

func (f *fakeSetter) last() grpc_health_v1.HealthCheckResponse_ServingStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.statuses) == 0 {
		return grpc_health_v1.HealthCheckResponse_UNKNOWN
	}
	return f.statuses[len(f.statuses)-1]
}

func (f *fakeSetter) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.statuses)
}

// TestDiskProbeNoFlipBelowThreshold 覆盖防误翻（D190）：连续失败未达阈值时不翻转、
// 不联动 SetServingStatus。
func TestDiskProbeNoFlipBelowThreshold(t *testing.T) {
	setter := &fakeSetter{}
	p := NewDiskProbe("node-1", t.TempDir(), probeCfg(3, 3), setter, nil, telemetry.New())
	for i := 0; i < 2; i++ {
		p.probeStep(errors.New("disk unreadable"))
	}
	if !p.Serving() {
		t.Fatal("serving must stay true below fail threshold")
	}
	if setter.count() != 0 {
		t.Fatalf("SetServingStatus calls = %d, want 0 below threshold", setter.count())
	}
}

// TestDiskProbeFlipsAfterConsecutiveFailures 覆盖连续失败达阈值翻转 NOT_SERVING
// 并联动 SetServingStatus（D190）。
func TestDiskProbeFlipsAfterConsecutiveFailures(t *testing.T) {
	setter := &fakeSetter{}
	p := NewDiskProbe("node-1", t.TempDir(), probeCfg(3, 3), setter, nil, telemetry.New())
	for i := 0; i < 3; i++ {
		p.probeStep(errors.New("disk unreadable"))
	}
	if p.Serving() {
		t.Fatal("serving must flip after fail threshold")
	}
	if setter.count() != 1 {
		t.Fatalf("SetServingStatus calls = %d, want 1", setter.count())
	}
	if got := setter.last(); got != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("status = %v, want NOT_SERVING", got)
	}
}

// TestDiskProbeRestoresAfterConsecutiveSuccesses 覆盖连续成功达恢复次数恢复
// SERVING（D190）：恢复阈值未达不恢复，达到后联动恢复。
func TestDiskProbeRestoresAfterConsecutiveSuccesses(t *testing.T) {
	setter := &fakeSetter{}
	p := NewDiskProbe("node-1", t.TempDir(), probeCfg(1, 3), setter, nil, telemetry.New())
	p.probeStep(errors.New("disk unreadable"))
	if p.Serving() || setter.last() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("flip precondition failed: serving=%v last=%v", p.Serving(), setter.last())
	}
	for i := 0; i < 2; i++ {
		p.probeStep(nil)
	}
	if p.Serving() {
		t.Fatal("serving must stay false below success threshold")
	}
	if setter.count() != 1 {
		t.Fatalf("SetServingStatus calls = %d, want 1 before restore threshold", setter.count())
	}
	p.probeStep(nil)
	if !p.Serving() {
		t.Fatal("serving must restore after success threshold")
	}
	if setter.count() != 2 || setter.last() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("statuses count = %d last = %v, want 2 and SERVING", setter.count(), setter.last())
	}
}

// TestDiskProbeFailureCountMetric 覆盖探测计数指标（D190）：失败与成功分别按
// result 标签递增。
func TestDiskProbeFailureCountMetric(t *testing.T) {
	m := telemetry.NewStorageMetrics("node-1")
	p := NewDiskProbe("node-1", t.TempDir(), probeCfg(2, 2), nil, m, telemetry.New())
	p.probeStep(errors.New("disk unreadable"))
	p.probeStep(nil)
	if got := testutil.ToFloat64(m.ProbeTotal.WithLabelValues("failed")); got != 1 {
		t.Errorf("probe_total{result=failed} = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.ProbeTotal.WithLabelValues("ok")); got != 1 {
		t.Errorf("probe_total{result=ok} = %v, want 1", got)
	}
}

// TestDiskProbeRealChmodInject 覆盖真实盘故障注入（D190）：chmod 000 数据目录后
// 探测失败，恢复权限后探测成功。root 忽略目录权限位，跳过。
func TestDiskProbeRealChmodInject(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root ignores directory permission bits, chmod 000 inject is not effective")
	}
	dir := t.TempDir()
	p := NewDiskProbe("node-1", dir, probeCfg(1, 1), nil, nil, telemetry.New())
	if err := p.probeOnce(); err != nil {
		t.Fatalf("probe on writable dir: %v", err)
	}
	if err := os.Chmod(dir, 0o000); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
	if err := p.probeOnce(); err == nil {
		t.Fatal("probe must fail on unreadable data dir")
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatalf("restore perms: %v", err)
	}
	if err := p.probeOnce(); err != nil {
		t.Fatalf("probe after restore: %v", err)
	}
}

// TestDiskProbeRunCycles 覆盖 Run 循环按周期驱动探测并联动翻转与恢复（D190）。
func TestDiskProbeRunCycles(t *testing.T) {
	setter := &fakeSetter{events: make(chan grpc_health_v1.HealthCheckResponse_ServingStatus, 8)}
	p := NewDiskProbe("node-1", t.TempDir(), DiskProbeConfig{
		Mode:             ProbeModeRead,
		Interval:         10 * time.Millisecond,
		FailThreshold:    2,
		SuccessThreshold: 2,
	}, setter, nil, telemetry.New())
	var calls atomic.Int64
	p.probe = func() error {
		if calls.Add(1) <= 2 {
			return errors.New("disk unreadable")
		}
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.Run(ctx)
	}()
	for _, want := range []grpc_health_v1.HealthCheckResponse_ServingStatus{
		grpc_health_v1.HealthCheckResponse_NOT_SERVING,
		grpc_health_v1.HealthCheckResponse_SERVING,
	} {
		select {
		case got := <-setter.events:
			if got != want {
				t.Fatalf("status = %v, want %v", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for %v", want)
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not stop after cancel")
	}
}

// TestDiskProbeGrpcFlipEndToEnd 覆盖 gRPC 栈联动（D190）：健康状态经探测循环翻转
// 后，grpc.health.v1 Check 请求返回 NOT_SERVING，恢复后回 SERVING。
func TestDiskProbeGrpcFlipEndToEnd(t *testing.T) {
	lis := bufconn.Listen(1024 * 1024)
	gsrv := grpc.NewServer()
	p := NewDiskProbe("node-1", t.TempDir(), probeCfg(1, 1), nil, nil, telemetry.New())
	grpc_health_v1.RegisterHealthServer(gsrv, NewHealthWithProbe(nil, p))
	go func() { _ = gsrv.Serve(lis) }()
	t.Cleanup(gsrv.Stop)
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := grpc_health_v1.NewHealthClient(conn)

	assertStatus := func(want grpc_health_v1.HealthCheckResponse_ServingStatus, at string) {
		t.Helper()
		resp, err := client.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{})
		if err != nil {
			t.Fatalf("check at %s: %v", at, err)
		}
		if resp.GetStatus() != want {
			t.Fatalf("status at %s = %s, want %s", at, resp.GetStatus(), want)
		}
	}
	assertStatus(grpc_health_v1.HealthCheckResponse_SERVING, "initial")
	p.probeStep(errors.New("disk unreadable"))
	assertStatus(grpc_health_v1.HealthCheckResponse_NOT_SERVING, "after failure")
	p.probeStep(nil)
	assertStatus(grpc_health_v1.HealthCheckResponse_SERVING, "after restore")
}

// TestDiskProbeRestartRestoresServing 覆盖重启复走启动口径（D190、D55）：盘故障
// 翻转后恢复权限重启，match 口径段区原样保留且块命中，健康回 SERVING；口径变更
// 重启走 rebuild 重建并全量重报，健康同样恢复 SERVING。
func TestDiskProbeRestartRestoresServing(t *testing.T) {
	dir := t.TempDir()
	specA := spec.KVCacheSpec{BlockBytes: 64, KVPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 0}
	specB := specA
	specB.BlockBytes = 128

	setter := &fakeSetter{}
	p := NewDiskProbe("node-1", dir, probeCfg(1, 1), setter, nil, telemetry.New())

	// 首次启动：fresh 口径建段区并写块。
	store, _, err := startup.Open(dir, "node-1", specA, testProbeCapacity, startup.Options{})
	if err != nil {
		t.Fatalf("first open: %v", err)
	}
	if _, _, err := store.Put(blocktest.Key("hash-a"), probeBlockData(blocktest.Key("hash-a"))); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// 盘故障：一次失败即翻转（阈值 1）。
	p.probeStep(errors.New("disk unreadable"))
	if p.Serving() || setter.last() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("flip failed: serving=%v last=%v", p.Serving(), setter.last())
	}

	// 恢复重启（match 分支）：段区原样保留，块命中，健康回 SERVING。
	reopened, verdict, err := startup.Open(dir, "node-1", specA, testProbeCapacity, startup.Options{})
	if err != nil {
		t.Fatalf("match restart open: %v", err)
	}
	if verdict != startup.VerdictMatch {
		t.Fatalf("match restart verdict = %v, want match", verdict)
	}
	data, _, err := reopened.Get(blocktest.Key("hash-a"))
	if err != nil {
		t.Fatalf("get after match restart: %v", err)
	}
	if !bytes.Equal(data, probeBlockData(blocktest.Key("hash-a"))) {
		t.Error("readback after match restart differs from written bytes")
	}
	p.probeStep(nil)
	if !p.Serving() || setter.last() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("restore failed: serving=%v last=%v", p.Serving(), setter.last())
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("close match store: %v", err)
	}

	// 口径变更重启（rebuild 分支）：重建段区并全量重报一次，健康恢复 SERVING。
	rebuilt, verdict, err := startup.Open(dir, "node-1", specB, testProbeCapacity, startup.Options{})
	if err != nil {
		t.Fatalf("rebuild restart open: %v", err)
	}
	if verdict != startup.VerdictRebuild {
		t.Fatalf("rebuild restart verdict = %v, want rebuild", verdict)
	}
	rereports := 0
	if err := startup.RereportRebuilt(context.Background(), dir, rebuilt, specB, "node-1",
		startup.RereporterFunc(func(ctx context.Context, entries []manifest.Entry) error {
			rereports++
			return nil
		}), nil); err != nil {
		t.Fatalf("rereport after rebuild: %v", err)
	}
	if rereports != 1 {
		t.Fatalf("rereport calls = %d, want exactly 1", rereports)
	}
	p.probeStep(nil)
	if !p.Serving() {
		t.Fatal("serving must restore on rebuild restart")
	}
	if err := rebuilt.Close(); err != nil {
		t.Fatalf("close rebuilt store: %v", err)
	}
}
