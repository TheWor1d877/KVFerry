package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/config"
	"github.com/TheWor1d877/KVFerry/storage/internal/pin"
	"github.com/TheWor1d877/KVFerry/storage/internal/quota"
	"github.com/TheWor1d877/KVFerry/storage/internal/remote"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/server"
	"github.com/TheWor1d877/KVFerry/storage/internal/spec"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// fakeSegments 是段层替身：块哈希到块字节，drop 记录回收调用（D50）。
type fakeSegments struct {
	mu    sync.Mutex
	data  map[string][]byte
	drops []string
}

func newFakeSegments(data map[string][]byte) *fakeSegments {
	return &fakeSegments{data: data}
}

func (f *fakeSegments) get(blockHash string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.data[blockHash]
	return d, ok
}

func (f *fakeSegments) drop(blockHash string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.drops = append(f.drops, blockHash)
	delete(f.data, blockHash)
}

func (f *fakeSegments) dropped() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.drops...)
}

// fakeRemote 记录下沉调用并按脚本回确认数与错误（D281）。
type fakeRemote struct {
	mu     sync.Mutex
	hashes []string
	datas  [][]byte
	acks   int
	err    error
}

func (f *fakeRemote) sink(_ context.Context, blockHash string, data []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hashes = append(f.hashes, blockHash)
	f.datas = append(f.datas, data)
	return f.acks, f.err
}

func (f *fakeRemote) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.hashes)
}

// newTestSinkRunner 按替身装配下沉编排（D50、D76）。
func newTestSinkRunner(segs *fakeSegments, rem *fakeRemote) *sinkRunner {
	return &sinkRunner{
		getBlock: segs.get,
		sink:     rem.sink,
		drop:     segs.drop,
	}
}

// TestSinkSpecifiedBlockSinksAndDrops 覆盖保留决策指定的块触发下沉（D76、D50）：
// 指定块哈希读同主机块字节按环推远端，下沉成功后同主机段按普通驱逐流程回收（D50）。
func TestSinkSpecifiedBlockSinksAndDrops(t *testing.T) {
	segs := newFakeSegments(map[string][]byte{"b1": []byte("payload")})
	rem := &fakeRemote{acks: 1}
	s := newTestSinkRunner(segs, rem)

	s.Sink("b1")

	if rem.calls() != 1 {
		t.Fatalf("sink calls = %d, want 1", rem.calls())
	}
	if got := segs.dropped(); len(got) != 1 || got[0] != "b1" {
		t.Fatalf("dropped = %v, want [b1]", got)
	}
}

// TestSinkKeepsSegmentOnFallback 覆盖入口回失败时保留同主机段（D281）：入口不可达
// 与确认数不足最少确认数两类失败都不回收段。
func TestSinkKeepsSegmentOnFallback(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"entry unreachable", context.DeadlineExceeded},
		{"acks below min_ack", context.Canceled},
	} {
		segs := newFakeSegments(map[string][]byte{"b1": []byte("payload")})
		rem := &fakeRemote{err: tc.err}
		s := newTestSinkRunner(segs, rem)

		s.Sink("b1")

		if rem.calls() != 1 {
			t.Fatalf("%s: sink calls = %d, want 1", tc.name, rem.calls())
		}
		if got := segs.dropped(); len(got) != 0 {
			t.Fatalf("%s: dropped = %v, want none", tc.name, got)
		}
	}
}

// TestSinkSkipsUnregisteredBlock 覆盖本地无该块时不下沉（D76）：指定块未登记时
// 不读远端不回收段。
func TestSinkSkipsUnregisteredBlock(t *testing.T) {
	segs := newFakeSegments(nil)
	rem := &fakeRemote{acks: 1}
	s := newTestSinkRunner(segs, rem)

	s.Sink("missing")

	if rem.calls() != 0 {
		t.Fatalf("sink calls = %d, want 0", rem.calls())
	}
	if got := segs.dropped(); len(got) != 0 {
		t.Fatalf("dropped = %v, want none", got)
	}
}

// TestSinkInactiveWithoutRemoteClient 覆盖下沉编排未接线（D50）：远端块服务未启用
// 时 sink 为 nil，Sink 指定直接返回，段层无动作。
func TestSinkInactiveWithoutRemoteClient(t *testing.T) {
	segs := newFakeSegments(map[string][]byte{"b1": []byte("payload")})
	s := &sinkRunner{
		getBlock: segs.get,
		sink:     nil,
		drop:     segs.drop,
	}

	s.Sink("b1")

	if got := segs.dropped(); len(got) != 0 {
		t.Fatalf("dropped = %v, want none", got)
	}
}

// TestStorageSinkOnlyLocalRole 覆盖下沉接线按角色分流（D281）：远端角色不接下沉，
// 本地角色接入口 StoreBlock，本地角色缺入口也不接线。
func TestStorageSinkOnlyLocalRole(t *testing.T) {
	client := &remote.Client{}
	if storageSink(config.RoleRemote, client) != nil {
		t.Error("remote role must not wire sink")
	}
	if storageSink(config.RoleLocal, client) == nil {
		t.Error("local role with entry client must wire sink")
	}
	if storageSink(config.RoleLocal, nil) != nil {
		t.Error("local role without entry client must leave sink nil")
	}
}

// TestPinChangeAppliesPinOnly 覆盖 pin 变更仅走 pin 语义本身（R25）：pin 变更写进
// pin 表并落盘，不再触发下沉（D76 触发源替换后的行为）。
func TestPinChangeAppliesPinOnly(t *testing.T) {
	pins := pin.New(pin.Options{
		DataDir:    t.TempDir(),
		BlockBytes: 4096,
		DefaultTTL: time.Minute,
	})
	segs := newFakeSegments(map[string][]byte{"b1": []byte("payload")})
	rem := &fakeRemote{acks: 1}
	s := newTestSinkRunner(segs, rem)
	consumer := newPinConsumer("node-1", pins, telemetry.New())

	consumer.ApplyPin(&api.PinChange{BlockHash: "b1", Pinned: true, PinTtlS: 60})
	if !pins.Pinned("b1") {
		t.Fatal("pin change must mark block pinned")
	}
	if rem.calls() != 0 || len(segs.dropped()) != 0 {
		t.Fatalf("pin change must not trigger sink: sink calls = %d, dropped = %v",
			rem.calls(), segs.dropped())
	}

	consumer.ApplyPin(&api.PinChange{BlockHash: "b1", Pinned: false})
	if pins.Pinned("b1") {
		t.Fatal("unpin change must clear pin mark")
	}
	if rem.calls() != 0 || len(segs.dropped()) != 0 {
		t.Fatalf("unpin change must not trigger sink: sink calls = %d, dropped = %v",
			rem.calls(), segs.dropped())
	}

	// 下沉只由保留决策指定的下沉块触发（D76），pin 变更路径之外显式指定才生效。
	s.Sink("b1")
	if rem.calls() != 1 {
		t.Fatalf("sink calls = %d, want 1 for decision-specified sink", rem.calls())
	}
}

// TestRunFailsFastOnRDMAPath 覆盖 rdma 路径装配先于 spec 读取（D121）：
// transfer_path 配 rdma 时通道经回环装配器装配，run 继续走启动流程，在 spec
// 文件缺失处退出并返回 1，仍满足「装配失败不进服务状态」的口径。
func TestRunFailsFastOnRDMAPath(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "cfg.yaml")
	content := "node_id: node-1\n" +
		"decision_endpoint: \"localhost:9200\"\n" +
		"data_dir: " + dir + "\n" +
		"capacity_bytes: 1073741824\n" +
		"engine_endpoint: \"localhost:9300\"\n" +
		"transfer_path: rdma\n"
	if err := os.WriteFile(cfgPath, []byte(content), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	// 路径装配先于 spec 读取，spec 文件不存在不影响本用例。
	if code := run([]string{"--config", cfgPath, "--spec-file", filepath.Join(dir, "spec.json")}); code != 1 {
		t.Fatalf("run with transfer_path=rdma exit = %d, want 1", code)
	}
}

// writeRunConfig 写一份满足必填键的最小本地角色配置，供 --set 报错路径的 run 级
// 用例复用；spec 文件缺失时 run 在配置装载之后退出，不影响本组断言。
func writeRunConfig(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "cfg.yaml")
	content := "node_id: node-1\n" +
		"decision_endpoint: \"localhost:9200\"\n" +
		"data_dir: " + dir + "\n" +
		"capacity_bytes: 1073741824\n" +
		"engine_endpoint: \"localhost:9300\"\n" +
		"role: local\n" +
		"remote_entry:\n  - \"127.0.0.1:9100\"\n"
	if err := os.WriteFile(cfgPath, []byte(content), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return cfgPath
}

// TestRunRejectsUnknownSetKey 覆盖 --set 未知键拒绝启动：run 在配置装载处退 1，
// 报错列出全部可用键，不进入服务状态。
func TestRunRejectsUnknownSetKey(t *testing.T) {
	cfgPath := writeRunConfig(t)
	if code := run([]string{"--config", cfgPath, "--spec-file", filepath.Join(t.TempDir(), "spec.json"), "--set", "bogus=1"}); code != 1 {
		t.Fatalf("run with unknown --set key exit = %d, want 1", code)
	}
}

// TestRunRejectsBadSetValueType 覆盖 --set 类型不合法拒绝启动：int 键收到非数字
// 时 run 在配置装载处退 1。
func TestRunRejectsBadSetValueType(t *testing.T) {
	cfgPath := writeRunConfig(t)
	if code := run([]string{"--config", cfgPath, "--spec-file", filepath.Join(t.TempDir(), "spec.json"), "--set", "heartbeat_interval_s=abc"}); code != 1 {
		t.Fatalf("run with non-integer --set value exit = %d, want 1", code)
	}
}

func adminTestSpec() spec.KVCacheSpec {
	return spec.KVCacheSpec{BlockBytes: 64, KVPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 128}
}

func openAdminStore(t *testing.T) *segment.Store {
	t.Helper()
	dir := t.TempDir()
	s, err := segment.Open(filepath.Join(dir, "data"), "node-1", adminTestSpec(), 256*4, segment.Options{
		Log: telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {}),
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func adminQuietLogger() *telemetry.Logger {
	return telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {})
}

// TestAdminResetClearsStore 覆盖复位管理端点：POST /admin/reset 把已写段清回
// 空态，Lookup 全 miss、占用段数归零，响应携带 ok 载荷。
func TestAdminResetClearsStore(t *testing.T) {
	s := openAdminStore(t)
	data := make([]byte, 64)
	for _, h := range []string{"hash-a", "hash-b"} {
		if _, _, err := s.Put(h, data); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}
	handler := adminResetHandler(s, "node-1", adminQuietLogger())

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/reset", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("reset status = %d, want 200", rec.Code)
	}
	if body := rec.Body.String(); !strings.Contains(body, "\"reset\":\"ok\"") {
		t.Errorf("reset body = %q, want ok payload", body)
	}
	for _, h := range []string{"hash-a", "hash-b"} {
		if _, _, _, ok := s.Lookup(h); ok {
			t.Errorf("lookup %s after reset = hit, want miss", h)
		}
	}
	if got := s.UsedSegments(); got != 0 {
		t.Errorf("used after reset = %d, want 0", got)
	}
}

// TestAdminResetRejectsMethodAndPath 覆盖端点路由约束：非 POST 方法按 405 并带
// Allow 头，其余路径按 404 拒绝。
func TestAdminResetRejectsMethodAndPath(t *testing.T) {
	s := openAdminStore(t)
	handler := adminResetHandler(s, "node-1", adminQuietLogger())

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/reset", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET status = %d, want 405", rec.Code)
	}
	if allow := rec.Header().Get("Allow"); allow != http.MethodPost {
		t.Errorf("Allow header = %q, want POST", allow)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/other", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("other path status = %d, want 404", rec.Code)
	}
}

// TestAdminResetFailureReturns500 覆盖复位失败路径：段头写盘失败按 500 返回，
// 不把部分复位伪装成成功。
func TestAdminResetFailureReturns500(t *testing.T) {
	s := openAdminStore(t)
	// 关闭数据文件后段头写入失败，复位按 500 返回。
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	handler := adminResetHandler(s, "node-1", adminQuietLogger())

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/reset", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("reset after close status = %d, want 500", rec.Code)
	}
}

// TestAdminBlocksListAndDelete 覆盖块列表与单块释放端点（D276、D277）：列表按
// 前缀返回两条，删除一条后列表少一、统计登记块数减一。
func TestAdminBlocksListAndDelete(t *testing.T) {
	s := openAdminStore(t)
	data := make([]byte, 64)
	for _, h := range []string{"aa01", "aa02"} {
		if _, _, err := s.Put(h, data); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}
	handler := adminMux(s, "node-1", adminQuietLogger())

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/blocks?prefix=aa", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "\"count\":2") || !strings.Contains(body, "\"block_hash\":\"aa01\"") {
		t.Fatalf("list body = %q, want two blocks", body)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/admin/blocks/aa01", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "\"deleted\":true") {
		t.Fatalf("delete status = %d body = %q, want deleted true", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/admin/blocks/aa01", nil))
	if !strings.Contains(rec.Body.String(), "\"deleted\":false") {
		t.Errorf("repeat delete body = %q, want deleted false", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/blocks?prefix=aa", nil))
	if !strings.Contains(rec.Body.String(), "\"count\":1") {
		t.Errorf("list after delete = %q, want count 1", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/stats", nil))
	if !strings.Contains(rec.Body.String(), "\"registered_blocks\":1") || !strings.Contains(rec.Body.String(), "\"used_segments\":1") {
		t.Errorf("stats after delete = %q, want registered_blocks 1 used_segments 1", rec.Body.String())
	}
}

// TestBlockTTLSweepInterval 覆盖 TTL 扫描周期（D278）：关闭取 0，1s 取下限 1s，
// 600s 取上限 60s。
func TestBlockTTLSweepInterval(t *testing.T) {
	for _, tc := range []struct {
		ttl  time.Duration
		want time.Duration
	}{
		{0, 0},
		{time.Second, time.Second},
		{600 * time.Second, 60 * time.Second},
	} {
		if got := blockTTLSweepInterval(tc.ttl); got != tc.want {
			t.Errorf("blockTTLSweepInterval(%s) = %s, want %s", tc.ttl, got, tc.want)
		}
	}
}

// TestAdminStatsCounters 覆盖统计端点的进程内计数（D279）：写入、命中、校验与
// 显式释放后 counters 与 evict_by_reason 按口径呈现。
func TestAdminStatsCounters(t *testing.T) {
	s := openAdminStore(t)
	if _, _, err := s.Put("aa01", make([]byte, 64)); err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, _, err := s.Put("aa01", make([]byte, 64)); err != nil {
		t.Fatalf("put again: %v", err)
	}
	if _, _, err := s.Get("aa01"); err != nil {
		t.Fatalf("get hit: %v", err)
	}
	if _, _, err := s.Get("bb01"); err == nil {
		t.Fatal("get miss should fail")
	}
	s.VerifyBlock("aa01")
	s.DropBlock("aa01", segment.ReasonExplicitRelease)
	s.VerifyBlock("aa01")

	handler := adminMux(s, "node-1", adminQuietLogger())
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/stats", nil))
	body := rec.Body.String()
	for _, field := range []string{
		`"counters"`, `"put"`, `"saved":1`, `"existing":1`,
		`"hit":1`, `"miss":1`, `"verify"`, `"ok":1`, `"fail":1`,
		`"ttl_released":0`, `"evict_by_reason":{"explicit_release":1}`,
	} {
		if !strings.Contains(body, field) {
			t.Errorf("stats body = %q, missing %s", body, field)
		}
	}
}

// TestCountersMatchAdminAndMetrics 覆盖三个读数的同源一致性（D279）：
// 同一写入、命中、释放与校验序列后，Snapshot、/admin/stats 与 Prometheus 抓取一致。
func TestCountersMatchAdminAndMetrics(t *testing.T) {
	dir := t.TempDir()
	metrics := telemetry.NewStorageMetrics("node-1")
	store, err := segment.Open(filepath.Join(dir, "data"), "node-1", adminTestSpec(), 256*16, segment.Options{
		Log:     adminQuietLogger(),
		Metrics: metrics,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	srv := server.New(server.Deps{
		NodeID:          "node-1",
		Store:           store,
		Cache:           cache.New(0),
		NodeSpec:        adminTestSpec(),
		MaxMessageBytes: 1024,
		Metrics:         metrics,
		Log:             adminQuietLogger(),
	})
	specMsg := &api.KVSpec{BlockBytes: 64, KvPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 128}
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if _, err := srv.PutBlock(ctx, &api.PutBlockRequest{BlockHash: "aa01", Spec: specMsg, BlockData: make([]byte, 64)}); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	if _, err := srv.GetBlock(ctx, &api.GetBlockRequest{BlockHash: "aa01", Spec: specMsg}); err != nil {
		t.Fatalf("get hit: %v", err)
	}
	if _, err := srv.GetBlock(ctx, &api.GetBlockRequest{BlockHash: "bb01", Spec: specMsg}); err == nil {
		t.Fatal("get miss should fail")
	}
	store.VerifyBlock("aa01")
	store.DropBlock("aa01", segment.ReasonExplicitRelease)
	store.VerifyBlock("aa01")

	snap := store.Snapshot()
	if snap.PutSaved != 1 || snap.PutExisting != 1 || snap.Hits != 1 || snap.Misses != 1 ||
		snap.VerifyOK != 1 || snap.VerifyFail != 1 || snap.EvictByReason[segment.ReasonExplicitRelease] != 1 {
		t.Fatalf("snapshot = %+v", snap)
	}

	rec := httptest.NewRecorder()
	adminMux(store, "node-1", adminQuietLogger()).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/stats", nil))
	if body := rec.Body.String(); !strings.Contains(body, `"evict_by_reason":{"explicit_release":1}`) {
		t.Errorf("stats body = %q, missing explicit_release", body)
	}

	mrec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(mrec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body, err := io.ReadAll(mrec.Body)
	if err != nil {
		t.Fatalf("read metrics: %v", err)
	}
	for _, line := range []string{
		`kferry_storage_put_total{module="storage",result="saved"} 2`,
		`kferry_storage_get_total{module="storage",result="hit_nvme"} 1`,
		`kferry_storage_get_total{module="storage",result="failed"} 1`,
		`kferry_storage_evict_total{module="storage",reason="explicit_release"} 1`,
		`kferry_storage_verify_total{module="storage",result="ok"} 1`,
		`kferry_storage_verify_total{module="storage",result="fail"} 1`,
	} {
		if !strings.Contains(string(body), line) {
			t.Errorf("metrics missing line %q in:\n%s", line, body)
		}
	}
}

// TestAdminStatsReportsCapacity 覆盖统计端点字段口径（D276）：容量字节、段总数、
// 占用段数、登记块数与高水位齐全。
func TestAdminStatsReportsCapacity(t *testing.T) {
	s := openAdminStore(t)
	if _, _, err := s.Put("aa01", make([]byte, 64)); err != nil {
		t.Fatalf("put: %v", err)
	}
	handler := adminMux(s, "node-1", adminQuietLogger())

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/stats", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("stats status = %d, want 200", rec.Code)
	}
	for _, field := range []string{
		"\"capacity_bytes\"", "\"used_segments\"", "\"total_segments\"",
		"\"registered_blocks\"", "\"high_water\"",
	} {
		if !strings.Contains(rec.Body.String(), field) {
			t.Errorf("stats body = %q, missing %s", rec.Body.String(), field)
		}
	}
}

// TestAdminStatsMigrationGroup 覆盖统计端点的迁移分组（D282）：注入的统计快照按
// pushed/retained/failed/skipped 输出，未注入时输出零值。
func TestAdminStatsMigrationGroup(t *testing.T) {
	s := openAdminStore(t)
	tracker := &migrationTracker{}
	tracker.set(remote.MigrationStats{Pushed: 2, Retained: 1, Failed: 3, Skipped: 4})
	handler := adminMuxWithMigration(s, "node-1", adminQuietLogger(), tracker.snapshot)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/stats", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("stats status = %d, want 200", rec.Code)
	}
	want := `"migration":{"pushed":2,"retained":1,"failed":3,"skipped":4}`
	if !strings.Contains(rec.Body.String(), want) {
		t.Errorf("stats body = %q, missing %s", rec.Body.String(), want)
	}

	rec = httptest.NewRecorder()
	adminMux(s, "node-1", adminQuietLogger()).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/stats", nil))
	if !strings.Contains(rec.Body.String(), `"migration":{"pushed":0,"retained":0,"failed":0,"skipped":0}`) {
		t.Errorf("stats body without provider = %q, want zero migration group", rec.Body.String())
	}
}

// TestAdminAuthMiddleware 覆盖管理面 token 校验（D283）：auth_required 时无 token
// 返回 401，带白名单 token 通过。
func TestAdminAuthMiddleware(t *testing.T) {
	s := openAdminStore(t)
	handler := adminMuxWithOptions(s, "node-1", adminQuietLogger(), adminOptions{
		authRequired: true,
		verifier:     server.NewTokenVerifier(map[string]string{"token-a": "tenant-a"}),
	})

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/stats", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("stats without token = %d, want 401", rec.Code)
	}

	req := httptest.NewRequest(http.MethodGet, "/admin/stats", nil)
	req.Header.Set("Authorization", "Bearer token-a")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("stats with token = %d, want 200", rec.Code)
	}
}

// TestAdminStatsTenantsGroup 覆盖 /admin/stats 的租户配额行（D285）：账本用量与
// 配置上限合并，按租户升序输出。
func TestAdminStatsTenantsGroup(t *testing.T) {
	s := openAdminStore(t)
	table := quota.New()
	if _, err := table.Reserve("tenant-b", "hash-b", 20, 100); err != nil {
		t.Fatalf("reserve tenant-b: %v", err)
	}
	if _, err := table.Reserve("tenant-a", "hash-a", 10, 50); err != nil {
		t.Fatalf("reserve tenant-a: %v", err)
	}
	handler := adminMuxWithOptions(s, "node-1", adminQuietLogger(), adminOptions{
		tenants: quotaTenantProvider(table, map[string]int64{"tenant-a": 50, "tenant-b": 100, "tenant-c": 0}),
	})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/stats", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("stats status = %d, want 200", rec.Code)
	}
	var got adminStats
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	want := []adminTenantUsage{
		{Tenant: "tenant-a", UsedBytes: 10, LimitBytes: 50},
		{Tenant: "tenant-b", UsedBytes: 20, LimitBytes: 100},
		{Tenant: "tenant-c", UsedBytes: 0, LimitBytes: 0},
	}
	if len(got.Tenants) != len(want) {
		t.Fatalf("tenants = %+v, want %+v", got.Tenants, want)
	}
	for i := range want {
		if got.Tenants[i] != want[i] {
			t.Errorf("tenants[%d] = %+v, want %+v", i, got.Tenants[i], want[i])
		}
	}
}

// TestAdminVerifyStatuses 覆盖逐块校验端点（D276）：已写块返回 ok，删除后返回 missing。
func TestAdminVerifyStatuses(t *testing.T) {
	s := openAdminStore(t)
	if _, _, err := s.Put("aa01", make([]byte, 64)); err != nil {
		t.Fatalf("put: %v", err)
	}
	handler := adminMux(s, "node-1", adminQuietLogger())

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/verify?block_hash=aa01", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "\"status\":\"ok\"") {
		t.Fatalf("verify body = %q, want ok", rec.Body.String())
	}

	if _, ok := s.DropBlock("aa01", segment.ReasonExplicitRelease); !ok {
		t.Fatal("drop aa01 = false, want true")
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/verify?block_hash=aa01", nil))
	if !strings.Contains(rec.Body.String(), "\"status\":\"missing\"") {
		t.Errorf("verify after delete = %q, want missing", rec.Body.String())
	}
}

// TestAdminRejectsBadMethodAndParams 覆盖管理面路由约束（D276）：未知路径 404，
// 方法不符 405 并带 Allow，参数错误 400。
func TestAdminRejectsBadMethodAndParams(t *testing.T) {
	s := openAdminStore(t)
	handler := adminMux(s, "node-1", adminQuietLogger())

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/unknown", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("unknown path status = %d, want 404", rec.Code)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/blocks", nil))
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != http.MethodGet {
		t.Errorf("wrong method status = %d Allow = %q, want 405 with GET", rec.Code, rec.Header().Get("Allow"))
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/blocks?limit=abc", nil))
	if rec.Code != http.StatusBadRequest {
		t.Errorf("bad limit status = %d, want 400", rec.Code)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/verify", nil))
	if rec.Code != http.StatusBadRequest {
		t.Errorf("missing block_hash status = %d, want 400", rec.Code)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/admin/blocks/", nil))
	if rec.Code != http.StatusBadRequest {
		t.Errorf("empty hash status = %d, want 400", rec.Code)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/reset", nil))
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != http.MethodPost {
		t.Errorf("reset via mux status = %d Allow = %q, want 405 with POST", rec.Code, rec.Header().Get("Allow"))
	}
}
