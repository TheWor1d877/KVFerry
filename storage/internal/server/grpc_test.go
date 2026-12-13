package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/config"
	"github.com/TheWor1d877/KVFerry/storage/internal/pin"
	"github.com/TheWor1d877/KVFerry/storage/internal/quota"
	"github.com/TheWor1d877/KVFerry/storage/internal/remote"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/spec"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

type env struct {
	Client  api.BlockStoreClient
	DataDir string
	Store   *segment.Store
	Events  *eventCapture
	Logs    *logCapture
	stop    func()
}

// logCapture 捕获服务端日志钩子，供请求级 trace_id 断言（D47）。
type logLine struct {
	msg string
	f   telemetry.Fields
}

type logCapture struct {
	mu    sync.Mutex
	lines []logLine
}

func (c *logCapture) record(level, msg string, f telemetry.Fields, line []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lines = append(c.lines, logLine{msg: msg, f: f})
}

func (c *logCapture) byMsg(msg string) []logLine {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []logLine
	for _, l := range c.lines {
		if l.msg == msg {
			out = append(out, l)
		}
	}
	return out
}

// eventCapture 捕获注入两侧的事件回调，供测试断言 oversized 链路（D46、D47）。
type eventCapture struct {
	mu     sync.Mutex
	events []segment.Event
}

func (c *eventCapture) record(e segment.Event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, e)
}

func (c *eventCapture) snapshot() []segment.Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]segment.Event(nil), c.events...)
}

func baseSpec() spec.KVCacheSpec {
	return spec.KVCacheSpec{BlockBytes: 64, KVPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 0}
}

func startServer(t *testing.T, nodeSpec spec.KVCacheSpec, maxMessageBytes int64, capacity int64, ready bool, cacheBytes int64) *env {
	t.Helper()
	dir := t.TempDir()
	events := &eventCapture{}
	logs := &logCapture{}
	srvLog := telemetry.NewWithHook(logs.record)
	store, err := segment.Open(dir, "node-1", nodeSpec, capacity, segment.Options{Log: srvLog, Emit: events.record})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	lis := bufconn.Listen(1 << 20)
	gsrv := grpc.NewServer(grpc.MaxRecvMsgSize(serverRecvSize(maxMessageBytes)))
	api.RegisterBlockStoreServer(gsrv, New(Deps{
		NodeID:          "node-1",
		Store:           store,
		Cache:           cache.New(cacheBytes),
		NodeSpec:        nodeSpec,
		MaxMessageBytes: maxMessageBytes,
		Ready:           func() bool { return ready },
		Emit:            events.record,
		Log:             srvLog,
	}))
	go func() { _ = gsrv.Serve(lis) }()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		gsrv.Stop()
		store.Close()
	})
	return &env{
		Client:  api.NewBlockStoreClient(conn),
		DataDir: dir,
		Store:   store,
		Events:  events,
		Logs:    logs,
		stop: func() {
			conn.Close()
			gsrv.Stop()
		},
	}
}

func serverRecvSize(maxMessageBytes int64) int {
	return int(maxMessageBytes + (1 << 20))
}

func putReq(hash string, data []byte, s spec.KVCacheSpec) *api.PutBlockRequest {
	return &api.PutBlockRequest{
		NodeId:    "node-1",
		BlockHash: hash,
		Spec:      &api.KVSpec{BlockBytes: s.BlockBytes, KvPrecision: s.KVPrecision, BytesPerToken: s.BytesPerToken, AlignmentPad: s.AlignmentPad},
		BlockData: data,
	}
}

func getReq(hash string, s spec.KVCacheSpec) *api.GetBlockRequest {
	return &api.GetBlockRequest{
		BlockHash: hash,
		Spec:      &api.KVSpec{BlockBytes: s.BlockBytes, KvPrecision: s.KVPrecision, BytesPerToken: s.BytesPerToken, AlignmentPad: s.AlignmentPad},
	}
}

// TestPutBlockQuotaExceeded 覆盖租户配额拒收（D284）：租户从 context 取得，
// 超过上限返回 ResourceExhausted，块不落盘且账本不增加。
func TestPutBlockQuotaExceeded(t *testing.T) {
	dir := t.TempDir()
	store, err := segment.Open(dir, "node-1", baseSpec(), 256*4, segment.Options{Log: telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {})})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()
	table := quota.New()
	srv := New(Deps{
		NodeID:          "node-1",
		Store:           store,
		Cache:           cache.New(0),
		NodeSpec:        baseSpec(),
		MaxMessageBytes: 1 << 20,
		Ready:           func() bool { return true },
		Log:             telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {}),
		Quota:           table,
		TenantQuotas:    map[string]int64{"tenant-a": 32},
	})
	ctx := context.WithValue(context.Background(), tenantContextKey{}, "tenant-a")
	_, err = srv.PutBlock(ctx, putReq("hash-a", make([]byte, 64), baseSpec()))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("PutBlock over quota error = %v, want ResourceExhausted", err)
	}
	if store.HasBlock("hash-a") {
		t.Error("block stored despite quota rejection")
	}
	if got := table.Used("tenant-a"); got != 0 {
		t.Errorf("quota used = %d, want 0", got)
	}
}

// TestPutBlockQuotaZeroUnlimited 覆盖上限为 0 时按不限制处理（D284）：块正常落盘，
// 账本照常记字节。
func TestPutBlockQuotaZeroUnlimited(t *testing.T) {
	dir := t.TempDir()
	store, err := segment.Open(dir, "node-1", baseSpec(), 256*4, segment.Options{Log: telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {})})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()
	table := quota.New()
	srv := New(Deps{
		NodeID:          "node-1",
		Store:           store,
		Cache:           cache.New(0),
		NodeSpec:        baseSpec(),
		MaxMessageBytes: 1 << 20,
		Ready:           func() bool { return true },
		Log:             telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {}),
		Quota:           table,
		TenantQuotas:    map[string]int64{"tenant-a": 0},
	})
	ctx := context.WithValue(context.Background(), tenantContextKey{}, "tenant-a")
	if _, err := srv.PutBlock(ctx, putReq("hash-zero", make([]byte, 64), baseSpec())); err != nil {
		t.Fatalf("PutBlock with zero limit: %v", err)
	}
	if !store.HasBlock("hash-zero") {
		t.Fatal("block not stored with zero limit")
	}
}

// TestTraceIDPerRequest 覆盖请求级 trace_id：完成与拒收打点同源且非空，
// 不同请求的 trace_id 互不相同（D47）。
func TestTraceIDPerRequest(t *testing.T) {
	e := startServer(t, baseSpec(), 1<<20, 256*4, true, 0)
	data := make([]byte, 64)
	if _, err := e.Client.PutBlock(context.Background(), putReq("hash-a", data, baseSpec())); err != nil {
		t.Fatalf("put a: %v", err)
	}
	if _, err := e.Client.PutBlock(context.Background(), putReq("hash-b", data, baseSpec())); err != nil {
		t.Fatalf("put b: %v", err)
	}
	if _, err := e.Client.PutBlock(context.Background(), putReq("", data, baseSpec())); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("rejected put = %v, want InvalidArgument", err)
	}
	saved := e.Logs.byMsg("putblock saved")
	if len(saved) != 2 {
		t.Fatalf("saved logs = %d, want 2", len(saved))
	}
	if saved[0].f.TraceID == "" || saved[1].f.TraceID == "" {
		t.Error("request-level logs must carry non-empty trace_id")
	}
	if saved[0].f.TraceID == saved[1].f.TraceID {
		t.Error("different requests must carry different trace_id")
	}
	rejected := e.Logs.byMsg("putblock rejected")
	if len(rejected) != 1 {
		t.Fatalf("rejected logs = %d, want 1", len(rejected))
	}
	if rejected[0].f.TraceID == "" {
		t.Error("rejected log must carry the trace_id generated at request entry")
	}
}

func TestPutBlockMessageShape(t *testing.T) {
	e := startServer(t, baseSpec(), 1<<20, 256*4, true, 1<<20)
	data := make([]byte, 64)
	resp, err := e.Client.PutBlock(context.Background(), putReq("hash-a", data, baseSpec()))
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if resp.SegmentSeq != 0 || !resp.IsNewWrite {
		t.Errorf("resp = seq %d isNew %v, want 0 true", resp.SegmentSeq, resp.IsNewWrite)
	}
	resp2, err := e.Client.PutBlock(context.Background(), putReq("hash-a", data, baseSpec()))
	if err != nil {
		t.Fatalf("overwrite: %v", err)
	}
	if resp2.SegmentSeq != 0 || resp2.IsNewWrite {
		t.Errorf("overwrite resp = seq %d isNew %v, want 0 false", resp2.SegmentSeq, resp2.IsNewWrite)
	}
}

func TestGetBlockCarriesBytesAndReservedZero(t *testing.T) {
	e := startServer(t, baseSpec(), 1<<20, 256*4, true, 1<<20)
	data := make([]byte, 64)
	for i := range data {
		data[i] = byte(i)
	}
	if _, err := e.Client.PutBlock(context.Background(), putReq("hash-a", data, baseSpec())); err != nil {
		t.Fatalf("put: %v", err)
	}
	resp, err := e.Client.GetBlock(context.Background(), getReq("hash-a", baseSpec()))
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !bytes.Equal(resp.BlockData, data) {
		t.Error("block_data bytes differ")
	}
	if resp.FileDescriptor != 0 || resp.RegisteredMemory != 0 {
		t.Errorf("reserved fields = fd %d mem %d, want 0/0 (D52)", resp.FileDescriptor, resp.RegisteredMemory)
	}
}

func TestNotFound(t *testing.T) {
	e := startServer(t, baseSpec(), 1<<20, 256*4, true, 0)
	_, err := e.Client.GetBlock(context.Background(), getReq("missing", baseSpec()))
	if status.Code(err) != codes.NotFound {
		t.Errorf("missing key = %v, want NotFound", err)
	}
}

func TestInvalidArgumentOnSpecMismatch(t *testing.T) {
	e := startServer(t, baseSpec(), 1<<20, 256*4, true, 0)
	other := baseSpec()
	other.KVPrecision = "bf16"
	_, err := e.Client.GetBlock(context.Background(), getReq("hash-a", other))
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("spec mismatch get = %v, want InvalidArgument", err)
	}
	_, err = e.Client.PutBlock(context.Background(), putReq("hash-a", make([]byte, 64), other))
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("spec mismatch put = %v, want InvalidArgument", err)
	}
	_, err = e.Client.PutBlock(context.Background(), putReq("", make([]byte, 64), baseSpec()))
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("empty hash = %v, want InvalidArgument", err)
	}
}

func TestResourceExhausted(t *testing.T) {
	e := startServer(t, baseSpec(), 1<<20, 256, true, 0)
	if _, err := e.Client.PutBlock(context.Background(), putReq("hash-a", make([]byte, 64), baseSpec())); err != nil {
		t.Fatalf("first put: %v", err)
	}
	_, err := e.Client.PutBlock(context.Background(), putReq("hash-b", make([]byte, 64), baseSpec()))
	if status.Code(err) != codes.ResourceExhausted {
		t.Errorf("exhausted put = %v, want ResourceExhausted", err)
	}
}

func TestUnavailable(t *testing.T) {
	e := startServer(t, baseSpec(), 1<<20, 256*4, false, 0)
	_, err := e.Client.PutBlock(context.Background(), putReq("hash-a", make([]byte, 64), baseSpec()))
	if status.Code(err) != codes.Unavailable {
		t.Errorf("put not ready = %v, want Unavailable", err)
	}
	_, err = e.Client.GetBlock(context.Background(), getReq("hash-a", baseSpec()))
	if status.Code(err) != codes.Unavailable {
		t.Errorf("get not ready = %v, want Unavailable", err)
	}
}

func TestDataLossOnTamperedSegment(t *testing.T) {
	// 读缓存关闭，读请求直接走 NVMe。
	e := startServer(t, baseSpec(), 1<<20, 256*4, true, 0)
	data := make([]byte, 64)
	if _, err := e.Client.PutBlock(context.Background(), putReq("hash-a", data, baseSpec())); err != nil {
		t.Fatalf("put: %v", err)
	}
	f, err := os.OpenFile(filepath.Join(e.DataDir, "blocks.dat"), os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("open data file: %v", err)
	}
	if _, err := f.WriteAt([]byte{0xFF}, segment.FileHeaderSize+segment.HeaderSize); err != nil {
		t.Fatalf("tamper: %v", err)
	}
	f.Close()
	_, err = e.Client.GetBlock(context.Background(), getReq("hash-a", baseSpec()))
	if status.Code(err) != codes.DataLoss {
		t.Errorf("tampered get = %v, want DataLoss", err)
	}
}

func TestOversizedMessageRejected(t *testing.T) {
	// 块字节 1.5 MB，rpc 上限 1 MB：gRPC 接收上限留 1 MiB 余量，超限进入应用层按 InvalidArgument 拒收。
	bigSpec := spec.KVCacheSpec{BlockBytes: (3 << 20) / 2, KVPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 0}
	e := startServer(t, bigSpec, 1<<20, ((3<<20)/2+256)*4, true, 0)
	data := make([]byte, (3<<20)/2)
	_, err := e.Client.PutBlock(context.Background(), putReq("hash-big", data, bigSpec))
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("oversized put = %v, want InvalidArgument (not grpc ResourceExhausted)", err)
	}
	// 端到端断言：oversized 事件经 Deps.Emit 到达钩子（D46、D47）。
	found := false
	for _, ev := range e.Events.snapshot() {
		if ev.Kind == "oversized" && ev.BlockHash == "hash-big" {
			found = true
		}
	}
	if !found {
		t.Errorf("oversized event should reach emit hook, events = %+v", e.Events.snapshot())
	}
}

func TestDeadlinePropagation(t *testing.T) {
	e := startServer(t, baseSpec(), 1<<20, 256*4, true, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := e.Client.GetBlock(ctx, getReq("missing", baseSpec())); status.Code(err) != codes.NotFound {
		t.Errorf("call within deadline = %v, want NotFound", err)
	}
}

// ---------- pin 接入 ----------

func startPinnedServer(t *testing.T, quotaBytes int64) (*env, *pin.Table) {
	t.Helper()
	nodeSpec := baseSpec()
	dir := t.TempDir()
	events := &eventCapture{}
	logs := &logCapture{}
	srvLog := telemetry.NewWithHook(logs.record)
	table := pin.New(pin.Options{
		DataDir:    dir,
		BlockBytes: nodeSpec.BlockBytes,
		QuotaBytes: quotaBytes,
		DefaultTTL: time.Hour,
	})
	store, err := segment.Open(dir, "node-1", nodeSpec, 256*4, segment.Options{Log: srvLog, Emit: events.record})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	lis := bufconn.Listen(1 << 20)
	gsrv := grpc.NewServer(grpc.MaxRecvMsgSize(serverRecvSize(1 << 20)))
	api.RegisterBlockStoreServer(gsrv, New(Deps{
		NodeID:          "node-1",
		Store:           store,
		Cache:           cache.New(0),
		NodeSpec:        nodeSpec,
		MaxMessageBytes: 1 << 20,
		Ready:           func() bool { return true },
		Emit:            events.record,
		Pins:            table,
		Log:             srvLog,
	}))
	go func() { _ = gsrv.Serve(lis) }()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		gsrv.Stop()
		store.Close()
	})
	return &env{
		Client:  api.NewBlockStoreClient(conn),
		DataDir: dir,
		Store:   store,
		Events:  events,
		Logs:    logs,
		stop: func() {
			conn.Close()
			gsrv.Stop()
		},
	}, table
}

func putReqPinned(hash string, data []byte, s spec.KVCacheSpec, pin bool, ttlS int64) *api.PutBlockRequest {
	req := putReq(hash, data, s)
	req.Pin = pin
	req.PinTtlS = ttlS
	return req
}

func TestPutBlockWithPinWritesPinTable(t *testing.T) {
	e, table := startPinnedServer(t, 0)
	data := make([]byte, 64)
	if _, err := e.Client.PutBlock(context.Background(), putReqPinned("hash-pin", data, baseSpec(), true, 120)); err != nil {
		t.Fatalf("pinned put: %v", err)
	}
	if !table.Pinned("hash-pin") {
		t.Error("pinned put must write the key into the pin table")
	}
	if _, err := e.Client.PutBlock(context.Background(), putReqPinned("hash-plain", data, baseSpec(), false, 120)); err != nil {
		t.Fatalf("plain put: %v", err)
	}
	if table.Pinned("hash-plain") {
		t.Error("put without pin must not enter the pin table")
	}
	if _, err := os.Stat(filepath.Join(e.DataDir, "pin.manifest")); err != nil {
		t.Errorf("pin manifest should be persisted under data dir: %v", err)
	}
}

func TestPinQuotaExceededKeepsPutSuccess(t *testing.T) {
	// 配额 32 字节装不下 64 字节单块：pin 添加失败，写入成功的事实与响应不变（R34）。
	e, table := startPinnedServer(t, 32)
	resp, err := e.Client.PutBlock(context.Background(), putReqPinned("hash-big", make([]byte, 64), baseSpec(), true, 120))
	if err != nil {
		t.Fatalf("put with unaffordable pin = %v, want success", err)
	}
	if resp.SegmentSeq != 0 || !resp.IsNewWrite {
		t.Errorf("resp = seq %d isNew %v, want 0 true", resp.SegmentSeq, resp.IsNewWrite)
	}
	if table.Pinned("hash-big") {
		t.Error("rejected pin must not be recorded")
	}
	if _, err := e.Client.GetBlock(context.Background(), getReq("hash-big", baseSpec())); err != nil {
		t.Errorf("block after rejected pin = %v, want readable", err)
	}
	if got := e.Logs.byMsg("pin add failed"); len(got) != 1 {
		t.Errorf("pin add failed logs = %d, want 1", len(got))
	}
}

// ---------- 远端块服务接入（D50、D51） ----------

// fakePeer 是远端节点传输桩（D50）：PutBlock 同键覆盖进内存表，GetBlock 读回，计数调用次数。
type fakePeer struct {
	mu         sync.Mutex
	putErr     error
	getErr     error
	fetchErr   error
	data       map[string][]byte
	putCalls   int
	getCalls   int
	fetchCalls int
}

func (f *fakePeer) PutBlock(ctx context.Context, in *api.PutBlockRequest, opts ...grpc.CallOption) (*api.PutBlockResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.putCalls++
	if f.putErr != nil {
		return nil, f.putErr
	}
	if f.data == nil {
		f.data = make(map[string][]byte)
	}
	_, exists := f.data[in.GetBlockHash()]
	f.data[in.GetBlockHash()] = in.GetBlockData()
	return &api.PutBlockResponse{IsNewWrite: !exists}, nil
}

func (f *fakePeer) GetBlock(ctx context.Context, in *api.GetBlockRequest, opts ...grpc.CallOption) (*api.GetBlockResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getCalls++
	if f.getErr != nil {
		return nil, f.getErr
	}
	if d, ok := f.data[in.GetBlockHash()]; ok {
		return &api.GetBlockResponse{BlockData: d}, nil
	}
	return nil, status.Error(codes.NotFound, "block not found")
}

// StoreBlock 与 FetchBlock 是入口桩（D281）：写按同键覆盖进内存表并回 acks=1，
// 读按内存表命中返回。
func (f *fakePeer) StoreBlock(ctx context.Context, in *api.StoreBlockRequest, opts ...grpc.CallOption) (*api.StoreBlockResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.putErr != nil {
		return &api.StoreBlockResponse{Success: false}, nil
	}
	if f.data == nil {
		f.data = make(map[string][]byte)
	}
	f.data[in.GetBlockHash()] = in.GetBlockData()
	return &api.StoreBlockResponse{Success: true, Acks: 1}, nil
}

func (f *fakePeer) FetchBlock(ctx context.Context, in *api.FetchBlockRequest, opts ...grpc.CallOption) (*api.FetchBlockResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fetchCalls++
	if f.fetchErr != nil {
		return nil, f.fetchErr
	}
	if d, ok := f.data[in.GetBlockHash()]; ok {
		return &api.FetchBlockResponse{BlockData: d, Hit: true}, nil
	}
	return &api.FetchBlockResponse{Hit: false}, nil
}

// CompleteRead 与 AbortRead 是 RDMA 暂存回收端点的桩（D184）：远端传输桩不参与
// 暂存回收，只满足 BlockStoreClient 接口。
func (f *fakePeer) CompleteRead(ctx context.Context, in *api.CompleteReadRequest, opts ...grpc.CallOption) (*api.CompleteReadResponse, error) {
	return &api.CompleteReadResponse{}, nil
}

func (f *fakePeer) AbortRead(ctx context.Context, in *api.AbortReadRequest, opts ...grpc.CallOption) (*api.AbortReadResponse, error) {
	return &api.AbortReadResponse{}, nil
}

// startServerWithRemote 起 Deps.Remote 注入的服务端（D281）：本地角色读未命中经入口回源。
func startServerWithRemote(t *testing.T, nodeSpec spec.KVCacheSpec, rc *remote.Client, ready bool, cacheBytes int64) *env {
	t.Helper()
	return startServerWithClients(t, nodeSpec, rc, nil, ready, cacheBytes)
}

// startServerWithEntry 起 Deps.Entry 注入的服务端（D281）：远端角色处理入口写读。
func startServerWithEntry(t *testing.T, nodeSpec spec.KVCacheSpec, entry *remote.Client, ready bool, cacheBytes int64) *env {
	t.Helper()
	return startServerWithClients(t, nodeSpec, nil, entry, ready, cacheBytes)
}

func startServerWithClients(t *testing.T, nodeSpec spec.KVCacheSpec, rc, entry *remote.Client, ready bool, cacheBytes int64) *env {
	t.Helper()
	dir := t.TempDir()
	events := &eventCapture{}
	logs := &logCapture{}
	srvLog := telemetry.NewWithHook(logs.record)
	store, err := segment.Open(dir, "node-1", nodeSpec, 256*4, segment.Options{Log: srvLog, Emit: events.record})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	lis := bufconn.Listen(1 << 20)
	gsrv := grpc.NewServer(grpc.MaxRecvMsgSize(serverRecvSize(1 << 20)))
	api.RegisterBlockStoreServer(gsrv, New(Deps{
		NodeID:          "node-1",
		Store:           store,
		Cache:           cache.New(cacheBytes),
		NodeSpec:        nodeSpec,
		MaxMessageBytes: 1 << 20,
		Ready:           func() bool { return ready },
		Emit:            events.record,
		Remote:          rc,
		Entry:           entry,
		Log:             srvLog,
	}))
	go func() { _ = gsrv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		gsrv.Stop()
		store.Close()
	})
	return &env{
		Client:  api.NewBlockStoreClient(conn),
		DataDir: dir,
		Store:   store,
		Events:  events,
		Logs:    logs,
		stop: func() {
			conn.Close()
			gsrv.Stop()
		},
	}
}

// TestGetBlockRemoteHit 覆盖本地未命中按环取远端命中（D50）：远端读回字节进响应并进读缓存。
func TestGetBlockRemoteHit(t *testing.T) {
	nodeSpec := baseSpec()
	peer := &fakePeer{data: map[string][]byte{"hash-remote": bytes.Repeat([]byte{0xCD}, 64)}}
	rc := remote.New(remote.Options{
		NodeID:   "node-1",
		Entries:  []string{"remote-1"},
		NodeSpec: nodeSpec,
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			if addr != "remote-1" {
				return nil, nil, fmt.Errorf("unknown remote node %s", addr)
			}
			return peer, func() error { return nil }, nil
		},
	})
	defer func() { _ = rc.Close() }()
	e := startServerWithRemote(t, nodeSpec, rc, true, 1<<20)
	resp, err := e.Client.GetBlock(context.Background(), getReq("hash-remote", nodeSpec))
	if err != nil {
		t.Fatalf("remote hit: %v", err)
	}
	if !bytes.Equal(resp.BlockData, peer.data["hash-remote"]) {
		t.Error("remote hit bytes differ")
	}
	hits := e.Logs.byMsg("getblock returned")
	if len(hits) != 1 || hits[0].f.Result != "hit_remote" || hits[0].f.Layer != "remote" {
		t.Errorf("remote hit log = %+v, want one hit_remote entry", hits)
	}
}

// TestGetBlockRemoteFailureReturnsNotFound 覆盖远端不可达与读失败按未命中返回、
// 不重试其他节点（D51）。
func TestGetBlockRemoteFailureReturnsNotFound(t *testing.T) {
	nodeSpec := baseSpec()
	peer := &fakePeer{fetchErr: errors.New("peer read failed")}
	rc := remote.New(remote.Options{
		NodeID:   "node-1",
		Entries:  []string{"remote-1"},
		NodeSpec: nodeSpec,
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			return peer, func() error { return nil }, nil
		},
	})
	defer func() { _ = rc.Close() }()
	e := startServerWithRemote(t, nodeSpec, rc, true, 0)
	_, err := e.Client.GetBlock(context.Background(), getReq("hash-x", nodeSpec))
	if status.Code(err) != codes.NotFound {
		t.Errorf("remote read failure = %v, want NotFound", err)
	}
	if peer.fetchCalls != 1 {
		t.Errorf("remote fetch calls = %d, want 1 (no retry)", peer.fetchCalls)
	}

	dead := remote.New(remote.Options{
		NodeID:   "node-1",
		Entries:  []string{"remote-dead"},
		NodeSpec: nodeSpec,
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			return nil, nil, errors.New("dial refused")
		},
	})
	defer func() { _ = dead.Close() }()
	e2 := startServerWithRemote(t, nodeSpec, dead, true, 0)
	_, err = e2.Client.GetBlock(context.Background(), getReq("hash-y", nodeSpec))
	if status.Code(err) != codes.NotFound {
		t.Errorf("unreachable remote = %v, want NotFound", err)
	}
}

// TestStoreBlockPlacementTargets 覆盖入口写的放置目标数（D281）：RF=1 时环上只
// 取一个目标，写成功回 acks=1。
func TestStoreBlockPlacementTargets(t *testing.T) {
	nodeSpec := baseSpec()
	n1 := &fakePeer{}
	n2 := &fakePeer{}
	members := []string{"remote-1", "remote-2"}
	entry := remote.New(remote.Options{
		NodeID:            "remote-1",
		Members:           members,
		NodeSpec:          nodeSpec,
		ReplicationFactor: 1,
		MinAck:            1,
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			peers := map[string]*fakePeer{"remote-1": n1, "remote-2": n2}
			peer, ok := peers[addr]
			if !ok {
				return nil, nil, fmt.Errorf("unknown remote node %s", addr)
			}
			return peer, func() error { return nil }, nil
		},
	})
	defer func() { _ = entry.Close() }()
	e := startServerWithEntry(t, nodeSpec, entry, true, 0)
	data := bytes.Repeat([]byte{0x41}, 64)
	resp, err := e.Client.StoreBlock(context.Background(), &api.StoreBlockRequest{
		NodeId:    "node-a",
		BlockHash: "hash-placement",
		Spec:      getReq("", nodeSpec).Spec,
		BlockData: data,
	})
	if err != nil || !resp.GetSuccess() || resp.GetAcks() != 1 {
		t.Fatalf("store = %+v, %v; want success acks=1", resp, err)
	}
	targets := remote.NewRing(members, nil).Replicas("hash-placement", 1)
	peers := map[string]*fakePeer{"remote-1": n1, "remote-2": n2}
	for name, peer := range peers {
		want := 0
		if name == targets[0] {
			want = 1
		}
		if peer.putCalls != want {
			t.Errorf("peer %s put calls = %d, want %d", name, peer.putCalls, want)
		}
	}
}

// TestStoreBlockMinAckShortfall 覆盖 min_ack=2 且单目标失败（D281）：响应 success=false，
// acks 记实际成功数 1，本地保留块。
func TestStoreBlockMinAckShortfall(t *testing.T) {
	nodeSpec := baseSpec()
	okPeer := &fakePeer{}
	members := []string{"ack-1", "ack-2"}
	entry := remote.New(remote.Options{
		NodeID:            "ack-1",
		Members:           members,
		NodeSpec:          nodeSpec,
		ReplicationFactor: 2,
		MinAck:            2,
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			if addr != "ack-1" {
				return nil, nil, errors.New("dial refused")
			}
			return okPeer, func() error { return nil }, nil
		},
	})
	defer func() { _ = entry.Close() }()
	e := startServerWithEntry(t, nodeSpec, entry, true, 0)
	resp, err := e.Client.StoreBlock(context.Background(), &api.StoreBlockRequest{
		NodeId:    "node-a",
		BlockHash: "hash-shortfall",
		Spec:      getReq("", nodeSpec).Spec,
		BlockData: bytes.Repeat([]byte{0x42}, 64),
	})
	if err != nil {
		t.Fatalf("store returned transport error: %v", err)
	}
	if resp.GetSuccess() || resp.GetAcks() != 1 {
		t.Fatalf("store = %+v, want success=false acks=1", resp)
	}
}

// TestFetchBlockFallbackHit 覆盖入口读回退命中（D281）：第一目标未命中，向其余
// 成员逐个查，第二个命中即返回。
func TestFetchBlockFallbackHit(t *testing.T) {
	nodeSpec := baseSpec()
	members := []string{"fb-1", "fb-2"}
	data := bytes.Repeat([]byte{0x43}, 64)
	first := remote.NewRing(members, nil).Replicas("hash-fetch", 2)[0]
	second := members[0]
	if second == first {
		second = members[1]
	}
	peers := map[string]*fakePeer{first: {}, second: {data: map[string][]byte{"hash-fetch": data}}}
	entry := remote.New(remote.Options{
		NodeID:   "fb-1",
		Members:  members,
		NodeSpec: nodeSpec,
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			peer, ok := peers[addr]
			if !ok {
				return nil, nil, fmt.Errorf("unknown remote node %s", addr)
			}
			return peer, func() error { return nil }, nil
		},
	})
	defer func() { _ = entry.Close() }()
	e := startServerWithEntry(t, nodeSpec, entry, true, 0)
	resp, err := e.Client.FetchBlock(context.Background(), &api.FetchBlockRequest{NodeId: "node-a", BlockHash: "hash-fetch"})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if !resp.GetHit() || !bytes.Equal(resp.GetBlockData(), data) {
		t.Fatalf("fetch = hit %v, want hit with data", resp.GetHit())
	}
	if peers[first].getCalls != 1 || peers[second].getCalls != 1 {
		t.Errorf("get calls first/second = %d/%d, want 1/1", peers[first].getCalls, peers[second].getCalls)
	}
}

// TestFetchBlockAllMiss 覆盖入口读全未命中（D281）：第一目标与其余成员都未命中，
// 回 hit=false。
func TestFetchBlockAllMiss(t *testing.T) {
	nodeSpec := baseSpec()
	members := []string{"miss-1", "miss-2", "miss-3"}
	peers := map[string]*fakePeer{"miss-1": {}, "miss-2": {}, "miss-3": {}}
	entry := remote.New(remote.Options{
		NodeID:   "miss-1",
		Members:  members,
		NodeSpec: nodeSpec,
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			peer, ok := peers[addr]
			if !ok {
				return nil, nil, fmt.Errorf("unknown remote node %s", addr)
			}
			return peer, func() error { return nil }, nil
		},
	})
	defer func() { _ = entry.Close() }()
	e := startServerWithEntry(t, nodeSpec, entry, true, 0)
	resp, err := e.Client.FetchBlock(context.Background(), &api.FetchBlockRequest{NodeId: "node-a", BlockHash: "hash-none"})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if resp.GetHit() {
		t.Fatal("fetch = hit, want miss")
	}
	for name, peer := range peers {
		if peer.getCalls != 1 {
			t.Errorf("peer %s get calls = %d, want 1", name, peer.getCalls)
		}
	}
}

// ---------- 下沉触发端点（D76、D50） ----------

// SinkBlock 是 fakePeer 的下沉方法最小桩（D76）：远端读路径不触发下沉，
// 这里只满足接口，调用即失败。
func (f *fakePeer) SinkBlock(ctx context.Context, in *api.SinkBlockRequest, opts ...grpc.CallOption) (*api.SinkBlockResponse, error) {
	return nil, status.Error(codes.Unimplemented, "sink not supported by test peer")
}

// sinkStub 记录端点转交的下沉块哈希（D76）。
type sinkStub struct {
	mu     sync.Mutex
	hashes []string
}

func (s *sinkStub) record(blockHash string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hashes = append(s.hashes, blockHash)
}

func (s *sinkStub) taken() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.hashes...)
}

// startServerWithSink 起 Deps.Sink 注入的服务端（D76）。
func startServerWithSink(t *testing.T, nodeSpec spec.KVCacheSpec, sink *sinkStub) *env {
	t.Helper()
	dir := t.TempDir()
	events := &eventCapture{}
	logs := &logCapture{}
	srvLog := telemetry.NewWithHook(logs.record)
	store, err := segment.Open(dir, "node-1", nodeSpec, 256*4, segment.Options{Log: srvLog, Emit: events.record})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	lis := bufconn.Listen(1 << 20)
	gsrv := grpc.NewServer(grpc.MaxRecvMsgSize(serverRecvSize(1 << 20)))
	api.RegisterBlockStoreServer(gsrv, New(Deps{
		NodeID:          "node-1",
		Store:           store,
		Cache:           cache.New(0),
		NodeSpec:        nodeSpec,
		MaxMessageBytes: 1 << 20,
		Ready:           func() bool { return true },
		Emit:            events.record,
		Sink:            sink.record,
		Log:             srvLog,
	}))
	go func() { _ = gsrv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		gsrv.Stop()
		store.Close()
	})
	return &env{
		Client:  api.NewBlockStoreClient(conn),
		DataDir: dir,
		Store:   store,
		Events:  events,
		Logs:    logs,
		stop: func() {
			conn.Close()
			gsrv.Stop()
		},
	}
}

func sinkReq(hash string) *api.SinkBlockRequest {
	return &api.SinkBlockRequest{NodeId: "decision-1", BlockHash: hash}
}

// TestSinkBlockInvokesSinkOrchestration 覆盖下沉端点触发编排（D76）：请求携带的
// 块哈希原样转交下沉编排，编排同步执行完后响应受理成功。
func TestSinkBlockInvokesSinkOrchestration(t *testing.T) {
	nodeSpec := baseSpec()
	stub := &sinkStub{}
	e := startServerWithSink(t, nodeSpec, stub)
	data := make([]byte, 64)
	if _, err := e.Client.PutBlock(context.Background(), putReq("hash-a", data, nodeSpec)); err != nil {
		t.Fatalf("put: %v", err)
	}
	resp, err := e.Client.SinkBlock(context.Background(), sinkReq("hash-a"))
	if err != nil {
		t.Fatalf("sinkblock: %v", err)
	}
	if resp == nil {
		t.Fatal("sinkblock response = nil, want acceptance")
	}
	if got := stub.taken(); len(got) != 1 || got[0] != "hash-a" {
		t.Fatalf("sink orchestration hashes = %v, want [hash-a]", got)
	}
	if accepted := e.Logs.byMsg("sinkblock accepted"); len(accepted) != 1 {
		t.Errorf("sinkblock accepted logs = %d, want 1", len(accepted))
	}
}

// TestSinkBlockAcceptsUnregisteredBlock 覆盖本地无该块的受理语义（D76、D50）：
// 端点不校验块存在性，哈希仍转交编排，响应按受理完成返回（D47）。
func TestSinkBlockAcceptsUnregisteredBlock(t *testing.T) {
	nodeSpec := baseSpec()
	stub := &sinkStub{}
	e := startServerWithSink(t, nodeSpec, stub)
	resp, err := e.Client.SinkBlock(context.Background(), sinkReq("missing"))
	if err != nil {
		t.Fatalf("sinkblock missing = %v, want acceptance", err)
	}
	if resp == nil {
		t.Fatal("sinkblock response = nil, want acceptance")
	}
	if got := stub.taken(); len(got) != 1 || got[0] != "missing" {
		t.Fatalf("sink orchestration hashes = %v, want [missing]", got)
	}
}

// TestSinkBlockAcceptsWithoutOrchestration 覆盖编排未接线的受理语义（D42）：
// Deps.Sink 为 nil 时端点按受理完成返回，不触发下沉。
func TestSinkBlockAcceptsWithoutOrchestration(t *testing.T) {
	e := startServer(t, baseSpec(), 1<<20, 256*4, true, 0)
	resp, err := e.Client.SinkBlock(context.Background(), sinkReq("hash-a"))
	if err != nil {
		t.Fatalf("sinkblock without sink = %v, want acceptance", err)
	}
	if resp == nil {
		t.Fatal("sinkblock response = nil, want acceptance")
	}
}

// writeStorageConfig 写最小合法配置 yaml（必填五项齐），extra 追加被测键（D252-D254）。
func writeStorageConfig(t *testing.T, extra string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "storage.yaml")
	base := "node_id: node-1\n" +
		"decision_endpoint: localhost:9200\n" +
		"data_dir: /tmp/kvferry-config-test-data\n" +
		"engine_endpoint: localhost:8000\n" +
		"capacity_bytes: 1073741824\n" +
		"role: local\n" +
		"remote_entry:\n" +
		"  - \"127.0.0.1:9100\"\n"
	if err := os.WriteFile(path, []byte(base+extra), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

// TestConfigDirectReadDefaultClosed 覆盖直读定档开关（D252）：缺省 false 关闭，
// 显式配置 true 生效。
func TestConfigDirectReadDefaultClosed(t *testing.T) {
	cfg, _, err := config.Load(writeStorageConfig(t, ""), nil)
	if err != nil {
		t.Fatalf("load default config: %v", err)
	}
	if cfg.DirectRead {
		t.Error("direct_read_enabled default = true, want false")
	}
	cfg, _, err = config.Load(writeStorageConfig(t, "direct_read_enabled: true\n"), nil)
	if err != nil {
		t.Fatalf("load config with direct enabled: %v", err)
	}
	if !cfg.DirectRead {
		t.Error("direct_read_enabled true not applied")
	}
}

// TestConfigSaveRateRatioValidation 覆盖 save_rate_ratio 校验（D253）：未配置取 0
// 限速关闭，负值与超过 1 的取值装配报错，合法正值生效。
func TestConfigSaveRateRatioValidation(t *testing.T) {
	cfg, _, err := config.Load(writeStorageConfig(t, ""), nil)
	if err != nil {
		t.Fatalf("load default config: %v", err)
	}
	if cfg.SaveRateRatio != 0 {
		t.Errorf("save_rate_ratio default = %v, want 0 (limiter off)", cfg.SaveRateRatio)
	}
	for _, bad := range []string{"save_rate_ratio: -0.1\n", "save_rate_ratio: 1.5\n"} {
		if _, _, err := config.Load(writeStorageConfig(t, bad), nil); err == nil {
			t.Errorf("save_rate_ratio %q accepted, want error", strings.TrimSpace(bad))
		}
	}
	cfg, _, err = config.Load(writeStorageConfig(t, "save_rate_ratio: 0.5\n"), nil)
	if err != nil {
		t.Fatalf("load config with ratio 0.5: %v", err)
	}
	if cfg.SaveRateRatio != 0.5 {
		t.Errorf("save_rate_ratio = %v, want 0.5", cfg.SaveRateRatio)
	}
}

// TestConfigSaveRateRatioZeroClosesLimiter 覆盖显式配置 0 关闭限速（D253）：显式
// 配置 0（非未配置）与未配置同效，装配不构造限速器，写入按盘能力执行。
func TestConfigSaveRateRatioZeroClosesLimiter(t *testing.T) {
	cfg, _, err := config.Load(writeStorageConfig(t, "save_rate_ratio: 0\n"), nil)
	if err != nil {
		t.Fatalf("load config with explicit zero ratio: %v", err)
	}
	if cfg.SaveRateRatio != 0 {
		t.Errorf("save_rate_ratio explicit zero = %v, want 0 (limiter off)", cfg.SaveRateRatio)
	}
}

// TestConfigPinGracePeriodValidation 覆盖段 pin 超期宽限校验（D254）：缺省 30s，
// 零、负与非时长取值装配报错，合法时长生效。
func TestConfigPinGracePeriodValidation(t *testing.T) {
	cfg, _, err := config.Load(writeStorageConfig(t, ""), nil)
	if err != nil {
		t.Fatalf("load default config: %v", err)
	}
	if cfg.PinGracePeriod != config.DefaultPinGracePeriod {
		t.Errorf("pin_grace_period default = %s, want %s", cfg.PinGracePeriod, config.DefaultPinGracePeriod)
	}
	for _, bad := range []string{"pin_grace_period: 0s\n", "pin_grace_period: -5s\n", "pin_grace_period: not-a-duration\n"} {
		if _, _, err := config.Load(writeStorageConfig(t, bad), nil); err == nil {
			t.Errorf("pin_grace_period %q accepted, want error", strings.TrimSpace(bad))
		}
	}
	cfg, _, err = config.Load(writeStorageConfig(t, "pin_grace_period: 45s\n"), nil)
	if err != nil {
		t.Fatalf("load config with grace 45s: %v", err)
	}
	if cfg.PinGracePeriod != 45*time.Second {
		t.Errorf("pin_grace_period = %s, want 45s", cfg.PinGracePeriod)
	}
}
