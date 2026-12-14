package server

import (
	"context"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/TheWor1d877/KVFerry/decision/internal/health"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
	"github.com/TheWor1d877/KVFerry/storage/api"
)

func startReporter(t *testing.T, rb *index.Rebuild, opts ...Option) (api.StorageReporterClient, *grpc.ClientConn) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gsrv := grpc.NewServer()
	api.RegisterStorageReporterServer(gsrv, NewReporter(rb, opts...))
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
	})
	return api.NewStorageReporterClient(conn), conn
}

func shardReq(node string, idx, total int64, entries ...*api.ManifestEntry) *api.ReportManifestRequest {
	return &api.ReportManifestRequest{
		NodeId:     node,
		ShardIndex: idx,
		ShardTotal: total,
		Entries:    entries,
	}
}

func entry(hash string, offset, blockBytes int64) *api.ManifestEntry {
	return &api.ManifestEntry{
		BlockKey:   testBlockKey(hash),
		BlockHash:  testHash(hash),
		Layer:      api.BlockLayer_BLOCK_LAYER_LOCAL,
		Offset:     offset,
		BlockBytes: blockBytes,
	}
}

func reporterSpec() index.Spec {
	return index.Spec{BlockBytes: 64, KVPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 0}
}

// TestShardsReplaceRegistration 覆盖逐片收齐替换登记（D41、D49）。
func TestShardsReplaceRegistration(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	client, _ := startReporter(t, rb)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := client.ReportManifest(ctx, shardReq("node-1", 0, 2, entry("hash-a", 71, 64), entry("hash-b", 298, 64))); err != nil {
		t.Fatalf("shard 0: %v", err)
	}
	if _, ok := ix.Lookup("node-1", testKey("hash-a")); ok {
		t.Error("single shard must not replace registration yet")
	}
	if _, err := client.ReportManifest(ctx, shardReq("node-1", 1, 2, entry("hash-c", 525, 64))); err != nil {
		t.Fatalf("shard 1: %v", err)
	}
	if _, ok := ix.Lookup("node-1", testKey("hash-a")); !ok {
		t.Error("hash-a missing after shards complete")
	}
	if _, ok := ix.Lookup("node-1", testKey("hash-c")); !ok {
		t.Error("hash-c missing after shards complete")
	}
	if rb.Open() {
		t.Error("window must close after the only node completes")
	}
}

// TestOutOfOrderShards 覆盖乱序到达按片记录（D49）。
func TestOutOfOrderShards(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	client, _ := startReporter(t, rb)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := client.ReportManifest(ctx, shardReq("node-1", 1, 2, entry("hash-b", 298, 64))); err != nil {
		t.Fatalf("shard 1: %v", err)
	}
	if _, err := client.ReportManifest(ctx, shardReq("node-1", 0, 2, entry("hash-a", 71, 64))); err != nil {
		t.Fatalf("shard 0: %v", err)
	}
	for _, hash := range []string{"hash-a", "hash-b"} {
		if _, ok := ix.Lookup("node-1", testKey(hash)); !ok {
			t.Errorf("%s missing after out-of-order completion", hash)
		}
	}
	if rb.Open() {
		t.Error("window must close after out-of-order completion")
	}
}

// TestWindowOpensAfterAllNodes 覆盖全部节点收齐后放行命中查询（D49、R32）。
func TestWindowOpensAfterAllNodes(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1", "node-2"})
	form := index.BuildForm(index.FormConfig{Spec: reporterSpec()})
	q := index.NewQuerier(ix, form, rb.Open, nil)
	client, _ := startReporter(t, rb)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := client.ReportManifest(ctx, shardReq("node-1", 0, 1, entry("hash-a", 71, 64))); err != nil {
		t.Fatalf("node-1 shard: %v", err)
	}
	if _, ok := q.Hit(testKey("hash-a"), reporterSpec()); ok {
		t.Error("hit while node-2 pending, want miss")
	}
	if _, err := client.ReportManifest(ctx, shardReq("node-2", 0, 1)); err != nil {
		t.Fatalf("node-2 shard: %v", err)
	}
	if _, ok := q.Hit(testKey("hash-a"), reporterSpec()); !ok {
		t.Error("hit after all nodes complete, want hit")
	}
}

// TestInvalidShardFormRejected 覆盖分片形态非法按 InvalidArgument 拒绝（D41）。
func TestInvalidShardFormRejected(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	client, _ := startReporter(t, rb)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for _, req := range []*api.ReportManifestRequest{
		{NodeId: "node-1", ShardIndex: 0, ShardTotal: 0},
		{NodeId: "node-1", ShardIndex: -1, ShardTotal: 2},
		{NodeId: "node-1", ShardIndex: 2, ShardTotal: 2},
		{NodeId: "", ShardIndex: 0, ShardTotal: 1},
		{NodeId: "node-1", ShardIndex: 0, ShardTotal: 1, Entries: []*api.ManifestEntry{{Offset: 71, BlockBytes: 64}}},
	} {
		if _, err := client.ReportManifest(ctx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("invalid form %v should be InvalidArgument, got %v", req, err)
		}
	}
	if _, err := client.ReportManifest(ctx, shardReq("node-x", 0, 1)); status.Code(err) != codes.InvalidArgument {
		t.Errorf("unregistered node should be InvalidArgument, got %v", err)
	}
}

// fakePins 是 pin 变更源的测试替身（D41、R25）。
type fakePins struct {
	mu    sync.Mutex
	pends []*api.PinChange
}

func (f *fakePins) Pending() []*api.PinChange {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*api.PinChange(nil), f.pends...)
}

// logRecorder 捕获决策侧日志消息，用于断言空闲节点恢复打点（D257、D320）。
type logRecorder struct {
	mu   sync.Mutex
	msgs []string
}

func (l *logRecorder) hook(_, msg string, _ telemetry.Fields, _ []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.msgs = append(l.msgs, msg)
}

func (l *logRecorder) count(msg string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, got := range l.msgs {
		if got == msg {
			n++
		}
	}
	return n
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// TestStreamEventsAckAndDisconnect 覆盖事件按 seq 推进确认、断流进疑似、重连续传（D41、D47、D51）。
func TestStreamEventsAckAndDisconnect(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	ap := index.NewApplier(ix)
	tracker := health.NewTracker(30*time.Second, 30*time.Second)
	client, _ := startReporter(t, rb, WithIndex(ix), WithApplier(ap), WithHealth(tracker))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	send := func(seq int64, hash string) int64 {
		t.Helper()
		if err := stream.Send(&api.StorageEvent{Kind: index.KindRegister, NodeId: "node-1", Seq: seq, BlockKey: testBlockKey(hash), BlockHash: testHash(hash), Layer: api.BlockLayer_BLOCK_LAYER_LOCAL}); err != nil {
			t.Fatalf("send seq %d: %v", seq, err)
		}
		ack, err := stream.Recv()
		if err != nil {
			t.Fatalf("recv ack for seq %d: %v", seq, err)
		}
		return ack.GetLastConfirmedSeq()
	}
	if got := send(1, "hash-a"); got != 1 {
		t.Fatalf("ack 1 = %d, want 1", got)
	}
	if got := send(2, "hash-b"); got != 2 {
		t.Fatalf("ack 2 = %d, want 2", got)
	}
	if _, ok := ix.Lookup("node-1", testKey("hash-a")); !ok {
		t.Fatal("hash-a must be registered by event")
	}

	// 断流：服务端观测到流断开，节点进疑似（D51）。
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("close send: %v", err)
	}
	waitFor(t, "suspect after stream break", func() bool { return tracker.State("node-1") == health.StateSuspect })

	// 重连补传：确认位保持在 2，新事件继续推进（D47）。
	stream2, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("reopen stream: %v", err)
	}
	if err := stream2.Send(&api.StorageEvent{Kind: index.KindRegister, NodeId: "node-1", Seq: 3, BlockKey: testBlockKey("hash-c"), BlockHash: testHash("hash-c"), Layer: api.BlockLayer_BLOCK_LAYER_LOCAL}); err != nil {
		t.Fatalf("send seq 3: %v", err)
	}
	ack, err := stream2.Recv()
	if err != nil {
		t.Fatalf("recv ack for seq 3: %v", err)
	}
	if ack.GetLastConfirmedSeq() != 3 {
		t.Fatalf("ack after reconnect = %d, want 3", ack.GetLastConfirmedSeq())
	}
	if _, ok := ix.Lookup("node-1", testKey("hash-c")); !ok {
		t.Fatal("hash-c must be registered by event after reconnect")
	}
	if err := stream2.CloseSend(); err != nil {
		t.Fatalf("close send: %v", err)
	}
}

// TestHeartbeatReconcileAndRespond 覆盖心跳对账补登与注销、pin 变更下发（D41、D48、D54）。
func TestHeartbeatReconcileAndRespond(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	// 悬空登记：盘上已无对应段，等心跳收齐后注销（D54）。
	ix.Insert("node-1", testKey("hash-stale"), index.Record{Layer: api.BlockLayer_BLOCK_LAYER_LOCAL})
	pins := &fakePins{pends: []*api.PinChange{{BlockKey: testBlockKey("hash-p"), BlockHash: testHash("hash-p"), Pinned: true, PinTtlS: 30}}}
	client, _ := startReporter(t, rb, WithIndex(ix), WithPins(pins))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	mk := func(idx, total int64, hashes ...string) *api.HeartbeatRequest {
		req := &api.HeartbeatRequest{NodeId: "node-1", CapacityWatermark: 0.4, ShardIndex: idx, ShardTotal: total}
		for _, h := range hashes {
			req.Entries = append(req.Entries, &api.ManifestEntry{BlockKey: testBlockKey(h), BlockHash: testHash(h), Layer: api.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 71, BlockBytes: 64})
		}
		return req
	}
	// 两片心跳：片 0 补登 hash-a，片 1 补登 hash-b；收齐后注销悬空的 hash-stale（D54）。
	if _, err := client.Heartbeat(ctx, mk(0, 2, "hash-a")); err != nil {
		t.Fatalf("heartbeat shard 0: %v", err)
	}
	if _, ok := ix.Lookup("node-1", testKey("hash-a")); !ok {
		t.Fatal("hash-a must be inserted by heartbeat reconciliation")
	}
	resp, err := client.Heartbeat(ctx, mk(1, 2, "hash-b"))
	if err != nil {
		t.Fatalf("heartbeat shard 1: %v", err)
	}
	if _, ok := ix.Lookup("node-1", testKey("hash-b")); !ok {
		t.Fatal("hash-b must be inserted by heartbeat reconciliation")
	}
	if _, ok := ix.Lookup("node-1", testKey("hash-stale")); ok {
		t.Fatal("hash-stale must be deleted after all shards arrived")
	}
	if !resp.GetFullRereport() {
		t.Error("full rereport must be true while rebuild window is open")
	}
	if len(resp.GetPinChanges()) != 1 || resp.GetPinChanges()[0].GetBlockHash() != testHash("hash-p") {
		t.Errorf("pin changes = %+v, want one change for hash-p", resp.GetPinChanges())
	}
	// 下一周期单片：收齐即注销，清单里没有的 hash-b 被删除（D54）。
	if _, err := client.Heartbeat(ctx, mk(0, 1, "hash-a")); err != nil {
		t.Fatalf("heartbeat next cycle: %v", err)
	}
	if _, ok := ix.Lookup("node-1", testKey("hash-b")); ok {
		t.Fatal("hash-b must be deleted after single-shard cycle")
	}
}

// TestHeartbeatFullRereportDuringRebuild 覆盖重建窗口开着时心跳响应带全量重报请求（D49）。
func TestHeartbeatFullRereportDuringRebuild(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	client, _ := startReporter(t, rb, WithIndex(ix))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req := &api.HeartbeatRequest{NodeId: "node-1", ShardIndex: 0, ShardTotal: 1}
	resp, err := client.Heartbeat(ctx, req)
	if err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	if !resp.GetFullRereport() {
		t.Error("full rereport must be requested while rebuild window is open")
	}
}

// TestResyncEventTriggersFullRereportFlow 覆盖缓冲溢出置 resync 的全链路（D47、D49）：
// 事件带 resync 标志出网，决策置节点待重建并在下一次心跳响应回全量重报请求，节点重报
// 逐片收齐后 resync 清除、MarkRebuilt 生效、命中查询恢复，链路收敛。
func TestResyncEventTriggersFullRereportFlow(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	ap := index.NewApplier(ix)
	client, _ := startReporter(t, rb, WithIndex(ix), WithApplier(ap))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 空片清单收齐关窗，让后续全量重报请求只能由 resync 驱动（D49）。
	if _, err := client.ReportManifest(ctx, &api.ReportManifestRequest{NodeId: "node-1", ShardIndex: 0, ShardTotal: 1}); err != nil {
		t.Fatalf("close window: %v", err)
	}
	if resp, err := client.Heartbeat(ctx, &api.HeartbeatRequest{NodeId: "node-1", ShardIndex: 0, ShardTotal: 1}); err != nil || resp.GetFullRereport() {
		t.Fatalf("heartbeat before resync err=%v full=%v, want no rereport request", err, resp.GetFullRereport())
	}

	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	send := func(kind string, seq int64, hash string, resync bool) int64 {
		t.Helper()
		if err := stream.Send(&api.StorageEvent{Kind: kind, NodeId: "node-1", Seq: seq, BlockKey: testBlockKey(hash), BlockHash: testHash(hash), Layer: api.BlockLayer_BLOCK_LAYER_LOCAL, Resync: resync}); err != nil {
			t.Fatalf("send seq %d: %v", seq, err)
		}
		ack, err := stream.Recv()
		if err != nil {
			t.Fatalf("recv ack for seq %d: %v", seq, err)
		}
		return ack.GetLastConfirmedSeq()
	}
	if got := send(index.KindRegister, 1, "hash-a", false); got != 1 {
		t.Fatalf("ack 1 = %d, want 1", got)
	}
	// 注入缓冲溢出：事件带 resync 标志出网，决策置节点待重建（D47）。
	if got := send(index.KindRegister, 5, "hash-b", true); got != 5 {
		t.Fatalf("ack 5 = %d, want 5 (flagged event still acked)", got)
	}
	if !ap.Resync("node-1") {
		t.Fatal("flagged event must put node into resync")
	}
	// 重报期间该节点新事件照常接收按待重建处理：evict 只推进确认位不更新登记（D47）。
	if got := send(index.KindEvict, 6, "hash-a", false); got != 6 {
		t.Fatalf("ack 6 = %d, want 6", got)
	}
	if _, ok := ix.Lookup("node-1", testKey("hash-a")); !ok {
		t.Fatal("event during resync must not update registration")
	}
	// 重报期间新登记事件同样不进索引，等全量重报清位（D47）。
	if got := send(index.KindRegister, 7, "hash-stale", false); got != 7 {
		t.Fatalf("ack 7 = %d, want 7", got)
	}
	if _, ok := ix.Lookup("node-1", testKey("hash-stale")); ok {
		t.Fatal("register during resync must not enter the index")
	}

	// 下一次心跳响应携带全量重报请求（D47）。
	resp, err := client.Heartbeat(ctx, &api.HeartbeatRequest{NodeId: "node-1", ShardIndex: 0, ShardTotal: 1})
	if err != nil {
		t.Fatalf("heartbeat after resync: %v", err)
	}
	if !resp.GetFullRereport() {
		t.Fatal("heartbeat must request full rereport while node is in resync")
	}

	// 节点全量重报逐片上报，收齐后 resync 清除、MarkRebuilt 生效（D47、D49）。
	if _, err := client.ReportManifest(ctx, &api.ReportManifestRequest{
		NodeId: "node-1", ShardIndex: 0, ShardTotal: 2,
		Entries: []*api.ManifestEntry{{BlockKey: testBlockKey("hash-a"), BlockHash: testHash("hash-a"), Layer: api.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 71, BlockBytes: 64}},
	}); err != nil {
		t.Fatalf("rereport shard 0: %v", err)
	}
	if _, err := client.ReportManifest(ctx, &api.ReportManifestRequest{
		NodeId: "node-1", ShardIndex: 1, ShardTotal: 2,
		Entries: []*api.ManifestEntry{{BlockKey: testBlockKey("hash-b"), BlockHash: testHash("hash-b"), Layer: api.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 298, BlockBytes: 64}},
	}); err != nil {
		t.Fatalf("rereport shard 1: %v", err)
	}
	if ap.Resync("node-1") {
		t.Fatal("resync must be cleared after full rereport completed")
	}
	// 集合与重报清单一致，resync 期间的新登记与旧登记都不留（D47、D280）。
	if got, want := ix.Keys("node-1"), []index.Key{testKey("hash-a"), testKey("hash-b")}; !reflect.DeepEqual(got, want) {
		t.Fatalf("keys = %v, want %v after full rereport", got, want)
	}

	// 命中查询恢复，登记以重报清单为准（D51）。
	form := index.BuildForm(index.FormConfig{Spec: reporterSpec()})
	q := index.NewQuerier(ix, form, rb.Open, nil)
	for _, hash := range []string{"hash-a", "hash-b"} {
		if _, ok := q.Hit(testKey(hash), reporterSpec()); !ok {
			t.Fatalf("hit for %s after rereport, want hit", hash)
		}
	}
	// 链路收敛：resync 清除后心跳不再请求重报（D47）。
	if resp, err := client.Heartbeat(ctx, &api.HeartbeatRequest{NodeId: "node-1", ShardIndex: 0, ShardTotal: 1}); err != nil || resp.GetFullRereport() {
		t.Fatalf("heartbeat after rereport err=%v full=%v, want no rereport request", err, resp.GetFullRereport())
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("close send: %v", err)
	}
}

// reporterClock 是可推进的注入时钟：心跳驱动失联恢复用注入时钟验证滞回边界（D257）。
type reporterClock struct{ cur time.Time }

func (c *reporterClock) Now() time.Time          { return c.cur }
func (c *reporterClock) Advance(d time.Duration) { c.cur = c.cur.Add(d) }

// TestHeartbeatRecoversSilentReconnect 覆盖静默重连恢复（D257）：节点断流进疑似后
// 不建事件流，心跳直接驱动失联状态机迁滞回，滞回期满回正常。
func TestHeartbeatRecoversSilentReconnect(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	clk := &reporterClock{cur: time.Unix(0, 0)}
	tracker := health.NewTrackerWithClock(30*time.Second, 30*time.Second, clk.Now)
	client, _ := startReporter(t, rb, WithHealth(tracker))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 静默重连：节点无块写入事件可报，服务端等不到事件流首条事件。
	tracker.Disconnected("node-1")
	if !tracker.Unhealthy() {
		t.Fatal("suspect node must count as unhealthy")
	}

	// 心跳到达驱动恢复：迁滞回（D257）。
	if _, err := client.Heartbeat(ctx, &api.HeartbeatRequest{NodeId: "node-1", ShardIndex: 0, ShardTotal: 1}); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	if got := tracker.State("node-1"); got != health.StateHysteresis {
		t.Fatalf("state after heartbeat = %s, want hysteresis", got)
	}

	// 时钟推进超过滞回周期：回正常，健康。
	clk.Advance(30 * time.Second)
	if got := tracker.State("node-1"); got != health.StateNormal {
		t.Fatalf("state after hysteresis = %s, want normal", got)
	}
	if tracker.Unhealthy() {
		t.Fatal("recovered node must not count as unhealthy")
	}
}

// TestHeartbeatReconnectThenStreamBreakReturnsSuspect 覆盖心跳恢复与流断开的时序
// 对称（D257）：心跳驱动 Reconnected 进滞回后事件流建立再断开，defer 的
// Disconnected 按到达序覆盖恢复，节点回疑似。
func TestHeartbeatReconnectThenStreamBreakReturnsSuspect(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	tracker := health.NewTracker(30*time.Second, 30*time.Second)
	client, _ := startReporter(t, rb, WithHealth(tracker))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	tracker.Disconnected("node-1")
	if _, err := client.Heartbeat(ctx, &api.HeartbeatRequest{NodeId: "node-1", ShardIndex: 0, ShardTotal: 1}); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	if got := tracker.State("node-1"); got != health.StateHysteresis {
		t.Fatalf("state after heartbeat = %s, want hysteresis", got)
	}

	// 事件流绑定节点后断开：流 defer 的 Disconnected 按到达序生效（D257）。
	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	if err := stream.Send(&api.StorageEvent{Kind: index.KindRegister, NodeId: "node-1", Seq: 1, BlockKey: testBlockKey("hash-a"), BlockHash: testHash("hash-a"), Layer: api.BlockLayer_BLOCK_LAYER_LOCAL}); err != nil {
		t.Fatalf("send event: %v", err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("close send: %v", err)
	}
	waitFor(t, "suspect after stream break", func() bool { return tracker.State("node-1") == health.StateSuspect })
}

// TestHeartbeatFullRereportOnGap 覆盖决策观测跳号后下一次心跳响应回全量重报请求（D47）：
// 跳号由应用器自置 resync，心跳响应据此逐节点判定回全量重报请求。
func TestHeartbeatFullRereportOnGap(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	ap := index.NewApplier(ix)
	client, _ := startReporter(t, rb, WithIndex(ix), WithApplier(ap))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 关窗后全量重报请求只能由跳号自置的 resync 驱动（D49）。
	if _, err := client.ReportManifest(ctx, &api.ReportManifestRequest{NodeId: "node-1", ShardIndex: 0, ShardTotal: 1}); err != nil {
		t.Fatalf("close window: %v", err)
	}

	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	for _, seq := range []int64{1, 3} {
		if err := stream.Send(&api.StorageEvent{Kind: index.KindRegister, NodeId: "node-1", Seq: seq, BlockKey: testBlockKey("hash-a"), BlockHash: testHash("hash-a"), Layer: api.BlockLayer_BLOCK_LAYER_LOCAL}); err != nil {
			t.Fatalf("send seq %d: %v", seq, err)
		}
		ack, err := stream.Recv()
		if err != nil {
			t.Fatalf("recv ack for seq %d: %v", seq, err)
		}
		if ack.GetLastConfirmedSeq() != seq {
			t.Fatalf("ack for seq %d = %d, want %d", seq, ack.GetLastConfirmedSeq(), seq)
		}
	}
	if !ap.Resync("node-1") {
		t.Fatal("gap must set resync")
	}
	resp, err := client.Heartbeat(ctx, &api.HeartbeatRequest{NodeId: "node-1", ShardIndex: 0, ShardTotal: 1})
	if err != nil {
		t.Fatalf("heartbeat after gap: %v", err)
	}
	if !resp.GetFullRereport() {
		t.Fatal("heartbeat must request full rereport after gap")
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("close send: %v", err)
	}
}

// TestIdleStreamMetadataBindsNodeOnDisconnect 覆盖空闲事件流按 metadata 绑定节点
// （D320）：不发任何事件，连接建立即绑定，关闭发送端后节点进疑似。
func TestIdleStreamMetadataBindsNodeOnDisconnect(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	clk := &reporterClock{cur: time.Unix(0, 0)}
	tracker := health.NewTrackerWithClock(30*time.Second, 30*time.Second, clk.Now)
	client, _ := startReporter(t, rb, WithHealth(tracker))
	base, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx := metadata.AppendToOutgoingContext(base, "x-kvferry-node-id", "node-1")

	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	// 空闲流：不发事件，直接关闭发送端。
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("close send: %v", err)
	}
	waitFor(t, "suspect after idle stream break", func() bool { return tracker.State("node-1") == health.StateSuspect })
}

// TestWhitespaceMetadataFallsBackToFirstEvent 覆盖纯空白 metadata 按缺失处理（D320）：
// trim 后为空回退首条事件绑定，事件不被静默丢弃并照常回确认。
func TestWhitespaceMetadataFallsBackToFirstEvent(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	ap := index.NewApplier(ix)
	client, _ := startReporter(t, rb, WithIndex(ix), WithApplier(ap))
	base, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx := metadata.AppendToOutgoingContext(base, "x-kvferry-node-id", "   ")

	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	if err := stream.Send(&api.StorageEvent{Kind: index.KindRegister, NodeId: "node-1", Seq: 1, BlockKey: testBlockKey("hash-a"), BlockHash: testHash("hash-a"), Layer: api.BlockLayer_BLOCK_LAYER_LOCAL}); err != nil {
		t.Fatalf("send event: %v", err)
	}
	ack, err := stream.Recv()
	if err != nil {
		t.Fatalf("recv ack (whitespace metadata must fall back to first event): %v", err)
	}
	if ack.GetLastConfirmedSeq() != 1 {
		t.Fatalf("ack = %d, want 1", ack.GetLastConfirmedSeq())
	}
	if _, ok := ix.Lookup("node-1", testKey("hash-a")); !ok {
		t.Fatal("event must be applied after whitespace metadata fallback")
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("close send: %v", err)
	}
}

// TestIdleStreamHeartbeatEmitsRecoveredLog 覆盖空闲流断开后心跳驱动恢复并出
// `node recovered` 日志（D257、D320）：心跳在 Reconnected 之后做一次状态求值，
// 滞回期满的节点不再依赖事件流事件触发惰性迁移。
func TestIdleStreamHeartbeatEmitsRecoveredLog(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	clk := &reporterClock{cur: time.Unix(0, 0)}
	rec := &logRecorder{}
	tracker := health.NewTrackerWithClock(30*time.Second, 30*time.Second, clk.Now, telemetry.NewWithHook(rec.hook))
	client, _ := startReporter(t, rb, WithHealth(tracker))
	base, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx := metadata.AppendToOutgoingContext(base, "x-kvferry-node-id", "node-1")

	stream, err := client.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("close send: %v", err)
	}
	waitFor(t, "suspect after idle stream break", func() bool { return tracker.State("node-1") == health.StateSuspect })

	// 心跳驱动迁滞回；滞回周期满后下一次心跳做状态求值，迁正常并打 recovered。
	clk.Advance(30 * time.Second)
	if _, err := client.Heartbeat(ctx, &api.HeartbeatRequest{NodeId: "node-1", ShardIndex: 0, ShardTotal: 1}); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	if got := tracker.State("node-1"); got != health.StateHysteresis {
		t.Fatalf("state after heartbeat = %s, want hysteresis", got)
	}
	clk.Advance(30 * time.Second)
	if _, err := client.Heartbeat(ctx, &api.HeartbeatRequest{NodeId: "node-1", ShardIndex: 0, ShardTotal: 1}); err != nil {
		t.Fatalf("heartbeat after hysteresis: %v", err)
	}
	// 先断言日志再看状态：State 自身也会触发惰性求值，先读状态就不能证明日志来自心跳。
	if got := rec.count("node recovered"); got != 1 {
		t.Fatalf("node recovered logs = %d, want 1", got)
	}
	if got := tracker.State("node-1"); got != health.StateNormal {
		t.Fatalf("state after hysteresis = %s, want normal", got)
	}
}

// TestRereportFromConfiguredNodeAfterWindowClosed 覆盖窗口关闭后名单内节点启动
// 重报按单节点重报接纳、索引整体替换，名单外节点仍拒绝（D320、D49）。
func TestRereportFromConfiguredNodeAfterWindowClosed(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	client, _ := startReporter(t, rb)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 空清单收齐关窗，登记为空。
	if _, err := client.ReportManifest(ctx, shardReq("node-1", 0, 1)); err != nil {
		t.Fatalf("close window: %v", err)
	}
	if rb.Open() {
		t.Fatal("window must be closed")
	}

	// 名单内节点启动重报：不经心跳 Enqueue，直接逐片上报。
	if _, err := client.ReportManifest(ctx, shardReq("node-1", 0, 2, entry("hash-a", 71, 64))); err != nil {
		t.Fatalf("configured node rereport shard 0: %v", err)
	}
	if _, err := client.ReportManifest(ctx, shardReq("node-1", 1, 2, entry("hash-b", 298, 64))); err != nil {
		t.Fatalf("configured node rereport shard 1: %v", err)
	}
	for _, hash := range []string{"hash-a", "hash-b"} {
		if _, ok := ix.Lookup("node-1", testKey(hash)); !ok {
			t.Fatalf("%s missing after startup rereport", hash)
		}
	}
	if rb.Open() {
		t.Fatal("window must stay closed after single-node rereport")
	}

	// 名单外节点仍拒绝，不放宽为任意节点。
	if _, err := client.ReportManifest(ctx, shardReq("node-x", 0, 1)); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unregistered node rereport err = %v, want InvalidArgument", err)
	}
}
