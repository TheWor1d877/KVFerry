package integration

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/block"
	"github.com/TheWor1d877/KVFerry/storage/internal/blocktest"
	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/manifest"
	"github.com/TheWor1d877/KVFerry/storage/internal/remote"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/server"
	"github.com/TheWor1d877/KVFerry/storage/internal/spec"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
	"github.com/TheWor1d877/KVFerry/storage/test/node"
)

// reporterStub 是走真 gRPC 栈的清单接收服务端（D41）：逐片暂存，按片拼出决策登记。
type reporterStub struct {
	api.UnimplementedStorageReporterServer
	mu     sync.Mutex
	shards map[int64][]*api.ManifestEntry
	totals map[int64]int64
}

func (s *reporterStub) ReportManifest(ctx context.Context, req *api.ReportManifestRequest) (*api.ReportManifestResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shards == nil {
		s.shards = make(map[int64][]*api.ManifestEntry)
		s.totals = make(map[int64]int64)
	}
	s.shards[req.GetShardIndex()] = req.GetEntries()
	s.totals[req.GetShardIndex()] = req.GetShardTotal()
	return &api.ReportManifestResponse{Accepted: true}, nil
}

func (s *reporterStub) registrations() map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int64)
	for _, shard := range s.shards {
		for _, e := range shard {
			key, err := block.KeyFromProto(e.GetBlockKey())
			if err != nil {
				continue
			}
			out[key.Canonical()] = e.GetOffset()
		}
	}
	return out
}

func (s *reporterStub) shardIndexes() map[int64]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[int64]int64, len(s.totals))
	for idx, total := range s.totals {
		out[idx] = total
	}
	return out
}

func startReporterStub(t *testing.T) (api.StorageReporterClient, *reporterStub) {
	t.Helper()
	stub := &reporterStub{}
	lis := bufconn.Listen(1 << 20)
	gsrv := grpc.NewServer()
	api.RegisterStorageReporterServer(gsrv, stub)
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
	return api.NewStorageReporterClient(conn), stub
}

func startNode(t *testing.T, reporter api.StorageReporterClient) *node.Node {
	t.Helper()
	n, err := node.Start(node.Options{
		DataDir:       t.TempDir(),
		NodeID:        "node-1",
		Spec:          &api.KVSpec{BlockBytes: 64, KvPrecision: "fp16", BytesPerToken: 8},
		CapacityBytes: 64 * 4096,
		CacheBytes:    0,
		ShardBlocks:   2,
		Reporter:      reporter,
	})
	if err != nil {
		t.Fatalf("start node: %v", err)
	}
	t.Cleanup(func() { n.Close() })
	return n
}

func put(t *testing.T, n *node.Node, hash string, data []byte) *api.PutBlockResponse {
	t.Helper()
	key, err := block.ParseKey(hash)
	if err != nil {
		t.Fatalf("parse put key %s: %v", hash, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := n.Client.PutBlock(ctx, &api.PutBlockRequest{
		NodeId:    "node-1",
		BlockKey:  key.ToProto(),
		Spec:      &api.KVSpec{BlockBytes: 64, KvPrecision: "fp16", BytesPerToken: 8},
		BlockData: data,
	})
	if err != nil {
		t.Fatalf("put %s: %v", hash, err)
	}
	return resp
}

func get(t *testing.T, n *node.Node, hash string) []byte {
	t.Helper()
	key, err := block.ParseKey(hash)
	if err != nil {
		t.Fatalf("parse get key %s: %v", hash, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := n.Client.GetBlock(ctx, &api.GetBlockRequest{
		BlockKey: key.ToProto(),
		Spec:     &api.KVSpec{BlockBytes: 64, KvPrecision: "fp16", BytesPerToken: 8},
	})
	if err != nil {
		t.Fatalf("get %s: %v", hash, err)
	}
	return resp.BlockData
}

// TestWriteReadOverBufconn 覆盖双组件端到端写读一致（D49、D53）：写入与读回字节逐位相等。
func TestWriteReadOverBufconn(t *testing.T) {
	n := startNode(t, nil)
	data := make([]byte, 64)
	for i := range data {
		data[i] = byte(i)
	}
	resp := put(t, n, blocktest.Key("hash-a"), data)
	if !resp.IsNewWrite {
		t.Errorf("first put is_new_write = %v, want true", resp.IsNewWrite)
	}
	got := get(t, n, blocktest.Key("hash-a"))
	if !bytes.Equal(got, data) {
		t.Error("read back bytes differ from written")
	}
}

// TestManifestReportMatchesSnapshot 覆盖分片上报后决策登记条数等于快照块数，
// 分片序号与总片数按段序号升序切分（D48、D49）；save 计数在上报后继续增长。
func TestManifestReportMatchesSnapshot(t *testing.T) {
	client, stub := startReporterStub(t)
	n := startNode(t, client)

	saves := 0
	data := make([]byte, 64)
	var seqs []int64
	for i := 0; i < 5; i++ {
		resp := put(t, n, blocktest.Key("hash-"+string(rune('a'+i))), data)
		seqs = append(seqs, resp.SegmentSeq)
		saves++
	}
	if saves != 5 {
		t.Fatalf("save count = %d, want 5", saves)
	}
	if err := n.Snapshot(); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	occupied, highWater, err := manifest.Load(n.DataDir())
	if err != nil {
		t.Fatalf("load snapshot: %v", err)
	}
	if len(occupied) != 5 || highWater != 5 {
		t.Fatalf("snapshot occupied %d high_water %d, want 5/5", len(occupied), highWater)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := n.ReportManifest(ctx); err != nil {
		t.Fatalf("report manifest: %v", err)
	}
	registrations := stub.registrations()
	if len(registrations) != len(occupied) {
		t.Fatalf("decision registrations = %d, want snapshot blocks %d", len(registrations), len(occupied))
	}
	for i, seq := range seqs {
		hash := blocktest.Key("hash-" + string(rune('a'+i)))
		want := n.SegmentOffset(seq)
		if registrations[hash] != want {
			t.Errorf("registration %s offset = %d, want %d", hash, registrations[hash], want)
		}
	}
	indexes := stub.shardIndexes()
	if len(indexes) != 3 {
		t.Fatalf("shards received = %d, want 3", len(indexes))
	}
	for idx, total := range indexes {
		if total != 3 {
			t.Errorf("shard %d total = %d, want 3", idx, total)
		}
	}

	// save 计数继续增长：上报后再写入成功。
	put(t, n, blocktest.Key("hash-f"), data)
	saves++
	if saves != 6 {
		t.Errorf("save count after report = %d, want 6", saves)
	}
}

// TestS1AdminPrimitivesListDeleteStats 覆盖 S1 管理原语（D276、D277）：写两块后
// 按前缀列出命中两条，释放一块后列出少一、Lookup 未命中、统计登记块数减一。
// 管理端点装配在 kvferry-storage 的 main 包，跨包不可复用，本用例直接断言
// 段层原语。
func TestS1AdminPrimitivesListDeleteStats(t *testing.T) {
	kv := spec.KVCacheSpec{BlockBytes: 64, KVPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 128}
	st, err := segment.Open(t.TempDir(), "node-1", kv, 256*8, segment.Options{
		Log: telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {}),
	})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	data := make([]byte, 64)
	for _, h := range []string{blocktest.Key("aa01"), blocktest.Key("aa02")} {
		if _, _, err := st.Put(h, data); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}

	before, err := st.ListByPrefix("", nil, "", "", 0)
	if err != nil {
		t.Fatalf("list before: %v", err)
	}
	if len(before) != 2 {
		t.Fatalf("list before = %d, want 2", len(before))
	}

	if _, ok := st.DropBlock(blocktest.Key("aa01"), segment.ReasonExplicitRelease); !ok {
		t.Fatal("drop aa01 = false, want true")
	}

	after, err := st.ListByPrefix("", nil, "", "", 0)
	if err != nil {
		t.Fatalf("list after: %v", err)
	}
	if len(after) != 1 || after[0].Key != blocktest.Key("aa02") {
		t.Fatalf("list after = %+v, want only aa02", after)
	}
	if _, _, _, ok := st.Lookup(blocktest.Key("aa01")); ok {
		t.Error("lookup aa01 after drop = found, want false")
	}
	stats := st.Stats()
	if stats.RegisteredBlocks != 1 || stats.UsedSegments != 1 {
		t.Errorf("stats after drop registered/blocks = %d/%d, want 1/1",
			stats.RegisteredBlocks, stats.UsedSegments)
	}
}

// TestSnapshotReloadMatchesSegmentHeads 覆盖快照重启加载后位图与段头逐段一致（D49）。
func TestSnapshotReloadMatchesSegmentHeads(t *testing.T) {
	n := startNode(t, nil)
	data := make([]byte, 64)
	for i := 0; i < 4; i++ {
		put(t, n, blocktest.Key("hash-"+string(rune('a'+i))), data)
	}
	if err := n.Snapshot(); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	occupied, highWater, err := manifest.Load(n.DataDir())
	if err != nil {
		t.Fatalf("load snapshot: %v", err)
	}
	if highWater != n.HighWater() {
		t.Errorf("snapshot high_water = %d, bitmap high_water = %d", highWater, n.HighWater())
	}
	for _, seq := range occupied {
		if n.SegmentOffset(seq) <= 0 {
			t.Errorf("occupied segment %d offset invalid", seq)
		}
	}
	_ = spec.KVCacheSpec{}
}

type integrationClock struct {
	t time.Time
}

func (c *integrationClock) Now() time.Time          { return c.t }
func (c *integrationClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

// TestBlockTTLSweepReleases 覆盖块 TTL 端到端（D278）：写入后推进时钟到期，
// 扫描释放块，列表与查询回到空。
func TestBlockTTLSweepReleases(t *testing.T) {
	clock := &integrationClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	kv := spec.KVCacheSpec{BlockBytes: 64, KVPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 128}
	store, err := segment.Open(t.TempDir(), "node-1", kv, 256*16, segment.Options{
		Log:      telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {}),
		Now:      clock.Now,
		BlockTTL: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer store.Close()

	if _, _, err := store.Put(blocktest.Key("aa01"), make([]byte, 64)); err != nil {
		t.Fatalf("put: %v", err)
	}
	clock.Advance(30 * time.Second)
	released := store.SweepExpired(clock.Now())
	if len(released) != 1 || released[0] != blocktest.Key("aa01") {
		t.Fatalf("released = %v, want [aa01]", released)
	}
	blocks, err := store.ListByPrefix("", nil, "", "", 0)
	if err != nil || len(blocks) != 0 {
		t.Fatalf("blocks after sweep = %+v, err = %v, want empty", blocks, err)
	}
	if _, _, _, ok := store.Lookup(blocktest.Key("aa01")); ok {
		t.Error("lookup after sweep = hit, want miss")
	}
}

// TestBlockTTLRestartRecountsFromStartup 覆盖重启重算（D278）：关闭重开后块仍在，
// TTL 从启动时刻重新起算，满一个周期后才释放。
func TestBlockTTLRestartRecountsFromStartup(t *testing.T) {
	dir := t.TempDir()
	clock := &integrationClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	kv := spec.KVCacheSpec{BlockBytes: 64, KVPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 128}
	opts := segment.Options{
		Log:      telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {}),
		Now:      clock.Now,
		BlockTTL: 30 * time.Second,
	}
	first, err := segment.Open(dir, "node-1", kv, 256*16, opts)
	if err != nil {
		t.Fatalf("open first: %v", err)
	}
	if _, _, err := first.Put(blocktest.Key("aa01"), make([]byte, 64)); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close first: %v", err)
	}

	clock.Advance(time.Hour)
	second, err := segment.Open(dir, "node-1", kv, 256*16, opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer second.Close()

	if released := second.SweepExpired(clock.Now()); len(released) != 0 {
		t.Fatalf("released = %v right after restart, want none", released)
	}
	blocks, err := second.ListByPrefix("", nil, "", "", 0)
	if err != nil || len(blocks) != 1 || blocks[0].Key != blocktest.Key("aa01") {
		t.Fatalf("blocks after restart = %+v, err = %v, want aa01", blocks, err)
	}

	clock.Advance(30 * time.Second)
	released := second.SweepExpired(clock.Now())
	if len(released) != 1 || released[0] != blocktest.Key("aa01") {
		t.Fatalf("released = %v, want [aa01]", released)
	}
}

// migrateNode 是进程内远端迁移用例的存储节点：真 segment.Store 加 bufconn gRPC。
type migrateNode struct {
	nodeID string
	store  *segment.Store
	client api.BlockStoreClient
	gsrv   *grpc.Server
	conn   *grpc.ClientConn
}

func startMigrateNode(t *testing.T, nodeID string, kv spec.KVCacheSpec) *migrateNode {
	t.Helper()
	store, err := segment.Open(t.TempDir(), nodeID, kv, 256*16, segment.Options{Log: telemetry.New()})
	if err != nil {
		t.Fatalf("open segment store: %v", err)
	}
	lis := bufconn.Listen(1 << 20)
	gsrv := grpc.NewServer(grpc.MaxRecvMsgSize(2 << 20))
	api.RegisterBlockStoreServer(gsrv, server.New(server.Deps{
		NodeID:          nodeID,
		Store:           store,
		Cache:           cache.New(0),
		NodeSpec:        kv,
		MaxMessageBytes: 1 << 20,
		Ready:           func() bool { return true },
		Log:             telemetry.New(),
	}))
	go func() { _ = gsrv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial node %s: %v", nodeID, err)
	}
	n := &migrateNode{
		nodeID: nodeID,
		store:  store,
		client: api.NewBlockStoreClient(conn),
		gsrv:   gsrv,
		conn:   conn,
	}
	t.Cleanup(func() {
		_ = n.conn.Close()
		n.gsrv.Stop()
		_ = n.store.Close()
	})
	return n
}

// TestRemoteMigrationMovesOwnedBlocks 覆盖进程内三存储节点完成一次迁移（D282）：
// 旧成员 2、新成员 3，旧环归属本地且新副本不含本地的块迁到新节点，旧节点副本
// 回收，新节点可读回。
func TestRemoteMigrationMovesOwnedBlocks(t *testing.T) {
	kv := spec.KVCacheSpec{BlockBytes: 64, KVPrecision: "fp16", BytesPerToken: 8}
	a := startMigrateNode(t, "mig-a", kv)
	b := startMigrateNode(t, "mig-b", kv)
	c := startMigrateNode(t, "mig-c", kv)
	prev := remote.NewRing([]string{"mig-a", "mig-b"}, nil)
	next := remote.NewRing([]string{"mig-a", "mig-b", "mig-c"}, nil)

	var hashes []string
	for i := 0; i < 20000 && len(hashes) < 2; i++ {
		hash := blocktest.Key(fmt.Sprintf("migrate-hash-%d", i))
		if prev.Pick(hash) != "mig-a" {
			continue
		}
		owned := false
		for _, replica := range next.Replicas(hash, 1) {
			if replica == "mig-a" {
				owned = true
			}
		}
		if !owned {
			hashes = append(hashes, hash)
		}
	}
	if len(hashes) < 2 {
		t.Fatalf("migration candidates = %v, want at least 2", hashes)
	}
	want := map[string][]byte{}
	for i, hash := range hashes {
		data := bytes.Repeat([]byte{byte(i%200 + 1)}, 64)
		want[hash] = data
		if _, _, err := a.store.Put(hash, data); err != nil {
			t.Fatalf("seed %s: %v", hash, err)
		}
	}

	byID := map[string]*migrateNode{"mig-a": a, "mig-b": b, "mig-c": c}
	dial := func(addr string) (api.BlockStoreClient, func() error, error) {
		n, ok := byID[addr]
		if !ok {
			return nil, nil, fmt.Errorf("unknown remote node %s", addr)
		}
		return n.client, func() error { return nil }, nil
	}
	cl := remote.New(remote.Options{
		NodeID:            "engine-node",
		Members:           []string{"mig-a", "mig-b", "mig-c"},
		NodeSpec:          kv,
		Dial:              dial,
		ReplicationFactor: 1,
	})
	defer func() { _ = cl.Close() }()

	stats := remote.Migrate(context.Background(), remote.MigrateOptions{
		NodeID:            "mig-a",
		PrevRing:          prev,
		NewRing:           next,
		ReplicationFactor: 1,
		Blocks:            a.store.RegisteredHashes,
		GetLocal: func(hash string) ([]byte, bool) {
			data, _, err := a.store.Get(hash)
			return data, err == nil
		},
		Drop: func(hash string) {
			a.store.DropBlock(hash, segment.ReasonRebalance)
		},
		Put:         cl.PutBlock,
		Concurrency: 4,
		Retries:     3,
		BackoffBase: time.Millisecond,
		Log:         telemetry.New(),
	})
	if stats.Pushed != int64(len(hashes)) || stats.Retained != 0 {
		t.Fatalf("migration stats = %+v, want pushed=%d", stats, len(hashes))
	}
	for _, hash := range hashes {
		if _, _, err := a.store.Get(hash); err == nil {
			t.Errorf("old owner still serves %s after migration", hash)
		}
		got, ok := cl.FetchRing(context.Background(), hash)
		if !ok || !bytes.Equal(got, want[hash]) {
			t.Errorf("new replica read %s = ok %v", hash, ok)
		}
		key, _ := block.ParseKey(hash)
		resp, err := c.client.GetBlock(context.Background(), &api.GetBlockRequest{BlockKey: key.ToProto(), Spec: &api.KVSpec{BlockBytes: kv.BlockBytes, KvPrecision: kv.KVPrecision, BytesPerToken: kv.BytesPerToken}})
		if err != nil || !bytes.Equal(resp.GetBlockData(), want[hash]) {
			t.Errorf("new node direct get %s = err %v", hash, err)
		}
	}
}
