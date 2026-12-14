package server

import (
	"bytes"
	"context"
	"hash/crc32"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/block"
	"github.com/TheWor1d877/KVFerry/storage/internal/blocktest"
	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/pin"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// LookupBlocks 让 grpc_test.go 的远端测试桩满足扩展后的 BlockStoreClient 接口（D57）。
// 该桩只承载块字节，没有段偏移语义，命中项偏移保持零；现有远端用例不调用本方法。
func (f *fakePeer) LookupBlocks(ctx context.Context, in *api.LookupBlocksRequest, opts ...grpc.CallOption) (*api.LookupBlocksResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	keys := in.GetBlockKeys()
	entries := make([]*api.LookupEntry, 0, len(keys))
	for _, bk := range keys {
		h := peerKey(bk)
		if data, ok := f.data[h]; ok {
			entries = append(entries, &api.LookupEntry{BlockKey: bk, Found: true, BlockBytes: int64(len(data))})
			continue
		}
		entries = append(entries, &api.LookupEntry{BlockKey: bk})
	}
	return &api.LookupBlocksResponse{Entries: entries}, nil
}

// newLookupServer 按 Deps 装配服务端，直接调用方法，不起真实网络（与 grpc_test.go 同一装配口径）。
func newLookupServer(t *testing.T, ready bool) (*Server, *segment.Store, *logCapture) {
	t.Helper()
	nodeSpec := baseSpec()
	store, err := segment.Open(t.TempDir(), "node-1", nodeSpec, 256*4, segment.Options{})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	logs := &logCapture{}
	srv := New(Deps{
		NodeID:   "node-1",
		Store:    store,
		NodeSpec: nodeSpec,
		Ready:    func() bool { return ready },
		Log:      telemetry.NewWithHook(logs.record),
	})
	return srv, store, logs
}

func putLookupBlock(t *testing.T, store *segment.Store, hash string) {
	t.Helper()
	if _, _, err := store.Put(hash, make([]byte, baseSpec().BlockBytes)); err != nil {
		t.Fatalf("put %s: %v", hash, err)
	}
}

// lookupReq 按三段键规范形态构造批量查询请求（D312）：块标识只带 block_keys。
func lookupReq(keys ...string) *api.LookupBlocksRequest {
	req := &api.LookupBlocksRequest{}
	for _, key := range keys {
		req.BlockKeys = append(req.BlockKeys, keyProtoOf(key))
	}
	return req
}

// completeReadReq 按三段键构造读完成回执（D312）：块标识只带 block_keys。
func completeReadReq(requestID string, keys ...string) *api.CompleteReadRequest {
	req := &api.CompleteReadRequest{RequestId: requestID, Status: "ok"}
	for _, key := range keys {
		req.BlockKeys = append(req.BlockKeys, keyProtoOf(key))
	}
	return req
}

// abortReadReq 按三段键构造撤读通知（D312）：块标识只带 block_keys。
func abortReadReq(requestID string, keys ...string) *api.AbortReadRequest {
	req := &api.AbortReadRequest{RequestId: requestID}
	for _, key := range keys {
		req.BlockKeys = append(req.BlockKeys, keyProtoOf(key))
	}
	return req
}

// TestLookupBlocksAllHit 覆盖全部命中：条目数与请求同序，偏移与长度非零。
func TestLookupBlocksAllHit(t *testing.T) {
	srv, store, logs := newLookupServer(t, true)
	putLookupBlock(t, store, blocktest.Key("hash-a"))
	putLookupBlock(t, store, blocktest.Key("hash-b"))

	want := []string{blocktest.Key("hash-b"), blocktest.Key("hash-a"), blocktest.Key("hash-b")}
	resp, err := srv.LookupBlocks(context.Background(), lookupReq(want...))
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(resp.Entries) != len(want) {
		t.Fatalf("entries = %d, want %d", len(resp.Entries), len(want))
	}
	for i, h := range want {
		e := resp.Entries[i]
		key, err := block.KeyFromProto(e.GetBlockKey())
		if err != nil || key.Canonical() != h || !e.Found {
			t.Errorf("entry %d = %+v, want key %s found", i, e, h)
		}
		if e.SegmentOffset == 0 || e.BlockBytes != baseSpec().BlockBytes {
			t.Errorf("entry %d offset/bytes = %d/%d, want non-zero offset and %d bytes", i, e.SegmentOffset, e.BlockBytes, baseSpec().BlockBytes)
		}
	}
	// 同一块重复出现两次，偏移必须一致；先写入的 hash-a 段号更小，偏移更小。
	if resp.Entries[0].SegmentOffset != resp.Entries[2].SegmentOffset {
		t.Errorf("duplicate hash offsets %d/%d differ", resp.Entries[0].SegmentOffset, resp.Entries[2].SegmentOffset)
	}
	if resp.Entries[1].SegmentOffset >= resp.Entries[0].SegmentOffset {
		t.Errorf("hash-a offset %d should be smaller than hash-b offset %d", resp.Entries[1].SegmentOffset, resp.Entries[0].SegmentOffset)
	}
	got := logs.byMsg("lookup batch")
	if len(got) != 1 || got[0].f.Result != "hit" || got[0].f.Found != 3 || got[0].f.Missing != 0 {
		t.Errorf("lookup logs = %+v, want one hit with hit=3 miss=0", got)
	}
}

// TestLookupBlocksPartialHit 覆盖部分命中：命中项带偏移，未命中项 found=false 且偏移长度为零。
func TestLookupBlocksPartialHit(t *testing.T) {
	srv, store, logs := newLookupServer(t, true)
	putLookupBlock(t, store, blocktest.Key("hash-a"))
	putLookupBlock(t, store, blocktest.Key("hash-b"))

	missKey := blocktest.Key("missing")
	resp, err := srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-a"), missKey, blocktest.Key("hash-b")))
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(resp.Entries) != 3 {
		t.Fatalf("entries = %d, want 3", len(resp.Entries))
	}
	if e := resp.Entries[0]; !e.Found || e.SegmentOffset == 0 || e.BlockBytes == 0 {
		t.Errorf("hit entry = %+v, want found with non-zero offset and bytes", e)
	}
	if e := resp.Entries[1]; blocktest.Canonical(e.GetBlockKey()) != missKey || e.Found || e.SegmentOffset != 0 || e.BlockBytes != 0 {
		t.Errorf("miss entry = %+v, want missing with zero offset and bytes", e)
	}
	if e := resp.Entries[2]; !e.Found || e.SegmentOffset == 0 || e.BlockBytes == 0 {
		t.Errorf("hit entry = %+v, want found with non-zero offset and bytes", e)
	}
	if resp.Entries[0].SegmentOffset >= resp.Entries[2].SegmentOffset {
		t.Errorf("entries not in request order: %d >= %d", resp.Entries[0].SegmentOffset, resp.Entries[2].SegmentOffset)
	}
	got := logs.byMsg("lookup batch")
	if len(got) != 1 || got[0].f.Result != "partial" || got[0].f.Found != 2 || got[0].f.Missing != 1 {
		t.Errorf("lookup logs = %+v, want one partial with hit=2 miss=1", got)
	}
}

// TestLookupBlocksAllMiss 覆盖全未命中。
func TestLookupBlocksAllMiss(t *testing.T) {
	srv, _, logs := newLookupServer(t, true)
	resp, err := srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("nope-1"), blocktest.Key("nope-2")))
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(resp.Entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(resp.Entries))
	}
	for i, h := range []string{blocktest.Key("nope-1"), blocktest.Key("nope-2")} {
		e := resp.Entries[i]
		if blocktest.Canonical(e.GetBlockKey()) != h || e.Found || e.SegmentOffset != 0 || e.BlockBytes != 0 {
			t.Errorf("entry %d = %+v, want %s not found with zero offset and bytes", i, e, h)
		}
	}
	got := logs.byMsg("lookup batch")
	if len(got) != 1 || got[0].f.Result != "miss" || got[0].f.Found != 0 || got[0].f.Missing != 2 {
		t.Errorf("lookup logs = %+v, want one miss with hit=0 miss=2", got)
	}
}

// TestLookupBlocksUnavailable 覆盖未就绪：按 Unavailable 拒绝，与 GetBlock 一致。
func TestLookupBlocksUnavailable(t *testing.T) {
	srv, _, _ := newLookupServer(t, false)
	_, err := srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-a")))
	if status.Code(err) != codes.Unavailable {
		t.Errorf("lookup not ready = %v, want Unavailable", err)
	}
}

// TestLookupBlocksEmptyList 覆盖空列表：返回空响应，不报错。
func TestLookupBlocksEmptyList(t *testing.T) {
	srv, _, _ := newLookupServer(t, true)
	resp, err := srv.LookupBlocks(context.Background(), &api.LookupBlocksRequest{})
	if err != nil {
		t.Fatalf("empty lookup: %v", err)
	}
	if resp == nil || len(resp.Entries) != 0 {
		t.Errorf("empty lookup = %+v, want non-nil response with no entries", resp)
	}
}

// lookupRegistrar 是读缓存注册替身（D184）：每次注册返回递增地址与 rkey。
type lookupRegistrar struct {
	next       uint64
	register   int
	unregister int
}

func (r *lookupRegistrar) Register(data []byte) (cache.Region, error) {
	r.next++
	r.register++
	return cache.Region{Addr: 0x1000 * r.next, RKey: uint32(r.next)}, nil
}

func (r *lookupRegistrar) Unregister(cache.Region) error {
	r.unregister++
	return nil
}

// newStagingLookupServer 装配 RDMA 暂存模式的服务端，块已在段层登记（D182、D184）。
func newStagingLookupServer(t *testing.T, cacheBytes int64, pct int, hashes ...string) (*Server, *segment.Store, *cache.LRU) {
	t.Helper()
	nodeSpec := baseSpec()
	store, err := segment.Open(t.TempDir(), "node-1", nodeSpec, 256*4, segment.Options{})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	for _, h := range hashes {
		if _, _, err := store.Put(h, make([]byte, nodeSpec.BlockBytes)); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}
	lru := cache.NewStaging(cacheBytes, cache.StagingOptions{
		PinPct:     pct,
		BlockBytes: nodeSpec.BlockBytes,
		Registrar:  &lookupRegistrar{},
	})
	srv := New(Deps{
		NodeID:   "node-1",
		Store:    store,
		Cache:    lru,
		NodeSpec: nodeSpec,
		Ready:    func() bool { return true },
		Staging:  true,
		Log:      telemetry.New(),
	})
	return srv, store, lru
}

// TestLookupBlocksRDMAStagesBeforeAddress 覆盖命中先暂存、暂存完成才回地址（D184）：
// 响应带注册地址与 rkey，暂存块被 pin 住。
func TestLookupBlocksRDMAStagesBeforeAddress(t *testing.T) {
	srv, _, lru := newStagingLookupServer(t, 256, 50, blocktest.Key("hash-a"))

	resp, err := srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-a")))
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(resp.Entries) != 1 {
		t.Fatalf("entries = %d, want 1", len(resp.Entries))
	}
	e := resp.Entries[0]
	if !e.Found || e.MemAddr == 0 || e.Rkey == 0 {
		t.Fatalf("entry = %+v, want found with mem_addr and rkey", e)
	}
	if e.SegmentOffset == 0 || e.BlockBytes != baseSpec().BlockBytes {
		t.Fatalf("entry offset/bytes = %d/%d, want non-zero offset and %d bytes",
			e.SegmentOffset, e.BlockBytes, baseSpec().BlockBytes)
	}
	if rc := lru.RefCount(blocktest.Key("hash-a")); rc != 1 {
		t.Fatalf("refcount = %d, want 1 after staging", rc)
	}
	if bytes_, blocks, _ := lru.StagingStats(); bytes_ != baseSpec().BlockBytes || blocks != 1 {
		t.Fatalf("staging stats = %d/%d, want %d/1", bytes_, blocks, baseSpec().BlockBytes)
	}
}

// TestLookupBlocksRDMAStagingLimitDefersAddress 覆盖比例上限时延迟回地址（D182、D184）：
// 到上限的块按未命中返回且不带地址，释放后下一次可回地址。
func TestLookupBlocksRDMAStagingLimitDefersAddress(t *testing.T) {
	srv, _, lru := newStagingLookupServer(t, 256, 50, blocktest.Key("hash-a"), blocktest.Key("hash-b"), blocktest.Key("hash-c"))

	resp, err := srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-a"), blocktest.Key("hash-b"), blocktest.Key("hash-c")))
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(resp.Entries) != 3 {
		t.Fatalf("entries = %d, want 3", len(resp.Entries))
	}
	for _, i := range []int{0, 1} {
		if e := resp.Entries[i]; !e.Found || e.MemAddr == 0 {
			t.Errorf("entry %d = %+v, want staged with address", i, e)
		}
	}
	if e := resp.Entries[2]; e.Found || e.MemAddr != 0 {
		t.Fatalf("entry over limit = %+v, want not found without address", e)
	}

	if _, err := srv.AbortRead(context.Background(), abortReadReq("r1", blocktest.Key("hash-a"), blocktest.Key("hash-b"))); err != nil {
		t.Fatalf("abort: %v", err)
	}
	resp, err = srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-c")))
	if err != nil {
		t.Fatalf("lookup after release: %v", err)
	}
	if e := resp.Entries[0]; !e.Found || e.MemAddr == 0 {
		t.Fatalf("entry after release = %+v, want staged with address", e)
	}
	if bytes_, _, _ := lru.StagingStats(); bytes_ == 0 {
		t.Fatal("staging stats after restage = 0, want non-zero")
	}
}

// TestLookupBlocksRDMAEntryCarriesSourceCRC 覆盖暂存应答捎带源端 CRC（D200）：
// 命中项 source_crc 与整块现算 CRC32C 一致，重复暂存稳定，未命中项为零。
func TestLookupBlocksRDMAEntryCarriesSourceCRC(t *testing.T) {
	srv, store, _ := newStagingLookupServer(t, 256, 50)
	nodeSpec := baseSpec()
	data := bytes.Repeat([]byte{0x5A}, int(nodeSpec.BlockBytes))
	if _, _, err := store.Put(blocktest.Key("hash-crc"), data); err != nil {
		t.Fatalf("put: %v", err)
	}

	resp, err := srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-crc"), blocktest.Key("missing")))
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(resp.Entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(resp.Entries))
	}
	e := resp.Entries[0]
	if !e.Found || e.MemAddr == 0 || e.Rkey == 0 {
		t.Fatalf("hit entry = %+v, want found with mem_addr and rkey", e)
	}
	want := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	if e.SourceCrc != want {
		t.Fatalf("source_crc = %d, want %d", e.SourceCrc, want)
	}
	if e := resp.Entries[1]; e.Found || e.SourceCrc != 0 {
		t.Fatalf("miss entry = %+v, want not found with zero source_crc", e)
	}

	// 同一块重复查询（重复暂存）：CRC 稳定不变。
	resp, err = srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-crc")))
	if err != nil {
		t.Fatalf("lookup restage: %v", err)
	}
	if got := resp.Entries[0].SourceCrc; got != want {
		t.Fatalf("source_crc after restage = %d, want %d", got, want)
	}
}

// TestCompleteReadUnpinsStaging 覆盖读完成回执解 pin（D184）。
func TestCompleteReadUnpinsStaging(t *testing.T) {
	srv, _, lru := newStagingLookupServer(t, 256, 50, blocktest.Key("hash-a"))
	if _, err := srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-a"))); err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if _, err := srv.CompleteRead(context.Background(), completeReadReq("r1", blocktest.Key("hash-a"))); err != nil {
		t.Fatalf("complete read: %v", err)
	}
	if rc := lru.RefCount(blocktest.Key("hash-a")); rc != 0 {
		t.Fatalf("refcount after ack = %d, want 0", rc)
	}
	if bytes_, blocks, _ := lru.StagingStats(); bytes_ != 0 || blocks != 0 {
		t.Fatalf("staging stats after ack = %d/%d, want 0/0", bytes_, blocks)
	}
}

// TestAbortReadUnpinsStaging 覆盖撤读通知解 pin（D184），重复撤读幂等。
func TestAbortReadUnpinsStaging(t *testing.T) {
	srv, _, lru := newStagingLookupServer(t, 256, 50, blocktest.Key("hash-a"))
	if _, err := srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-a"))); err != nil {
		t.Fatalf("lookup: %v", err)
	}
	for i := 0; i < 2; i++ {
		if _, err := srv.AbortRead(context.Background(), abortReadReq("r1", blocktest.Key("hash-a"))); err != nil {
			t.Fatalf("abort %d: %v", i, err)
		}
	}
	if rc := lru.RefCount(blocktest.Key("hash-a")); rc != 0 {
		t.Fatalf("refcount after abort = %d, want 0", rc)
	}
}

// fakeLookupClock 是 pin TTL 判定的假时钟（R34），用例手动推进验证超期清扫（D254）。
type fakeLookupClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeLookupClock() *fakeLookupClock {
	return &fakeLookupClock{now: time.Unix(0, 0)}
}

func (c *fakeLookupClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeLookupClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// newDirectLookupServer 装配直读定档的服务端（D252）：Direct 按参数注入，pin 表带
// 假时钟、配额与宽限，供直读命中与三源释放用例使用。
func newDirectLookupServer(t *testing.T, direct bool, quotaBytes int64, clock pin.Clock) (*Server, *segment.Store, *pin.Table, *logCapture) {
	t.Helper()
	nodeSpec := baseSpec()
	store, err := segment.Open(t.TempDir(), "node-1", nodeSpec, 256*4, segment.Options{})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	pins := pin.New(pin.Options{
		DataDir:    t.TempDir(),
		BlockBytes: nodeSpec.BlockBytes,
		QuotaBytes: quotaBytes,
		Clock:      clock,
	})
	logs := &logCapture{}
	srv := New(Deps{
		NodeID:   "node-1",
		Store:    store,
		NodeSpec: nodeSpec,
		Pins:     pins,
		Direct:   direct,
		PinGrace: 2 * time.Second,
		Ready:    func() bool { return true },
		Log:      telemetry.NewWithHook(logs.record),
	})
	return srv, store, pins, logs
}

// TestLookupBlocksDirectCarriesSegmentPathAndCRC 覆盖直读命中字段（D246）：命中项
// segment_path 取段容器文件路径、source_crc 与整块现算 CRC32C 一致，命中段被 pin 住。
func TestLookupBlocksDirectCarriesSegmentPathAndCRC(t *testing.T) {
	srv, store, pins, logs := newDirectLookupServer(t, true, 0, newFakeLookupClock())
	data := bytes.Repeat([]byte{0x5A}, int(baseSpec().BlockBytes))
	if _, _, err := store.Put(blocktest.Key("hash-direct"), data); err != nil {
		t.Fatalf("put: %v", err)
	}

	resp, err := srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-direct")))
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(resp.Entries) != 1 {
		t.Fatalf("entries = %d, want 1", len(resp.Entries))
	}
	e := resp.Entries[0]
	if !e.Found || e.SegmentOffset == 0 || e.BlockBytes != baseSpec().BlockBytes {
		t.Fatalf("entry = %+v, want found with non-zero offset and %d bytes", e, baseSpec().BlockBytes)
	}
	if e.SegmentPath != store.File().Name() {
		t.Errorf("segment_path = %q, want %q", e.SegmentPath, store.File().Name())
	}
	want := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	if e.SourceCrc != want {
		t.Errorf("source_crc = %d, want %d", e.SourceCrc, want)
	}
	if !pins.Pinned(blocktest.Key("hash-direct")) {
		t.Error("direct hit segment must be pinned")
	}
	got := logs.byMsg("direct lookup pinned")
	if len(got) != 1 || got[0].f.Result != "direct_pinned" || got[0].f.Blocks != 1 {
		t.Errorf("direct pinned logs = %+v, want one with result=direct_pinned blocks=1", got)
	}
}

// TestLookupBlocksDirectCompleteReadReleasesPin 覆盖读后校验回执释放段 pin（D246）：
// 回执到达后 pin 解除，打点 result 固定 segment_pin_released、reason 记 read_complete。
func TestLookupBlocksDirectCompleteReadReleasesPin(t *testing.T) {
	srv, store, pins, logs := newDirectLookupServer(t, true, 0, newFakeLookupClock())
	data := bytes.Repeat([]byte{0x5A}, int(baseSpec().BlockBytes))
	if _, _, err := store.Put(blocktest.Key("hash-direct"), data); err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, err := srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-direct"))); err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if !pins.Pinned(blocktest.Key("hash-direct")) {
		t.Fatal("segment must be pinned before receipt")
	}
	if _, err := srv.CompleteRead(context.Background(), completeReadReq("r1", blocktest.Key("hash-direct"))); err != nil {
		t.Fatalf("complete read: %v", err)
	}
	if pins.Pinned(blocktest.Key("hash-direct")) {
		t.Error("pin must be released after read complete receipt")
	}
	got := logs.byMsg("segment pin released")
	if len(got) != 1 || got[0].f.Result != "segment_pin_released" || got[0].f.Reason != "read_complete" {
		t.Errorf("segment pin logs = %+v, want one with reason=read_complete", got)
	}
}

// TestLookupBlocksDirectAbortReadReleasesPin 覆盖撤读释放段 pin（D246），重复撤读幂等。
func TestLookupBlocksDirectAbortReadReleasesPin(t *testing.T) {
	srv, store, pins, logs := newDirectLookupServer(t, true, 0, newFakeLookupClock())
	data := bytes.Repeat([]byte{0x5A}, int(baseSpec().BlockBytes))
	if _, _, err := store.Put(blocktest.Key("hash-direct"), data); err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, err := srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-direct"))); err != nil {
		t.Fatalf("lookup: %v", err)
	}
	for i := 0; i < 2; i++ {
		if _, err := srv.AbortRead(context.Background(), abortReadReq("r1", blocktest.Key("hash-direct"))); err != nil {
			t.Fatalf("abort %d: %v", i, err)
		}
	}
	if pins.Pinned(blocktest.Key("hash-direct")) {
		t.Error("pin must be released after abort")
	}
	// 每次撤读通知各打一条释放打点，重复撤读按幂等空操作照常打（与暂存释放打点
	// 同一口径），blocks 记本次通知携带的块数。
	got := logs.byMsg("segment pin released")
	if len(got) != 2 {
		t.Fatalf("segment pin logs = %+v, want 2 (one per abort notice)", got)
	}
	if got[0].f.Result != "segment_pin_released" || got[0].f.Reason != "read_abort" {
		t.Errorf("segment pin log = %+v, want result=segment_pin_released reason=read_abort", got[0])
	}
}

// TestLookupBlocksDirectExpiredPinSwept 覆盖超期清扫释放（D254）：宽限到期后 Sweep
// 解除段 pin 并返回释放哈希，块回普通驱逐候选。
func TestLookupBlocksDirectExpiredPinSwept(t *testing.T) {
	clk := newFakeLookupClock()
	srv, store, pins, _ := newDirectLookupServer(t, true, 0, clk)
	data := bytes.Repeat([]byte{0x5A}, int(baseSpec().BlockBytes))
	if _, _, err := store.Put(blocktest.Key("hash-direct"), data); err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, err := srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-direct"))); err != nil {
		t.Fatalf("lookup: %v", err)
	}
	clk.Advance(3 * time.Second)
	if pins.Pinned(blocktest.Key("hash-direct")) {
		t.Error("expired pin must report unpinned before sweep")
	}
	if released := pins.Sweep(); len(released) != 1 || released[0] != blocktest.Key("hash-direct") {
		t.Errorf("sweep released = %v, want [hash-direct]", released)
	}
}

// TestLookupBlocksDirectDisabledOmitsFields 覆盖直读关闭（D252）：命中项不携两字段
// 不 pin 段，无直读命中打点。
func TestLookupBlocksDirectDisabledOmitsFields(t *testing.T) {
	srv, store, pins, logs := newDirectLookupServer(t, false, 0, newFakeLookupClock())
	data := bytes.Repeat([]byte{0x5A}, int(baseSpec().BlockBytes))
	if _, _, err := store.Put(blocktest.Key("hash-direct"), data); err != nil {
		t.Fatalf("put: %v", err)
	}

	resp, err := srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-direct")))
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	e := resp.Entries[0]
	if !e.Found || e.SegmentPath != "" || e.SourceCrc != 0 {
		t.Errorf("entry = %+v, want found without segment_path and source_crc", e)
	}
	if pins.Pinned(blocktest.Key("hash-direct")) {
		t.Error("segment must not be pinned with direct disabled")
	}
	if got := logs.byMsg("direct lookup pinned"); len(got) != 0 {
		t.Errorf("direct pinned logs = %+v, want none", got)
	}
}

// TestLookupBlocksDirectPinQuotaFallsBackToMiss 覆盖 pin 失败退化（D246）：单块字节
// 超过 pin 配额时段 pin 不了，直读命中项按未命中返回，决策走重算。
func TestLookupBlocksDirectPinQuotaFallsBackToMiss(t *testing.T) {
	srv, store, pins, _ := newDirectLookupServer(t, true, baseSpec().BlockBytes-1, newFakeLookupClock())
	data := bytes.Repeat([]byte{0x5A}, int(baseSpec().BlockBytes))
	if _, _, err := store.Put(blocktest.Key("hash-direct"), data); err != nil {
		t.Fatalf("put: %v", err)
	}

	resp, err := srv.LookupBlocks(context.Background(), lookupReq(blocktest.Key("hash-direct")))
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	e := resp.Entries[0]
	if e.Found || e.SegmentPath != "" || e.SourceCrc != 0 {
		t.Errorf("entry = %+v, want not found without direct fields", e)
	}
	if pins.Pinned(blocktest.Key("hash-direct")) {
		t.Error("segment must not be pinned when quota exceeded")
	}
}
