package server

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// LookupBlocks 让 grpc_test.go 的远端测试桩满足扩展后的 BlockStoreClient 接口（D57）。
// 该桩只承载块字节，没有段偏移语义，命中项偏移保持零；现有远端用例不调用本方法。
func (f *fakePeer) LookupBlocks(ctx context.Context, in *api.LookupBlocksRequest, opts ...grpc.CallOption) (*api.LookupBlocksResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entries := make([]*api.LookupEntry, 0, len(in.GetBlockHashes()))
	for _, h := range in.GetBlockHashes() {
		if data, ok := f.data[h]; ok {
			entries = append(entries, &api.LookupEntry{BlockHash: h, Found: true, BlockBytes: int64(len(data))})
			continue
		}
		entries = append(entries, &api.LookupEntry{BlockHash: h})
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

// TestLookupBlocksAllHit 覆盖全部命中：条目数与请求同序，偏移与长度非零。
func TestLookupBlocksAllHit(t *testing.T) {
	srv, store, logs := newLookupServer(t, true)
	putLookupBlock(t, store, "hash-a")
	putLookupBlock(t, store, "hash-b")

	want := []string{"hash-b", "hash-a", "hash-b"}
	resp, err := srv.LookupBlocks(context.Background(), &api.LookupBlocksRequest{BlockHashes: want})
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(resp.Entries) != len(want) {
		t.Fatalf("entries = %d, want %d", len(resp.Entries), len(want))
	}
	for i, h := range want {
		e := resp.Entries[i]
		if e.BlockHash != h || !e.Found {
			t.Errorf("entry %d = %+v, want hash %s found", i, e, h)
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
	got := logs.byMsg("lookupblocks returned")
	if len(got) != 1 || got[0].f.Result != "hit" || got[0].f.Hit != 3 || got[0].f.Miss != 0 {
		t.Errorf("lookup logs = %+v, want one hit with hit=3 miss=0", got)
	}
}

// TestLookupBlocksPartialHit 覆盖部分命中：命中项带偏移，未命中项 found=false 且偏移长度为零。
func TestLookupBlocksPartialHit(t *testing.T) {
	srv, store, logs := newLookupServer(t, true)
	putLookupBlock(t, store, "hash-a")
	putLookupBlock(t, store, "hash-b")

	resp, err := srv.LookupBlocks(context.Background(), &api.LookupBlocksRequest{
		BlockHashes: []string{"hash-a", "missing", "hash-b"},
	})
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(resp.Entries) != 3 {
		t.Fatalf("entries = %d, want 3", len(resp.Entries))
	}
	if e := resp.Entries[0]; !e.Found || e.SegmentOffset == 0 || e.BlockBytes == 0 {
		t.Errorf("hit entry = %+v, want found with non-zero offset and bytes", e)
	}
	if e := resp.Entries[1]; e.BlockHash != "missing" || e.Found || e.SegmentOffset != 0 || e.BlockBytes != 0 {
		t.Errorf("miss entry = %+v, want missing with zero offset and bytes", e)
	}
	if e := resp.Entries[2]; !e.Found || e.SegmentOffset == 0 || e.BlockBytes == 0 {
		t.Errorf("hit entry = %+v, want found with non-zero offset and bytes", e)
	}
	if resp.Entries[0].SegmentOffset >= resp.Entries[2].SegmentOffset {
		t.Errorf("entries not in request order: %d >= %d", resp.Entries[0].SegmentOffset, resp.Entries[2].SegmentOffset)
	}
	got := logs.byMsg("lookupblocks returned")
	if len(got) != 1 || got[0].f.Result != "partial" || got[0].f.Hit != 2 || got[0].f.Miss != 1 {
		t.Errorf("lookup logs = %+v, want one partial with hit=2 miss=1", got)
	}
}

// TestLookupBlocksAllMiss 覆盖全未命中。
func TestLookupBlocksAllMiss(t *testing.T) {
	srv, _, logs := newLookupServer(t, true)
	resp, err := srv.LookupBlocks(context.Background(), &api.LookupBlocksRequest{
		BlockHashes: []string{"nope-1", "nope-2"},
	})
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(resp.Entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(resp.Entries))
	}
	for i, h := range []string{"nope-1", "nope-2"} {
		e := resp.Entries[i]
		if e.BlockHash != h || e.Found || e.SegmentOffset != 0 || e.BlockBytes != 0 {
			t.Errorf("entry %d = %+v, want %s not found with zero offset and bytes", i, e, h)
		}
	}
	got := logs.byMsg("lookupblocks returned")
	if len(got) != 1 || got[0].f.Result != "miss" || got[0].f.Hit != 0 || got[0].f.Miss != 2 {
		t.Errorf("lookup logs = %+v, want one miss with hit=0 miss=2", got)
	}
}

// TestLookupBlocksUnavailable 覆盖未就绪：按 Unavailable 拒绝，与 GetBlock 一致。
func TestLookupBlocksUnavailable(t *testing.T) {
	srv, _, _ := newLookupServer(t, false)
	_, err := srv.LookupBlocks(context.Background(), &api.LookupBlocksRequest{
		BlockHashes: []string{"hash-a"},
	})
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
