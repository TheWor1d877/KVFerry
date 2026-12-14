package segment

import (
	"errors"
	"sort"
	"testing"

	"github.com/TheWor1d877/KVFerry/storage/internal/block"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

func openInspectStore(t *testing.T, emit EmitFunc) *Store {
	t.Helper()
	s, err := Open(t.TempDir(), "node-1", testSpec(), 256*8, Options{
		Emit: emit,
		Log:  telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {}),
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// inspectKey 构造带布局与分片的用例键：哈希取标识的 SHA-256，分片号显式给出（D312）。
func inspectKey(layout string, pp, dcp, tp uint32, id string) string {
	return block.Key{
		LayoutID: layout,
		Shard:    block.Shard{PPRank: pp, DCPRank: dcp, TPRank: tp},
		Hash:     testKey(id).Hash,
	}.Canonical()
}

// TestListByPrefixFiltersAndSorts 覆盖按布局过滤与按规范形态升序返回（D276、D312）。
func TestListByPrefixFiltersAndSorts(t *testing.T) {
	s := openInspectStore(t, nil)
	data := make([]byte, 64)
	other := "fedcba9876543210"
	keys := []string{
		inspectKey(testLayoutID, 0, 0, 0, "aa02"),
		inspectKey(testLayoutID, 0, 0, 0, "aa03"),
		inspectKey(testLayoutID, 0, 0, 0, "aa01"),
		inspectKey(other, 0, 0, 0, "bb01"),
	}
	for _, h := range keys {
		if _, _, err := s.Put(h, data); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}

	got, err := s.ListByPrefix(testLayoutID, nil, "", "", 0)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("list count = %d, want 3", len(got))
	}
	want := append([]string{}, keys[:3]...)
	sort.Strings(want)
	for i := range want {
		if got[i].Key != want[i] {
			t.Errorf("block[%d] = %s, want %s", i, got[i].Key, want[i])
		}
		if got[i].LayoutID != testLayoutID {
			t.Errorf("block[%d] layout = %s, want %s", i, got[i].LayoutID, testLayoutID)
		}
	}
	if got[0].SegmentSeq < 0 || got[0].BlockBytes != 64 {
		t.Errorf("block info = %+v, want segment_seq >= 0 and block_bytes 64", got[0])
	}
	if all, err := s.ListByPrefix("", nil, "", "", 0); err != nil || len(all) != 4 {
		t.Fatalf("unfiltered list = %d entries, err %v, want 4", len(all), err)
	}
	if none, err := s.ListByPrefix("0000000000000000", nil, "", "", 0); err != nil || len(none) != 0 {
		t.Fatalf("unknown layout list = %d entries, err %v, want 0", len(none), err)
	}
}

// TestListByPrefixFiltersByShard 覆盖按 pp/dcp/tp 分片过滤（D312）：同 block_hash 不同
// 分片各成一条，过滤后只剩目标分片。
func TestListByPrefixFiltersByShard(t *testing.T) {
	s := openInspectStore(t, nil)
	data := make([]byte, 64)
	shardA := inspectKey(testLayoutID, 0, 0, 0, "same-hash")
	shardB := inspectKey(testLayoutID, 1, 2, 3, "same-hash")
	for _, h := range []string{shardA, shardB} {
		if _, _, err := s.Put(h, data); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}

	got, err := s.ListByPrefix(testLayoutID, &block.Shard{PPRank: 1, DCPRank: 2, TPRank: 3}, "", "", 0)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(got) != 1 || got[0].Key != shardB {
		t.Fatalf("shard filtered list = %+v, want only %s", got, shardB)
	}
	all, err := s.ListByPrefix(testLayoutID, nil, "", "", 0)
	if err != nil || len(all) != 2 {
		t.Fatalf("unfiltered list = %d, err %v, want 2", len(all), err)
	}
}

// TestListByPrefixAfterPagination 覆盖按规范形态的 after 排他游标分页（D276、D312）。
func TestListByPrefixAfterPagination(t *testing.T) {
	s := openInspectStore(t, nil)
	data := make([]byte, 64)
	keys := []string{
		inspectKey(testLayoutID, 0, 0, 0, "aa01"),
		inspectKey(testLayoutID, 0, 0, 0, "aa02"),
		inspectKey(testLayoutID, 0, 0, 0, "aa03"),
	}
	for _, h := range keys {
		if _, _, err := s.Put(h, data); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}
	sorted := append([]string{}, keys...)
	sort.Strings(sorted)

	first, err := s.ListByPrefix(testLayoutID, nil, "", "", 2)
	if err != nil {
		t.Fatalf("list first page: %v", err)
	}
	if len(first) != 2 || first[1].Key != sorted[1] {
		t.Fatalf("first page = %+v, want %s and %s", first, sorted[0], sorted[1])
	}

	next, err := s.ListByPrefix(testLayoutID, nil, "", first[len(first)-1].Key, 2)
	if err != nil {
		t.Fatalf("list next page: %v", err)
	}
	if len(next) != 1 || next[0].Key != sorted[2] {
		t.Fatalf("next page = %+v, want %s", next, sorted[2])
	}
}

// TestNormalizeListLimit 覆盖条数缺省 1000 与上限 10000（D276）。
func TestNormalizeListLimit(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   int
		want int
	}{
		{"zero default", 0, DefaultListLimit},
		{"negative default", -5, DefaultListLimit},
		{"in range", 50, 50},
		{"over cap", 20000, MaxListLimit},
	} {
		if got := normalizeListLimit(tc.in); got != tc.want {
			t.Errorf("%s: limit = %d, want %d", tc.name, got, tc.want)
		}
	}
}

// TestVerifyAfterDeleteMissing 覆盖删除后列表少一且逐块校验返回 missing（D276、D277、D312）。
func TestVerifyAfterDeleteMissing(t *testing.T) {
	s := openInspectStore(t, nil)
	data := make([]byte, 64)
	k1 := inspectKey(testLayoutID, 0, 0, 0, "aa01")
	k2 := inspectKey(testLayoutID, 0, 0, 0, "aa02")
	for _, h := range []string{k1, k2} {
		if _, _, err := s.Put(h, data); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}
	before, err := s.ListByPrefix("", nil, "", "", 0)
	if err != nil {
		t.Fatalf("list before: %v", err)
	}
	if len(before) != 2 {
		t.Fatalf("list before = %d, want 2", len(before))
	}
	if res := s.VerifyBlock(k1); res.Status != VerifyOK {
		t.Fatalf("verify before delete = %s, want ok", res.Status)
	}

	if _, ok := s.DropBlock(k1, ReasonExplicitRelease); !ok {
		t.Fatal("drop k1 = false, want true")
	}

	after, err := s.ListByPrefix("", nil, "", "", 0)
	if err != nil {
		t.Fatalf("list after: %v", err)
	}
	if len(after) != 1 || after[0].Key != k2 {
		t.Fatalf("list after = %+v, want only %s", after, k2)
	}
	if res := s.VerifyBlock(k1); res.Status != VerifyMissing {
		t.Errorf("verify after delete = %s, want missing", res.Status)
	}
}

// TestVerifyBlockCRCMismatch 覆盖块字节被改写后逐块校验返回 crc_mismatch（D276、D312）。
func TestVerifyBlockCRCMismatch(t *testing.T) {
	s := openInspectStore(t, nil)
	data := make([]byte, 64)
	for i := range data {
		data[i] = byte(i)
	}
	k := inspectKey(testLayoutID, 0, 0, 0, "aa01")
	if _, _, err := s.Put(k, data); err != nil {
		t.Fatalf("put: %v", err)
	}
	if res := s.VerifyBlock(k); res.Status != VerifyOK {
		t.Fatalf("verify before corrupt = %s, want ok", res.Status)
	}

	_, off, _, ok := s.Lookup(k)
	if !ok {
		t.Fatal("lookup k = miss")
	}
	if _, err := s.File().WriteAt([]byte("corrupted-bytes"), off); err != nil {
		t.Fatalf("corrupt block bytes: %v", err)
	}

	if res := s.VerifyBlock(k); res.Status != VerifyCRCMismatch {
		t.Errorf("verify after corrupt = %s, want crc_mismatch", res.Status)
	}
}

// TestDropClearsHeaderAcrossReopen 覆盖释放清段头（D294）：释放落盘后重开数据
// 文件，被释放块不再登记，未释放块保持可读。
func TestDropClearsHeaderAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	opts := Options{Log: telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {})}
	s, err := Open(dir, "node-1", testSpec(), 256*8, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	k1 := inspectKey(testLayoutID, 0, 0, 0, "aa01")
	k2 := inspectKey(testLayoutID, 0, 0, 0, "aa02")
	if _, _, err := s.Put(k1, make([]byte, 64)); err != nil {
		t.Fatalf("put k1: %v", err)
	}
	if _, _, err := s.Put(k2, make([]byte, 64)); err != nil {
		t.Fatalf("put k2: %v", err)
	}
	if _, ok := s.DropBlock(k1, ReasonExplicitRelease); !ok {
		t.Fatal("drop k1 = false, want true")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	reopened, err := Open(dir, "node-1", testSpec(), 256*8, opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	if _, _, err := reopened.Get(k1); !errors.Is(err, ErrNotFound) {
		t.Errorf("get dropped block after reopen = %v, want ErrNotFound", err)
	}
	if _, _, err := reopened.Get(k2); err != nil {
		t.Errorf("get retained block after reopen = %v, want hit", err)
	}
}

// TestDropBlockExplicitReleaseSemantics 覆盖显式释放只发一条 evict 事件，重复删除
// 返回 false 且不再发事件、位图不变（D277）。
func TestDropBlockExplicitReleaseSemantics(t *testing.T) {
	var events []Event
	s := openInspectStore(t, func(e Event) { events = append(events, e) })
	data := make([]byte, 64)
	k := inspectKey(testLayoutID, 0, 0, 0, "aa01")
	if _, _, err := s.Put(k, data); err != nil {
		t.Fatalf("put: %v", err)
	}
	events = nil

	seq, ok := s.DropBlock(k, ReasonExplicitRelease)
	if !ok {
		t.Fatal("first drop = false, want true")
	}
	if len(events) != 1 || events[0].Kind != "evict" || events[0].Reason != ReasonExplicitRelease {
		t.Fatalf("events = %+v, want one evict with reason %s", events, ReasonExplicitRelease)
	}
	if events[0].BlockHash != k {
		t.Errorf("evict event key = %s, want %s", events[0].BlockHash, k)
	}
	used := s.UsedSegments()

	if _, ok := s.DropBlock(k, ReasonExplicitRelease); ok {
		t.Fatal("repeat drop = true, want false")
	}
	if len(events) != 1 {
		t.Errorf("events after repeat drop = %d, want 1", len(events))
	}
	if got := s.UsedSegments(); got != used {
		t.Errorf("used segments after repeat drop = %d, want %d", got, used)
	}
	if seq < 0 {
		t.Errorf("segment seq = %d, want >= 0", seq)
	}
}

// TestStatsReportsCapacityAndRegistration 覆盖统计口径：容量字节按段总数乘段长，
// 登记块数与占用段数随写入与释放变化（D276）。
func TestStatsReportsCapacityAndRegistration(t *testing.T) {
	s := openInspectStore(t, nil)
	data := make([]byte, 64)
	k1 := inspectKey(testLayoutID, 0, 0, 0, "aa01")
	k2 := inspectKey(testLayoutID, 0, 0, 0, "aa02")
	for _, h := range []string{k1, k2} {
		if _, _, err := s.Put(h, data); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}

	stats := s.Stats()
	if want := stats.TotalSegments * s.SegmentSize(); stats.CapacityBytes != want {
		t.Errorf("capacity = %d, want %d", stats.CapacityBytes, want)
	}
	if stats.RegisteredBlocks != 2 || stats.UsedSegments != 2 {
		t.Errorf("registered/blocks = %d/%d, want 2/2", stats.RegisteredBlocks, stats.UsedSegments)
	}
	if stats.HighWater != 2 {
		t.Errorf("high water = %d, want 2", stats.HighWater)
	}

	s.DropBlock(k1, ReasonExplicitRelease)
	stats = s.Stats()
	if stats.RegisteredBlocks != 1 || stats.UsedSegments != 1 {
		t.Errorf("after drop registered/blocks = %d/%d, want 1/1", stats.RegisteredBlocks, stats.UsedSegments)
	}
}
