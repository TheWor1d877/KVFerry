package segment

import (
	"errors"
	"testing"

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

// TestListByPrefixFiltersAndSorts 覆盖前缀过滤与小写化后按哈希升序返回（D276）。
func TestListByPrefixFiltersAndSorts(t *testing.T) {
	s := openInspectStore(t, nil)
	data := make([]byte, 64)
	for _, h := range []string{"aa02", "aa03", "aa01", "bb01"} {
		if _, _, err := s.Put(h, data); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}

	got, err := s.ListByPrefix("AA", "", 0)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("list count = %d, want 3", len(got))
	}
	for i, want := range []string{"aa01", "aa02", "aa03"} {
		if got[i].BlockHash != want {
			t.Errorf("block[%d] = %s, want %s", i, got[i].BlockHash, want)
		}
	}
	if got[0].SegmentSeq < 0 || got[0].BlockBytes != 64 {
		t.Errorf("block info = %+v, want segment_seq >= 0 and block_bytes 64", got[0])
	}
}

// TestListByPrefixAfterPagination 覆盖 after 排他游标分页（D276）。
func TestListByPrefixAfterPagination(t *testing.T) {
	s := openInspectStore(t, nil)
	data := make([]byte, 64)
	for _, h := range []string{"aa01", "aa02", "aa03"} {
		if _, _, err := s.Put(h, data); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}

	first, err := s.ListByPrefix("aa", "", 2)
	if err != nil {
		t.Fatalf("list first page: %v", err)
	}
	if len(first) != 2 || first[1].BlockHash != "aa02" {
		t.Fatalf("first page = %+v, want aa01 and aa02", first)
	}

	next, err := s.ListByPrefix("aa", first[len(first)-1].BlockHash, 2)
	if err != nil {
		t.Fatalf("list next page: %v", err)
	}
	if len(next) != 1 || next[0].BlockHash != "aa03" {
		t.Fatalf("next page = %+v, want aa03", next)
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

// TestVerifyAfterDeleteMissing 覆盖删除后列表少一且逐块校验返回 missing（D276、D277）。
func TestVerifyAfterDeleteMissing(t *testing.T) {
	s := openInspectStore(t, nil)
	data := make([]byte, 64)
	for _, h := range []string{"aa01", "aa02"} {
		if _, _, err := s.Put(h, data); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}
	before, err := s.ListByPrefix("", "", 0)
	if err != nil {
		t.Fatalf("list before: %v", err)
	}
	if len(before) != 2 {
		t.Fatalf("list before = %d, want 2", len(before))
	}
	if res := s.VerifyBlock("aa01"); res.Status != VerifyOK {
		t.Fatalf("verify before delete = %s, want ok", res.Status)
	}

	if _, ok := s.DropBlock("aa01", ReasonExplicitRelease); !ok {
		t.Fatal("drop aa01 = false, want true")
	}

	after, err := s.ListByPrefix("", "", 0)
	if err != nil {
		t.Fatalf("list after: %v", err)
	}
	if len(after) != 1 || after[0].BlockHash != "aa02" {
		t.Fatalf("list after = %+v, want only aa02", after)
	}
	if res := s.VerifyBlock("aa01"); res.Status != VerifyMissing {
		t.Errorf("verify after delete = %s, want missing", res.Status)
	}
}

// TestVerifyBlockCRCMismatch 覆盖块字节被改写后逐块校验返回 crc_mismatch（D276）。
func TestVerifyBlockCRCMismatch(t *testing.T) {
	s := openInspectStore(t, nil)
	data := make([]byte, 64)
	for i := range data {
		data[i] = byte(i)
	}
	if _, _, err := s.Put("aa01", data); err != nil {
		t.Fatalf("put: %v", err)
	}
	if res := s.VerifyBlock("aa01"); res.Status != VerifyOK {
		t.Fatalf("verify before corrupt = %s, want ok", res.Status)
	}

	_, off, _, ok := s.Lookup("aa01")
	if !ok {
		t.Fatal("lookup aa01 = miss")
	}
	if _, err := s.File().WriteAt([]byte("corrupted-bytes"), off); err != nil {
		t.Fatalf("corrupt block bytes: %v", err)
	}

	if res := s.VerifyBlock("aa01"); res.Status != VerifyCRCMismatch {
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
	if _, _, err := s.Put("aa01", make([]byte, 64)); err != nil {
		t.Fatalf("put aa01: %v", err)
	}
	if _, _, err := s.Put("aa02", make([]byte, 64)); err != nil {
		t.Fatalf("put aa02: %v", err)
	}
	if _, ok := s.DropBlock("aa01", ReasonExplicitRelease); !ok {
		t.Fatal("drop aa01 = false, want true")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	reopened, err := Open(dir, "node-1", testSpec(), 256*8, opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	if _, _, err := reopened.Get("aa01"); !errors.Is(err, ErrNotFound) {
		t.Errorf("get dropped block after reopen = %v, want ErrNotFound", err)
	}
	if _, _, err := reopened.Get("aa02"); err != nil {
		t.Errorf("get retained block after reopen = %v, want hit", err)
	}
}

// TestDropBlockExplicitReleaseSemantics 覆盖显式释放只发一条 evict 事件，重复删除
// 返回 false 且不再发事件、位图不变（D277）。
func TestDropBlockExplicitReleaseSemantics(t *testing.T) {
	var events []Event
	s := openInspectStore(t, func(e Event) { events = append(events, e) })
	data := make([]byte, 64)
	if _, _, err := s.Put("aa01", data); err != nil {
		t.Fatalf("put: %v", err)
	}
	events = nil

	seq, ok := s.DropBlock("aa01", ReasonExplicitRelease)
	if !ok {
		t.Fatal("first drop = false, want true")
	}
	if len(events) != 1 || events[0].Kind != "evict" || events[0].Reason != ReasonExplicitRelease {
		t.Fatalf("events = %+v, want one evict with reason %s", events, ReasonExplicitRelease)
	}
	used := s.UsedSegments()

	if _, ok := s.DropBlock("aa01", ReasonExplicitRelease); ok {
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
	for _, h := range []string{"aa01", "aa02"} {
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

	s.DropBlock("aa01", ReasonExplicitRelease)
	stats = s.Stats()
	if stats.RegisteredBlocks != 1 || stats.UsedSegments != 1 {
		t.Errorf("after drop registered/blocks = %d/%d, want 1/1", stats.RegisteredBlocks, stats.UsedSegments)
	}
}
