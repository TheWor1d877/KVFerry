package index

import (
	"fmt"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/api"
)

// snapshotIndex 汇总节点登记与确认位点，供批量与逐条应用等价性比对（D168）。
func snapshotIndex(ix *Index, ap *Applier, node string) (map[string]Record, int64) {
	out := make(map[string]Record)
	for _, hash := range ix.Hashes(node) {
		out[hash], _ = ix.Lookup(node, hash)
	}
	return out, ap.Applied(node)
}

// assertSameState 断言两份登记与确认位点一致（D168）。
func assertSameState(t *testing.T, label string, want map[string]Record, wantApplied int64, got map[string]Record, gotApplied int64) {
	t.Helper()
	if gotApplied != wantApplied {
		t.Errorf("%s applied = %d, want %d", label, gotApplied, wantApplied)
	}
	if len(got) != len(want) {
		t.Errorf("%s registrations = %d, want %d", label, len(got), len(want))
	}
	for hash, r := range want {
		g, ok := got[hash]
		if !ok || g != r {
			t.Errorf("%s hash %s = %+v ok=%v, want %+v", label, hash, g, ok, r)
		}
	}
}

// TestApplyBatchMatchesPerEventApplication 覆盖批量应用与逐条应用等价（D168）：
// 同一事件序列按不同批切分应用，最终登记与确认位点同逐条应用一致。
func TestApplyBatchMatchesPerEventApplication(t *testing.T) {
	build := func() []*api.StorageEvent {
		return []*api.StorageEvent{
			ev(KindRegister, "node-1", 1, "hash-a", api.BlockLayer_BLOCK_LAYER_LOCAL),
			ev(KindDemote, "node-1", 2, "hash-a", api.BlockLayer_BLOCK_LAYER_REMOTE),
			ev(KindRegister, "node-1", 3, "hash-b", api.BlockLayer_BLOCK_LAYER_LOCAL),
			ev(KindEvict, "node-1", 4, "hash-b", api.BlockLayer_BLOCK_LAYER_LOCAL),
			ev(KindRegister, "node-1", 5, "hash-c", api.BlockLayer_BLOCK_LAYER_LOCAL),
			ev(KindOffline, "node-1", 6, "", api.BlockLayer_BLOCK_LAYER_LOCAL),
			ev(KindRegister, "node-1", 7, "hash-d", api.BlockLayer_BLOCK_LAYER_LOCAL),
		}
	}

	ix1 := New()
	ap1 := NewApplier(ix1)
	for _, e := range build() {
		ap1.Apply(e)
	}
	want, wantApplied := snapshotIndex(ix1, ap1, "node-1")

	for _, cuts := range [][]int{{7}, {3, 4}, {5, 2}, {1, 1, 1, 1, 1, 1, 1}} {
		ix2 := New()
		ap2 := NewApplier(ix2)
		events := build()
		from := 0
		for _, cut := range cuts {
			ap2.ApplyBatch(events[from : from+cut])
			from += cut
		}
		got, gotApplied := snapshotIndex(ix2, ap2, "node-1")
		assertSameState(t, fmt.Sprintf("cuts %v", cuts), want, wantApplied, got, gotApplied)
	}
}

// TestApplyBatchResyncMatchesPerEvent 覆盖跳号与 resync 标志批同逐条口径（D47、D168）：
// 批量应用同置 resync、同不更新登记，重报替换后批量应用恢复映射更新。
func TestApplyBatchResyncMatchesPerEvent(t *testing.T) {
	batchEvents := func() []*api.StorageEvent {
		return []*api.StorageEvent{
			ev(KindRegister, "node-1", 1, "hash-a", api.BlockLayer_BLOCK_LAYER_LOCAL),
			ev(KindRegister, "node-1", 5, "hash-b", api.BlockLayer_BLOCK_LAYER_LOCAL),
			ev(KindRegister, "node-1", 6, "hash-c", api.BlockLayer_BLOCK_LAYER_LOCAL),
		}
	}

	ixB := New()
	apB := NewApplier(ixB)
	apB.ApplyBatch(batchEvents())

	ixP := New()
	apP := NewApplier(ixP)
	for _, e := range batchEvents() {
		apP.Apply(e)
	}

	if !apB.Resync("node-1") || !apP.Resync("node-1") {
		t.Fatal("gap batch and per-event application must both set resync")
	}
	want, wantApplied := snapshotIndex(ixP, apP, "node-1")
	got, gotApplied := snapshotIndex(ixB, apB, "node-1")
	assertSameState(t, "resync batch", want, wantApplied, got, gotApplied)

	apB.MarkRebuilt("node-1")
	apP.MarkRebuilt("node-1")
	after := ev(KindRegister, "node-1", 7, "hash-d", api.BlockLayer_BLOCK_LAYER_LOCAL)
	apB.ApplyBatch([]*api.StorageEvent{after})
	apP.Apply(after)
	want, wantApplied = snapshotIndex(ixP, apP, "node-1")
	got, gotApplied = snapshotIndex(ixB, apB, "node-1")
	assertSameState(t, "after rebuild batch", want, wantApplied, got, gotApplied)
}

// TestRereportBaselinePlusIncrementMatchesFullReplay 覆盖基线+增量与全量回放结果等价
// （D49、D169）：同一事件输入下，重报基线整体替换登记后继续应用增量事件，终态登记
// 与确认位点同逐条回放全部事件一致。基线取历史事件的净效果，增量含 register、demote
// 与跨层 evict。
func TestRereportBaselinePlusIncrementMatchesFullReplay(t *testing.T) {
	history := func() []*api.StorageEvent {
		return []*api.StorageEvent{
			ev(KindRegister, "node-1", 1, "hash-a", api.BlockLayer_BLOCK_LAYER_LOCAL),
			ev(KindRegister, "node-1", 2, "hash-b", api.BlockLayer_BLOCK_LAYER_LOCAL),
			ev(KindRegister, "node-1", 3, "hash-c", api.BlockLayer_BLOCK_LAYER_LOCAL),
			ev(KindDemote, "node-1", 4, "hash-a", api.BlockLayer_BLOCK_LAYER_REMOTE),
			ev(KindEvict, "node-1", 5, "hash-b", api.BlockLayer_BLOCK_LAYER_LOCAL),
			ev(KindRegister, "node-1", 6, "hash-d", api.BlockLayer_BLOCK_LAYER_LOCAL),
		}
	}
	increment := func() []*api.StorageEvent {
		return []*api.StorageEvent{
			ev(KindRegister, "node-1", 7, "hash-e", api.BlockLayer_BLOCK_LAYER_LOCAL),
			ev(KindDemote, "node-1", 8, "hash-c", api.BlockLayer_BLOCK_LAYER_REMOTE),
			ev(KindEvict, "node-1", 9, "hash-a", api.BlockLayer_BLOCK_LAYER_LOCAL),
			ev(KindRegister, "node-1", 10, "hash-f", api.BlockLayer_BLOCK_LAYER_LOCAL),
			ev(KindEvict, "node-1", 11, "hash-f", api.BlockLayer_BLOCK_LAYER_LOCAL),
		}
	}

	// 路径一：逐条回放全部历史事件与增量事件（D47）。
	ixFull := New()
	apFull := NewApplier(ixFull)
	for _, e := range history() {
		apFull.Apply(e)
	}
	for _, e := range increment() {
		apFull.Apply(e)
	}
	want, wantApplied := snapshotIndex(ixFull, apFull, "node-1")

	// 路径二：历史事件的净效果作重报基线，节点重报收齐整体替换登记后应用增量事件；
	// 历史事件先逐条应用模拟重报收齐前确认位推进（D47、D49）。
	base := New()
	apBase := NewApplier(base)
	for _, e := range history() {
		apBase.Apply(e)
	}
	baseline := make(map[string]Record)
	for _, hash := range base.Hashes("node-1") {
		baseline[hash], _ = base.Lookup("node-1", hash)
	}
	ixInc := New()
	apInc := NewApplier(ixInc)
	for _, e := range history() {
		apInc.Apply(e)
	}
	ixInc.Replace("node-1", baseline)
	apInc.MarkRebuilt("node-1")
	apInc.ApplyBatch(increment())
	got, gotApplied := snapshotIndex(ixInc, apInc, "node-1")

	assertSameState(t, "baseline+increment vs full replay", want, wantApplied, got, gotApplied)
}

// TestApplyBatchThroughputTenThousand 覆盖万条事件批量应用吞吐（D168）：
// 万条事件一批一次锁提交在秒级量级内完成，确认位推进到末条，登记条目数一致。
func TestApplyBatchThroughputTenThousand(t *testing.T) {
	ix := New()
	ap := NewApplier(ix)
	events := make([]*api.StorageEvent, 0, 10000)
	for i := 1; i <= 10000; i++ {
		events = append(events, ev(KindRegister, "node-1", int64(i), fmt.Sprintf("hash-%d", i), api.BlockLayer_BLOCK_LAYER_LOCAL))
	}
	start := time.Now()
	ap.ApplyBatch(events)
	elapsed := time.Since(start)
	if elapsed > time.Second {
		t.Fatalf("10000-event batch took %v, want under 1s", elapsed)
	}
	if got := ap.Applied("node-1"); got != 10000 {
		t.Fatalf("applied = %d, want 10000", got)
	}
	if got := ix.Count("node-1"); got != 10000 {
		t.Fatalf("count = %d, want 10000", got)
	}
}
