package index

import (
	"testing"

	"github.com/TheWor1d877/KVFerry/storage/api"
)

// skipState 是节点状态注入桩（D51）：按集合决定节点是否跳过。
type skipState struct {
	skipped map[string]bool
}

func (s *skipState) Skip(node string) bool { return s.skipped[node] }

// TestHitReturnsLayerAndOffset 覆盖命中返回层位与偏移（D51、D53）。
func TestHitReturnsLayerAndOffset(t *testing.T) {
	ix := New()
	ix.Insert("node-1", testKey("hash-a"), Record{Layer: api.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 227, Length: 64})
	q := NewQuerier(ix, BuildForm(baseFormConfig()), func() bool { return false }, nil)
	rec, ok := q.Hit(testKey("hash-a"), baseSpec())
	if !ok {
		t.Fatal("hit = miss, want hit")
	}
	if rec.Layer != api.BlockLayer_BLOCK_LAYER_LOCAL || rec.Offset != 227 || rec.Length != 64 || rec.Node != "node-1" {
		t.Errorf("record = %+v, want local/227/64/node-1", rec)
	}
}

// TestHitSkipsUnreachableNode 覆盖失联节点跳过，登记保留（D51）。
func TestHitSkipsUnreachableNode(t *testing.T) {
	ix := New()
	ix.Insert("node-1", testKey("hash-a"), Record{Layer: api.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 71, Length: 64})
	state := &skipState{skipped: map[string]bool{"node-1": true}}
	q := NewQuerier(ix, BuildForm(baseFormConfig()), func() bool { return false }, state)
	if _, ok := q.Hit(testKey("hash-a"), baseSpec()); ok {
		t.Error("hit on skipped node, want miss")
	}
	state.skipped["node-1"] = false
	if _, ok := q.Hit(testKey("hash-a"), baseSpec()); !ok {
		t.Error("hit after node recovered, want hit")
	}
}

// TestMissReturnsEmpty 覆盖未命中返回空（D53）。
func TestMissReturnsEmpty(t *testing.T) {
	ix := New()
	q := NewQuerier(ix, BuildForm(baseFormConfig()), func() bool { return false }, nil)
	rec, ok := q.Hit(testKey("missing"), baseSpec())
	if ok {
		t.Error("hit on empty index, want miss")
	}
	if rec != (Record{}) {
		t.Errorf("record on miss = %+v, want zero", rec)
	}
}

// TestCrossSpecMiss 覆盖跨口径块按未命中（D53）。
func TestCrossSpecMiss(t *testing.T) {
	ix := New()
	ix.Insert("node-1", testKey("hash-a"), Record{Layer: api.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 71, Length: 64})
	q := NewQuerier(ix, BuildForm(baseFormConfig()), func() bool { return false }, nil)
	other := baseSpec()
	other.KVPrecision = "bf16"
	if _, ok := q.Hit(testKey("hash-a"), other); ok {
		t.Error("hit with different spec, want miss")
	}
}

// TestHitsCollectsAllReplicas 覆盖同块跨节点多份登记全部返回（D89）。
func TestHitsCollectsAllReplicas(t *testing.T) {
	ix := New()
	ix.Insert("node-1", testKey("hash-a"), Record{Layer: api.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 71, Length: 64})
	ix.Insert("node-2", testKey("hash-a"), Record{Layer: api.BlockLayer_BLOCK_LAYER_REMOTE, Offset: 88, Length: 64})
	q := NewQuerier(ix, BuildForm(baseFormConfig()), func() bool { return false }, nil)
	records := q.Hits(testKey("hash-a"), baseSpec())
	if len(records) != 2 {
		t.Fatalf("hits = %d, want 2", len(records))
	}
	nodes := map[string]Record{records[0].Node: records[0], records[1].Node: records[1]}
	if len(nodes) != 2 {
		t.Fatalf("duplicate nodes in hits: %+v", records)
	}
	if nodes["node-1"].Layer != api.BlockLayer_BLOCK_LAYER_LOCAL || nodes["node-2"].Layer != api.BlockLayer_BLOCK_LAYER_REMOTE {
		t.Errorf("layers = %+v, want node-1 local and node-2 remote", records)
	}
}

// TestHitsRespectsWindowAndSpec 覆盖重建窗口内与跨口径查询返回空（D53、R32）。
func TestHitsRespectsWindowAndSpec(t *testing.T) {
	ix := New()
	ix.Insert("node-1", testKey("hash-a"), Record{Layer: api.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 71, Length: 64})
	windowOpen := false
	q := NewQuerier(ix, BuildForm(baseFormConfig()), func() bool { return windowOpen }, nil)
	if records := q.Hits(testKey("hash-a"), baseSpec()); len(records) != 1 {
		t.Fatalf("hits outside window = %d, want 1", len(records))
	}
	windowOpen = true
	if records := q.Hits(testKey("hash-a"), baseSpec()); len(records) != 0 {
		t.Fatalf("hits inside rebuild window = %d, want 0", len(records))
	}
	windowOpen = false
	other := baseSpec()
	other.KVPrecision = "bf16"
	if records := q.Hits(testKey("hash-a"), other); len(records) != 0 {
		t.Fatalf("hits with different spec = %d, want 0", len(records))
	}
}

// TestHitsSkipsUnreachableNode 覆盖失联节点登记在批量查询中同样跳过（D51）。
func TestHitsSkipsUnreachableNode(t *testing.T) {
	ix := New()
	ix.Insert("node-1", testKey("hash-a"), Record{Layer: api.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 71, Length: 64})
	state := &skipState{skipped: map[string]bool{"node-1": true}}
	q := NewQuerier(ix, BuildForm(baseFormConfig()), func() bool { return false }, state)
	if records := q.Hits(testKey("hash-a"), baseSpec()); len(records) != 0 {
		t.Fatalf("hits on skipped node = %d, want 0", len(records))
	}
	state.skipped["node-1"] = false
	if records := q.Hits(testKey("hash-a"), baseSpec()); len(records) != 1 {
		t.Fatalf("hits after node recovered = %d, want 1", len(records))
	}
}
