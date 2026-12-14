package remote_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/TheWor1d877/KVFerry/storage/internal/blocktest"
	"github.com/TheWor1d877/KVFerry/storage/internal/remote"
)

// TestRingEmptyHasNoTarget 覆盖空环行为（D42、D281）：members 缺省空表示本地角色
// 不建环，Pick 无目标，放置报 ErrNoRing，回退读按未命中；无入口时下沉报 ErrNoEntry。
func TestRingEmptyHasNoTarget(t *testing.T) {
	ring := remote.NewRing(nil, nil)
	if got := ring.Pick(blocktest.Key("hash-a")); got != "" {
		t.Errorf("empty ring pick = %q, want empty", got)
	}
	if got := ring.Nodes(); len(got) != 0 {
		t.Errorf("empty ring nodes = %v, want none", got)
	}
	cl := remote.New(remote.Options{NodeID: "node-1", NodeSpec: testSpec()})
	defer func() { _ = cl.Close() }()
	if cl.HasRing() {
		t.Error("client without members built a ring, want none")
	}
	if _, err := cl.PlaceBlock(context.Background(), blocktest.Key("hash-a"), make([]byte, testBlockBytes)); !errors.Is(err, remote.ErrNoRing) {
		t.Errorf("place on empty ring = %v, want ErrNoRing", err)
	}
	if _, ok := cl.FetchRing(context.Background(), blocktest.Key("hash-a")); ok {
		t.Error("remote read on empty ring = hit, want miss")
	}
	if _, err := cl.StoreEntry(context.Background(), blocktest.Key("hash-a"), make([]byte, testBlockBytes)); !errors.Is(err, remote.ErrNoEntry) {
		t.Errorf("store without entries = %v, want ErrNoEntry", err)
	}
}

// TestRingReplicasSingleMatchesPick 覆盖副本数 1 与 Pick 一致（D281）：同一键的
// 单副本结果等于环归属节点。
func TestRingReplicasSingleMatchesPick(t *testing.T) {
	ring := remote.NewRing([]string{"r1", "r2", "r3", "r4", "r5"}, nil)
	for i := 0; i < 50; i++ {
		hash := fmt.Sprintf("hash-%d", i)
		got := ring.Replicas(hash, 1)
		if len(got) != 1 || got[0] != ring.Pick(hash) {
			t.Fatalf("replicas(%s, 1) = %v, pick = %q", hash, got, ring.Pick(hash))
		}
	}
}

// TestRingReplicasTwoDistinct 覆盖 RF=2 取两个不同物理节点（D281）。
func TestRingReplicasTwoDistinct(t *testing.T) {
	ring := remote.NewRing([]string{"r1", "r2", "r3"}, nil)
	got := ring.Replicas(blocktest.Key("hash-rf2"), 2)
	if len(got) != 2 || got[0] == got[1] {
		t.Fatalf("replicas(hash, 2) = %v, want two distinct nodes", got)
	}
}

// TestRingReplicasCapsAtNodeCount 覆盖副本数超过节点数时去重返回全部节点（D281）：
// 结果长度等于节点数，且与 Nodes 集合一致。
func TestRingReplicasCapsAtNodeCount(t *testing.T) {
	ring := remote.NewRing([]string{"r1", "r2", "r3"}, nil)
	got := ring.Replicas(blocktest.Key("hash-all"), 8)
	if len(got) != 3 {
		t.Fatalf("replicas(hash, 8) = %v, want 3 nodes", got)
	}
	seen := map[string]bool{}
	for _, n := range got {
		if seen[n] {
			t.Fatalf("replicas contains duplicate %q: %v", n, got)
		}
		seen[n] = true
	}
	for _, n := range ring.Nodes() {
		if !seen[n] {
			t.Errorf("replicas missing node %q: %v", n, got)
		}
	}
}

// TestRingReplicasEmpty 覆盖空环（D281）：副本选择返回空。
func TestRingReplicasEmpty(t *testing.T) {
	ring := remote.NewRing(nil, nil)
	if got := ring.Replicas(blocktest.Key("hash-a"), 3); len(got) != 0 {
		t.Errorf("replicas on empty ring = %v, want empty", got)
	}
}

// TestRingSameKeySingleSegmentOnPeer 覆盖同键两次写只留一段（D50、R26）：经 bufconn
// 对端验证幂等覆盖，全集群只留一份。
func TestRingSameKeySingleSegmentOnPeer(t *testing.T) {
	nodeSpec := testSpec()
	peer := startTestNode(t, "remote-1", nodeSpec, 64*4096, nil)
	cl := remote.New(remote.Options{
		NodeID:   "node-1",
		Members:  []string{"remote-1"},
		NodeSpec: nodeSpec,
		Dial:     peer.dialOf(),
	})
	defer func() { _ = cl.Close() }()
	ctx := context.Background()
	first := bytes.Repeat([]byte{0x11}, testBlockBytes)
	second := bytes.Repeat([]byte{0x22}, testBlockBytes)
	if acks, err := cl.PlaceBlock(ctx, blocktest.Key("hash-sink"), first); err != nil || acks != 1 {
		t.Fatalf("first place = acks %d, %v; want 1, nil", acks, err)
	}
	if acks, err := cl.PlaceBlock(ctx, blocktest.Key("hash-sink"), second); err != nil || acks != 1 {
		t.Fatalf("second place = acks %d, %v; want 1, nil", acks, err)
	}
	if used := peer.Store.UsedSegments(); used != 1 {
		t.Fatalf("peer segments = %d, want 1 (idempotent overwrite keeps one copy)", used)
	}
	got, ok := cl.FetchRing(ctx, blocktest.Key("hash-sink"))
	if !ok {
		t.Fatal("read back after overwrite = miss, want hit")
	}
	if !bytes.Equal(got, second) {
		t.Error("read back after overwrite differs from second write")
	}
}
