package remote_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/internal/blocktest"
	"github.com/TheWor1d877/KVFerry/storage/internal/remote"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// migrateCandidates 找出上一个环归属本地、且新环副本集合不含本地的块键（D282）。
func migrateCandidates(prev, next *remote.Ring, local string, rf, want int) []string {
	var out []string
	for i := 0; i < 20000 && len(out) < want; i++ {
		hash := blocktest.Key(fmt.Sprintf("migrate-%d", i))
		if prev.Pick(hash) != local {
			continue
		}
		replicas := next.Replicas(hash, rf)
		skip := false
		for _, r := range replicas {
			if r == local {
				skip = true
				break
			}
		}
		if !skip {
			out = append(out, hash)
		}
	}
	return out
}

func migrateSeed(t *testing.T, node *testNode, hashes []string) {
	t.Helper()
	for i, hash := range hashes {
		data := bytes.Repeat([]byte{byte(i%200 + 1)}, testBlockBytes)
		if _, _, err := node.Store.Put(hash, data); err != nil {
			t.Fatalf("seed block %s: %v", hash, err)
		}
	}
}

const migrateLocal = "mig-1"

// TestMigrateMovesOldOwnedBlocks 覆盖环从 2 变 3 的迁移（D282）：旧环归属本地的
// 块写到新副本，本地副本回收，新副本可读回。
func TestMigrateMovesOldOwnedBlocks(t *testing.T) {
	nodeSpec := testSpec()
	n1 := startTestNode(t, migrateLocal, nodeSpec, 64*4096, nil)
	n2 := startTestNode(t, "mig-2", nodeSpec, 64*4096, nil)
	n3 := startTestNode(t, "mig-3", nodeSpec, 64*4096, nil)
	nodes := []string{"mig-1", "mig-2", "mig-3"}
	prev := remote.NewRing([]string{"mig-1", "mig-2"}, nil)
	next := remote.NewRing(nodes, nil)
	// 复制因子取 1：旧副本位于新增节点的顺时针后继，RF=2 时旧节点仍是第二个
	// 副本，不满足「新副本集合不含本地」（D281、D282）。
	hashes := migrateCandidates(prev, next, migrateLocal, 1, 3)
	if len(hashes) < 3 {
		t.Fatalf("candidates = %v, want at least 3", hashes)
	}
	migrateSeed(t, n1, hashes)
	// 旧环归属其他节点的块不迁移：即使落在本地也保留。
	control := ""
	for i := 0; i < 20000 && control == ""; i++ {
		hash := blocktest.Key(fmt.Sprintf("control-%d", i))
		if prev.Pick(hash) == "mig-2" {
			control = hash
		}
	}
	migrateSeed(t, n1, []string{control})

	cl := remote.New(remote.Options{
		NodeID:            "client",
		Members:           nodes,
		NodeSpec:          nodeSpec,
		Dial:              dialNodes(n1, n2, n3),
		ReplicationFactor: 1,
	})
	defer func() { _ = cl.Close() }()
	stats := remote.Migrate(context.Background(), remote.MigrateOptions{
		NodeID:            migrateLocal,
		PrevRing:          prev,
		NewRing:           next,
		ReplicationFactor: 1,
		Blocks:            n1.Store.RegisteredHashes,
		GetLocal: func(hash string) ([]byte, bool) {
			data, _, err := n1.Store.Get(hash)
			return data, err == nil
		},
		Drop: func(hash string) {
			n1.Store.DropBlock(hash, segment.ReasonRebalance)
		},
		Put:         cl.PutBlock,
		Concurrency: 4,
		Retries:     3,
		BackoffBase: time.Millisecond,
		Log:         telemetry.New(),
	})
	if stats.Pushed != int64(len(hashes)) || stats.Retained != 0 {
		t.Fatalf("stats = %+v, want pushed=%d retained=0", stats, len(hashes))
	}
	if stats.Skipped < 1 {
		t.Errorf("skipped = %d, want control block skipped", stats.Skipped)
	}
	for i, hash := range hashes {
		if _, _, err := n1.Store.Get(hash); err == nil {
			t.Errorf("old owner still has %s after migration", hash)
		}
		got, ok := cl.FetchRing(context.Background(), hash)
		if !ok || !bytes.Equal(got, bytes.Repeat([]byte{byte(i%200 + 1)}, testBlockBytes)) {
			t.Errorf("new replica read %s = ok %v", hash, ok)
		}
	}
	if _, _, err := n1.Store.Get(control); err != nil {
		t.Errorf("control block owned by other node was dropped: %v", err)
	}
}

// TestMigrateSkipsWhenLocalNotInPrevRing 覆盖本地节点不在旧环（D282）：整轮跳过，
// 普通落地块不推走。
func TestMigrateSkipsWhenLocalNotInPrevRing(t *testing.T) {
	nodeSpec := testSpec()
	n1 := startTestNode(t, migrateLocal, nodeSpec, 64*4096, nil)
	prev := remote.NewRing([]string{"mig-2", "mig-3"}, nil)
	next := remote.NewRing([]string{"mig-1", "mig-2", "mig-3"}, nil)
	hashes := []string{blocktest.Key("keep-1"), blocktest.Key("keep-2")}
	migrateSeed(t, n1, hashes)
	stats := remote.Migrate(context.Background(), remote.MigrateOptions{
		NodeID:   migrateLocal,
		PrevRing: prev,
		NewRing:  next,
		Blocks:   n1.Store.RegisteredHashes,
		GetLocal: func(string) ([]byte, bool) { return nil, false },
		Drop:     func(string) {},
		Put:      func(context.Context, string, string, []byte) error { return nil },
		Log:      telemetry.New(),
	})
	if stats.Skipped != int64(len(hashes)) || stats.Pushed != 0 {
		t.Fatalf("stats = %+v, want all skipped", stats)
	}
	for _, hash := range hashes {
		if _, _, err := n1.Store.Get(hash); err != nil {
			t.Errorf("block %s should stay local: %v", hash, err)
		}
	}
}

// TestMigrateRetainsWhenAllTargetsFail 覆盖新副本全部写失败（D282）：块保留本地并
// 计入 retained。
func TestMigrateRetainsWhenAllTargetsFail(t *testing.T) {
	nodeSpec := testSpec()
	n1 := startTestNode(t, migrateLocal, nodeSpec, 64*4096, nil)
	prev := remote.NewRing([]string{"mig-1", "mig-2"}, nil)
	next := remote.NewRing([]string{"mig-2", "mig-3"}, nil)
	hashes := migrateCandidates(prev, next, migrateLocal, 2, 2)
	if len(hashes) < 2 {
		t.Fatalf("candidates = %v, want 2", hashes)
	}
	migrateSeed(t, n1, hashes)
	stats := remote.Migrate(context.Background(), remote.MigrateOptions{
		NodeID:      migrateLocal,
		PrevRing:    prev,
		NewRing:     next,
		Blocks:      n1.Store.RegisteredHashes,
		GetLocal:    func(hash string) ([]byte, bool) { data, _, err := n1.Store.Get(hash); return data, err == nil },
		Drop:        func(string) { t.Error("retained block must not be dropped") },
		Put:         func(context.Context, string, string, []byte) error { return errors.New("target down") },
		Retries:     1,
		BackoffBase: time.Millisecond,
		Log:         telemetry.New(),
	})
	if stats.Retained != int64(len(hashes)) || stats.Pushed != 0 {
		t.Fatalf("stats = %+v, want all retained", stats)
	}
	for _, hash := range hashes {
		if _, _, err := n1.Store.Get(hash); err != nil {
			t.Errorf("retained block %s missing: %v", hash, err)
		}
	}
}

// TestMigrateStopsOnContextCancel 覆盖 ctx 取消立即停止（D282）：取消后不推块，
// 本地块全部保留。
func TestMigrateStopsOnContextCancel(t *testing.T) {
	nodeSpec := testSpec()
	n1 := startTestNode(t, migrateLocal, nodeSpec, 64*4096, nil)
	prev := remote.NewRing([]string{"mig-1", "mig-2"}, nil)
	next := remote.NewRing([]string{"mig-2", "mig-3"}, nil)
	hashes := migrateCandidates(prev, next, migrateLocal, 2, 2)
	migrateSeed(t, n1, hashes)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stats := remote.Migrate(ctx, remote.MigrateOptions{
		NodeID:   migrateLocal,
		PrevRing: prev,
		NewRing:  next,
		Blocks:   n1.Store.RegisteredHashes,
		GetLocal: func(hash string) ([]byte, bool) { data, _, err := n1.Store.Get(hash); return data, err == nil },
		Drop:     func(string) { t.Error("canceled migration must not drop") },
		Put: func(context.Context, string, string, []byte) error {
			t.Error("canceled migration must not put")
			return nil
		},
		Log: telemetry.New(),
	})
	if stats.Pushed != 0 || stats.Retained != 0 || stats.Failed != 0 {
		t.Fatalf("stats = %+v, want no block processed", stats)
	}
}

// TestMigrateRetriesThenPushes 覆盖单块重试（D282）：前两次失败第三次成功后回收
// 本地副本。
func TestMigrateRetriesThenPushes(t *testing.T) {
	nodeSpec := testSpec()
	n1 := startTestNode(t, migrateLocal, nodeSpec, 64*4096, nil)
	prev := remote.NewRing([]string{"mig-1", "mig-2"}, nil)
	next := remote.NewRing([]string{"mig-2", "mig-3"}, nil)
	hashes := migrateCandidates(prev, next, migrateLocal, 2, 1)
	if len(hashes) != 1 {
		t.Fatalf("candidates = %v, want 1", hashes)
	}
	migrateSeed(t, n1, hashes)
	var attempts atomic.Int64
	dropped := atomic.Int64{}
	stats := remote.Migrate(context.Background(), remote.MigrateOptions{
		NodeID:   migrateLocal,
		PrevRing: prev,
		NewRing:  next,
		Blocks:   n1.Store.RegisteredHashes,
		GetLocal: func(hash string) ([]byte, bool) { data, _, err := n1.Store.Get(hash); return data, err == nil },
		Drop:     func(string) { dropped.Add(1) },
		Put: func(context.Context, string, string, []byte) error {
			if attempts.Add(1) < 3 {
				return errors.New("transient")
			}
			return nil
		},
		Retries:     3,
		BackoffBase: time.Millisecond,
		Log:         telemetry.New(),
	})
	if stats.Pushed != 1 || attempts.Load() != 3 || dropped.Load() != 1 {
		t.Fatalf("stats = %+v attempts = %d dropped = %d", stats, attempts.Load(), dropped.Load())
	}
}
