package costtable

import (
	"sync"
	"testing"

	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
)

// swappedDramFit 是换引用用例的 T1 dram 行桩值：p25 带宽 4 GiB/s、p25 固定开销
// 100 微秒（D27），与 fixture 缺省 2 GiB/s 区分。
func swappedDramFit() map[string]any {
	return map[string]any{
		"bandwidth_gib_s_median": 5.0,
		"bandwidth_gib_s_p25":    4.0,
		"fixed_cost_s_median":    1.5e-4,
		"fixed_cost_s_p25":       1.0e-4,
		"min_block_mib":          8,
		"min_block_s_median":     0.012,
		"min_block_s_p25":        0.01,
	}
}

// TestProviderSnapshotAndVersionSameOrigin 覆盖快照同源口径（D186、D187）：
// Snapshot 返回的表引用与版本号取自同一次加锁区间，版本号与表自身版本一致，
// Version 与 Snapshot 同源。
func TestProviderSnapshotAndVersionSameOrigin(t *testing.T) {
	root, version := writeFixture(t, nil, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatalf("装载失败: %v", err)
	}
	p := NewProvider(tb)
	snap := p.Snapshot()
	if snap.Tables != tb {
		t.Fatal("snapshot tables mismatch")
	}
	if snap.Version != version || snap.Version != snap.Tables.Version {
		t.Fatalf("snapshot version = %q, want %s（D187 同源）", snap.Version, version)
	}
	if v := p.Version(); v != version {
		t.Fatalf("version = %q, want %s", v, version)
	}
}

// TestProviderSwapTakesEffectForNextDecision 覆盖换引用生效（D186）：换引用后
// 下一次快照与查表按新表产出（下一条决策按新表算的 Provider 层等价覆盖）；
// 进入时快照持有的旧表引用装载后只读，不受换引用影响（D187）。
func TestProviderSwapTakesEffectForNextDecision(t *testing.T) {
	root := t.TempDir()
	writeVersionDir(t, root, "20260101T000101Z", nil, nil)
	old, err := Load(root, "20260101T000101Z")
	if err != nil {
		t.Fatalf("load old: %v", err)
	}
	p := NewProvider(old)
	if bw, _, ok := p.FetchPath(arbitrate.Path("dram")); !ok || bw != 2.0*(1<<30) {
		t.Fatalf("fetch on old table = (%v, %v), want 2 GiB/s", bw, ok)
	}
	entry := p.Snapshot()

	// 新版本目录 T1 dram 行带宽改 4 GiB/s，装载后经重读执行体口径换引用（D186）。
	writeVersionDir(t, root, "20260101T000201Z", func(files map[string]map[string]any) {
		t1 := files[t1File]["t1"].(map[string]any)
		t1["dram"] = swappedDramFit()
	}, nil)
	next, err := Load(root, "20260101T000201Z")
	if err != nil {
		t.Fatalf("load next: %v", err)
	}
	p.setTables(next)
	snap := p.Snapshot()
	if snap.Tables != next || snap.Version != "20260101T000201Z" {
		t.Fatalf("snapshot after swap version = %q, want new table with 20260101T000201Z", snap.Version)
	}
	if bw, _, ok := p.FetchPath(arbitrate.Path("dram")); !ok || bw != 4.0*(1<<30) {
		t.Fatalf("fetch after swap = (%v, %v), want 4 GiB/s from new table（D186）", bw, ok)
	}
	if entry.Version != "20260101T000101Z" || entry.Tables != old {
		t.Fatalf("entry snapshot = (%v), want old table kept（D187 进行中的决策用进入时快照）", entry.Version)
	}
}

// TestProviderConcurrentReadersAndSwap 覆盖并发读与换引用竞争安全：并发
// Snapshot、Version 与查表伴随换引用无数据竞争（-race 下验证）。
func TestProviderConcurrentReadersAndSwap(t *testing.T) {
	root := t.TempDir()
	writeVersionDir(t, root, "20260101T000101Z", nil, nil)
	tb, err := Load(root, "20260101T000101Z")
	if err != nil {
		t.Fatalf("装载失败: %v", err)
	}
	p := NewProvider(tb)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_ = p.Snapshot()
				_ = p.Version()
				_, _, _ = p.FetchPath(arbitrate.Path("dram"))
				_ = p.TokenTime(1024)
				_ = p.ForwardDiscount(1, 512)
				_ = p.BackwardBoost(1, 2)
				_ = p.HysteresisBand()
			}
		}()
	}
	for k := 0; k < 4; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				p.setTables(tb)
			}
		}()
	}
	wg.Wait()
	if v := p.Version(); v != "20260101T000101Z" {
		t.Fatalf("version after concurrent access = %q, want 20260101T000101Z", v)
	}
}
