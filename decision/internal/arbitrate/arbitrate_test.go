package arbitrate

import (
	"math"
	"sync"
	"sync/atomic"
	"testing"
)

// pathRow 是 T1 路径行的表值：稳态带宽（字节/秒）与固定开销（秒）（D27）。
type pathRow struct {
	bw    float64
	fixed float64
}

// fakeTables 是表值注入桩：按字段返回固定表值，算例与取回与重算公式的手算对齐。
type fakeTables struct {
	count     atomic.Int64
	t1        map[Path]pathRow
	fwd       float64
	boost     float64
	tokenTime float64
	band      float64
}

func newFake() *fakeTables {
	return &fakeTables{
		t1: map[Path]pathRow{
			PathDRAM:       {bw: 1e9, fixed: 1e-4},
			PathNVMeDirect: {bw: 5e8, fixed: 2e-4},
			PathNVMeStaged: {bw: 4e8, fixed: 3e-4},
		},
		fwd:       0.8,
		boost:     1.5,
		tokenTime: 2e-6,
		band:      0.8,
	}
}

func (f *fakeTables) FetchPath(p Path) (float64, float64, bool) {
	f.count.Add(1)
	r, ok := f.t1[p]
	return r.bw, r.fixed, ok
}

func (f *fakeTables) ForwardDiscount(int, int) float64 { f.count.Add(1); return f.fwd }
func (f *fakeTables) TokenTime(int64) float64          { f.count.Add(1); return f.tokenTime }
func (f *fakeTables) BackwardBoost(int, int) float64   { f.count.Add(1); return f.boost }
func (f *fakeTables) HysteresisBand() float64          { return f.band }

// baseSnap 是快照坐标：排队延迟 10ms、在途占用 20%、decode 批 8、prefill 段量 1024、
// 拟发在飞块 4。有效带宽系数 = 0.8 × (1 − 0.2) = 0.64。
func baseSnap() Snapshot {
	return Snapshot{QueueDelaySec: 0.01, InflightRatio: 0.2, DecodeBatch: 8, PrefillTokens: 1024, InflightBlocks: 4}
}

func almostEq(a, b float64) bool {
	return math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b))
}

// hysteresisEmpty 断言迟滞表各分片均无残留（D72）。
func hysteresisEmpty(t *testing.T, a *Arbiter) {
	t.Helper()
	for i := range a.hyst.shards {
		if len(a.hyst.shards[i].last) != 0 {
			t.Fatalf("hysteresis shard %d not empty: %v", i, a.hyst.shards[i].last)
		}
	}
}

// TestDecideFormNotChunkedOutputsNotRetrievable 覆盖形态不支持分块取回时直接输出
// 不可取回，不查表、不写迟滞（D70）。
func TestDecideFormNotChunkedOutputsNotRetrievable(t *testing.T) {
	f := newFake()
	a := New(f)
	d := a.Decide(Input{FormChunked: false, Snapshot: baseSnap(), PrefixHashes: []string{"h1"}})
	if d.Action != ActionNotRetrievable {
		t.Errorf("action = %v, want 不可取回", d.Action)
	}
	if d.Reason != "" || d.Layers != nil || d.RetrieveSec != 0 || d.RecomputeSec != 0 || d.DeadlineMs != 0 {
		t.Errorf("decision = %+v, want bare not-retrievable", d)
	}
	if f.count.Load() != 0 {
		t.Errorf("table lookups = %d, want 0", f.count.Load())
	}
	hysteresisEmpty(t, a)
}

// TestDecideSingleLayerMatchesWholeSegment 覆盖命中块只在单层时与整段口径一致：
// 排队延迟与固定开销各计一次，字节项按总字节除以有效带宽（D62）。
// 手算：有效带宽 = 1e9 × 0.8 × 0.8 = 6.4e8；
// 取回 = 0.01 + 1e-4 + 768e6 ÷ 6.4e8 = 1.2101；
// 重算 = 768000 × 2e-6 × 1.5 = 2.304，输出取回。
func TestDecideSingleLayerMatchesWholeSegment(t *testing.T) {
	a := New(newFake())
	d := a.Decide(Input{
		PrefixHashes: []string{"h1", "h2"},
		Blocks: []HitBlock{
			{Hash: "h1", Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
			{Hash: "h2", Bytes: 256000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
		},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 1000,
	})
	if d.Action != ActionRetrieve {
		t.Fatalf("action = %v, want 取回", d.Action)
	}
	if !almostEq(d.RetrieveSec, 1.2101) {
		t.Errorf("retrieve = %v, want 1.2101", d.RetrieveSec)
	}
	if !almostEq(d.RecomputeSec, 2.304) {
		t.Errorf("recompute = %v, want 2.304", d.RecomputeSec)
	}
	if d.Reason != "" {
		t.Errorf("reason = %q, want empty", d.Reason)
	}
	// 期限随取回动作填入真实值，不再恒零占位（D71）。
	if d.DeadlineMs <= 0 {
		t.Errorf("deadline = %d, want positive on retrieve", d.DeadlineMs)
	}
	if len(d.Layers) != 1 || d.Layers[0].Layer != PathDRAM || d.Layers[0].Node != "node-1" {
		t.Fatalf("layers = %+v, want dram/node-1", d.Layers)
	}
	if len(d.Layers[0].Hashes) != 2 || d.Layers[0].Hashes[0] != "h1" || d.Layers[0].Hashes[1] != "h2" {
		t.Errorf("hashes = %v, want prefix order [h1 h2]", d.Layers[0].Hashes)
	}
}

// TestDecideLayeredMixedAcrossNodes 覆盖逐层混合求和与跨来源节点拆指令：
// 排队延迟与固定开销按节点各计一次，字节项按各层路径口径求和（D62）。
// 手算：取回 = (0.01 + 1e-4) + (0.01 + 5e-3) + 640000 ÷ 6.4e8 + 320000 ÷ 6.4e7 = 0.0311；
// 重算 = 960 × 2e-4 × 1.5 = 0.288，输出取回。
func TestDecideLayeredMixedAcrossNodes(t *testing.T) {
	f := newFake()
	f.t1[PathTCPRemote] = pathRow{bw: 1e8, fixed: 5e-3}
	f.tokenTime = 2e-4
	a := New(f)
	d := a.Decide(Input{
		PrefixHashes: []string{"h1", "h2"},
		Blocks: []HitBlock{
			{Hash: "h1", Bytes: 640000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
			{Hash: "h2", Bytes: 320000, Replicas: []Replica{{Layer: PathTCPRemote, Node: "node-2"}}},
		},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 1000,
	})
	if d.Action != ActionRetrieve {
		t.Fatalf("action = %v, want 取回", d.Action)
	}
	if !almostEq(d.RetrieveSec, 0.0311) {
		t.Errorf("retrieve = %v, want 0.0311", d.RetrieveSec)
	}
	if !almostEq(d.RecomputeSec, 0.288) {
		t.Errorf("recompute = %v, want 0.288", d.RecomputeSec)
	}
	if len(d.Layers) != 2 {
		t.Fatalf("layers = %+v, want two groups", d.Layers)
	}
	if d.Layers[0].Layer != PathDRAM || d.Layers[0].Node != "node-1" || len(d.Layers[0].Hashes) != 1 || d.Layers[0].Hashes[0] != "h1" {
		t.Errorf("layer[0] = %+v, want dram/node-1/[h1]", d.Layers[0])
	}
	if d.Layers[1].Layer != PathTCPRemote || d.Layers[1].Node != "node-2" || len(d.Layers[1].Hashes) != 1 || d.Layers[1].Hashes[0] != "h2" {
		t.Errorf("layer[1] = %+v, want tcp-remote/node-2/[h2]", d.Layers[1])
	}
}

// TestDecideReplicaPicksMinCostLayer 覆盖同块多份副本取耗时最小的层位作来源层，
// 与登记顺序无关，同节点一次固定开销（D89）。
// 手算：nvme-staged 项 = 64e6 ÷ 2.56e8 = 0.25，nvme-direct 项 = 64e6 ÷ 3.2e8 = 0.2，
// 取 nvme-direct；取回 = 0.01 + 3e-4 + 0.2 = 0.2103；重算 = 64000 × 1e-5 × 1.5 = 0.96。
func TestDecideReplicaPicksMinCostLayer(t *testing.T) {
	f := newFake()
	f.tokenTime = 1e-5
	a := New(f)
	d := a.Decide(Input{
		PrefixHashes: []string{"x"},
		Blocks: []HitBlock{
			{Hash: "x", Bytes: 64000000, Replicas: []Replica{
				{Layer: PathNVMeStaged, Node: "node-1"},
				{Layer: PathNVMeDirect, Node: "node-1"},
			}},
		},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 1000,
	})
	if d.Action != ActionRetrieve {
		t.Fatalf("action = %v, want 取回", d.Action)
	}
	if !almostEq(d.RetrieveSec, 0.2103) {
		t.Errorf("retrieve = %v, want 0.2103", d.RetrieveSec)
	}
	if len(d.Layers) != 1 || d.Layers[0].Layer != PathNVMeDirect || d.Layers[0].Node != "node-1" {
		t.Errorf("layers = %+v, want nvme-direct/node-1", d.Layers)
	}
}

// TestDecideSameCostReplicaKeepsFirstNode 覆盖候选耗时相等时保持登记顺序的来源层，
// 输出不随选路抖动（D89）。
func TestDecideSameCostReplicaKeepsFirstNode(t *testing.T) {
	f := newFake()
	f.tokenTime = 1e-5
	a := New(f)
	d := a.Decide(Input{
		PrefixHashes: []string{"y"},
		Blocks: []HitBlock{
			{Hash: "y", Bytes: 64000000, Replicas: []Replica{
				{Layer: PathDRAM, Node: "node-2"},
				{Layer: PathDRAM, Node: "node-1"},
			}},
		},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 1000,
	})
	if d.Action != ActionRetrieve {
		t.Fatalf("action = %v, want 取回", d.Action)
	}
	if len(d.Layers) != 1 || d.Layers[0].Node != "node-2" {
		t.Errorf("layers = %+v, want node-2 kept by first replica", d.Layers)
	}
}

// TestDecideSkipsReplicaWithMissingRow 覆盖候选路径缺行时跳过该候选继续选路，
// 剩余候选可用则正常取回（D92）。
func TestDecideSkipsReplicaWithMissingRow(t *testing.T) {
	f := newFake()
	f.tokenTime = 1e-5
	a := New(f)
	d := a.Decide(Input{
		PrefixHashes: []string{"z"},
		Blocks: []HitBlock{
			{Hash: "z", Bytes: 64000000, Replicas: []Replica{
				{Layer: PathTCPRemote, Node: "node-2"},
				{Layer: PathDRAM, Node: "node-1"},
			}},
		},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 1000,
	})
	if d.Action != ActionRetrieve {
		t.Fatalf("action = %v, want 取回", d.Action)
	}
	if len(d.Layers) != 1 || d.Layers[0].Layer != PathDRAM {
		t.Errorf("layers = %+v, want dram only", d.Layers)
	}
}

// TestDecideAllRowsMissingFallsBack 覆盖块的候选路径全部缺行时输出重算，
// 不产出无表值依据的取回耗时，也不写迟滞表（D92）。
func TestDecideAllRowsMissingFallsBack(t *testing.T) {
	a := New(newFake())
	d := a.Decide(Input{
		PrefixHashes: []string{"w"},
		Blocks: []HitBlock{
			{Hash: "w", Bytes: 64000000, Replicas: []Replica{{Layer: PathTCPRemote, Node: "node-2"}}},
		},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 1000,
	})
	if d.Action != ActionRecompute {
		t.Fatalf("action = %v, want 重算", d.Action)
	}
	if d.Reason != ReasonArithmetic {
		t.Errorf("reason = %q, want %q", d.Reason, ReasonArithmetic)
	}
	if d.Layers != nil {
		t.Errorf("layers = %+v, want nil", d.Layers)
	}
	hysteresisEmpty(t, a)
}

// TestDecideHysteresisKeepsWithinBand 覆盖两笔耗时的差距落在迟滞带内时沿用上一次动作：
// 手算第二次较小耗时 1.1 与较大耗时 1.2101 之比 0.909 ≥ 0.8，带内沿用（D72）。
func TestDecideHysteresisKeepsWithinBand(t *testing.T) {
	f := newFake()
	a := New(f)
	in := Input{
		PrefixHashes: []string{"h1", "h2"},
		Blocks: []HitBlock{
			{Hash: "h1", Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
			{Hash: "h2", Bytes: 256000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
		},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 1000,
	}
	if d := a.Decide(in); d.Action != ActionRetrieve {
		t.Fatalf("first action = %v, want 取回", d.Action)
	}
	// 第二次裸比较会翻转（1.1 < 1.2101），带内沿用输出取回。
	f.tokenTime = 1.1 / (768000.0 * 1.5)
	if d := a.Decide(in); d.Action != ActionRetrieve {
		t.Errorf("second action = %v, want kept 取回", d.Action)
	}
}

// TestDecideHysteresisFlipsOutsideBand 覆盖两笔耗时的差距落在迟滞带外时取耗时小的
// 一侧输出重算：0.5 与 1.2101 之比 0.413 < 0.8，带外翻转（D72）。
func TestDecideHysteresisFlipsOutsideBand(t *testing.T) {
	f := newFake()
	a := New(f)
	in := Input{
		PrefixHashes: []string{"h1", "h2"},
		Blocks: []HitBlock{
			{Hash: "h1", Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
			{Hash: "h2", Bytes: 256000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
		},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 1000,
	}
	if d := a.Decide(in); d.Action != ActionRetrieve {
		t.Fatalf("first action = %v, want 取回", d.Action)
	}
	f.tokenTime = 0.5 / (768000.0 * 1.5)
	d := a.Decide(in)
	if d.Action != ActionRecompute {
		t.Errorf("second action = %v, want flipped 重算", d.Action)
	}
	if d.Reason != ReasonArithmetic {
		t.Errorf("reason = %q, want %q", d.Reason, ReasonArithmetic)
	}
}

// TestDecideHysteresisFirstBareCompare 覆盖首次决策无旧结果可沿用按裸比较：
// 两笔谁小输出谁，两个新前缀互不干扰（D72）。
func TestDecideHysteresisFirstBareCompare(t *testing.T) {
	f := newFake()
	a := New(f)
	blocks := func(hash string) []HitBlock {
		return []HitBlock{{Hash: hash, Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}}}
	}
	recompute := func(target float64) float64 { return target / (512000.0 * 1.5) }
	// 重算 0.6 小于取回 0.8101，裸比较输出重算。
	f.tokenTime = recompute(0.6)
	if d := a.Decide(Input{PrefixHashes: []string{"p1"}, Blocks: blocks("p1"), Snapshot: baseSnap(), FormChunked: true, BytesPerToken: 1000}); d.Action != ActionRecompute {
		t.Errorf("action = %v, want 重算", d.Action)
	}
	// 重算 2.4 大于取回 0.8101，裸比较输出取回。
	f.tokenTime = recompute(2.4)
	if d := a.Decide(Input{PrefixHashes: []string{"p2"}, Blocks: blocks("p2"), Snapshot: baseSnap(), FormChunked: true, BytesPerToken: 1000}); d.Action != ActionRetrieve {
		t.Errorf("action = %v, want 取回", d.Action)
	}
}

// TestDecideConcurrentSamePrefixStable 覆盖并发同前缀迟滞动作不抖动：
// 两前缀各自的裸比较结果唯一，并发读写后输出保持一致（D72）。
// 手算（本测试快照排队延迟为 0）：前缀 p1 取回 = 固定开销 1e-4 + 736e6 ÷ 6.4e8 = 1.1501，
// 重算 = 736000 × 1.2e-6 × 1.5 = 1.3248，裸比较输出取回，带内比 0.868 ≥ 0.8 沿用取回；
// 前缀 p2 取回 = 固定开销 5e-3 + 128e6 ÷ 6.4e7 = 2.005，重算 = 128000 × 1.2e-6 × 1.5 = 0.2304，
// 带外取小输出重算。
func TestDecideConcurrentSamePrefixStable(t *testing.T) {
	f := newFake()
	f.t1[PathTCPRemote] = pathRow{bw: 1e8, fixed: 5e-3}
	f.tokenTime = 1.2e-6
	a := New(f)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		hash := "p1"
		if i%2 == 1 {
			hash = "p2"
		}
		wg.Add(1)
		go func(hash string) {
			defer wg.Done()
			in := Input{
				PrefixHashes:  []string{hash},
				Snapshot:      Snapshot{QueueDelaySec: 0, InflightRatio: 0.2, DecodeBatch: 8, PrefillTokens: 1024, InflightBlocks: 4},
				FormChunked:   true,
				BytesPerToken: 1000,
			}
			var want Action
			if hash == "p1" {
				want = ActionRetrieve
				in.Blocks = []HitBlock{{Hash: hash, Bytes: 736000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}}}
			} else {
				want = ActionRecompute
				in.Blocks = []HitBlock{{Hash: hash, Bytes: 128000000, Replicas: []Replica{{Layer: PathTCPRemote, Node: "node-2"}}}}
			}
			if d := a.Decide(in); d.Action != want {
				t.Errorf("prefix %s action = %v, want %v", hash, d.Action, want)
			}
		}(hash)
	}
	wg.Wait()
}

// TestOverheadWithinLimit 覆盖开销合计判定：查表算术耗时加上报耗时对照当前
// decode 步时间的 1%，恰在限内算限内（D75）。
func TestOverheadWithinLimit(t *testing.T) {
	cases := []struct {
		lookupMs     float64
		reportedMs   float64
		decodeStepMs float64
		want         bool
	}{
		{lookupMs: 0.4, reportedMs: 0.5, decodeStepMs: 100, want: true},
		{lookupMs: 0.5, reportedMs: 0.5, decodeStepMs: 100, want: true},
		{lookupMs: 0.6, reportedMs: 0.5, decodeStepMs: 100, want: false},
		{lookupMs: 0.4, reportedMs: 0.5, decodeStepMs: 0, want: false},
	}
	for _, c := range cases {
		if got := OverheadWithinLimit(c.lookupMs, c.reportedMs, c.decodeStepMs); got != c.want {
			t.Errorf("OverheadWithinLimit(%v, %v, %v) = %v, want %v", c.lookupMs, c.reportedMs, c.decodeStepMs, got, c.want)
		}
	}
}
