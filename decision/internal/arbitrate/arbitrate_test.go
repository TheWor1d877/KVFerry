package arbitrate

import (
	"math"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/TheWor1d877/KVFerry/decision/internal/index"
)

// ak 构造测试三段键（D312）：布局取固定值，分片取零，块哈希取标签；仲裁算例
// 只需按键区分前缀链与命中块，不依赖具体布局。
func ak(label string) index.Key {
	return index.Key{LayoutID: "0123456789abcdef", BlockHash: label}
}

// aks 按标签顺序构造三段键链（D312），供前缀链输入。
func aks(labels ...string) []index.Key {
	out := make([]index.Key, 0, len(labels))
	for _, label := range labels {
		out = append(out, ak(label))
	}
	return out
}

// pathRow 是 T1 路径行的表值：稳态带宽（字节/秒）、固定开销（秒）与最小档
// 字节数、p25 直测耗时（秒）（D27）。
type pathRow struct {
	bw       float64
	fixed    float64
	minBytes int64
	minSec   float64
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

func (f *fakeTables) FetchMinBlock(p Path) (int64, float64, bool) {
	r, ok := f.t1[p]
	if !ok || r.minBytes <= 0 || r.minSec <= 0 {
		return 0, 0, false
	}
	return r.minBytes, r.minSec, true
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

// TestPathOfLayerSelectsRowsByTransferPathAndDirectMode 覆盖装配期路径行映射
// （D183、D249）：同主机登记块按直连定档映射——gds 与 compat 取 nvme-direct，
// disabled 与未声明零值取 tcp-loopback；跨机登记按 transfer_path 选行——rdma
// 按装配期拓扑取 rdma-hbm 或 rdma-pinned（拓扑缺省落主机中转），tcp 取
// tcp-remote，映射不随直连定档改变（D249）。
func TestPathOfLayerSelectsRowsByTransferPathAndDirectMode(t *testing.T) {
	cases := []struct {
		remote bool
		tp     TransferPath
		topo   Topology
		direct DirectMode
		want   Path
	}{
		{remote: false, direct: DirectGDS, want: PathNVMeDirect},
		{remote: false, direct: DirectCompat, want: PathNVMeDirect},
		{remote: false, direct: DirectDisabled, want: PathTCPLoopback},
		{remote: false, direct: "", want: PathTCPLoopback},
		{remote: false, tp: TransferTCP, topo: TopologyHBM, direct: DirectDisabled, want: PathTCPLoopback},
		{remote: false, tp: TransferRDMA, topo: TopologyHBM, direct: DirectDisabled, want: PathTCPLoopback},
		{remote: true, tp: TransferTCP, topo: TopologyHBM, direct: DirectDisabled, want: PathTCPRemote},
		{remote: true, tp: TransferTCP, topo: TopologyPinned, direct: DirectDisabled, want: PathTCPRemote},
		{remote: true, tp: TransferRDMA, topo: TopologyHBM, direct: DirectDisabled, want: PathRDMAHBM},
		{remote: true, tp: TransferRDMA, topo: TopologyPinned, direct: DirectDisabled, want: PathRDMAPinned},
		{remote: true, tp: TransferRDMA, topo: "", direct: DirectDisabled, want: PathRDMAPinned},
		// 跨机映射不随直连定档改变（D249）。
		{remote: true, tp: TransferRDMA, topo: TopologyHBM, direct: DirectGDS, want: PathRDMAHBM},
		{remote: true, tp: TransferTCP, topo: TopologyPinned, direct: DirectCompat, want: PathTCPRemote},
	}
	for _, c := range cases {
		if got := PathOfLayer(c.remote, c.tp, c.topo, c.direct); got != c.want {
			t.Errorf("PathOfLayer(remote=%v, %q, %q, %q) = %q, want %q", c.remote, c.tp, c.topo, c.direct, got, c.want)
		}
	}
}

// TestDecideBillsRDMAPathRow 覆盖 RDMA 行键进取回账（D180、D183）：跨机块登记
// rdma-hbm 行后按该行带宽与固定开销算账。
// 手算：rdma-hbm 行带宽 2e9、固定 5e-4，eff = 2e9 × 0.8 × 0.8 = 1.28e9，
// 取回 = 0.01 + 5e-4 + 640000000 ÷ 1.28e9 = 0.5105；重算 = 640000 × 2e-6 × 1.5 =
// 1.92，输出取回。
func TestDecideBillsRDMAPathRow(t *testing.T) {
	f := newFake()
	f.t1[PathRDMAHBM] = pathRow{bw: 2e9, fixed: 5e-4}
	a := New(f)
	d := a.Decide(Input{
		PrefixKeys:    aks("r"),
		Blocks:        []HitBlock{{Key: ak("r"), Bytes: 640000000, Replicas: []Replica{{Layer: PathRDMAHBM, Node: "node-2"}}}},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 1000,
	})
	if d.Action != ActionRetrieve {
		t.Fatalf("action = %v, want 取回", d.Action)
	}
	if !almostEq(d.RetrieveSec, 0.01+5e-4+640000000.0/1.28e9) {
		t.Errorf("retrieve = %v, want 0.5105 billed by rdma-hbm row", d.RetrieveSec)
	}
	if len(d.Layers) != 1 || d.Layers[0].Layer != PathRDMAHBM || d.Layers[0].Node != "node-2" {
		t.Errorf("layers = %+v, want rdma-hbm/node-2", d.Layers)
	}
}

// TestDecideFormNotChunkedOutputsNotRetrievable 覆盖形态不支持分块取回时直接输出
// 不可取回，不查表、不写迟滞（D70）。
func TestDecideFormNotChunkedOutputsNotRetrievable(t *testing.T) {
	f := newFake()
	a := New(f)
	d := a.Decide(Input{FormChunked: false, Snapshot: baseSnap(), PrefixKeys: aks("h1")})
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
// 排队延迟按节点一次、固定开销按块请求各一次，字节项按总字节除以有效带宽（D62）。
// 手算：有效带宽 = 1e9 × 0.8 × 0.8 = 6.4e8；
// 取回 = 0.01 + 2 × 1e-4 + 768e6 ÷ 6.4e8 = 1.2102；
// 重算 = 768000 × 2e-6 × 1.5 = 2.304，输出取回。
func TestDecideSingleLayerMatchesWholeSegment(t *testing.T) {
	a := New(newFake())
	d := a.Decide(Input{
		PrefixKeys: aks("h1", "h2"),
		Blocks: []HitBlock{
			{Key: ak("h1"), Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
			{Key: ak("h2"), Bytes: 256000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
		},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 1000,
	})
	if d.Action != ActionRetrieve {
		t.Fatalf("action = %v, want 取回", d.Action)
	}
	if !almostEq(d.RetrieveSec, 1.2102) {
		t.Errorf("retrieve = %v, want 1.2102", d.RetrieveSec)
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
	if len(d.Layers[0].Blocks) != 2 || d.Layers[0].Blocks[0].Key != ak("h1") || d.Layers[0].Blocks[1].Key != ak("h2") {
		t.Errorf("hashes = %v, want prefix order [h1 h2]", d.Layers[0].Blocks)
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
		PrefixKeys: aks("h1", "h2"),
		Blocks: []HitBlock{
			{Key: ak("h1"), Bytes: 640000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
			{Key: ak("h2"), Bytes: 320000, Replicas: []Replica{{Layer: PathTCPRemote, Node: "node-2"}}},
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
	if d.Layers[0].Layer != PathDRAM || d.Layers[0].Node != "node-1" || len(d.Layers[0].Blocks) != 1 || d.Layers[0].Blocks[0].Key != ak("h1") {
		t.Errorf("layer[0] = %+v, want dram/node-1/[h1]", d.Layers[0])
	}
	if d.Layers[1].Layer != PathTCPRemote || d.Layers[1].Node != "node-2" || len(d.Layers[1].Blocks) != 1 || d.Layers[1].Blocks[0].Key != ak("h2") {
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
		PrefixKeys: aks("x"),
		Blocks: []HitBlock{
			{Key: ak("x"), Bytes: 64000000, Replicas: []Replica{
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
		PrefixKeys: aks("y"),
		Blocks: []HitBlock{
			{Key: ak("y"), Bytes: 64000000, Replicas: []Replica{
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
		PrefixKeys: aks("z"),
		Blocks: []HitBlock{
			{Key: ak("z"), Bytes: 64000000, Replicas: []Replica{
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
		PrefixKeys: aks("w"),
		Blocks: []HitBlock{
			{Key: ak("w"), Bytes: 64000000, Replicas: []Replica{{Layer: PathTCPRemote, Node: "node-2"}}},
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
// 手算第二次较小耗时 1.1 与较大耗时 1.2102 之比 0.909 ≥ 0.8，带内沿用（D72）。
func TestDecideHysteresisKeepsWithinBand(t *testing.T) {
	f := newFake()
	a := New(f)
	in := Input{
		PrefixKeys: aks("h1", "h2"),
		Blocks: []HitBlock{
			{Key: ak("h1"), Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
			{Key: ak("h2"), Bytes: 256000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
		},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 1000,
	}
	if d := a.Decide(in); d.Action != ActionRetrieve {
		t.Fatalf("first action = %v, want 取回", d.Action)
	}
	// 第二次裸比较会翻转（1.1 < 1.2102），带内沿用输出取回。
	f.tokenTime = 1.1 / (768000.0 * 1.5)
	if d := a.Decide(in); d.Action != ActionRetrieve {
		t.Errorf("second action = %v, want kept 取回", d.Action)
	}
}

// TestDecideHysteresisFlipsOutsideBand 覆盖两笔耗时的差距落在迟滞带外时取耗时小的
// 一侧输出重算：0.5 与 1.2102 之比 0.413 < 0.8，带外翻转（D72）。
func TestDecideHysteresisFlipsOutsideBand(t *testing.T) {
	f := newFake()
	a := New(f)
	in := Input{
		PrefixKeys: aks("h1", "h2"),
		Blocks: []HitBlock{
			{Key: ak("h1"), Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
			{Key: ak("h2"), Bytes: 256000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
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
		return []HitBlock{{Key: ak(hash), Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}}}
	}
	recompute := func(target float64) float64 { return target / (512000.0 * 1.5) }
	// 重算 0.6 小于取回 0.8101，裸比较输出重算。
	f.tokenTime = recompute(0.6)
	if d := a.Decide(Input{PrefixKeys: aks("p1"), Blocks: blocks("p1"), Snapshot: baseSnap(), FormChunked: true, BytesPerToken: 1000}); d.Action != ActionRecompute {
		t.Errorf("action = %v, want 重算", d.Action)
	}
	// 重算 2.4 大于取回 0.8101，裸比较输出取回。
	f.tokenTime = recompute(2.4)
	if d := a.Decide(Input{PrefixKeys: aks("p2"), Blocks: blocks("p2"), Snapshot: baseSnap(), FormChunked: true, BytesPerToken: 1000}); d.Action != ActionRetrieve {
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
				PrefixKeys:    aks(hash),
				Snapshot:      Snapshot{QueueDelaySec: 0, InflightRatio: 0.2, DecodeBatch: 8, PrefillTokens: 1024, InflightBlocks: 4},
				FormChunked:   true,
				BytesPerToken: 1000,
			}
			var want Action
			if hash == "p1" {
				want = ActionRetrieve
				in.Blocks = []HitBlock{{Key: ak(hash), Bytes: 736000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}}}
			} else {
				want = ActionRecompute
				in.Blocks = []HitBlock{{Key: ak(hash), Bytes: 128000000, Replicas: []Replica{{Layer: PathTCPRemote, Node: "node-2"}}}}
			}
			if d := a.Decide(in); d.Action != want {
				t.Errorf("prefix %s action = %v, want %v", hash, d.Action, want)
			}
		}(hash)
	}
	wg.Wait()
}

// TestOverheadWithinLimit 覆盖开销合计判定：查表算术耗时加上报耗时对照当前
// decode 步时间的 1% 与绝对下限的较大者，恰在限内算限内（D75）；下限零值保持
// 原比例语义，正下限覆盖整毫秒上报粒度补偿的边界（恰低于下限不越线、恰等于
// 下限算限内、超下限越线），比例闸门高于下限时比例生效。
func TestOverheadWithinLimit(t *testing.T) {
	cases := []struct {
		lookupMs     float64
		reportedMs   float64
		decodeStepMs float64
		floorMs      float64
		want         bool
	}{
		{lookupMs: 0.4, reportedMs: 0.5, decodeStepMs: 100, floorMs: 0, want: true},
		{lookupMs: 0.5, reportedMs: 0.5, decodeStepMs: 100, floorMs: 0, want: true},
		{lookupMs: 0.6, reportedMs: 0.5, decodeStepMs: 100, floorMs: 0, want: false},
		{lookupMs: 0.4, reportedMs: 0.5, decodeStepMs: 0, floorMs: 0, want: false},
		{lookupMs: 0.4, reportedMs: 1.0, decodeStepMs: 30, floorMs: 2, want: true},  // 合计 1.4 低于下限不越线
		{lookupMs: 1.0, reportedMs: 1.0, decodeStepMs: 30, floorMs: 2, want: true},  // 合计恰等于下限算限内
		{lookupMs: 0.4, reportedMs: 3.0, decodeStepMs: 30, floorMs: 2, want: false}, // 合计 3.4 超下限越线
		{lookupMs: 5.0, reportedMs: 0, decodeStepMs: 1000, floorMs: 2, want: true},  // 比例闸门 10ms 高于下限
		{lookupMs: 11.0, reportedMs: 0, decodeStepMs: 1000, floorMs: 2, want: false},
	}
	for _, c := range cases {
		if got := OverheadWithinLimit(c.lookupMs, c.reportedMs, c.decodeStepMs, c.floorMs); got != c.want {
			t.Errorf("OverheadWithinLimit(%v, %v, %v, %v) = %v, want %v", c.lookupMs, c.reportedMs, c.decodeStepMs, c.floorMs, got, c.want)
		}
	}
}

// fakeGear 是档位读数源桩（D117）：按副本标识回放槽读数，读取计数供单次决策
// 快照读取断言；readsAfter 之后的读取回放 secondReading，模拟读取间隙新上报
// 到达（D116 单次一致性算例）。档位算例单 goroutine 执行，槽表不加锁。
type fakeGear struct {
	slots         map[string]GearReading
	reads         atomic.Int64
	readsAfter    int64
	secondReading GearReading
}

func newFakeGear() *fakeGear {
	return &fakeGear{slots: make(map[string]GearReading)}
}

func (g *fakeGear) set(replicaID string, r GearReading) {
	g.slots[replicaID] = r
}

func (g *fakeGear) GearOf(replicaID string) GearReading {
	n := g.reads.Add(1)
	if g.readsAfter > 0 && n > g.readsAfter {
		return g.secondReading
	}
	return g.slots[replicaID]
}

// gearInput 是档位算例输入：单块 128000000 字节登记在 dram，满额有效带宽
// 1e9 × 0.8 × 0.8 = 6.4e8，字节项 128e6 ÷ 6.4e8 = 0.2。
func gearInput(replicaID string) Input {
	return Input{
		PrefixKeys:    aks("g"),
		Blocks:        []HitBlock{{Key: ak("g"), Bytes: 128000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}}},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 1000,
		ReplicaID:     replicaID,
	}
}

// TestDecideGearDiscountMultipliesRetrieveCost 覆盖档位折扣比例乘进取回侧有效
// 带宽合成（D116、R78）：比例 24/48 = 0.5，取回 = 0.01 + 1e-4 +
// 128000000/320000000 = 0.4101；重算账不经档位折扣（R79），
// 重算 = 128000 × 4e-6 × 1.5 = 0.768 与满额口径一致。
func TestDecideGearDiscountMultipliesRetrieveCost(t *testing.T) {
	g := newFakeGear()
	g.set("replica-r1", GearReading{GearBlocks: 24, FullBlocks: 48})
	a := New(newFake(), WithGearSource(g))
	a.tables.(*fakeTables).tokenTime = 4e-6
	d := a.Decide(gearInput("replica-r1"))
	if d.Action != ActionRetrieve {
		t.Fatalf("action = %v, want 取回", d.Action)
	}
	if !almostEq(d.RetrieveSec, 0.01+1e-4+128000000.0/320000000.0) {
		t.Errorf("retrieve = %v, want 0.4101", d.RetrieveSec)
	}
	if !almostEq(d.RecomputeSec, 0.768) {
		t.Errorf("recompute = %v, want 0.768 untouched by gear", d.RecomputeSec)
	}
	if d.GearBlocks != 24 || d.FullBlocks != 48 {
		t.Errorf("decision gear reading = %d/%d, want 24/48", d.GearBlocks, d.FullBlocks)
	}
}

// TestDecideGearDefaultsFullBeforeFirstReport 覆盖对应副本首条上报到达前按满额
// 缺省（D116、D117）：无槽副本与未注入读数源都取满额比例 1，
// 取回 = 0.01 + 1e-4 + 0.2 = 0.2101。
func TestDecideGearDefaultsFullBeforeFirstReport(t *testing.T) {
	g := newFakeGear()
	a := New(newFake(), WithGearSource(g))
	a.tables.(*fakeTables).tokenTime = 4e-6
	d := a.Decide(gearInput("replica-new"))
	if d.Action != ActionRetrieve || !almostEq(d.RetrieveSec, 0.01+1e-4+128000000.0/640000000.0) {
		t.Errorf("action/retrieve = %v/%v, want 取回 0.2101", d.Action, d.RetrieveSec)
	}
	if d.GearBlocks != 0 || d.FullBlocks != 0 {
		t.Errorf("decision gear reading = %d/%d, want zero", d.GearBlocks, d.FullBlocks)
	}
	bare := New(newFake())
	bare.tables.(*fakeTables).tokenTime = 4e-6
	if d := bare.Decide(gearInput("replica-r1")); !almostEq(d.RetrieveSec, 0.01+1e-4+128000000.0/640000000.0) {
		t.Errorf("retrieve without gear source = %v, want 0.2101", d.RetrieveSec)
	}
}

// TestDecideGearPerReplicaSlots 覆盖仲裁按请求副本标识取对应槽读数（D117）：
// 副本 r1 比例 12/48 = 0.25，取回 = 0.01 + 1e-4 + 128000000/160000000 = 0.8101；
// 副本 r2 满额取回 0.2101；重算 = 128000 × 1.2e-5 × 1.5 = 2.304 大于两笔取回，
// 两副本都输出取回且各取各槽互不串扰。
func TestDecideGearPerReplicaSlots(t *testing.T) {
	g := newFakeGear()
	g.set("replica-r1", GearReading{GearBlocks: 12, FullBlocks: 48})
	g.set("replica-r2", GearReading{GearBlocks: 48, FullBlocks: 48})
	a := New(newFake(), WithGearSource(g))
	a.tables.(*fakeTables).tokenTime = 1.2e-5
	d1 := a.Decide(gearInput("replica-r1"))
	if d1.Action != ActionRetrieve || !almostEq(d1.RetrieveSec, 0.01+1e-4+128000000.0/160000000.0) {
		t.Errorf("r1 action/retrieve = %v/%v, want 取回 0.8101", d1.Action, d1.RetrieveSec)
	}
	d2 := a.Decide(gearInput("replica-r2"))
	if d2.Action != ActionRetrieve || !almostEq(d2.RetrieveSec, 0.01+1e-4+128000000.0/640000000.0) {
		t.Errorf("r2 action/retrieve = %v/%v, want 取回 0.2101", d2.Action, d2.RetrieveSec)
	}
	if d1.GearBlocks != 12 || d2.GearBlocks != 48 {
		t.Errorf("gear readings = %d/%d, want 12/48", d1.GearBlocks, d2.GearBlocks)
	}
}

// TestDecideGearRatioConsistentWithinDecision 覆盖单次决策内档位比例一致（D116）：
// 仲裁进入时读一次读数源，候选选路与层汇总两处合成用同一比例，读取间隙的新
// 上报不改变本次账。槽读数 (6,8) 比例 0.75，第二次读取起回放 (3,8) 比例 0.375；
// 手算单比例账：取回 = 0.01 + 1e-4 + 128000000/480000000 ≈ 0.2767667，
// 两处混用比例的账 ≈ 0.5434333，输出取单一口径值且读数源只读一次。
func TestDecideGearRatioConsistentWithinDecision(t *testing.T) {
	g := newFakeGear()
	g.set("replica-r1", GearReading{GearBlocks: 6, FullBlocks: 8})
	g.readsAfter = 1
	g.secondReading = GearReading{GearBlocks: 3, FullBlocks: 8}
	a := New(newFake(), WithGearSource(g))
	a.tables.(*fakeTables).tokenTime = 4e-6
	d := a.Decide(gearInput("replica-r1"))
	if d.Action != ActionRetrieve {
		t.Fatalf("action = %v, want 取回", d.Action)
	}
	if !almostEq(d.RetrieveSec, 0.01+1e-4+128000000.0/480000000.0) {
		t.Errorf("retrieve = %v, want 0.2767667 with single ratio 0.75", d.RetrieveSec)
	}
	if n := g.reads.Load(); n != 1 {
		t.Errorf("gear reads = %d, want 1 snapshot per decision", n)
	}
}

// TestDecideRecomputeIgnoresGearDiscount 覆盖重算账不经档位折扣（R79）：
// 比例 6/48 = 0.125 把取回账放大到 0.01 + 1e-4 + 128000000/80000000 = 1.6101，
// 裸比较输出重算；重算 = 128000 × 2e-6 × 1.5 = 0.384 与满额口径一致，
// 候选全部缺行的重算输出同样不受档位影响。
func TestDecideRecomputeIgnoresGearDiscount(t *testing.T) {
	g := newFakeGear()
	g.set("replica-r1", GearReading{GearBlocks: 6, FullBlocks: 48})
	a := New(newFake(), WithGearSource(g))
	d := a.Decide(gearInput("replica-r1"))
	if d.Action != ActionRecompute || d.Reason != ReasonArithmetic {
		t.Fatalf("action/reason = %v/%q, want 重算/算术判重算", d.Action, d.Reason)
	}
	if !almostEq(d.RecomputeSec, 0.384) {
		t.Errorf("recompute = %v, want 0.384 untouched by gear", d.RecomputeSec)
	}
	// 取回账算过：输出重算（迟滞翻转）时读数仍随当次算账记录（D116）。
	if d.GearBlocks != 6 || d.FullBlocks != 48 {
		t.Errorf("decision gear reading = %d/%d, want 6/48", d.GearBlocks, d.FullBlocks)
	}
	missing := gearInput("replica-r1")
	missing.Blocks[0].Replicas = []Replica{{Layer: PathTCPRemote, Node: "node-2"}}
	miss := a.Decide(missing)
	if !almostEq(miss.RecomputeSec, 0.384) {
		t.Errorf("missing-row recompute = %v, want 0.384 untouched by gear", miss.RecomputeSec)
	}
	// 候选全部缺行没有取回账：读数不随重算输出记录（D116 当次算账口径）。
	if miss.GearBlocks != 0 || miss.FullBlocks != 0 {
		t.Errorf("missing-row gear reading = %d/%d, want zero", miss.GearBlocks, miss.FullBlocks)
	}
}

// TestDecideGearChangeTakesEffectNextDecision 覆盖档位变化在下一次决策生效
// （D116、R79 决策面）：满额下取回 0.2101 与重算 0.24 的差距落在迟滞带内沿用
// 取回；降档上报（12/48，比例 0.25）后下一次决策取回 = 0.01 + 1e-4 + 0.8 =
// 0.8101 带外翻转输出重算，档位折扣把决策压向重算一侧（R79）。
func TestDecideGearChangeTakesEffectNextDecision(t *testing.T) {
	g := newFakeGear()
	a := New(newFake(), WithGearSource(g))
	f := a.tables.(*fakeTables)
	f.tokenTime = 2e-6 // 重算 0.384，裸比较输出取回 0.2101
	if d := a.Decide(gearInput("replica-r1")); d.Action != ActionRetrieve {
		t.Fatalf("first action = %v, want 取回", d.Action)
	}
	f.tokenTime = 1.25e-6 // 重算 0.24，带内比 0.2101/0.24 ≥ 0.8 沿用取回
	if d := a.Decide(gearInput("replica-r1")); d.Action != ActionRetrieve {
		t.Fatalf("second action = %v, want kept 取回", d.Action)
	}
	g.set("replica-r1", GearReading{GearBlocks: 12, FullBlocks: 48}) // 降档变更上报
	d := a.Decide(gearInput("replica-r1"))
	if d.Action != ActionRecompute || d.Reason != ReasonArithmetic {
		t.Errorf("action/reason = %v/%q, want 重算 pressed by gear discount", d.Action, d.Reason)
	}
	if !almostEq(d.RetrieveSec, 0.01+1e-4+128000000.0/160000000.0) {
		t.Errorf("retrieve = %v, want 0.8101 by new ratio", d.RetrieveSec)
	}
}

// TestEnumerateRetrieveMatchesDecideShape 覆盖旁路枚举与正常仲裁的块列表形状
// 一致（D125）：同一形态数据下枚举输出的分组、来源节点与组内块序和正常仲裁
// （迟滞输出取回时）逐组一致，固定决策时刻下块期限同值；枚举不进迟滞比较
// （迟滞表无残留），档位读数不写回最近一次算账出口（D116 旁路读数由调用方
// 按需取槽）。
func TestEnumerateRetrieveMatchesDecideShape(t *testing.T) {
	g := newFakeGear()
	g.set("replica-r1", GearReading{GearBlocks: 24, FullBlocks: 48})
	a := New(newFake(), WithGearSource(g))
	a.nowMs = func() int64 { return 42000 } // 固定决策时刻：期限同值可精确对比（R54）
	in := Input{
		PrefixKeys: aks("h1", "h2"),
		Blocks: []HitBlock{
			{Key: ak("h1"), Bytes: 1e6, Replicas: []Replica{{Layer: PathNVMeDirect, Node: "node-a"}}},
			{Key: ak("h2"), Bytes: 2e6, Replicas: []Replica{{Layer: PathNVMeDirect, Node: "node-a"}}},
		},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 100, // 重算账 30000 × 2e-6 × 1.5 = 0.09，取回 0.0196 远小于它输出取回
		ReplicaID:     "replica-r1",
	}
	enum, ok := a.EnumerateRetrieve(in)
	if !ok || enum.Action != ActionRetrieve {
		t.Fatalf("enum = (%+v, %v), want retrieve listed", enum, ok)
	}
	hysteresisEmpty(t, a) // 旁路不进迟滞比较（D125）
	if gb, fb := a.LastGear(); gb != 0 || fb != 0 {
		t.Errorf("last gear after enum = %d/%d, want untouched zeros", gb, fb)
	}
	if enum.GearBlocks != 24 || enum.FullBlocks != 48 {
		t.Errorf("enum gear reading = %d/%d, want 24/48 used in accounting", enum.GearBlocks, enum.FullBlocks)
	}

	normal := a.Decide(in) // 同一输入正常仲裁：算例取回账远小于重算账输出取回
	if normal.Action != ActionRetrieve {
		t.Fatalf("normal action = %v, want retrieve baseline", normal.Action)
	}
	if len(enum.Layers) != len(normal.Layers) {
		t.Fatalf("enum layers = %+v, want shape %+v", enum.Layers, normal.Layers)
	}
	for i, want := range normal.Layers {
		got := enum.Layers[i]
		if got.Layer != want.Layer || got.Node != want.Node || len(got.Blocks) != len(want.Blocks) {
			t.Errorf("enum group %d = %+v, want %+v", i, got, want)
			continue
		}
		for j, h := range want.Blocks {
			if got.Blocks[j].Key != h.Key {
				t.Errorf("enum group %d hash %d = %s, want %s", i, j, got.Blocks[j].Key, h.Key)
			}
		}
	}
	if enum.DeadlineMs != normal.DeadlineMs || enum.DeadlineMs <= 0 {
		t.Errorf("deadline = %d, normal = %d, want same positive value at fixed now", enum.DeadlineMs, normal.DeadlineMs)
	}
	if enum.Reason != "" {
		t.Errorf("enum reason = %q, want empty on retrieve", enum.Reason)
	}
}

// TestEnumerateRetrieveNotRetrievableCases 覆盖旁路枚举的不可行输出（D125、D70、
// D92）：形态不支持分块取回直接判不可取回不查表；候选路径全部缺行判不可取回；
// 两者都 ok=false 不产出块列表，不进迟滞表。
func TestEnumerateRetrieveNotRetrievableCases(t *testing.T) {
	f := newFake()
	a := New(f)
	in := Input{
		PrefixKeys:  aks("h1"),
		Blocks:      []HitBlock{{Key: ak("h1"), Bytes: 1e6, Replicas: []Replica{{Layer: PathNVMeDirect, Node: "node-a"}}}},
		Snapshot:    baseSnap(),
		FormChunked: false,
	}
	d, ok := a.EnumerateRetrieve(in)
	if ok || d.Action != ActionNotRetrievable || d.Layers != nil {
		t.Errorf("form not chunked = (%+v, %v), want bare not-retrievable unlisted", d, ok)
	}
	if f.count.Load() != 0 {
		t.Errorf("table lookups = %d, want 0", f.count.Load())
	}

	in.FormChunked = true
	in.Blocks = []HitBlock{{Key: ak("h1"), Bytes: 1e6, Replicas: []Replica{{Layer: PathTCPRemote, Node: "node-x"}}}}
	d, ok = a.EnumerateRetrieve(in)
	if ok || d.Action != ActionNotRetrievable || d.Layers != nil {
		t.Errorf("all rows missing = (%+v, %v), want bare not-retrievable unlisted", d, ok)
	}
	hysteresisEmpty(t, a) // 不可行输出同样不进迟滞表（D125）
}

// TestRetrieveCostTruncatesAtMissingRow 覆盖缺行截断（D92 部分取回口径）：
// 块候选在链中段缺行时，选路截断到缺行块之前，返回此前连续可用前缀段的账
// 与块列表；前缀深度顺序保证截断段仍是对齐前缀，尾部缺行块不参与算账。
// 手算（fake 表）：第 1 块 DRAM 带宽 1e9，eff = 1e9 × 0.8 × 0.8 = 6.4e8；
// 字节项 6.4e8 块字节 / 6.4e8 = 1s（块字节取 6.4e8），节点固定 1e-4，排队
// 0.01，totalSec = 1.0101；usable = 1，第 2 块 tcp-remote 缺行不参与。
func TestRetrieveCostTruncatesAtMissingRow(t *testing.T) {
	a := New(newFake())
	in := Input{
		PrefixKeys: aks("h1", "h2", "h3"),
		Blocks: []HitBlock{
			{Key: ak("h1"), Bytes: 640000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
			{Key: ak("h2"), Bytes: 640000000, Replicas: []Replica{{Layer: PathTCPRemote, Node: "node-x"}}},
			{Key: ak("h3"), Bytes: 640000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
		},
		Snapshot:    baseSnap(),
		FormChunked: true,
	}
	total, groups, usable, ok := a.retrieveCost(in, 1)
	if !ok {
		t.Fatalf("ok = false, want 部分可行")
	}
	if usable != 1 {
		t.Errorf("usable = %d, want 1", usable)
	}
	want := 0.01 + 1e-4 + 1.0
	if !almostEq(total, want) {
		t.Errorf("totalSec = %v, want %v", total, want)
	}
	if len(groups) != 1 || groups[0].Node != "node-1" || len(groups[0].Blocks) != 1 || groups[0].Blocks[0].Key != ak("h1") {
		t.Errorf("groups = %+v, want 仅 node-1 的 h1", groups)
	}
}

// TestRetrieveCostUsesMinBlockDirectTime 覆盖低于最小档的块按最小档 p25 直测
// 耗时线性折算，且不再另加固定开销（D27）。
// 手算：块 4e6 字节，最小档 8e6 字节、直测 3e-3s，折算 1.5e-3s；折扣 0.8、
// keep 0.8，eff = 0.64；total = 排队 0.01 + 1.5e-3 ÷ 0.64 = 0.01234375，
// 固定开销 2e-4 不参与。
func TestRetrieveCostUsesMinBlockDirectTime(t *testing.T) {
	f := newFake()
	f.t1[PathNVMeDirect] = pathRow{bw: 5e8, fixed: 2e-4, minBytes: 8000000, minSec: 3e-3}
	a := New(f)
	in := Input{
		PrefixKeys: aks("h1"),
		Blocks: []HitBlock{
			{Key: ak("h1"), Bytes: 4000000, Replicas: []Replica{{Layer: PathNVMeDirect, Node: "node-1"}}},
		},
		Snapshot:    baseSnap(),
		FormChunked: true,
	}
	total, groups, usable, ok := a.retrieveCost(in, 1)
	if !ok || usable != 1 || len(groups) != 1 {
		t.Fatalf("ok/usable/groups = %v/%d/%d, want true/1/1", ok, usable, len(groups))
	}
	want := 0.01 + 1.5e-3/0.64
	if !almostEq(total, want) {
		t.Errorf("totalSec = %v, want %v", total, want)
	}
}

// TestRetrieveCostAllMissingRowsInfeasible 覆盖全缺行口径不变（D92 既有语义）：
// 首块即缺行时无可用前缀段，ok=false 不产出账。
func TestRetrieveCostAllMissingRowsInfeasible(t *testing.T) {
	a := New(newFake())
	in := Input{
		PrefixKeys: aks("h1"),
		Blocks: []HitBlock{
			{Key: ak("h1"), Bytes: 640000000, Replicas: []Replica{{Layer: PathTCPRemote, Node: "node-x"}}},
		},
		Snapshot:    baseSnap(),
		FormChunked: true,
	}
	total, groups, usable, ok := a.retrieveCost(in, 1)
	if ok || usable != 0 || groups != nil || total != 0 {
		t.Errorf("all missing = (%v, %v, %d, %v), want bare infeasible", total, groups, usable, ok)
	}
}

// TestEnumerateRetrieveTruncatesAtMissingRow 覆盖旁路枚举按截断段产出（D125、
// D92 部分取回口径）：可行时输出截断段的块列表与两笔耗时，期限按截断段的传输账
// 计（D71 传输项）。
// 手算：retrieve 0.8101（第 1 块 DRAM，512000000B / 6.4e8 = 0.8 + 1e-4 + 0.01）；
// recompute = 512000 × 2e-6 × 1.5 = 1.536；截断段 512000000 字节按下界 1 GB/s
// 折算 0.6144 秒小于估计项 1.21515，传输项取估计项；
// 期限 = 100000 + round(0.8101×1.5×1000) + 100 = 100000 + 1215 + 100 = 101315。
func TestEnumerateRetrieveTruncatesAtMissingRow(t *testing.T) {
	a := newDeadlineArbiter(t, newFake())
	a.nowMs = func() int64 { return 100000 }
	in := Input{
		PrefixKeys: aks("h1", "h2"),
		Blocks: []HitBlock{
			{Key: ak("h1"), Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
			{Key: ak("h2"), Bytes: 512000000, Replicas: []Replica{{Layer: PathTCPRemote, Node: "node-x"}}},
		},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 1000,
	}
	d, ok := a.EnumerateRetrieve(in)
	if !ok || d.Action != ActionRetrieve {
		t.Fatalf("enumerate = (%+v, %v), want 截断取回", d, ok)
	}
	blocks := 0
	for _, g := range d.Layers {
		blocks += len(g.Blocks)
	}
	if blocks != 1 {
		t.Errorf("enumerated blocks = %d, want 1", blocks)
	}
	if !almostEq(d.RetrieveSec, 0.8101) {
		t.Errorf("RetrieveSec = %v, want 0.8101", d.RetrieveSec)
	}
	if !almostEq(d.RecomputeSec, 1.536) {
		t.Errorf("RecomputeSec = %v, want 1.536（按截断段计）", d.RecomputeSec)
	}
	if d.DeadlineMs != 101315 {
		t.Errorf("DeadlineMs = %d, want 101315", d.DeadlineMs)
	}
}

// TestDecideTruncatesAndBillsUsablePrefix 覆盖正常仲裁的截断口径（D92 部分取
// 回口径）：取回账与重算账都按截断段计，迟滞比较在同一口径上进行。
// 手算：retrieve = 0.8101 < recompute = 1.536 → 取回。
func TestDecideTruncatesAndBillsUsablePrefix(t *testing.T) {
	a := New(newFake())
	in := Input{
		PrefixKeys: aks("h1", "h2"),
		Blocks: []HitBlock{
			{Key: ak("h1"), Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
			{Key: ak("h2"), Bytes: 512000000, Replicas: []Replica{{Layer: PathTCPRemote, Node: "node-x"}}},
		},
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 1000,
	}
	d := a.Decide(in)
	if d.Action != ActionRetrieve {
		t.Fatalf("action = %v, want 取回（截断段取回 0.8101 < 重算 1.536）", d.Action)
	}
	if !almostEq(d.RetrieveSec, 0.8101) || !almostEq(d.RecomputeSec, 1.536) {
		t.Errorf("costs = (%v, %v), want (0.8101, 1.536)", d.RetrieveSec, d.RecomputeSec)
	}
	blocks := 0
	for _, g := range d.Layers {
		blocks += len(g.Blocks)
	}
	if blocks != 1 {
		t.Errorf("layers blocks = %d, want 1", blocks)
	}
}

// TestDecideInflightRateShrinksEffectiveBandwidth 覆盖请求携带的窗口聚合速率
// 换算成在途占用比例进取回账（D88 快照随查询携带、D173 keep 项）：
// 表行带宽 1e9 字节/秒，上报 200000 字节/毫秒即 2e8 字节/秒，比例 0.2，
// keep = 0.8，有效带宽 = 1e9 × 0.8 × 0.8 = 6.4e8。
// 手算（快照在途占用零值）：零值账 = 0.01 + 1e-4 + 640000000 ÷ 8e8 = 0.8101，
// 上报账 = 0.01 + 1e-4 + 640000000 ÷ 6.4e8 = 1.0101，账随 keep 效应变大；
// 固定决策时刻下期限随传输项变长（D71）：101315 → 101615。零值时与快照
// 原值口径完全一致。
func TestDecideInflightRateShrinksEffectiveBandwidth(t *testing.T) {
	in := func(hash string) Input {
		return Input{
			PrefixKeys:    aks(hash),
			Blocks:        []HitBlock{{Key: ak(hash), Bytes: 640000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}}},
			Snapshot:      Snapshot{QueueDelaySec: 0.01},
			FormChunked:   true,
			BytesPerToken: 1000,
		}
	}
	zero := newDeadlineArbiter(t, newFake())
	zero.nowMs = func() int64 { return 100000 }
	d0 := zero.Decide(in("h-zero"))
	if d0.Action != ActionRetrieve || !almostEq(d0.RetrieveSec, 0.01+1e-4+640000000.0/8e8) {
		t.Fatalf("zero action/retrieve = %v/%v, want 取回 0.8101", d0.Action, d0.RetrieveSec)
	}
	if d0.DeadlineMs != 101315 {
		t.Errorf("zero deadline = %d, want 101315", d0.DeadlineMs)
	}
	rate := newDeadlineArbiter(t, newFake())
	rate.nowMs = func() int64 { return 100000 }
	inRate := in("h-rate")
	inRate.InflightBytesPerMs = 200000 // 200000 × 1000 = 2e8 字节/秒 ÷ 1e9 = 0.2
	d1 := rate.Decide(inRate)
	if d1.Action != ActionRetrieve || !almostEq(d1.RetrieveSec, 0.01+1e-4+640000000.0/6.4e8) {
		t.Fatalf("rate action/retrieve = %v/%v, want 取回 1.0101", d1.Action, d1.RetrieveSec)
	}
	if d1.DeadlineMs != 101615 {
		t.Errorf("rate deadline = %d, want 101615", d1.DeadlineMs)
	}
}

// TestDecideInflightQueueNoEstimateFallback 覆盖队列估兜底已删的口径（R108）：
// 窗口无数据、快照无既有值时竞争项取零，队列长度不再压取回账——表带宽是共享
// 实测口径，bulk 并发场景不按 queue/(queue+1) 摊分。queue=4、请求字段 0 时
// keep=1，取回 = 0.01 + 1e-4 + 640000000 ÷ 8e8 = 0.8101，取回账小于重算账
// （640000 × 2e-6 × 1.5 = 1.92），输出取回——修复前同场景被估为 ratio=0.8
// 压成 4.0101 结构性判重算。
func TestDecideInflightQueueNoEstimateFallback(t *testing.T) {
	a := New(newFake())
	a.nowMs = func() int64 { return 100000 }
	in := Input{
		PrefixKeys:         aks("h"),
		Blocks:             []HitBlock{{Key: ak("h"), Bytes: 640000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}}},
		Snapshot:           Snapshot{QueueDelaySec: 0.01, QueueLength: 4},
		FormChunked:        true,
		BytesPerToken:      1000,
		InflightBytesPerMs: 0,
	}
	d := a.Decide(in)
	if !almostEq(d.RetrieveSec, 0.01+1e-4+640000000.0/8e8) {
		t.Fatalf("retrieve = %v, want 0.8101（队列估已删，keep=1）", d.RetrieveSec)
	}
	if d.Action != ActionRetrieve {
		t.Fatalf("action = %v, want 取回（queue 非空不再压 retrieve 账）", d.Action)
	}
}

// TestDecideInflightRatioClampedToCap 覆盖在途占用比例的显式竞争上限（D173、
// R109）：上报速率远超表行带宽时比例钳到 0.9，keep 保有 0.1 下限，取回账有限
// 且手算对齐，不再出现 1−ratio 下溢到 1e-16 把账放大十几个数量级的灾难（实测
// max retrieve_sec=1.76e15 秒）。手算：2000000 字节/毫秒 = 2e9 字节/秒 ÷ 1e9
// = 2 ≥ 0.9 → 钳 0.9，取回 = 0.01 + 1e-4 + 640000000 ÷ (1e9×0.8×0.1) = 8.0101。
func TestDecideInflightRatioClampedToCap(t *testing.T) {
	a := New(newFake())
	a.nowMs = func() int64 { return 100000 }
	in := Input{
		PrefixKeys:         aks("h"),
		Blocks:             []HitBlock{{Key: ak("h"), Bytes: 640000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}}},
		Snapshot:           Snapshot{QueueDelaySec: 0.01},
		FormChunked:        true,
		BytesPerToken:      1000,
		InflightBytesPerMs: 2000000,
	}
	d := a.Decide(in)
	if !almostEq(d.RetrieveSec, 0.01+1e-4+640000000.0/8e7) {
		t.Fatalf("retrieve = %v, want 8.0101（钳位 keep=0.1 口径）", d.RetrieveSec)
	}
	if d.RetrieveSec > 1e6 {
		t.Errorf("retrieve = %v, want finite cost without 1e-16 keep blowup", d.RetrieveSec)
	}
	// 重算账 = 640000 × 2e-6 × 1.5 = 1.92，钳位后取回账仍大于重算账判重算（D72）。
	if d.Action != ActionRecompute {
		t.Errorf("action = %v, want 重算（钳位后取回账 8.0101 > 重算账 1.92）", d.Action)
	}
}

// TestDecideInflightRateZeroKeepsSnapshotRatio 覆盖请求字段零值不覆盖快照的
// 既有在途占用比例（零值语义 = 无数据保持现状口径，D88 快照随查询携带）：
// 快照在途占用 0.2、请求字段 0 时账与直接填快照的既有口径一致（keep = 0.8），
// 取回 = 0.01 + 1e-4 + 640000000 ÷ 6.4e8 = 1.0101。
func TestDecideInflightRateZeroKeepsSnapshotRatio(t *testing.T) {
	in := Input{
		PrefixKeys:    aks("h"),
		Blocks:        []HitBlock{{Key: ak("h"), Bytes: 640000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}}},
		Snapshot:      Snapshot{QueueDelaySec: 0.01, InflightRatio: 0.2},
		FormChunked:   true,
		BytesPerToken: 1000,
	}
	a := New(newFake())
	d := a.Decide(in)
	if d.Action != ActionRetrieve || !almostEq(d.RetrieveSec, 0.01+1e-4+640000000.0/6.4e8) {
		t.Fatalf("action/retrieve = %v/%v, want 取回 keep=0.8 口径 1.0101", d.Action, d.RetrieveSec)
	}
}

// TestEnumerateRetrieveAppliesInflightRate 覆盖旁路枚举与正常仲裁的换算口径
// 一致（D125）：同输入上报速率后枚举的传输账与期限按 keep 折算（D88 快照随
// 查询携带、D173 keep 项）。手算（h2 tcp-remote 缺行截断，取 h1 单块）：零值 =
// 0.01 + 1e-4 + 512000000 ÷ 8e8 = 0.6501，期限 = 100000 + round(0.6501×1.5×1000)
// + 100 = 100000 + 975 + 100 = 101075；上报 200000 字节/毫秒（分母取首个有表行 dram 行带宽 1e9）后
// keep = 0.8，账 = 0.8101，期限 = 100000 + 1215 + 100 = 101315。
func TestEnumerateRetrieveAppliesInflightRate(t *testing.T) {
	in := func() Input {
		return Input{
			PrefixKeys: aks("h1", "h2"),
			Blocks: []HitBlock{
				{Key: ak("h1"), Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
				{Key: ak("h2"), Bytes: 512000000, Replicas: []Replica{{Layer: PathTCPRemote, Node: "node-x"}}},
			},
			Snapshot:      Snapshot{QueueDelaySec: 0.01},
			FormChunked:   true,
			BytesPerToken: 1000,
		}
	}
	a := newDeadlineArbiter(t, newFake())
	a.nowMs = func() int64 { return 100000 }
	d0, ok := a.EnumerateRetrieve(in())
	if !ok || d0.Action != ActionRetrieve || !almostEq(d0.RetrieveSec, 0.01+1e-4+512000000.0/8e8) {
		t.Fatalf("zero enum = (%+v, %v), want 取回 0.6501", d0, ok)
	}
	if d0.DeadlineMs != 101075 {
		t.Errorf("zero deadline = %d, want 101075", d0.DeadlineMs)
	}
	inRate := in()
	inRate.InflightBytesPerMs = 200000
	d1, ok := a.EnumerateRetrieve(inRate)
	if !ok || d1.Action != ActionRetrieve || !almostEq(d1.RetrieveSec, 0.01+1e-4+512000000.0/6.4e8) {
		t.Fatalf("rate enum = (%+v, %v), want 取回 0.8101", d1, ok)
	}
	if d1.DeadlineMs != 101315 {
		t.Errorf("rate deadline = %d, want 101315", d1.DeadlineMs)
	}
}

// TestEnumerateRetrieveBillsEachShardAndRecomputePerBlock 覆盖分片累加口径
// （PDM2）：一个逻辑块按布局分片集展开成两个分片，各分片在自身候选里选最优来源，
// 固定开销与字节/带宽项按分片各计一次；重算口径仍按单分片块字节计，不随分片数
// 放大。手算（排队延迟与在途占用取零，有效带宽系数 0.8）：分片 0 取 dram 行
// （1e9、1e-4），分片 1 取 nvme-direct 行（5e8、2e-4），两分片同节点 node-1，
// 固定开销取该节点候选最大值 2e-4 各计一次，取回 = 2 × 2e-4 + 1e8 ÷ 8e8 +
// 1e8 ÷ 4e8 = 0.3754；重算 = 100000 token × 2e-6 × 1.5 = 0.3。
func TestEnumerateRetrieveBillsEachShardAndRecomputePerBlock(t *testing.T) {
	block := ak("h1")
	sharded := HitBlock{
		Key:   block,
		Bytes: 100000000,
		Shards: []ShardHit{
			{Key: block.WithShard(0, 0, 0), Replicas: []Replica{
				{Layer: PathNVMeStaged, Node: "node-2"},
				{Layer: PathDRAM, Node: "node-1"},
			}},
			{Key: block.WithShard(0, 0, 1), Replicas: []Replica{{Layer: PathNVMeDirect, Node: "node-1"}}},
		},
	}
	sharded.Replicas = sharded.Shards[0].Replicas
	in := Input{
		PrefixKeys:    aks("h1"),
		Blocks:        []HitBlock{sharded},
		Snapshot:      Snapshot{DecodeBatch: 8, PrefillTokens: 1024},
		FormChunked:   true,
		BytesPerToken: 1000,
	}
	a := New(newFake())
	d, ok := a.EnumerateRetrieve(in)
	if !ok || d.Action != ActionRetrieve {
		t.Fatalf("enumerate = (%+v, %v), want 取回", d, ok)
	}
	if !almostEq(d.RetrieveSec, 0.3754) {
		t.Errorf("RetrieveSec = %v, want 0.3754（两分片各计固定开销与字节项）", d.RetrieveSec)
	}
	if !almostEq(d.RecomputeSec, 0.3) {
		t.Errorf("RecomputeSec = %v, want 0.3（按单分片块字节计，不乘分片数）", d.RecomputeSec)
	}
	if len(d.Layers) != 1 || d.Layers[0].Layer != PathDRAM || d.Layers[0].Node != "node-1" {
		t.Fatalf("layers = %+v, want 一组 dram/node-1", d.Layers)
	}
	if len(d.Layers[0].Blocks) != 1 {
		t.Fatalf("blocks = %+v, want 一个逻辑块", d.Layers[0].Blocks)
	}
	placed := d.Layers[0].Blocks[0]
	if placed.Key != block || len(placed.Shards) != 2 {
		t.Fatalf("placed = %+v, want 逻辑块键与两个分片来源", placed)
	}
	if placed.Shards[0].Key != block.WithShard(0, 0, 0) || placed.Shards[0].Layer != PathDRAM ||
		placed.Shards[0].Node != "node-1" {
		t.Errorf("shard[0] = %+v, want tp=0 选 dram/node-1（同分片候选取最小耗时项）", placed.Shards[0])
	}
	if placed.Shards[1].Key != block.WithShard(0, 0, 1) || placed.Shards[1].Layer != PathNVMeDirect ||
		placed.Shards[1].Node != "node-1" {
		t.Errorf("shard[1] = %+v, want tp=1 选 nvme-direct/node-1", placed.Shards[1])
	}

	// 同一逻辑块按单分片口径（分片集为空）只计一份固定开销与一份字节项，
	// 重算账与分片口径一致（PDM2 重算口径与并行切分无关）。
	single := HitBlock{Key: block, Bytes: 100000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}}
	in.Blocks = []HitBlock{single}
	d, ok = a.EnumerateRetrieve(in)
	if !ok || !almostEq(d.RetrieveSec, 0.1251) {
		t.Fatalf("single retrieve = (%+v, %v), want 0.1251", d, ok)
	}
	if !almostEq(d.RecomputeSec, 0.3) {
		t.Errorf("single RecomputeSec = %v, want 0.3（与分片口径同值）", d.RecomputeSec)
	}
	if len(d.Layers) != 1 || len(d.Layers[0].Blocks) != 1 || d.Layers[0].Blocks[0].Shards[0].Key != block {
		t.Errorf("single layers = %+v, want 单分片来源回带块键", d.Layers)
	}
}

// TestDecideDropsBlockWhenAnyShardMissing 覆盖分片级缺行截断（PDM2、D92）：一个逻辑块
// 的两个分片里有一个没有可用候选时，整个逻辑块不命中，按截断口径退回重算。
func TestDecideDropsBlockWhenAnyShardMissing(t *testing.T) {
	block := ak("h1")
	a := New(newFake())
	d := a.Decide(Input{
		PrefixKeys: aks("h1"),
		Blocks: []HitBlock{{
			Key:   block,
			Bytes: 100000000,
			Replicas: []Replica{
				{Layer: PathDRAM, Node: "node-1"},
			},
			Shards: []ShardHit{
				{Key: block.WithShard(0, 0, 0), Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
				{Key: block.WithShard(0, 0, 1)},
			},
		}},
		Snapshot:      Snapshot{DecodeBatch: 8, PrefillTokens: 1024},
		FormChunked:   true,
		BytesPerToken: 1000,
	})
	if d.Action != ActionRecompute {
		t.Fatalf("action = %v, want 重算（分片缺行整块不命中）", d.Action)
	}
	if d.Layers != nil || d.RetrieveSec != 0 {
		t.Errorf("decision = %+v, want 无来源层块列表", d)
	}
	if !almostEq(d.RecomputeSec, 0.3) {
		t.Errorf("RecomputeSec = %v, want 0.3（整块退回重算）", d.RecomputeSec)
	}
}
