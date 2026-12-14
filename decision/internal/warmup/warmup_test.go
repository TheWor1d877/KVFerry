package warmup

import (
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/decision/internal/retention"
)

// ak 构造测试三段键（D312）：布局取固定值，分片取零，块哈希取标签；升温算例按
// 键区分块序与来源节点。
func ak(label string) index.Key {
	return index.Key{LayoutID: "0123456789abcdef", BlockHash: label}
}

// fakeClock 是可手动推进的时钟（R54 口径的测试替身）。
type fakeClock struct{ t time.Time }

func newFakeClock() *fakeClock               { return &fakeClock{t: time.Unix(0, 0)} }
func (c *fakeClock) Now() time.Time          { return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

// fakeCosts 按固定秒值回答三笔取回耗时（D81、R117）：收益远层与搬运两笔分开
// 注入，供两处取值分离的算例。
type fakeCosts struct {
	remoteSec float64
	localSec  float64
	moveSec   float64
	remoteOK  bool
	localOK   bool
	moveOK    bool
}

func (f *fakeCosts) RemoteFetchSec(int64) (float64, bool) { return f.remoteSec, f.remoteOK }
func (f *fakeCosts) LocalFetchSec(int64) (float64, bool)  { return f.localSec, f.localOK }
func (f *fakeCosts) MoveFetchSec(int64) (float64, bool)   { return f.moveSec, f.moveOK }

// events 收升温事件供断言（D86）。
type events struct{ got []Event }

func (e *events) sink(ev Event) { e.got = append(e.got, ev) }

// highStats 是高档分布读数（D78）：样本足且 P90 与 P10 之差不超过 P50。
func highStats(p50 time.Duration) retention.IntervalStats {
	half := p50 / 5
	return retention.IntervalStats{Samples: 10, P50: p50, P90: p50 + 2*half, P10: p50 - 2*half}
}

func statsWith(samples int, p50, p90, p10 time.Duration) retention.IntervalStats {
	return retention.IntervalStats{Samples: samples, P50: p50, P90: p90, P10: p10}
}

// baseInput 是条件全满足的判定输入（R59）：两节点各两块，块序即前缀深度序（D65）。
func baseInput() Input {
	return Input{
		Session:  "sess-1",
		HitDepth: 4,
		Blocks: []RemoteBlock{
			{Key: ak("h1"), Node: "node-a"},
			{Key: ak("h2"), Node: "node-b"},
			{Key: ak("h3"), Node: "node-a"},
			{Key: ak("h4"), Node: "node-b"},
		},
	}
}

// newDecider 建立条件全满足的判定入口：远层 0.50 秒、近层 0.10 秒、P50 一秒、
// 路径上限 1000 Mbps、单块 64 字节。
func newDecider(t *testing.T, clk *fakeClock, costs CostSource, mutate func(*Options)) (*Decider, *events) {
	t.Helper()
	ev := &events{}
	opts := Options{
		Now:           clk.Now,
		StatsOf:       func(string) retention.IntervalStats { return highStats(time.Second) },
		Costs:         costs,
		PathLimitMbps: func() int64 { return 1000 },
		BlockBytes:    64,
		Sink:          ev.sink,
	}
	if mutate != nil {
		mutate(&opts)
	}
	return NewDecider(opts), ev
}

func okCosts(remote, local float64) *fakeCosts {
	// TCP 部署下收益远层行与搬运行同源（R117 两值都取 TCP 行），桩按同值缺省。
	return &fakeCosts{remoteSec: remote, localSec: local, moveSec: remote, remoteOK: true, localOK: true, moveOK: true}
}

// TestReactiveProbCappedAndFolded 覆盖再活跃概率口径（D105）：P50 间隔与搬运耗时
// 之比封顶 1，读数缺失或搬运耗时不正取零。
func TestReactiveProbCappedAndFolded(t *testing.T) {
	if got := reactiveProb(time.Second, 0.5); got != 1 {
		t.Errorf("prob = %v, want 1 when p50 exceeds move time", got)
	}
	if got := reactiveProb(250*time.Millisecond, 1.0); got != 0.25 {
		t.Errorf("prob = %v, want 0.25 by ratio folding", got)
	}
	if got := reactiveProb(0, 1.0); got != 0 {
		t.Errorf("prob = %v, want 0 when p50 missing", got)
	}
	if got := reactiveProb(time.Second, 0); got != 0 {
		t.Errorf("prob = %v, want 0 when move time is zero", got)
	}
}

// TestBenefitAboveThresholdIssuesInstruction 覆盖收益算式手算（D81、D105）：
// 收益 = (0.50 − 0.10) × 1 = 0.40，大于搬运耗时 0.50 的一半 0.25，判搬。
func TestBenefitAboveThresholdIssuesInstruction(t *testing.T) {
	clk := newFakeClock()
	d, ev := newDecider(t, clk, okCosts(0.50, 0.10), nil)
	ins := d.Judge(baseInput())
	if len(ins) != 2 {
		t.Fatalf("instructions = %d, want 2", len(ins))
	}
	if len(ev.got) != 1 || ev.got[0].Kind != EventDispatch {
		t.Fatalf("events = %+v, want one dispatch", ev.got)
	}
}

// TestBenefitBelowThresholdSkipsWarmup 覆盖门槛另一半（D81）：收益 = 0.05 小于
// 0.25 不搬；概率折减后收益 = 0.40 × 0.5 = 0.20 同样不搬（D105）。
func TestBenefitBelowThresholdSkipsWarmup(t *testing.T) {
	clk := newFakeClock()
	d, ev := newDecider(t, clk, okCosts(0.50, 0.45), nil)
	if ins := d.Judge(baseInput()); len(ins) != 0 {
		t.Errorf("instructions = %d, want 0 when gain 0.05 below half", len(ins))
	}
	d2, ev2 := newDecider(t, clk, okCosts(0.50, 0.10), func(o *Options) {
		o.StatsOf = func(string) retention.IntervalStats { return highStats(250 * time.Millisecond) }
	})
	if ins := d2.Judge(baseInput()); len(ins) != 0 {
		t.Errorf("instructions = %d, want 0 when gain 0.20 below half", len(ins))
	}
	if len(ev.got)+len(ev2.got) != 0 {
		t.Errorf("events = %+v, want none without dispatch", append(ev.got, ev2.got...))
	}
}

// TestBenefitHalfThresholdBoundaryNotMoved 覆盖门槛判据为严格大于（D81）：
// 收益 = (0.50 − 0.25) × 1 = 0.25 恰等于搬运耗时 0.50 的一半，不搬。
func TestBenefitHalfThresholdBoundaryNotMoved(t *testing.T) {
	clk := newFakeClock()
	d, ev := newDecider(t, clk, okCosts(0.50, 0.25), nil)
	if ins := d.Judge(baseInput()); len(ins) != 0 {
		t.Errorf("instructions = %d, want 0 at exact half threshold", len(ins))
	}
	if len(ev.got) != 0 {
		t.Errorf("events = %+v, want none", ev.got)
	}
}

// TestGroupSwitchDisabledStopsWholeGroup 覆盖组级开关（D80）：关闭时整组不升温；
// 未装载组级配置时按缺省 true 判（D104）。
func TestGroupSwitchDisabledStopsWholeGroup(t *testing.T) {
	clk := newFakeClock()
	d, _ := newDecider(t, clk, okCosts(0.50, 0.10), func(o *Options) {
		o.GroupConfigOf = func(string) GroupConfig { return GroupConfig{Enabled: false} }
	})
	if ins := d.Judge(baseInput()); len(ins) != 0 {
		t.Errorf("instructions = %d, want 0 when group switch off", len(ins))
	}
	d2, ev := newDecider(t, clk, okCosts(0.50, 0.10), func(o *Options) {
		o.GroupConfigOf = nil // D104：未关联到组级配置按缺省判
	})
	if ins := d2.Judge(baseInput()); len(ins) != 2 {
		t.Errorf("instructions = %d, want 2 under default switch true", len(ins))
	}
	if len(ev.got) != 1 {
		t.Errorf("events = %+v, want one dispatch", ev.got)
	}
}

// TestConfidenceNotHighSkipsWarmup 覆盖置信档判据（D78）：低档与中档不升温，
// 高档才升温。
func TestConfidenceNotHighSkipsWarmup(t *testing.T) {
	clk := newFakeClock()
	for name, stats := range map[string]retention.IntervalStats{
		"low_by_samples": statsWith(2, time.Second, 14*time.Second/10, 6*time.Second/10),
		"low_by_spread":  statsWith(10, time.Second, 29*time.Second/10, 3*time.Second/10),
		"mid":            statsWith(10, time.Second, 19*time.Second/10, 3*time.Second/10),
	} {
		d, _ := newDecider(t, clk, okCosts(0.50, 0.10), func(o *Options) {
			o.StatsOf = func(string) retention.IntervalStats { return stats }
		})
		if ins := d.Judge(baseInput()); len(ins) != 0 {
			t.Errorf("%s: instructions = %d, want 0", name, len(ins))
		}
	}
	d, _ := newDecider(t, clk, okCosts(0.50, 0.10), nil)
	if ins := d.Judge(baseInput()); len(ins) != 2 {
		t.Errorf("instructions = %d, want 2 at high confidence", len(ins))
	}
}

// TestBudgetExhaustedStopsWithinWindow 覆盖预算滑动窗口（D82）：预算 1 Mbps =
// 125000 字节每秒，第一条指令 80000 字节通过，第二条 160000 超上限停发；同窗口
// 内后续请求零指令，窗口滑出新预算恢复。
func TestBudgetExhaustedStopsWithinWindow(t *testing.T) {
	clk := newFakeClock()
	in := baseInput()
	d, ev := newDecider(t, clk, okCosts(0.50, 0.10), func(o *Options) {
		o.PathLimitMbps = func() int64 { return 10 } // D82：预算缺省 1 Mbps = 125000 字节/秒
		o.BlockBytes = 40000
	})
	ins := d.Judge(in)
	if len(ins) != 1 {
		t.Fatalf("instructions = %d, want 1 before budget exhausted", len(ins))
	}
	clk.Advance(100 * time.Millisecond)
	if ins := d.Judge(in); len(ins) != 0 {
		t.Errorf("instructions = %d, want 0 within same window", len(ins))
	}
	clk.Advance(1100 * time.Millisecond)
	if ins := d.Judge(in); len(ins) != 1 {
		t.Errorf("instructions = %d, want 1 after window slides", len(ins))
	}
	aborts := 0
	for _, e := range ev.got {
		if e.Kind == EventAbort {
			aborts++
		}
	}
	if aborts != 0 {
		t.Errorf("abort events = %d, want 0 without miss", aborts)
	}
}

// TestBudgetDefaultsTenPercentOfPathLimit 覆盖预算缺省（D82、D104）：未配置带宽按
// 路径上限 10% 折算并随指令携带（D66）；路径上限不可得时不升温。
func TestBudgetDefaultsTenPercentOfPathLimit(t *testing.T) {
	clk := newFakeClock()
	d, _ := newDecider(t, clk, okCosts(0.50, 0.10), func(o *Options) {
		o.GroupConfigOf = func(string) GroupConfig { return GroupConfig{Enabled: true} } // 带宽未配置
	})
	ins := d.Judge(baseInput())
	if len(ins) != 2 {
		t.Fatalf("instructions = %d, want 2", len(ins))
	}
	for _, i := range ins {
		if i.RateLimitMbps != 100 {
			t.Errorf("rate_limit_mbps = %d, want 100 (10%% of 1000)", i.RateLimitMbps)
		}
	}
	d2, _ := newDecider(t, clk, okCosts(0.50, 0.10), func(o *Options) {
		o.PathLimitMbps = func() int64 { return 0 }
	})
	if ins := d2.Judge(baseInput()); len(ins) != 0 {
		t.Errorf("instructions = %d, want 0 when path limit unavailable", len(ins))
	}
	d3, _ := newDecider(t, clk, okCosts(0.50, 0.10), func(o *Options) {
		o.PathLimitMbps = nil
	})
	if ins := d3.Judge(baseInput()); len(ins) != 0 {
		t.Errorf("instructions = %d, want 0 when path limit not injected", len(ins))
	}
}

// TestMissNoReactivateAbortsAndRecords 覆盖落空间隔判据与记账（D83、D86）：超
// P50 间隔 3 倍仍无请求到达，中止留近层，中止事件带浪费字节、误判标记与原因。
func TestMissNoReactivateAbortsAndRecords(t *testing.T) {
	clk := newFakeClock()
	d, ev := newDecider(t, clk, okCosts(0.50, 0.10), nil)
	if ins := d.Judge(baseInput()); len(ins) != 2 {
		t.Fatalf("instructions = %d, want 2 on first arrival", len(ins))
	}
	clk.Advance(3500 * time.Millisecond)
	if ins := d.Judge(baseInput()); len(ins) != 2 {
		t.Fatalf("instructions = %d, want 2 on rearrival after miss", len(ins))
	}
	if len(ev.got) != 3 {
		t.Fatalf("events = %+v, want dispatch, abort, dispatch", ev.got)
	}
	abort := ev.got[1]
	if abort.Kind != EventAbort || abort.Reason != ReasonNoReactivate {
		t.Errorf("abort = %+v, want kind abort with reason no_reactivate", abort)
	}
	if abort.Session != "sess-1" || abort.WastedBytes != 256 || !abort.Misjudged {
		t.Errorf("abort fields = %+v, want session, wasted bytes 256, misjudged", abort)
	}
	if abort.BlockCount != 2 || abort.RestoredBytes != 256 || abort.DurationMs != 3500 {
		t.Errorf("abort fields = %+v, want block count 2, bytes 256, duration 3500", abort)
	}
}

// TestMissNoReactivateBoundaryNotAborted 覆盖间隔判据边界（D83）：到达间隔恰为
// P50 的 3 倍未超出，不中止。
func TestMissNoReactivateBoundaryNotAborted(t *testing.T) {
	clk := newFakeClock()
	d, ev := newDecider(t, clk, okCosts(0.50, 0.10), nil)
	d.Judge(baseInput())
	clk.Advance(3 * time.Second)
	if ins := d.Judge(baseInput()); len(ins) != 2 {
		t.Fatalf("instructions = %d, want 2 at exact 3x boundary", len(ins))
	}
	for _, e := range ev.got {
		if e.Kind == EventAbort {
			t.Errorf("abort event at boundary = %+v, want none", e)
		}
	}
}

// TestMissLowDepthAbortsAndRecords 覆盖落空深度判据与记账（D83、D86）：再活跃请求
// 命中深度低于升温时记录深度的 50% 中止；恰为 50% 不中止。
func TestMissLowDepthAbortsAndRecords(t *testing.T) {
	clk := newFakeClock()
	d, ev := newDecider(t, clk, okCosts(0.50, 0.10), nil)
	d.Judge(baseInput())
	clk.Advance(100 * time.Millisecond)
	in := baseInput()
	in.HitDepth = 1
	if ins := d.Judge(in); len(ins) != 2 {
		t.Fatalf("instructions = %d, want 2 on new judgement after abort", len(ins))
	}
	if len(ev.got) != 3 {
		t.Fatalf("events = %+v, want dispatch, abort, dispatch", ev.got)
	}
	abort := ev.got[1]
	if abort.Kind != EventAbort || abort.Reason != ReasonLowDepth || !abort.Misjudged || abort.WastedBytes != 256 {
		t.Errorf("abort = %+v, want low_depth abort with wasted bytes 256", abort)
	}
	d2, ev2 := newDecider(t, clk, okCosts(0.50, 0.10), nil)
	d2.Judge(baseInput())
	clk.Advance(100 * time.Millisecond)
	in2 := baseInput()
	in2.HitDepth = 2
	d2.Judge(in2)
	for _, e := range ev2.got {
		if e.Kind == EventAbort {
			t.Errorf("abort at exact 50%% depth = %+v, want none", e)
		}
	}
}

// TestSinkNilStillJudges 覆盖事件写入方未注入（D86）：不落表不阻塞判定。
func TestSinkNilStillJudges(t *testing.T) {
	clk := newFakeClock()
	d, _ := newDecider(t, clk, okCosts(0.50, 0.10), func(o *Options) { o.Sink = nil })
	if ins := d.Judge(baseInput()); len(ins) != 2 {
		t.Fatalf("instructions = %d, want 2", len(ins))
	}
	clk.Advance(3500 * time.Millisecond)
	if ins := d.Judge(baseInput()); len(ins) != 2 {
		t.Fatalf("instructions = %d, want 2 after settle without sink", len(ins))
	}
}

// TestInstructionSplitBySourceNode 覆盖指令字段组装与按来源节点拆条（D103、D65、
// D56）：组内块序保持前缀深度序，指令间按节点名升序，限速值随指令携带（D66）。
func TestInstructionSplitBySourceNode(t *testing.T) {
	clk := newFakeClock()
	d, _ := newDecider(t, clk, okCosts(0.50, 0.10), nil)
	ins := d.Judge(baseInput())
	if len(ins) != 2 {
		t.Fatalf("instructions = %d, want 2", len(ins))
	}
	if ins[0].SourceNode != "node-a" || ins[1].SourceNode != "node-b" {
		t.Errorf("nodes = %s/%s, want node-a/node-b in ascending order", ins[0].SourceNode, ins[1].SourceNode)
	}
	if len(ins[0].Keys) != 2 || ins[0].Keys[0] != ak("h1") || ins[0].Keys[1] != ak("h3") {
		t.Errorf("node-a hashes = %v, want [h1 h3] in prefix order", ins[0].Keys)
	}
	if len(ins[1].Keys) != 2 || ins[1].Keys[0] != ak("h2") || ins[1].Keys[1] != ak("h4") {
		t.Errorf("node-b hashes = %v, want [h2 h4] in prefix order", ins[1].Keys)
	}
	if ins[0].RateLimitMbps != 100 || ins[1].RateLimitMbps != 100 {
		t.Errorf("rates = %d/%d, want 100/100", ins[0].RateLimitMbps, ins[1].RateLimitMbps)
	}
	in := baseInput()
	for i := range in.Blocks {
		in.Blocks[i].Node = "node-a"
	}
	if ins := d.Judge(in); len(ins) != 1 || len(ins[0].Keys) != 4 {
		t.Errorf("single-node instructions = %+v, want one instruction with 4 hashes", ins)
	}
}

// TestDispatchEventFields 覆盖下发事件记账字段（D86）：搬回字节、耗时、块数齐全，
// 浪费字节与误判标记置零值。
func TestDispatchEventFields(t *testing.T) {
	clk := newFakeClock()
	d, ev := newDecider(t, clk, okCosts(0.50, 0.10), nil)
	d.Judge(baseInput())
	if len(ev.got) != 1 {
		t.Fatalf("events = %+v, want one dispatch", ev.got)
	}
	e := ev.got[0]
	if e.Session != "sess-1" || e.Kind != EventDispatch {
		t.Errorf("event = %+v, want dispatch for sess-1", e)
	}
	if e.BlockCount != 2 || e.RestoredBytes != 256 || e.DurationMs != 500 {
		t.Errorf("dispatch fields = %+v, want blocks 2, bytes 256, duration 500", e)
	}
	if e.WastedBytes != 0 || e.Misjudged || e.Reason != "" {
		t.Errorf("dispatch waste fields = %+v, want zero waste and no misjudged", e)
	}
}

// TestCostsMissingRowSkipsWarmup 覆盖耗时缺行（D92）：任一笔耗时缺行不升温。
func TestCostsMissingRowSkipsWarmup(t *testing.T) {
	clk := newFakeClock()
	d, ev := newDecider(t, clk, &fakeCosts{remoteSec: 0.50, localSec: 0.10, remoteOK: true, localOK: false}, nil)
	if ins := d.Judge(baseInput()); len(ins) != 0 {
		t.Errorf("instructions = %d, want 0 when local cost row missing", len(ins))
	}
	d2, ev2 := newDecider(t, clk, &fakeCosts{remoteOK: false, localOK: true}, nil)
	if ins := d2.Judge(baseInput()); len(ins) != 0 {
		t.Errorf("instructions = %d, want 0 when remote cost row missing", len(ins))
	}
	if len(ev.got)+len(ev2.got) != 0 {
		t.Errorf("events = %+v, want none", append(ev.got, ev2.got...))
	}
}

// TestMoveAndFetchCostsSplitByRow 覆盖两处取值分离（R117）：收益里的远层取回
// 耗时按 transfer_path 行取值，搬运耗时按升温所走 TCP 路径行取值——概率折算
// （D105）与一半判据（D81）都按搬运行，下发事件的搬运估计耗时（D86）也按搬
// 运行。
// 算例一：远层 0.60、近层 0.10、搬运 2.0、P50 一秒。按搬运行判：概率 = 1/2 =
// 0.5，收益 = 0.5 × 0.5 = 0.25 ≤ 1.0 不搬；误用远层行当搬运则概率封顶 1、收益
// 0.5 > 0.3 判搬，混用即翻判向。
func TestMoveAndFetchCostsSplitByRow(t *testing.T) {
	clk := newFakeClock()
	d, ev := newDecider(t, clk, &fakeCosts{remoteSec: 0.60, localSec: 0.10, moveSec: 2.0, remoteOK: true, localOK: true, moveOK: true}, nil)
	if ins := d.Judge(baseInput()); len(ins) != 0 {
		t.Errorf("instructions = %d, want 0 when half-threshold uses TCP move row", len(ins))
	}
	if len(ev.got) != 0 {
		t.Errorf("events = %+v, want none below half of move cost", ev.got)
	}

	// 算例二：收益远层行 2.0、近层 0.10、搬运 0.40、P50 一秒。概率封顶 1，收益
	// = 1.9 > 0.2 判搬，下发事件搬运估计耗时取搬运行 400ms，不取远层行 2000ms。
	d2, ev2 := newDecider(t, clk, &fakeCosts{remoteSec: 2.0, localSec: 0.10, moveSec: 0.40, remoteOK: true, localOK: true, moveOK: true}, nil)
	if ins := d2.Judge(baseInput()); len(ins) != 2 {
		t.Fatalf("instructions = %d, want 2 when gain clears half of TCP move cost", len(ins))
	}
	if len(ev2.got) != 1 || ev2.got[0].Kind != EventDispatch || ev2.got[0].DurationMs != 400 {
		t.Fatalf("dispatch = %+v, want one dispatch with move duration 400ms from TCP row", ev2.got)
	}

	// 搬运行缺行不升温（D92）。
	d3, ev3 := newDecider(t, clk, &fakeCosts{remoteSec: 2.0, localSec: 0.10, remoteOK: true, localOK: true, moveOK: false}, nil)
	if ins := d3.Judge(baseInput()); len(ins) != 0 {
		t.Errorf("instructions = %d, want 0 when move row missing", len(ins))
	}
	if len(ev3.got) != 0 {
		t.Errorf("events = %+v, want none without move cost", ev3.got)
	}
}
