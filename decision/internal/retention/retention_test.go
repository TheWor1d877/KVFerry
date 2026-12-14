package retention

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/decision/internal/index"
)

// testKey 构造三段键（D312）：布局取测试固定值，分片取零，块哈希取标签，供保留
// 判据的逐块请求与输出比对。
func testKey(hash string) index.Key {
	return index.Key{LayoutID: "0123456789abcdef", BlockHash: hash}
}

// fakeClock 手动推进的测试时钟：间隔样本经 Advance 构造（D77）。
type fakeClock struct {
	cur time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{cur: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time { return c.cur }

func (c *fakeClock) Advance(d time.Duration) { c.cur = c.cur.Add(d) }

// observeIntervals 按间隔序列构造一个会话的样本（D77）：首次到达只登记时刻，
// 之后每推进一个间隔到达一次，产生 len(intervals) 个样本。
func observeIntervals(tr *Tracker, clock *fakeClock, session string, intervals ...time.Duration) {
	tr.Observe(session)
	for _, iv := range intervals {
		clock.Advance(iv)
		tr.Observe(session)
	}
}

func ms(n time.Duration) time.Duration { return n * time.Millisecond }

// TestTrackerStatsQuantiles 覆盖间隔样本数与分位数口径（D77）：P50、P90 与 P10
// 按升序样本的最近秩取值。
func TestTrackerStatsQuantiles(t *testing.T) {
	clock := newFakeClock()
	tr := NewTracker(clock.Now)
	observeIntervals(tr, clock, "s1", ms(10), ms(20), ms(30))
	got := tr.Stats("s1")
	if got.Samples != 3 || got.P50 != ms(20) || got.P90 != ms(30) || got.P10 != ms(10) {
		t.Fatalf("stats(3 samples) = %+v, want samples=3 p50=20 p90=30 p10=10", got)
	}

	clock2 := newFakeClock()
	tr2 := NewTracker(clock2.Now)
	observeIntervals(tr2, clock2, "s1", ms(10), ms(20), ms(30), ms(40))
	got = tr2.Stats("s1")
	if got.Samples != 4 || got.P50 != ms(20) || got.P90 != ms(40) || got.P10 != ms(10) {
		t.Fatalf("stats(4 samples) = %+v, want samples=4 p50=20 p90=40 p10=10", got)
	}
}

// TestTrackerDistributionInsufficient 覆盖分布不足判据（D77）：样本少于 3 个，或
// P90 与 P10 之差超过 P50 的 2 倍判不足；差恰为 2 倍不超，判可用。
func TestTrackerDistributionInsufficient(t *testing.T) {
	clock := newFakeClock()
	tr := NewTracker(clock.Now)
	if got := tr.Stats("s0").Insufficient(); !got {
		t.Fatal("no samples must be insufficient")
	}
	observeIntervals(tr, clock, "s1", ms(10), ms(20))
	if got := tr.Stats("s1").Insufficient(); !got {
		t.Fatalf("2 samples must be insufficient: %+v", tr.Stats("s1"))
	}
	observeIntervals(tr, clock, "s2", ms(10), ms(20), ms(50))
	if got := tr.Stats("s2").Insufficient(); got {
		t.Fatalf("spread 40ms == 2*p50 must be sufficient: %+v", tr.Stats("s2"))
	}
	observeIntervals(tr, clock, "s3", ms(10), ms(20), ms(85))
	if got := tr.Stats("s3").Insufficient(); !got {
		t.Fatalf("spread 75ms > 2*p50 must be insufficient: %+v", tr.Stats("s3"))
	}
}

// TestTrackerSessionIsolation 覆盖统计按会话编号累计（D77）：会话之间样本互不影响。
func TestTrackerSessionIsolation(t *testing.T) {
	clock := newFakeClock()
	tr := NewTracker(clock.Now)
	observeIntervals(tr, clock, "s1", ms(10), ms(20), ms(30))
	observeIntervals(tr, clock, "s2", ms(100), ms(200), ms(300))
	s1, s2 := tr.Stats("s1"), tr.Stats("s2")
	if s1.P50 != ms(20) || s1.P90 != ms(30) {
		t.Fatalf("session 1 stats = %+v, want p50=20 p90=30", s1)
	}
	if s2.P50 != ms(200) || s2.P90 != ms(300) {
		t.Fatalf("session 2 stats = %+v, want p50=200 p90=300", s2)
	}
}

// TestTrackerConcurrentObserve 覆盖并发到达与读数（D77）：多会话并发 Observe 与
// Stats 不丢样本不死锁。
func TestTrackerConcurrentObserve(t *testing.T) {
	tr := NewTracker(nil)
	var wg sync.WaitGroup
	for g := 0; g < 10; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				tr.Observe("s")
				_ = tr.Stats("s")
			}
		}(g)
	}
	wg.Wait()
	// 1000 次到达产 999 个间隔样本：首次到达只登记时刻（D77）。
	if got := tr.Stats("s").Samples; got != 999 {
		t.Fatalf("samples = %d, want 999", got)
	}
}

// TestTrackerSamplesBounded 覆盖长会话样本保留最近上限：超出后样本数不再增长，
// 分位数仍取最近样本。
func TestTrackerSamplesBounded(t *testing.T) {
	clock := newFakeClock()
	tr := NewTracker(clock.Now)
	tr.Observe("s")
	for i := 0; i < maxSamples+100; i++ {
		clock.Advance(ms(1))
		tr.Observe("s")
	}
	got := tr.Stats("s")
	if got.Samples != maxSamples {
		t.Fatalf("samples = %d, want capped at %d", got.Samples, maxSamples)
	}
	if got.P50 != ms(1) {
		t.Fatalf("p50 = %v, want 1ms of the most recent samples", got.P50)
	}
}

// TestConfidenceTierBoundaries 覆盖置信档三档分界判据（D78）：样本少于 3 个或
// P90 与 P10 之差超过 P50 的 2 倍为低档；样本足且差不超过 P50 为高档；其余为中档。
func TestConfidenceTierBoundaries(t *testing.T) {
	cases := []struct {
		name string
		in   IntervalStats
		want Confidence
	}{
		{"spread equals p50 is high", IntervalStats{Samples: 3, P50: ms(20), P90: ms(30), P10: ms(10)}, ConfidenceHigh},
		{"spread within 2x p50 is mid", IntervalStats{Samples: 3, P50: ms(20), P90: ms(45), P10: ms(10)}, ConfidenceMid},
		{"spread equals 2x p50 is mid", IntervalStats{Samples: 3, P50: ms(20), P90: ms(50), P10: ms(10)}, ConfidenceMid},
		{"spread beyond 2x p50 is low", IntervalStats{Samples: 3, P50: ms(20), P90: ms(85), P10: ms(10)}, ConfidenceLow},
		{"insufficient samples is low", IntervalStats{Samples: 2, P50: ms(20), P90: ms(30), P10: ms(10)}, ConfidenceLow},
	}
	for _, c := range cases {
		if got := classify(c.in); got != c.want {
			t.Errorf("%s: classify(%+v) = %v, want %v", c.name, c.in, got, c.want)
		}
	}
}

// TestDecideInsufficientSinksRemote 覆盖分布不足沉远层（D77）：无样本、样本少于
// 3 个、发散超 2 倍的会话逐出块均沉远层，不丢块（R60）。
func TestDecideInsufficientSinksRemote(t *testing.T) {
	clock := newFakeClock()
	tr := NewTracker(clock.Now)
	d := NewDecider(Options{Tracker: tr})
	for _, session := range []string{"s-none", "s-few", "s-wide"} {
		switch session {
		case "s-few":
			observeIntervals(tr, clock, session, ms(10), ms(20))
		case "s-wide":
			observeIntervals(tr, clock, session, ms(10), ms(20), ms(85))
		}
		got := d.Decide(Request{Session: session, Key: testKey("b")})
		if got.Action != ActionSink || got.Layer != LayerRemote {
			t.Fatalf("%s: decision = %+v, want sink remote", session, got)
		}
		if got.Confidence != ConfidenceLow {
			t.Fatalf("%s: confidence = %v, want low", session, got.Confidence)
		}
	}
}

// TestConfidenceTierBehavior 覆盖置信档行为二值（D78）：低档走保守动作块沉远层；
// 中档走正常保留输出且不升温；高档正常输出且置信档随输出携带，升温执行限高档。
func TestConfidenceTierBehavior(t *testing.T) {
	clock := newFakeClock()
	tr := NewTracker(clock.Now)
	observeIntervals(tr, clock, "s-mid", ms(10), ms(20), ms(45))
	observeIntervals(tr, clock, "s-high", ms(10), ms(20), ms(30))
	d := NewDecider(Options{Tracker: tr})

	got := d.Decide(Request{Session: "s-mid", Key: testKey("b")})
	if got.Action != ActionKeep || got.Layer != LayerLocal {
		t.Fatalf("mid decision = %+v, want keep local", got)
	}
	if got.Confidence != ConfidenceMid {
		t.Fatalf("mid confidence = %v, want mid", got.Confidence)
	}

	got = d.Decide(Request{Session: "s-high", Key: testKey("b")})
	if got.Action != ActionKeep || got.Layer != LayerLocal {
		t.Fatalf("high decision = %+v, want keep local", got)
	}
	if got.Confidence != ConfidenceHigh {
		t.Fatalf("high confidence = %v, want high", got.Confidence)
	}

	got = d.Decide(Request{Session: "s-low", Key: testKey("b")})
	if got.Action != ActionSink || got.Confidence != ConfidenceLow {
		t.Fatalf("low decision = %+v, want sink remote with low", got)
	}
}

// TestDecideNearUsageFullSinks 覆盖近层当前占用输入（D76）：中高档在占用达到上限时
// 沉远层（保块不丢，R60），未达时留近层。
func TestDecideNearUsageFullSinks(t *testing.T) {
	clock := newFakeClock()
	tr := NewTracker(clock.Now)
	observeIntervals(tr, clock, "s-high", ms(10), ms(20), ms(30))
	usage := 0.5
	d := NewDecider(Options{Tracker: tr, NearUsage: func() float64 { return usage }})

	got := d.Decide(Request{Session: "s-high", Key: testKey("b")})
	if got.Action != ActionKeep || got.Layer != LayerLocal {
		t.Fatalf("usage 0.5 decision = %+v, want keep local", got)
	}

	usage = 1.0
	got = d.Decide(Request{Session: "s-high", Key: testKey("b")})
	if got.Action != ActionSink || got.Layer != LayerRemote {
		t.Fatalf("usage 1.0 decision = %+v, want sink remote", got)
	}
	if got.Confidence != ConfidenceHigh {
		t.Fatalf("usage 1.0 confidence = %v, want tier unchanged", got.Confidence)
	}
}

// TestDecideFailureSinksRemote 覆盖保留决策调用失败沉远层（D79）：失败不丢块
// （R60），置信档取低档保守动作（D78）。
func TestDecideFailureSinksRemote(t *testing.T) {
	d := NewDecider(Options{
		Decide: func(context.Context, Request, IntervalStats, float64) (Decision, error) {
			return Decision{}, errors.New("decision unavailable")
		},
	})
	got := d.Decide(Request{Session: "s", Key: testKey("b")})
	if got.Action != ActionSink || got.Layer != LayerRemote {
		t.Fatalf("failed decision = %+v, want sink remote", got)
	}
	if got.Confidence != ConfidenceLow {
		t.Fatalf("failed confidence = %v, want low", got.Confidence)
	}
}

// TestDecideTimeoutSinksRemote 覆盖保留决策调用超时沉远层（D79）：决策函数超过
// 超时预算时按失败处理，块沉远层。
func TestDecideTimeoutSinksRemote(t *testing.T) {
	d := NewDecider(Options{
		Timeout: 10 * time.Millisecond,
		Decide: func(context.Context, Request, IntervalStats, float64) (Decision, error) {
			time.Sleep(50 * time.Millisecond)
			return Decision{Action: ActionKeep}, nil
		},
	})
	got := d.Decide(Request{Session: "s", Key: testKey("b")})
	if got.Action != ActionSink || got.Layer != LayerRemote {
		t.Fatalf("timed out decision = %+v, want sink remote", got)
	}
	if got.Confidence != ConfidenceLow {
		t.Fatalf("timed out confidence = %v, want low", got.Confidence)
	}
}

// TestDecideThreeActionsAndSinkTrigger 覆盖三态输出与下沉触发（D76）：输出沉远层时
// 按该输出触发存储节点的下沉流程；留近层与丢弃不触发；丢弃经决策函数注入点可达。
func TestDecideThreeActionsAndSinkTrigger(t *testing.T) {
	script := map[index.Key]Decision{
		testKey("b-sink"): {Action: ActionSink, Layer: LayerRemote},
		testKey("b-keep"): {Action: ActionKeep, Layer: LayerLocal},
		testKey("b-drop"): {Action: ActionDrop},
	}
	var mu sync.Mutex
	var sunk []Decision
	d := NewDecider(Options{
		Decide: func(_ context.Context, req Request, _ IntervalStats, _ float64) (Decision, error) {
			out := script[req.Key]
			out.Session = req.Session
			out.Key = req.Key
			return out, nil
		},
		OnSink: func(decision Decision) {
			mu.Lock()
			defer mu.Unlock()
			sunk = append(sunk, decision)
		},
	})

	got := d.Decide(Request{Session: "s", Key: testKey("b-sink")})
	if got.Action != ActionSink || got.Layer != LayerRemote {
		t.Fatalf("sink decision = %+v, want sink remote", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(sunk) != 1 || sunk[0].Session != "s" || sunk[0].Key != testKey("b-sink") || sunk[0].Action != ActionSink {
		t.Fatalf("sink trigger = %+v, want exactly the sink decision", sunk)
	}

	got = d.Decide(Request{Session: "s", Key: testKey("b-keep")})
	if got.Action != ActionKeep || got.Layer != LayerLocal {
		t.Fatalf("keep decision = %+v, want keep local", got)
	}
	if len(sunk) != 1 {
		t.Fatalf("keep must not trigger sink, trigger = %+v", sunk)
	}

	got = d.Decide(Request{Session: "s", Key: testKey("b-drop")})
	if got.Action != ActionDrop {
		t.Fatalf("drop decision = %+v, want drop", got)
	}
	if len(sunk) != 1 {
		t.Fatalf("drop must not trigger sink, trigger = %+v", sunk)
	}
}

// TestDecideWithCarriesUsage 覆盖显式近层占用的保留决策入口（D129、D76）：保留
// 查询的近层占用由调用方随请求携带，DecideWith 按携带值执行判据，语义与 Decide
// 一致（D76、D79）；Decide 不携带显式占用，仍按 Options.NearUsage 读数。
func TestDecideWithCarriesUsage(t *testing.T) {
	var got float64
	decide := func(_ context.Context, _ Request, _ IntervalStats, usage float64) (Decision, error) {
		got = usage
		return Decision{Action: ActionKeep, Layer: LayerLocal}, nil
	}
	d := NewDecider(Options{Decide: decide})

	res := d.DecideWith(Request{Session: "s", Key: testKey("b")}, 0.7)
	if got != 0.7 {
		t.Fatalf("usage = %v, want 0.7", got)
	}
	if res.Action != ActionKeep || res.Layer != LayerLocal {
		t.Fatalf("decision = %+v, want keep local", res)
	}

	res = d.Decide(Request{Session: "s", Key: testKey("b")})
	if got != 0 {
		t.Fatalf("decide usage = %v, want 0 without explicit usage", got)
	}
	if res.Action != ActionKeep {
		t.Fatalf("decide decision = %+v, want keep local", res)
	}
}
