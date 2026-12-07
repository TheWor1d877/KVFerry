package arbitrate

import (
	"math"
	"testing"
)

// deadlineSnap 是期限算例的快照坐标：在途占用 20%、decode 批 8、prefill 段量 1024、
// 拟发在飞块 4，有效带宽系数 = 0.8 × 0.8 = 0.64，另带队列长度与步时间两项（D71）。
func deadlineSnap(queueLength int, stepSec float64) Snapshot {
	return Snapshot{
		QueueDelaySec: 0.01, InflightRatio: 0.2, DecodeBatch: 8,
		PrefillTokens: 1024, InflightBlocks: 4,
		QueueLength:      queueLength,
		AvgDecodeStepSec: stepSec,
	}
}

// fixedClock 把决策时刻固定在单调毫秒 100000（R54），供算式手算对齐。
func fixedClock(a *Arbiter) {
	a.nowMs = func() int64 { return 100000 }
}

// TestDeadlineFormulaHandCalculation 覆盖 D71 算式手算：决策时刻加等待队列长度乘
// 近期平均 decode 步时间乘保守系数 1.5，加命中段传输估计乘保守系数 1.5，绝对时刻
// 单调毫秒下发（D71、R54、D68）。
// 手算：传输账 = 768000000/(1e9×0.8×0.8) + 0.01 + 1e-4 = 1.2101；
// 等待项 = 4 × 0.05 × 1.5 = 0.3；
// 期限 = 100000 + round((0.3 + 1.2101 × 1.5) × 1000) + 1200（D177 尾部宽限）= 103315。
func TestDeadlineFormulaHandCalculation(t *testing.T) {
	a := New(newFake())
	fixedClock(a)
	d := a.Decide(Input{
		PrefixHashes: []string{"h1", "h2"},
		Blocks: []HitBlock{
			{Hash: "h1", Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
			{Hash: "h2", Bytes: 256000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
		},
		Snapshot:      deadlineSnap(4, 0.05),
		FormChunked:   true,
		BytesPerToken: 1000,
	})
	if d.Action != ActionRetrieve {
		t.Fatalf("action = %v, want 取回", d.Action)
	}
	if d.DeadlineMs != 103315 {
		t.Errorf("deadline = %d, want 103315", d.DeadlineMs)
	}
}

// TestDeadlineTransmitTermReusesRetrieveCost 覆盖期限第二项复用包内 retrieveCost
// 传输账：期限与同一决策输出的 RetrieveSec 同源一致（D71）。
// 手算：传输账 = 1.2101（块输入同 TestDeadlineFormulaHandCalculation）；等待项 = 2 × 0.04 × 1.5 = 0.12；
// 期限 = 100000 + round((0.12 + 1.2101 × 1.5) × 1000) + 1200（D177）= 103135。
func TestDeadlineTransmitTermReusesRetrieveCost(t *testing.T) {
	a := New(newFake())
	fixedClock(a)
	d := a.Decide(Input{
		PrefixHashes: []string{"h1", "h2"},
		Blocks: []HitBlock{
			{Hash: "h1", Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
			{Hash: "h2", Bytes: 256000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
		},
		Snapshot:      deadlineSnap(2, 0.04),
		FormChunked:   true,
		BytesPerToken: 1000,
	})
	if d.Action != ActionRetrieve {
		t.Fatalf("action = %v, want 取回", d.Action)
	}
	want := 100000 + int64(math.Round((0.12+d.RetrieveSec*1.5)*1000)) + deadlineTailGraceMs
	if d.DeadlineMs != want {
		t.Errorf("deadline = %d, want %d (retrieve %.4f)", d.DeadlineMs, want, d.RetrieveSec)
	}
	if d.DeadlineMs != 103135 {
		t.Errorf("deadline = %d, want 103135", d.DeadlineMs)
	}
}

// TestDeadlineSameValueAcrossInstructionSplits 覆盖同请求拆多条指令各指令期限同值
// （D71、D56）：两块分布两个来源节点，来源层块列表拆两组即拆两条指令，Decision
// 只产出一个期限值供各指令共用；固定时钟下同输入两次决策期限同值。
// 手算：传输账 = 640000/(1e9×0.64) + 320000/(1e8×0.64) + 0.01×2 + 1e-4 + 5e-3
// = 0.001 + 0.005 + 0.02 + 0.0051 = 0.0311；等待项 = 2 × 0.04 × 1.5 = 0.12；
// 期限 = 100000 + round((0.12 + 0.0311 × 1.5) × 1000) + 1200（D177）= 101367。
func TestDeadlineSameValueAcrossInstructionSplits(t *testing.T) {
	f := newFake()
	f.t1[PathTCPRemote] = pathRow{bw: 1e8, fixed: 5e-3}
	f.tokenTime = 1e-4
	a := New(f)
	fixedClock(a)
	in := Input{
		PrefixHashes: []string{"h1", "h2"},
		Blocks: []HitBlock{
			{Hash: "h1", Bytes: 640000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}},
			{Hash: "h2", Bytes: 320000, Replicas: []Replica{{Layer: PathTCPRemote, Node: "node-2"}}},
		},
		Snapshot:      deadlineSnap(2, 0.04),
		FormChunked:   true,
		BytesPerToken: 1000,
	}
	d := a.Decide(in)
	if d.Action != ActionRetrieve {
		t.Fatalf("action = %v, want 取回", d.Action)
	}
	if len(d.Layers) != 2 {
		t.Fatalf("layers = %+v, want two groups（拆两条指令）", d.Layers)
	}
	if d.DeadlineMs != 101367 {
		t.Errorf("deadline = %d, want 101367", d.DeadlineMs)
	}
	if again := a.Decide(in); again.DeadlineMs != d.DeadlineMs {
		t.Errorf("deadline again = %d, want same %d", again.DeadlineMs, d.DeadlineMs)
	}
}

// TestDeadlineMissingStepUsesConservativeDefault 覆盖步时间无上报（D88 上报接线前）
// 的缺省行为：字段零值与负值按保守缺省 0.1 秒计，期限不因缺数据压到只剩传输估计
// （D71）。Decide 全路径接同一缺省：步时间零值与显式 0.1 产出同值，不同前缀隔离
// 迟滞（D72）。
// 手算：等待项 = 4 × 0.1 × 1.5 = 0.6；computeDeadlineMs(100000, 4, 0, 0) = 100600。
func TestDeadlineMissingStepUsesConservativeDefault(t *testing.T) {
	if got := computeDeadlineMs(100000, 4, 0, 0); got != 100600 {
		t.Errorf("zero step = %d, want 100600", got)
	}
	if got := computeDeadlineMs(100000, 4, -0.01, 0); got != 100600 {
		t.Errorf("negative step = %d, want 100600", got)
	}
	a := New(newFake())
	fixedClock(a)
	decide := func(hash string, step float64) Decision {
		return a.Decide(Input{
			PrefixHashes:  []string{hash},
			Blocks:        []HitBlock{{Hash: hash, Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}}},
			Snapshot:      deadlineSnap(4, step),
			FormChunked:   true,
			BytesPerToken: 1000,
		})
	}
	d0, d1 := decide("p-zero", 0), decide("p-explicit", 0.1)
	if d0.Action != ActionRetrieve || d1.Action != ActionRetrieve {
		t.Fatalf("actions = %v, %v, want 取回", d0.Action, d1.Action)
	}
	if d0.DeadlineMs != d1.DeadlineMs {
		t.Errorf("default step deadline = %d, explicit 0.1 deadline = %d, want same", d0.DeadlineMs, d1.DeadlineMs)
	}
}

// TestDeadlineZeroQueueKeepsTransmitOnly 覆盖空队列时等待项归零：期限只覆盖命中段
// 传输估计（乘保守系数），步时间缺省不参与（D71 乘法口径）。
// 手算：computeDeadlineMs(100000, 0, 0, 2.304) = 100000 + round(2.304 × 1.5 × 1000)
// + 1200（D177）= 104656。
func TestDeadlineZeroQueueKeepsTransmitOnly(t *testing.T) {
	if got := computeDeadlineMs(100000, 0, 0, 2.304); got != 104656 {
		t.Errorf("deadline = %d, want 104656", got)
	}
}

// TestDeadlineOnlyFilledOnRetrieve 覆盖期限只随取回指令下发：算术判重算、缺行退回
// 重算与不可取回三种动作不填期限，保持零值（D71、D56、D68）。
func TestDeadlineOnlyFilledOnRetrieve(t *testing.T) {
	f := newFake()
	f.tokenTime = 1e-6 // 重算 = 512000 × 1e-6 × 1.5 = 0.768 < 取回 0.8101，裸比较输出重算
	a := New(f)
	fixedClock(a)
	d := a.Decide(Input{
		PrefixHashes:  []string{"p-recompute"},
		Blocks:        []HitBlock{{Hash: "p-recompute", Bytes: 512000000, Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}}}},
		Snapshot:      deadlineSnap(4, 0.05),
		FormChunked:   true,
		BytesPerToken: 1000,
	})
	if d.Action != ActionRecompute {
		t.Fatalf("action = %v, want 重算", d.Action)
	}
	if d.DeadlineMs != 0 {
		t.Errorf("recompute deadline = %d, want zero", d.DeadlineMs)
	}
	d = a.Decide(Input{
		PrefixHashes:  []string{"p-missing"},
		Blocks:        []HitBlock{{Hash: "p-missing", Bytes: 64000000, Replicas: []Replica{{Layer: PathTCPRemote, Node: "node-2"}}}},
		Snapshot:      deadlineSnap(4, 0.05),
		FormChunked:   true,
		BytesPerToken: 1000,
	})
	if d.Action != ActionRecompute || d.Reason != ReasonArithmetic {
		t.Fatalf("action = %v reason = %q, want 缺行退回重算", d.Action, d.Reason)
	}
	if d.DeadlineMs != 0 {
		t.Errorf("missing-row deadline = %d, want zero", d.DeadlineMs)
	}
	d = a.Decide(Input{FormChunked: false, Snapshot: deadlineSnap(4, 0.05), PrefixHashes: []string{"p-form"}})
	if d.Action != ActionNotRetrievable {
		t.Fatalf("action = %v, want 不可取回", d.Action)
	}
	if d.DeadlineMs != 0 {
		t.Errorf("not-retrievable deadline = %d, want zero", d.DeadlineMs)
	}
}

// TestDeadlineClockMonotonicMs 覆盖单调毫秒读数：值非负且不回退（R54、D56）。
func TestDeadlineClockMonotonicMs(t *testing.T) {
	ms := monotonicMs()
	if ms <= 0 {
		t.Fatalf("monotonic ms = %d, want positive", ms)
	}
	if again := monotonicMs(); again < ms {
		t.Errorf("monotonic ms went backwards: %d -> %d", ms, again)
	}
}
