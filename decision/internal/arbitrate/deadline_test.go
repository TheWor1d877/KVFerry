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

// deadlineTestParams 是期限算例的口径：带宽下界按 1 GB/s 注入，让手算样例里的
// 大数据量走估计项而不是被上限夹住；下界项、上下限与固定收尾各自单独成例。
func deadlineTestParams() DeadlineParams {
	return DeadlineParams{
		FetchFloorBytesPerSec: 1e9,
		FloorMs:               200,
		CapMs:                 5000,
		FixedTailMs:           100,
	}
}

// newDeadlineArbiter 建立注入口径的算术器并固定决策时刻（R54）。
func newDeadlineArbiter(t *testing.T, f *fakeTables) *Arbiter {
	t.Helper()
	a := New(f, WithDeadlineParams(deadlineTestParams()))
	a.nowMs = func() int64 { return 100000 }
	return a
}

// TestDeadlineFormulaHandCalculation 覆盖 D71 算式手算：决策时刻加等待队列长度乘
// 近期平均 decode 步时间乘保守系数，加传输项（估计乘保守系数与块字节按带宽下界
// 折算时间的较大者），再加固定收尾毫秒，绝对时刻单调毫秒下发（D71、R54、D68）。
// 手算：传输账 = 768000000/(1e9×0.8×0.8) + 0.01 + 2×1e-4 = 1.2102；
// 下界项 = 768000000/1e9×1.2 = 0.9216 < 估计项 1.8108，取估计项；
// 等待项 = 4 × 0.05 × 1.5 = 0.3；
// 期限 = 100000 + round((0.3 + 1.2102 × 1.5) × 1000) + 100 = 102215。
func TestDeadlineFormulaHandCalculation(t *testing.T) {
	a := newDeadlineArbiter(t, newFake())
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
	if d.DeadlineMs != 102215 {
		t.Errorf("deadline = %d, want 102215", d.DeadlineMs)
	}
}

// TestDeadlineTransmitTermReusesRetrieveCost 覆盖期限第二项复用包内 retrieveCost
// 传输账：期限与同一决策输出的 RetrieveSec 同源一致（D71）。
// 手算：传输账 = 1.2102（块输入同 TestDeadlineFormulaHandCalculation）；
// 等待项 = 2 × 0.04 × 1.5 = 0.12；
// 期限 = 100000 + round((0.12 + 1.2102 × 1.5) × 1000) + 100 = 102035。
func TestDeadlineTransmitTermReusesRetrieveCost(t *testing.T) {
	a := newDeadlineArbiter(t, newFake())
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
	want := 100000 + int64(math.Round((0.12+d.RetrieveSec*1.5)*1000)) + deadlineTestParams().FixedTailMs
	if d.DeadlineMs != want {
		t.Errorf("deadline = %d, want %d (retrieve %.4f)", d.DeadlineMs, want, d.RetrieveSec)
	}
	if d.DeadlineMs != 102035 {
		t.Errorf("deadline = %d, want 102035", d.DeadlineMs)
	}
}

// TestDeadlineSameValueAcrossInstructionSplits 覆盖同请求拆多条指令各指令期限同值
// （D71、D56）：两块分布两个来源节点，来源层块列表拆两组即拆两条指令，Decision
// 只产出一个期限值供各指令共用；固定时钟下同输入两次决策期限同值。
// 手算：传输账 = 640000/(1e9×0.64) + 320000/(1e8×0.64) + 0.01×2 + 1e-4 + 5e-3
// = 0.001 + 0.005 + 0.02 + 0.0051 = 0.0311；
// 下界项 = 960000/1e9×1.2 = 0.001152 < 估计项 0.04665，取估计项；
// 等待项 = 2 × 0.04 × 1.5 = 0.12；
// 期限 = 100000 + round((0.12 + 0.0311 × 1.5) × 1000) + 100 = 100267。
func TestDeadlineSameValueAcrossInstructionSplits(t *testing.T) {
	f := newFake()
	f.t1[PathTCPRemote] = pathRow{bw: 1e8, fixed: 5e-3}
	f.tokenTime = 1e-4
	a := newDeadlineArbiter(t, f)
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
	if d.DeadlineMs != 100267 {
		t.Errorf("deadline = %d, want 100267", d.DeadlineMs)
	}
	if again := a.Decide(in); again.DeadlineMs != d.DeadlineMs {
		t.Errorf("deadline again = %d, want same %d", again.DeadlineMs, d.DeadlineMs)
	}
}

// TestDeadlineMissingStepUsesConservativeDefault 覆盖步时间无上报（D88 上报接线前）
// 的缺省行为：字段零值与负值按保守缺省 0.1 秒计，期限不因缺数据压到只剩传输估计
// （D71）。Decide 全路径接同一缺省：步时间零值与显式 0.1 产出同值，不同前缀隔离
// 迟滞（D72）。
// 手算：等待项 = 4 × 0.1 × 1.5 = 0.6；computeDeadlineMs(100000, 4, 0, 0, 0) = 100700。
func TestDeadlineMissingStepUsesConservativeDefault(t *testing.T) {
	a := newDeadlineArbiter(t, newFake())
	if got := a.computeDeadlineMs(100000, 4, 0, 0, 0); got != 100700 {
		t.Errorf("zero step = %d, want 100700", got)
	}
	if got := a.computeDeadlineMs(100000, 4, -0.01, 0, 0); got != 100700 {
		t.Errorf("negative step = %d, want 100700", got)
	}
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

// TestDeadlineZeroQueueKeepsTransmitOnly 覆盖空队列时等待项归零：期限只覆盖传输项
// 与固定收尾（D71 乘法口径）。
// 手算：computeDeadlineMs(100000, 0, 0, 2.304, 0) = 100000 + round(2.304 × 1.5 × 1000)
// + 100 = 103556。
func TestDeadlineZeroQueueKeepsTransmitOnly(t *testing.T) {
	a := newDeadlineArbiter(t, newFake())
	if got := a.computeDeadlineMs(100000, 0, 0, 2.304, 0); got != 103556 {
		t.Errorf("deadline = %d, want 103556", got)
	}
}

// TestDeadlineTailFollowsBytesAtBandwidthFloor 覆盖尾部项按数据量走带宽下界：
// 估计项被严重低估（0.001 秒级）时，期限仍按块字节除以带宽下界乘余量给足，
// 不再用与数据量无关的固定宽限兜（D71）。
// 手算（缺省下界 20 MiB/s）：7340032 字节 ÷ 20971520 字节/秒 × 1.2 = 0.42 秒；
// 期限 = 100000 + round(0.42 × 1000) + 100 = 100520。
func TestDeadlineTailFollowsBytesAtBandwidthFloor(t *testing.T) {
	a := New(newFake())
	if got := a.computeDeadlineMs(100000, 0, 0, 0.001, 7340032); got != 100520 {
		t.Errorf("deadline = %d, want 100520", got)
	}
	// 块数翻倍，尾部项翻倍：期限随数据量增长，不是定值。
	if got := a.computeDeadlineMs(100000, 0, 0, 0.001, 2*7340032); got != 100940 {
		t.Errorf("two blocks deadline = %d, want 100940", got)
	}
}

// TestDeadlineClampedByFloorAndCap 覆盖期限偏移上下限（D71）：偏移低于下限取
// 下限，高于上限取上限，估计再异常也不越过这两端。
func TestDeadlineClampedByFloorAndCap(t *testing.T) {
	a := New(newFake())
	if got := a.computeDeadlineMs(100000, 0, 0, 0, 0); got != 100200 {
		t.Errorf("empty deadline = %d, want floor 100200", got)
	}
	// 768000000 字节 ÷ 20 MiB/s × 1.2 ≈ 44 秒，被上限夹到 5 秒。
	if got := a.computeDeadlineMs(100000, 0, 0, 0, 768000000); got != 105000 {
		t.Errorf("huge deadline = %d, want cap 105000", got)
	}
}

// TestDeadlineParamsInjectionOverridesDefaults 覆盖口径注入（D71）：下界带宽、
// 上下限与固定收尾按注入值生效，未注入项取缺省，装配期换机器只换环境变量。
func TestDeadlineParamsInjectionOverridesDefaults(t *testing.T) {
	def := DefaultDeadlineParams()
	if def.FetchFloorBytesPerSec != float64(deadlineFetchFloorBytesPerSecDefault) ||
		def.FloorMs != deadlineFloorMsDefault || def.CapMs != deadlineCapMsDefault ||
		def.FixedTailMs != deadlineFixedTailMsDefault {
		t.Fatalf("default params = %+v, want package defaults", def)
	}
	a := New(newFake(), WithDeadlineParams(DeadlineParams{
		FetchFloorBytesPerSec: 50 * 1024 * 1024,
		FloorMs:               300,
		CapMs:                 9000,
		FixedTailMs:           50,
	}))
	// 7340032 字节 ÷ 52428800 字节/秒 × 1.2 = 0.168 秒，加固定收尾 50 毫秒 = 218
	// 毫秒，低于注入下限 300 毫秒，取 300。
	if got := a.computeDeadlineMs(1000, 0, 0, 0, 7340032); got != 1300 {
		t.Errorf("injected deadline = %d, want 1300", got)
	}
	// 只注入下界，其余按缺省：上限仍为 5 秒。
	a2 := New(newFake(), WithDeadlineParams(DeadlineParams{FetchFloorBytesPerSec: 1}))
	if got := a2.computeDeadlineMs(0, 0, 0, 0, 1<<40); got != deadlineCapMsDefault {
		t.Errorf("cap with partial injection = %d, want %d", got, deadlineCapMsDefault)
	}
}

// TestDeadlineOnlyFilledOnRetrieve 覆盖期限只随取回指令下发：算术判重算、缺行退回
// 重算与不可取回三种动作不填期限，保持零值（D71、D56、D68）。
func TestDeadlineOnlyFilledOnRetrieve(t *testing.T) {
	f := newFake()
	f.tokenTime = 1e-6 // 重算 = 512000 × 1e-6 × 1.5 = 0.768 < 取回 0.8101，裸比较输出重算
	a := newDeadlineArbiter(t, f)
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
