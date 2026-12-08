package passive

import (
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
)

// hookLog 是可捕获日志的构造参数，hook 断言用。
type hookLog struct {
	levels []string
	msgs   []string
	fields []telemetry.Fields
}

func (h *hookLog) hook(level, msg string, f telemetry.Fields, _ []byte) {
	h.levels = append(h.levels, level)
	h.msgs = append(h.msgs, msg)
	h.fields = append(h.fields, f)
}

// TestMeterPairsAdjacentObservations 覆盖间隔测量（D167）：同会话相邻两次登记
// 的时刻差成样本，首次登记只记时刻不产样本；不同会话互不配对。
func TestMeterPairsAdjacentObservations(t *testing.T) {
	now := time.Unix(0, 0)
	m := NewMeter(func() time.Time { return now })
	if _, ok := m.Observe("s1"); ok {
		t.Fatal("首次登记产出样本, want only timestamp recorded")
	}
	now = now.Add(1500 * time.Millisecond)
	sample, ok := m.Observe("s1")
	if !ok {
		t.Fatal("第二次登记无样本, want interval sample")
	}
	if sample.Session != "s1" || sample.IntervalSec != 1.5 {
		t.Errorf("sample = %+v, want session s1 interval 1.5s", sample)
	}
	if _, ok := m.Observe("s2"); ok {
		t.Error("新会话首次登记产出样本, want only timestamp recorded")
	}
}

// TestWindowAggregatorClosesAfterMinAndSamples 覆盖窗口纪律（D34、D167）：样本
// 凑齐且窗口开满下限时长时关窗打聚合读数，关窗后样本不滚入下一窗口。
func TestWindowAggregatorClosesAfterMinAndSamples(t *testing.T) {
	logs := &hookLog{}
	now := time.Unix(0, 0)
	agg := NewWindowAggregator(WindowConfig{SampleMin: 2, WindowMinSec: 60, WindowMaxSec: 1800},
		telemetry.NewWithHook(logs.hook))
	agg.now = func() time.Time { return now }
	agg.Record(Sample{Session: "s1", IntervalSec: 0.1})
	agg.Record(Sample{Session: "s1", IntervalSec: 0.3})
	if len(logs.msgs) != 0 {
		t.Fatalf("未满下限时长即关窗, want window still open, logs = %v", logs.msgs)
	}
	now = now.Add(70 * time.Second)
	agg.Record(Sample{Session: "s1", IntervalSec: 0.2})
	if len(logs.msgs) != 1 || logs.msgs[0] != "passive window" {
		t.Fatalf("logs = %v, want one passive window line after min duration and samples", logs.msgs)
	}
	f := logs.fields[0]
	if f.Entries != 3 || f.DurationMs != 200 || f.Result != "ok" {
		t.Errorf("fields = entries %d duration_ms %d result %q, want 3 / 200 / ok", f.Entries, f.DurationMs, f.Result)
	}
	if logs.levels[0] != "info" {
		t.Errorf("level = %q, want info", logs.levels[0])
	}
}

// TestWindowAggregatorDiscardsPoolAtMax 覆盖上限纪律（D34、D167）：窗口到上限
// 仍不足样本时整池丢弃不产出读数，重开新窗从零计样本。
func TestWindowAggregatorDiscardsPoolAtMax(t *testing.T) {
	logs := &hookLog{}
	now := time.Unix(0, 0)
	agg := NewWindowAggregator(WindowConfig{SampleMin: 3, WindowMinSec: 60, WindowMaxSec: 1800},
		telemetry.NewWithHook(logs.hook))
	agg.now = func() time.Time { return now }
	agg.Record(Sample{Session: "s1", IntervalSec: 0.1})
	now = now.Add(1900 * time.Second)
	agg.Record(Sample{Session: "s1", IntervalSec: 0.1})
	if len(logs.msgs) != 0 {
		t.Fatalf("上限不足样本窗产出读数, want discarded, logs = %v", logs.msgs)
	}
	// 新窗从零计样本：再记一个不触发关窗（样本 1 < 下限 3）。
	agg.Record(Sample{Session: "s1", IntervalSec: 0.1})
	if len(logs.msgs) != 0 {
		t.Fatalf("新窗未从零计样本, logs = %v", logs.msgs)
	}
}

// TestRecordPassthroughToInjectedAggregator 覆盖登记入口约定（D167）：接口注入
// 的聚合器逐样本收到登记，与 passive.py 的 record 入口形态一致。
func TestRecordPassthroughToInjectedAggregator(t *testing.T) {
	got := []Sample{}
	agg := collectorFunc(func(s Sample) { got = append(got, s) })
	agg.Record(Sample{Session: "s1", IntervalSec: 2})
	agg.Record(Sample{Session: "s1", IntervalSec: 3})
	if len(got) != 2 || got[0].IntervalSec != 2 || got[1].IntervalSec != 3 {
		t.Errorf("samples = %+v, want two recorded in order", got)
	}
}

type collectorFunc func(Sample)

func (f collectorFunc) Record(s Sample) { f(s) }
