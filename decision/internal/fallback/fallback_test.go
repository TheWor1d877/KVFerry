package fallback

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/decision/internal/record"
	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
	storageapi "github.com/TheWor1d877/KVFerry/storage/api"
)

// logCapture 经日志钩子捕获打点级别与字段供断言。
type logCapture struct {
	mu     sync.Mutex
	levels []string
	fields []telemetry.Fields
}

func (c *logCapture) hook(level, msg string, f telemetry.Fields, line []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.levels = append(c.levels, level)
	c.fields = append(c.fields, f)
}

func (c *logCapture) snapshot() ([]string, []telemetry.Fields) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.levels...), append([]telemetry.Fields(nil), c.fields...)
}

// memEvents 在内存收集事件供断言。
type memEvents struct {
	mu     sync.Mutex
	events []Event
}

func (w *memEvents) Append(e Event) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.events = append(w.events, e)
	return nil
}

func (w *memEvents) snapshot() []Event {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]Event(nil), w.events...)
}

// stubTables 是代价表可用性信号桩（D74）。
type stubTables struct {
	healthy bool
	version string
}

func (s *stubTables) Healthy() bool { return s.healthy }
func (s *stubTables) Version() string {
	if !s.healthy {
		return ""
	}
	return s.version
}

// stubProbes 是探针偏差信号桩（D74）。
type stubProbes struct{ drifted bool }

func (s *stubProbes) Drifted() bool { return s.drifted }

// stubOverhead 是开销判定数据桩（D75、D90）：步时间与 T4 两键基准独立可控。
type stubOverhead struct {
	stepMs       float64
	hasStep      bool
	lookupBaseMs float64
	rpcBaseMs    float64
	hasBase      bool
}

func (s stubOverhead) DecodeStepMs() (float64, bool) { return s.stepMs, s.hasStep }
func (s stubOverhead) LookupBaselineMs() (float64, bool) {
	return s.lookupBaseMs, s.hasBase
}
func (s stubOverhead) RPCBaselineMs() (float64, bool) { return s.rpcBaseMs, s.hasBase }

// testBlockKey 造合法三段键（D312），块哈希取标签重复铺满 64 位小写十六进制。
func testBlockKey(label string) *storageapi.BlockKey {
	const hashHexLen = 64
	h := strings.Repeat(label, hashHexLen/len(label)+1)[:hashHexLen]
	return index.Key{LayoutID: "0123456789abcdef", BlockHash: h}.ToBlockKey()
}

// retrieveResponse 造一条取回动作的仲裁输出（D68）。
func retrieveResponse() *api.DecisionQueryResponse {
	return &api.DecisionQueryResponse{
		Action: api.DecisionAction_DECISION_ACTION_RETRIEVE,
		LayerBlocks: []*api.LayerBlocks{{
			Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL,
			Blocks: []*api.BlockEntry{
				{BlockKey: testBlockKey("hash-a"), DeadlineMs: 5000, NodeId: "node-1"},
			},
		}},
	}
}

// readEventLines 读事件表文件并解析非空行（D86）。
func readEventLines(t *testing.T, path string) []Event {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var events []Event
	for _, l := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(l) == "" {
			continue
		}
		var e Event
		if err := json.Unmarshal([]byte(l), &e); err != nil {
			t.Fatalf("unmarshal event: %v", err)
		}
		events = append(events, e)
	}
	return events
}

// TestTableVersionTriggerEntersAndRecovers 覆盖表版本触发进入与恢复（D74、D86）：
// 表版本校验失败进退回并记退回进入事件与 warn 打点（带状态前后值与原因），
// 表版本更新恢复回正常并记退回恢复事件与 info 打点（带窗口时长）。
func TestTableVersionTriggerEntersAndRecovers(t *testing.T) {
	logs := &logCapture{}
	events := &memEvents{}
	now := int64(1000)
	tables := &stubTables{healthy: false, version: "v1"}
	m := New(Config{},
		WithTables(tables),
		WithEvents(events),
		WithLog(telemetry.NewWithHook(logs.hook)),
		WithNowMs(func() int64 { return now }),
	)

	if !m.Evaluate(0, 0) {
		t.Fatal("table version failure should enter fallback")
	}
	got := events.snapshot()
	if len(got) != 1 || got[0].Kind != EventEnter || got[0].Reason != ReasonTableVersion ||
		got[0].FromState != StateNormal || got[0].ToState != StateFallback {
		t.Fatalf("enter event = %+v, want enter/table_version/normal/fallback", got)
	}

	now += 40
	tables.healthy = true
	if m.Evaluate(0, 0) {
		t.Fatal("table version update should recover")
	}
	got = events.snapshot()
	if len(got) != 2 || got[1].Kind != EventRecover || got[1].Reason != ReasonTableVersion ||
		got[1].FromState != StateFallback || got[1].ToState != StateNormal ||
		got[1].DurationMs != 40 {
		t.Fatalf("recover event = %+v, want recover/table_version/fallback/normal/duration 40", got)
	}
	levels, fields := logs.snapshot()
	if len(levels) != 2 || levels[0] != "warn" || levels[1] != "info" {
		t.Fatalf("log levels = %v, want warn then info", levels)
	}
	if fields[0].FromState != StateNormal || fields[0].ToState != StateFallback ||
		fields[0].Reason != ReasonTableVersion || fields[0].Result != "ok" {
		t.Errorf("enter log fields = %+v", fields[0])
	}
	if fields[1].FromState != StateFallback || fields[1].ToState != StateNormal ||
		fields[1].DurationMs != 40 || fields[1].Result != "ok" {
		t.Errorf("recover log fields = %+v", fields[1])
	}
}

// TestProbeDriftTriggerNeedsThreeConsecutiveWindows 覆盖探针偏差连续三窗口触发
// （D74、D32）：连续窗口数不足不进入，达标进退回；偏差回落视为重标定窗口结束
// 恢复，中途回落重计窗口。
func TestProbeDriftTriggerNeedsThreeConsecutiveWindows(t *testing.T) {
	events := &memEvents{}
	probes := &stubProbes{}
	now := int64(2000)
	m := New(Config{DriftConsecutive: 3},
		WithProbes(probes),
		WithEvents(events),
		WithNowMs(func() int64 { return now }),
	)

	probes.drifted = true
	if m.Evaluate(0, 0) || m.Evaluate(0, 0) {
		t.Fatal("two drifted windows should not enter fallback")
	}
	if !m.Evaluate(0, 0) {
		t.Fatal("third drifted window should enter fallback")
	}
	probes.drifted = false
	if m.Evaluate(0, 0) {
		t.Fatal("drift settle should recover")
	}

	// 中途回落清零重计：两窗偏、一窗回落、再两窗偏均不进入，第三窗偏进入。
	probes.drifted = true
	m.Evaluate(0, 0)
	m.Evaluate(0, 0)
	probes.drifted = false
	if m.Evaluate(0, 0) {
		t.Fatal("settle in between should reset the streak")
	}
	probes.drifted = true
	if m.Evaluate(0, 0) || m.Evaluate(0, 0) {
		t.Fatal("streak should restart after settle")
	}
	if !m.Evaluate(0, 0) {
		t.Fatal("third consecutive drifted window should enter fallback")
	}
	// 进入与恢复各一条事件，第二次进入再一条，原因均为 probe_drift。
	got := events.snapshot()
	if len(got) != 3 || got[0].Kind != EventEnter || got[1].Kind != EventRecover ||
		got[2].Kind != EventEnter || got[2].Reason != ReasonProbeDrift {
		t.Fatalf("probe drift events = %+v", got)
	}
}

// TestOverheadTriggerEntersAndRecovers 覆盖开销合计与 1% 越线触发及回落恢复
// （D75）：取回自测耗时与上一次回调耗时合计对照 decode 步时间的 1%，越线进
// 退回，回落恢复，合计恰等于闸门不越线。下限显式收紧保持比例闸门口径（D75
// 下限接管限值的行为另见 TestOverheadFloorCompensatesMillisecondGranularity）。
func TestOverheadTriggerEntersAndRecovers(t *testing.T) {
	events := &memEvents{}
	overhead := stubOverhead{stepMs: 10, hasStep: true} // 1% 闸门 = 0.1ms
	now := int64(3000)
	m := New(Config{OverheadFloorMs: 0.01},
		WithOverhead(overhead),
		WithEvents(events),
		WithNowMs(func() int64 { return now }),
	)

	if !m.Evaluate(0.08, 0.04) {
		t.Fatal("0.12ms total over 0.1ms gate should enter fallback")
	}
	if m.Evaluate(0.03, 0.02) {
		t.Fatal("0.05ms total under gate should recover")
	}
	if m.Evaluate(0.06, 0.04) {
		t.Fatal("0.10ms total exactly at gate should not trigger")
	}
	got := events.snapshot()
	if len(got) != 2 || got[0].Kind != EventEnter || got[0].Reason != ReasonOverhead ||
		got[1].Kind != EventRecover || got[1].Reason != ReasonOverhead {
		t.Fatalf("overhead events = %+v", got)
	}
}

// TestMeasurementAnomalySwitchesJudgementToBaseline 覆盖测量异常降级切换（D90）：
// 实测虚高先按 D75 实测口径越线进退回；连续 3 次偏离 T4 同口径基准超 5 倍判
// 测量异常，记一条测量异常事件，开销判定改用 T4 基准值——基准合计不越线，退回
// 解除且实测持续虚高不再触发开销退回；测量恢复后回实测判定。下限显式收紧
// 保持原闸门口径（D75 下限接管限值的行为另见 TestOverheadFloorCompensatesMillisecondGranularity），
// 对照组把倍数阈值拉高使降级永不触发，同样实测直接进入开销退回且不解除。
func TestMeasurementAnomalySwitchesJudgementToBaseline(t *testing.T) {
	events := &memEvents{}
	overhead := stubOverhead{stepMs: 10, hasStep: true, lookupBaseMs: 0.02, rpcBaseMs: 0.02, hasBase: true}
	now := int64(4000)
	m := New(Config{AnomalyConsecutive: 3, AnomalyRatio: 5, OverheadFloorMs: 0.01},
		WithOverhead(overhead),
		WithEvents(events),
		WithNowMs(func() int64 { return now }),
	)

	// 前两次实测虚高按实测口径越线，先进退回（测量异常尚未连续达标）。
	if !m.Evaluate(0.2, 0) {
		t.Fatal("inflated reading over the live gate should enter fallback")
	}
	if !m.Evaluate(0.2, 0) {
		t.Fatal("second inflated reading should keep fallback")
	}
	// 第三次连续偏离判测量异常：判定切到基准，基准合计不越线，退回解除。
	if m.Evaluate(0.2, 0) {
		t.Fatal("degraded judgement should use the baseline and lift fallback")
	}
	got := events.snapshot()
	if len(got) != 3 || got[0].Kind != EventEnter || got[0].Reason != ReasonOverhead ||
		got[1].Kind != EventMeasurementAnomaly || got[1].Reason != ReasonMeasurementAnomaly ||
		got[1].Consecutive != 3 || got[1].Ratio != 10 ||
		got[2].Kind != EventRecover || got[2].Reason != ReasonOverhead {
		t.Fatalf("degradation events = %+v", got)
	}
	// 降级生效：实测持续虚高不再触发开销退回。
	if m.Evaluate(0.2, 0) {
		t.Fatal("degraded mode should keep the baseline judgement under inflated readings")
	}

	// 测量恢复回实测判定（D90）：实测回到基准倍数内后，同样实测一次越线即退回。
	if m.Evaluate(0.03, 0) {
		t.Fatal("healthy reading should not trigger")
	}
	if !m.Evaluate(0.2, 0) {
		t.Fatal("after measurement recovery the live judgement should apply")
	}
	got = events.snapshot()
	if len(got) != 4 || got[3].Kind != EventEnter || got[3].Reason != ReasonOverhead {
		t.Fatalf("events after recovery = %+v", got)
	}

	// 对照组：倍数阈值拉高使降级永不触发，同样实测进入开销退回且不解除。
	control := New(Config{AnomalyConsecutive: 3, AnomalyRatio: 1000, OverheadFloorMs: 0.01},
		WithOverhead(overhead),
		WithEvents(&memEvents{}),
		WithNowMs(func() int64 { return now }),
	)
	if !control.Evaluate(0.2, 0) || !control.Evaluate(0.2, 0) {
		t.Fatal("control without degradation should enter and keep fallback on the same readings")
	}
}

// TestFallbackWindowOverridesArbitration 覆盖窗口内一律重算（D74）：退回窗口内
// 仲裁输出覆盖为重算并填触发原因，块列表清空；窗口外透传原响应。
func TestFallbackWindowOverridesArbitration(t *testing.T) {
	events := &memEvents{}
	tables := &stubTables{healthy: false, version: "v1"}
	now := int64(5000)
	m := New(Config{},
		WithTables(tables),
		WithEvents(events),
		WithNowMs(func() int64 { return now }),
	)
	resp := retrieveResponse()

	if !m.Evaluate(0, 0) {
		t.Fatal("should enter fallback")
	}
	got := m.Override(resp)
	if got.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Errorf("action = %v, want recompute in fallback window", got.GetAction())
	}
	if got.GetReason() != ReasonTableVersion {
		t.Errorf("reason = %q, want %q", got.GetReason(), ReasonTableVersion)
	}
	if len(got.GetLayerBlocks()) != 0 {
		t.Errorf("layer_blocks = %v, want empty", got.GetLayerBlocks())
	}

	tables.healthy = true
	m.Evaluate(0, 0)
	if got := m.Override(resp); got != resp {
		t.Errorf("override outside window should pass through the same response")
	}
}

// TestInflightOutputNotRecalled 覆盖在飞请求维持原指令（R61）：状态机不持有、
// 不改写已下发的决策输出——进入退回窗口前下发的响应保持原样，仅新决策被覆盖
// 为重算。
func TestInflightOutputNotRecalled(t *testing.T) {
	tables := &stubTables{healthy: true, version: "v1"}
	now := int64(6000)
	m := New(Config{},
		WithTables(tables),
		WithEvents(&memEvents{}),
		WithNowMs(func() int64 { return now }),
	)
	inflight := m.Override(retrieveResponse()) // 正常态下发，模拟已在飞的取回指令
	tables.healthy = false
	if !m.Evaluate(0, 0) {
		t.Fatal("should enter fallback")
	}
	if inflight.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE ||
		len(inflight.GetLayerBlocks()) != 1 {
		t.Errorf("inflight output was rewritten: %+v", inflight)
	}
	if got := m.Override(retrieveResponse()); got.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Errorf("new decision = %v, want recompute after fallback", got.GetAction())
	}
}

// TestEventLinesCarryFullFields 覆盖事件行字段齐全（D86）：fallback.jsonl 每行
// 八个键齐备，测量异常行带连续次数与偏离倍数读数。
func TestEventLinesCarryFullFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fallback.jsonl")
	tables := &stubTables{healthy: false, version: "v1"}
	now := int64(7000)
	m := New(Config{AnomalyConsecutive: 1, AnomalyRatio: 5},
		WithTables(tables),
		WithOverhead(stubOverhead{stepMs: 10, hasStep: true, lookupBaseMs: 0.02, rpcBaseMs: 0.02, hasBase: true}),
		WithEvents(NewFileWriter(path)),
		WithNowMs(func() int64 { return now }),
	)
	m.Evaluate(0, 0)   // 表版本校验失败进入退回
	m.Evaluate(0.2, 0) // 实测偏离基准超 5 倍判测量异常（次数阈值 1）

	events := readEventLines(t, path)
	if len(events) != 2 {
		t.Fatalf("event lines = %d, want 2", len(events))
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	wantKeys := []string{"timestamp_ms", "kind", "reason", "from_state", "to_state",
		"duration_ms", "consecutive", "ratio", "from_version", "to_version"}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			t.Fatalf("unmarshal line: %v", err)
		}
		if len(obj) != len(wantKeys) {
			t.Errorf("line keys = %d, want %d: %v", len(obj), len(wantKeys), obj)
		}
		for _, k := range wantKeys {
			if _, ok := obj[k]; !ok {
				t.Errorf("line missing key %q: %v", k, obj)
			}
		}
	}
	if events[0].Kind != EventEnter || events[0].Reason != ReasonTableVersion || events[0].TimestampMs != 7000 {
		t.Errorf("enter line = %+v", events[0])
	}
	if events[1].Kind != EventMeasurementAnomaly || events[1].Consecutive != 1 || events[1].Ratio != 10 {
		t.Errorf("anomaly line = %+v", events[1])
	}
}

// TestEventsNotWrittenWithoutWriter 覆盖事件写入器未注入时不落盘只打点（D86）：
// 状态迁移照常，无写入器不报错。
func TestEventsNotWrittenWithoutWriter(t *testing.T) {
	logs := &logCapture{}
	tables := &stubTables{healthy: false, version: "v1"}
	now := int64(8000)
	m := New(Config{},
		WithTables(tables),
		WithLog(telemetry.NewWithHook(logs.hook)),
		WithNowMs(func() int64 { return now }),
	)
	if !m.Evaluate(0, 0) {
		t.Fatal("state transition should not depend on the event writer")
	}
	levels, _ := logs.snapshot()
	if len(levels) != 1 || levels[0] != "warn" {
		t.Fatalf("log levels = %v, want one warn", levels)
	}
}

// TestEventWriteFailureDoesNotBlockState 覆盖事件写失败打点不回错（D86）：路径
// 不可写时状态迁移照常，写失败打 warn。
func TestEventWriteFailureDoesNotBlockState(t *testing.T) {
	logs := &logCapture{}
	tables := &stubTables{healthy: false, version: "v1"}
	now := int64(9000)
	m := New(Config{},
		WithTables(tables),
		WithEvents(NewFileWriter(filepath.Join(t.TempDir(), "no-such-dir", "fallback.jsonl"))),
		WithLog(telemetry.NewWithHook(logs.hook)),
		WithNowMs(func() int64 { return now }),
	)
	if !m.Evaluate(0, 0) {
		t.Fatal("enter should not be blocked by event write failure")
	}
	tables.healthy = true
	if m.Evaluate(0, 0) {
		t.Fatal("recover should not be blocked by event write failure")
	}
	levels, fields := logs.snapshot()
	errors := 0
	for i := range fields {
		if levels[i] == "warn" && fields[i].Result == "error" {
			errors++
		}
	}
	if errors != 2 {
		t.Errorf("write failure warns = %d, want 2", errors)
	}
}

// TestOverrideResponseFeedsRecordAdd 覆盖退回覆盖响应经决策记录写入器落行
// （D84、D86）：窗口内覆盖输出的动作与原因落记录行，置信档无来源空值，表版本
// 经信号源取值；窗口外透传输出按取回落行。
func TestOverrideResponseFeedsRecordAdd(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	tables := &stubTables{healthy: false, version: "t-v3"}
	now := int64(10000)
	m := New(Config{},
		WithTables(tables),
		WithEvents(&memEvents{}),
		WithNowMs(func() int64 { return now }),
	)
	m.Evaluate(0, 0)
	overridden := m.Override(retrieveResponse())

	action := record.ActionRecompute
	if overridden.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Fatalf("overridden action = %v, want recompute", overridden.GetAction())
	}
	if err := rec.Add(record.Record{
		Session:      "sess-1",
		RequestID:    "req-1",
		Action:       action,
		Reason:       overridden.GetReason(),
		Confidence:   "", // 置信档当前无来源，空值（D78、D84）
		TableVersion: tables.Version(),
	}); err != nil {
		t.Fatalf("add: %v", err)
	}

	tables.healthy = true
	m.Evaluate(0, 0)
	passed := m.Override(retrieveResponse())
	if err := rec.Add(record.Record{
		Session:      "sess-1",
		RequestID:    "req-2",
		Action:       record.ActionRetrieve,
		Reason:       passed.GetReason(),
		TableVersion: tables.Version(),
	}); err != nil {
		t.Fatalf("add: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var lines []string
	for _, l := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(l) != "" {
			lines = append(lines, l)
		}
	}
	if len(lines) != 2 {
		t.Fatalf("record lines = %d, want 2", len(lines))
	}
	var first, second record.Record
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if first.Action != record.ActionRecompute || first.Reason != ReasonTableVersion ||
		first.Confidence != "" || first.TableVersion != "" {
		t.Errorf("fallback record line = %+v", first)
	}
	if second.Action != record.ActionRetrieve || second.Reason != "" || second.TableVersion != "t-v3" {
		t.Errorf("passthrough record line = %+v", second)
	}
}

// TestEvaluateAndOverrideConcurrent 覆盖并发推进与覆盖安全：并发 Evaluate、
// Override 与 State 读不加锁数据竞争（-race 下验证）。
func TestEvaluateAndOverrideConcurrent(t *testing.T) {
	tables := &stubTables{healthy: false, version: "v1"}
	m := New(Config{}, WithTables(tables), WithEvents(&memEvents{}))
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				m.Evaluate(0, 0)
				_ = m.Override(retrieveResponse())
				_ = m.State()
				_ = m.Fallbacked()
			}
		}()
	}
	wg.Wait()
	if !m.Fallbacked() {
		t.Error("should stay in fallback with tables unhealthy")
	}
}

// TestOverheadFloorCompensatesMillisecondGranularity 覆盖开销闸门绝对下限（D75）：
// decode 步长 30ms 时 1% 比例闸门仅 0.3ms，低于整毫秒上报粒度（回调耗时整毫秒
// 上报最小 1ms 加 lookup 自测约 0.5ms），缺省下限 2ms 接管限值：合计 1.4ms 超
// 比例闸门但落限内不进退回，合计 3.4ms 超下限触发退回；显式配置覆盖缺省下限。
func TestOverheadFloorCompensatesMillisecondGranularity(t *testing.T) {
	events := &memEvents{}
	overhead := stubOverhead{stepMs: 30, hasStep: true} // 1% 比例闸门 = 0.3ms，缺省下限 2ms
	now := int64(11000)
	m := New(Config{},
		WithOverhead(overhead),
		WithEvents(events),
		WithNowMs(func() int64 { return now }),
	)

	if m.Evaluate(0.4, 1.0) {
		t.Fatal("1.4ms total over the 0.3ms ratio gate but under the 2ms floor should not enter fallback")
	}
	if got := events.snapshot(); len(got) != 0 {
		t.Fatalf("events under the floor = %d, want 0", len(got))
	}
	if !m.Evaluate(0.4, 3.0) {
		t.Fatal("3.4ms total over the 2ms floor should enter fallback")
	}

	// 显式配置覆盖缺省：下限抬高到 5ms 后同一读数落限内；收紧到 1ms 后合计
	// 1.4ms 越线（下限仍高于 0.3ms 比例闸门，限值取较大者）。
	raised := New(Config{OverheadFloorMs: 5},
		WithOverhead(overhead),
		WithEvents(&memEvents{}),
		WithNowMs(func() int64 { return now }),
	)
	if raised.Evaluate(0.4, 3.0) {
		t.Fatal("3.4ms total under the raised 5ms floor should not enter fallback")
	}
	tightened := New(Config{OverheadFloorMs: 1},
		WithOverhead(overhead),
		WithEvents(&memEvents{}),
		WithNowMs(func() int64 { return now }),
	)
	if !tightened.Evaluate(0.4, 1.0) {
		t.Fatal("1.4ms total over the tightened 1ms floor should enter fallback")
	}
}

// TestLoadOverheadFloorMs 覆盖开销闸门下限环境变量读取（D75）：未设置返回
// set=false 由装配落缺省 2.0ms，已设置返回正数毫秒值，非数字与非正数报错。
func TestLoadOverheadFloorMs(t *testing.T) {
	if v, set, err := LoadOverheadFloorMs(func(string) string { return "" }); set || err != nil || v != 0 {
		t.Fatalf("unset = (%v, %v, %v), want (0, false, nil)", v, set, err)
	}
	env := map[string]string{EnvOverheadFloorMs: "3.5"}
	if v, set, err := LoadOverheadFloorMs(func(k string) string { return env[k] }); !set || err != nil || v != 3.5 {
		t.Fatalf("set = (%v, %v, %v), want (3.5, true, nil)", v, set, err)
	}
	for _, bad := range []string{"abc", "0", "-1"} {
		env[EnvOverheadFloorMs] = bad
		if _, set, err := LoadOverheadFloorMs(func(k string) string { return env[k] }); set || err == nil {
			t.Fatalf("%s=%q 应报错（D75）", EnvOverheadFloorMs, bad)
		}
	}
}
