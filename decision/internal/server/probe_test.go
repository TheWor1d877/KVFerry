package server

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/fallback"
)

// TestReportProbeDriftFeedsFallbackTrigger 覆盖第二判据经真实通道触发（D130、
// D131、D74）：探针经 ReportProbeDrift 上报越阈，退回状态机经槽组信号源连续三
// 窗口读真进退回，窗口内决策覆盖重算；上报不越阈后偏差回落恢复，窗口外透传。
func TestReportProbeDriftFeedsFallbackTrigger(t *testing.T) {
	probes := NewProbeSlots()
	m := fallback.New(fallback.Config{}, fallback.WithProbes(probes))
	client, _ := startDecision(t, WithFallback(m), WithProbeSlots(probes))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	query := func() *api.DecisionQueryResponse {
		t.Helper()
		resp, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"})})
		if err != nil {
			t.Fatalf("query decision: %v", err)
		}
		return resp
	}
	report := func(drifted bool) {
		t.Helper()
		if _, err := client.ReportProbeDrift(ctx, &api.ReportProbeDriftRequest{
			ProbePath:    "dram",
			Drifted:      drifted,
			DeviationPct: 25,
			TsMs:         1000,
		}); err != nil {
			t.Fatalf("report probe drift: %v", err)
		}
	}
	if probes.Drifted() {
		t.Fatalf("Drifted = true, want false before first report")
	}
	report(true)
	if !probes.Drifted() {
		t.Fatalf("Drifted = false, want true after drifting report")
	}
	// 连续窗口数不足不进退回（D74、D32）：前两窗维持正常态。
	for i := 0; i < 2; i++ {
		if resp := query(); resp.GetAction() != api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE {
			t.Fatalf("action = %v, want placeholder not_retrievable outside fallback", resp.GetAction())
		}
	}
	if m.Fallbacked() {
		t.Fatalf("fallback entered before three consecutive drifting windows")
	}
	if resp := query(); resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Fatalf("action = %v, want recompute covered by fallback on third window", resp.GetAction())
	}
	if !m.Fallbacked() {
		t.Fatalf("fallback not entered after three consecutive drifting windows")
	}
	// 偏差回落视为窗口结束恢复（D74）：上报不越阈后一窗恢复，窗口外透传。
	report(false)
	if probes.Drifted() {
		t.Fatalf("Drifted = true, want false after non-drifting report")
	}
	if resp := query(); resp.GetAction() != api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE {
		t.Fatalf("action = %v, want placeholder not_retrievable after recovery", resp.GetAction())
	}
	if m.Fallbacked() {
		t.Fatalf("fallback not cleared after drift recovery report")
	}
}

// TestReportProbeDriftWritesFallbackEvents 覆盖探针偏差退回事件落盘（D74、
// D86、D130）：连续三窗口越阈上报触发退回，事件文件落退回进入行且退回类型为
// probe_drift；偏差回落恢复记恢复行，窗口外透传。
func TestReportProbeDriftWritesFallbackEvents(t *testing.T) {
	probes := NewProbeSlots()
	eventPath := filepath.Join(t.TempDir(), "fallback.jsonl")
	m := fallback.New(fallback.Config{},
		fallback.WithProbes(probes),
		fallback.WithEvents(fallback.NewFileWriter(eventPath)),
	)
	client, _ := startDecision(t, WithFallback(m), WithProbeSlots(probes))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	query := func() *api.DecisionQueryResponse {
		t.Helper()
		resp, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"})})
		if err != nil {
			t.Fatalf("query decision: %v", err)
		}
		return resp
	}
	report := func(drifted bool) {
		t.Helper()
		if _, err := client.ReportProbeDrift(ctx, &api.ReportProbeDriftRequest{
			ProbePath:    "dram",
			Drifted:      drifted,
			DeviationPct: 25,
			TsMs:         1000,
		}); err != nil {
			t.Fatalf("report probe drift: %v", err)
		}
	}
	for i := 0; i < 3; i++ {
		report(true)
		query()
	}
	if !m.Fallbacked() {
		t.Fatal("fallback not entered after three consecutive drifting windows")
	}
	events := readFallbackEvents(t, eventPath)
	if len(events) != 1 || events[0].Kind != fallback.EventEnter || events[0].Reason != fallback.ReasonProbeDrift {
		t.Fatalf("drift events = %+v, want enter with probe_drift", events)
	}

	// 偏差回落恢复（D74）：事件记恢复行，窗口外透传。
	report(false)
	if resp := query(); resp.GetAction() != api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE {
		t.Fatalf("action = %v, want passthrough after recovery", resp.GetAction())
	}
	events = readFallbackEvents(t, eventPath)
	if len(events) != 2 || events[1].Kind != fallback.EventRecover || events[1].Reason != fallback.ReasonProbeDrift {
		t.Fatalf("recover events = %+v, want recover with probe_drift", events)
	}
}

// TestNoProbeReportSkipsDriftTrigger 覆盖无上报判据跳过（D131）：未收到路径上报
// 时槽组聚合按无偏差处理，连续决策推进不进退回。
func TestNoProbeReportSkipsDriftTrigger(t *testing.T) {
	probes := NewProbeSlots()
	m := fallback.New(fallback.Config{}, fallback.WithProbes(probes))
	client, _ := startDecision(t, WithFallback(m), WithProbeSlots(probes))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if probes.Drifted() {
		t.Fatalf("Drifted = true, want false with empty slots")
	}
	for i := 0; i < 3; i++ {
		if _, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"})}); err != nil {
			t.Fatalf("query decision: %v", err)
		}
	}
	if m.Fallbacked() {
		t.Fatalf("fallback entered without any probe report")
	}
}

// TestProbeSlotsAggregateAnyPathDrifted 覆盖聚合口径（D131、R87）：任一路径最新
// 读数越阈即报偏差，后到消息覆盖同槽旧值。
func TestProbeSlotsAggregateAnyPathDrifted(t *testing.T) {
	p := NewProbeSlots()
	p.store("dram", false, 5, 100)
	p.store("nvme-direct", false, 5, 100)
	if p.Drifted() {
		t.Fatalf("Drifted = true, want false when no slot drifting")
	}
	p.store("tcp-remote", true, 30, 200)
	if !p.Drifted() {
		t.Fatalf("Drifted = false, want true when any slot drifting")
	}
	p.store("tcp-remote", false, 5, 300)
	if p.Drifted() {
		t.Fatalf("Drifted = true, want false when drifting slot overwritten")
	}
}

// TestReportProbeDriftValidation 覆盖上报校验口径（D130）：路径标识缺失或偏差
// 读数、上报时刻为负按 InvalidArgument 拒绝，槽组不落值。
func TestReportProbeDriftValidation(t *testing.T) {
	probes := NewProbeSlots()
	client, _ := startDecision(t, WithProbeSlots(probes))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cases := []struct {
		name string
		req  *api.ReportProbeDriftRequest
	}{
		{"missing path", &api.ReportProbeDriftRequest{Drifted: true}},
		{"negative deviation", &api.ReportProbeDriftRequest{ProbePath: "dram", DeviationPct: -1}},
		{"negative ts", &api.ReportProbeDriftRequest{ProbePath: "dram", TsMs: -1}},
	}
	for _, tc := range cases {
		if _, err := client.ReportProbeDrift(ctx, tc.req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: err = %v, want InvalidArgument", tc.name, err)
		}
	}
	if probes.Drifted() {
		t.Fatalf("Drifted = true, want false after rejected reports")
	}
}
