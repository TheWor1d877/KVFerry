package server

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/fallback"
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

func startDecision(t *testing.T, opts ...QueryOption) (api.DecisionQueryClient, *grpc.ClientConn) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gsrv := grpc.NewServer()
	api.RegisterDecisionQueryServer(gsrv, NewDecisionService(opts...))
	go func() { _ = gsrv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		gsrv.Stop()
	})
	return api.NewDecisionQueryClient(conn), conn
}

// slowArbiter 延迟返回裁决结果，用于触发服务端时限（D69）。
type slowArbiter struct{ delay time.Duration }

func (a slowArbiter) Decide(_ context.Context, _ *api.DecisionQueryRequest) *api.DecisionQueryResponse {
	time.Sleep(a.delay)
	return &api.DecisionQueryResponse{Action: api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE}
}

// TestDefaultQueryTimeout 覆盖时限缺省 100 毫秒与显式覆盖（D69）。
func TestDefaultQueryTimeout(t *testing.T) {
	s := NewDecisionService()
	if s.timeout != 100*time.Millisecond {
		t.Errorf("default timeout = %v, want 100ms", s.timeout)
	}
	s2 := NewDecisionService(WithTimeout(20 * time.Millisecond))
	if s2.timeout != 20*time.Millisecond {
		t.Errorf("override timeout = %v, want 20ms", s2.timeout)
	}
}

// TestQueryDecisionResponseFields 覆盖请求三项与响应五项字段（D67、D68）：
// 占位裁决输出不可取回（D70），块列表、原因与升温指令为空但字段结构齐全。
func TestQueryDecisionResponseFields(t *testing.T) {
	client, _ := startDecision(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{
		TraceId:        "trace-1",
		RequestId:      "req-1",
		Session:        "sess-1",
		PrefixHashes:   []string{"hash-a", "hash-b", "hash-c"},
		QueueLength:    3,
		LastCallbackMs: 12,
	})
	if err != nil {
		t.Fatalf("query decision: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE {
		t.Errorf("action = %v, want not_retrievable placeholder", resp.GetAction())
	}
	if len(resp.GetLayerBlocks()) != 0 {
		t.Errorf("layer_blocks = %v, want empty", resp.GetLayerBlocks())
	}
	if resp.GetReason() != "" {
		t.Errorf("reason = %q, want empty", resp.GetReason())
	}
	if resp.GetWarmup() != nil {
		t.Errorf("warmup = %v, want nil", resp.GetWarmup())
	}
}

// TestQueryDecisionInvalidRequest 覆盖请求三项非法按 InvalidArgument 拒绝（D67）：
// 钩子聚合三项随请求携带（D88），负值同样拒绝，零值表示无数据（D88）。
func TestQueryDecisionInvalidRequest(t *testing.T) {
	client, _ := startDecision(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for _, req := range []*api.DecisionQueryRequest{
		{PrefixHashes: nil},
		{PrefixHashes: []string{"hash-a"}, QueueLength: -1},
		{PrefixHashes: []string{"hash-a"}, LastCallbackMs: -1},
		{PrefixHashes: []string{"hash-a"}, LastAvgStepMs: -1},
		{PrefixHashes: []string{"hash-a"}, LastDecodeBatch: -1},
		{PrefixHashes: []string{"hash-a"}, LastPrefillTokens: -1},
	} {
		if _, err := client.QueryDecision(ctx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("invalid request %v should be InvalidArgument, got %v", req, err)
		}
	}
}

// TestSnapshotFromRequest 覆盖请求快照输入填进仲裁快照（D67、D88）：等待队列
// 长度直填（D71），钩子聚合三项随请求携带（D88）——步时间毫秒换算秒域，decode
// 批与 prefill 段量进 T3 查表坐标（D28）。零值请求产出零快照，期限算式按保守
// 缺省计（D71、D88），缺省路径由 deadline_test.go 覆盖。
func TestSnapshotFromRequest(t *testing.T) {
	req := &api.DecisionQueryRequest{
		QueueLength:       4,
		LastAvgStepMs:     50,
		LastDecodeBatch:   8,
		LastPrefillTokens: 1024,
	}
	snap := SnapshotFromRequest(req)
	if snap.QueueLength != 4 {
		t.Errorf("queue_length = %d, want 4", snap.QueueLength)
	}
	if snap.AvgDecodeStepSec != 0.05 {
		t.Errorf("avg step sec = %v, want 0.05", snap.AvgDecodeStepSec)
	}
	if snap.DecodeBatch != 8 || snap.PrefillTokens != 1024 {
		t.Errorf("batch/prefill = %d/%d, want 8/1024", snap.DecodeBatch, snap.PrefillTokens)
	}
	empty := SnapshotFromRequest(&api.DecisionQueryRequest{QueueLength: 4})
	if empty.AvgDecodeStepSec != 0 || empty.DecodeBatch != 0 || empty.PrefillTokens != 0 {
		t.Errorf("empty aggregates = %v/%d/%d, want zeros",
			empty.AvgDecodeStepSec, empty.DecodeBatch, empty.PrefillTokens)
	}
}

// TestQueryDecisionTimeoutReturnsRecompute 覆盖超时按重算处理（D69、R58）：
// 裁决超出时限时响应回重算、原因留空（D68 的原因两值不含超时），超时日志带
// trace_id、request_id、触发原因与超时结果。
func TestQueryDecisionTimeoutReturnsRecompute(t *testing.T) {
	logs := &logCapture{}
	client, _ := startDecision(t,
		WithTimeout(20*time.Millisecond),
		WithArbiter(slowArbiter{delay: 200 * time.Millisecond}),
		WithDecisionLog(telemetry.NewWithHook(logs.hook)),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{
		TraceId:      "trace-2",
		RequestId:    "req-2",
		Session:      "sess-2",
		PrefixHashes: []string{"hash-a"},
		QueueLength:  1,
	})
	if err != nil {
		t.Fatalf("query decision: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Errorf("action = %v, want recompute on timeout", resp.GetAction())
	}
	if resp.GetReason() != "" {
		t.Errorf("reason = %q, want empty", resp.GetReason())
	}
	levels, fields := logs.snapshot()
	found := false
	for i, f := range fields {
		if levels[i] == "warn" && f.TraceID == "trace-2" && f.RequestID == "req-2" && f.Reason == "timeout" && f.Result == "timeout" {
			found = true
		}
	}
	if !found {
		t.Errorf("timeout warn log with trace_id/request_id/reason not found, got %+v", fields)
	}
}

// TestReportCompletionRoundTrip 覆盖回填报文与确认（D85）：报文携带请求 id、完成时刻与
// TTFT，响应回确认；请求 id 缺失按 InvalidArgument 拒绝，回填接收打点带 request_id。
func TestReportCompletionRoundTrip(t *testing.T) {
	logs := &logCapture{}
	client, _ := startDecision(t, WithDecisionLog(telemetry.NewWithHook(logs.hook)))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.ReportCompletion(ctx, &api.ReportCompletionRequest{
		RequestId:   "req-3",
		CompletedMs: 1234,
		TtftMs:      87,
	})
	if err != nil {
		t.Fatalf("report completion: %v", err)
	}
	if !resp.GetAccepted() {
		t.Error("accepted = false, want true")
	}
	if _, err := client.ReportCompletion(ctx, &api.ReportCompletionRequest{CompletedMs: 1, TtftMs: 1}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("missing request_id should be InvalidArgument, got %v", err)
	}
	levels, fields := logs.snapshot()
	found := false
	for i, f := range fields {
		if levels[i] == "info" && f.RequestID == "req-3" && f.Result == "ok" {
			found = true
		}
	}
	if !found {
		t.Errorf("completion report info log not found, got %+v", fields)
	}
}

// TestDecisionQueryCoexistsWithStorageReporter 覆盖决策查询与存储节点上报同 server 并存（D73）。
func TestDecisionQueryCoexistsWithStorageReporter(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	gsrv := grpc.NewServer()
	api.RegisterDecisionQueryServer(gsrv, NewDecisionService())
	storageapi.RegisterStorageReporterServer(gsrv, NewReporter(nil))
	go func() { _ = gsrv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		gsrv.Stop()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dq := api.NewDecisionQueryClient(conn)
	if _, err := dq.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}}); err != nil {
		t.Fatalf("query decision on shared server: %v", err)
	}
	sr := storageapi.NewStorageReporterClient(conn)
	if _, err := sr.Heartbeat(ctx, &storageapi.HeartbeatRequest{NodeId: "node-1", ShardIndex: 0, ShardTotal: 1}); err != nil {
		t.Fatalf("heartbeat on shared server: %v", err)
	}
}

// TestReportCompletionWritesRecordBackfill 覆盖回填报文写回决策记录行（D85、D93、R55）：
// 注入记录写入器后，回填按请求 id 定位重写该行，填实际取回完成时刻与 TTFT，
// 其余字段保持原值，仍每请求一条（D8）。
func TestReportCompletionWritesRecordBackfill(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	if err := rec.Add(record.Record{
		Session:   "sess-bf",
		RequestID: "req-bf",
		HitDepth:  3,
		Layer:     "/mnt/nvme0",
		Action:    record.ActionRetrieve,
		TriggerMs: 1000,
	}); err != nil {
		t.Fatalf("add record: %v", err)
	}
	client, _ := startDecision(t, WithRecorder(rec))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.ReportCompletion(ctx, &api.ReportCompletionRequest{
		RequestId:   "req-bf",
		CompletedMs: 1234,
		TtftMs:      87,
		FetchOk:     true,
	})
	if err != nil {
		t.Fatalf("report completion: %v", err)
	}
	if !resp.GetAccepted() {
		t.Error("accepted = false, want true")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read record file: %v", err)
	}
	var lines []string
	for _, l := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(l) != "" {
			lines = append(lines, l)
		}
	}
	if len(lines) != 1 {
		t.Fatalf("record lines = %d, want 1", len(lines))
	}
	var got record.Record
	if err := json.Unmarshal([]byte(lines[0]), &got); err != nil {
		t.Fatalf("unmarshal record: %v", err)
	}
	if got.CompletedMs == nil || *got.CompletedMs != 1234 || got.TTFTMs == nil || *got.TTFTMs != 87 ||
		got.FetchOk == nil || !*got.FetchOk {
		t.Errorf("backfilled fields = %v/%v/%v, want 1234/87/true",
			got.CompletedMs, got.TTFTMs, got.FetchOk)
	}
	if got.Session != "sess-bf" || got.HitDepth != 3 || got.TriggerMs != 1000 {
		t.Errorf("updated line lost other fields: %+v", got)
	}
}

// TestReportGearRoundTrip 覆盖档位上报与档位记录（D99、D106）：报文五字段齐全时
// 更新档位读数并落档位记录日志，响应回确认；副本标识缺失与块数为负按
// InvalidArgument 拒绝。
func TestReportGearRoundTrip(t *testing.T) {
	logs := &logCapture{}
	lis := bufconn.Listen(1 << 20)
	gsrv := grpc.NewServer()
	svc := NewDecisionService(WithDecisionLog(telemetry.NewWithHook(logs.hook)))
	api.RegisterDecisionQueryServer(gsrv, svc)
	go func() { _ = gsrv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		gsrv.Stop()
	})
	client := api.NewDecisionQueryClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.ReportGear(ctx, &api.ReportGearRequest{
		ReplicaId:  "replica-1",
		GearBlocks: 12,
		FullBlocks: 48,
		Changed:    true,
		TsMs:       9000,
	})
	if err != nil {
		t.Fatalf("report gear: %v", err)
	}
	if !resp.GetAccepted() {
		t.Error("accepted = false, want true")
	}
	if got := svc.gears.GearOf("replica-1"); got.GearBlocks != 12 || got.FullBlocks != 48 {
		t.Errorf("gear reading = %+v, want gear 12 full 48", got)
	}
	if _, err := client.ReportGear(ctx, &api.ReportGearRequest{GearBlocks: 1}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("missing replica_id should be InvalidArgument, got %v", err)
	}
	if _, err := client.ReportGear(ctx, &api.ReportGearRequest{ReplicaId: "replica-1", GearBlocks: -1}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("negative gear_blocks should be InvalidArgument, got %v", err)
	}
	levels, fields := logs.snapshot()
	found := false
	for i, f := range fields {
		if levels[i] == "info" && f.ReplicaID == "replica-1" && f.GearBlocks == 12 &&
			f.FullBlocks == 48 && f.GearChanged && f.GearTsMs == 9000 && f.Result == "ok" {
			found = true
		}
	}
	if !found {
		t.Errorf("gear report log with five D106 fields not found, got %+v", fields)
	}
}
// TestReportGearPerReplicaSlots 覆盖档位读数按副本分槽（D117）：两副本各槽互不
// 串扰，同副本后到消息覆盖旧值，最新值生效。
func TestReportGearPerReplicaSlots(t *testing.T) {
	svc := NewDecisionService()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := svc.ReportGear(ctx, &api.ReportGearRequest{ReplicaId: "replica-1", GearBlocks: 12, FullBlocks: 48}); err != nil {
		t.Fatalf("report gear replica-1: %v", err)
	}
	if _, err := svc.ReportGear(ctx, &api.ReportGearRequest{ReplicaId: "replica-2", GearBlocks: 6, FullBlocks: 48}); err != nil {
		t.Fatalf("report gear replica-2: %v", err)
	}
	if got := svc.gears.GearOf("replica-1"); got.GearBlocks != 12 || got.FullBlocks != 48 {
		t.Errorf("replica-1 slot = %+v, want gear 12 full 48", got)
	}
	if got := svc.gears.GearOf("replica-2"); got.GearBlocks != 6 || got.FullBlocks != 48 {
		t.Errorf("replica-2 slot = %+v, want gear 6 full 48", got)
	}
	if _, err := svc.ReportGear(ctx, &api.ReportGearRequest{ReplicaId: "replica-1", GearBlocks: 24, FullBlocks: 48}); err != nil {
		t.Fatalf("report gear replica-1 again: %v", err)
	}
	if got := svc.gears.GearOf("replica-1"); got.GearBlocks != 24 {
		t.Errorf("replica-1 slot after update = %+v, want gear 24", got)
	}
}

// TestGearSlotsResetOnNewService 覆盖槽在服务重启后归零（D117）：新建服务实例
// 即重启形态，进程内存清零，同副本读数为零值按满额缺省（D116）。
func TestGearSlotsResetOnNewService(t *testing.T) {
	first := NewDecisionService()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := first.ReportGear(ctx, &api.ReportGearRequest{ReplicaId: "replica-1", GearBlocks: 12, FullBlocks: 48}); err != nil {
		t.Fatalf("report gear: %v", err)
	}
	if got := first.gears.GearOf("replica-1"); got.GearBlocks != 12 {
		t.Fatalf("first service slot = %+v, want gear 12", got)
	}
	restarted := NewDecisionService()
	if got := restarted.gears.GearOf("replica-1"); got.GearBlocks != 0 || got.FullBlocks != 0 {
		t.Errorf("restarted service slot = %+v, want zero reading", got)
	}
}

// TestQueryDecisionReplicaIdOptional 覆盖副本标识校验口径（D67、D116）：带标识
// 与空标识都合法，空标识按满额缺省取槽，不按 InvalidArgument 拒绝。
func TestQueryDecisionReplicaIdOptional(t *testing.T) {
	client, _ := startDecision(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"},
		ReplicaId:    "replica-1",
	}); err != nil {
		t.Errorf("query with replica_id: %v", err)
	}
	if _, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}}); err != nil {
		t.Errorf("query with empty replica_id: %v", err)
	}
}

// gearStubArbiter 是带当次算账档位读数出口的裁决桩（D116）：固定输出不可取回，
// LastGear 回放注入读数供打点断言。
type gearStubArbiter struct{ gear, full int64 }

func (gearStubArbiter) Decide(_ context.Context, _ *api.DecisionQueryRequest) *api.DecisionQueryResponse {
	return &api.DecisionQueryResponse{Action: api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE}
}

func (a gearStubArbiter) LastGear() (int64, int64) { return a.gear, a.full }

// TestQueryDecisionGearBlocksLogged 覆盖决策查询返回打点带当次算账档位读数
// （9.1 日志节、D116）：读数从仲裁出口取值；占位裁决未提供出口时打点不带档位
// 字段。
func TestQueryDecisionGearBlocksLogged(t *testing.T) {
	logs := &logCapture{}
	client, _ := startDecision(t,
		WithArbiter(gearStubArbiter{gear: 12, full: 48}),
		WithDecisionLog(telemetry.NewWithHook(logs.hook)),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, ReplicaId: "replica-1"}); err != nil {
		t.Fatalf("query decision: %v", err)
	}
	levels, fields := logs.snapshot()
	found := false
	for i, f := range fields {
		if levels[i] == "info" && f.GearBlocks == 12 && f.FullBlocks == 48 && f.Result == "ok" {
			found = true
		}
	}
	if !found {
		t.Errorf("decision query log with gear_blocks/full_blocks not found, got %+v", fields)
	}

	plain := &logCapture{}
	bare, _ := startDecision(t, WithDecisionLog(telemetry.NewWithHook(plain.hook)))
	if _, err := bare.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}}); err != nil {
		t.Fatalf("query decision on placeholder: %v", err)
	}
	_, pfields := plain.snapshot()
	for _, f := range pfields {
		if f.GearBlocks != 0 || f.FullBlocks != 0 {
			t.Errorf("placeholder decision log carries gear fields: %+v", f)
		}
	}
}

// okTables 是健康表状态桩（D74）：表已装载且版本校验通过，代价表判据不触发。
type okTables struct{}

func (okTables) Healthy() bool  { return true }
func (okTables) Version() string { return "t-2026" }

// actionStubArbiter 输出可切换的固定动作，模拟档位折扣把取回账压向重算的输出面
// （R79）：动作切换不经退回状态机。
type actionStubArbiter struct {
	mu     sync.Mutex
	action api.DecisionAction
}

func (a *actionStubArbiter) set(action api.DecisionAction) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.action = action
}

func (a *actionStubArbiter) Decide(_ context.Context, _ *api.DecisionQueryRequest) *api.DecisionQueryResponse {
	a.mu.Lock()
	defer a.mu.Unlock()
	return &api.DecisionQueryResponse{Action: a.action}
}

// TestReportGearDoesNotAdvanceFallback 覆盖档位变化不推进退回状态机（D74、R79）：
// 档位变更上报前后退回状态保持正常、输出覆盖不生效；档位降档把取回账压向重算
// 的输出由仲裁承担，退回触发判据保持三类不变。
func TestReportGearDoesNotAdvanceFallback(t *testing.T) {
	stub := &actionStubArbiter{action: api.DecisionAction_DECISION_ACTION_RETRIEVE}
	m := fallback.New(fallback.Config{}, fallback.WithTables(okTables{}))
	svc := NewDecisionService(WithArbiter(stub), WithFallback(m))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := svc.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, ReplicaId: "replica-1"})
	if err != nil {
		t.Fatalf("query decision: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v, want retrieve untouched", resp.GetAction())
	}
	if m.State() != fallback.StateNormal || m.Fallbacked() {
		t.Fatalf("state = %q fallbacked = %v, want normal before gear report", m.State(), m.Fallbacked())
	}

	// 档位降档变更上报（D99）：变更即报，读数更新到对应槽。
	if _, err := svc.ReportGear(ctx, &api.ReportGearRequest{
		ReplicaId:  "replica-1",
		GearBlocks: 6,
		FullBlocks: 48,
		Changed:    true,
		TsMs:       9000,
	}); err != nil {
		t.Fatalf("report gear: %v", err)
	}
	if m.State() != fallback.StateNormal || m.Fallbacked() {
		t.Errorf("state = %q fallbacked = %v after gear change, want normal (R79)", m.State(), m.Fallbacked())
	}

	// 档位折扣把决策压向重算（R79）：仲裁输出重算也不进退回窗口。
	stub.set(api.DecisionAction_DECISION_ACTION_RECOMPUTE)
	resp, err = svc.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, ReplicaId: "replica-1"})
	if err != nil {
		t.Fatalf("query decision after gear change: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Errorf("action = %v, want recompute from arbiter", resp.GetAction())
	}
	if m.State() != fallback.StateNormal || m.Fallbacked() {
		t.Errorf("state = %q fallbacked = %v with recompute output, want normal (D74)", m.State(), m.Fallbacked())
	}
}
