package server

import (
	"context"
	"encoding/json"
	"errors"
	"math"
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
	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
	"github.com/TheWor1d877/KVFerry/decision/internal/costtable"
	"github.com/TheWor1d877/KVFerry/decision/internal/fallback"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/decision/internal/promise"
	"github.com/TheWor1d877/KVFerry/decision/internal/record"
	"github.com/TheWor1d877/KVFerry/decision/internal/retention"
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
		TraceId:      "trace-1",
		RequestId:    "req-1",
		Session:      "sess-1",
		PrefixHashes: []string{"hash-a", "hash-b", "hash-c"}, BlockKeys: keysFor([]string{"hash-a", "hash-b", "hash-c"}),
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
		{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), QueueLength: -1},
		{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), LastCallbackMs: -1},
		{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), LastAvgStepMs: -1},
		{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), LastDecodeBatch: -1},
		{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), LastPrefillTokens: -1},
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
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
		QueueLength: 1,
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
	if _, err := dq.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"})}); err != nil {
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
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
		ReplicaId: "replica-1",
	}); err != nil {
		t.Errorf("query with replica_id: %v", err)
	}
	if _, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"})}); err != nil {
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

	if _, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), ReplicaId: "replica-1"}); err != nil {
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
	if _, err := bare.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"})}); err != nil {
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

func (okTables) Healthy() bool   { return true }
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

	resp, err := svc.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), ReplicaId: "replica-1"})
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
	resp, err = svc.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), ReplicaId: "replica-1"})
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

// countingArbiter 记录 Decide 调用次数并输出固定动作，供旁路跳算术断言（D125）。
type countingArbiter struct {
	mu     sync.Mutex
	calls  int
	action api.DecisionAction
}

func (a *countingArbiter) Decide(_ context.Context, _ *api.DecisionQueryRequest) *api.DecisionQueryResponse {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	return &api.DecisionQueryResponse{Action: a.action}
}

func (a *countingArbiter) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.calls
}

// unhealthyTables 是失稳表状态桩（D74）：表版本校验失败判据触发退回。
type unhealthyTables struct{}

func (unhealthyTables) Healthy() bool   { return false }
func (unhealthyTables) Version() string { return "" }

// promiseCollector 收集违约事件供断言（D126）。
type promiseCollector struct {
	mu   sync.Mutex
	got  []promise.Event
	fail bool
}

func (c *promiseCollector) Append(e promise.Event) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fail {
		return os.ErrPermission
	}
	c.got = append(c.got, e)
	return nil
}

func (c *promiseCollector) snapshot() []promise.Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]promise.Event(nil), c.got...)
}

// readRecordLines 读记录文件并解析非空行（D84、D93）。
func readRecordLines(t *testing.T, path string) []record.Record {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read record file: %v", err)
	}
	var recs []record.Record
	for _, l := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(l) == "" {
			continue
		}
		var rec record.Record
		if err := json.Unmarshal([]byte(l), &rec); err != nil {
			t.Fatalf("unmarshal record: %v", err)
		}
		recs = append(recs, rec)
	}
	return recs
}

// TestForceActionBypassSkipsArbitration 覆盖旁路跳过仲裁算术的最终动作比较（D125）：
// force 重算直接输出重算且仲裁未被调用；force 取回的块枚举走既有链路，枚举出口
// 未提供时不制造空响应退回重算；动作来源标 bypass 写进决策记录，正常决策记录
// 来源标 arbiter。
func TestForceActionBypassSkipsArbitration(t *testing.T) {
	ab := &countingArbiter{action: api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE}
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	client, _ := startDecision(t, WithArbiter(ab), WithRecorder(rec), WithTableStatus(okTables{}))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 强制取回：枚举出口未提供，不制造空块列表响应，退回重算语义（D125）。
	resp, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a", "hash-b"}, BlockKeys: keysFor([]string{"hash-a", "hash-b"}),
		Session:     "sess-bp",
		RequestId:   "req-bp",
		ForceAction: api.ForceAction_FORCE_ACTION_RETRIEVE,
	})
	if err != nil {
		t.Fatalf("bypass query: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Errorf("action = %v, want recompute without enumerator (D125)", resp.GetAction())
	}
	if ab.count() != 0 {
		t.Errorf("arbiter calls = %d, want 0 under bypass", ab.count())
	}
	if len(resp.GetLayerBlocks()) != 0 || resp.GetReason() != "" {
		t.Errorf("bypass response = %+v, want empty blocks and reason", resp)
	}

	// 旁路重算：直接输出重算，仲裁仍未被调用。
	resp, err = client.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
		ForceAction: api.ForceAction_FORCE_ACTION_RECOMPUTE,
	})
	if err != nil {
		t.Fatalf("bypass recompute query: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Errorf("action = %v, want forced recompute", resp.GetAction())
	}
	if ab.count() != 0 {
		t.Errorf("arbiter calls = %d after two bypass queries, want 0", ab.count())
	}

	// 正常决策仍走仲裁，来源标 arbiter。
	_, err = client.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"})})
	if err != nil {
		t.Fatalf("normal query: %v", err)
	}
	if ab.count() != 1 {
		t.Errorf("arbiter calls = %d after normal query, want 1", ab.count())
	}
	recs := readRecordLines(t, path)
	if len(recs) != 3 {
		t.Fatalf("record lines = %d, want 3", len(recs))
	}
	if recs[0].Source != record.SourceBypass || recs[0].Action != record.ActionRecompute || recs[0].RequestID != "req-bp" {
		t.Errorf("first record = %+v, want bypass source with recompute fallback", recs[0])
	}
	if recs[1].Source != record.SourceBypass || recs[1].Action != record.ActionRecompute {
		t.Errorf("second record = %+v, want bypass source with recompute", recs[1])
	}
	if recs[2].Source != record.SourceArbiter {
		t.Errorf("normal record source = %q, want %q", recs[2].Source, record.SourceArbiter)
	}
}

// TestForceActionBypassFallbackStillOverrides 覆盖旁路状态下退回语义不变（D125）：
// 强制取回枚举出块列表后，退回窗口内仍被覆盖为重算且块列表随覆盖清空，退回
// 状态机照常推进。
func TestForceActionBypassFallbackStillOverrides(t *testing.T) {
	ab := newEnumArbiter(arbitrate.PathNVMeDirect)
	ab.formChunked = true
	ab.blocks = []arbitrate.HitBlock{
		{Key: testKey("hash-a"), Bytes: 1e6, Replicas: []arbitrate.Replica{{Layer: arbitrate.PathNVMeDirect, Node: "node-a"}}},
	}
	m := fallback.New(fallback.Config{}, fallback.WithTables(unhealthyTables{}))
	svc := NewDecisionService(WithArbiter(ab), WithFallback(m), WithTableStatus(unhealthyTables{}))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := svc.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
		ForceAction: api.ForceAction_FORCE_ACTION_RETRIEVE,
	})
	if err != nil {
		t.Fatalf("bypass query under fallback: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Errorf("action = %v, want recompute override in fallback window (D125)", resp.GetAction())
	}
	if len(resp.GetLayerBlocks()) != 0 {
		t.Errorf("layer_blocks = %+v, want cleared by override (D74)", resp.GetLayerBlocks())
	}
	if ab.decideCount() != 0 {
		t.Errorf("arbiter Decide calls = %d, want 0 under bypass", ab.decideCount())
	}
	if !m.Fallbacked() {
		t.Errorf("fallbacked = %v, want fallback window entered", m.Fallbacked())
	}
}

// TestForceActionInvalidRejected 覆盖 force_action 未知值按 InvalidArgument 拒绝（D125）。
func TestForceActionInvalidRejected(t *testing.T) {
	client, _ := startDecision(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
		ForceAction: api.ForceAction(99),
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("code = %v, want InvalidArgument", status.Code(err))
	}
}

// TestSessionPolicyInvalidRejected 覆盖 session_policy 未知值按 InvalidArgument 拒绝（D295）。
func TestSessionPolicyInvalidRejected(t *testing.T) {
	client, _ := startDecision(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
		SessionPolicy: api.SessionPolicy(99),
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("code = %v, want InvalidArgument", status.Code(err))
	}
}

// TestReleaseRequestAllowsEmptyPrefix 覆盖 release 信号查询放行空前缀（D296）：
// 会话结束声明不参与仲裁，动作直接输出重算且不带块列表。
func TestReleaseRequestAllowsEmptyPrefix(t *testing.T) {
	client, _ := startDecision(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{
		Session:       "sess-release",
		SessionPolicy: api.SessionPolicy_SESSION_POLICY_RELEASE,
	})
	if err != nil {
		t.Fatalf("release query: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Errorf("action = %v, want recompute for release signal (D296)", resp.GetAction())
	}
	if len(resp.GetLayerBlocks()) != 0 {
		t.Errorf("layer_blocks = %+v, want empty for release signal", resp.GetLayerBlocks())
	}
}

// TestPromiseMissedOnBypassRecompute 覆盖旁路注入重算触发违约（D126）：must_fetch
// 请求 force 重算即违约，事件字段齐全（事件类型、会话与请求 id、承诺类型、违约
// 原因、重算代价折算、表版本与档位槽读数）；非 must_fetch 不触发。
func TestPromiseMissedOnBypassRecompute(t *testing.T) {
	ab := &countingArbiter{}
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	col := &promiseCollector{}
	svc := NewDecisionService(
		WithArbiter(ab), WithRecorder(rec), WithTableStatus(okTables{}),
		WithPromiseEvents(col), WithTokensPerBlock(64),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 档位读数先入槽（D117），违约事件带当次档位读数。
	if _, err := svc.ReportGear(ctx, &api.ReportGearRequest{ReplicaId: "replica-1", GearBlocks: 6, FullBlocks: 48, TsMs: 1}); err != nil {
		t.Fatalf("report gear: %v", err)
	}
	if _, err := svc.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a", "hash-b"}, BlockKeys: keysFor([]string{"hash-a", "hash-b"}),
		Session:     "sess-m",
		RequestId:   "req-m",
		ReplicaId:   "replica-1",
		MustFetch:   true,
		ForceAction: api.ForceAction_FORCE_ACTION_RECOMPUTE,
	}); err != nil {
		t.Fatalf("bypass recompute query: %v", err)
	}
	evs := col.snapshot()
	if len(evs) != 1 {
		t.Fatalf("events = %d, want 1", len(evs))
	}
	e := evs[0]
	if e.Kind != promise.KindMissed || e.Promise != promise.PromiseMustFetch {
		t.Errorf("kind/promise = %q/%q, want %q/%q", e.Kind, e.Promise, promise.KindMissed, promise.PromiseMustFetch)
	}
	if e.SessionID != "sess-m" || e.RequestID != "req-m" {
		t.Errorf("session/request = %q/%q, want sess-m/req-m", e.SessionID, e.RequestID)
	}
	if e.Reason != promise.ReasonBypassInject {
		t.Errorf("reason = %q, want %q", e.Reason, promise.ReasonBypassInject)
	}
	if e.RecomputeTokens != 128 { // 命中段 2 块乘单块 64 token（D126 折算）
		t.Errorf("recompute_tokens = %d, want 128", e.RecomputeTokens)
	}
	if e.TableVersion != "t-2026" {
		t.Errorf("table_version = %q, want t-2026", e.TableVersion)
	}
	if e.GearBlocks != 6 || e.FullBlocks != 48 {
		t.Errorf("gear = %d/%d, want 6/48", e.GearBlocks, e.FullBlocks)
	}

	// 非 must_fetch 请求旁路重算不触发违约（D126）。
	if _, err := svc.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
		ForceAction: api.ForceAction_FORCE_ACTION_RECOMPUTE,
	}); err != nil {
		t.Fatalf("second bypass query: %v", err)
	}
	if len(col.snapshot()) != 1 {
		t.Errorf("events = %d after non-must_fetch query, want still 1", len(col.snapshot()))
	}
}

// TestPromiseMissedOnFormNotRetrievableAndTableMissing 覆盖形态不可取回与表缺失
// 退回两触发（D126）：must_fetch 请求仲裁输出不可取回即违约；退回窗口覆盖成重算
// 且表失稳即违约，表健康时退回窗口不记表缺失原因。
func TestPromiseMissedOnFormNotRetrievableAndTableMissing(t *testing.T) {
	stub := &actionStubArbiter{action: api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE}
	col := &promiseCollector{}
	svc := NewDecisionService(WithArbiter(stub), WithPromiseEvents(col), WithTableStatus(okTables{}))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := svc.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), Session: "sess-f", RequestId: "req-f", MustFetch: true,
	}); err != nil {
		t.Fatalf("query: %v", err)
	}
	evs := col.snapshot()
	if len(evs) != 1 || evs[0].Reason != promise.ReasonFormNotRetrievable {
		t.Fatalf("events = %+v, want one form_not_retrievable", evs)
	}

	// 仲裁改输出取回，表失稳触发退回覆盖为重算：must_fetch 违约原因记表缺失退回。
	stub.set(api.DecisionAction_DECISION_ACTION_RETRIEVE)
	svc2 := NewDecisionService(
		WithArbiter(stub), WithPromiseEvents(col),
		WithFallback(fallback.New(fallback.Config{}, fallback.WithTables(unhealthyTables{}))),
		WithTableStatus(unhealthyTables{}),
	)
	if _, err := svc2.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), Session: "sess-t", RequestId: "req-t", MustFetch: true,
	}); err != nil {
		t.Fatalf("fallback query: %v", err)
	}
	evs = col.snapshot()
	if len(evs) != 2 || evs[1].Reason != promise.ReasonTableMissing {
		t.Fatalf("events = %+v, want second table_missing", evs)
	}
	if evs[1].SessionID != "sess-t" || evs[1].RequestID != "req-t" {
		t.Errorf("second event = %+v, want sess-t/req-t", evs[1])
	}
}

// entrySnapshotSource 是进入时快照源桩（D186）：版本号可切换，模拟表持有 Provider
// 换引用前后两次进入快照。
type entrySnapshotSource struct {
	mu      sync.Mutex
	version string
}

func (s *entrySnapshotSource) Snapshot() costtable.Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return costtable.Snapshot{Version: s.version}
}

// TestTableVersionFromEntrySnapshotSameOrigin 覆盖决策记录行与违约事件的表版
// 本同源口径（D187）：进入时取一次快照版本，同一条决策的记录行与违约事件用
// 同一值；换引用后下一条决策按新版本取。
func TestTableVersionFromEntrySnapshotSameOrigin(t *testing.T) {
	stub := &actionStubArbiter{action: api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE}
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	col := &promiseCollector{}
	src := &entrySnapshotSource{version: "t-entry"}
	svc := NewDecisionService(
		WithArbiter(stub), WithRecorder(rec), WithPromiseEvents(col),
		WithTableStatus(okTables{}), WithCostTable(src),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 进入时快照 t-entry：must_fetch 不可取回记违约，记录行与违约事件表版本
	// 同源取该值（D187）。
	if _, err := svc.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), Session: "sess-es", RequestId: "req-es", MustFetch: true,
	}); err != nil {
		t.Fatalf("query: %v", err)
	}
	recRow, ok := rec.Lookup("req-es")
	if !ok || recRow.TableVersion != "t-entry" {
		t.Fatalf("record table_version = (%q, %v), want t-entry（D187）", recRow.TableVersion, ok)
	}
	evs := col.snapshot()
	if len(evs) != 1 || evs[0].TableVersion != "t-entry" {
		t.Fatalf("promise events = %+v, want one with table_version t-entry（D187）", evs)
	}

	// 换引用后下一条决策：进入时快照取新版本，换引用只影响后续决策（D187）。
	src.mu.Lock()
	src.version = "t-after"
	src.mu.Unlock()
	if _, err := svc.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), Session: "sess-es", RequestId: "req-es2", MustFetch: true,
	}); err != nil {
		t.Fatalf("query after swap: %v", err)
	}
	recRow, ok = rec.Lookup("req-es2")
	if !ok || recRow.TableVersion != "t-after" {
		t.Fatalf("record table_version after swap = (%q, %v), want t-after（D187）", recRow.TableVersion, ok)
	}
	evs = col.snapshot()
	if len(evs) != 2 || evs[1].TableVersion != "t-after" {
		t.Fatalf("promise events after swap = %+v, want second with table_version t-after（D187）", evs)
	}
}

// TestPromiseMissedOnReportFailed 覆盖回填失败触发违约（D126）：must_fetch 请求
// 回填成败为失败即违约，原因记存储不可达，会话与表版本从记录行取回；非 must_fetch
// 请求不触发；清单写失败打点不回错。
func TestPromiseMissedOnReportFailed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	if err := rec.Add(record.Record{
		Session: "sess-r", RequestID: "req-r", MustFetch: true, TableVersion: "t-2026",
		Action: record.ActionRetrieve, Source: record.SourceArbiter,
	}); err != nil {
		t.Fatalf("add: %v", err)
	}
	if err := rec.Add(record.Record{Session: "sess-n", RequestID: "req-n", Action: record.ActionRetrieve}); err != nil {
		t.Fatalf("add non-must_fetch: %v", err)
	}
	col := &promiseCollector{}
	client, _ := startDecision(t, WithRecorder(rec), WithPromiseEvents(col))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := client.ReportCompletion(ctx, &api.ReportCompletionRequest{
		RequestId: "req-r", CompletedMs: 5000, TtftMs: 300, FetchOk: false,
		FetchStatus: api.FetchStatus_FETCH_STATUS_FAILED,
	}); err != nil {
		t.Fatalf("report failed: %v", err)
	}
	evs := col.snapshot()
	if len(evs) != 1 {
		t.Fatalf("events = %d, want 1", len(evs))
	}
	e := evs[0]
	if e.Reason != promise.ReasonStorageUnreachable || e.SessionID != "sess-r" || e.RequestID != "req-r" {
		t.Errorf("event = %+v, want storage_unreachable for sess-r/req-r", e)
	}
	if e.TableVersion != "t-2026" {
		t.Errorf("table_version = %q, want t-2026 from record row", e.TableVersion)
	}

	// 非 must_fetch 请求回填失败不触发（D126）。
	if _, err := client.ReportCompletion(ctx, &api.ReportCompletionRequest{
		RequestId: "req-n", CompletedMs: 6000, FetchOk: false,
		FetchStatus: api.FetchStatus_FETCH_STATUS_FAILED,
	}); err != nil {
		t.Fatalf("report failed non-must_fetch: %v", err)
	}
	if len(col.snapshot()) != 1 {
		t.Errorf("events = %d after non-must_fetch report, want still 1", len(col.snapshot()))
	}
}

// TestPromiseMissedOnReportFailureKindMapping 覆盖回填失败细分到违约原因的映射
// （D128）：期限错过细分落期限错过，装配前置失败、worker 回执失败、其他与未携
// 带细分按 D126 既定口径落存储不可达。
func TestPromiseMissedOnReportFailureKindMapping(t *testing.T) {
	cases := []struct {
		kind api.FetchFailureKind
		want string
	}{
		{api.FetchFailureKind_FETCH_FAILURE_KIND_DEADLINE_MISSED, promise.ReasonDeadlineMissed},
		{api.FetchFailureKind_FETCH_FAILURE_KIND_BINDING_FAILED, promise.ReasonStorageUnreachable},
		{api.FetchFailureKind_FETCH_FAILURE_KIND_WORKER_REPORT_FAILED, promise.ReasonStorageUnreachable},
		{api.FetchFailureKind_FETCH_FAILURE_KIND_OTHER, promise.ReasonStorageUnreachable},
		{api.FetchFailureKind_FETCH_FAILURE_KIND_UNSPECIFIED, promise.ReasonStorageUnreachable},
	}
	for _, tc := range cases {
		path := filepath.Join(t.TempDir(), "decision.jsonl")
		rec, err := record.Open(path)
		if err != nil {
			t.Fatalf("open recorder: %v", err)
		}
		if err := rec.Add(record.Record{
			Session: "sess-k", RequestID: "req-k", MustFetch: true,
			Action: record.ActionRetrieve, Source: record.SourceArbiter,
		}); err != nil {
			t.Fatalf("add: %v", err)
		}
		col := &promiseCollector{}
		client, _ := startDecision(t, WithRecorder(rec), WithPromiseEvents(col))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if _, err := client.ReportCompletion(ctx, &api.ReportCompletionRequest{
			RequestId: "req-k", CompletedMs: 5000, FetchOk: false,
			FetchStatus:      api.FetchStatus_FETCH_STATUS_FAILED,
			FetchFailureKind: tc.kind,
		}); err != nil {
			t.Fatalf("report kind %v: %v", tc.kind, err)
		}
		evs := col.snapshot()
		if len(evs) != 1 || evs[0].Reason != tc.want {
			t.Errorf("kind %v: events = %+v, want reason %q", tc.kind, evs, tc.want)
		}
		cancel()
	}
}

// TestReportCompletionRejectsInvalidFailureKind 覆盖细分校验（D128）：未知细分
// 值与成败非失败时携带细分按 InvalidArgument 拒绝，合法失败细分不拒绝。
func TestReportCompletionRejectsInvalidFailureKind(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	if err := rec.Add(record.Record{RequestID: "req-1", Action: record.ActionRetrieve}); err != nil {
		t.Fatalf("add: %v", err)
	}
	client, _ := startDecision(t, WithRecorder(rec))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 细分未知值非法拒绝（D128 校验口径与 fetch_status 一致）。
	if _, err := client.ReportCompletion(ctx, &api.ReportCompletionRequest{
		RequestId: "req-1", CompletedMs: 5000, FetchOk: false,
		FetchStatus:      api.FetchStatus_FETCH_STATUS_FAILED,
		FetchFailureKind: api.FetchFailureKind(9),
	}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("unknown kind: code = %v, want InvalidArgument", status.Code(err))
	}
	// 成败非失败时携带细分非法拒绝（D128 成功路径不携带）。
	if _, err := client.ReportCompletion(ctx, &api.ReportCompletionRequest{
		RequestId: "req-1", CompletedMs: 5000, FetchOk: true,
		FetchStatus:      api.FetchStatus_FETCH_STATUS_SUCCESS,
		FetchFailureKind: api.FetchFailureKind_FETCH_FAILURE_KIND_DEADLINE_MISSED,
	}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("kind on success: code = %v, want InvalidArgument", status.Code(err))
	}
	// 成败未携带时携带细分同样拒绝（旧口径报文不含细分）。
	if _, err := client.ReportCompletion(ctx, &api.ReportCompletionRequest{
		RequestId: "req-1", CompletedMs: 5000, FetchOk: false,
		FetchFailureKind: api.FetchFailureKind_FETCH_FAILURE_KIND_OTHER,
	}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("kind without status: code = %v, want InvalidArgument", status.Code(err))
	}
	// 失败携带合法细分照常接收（D128）。
	if _, err := client.ReportCompletion(ctx, &api.ReportCompletionRequest{
		RequestId: "req-1", CompletedMs: 5000, FetchOk: false,
		FetchStatus:      api.FetchStatus_FETCH_STATUS_FAILED,
		FetchFailureKind: api.FetchFailureKind_FETCH_FAILURE_KIND_BINDING_FAILED,
	}); err != nil {
		t.Errorf("valid kind on failed: %v", err)
	}
}

// TestFetchStatusBackfillRoundTrip 覆盖成败字段回填贯通（D85）：回填失败写
// fetch_status=failed 且 completed_ms 为终态时刻语义，回填未携带时字段保持空值。
func TestFetchStatusBackfillRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	if err := rec.Add(record.Record{RequestID: "req-1", Action: record.ActionRetrieve}); err != nil {
		t.Fatalf("add: %v", err)
	}
	if err := rec.Add(record.Record{RequestID: "req-2", Action: record.ActionRetrieve}); err != nil {
		t.Fatalf("add: %v", err)
	}
	client, _ := startDecision(t, WithRecorder(rec))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := client.ReportCompletion(ctx, &api.ReportCompletionRequest{
		RequestId: "req-1", CompletedMs: 7000, TtftMs: 0, FetchOk: false,
		FetchStatus: api.FetchStatus_FETCH_STATUS_FAILED,
	}); err != nil {
		t.Fatalf("report failed: %v", err)
	}
	if _, err := client.ReportCompletion(ctx, &api.ReportCompletionRequest{
		RequestId: "req-2", CompletedMs: 8000, TtftMs: 100, FetchOk: true,
	}); err != nil {
		t.Fatalf("report without status: %v", err)
	}
	recs := readRecordLines(t, path)
	if len(recs) != 2 {
		t.Fatalf("records = %d, want 2", len(recs))
	}
	if recs[0].FetchStatus == nil || *recs[0].FetchStatus != record.FetchStatusFailed {
		t.Errorf("fetch_status = %v, want %q", recs[0].FetchStatus, record.FetchStatusFailed)
	}
	if recs[0].CompletedMs == nil || *recs[0].CompletedMs != 7000 {
		t.Errorf("completed_ms = %v, want 7000 terminal time", recs[0].CompletedMs)
	}
	if recs[1].FetchStatus != nil {
		t.Errorf("fetch_status = %v, want nil when not carried", recs[1].FetchStatus)
	}
	if recs[1].FetchOk == nil || !*recs[1].FetchOk {
		t.Errorf("fetch_ok = %v, want true by old contract", recs[1].FetchOk)
	}
}

// --------------------------------------------------------------- 旁路块枚举（D125）

// enumTables 是旁路枚举桩用的表值（D27、D125）：只有登记在 rows 里的路径行
// 返回带宽与固定开销，其余路径缺行，供构造候选缺行算例。
type enumTables struct{ rows map[arbitrate.Path]bool }

func (t enumTables) FetchPath(p arbitrate.Path) (float64, float64, bool) {
	if !t.rows[p] {
		return 0, 0, false
	}
	return 5e8, 2e-4, true
}

func (enumTables) FetchMinBlock(arbitrate.Path) (int64, float64, bool) { return 0, 0, false }

func (enumTables) ForwardDiscount(int, int) float64 { return 0.8 }
func (enumTables) TokenTime(int64) float64          { return 2e-6 }
func (enumTables) BackwardBoost(int, int) float64   { return 1.5 }
func (enumTables) HysteresisBand() float64          { return 0.8 }

// enumArbiter 模拟装配层的仲裁适配（D67、D125）：正常仲裁与旁路枚举共用同一
// 块定位（locate）与同一 arbitrate.Arbiter 实例；正常路径调 arbitrate.Decide
// 做迟滞比较，旁路路径调 arbitrate.EnumerateRetrieve 跳过比较，输出均经
// FromArbitration 转响应。记录 Decide 调用次数供旁路跳算术断言。前缀链按请求
// 三段键转成索引键（D312），与命中块同口径。
type enumArbiter struct {
	a           *arbitrate.Arbiter
	formChunked bool
	blocks      []arbitrate.HitBlock

	mu      sync.Mutex
	decides int
}

func newEnumArbiter(rows ...arbitrate.Path) *enumArbiter {
	m := map[arbitrate.Path]bool{}
	for _, p := range rows {
		m[p] = true
	}
	return &enumArbiter{a: arbitrate.New(enumTables{rows: m})}
}

func (e *enumArbiter) locate(req *api.DecisionQueryRequest) arbitrate.Input {
	in := arbitrate.Input{
		Blocks:        e.blocks,
		Snapshot:      SnapshotFromRequest(req),
		FormChunked:   e.formChunked,
		BytesPerToken: 64,
		ReplicaID:     req.GetReplicaId(),
	}
	for _, raw := range req.GetBlockKeys() {
		key, reason := index.ParseKey(raw)
		if reason != "" {
			continue
		}
		in.PrefixKeys = append(in.PrefixKeys, key)
	}
	return in
}

func (e *enumArbiter) Decide(_ context.Context, req *api.DecisionQueryRequest) *api.DecisionQueryResponse {
	e.mu.Lock()
	e.decides++
	e.mu.Unlock()
	return FromArbitration(e.a.Decide(e.locate(req)))
}

func (e *enumArbiter) EnumerateRetrieve(_ context.Context, req *api.DecisionQueryRequest) (*api.DecisionQueryResponse, bool) {
	d, ok := e.a.EnumerateRetrieve(e.locate(req))
	if !ok {
		return nil, false
	}
	return FromArbitration(d), true
}

func (e *enumArbiter) decideCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.decides
}

// groupsShape 把响应块列表压成（层位, 节点, 块哈希序）序列供形状对比（D68）：
// 哈希序以逗号连接保序成串，保持各元素可比较。
func groupsShape(resp *api.DecisionQueryResponse) [][3]string {
	var shape [][3]string
	for _, lb := range resp.GetLayerBlocks() {
		hashes := make([]string, 0, len(lb.GetBlocks()))
		for _, e := range lb.GetBlocks() {
			hashes = append(hashes, e.GetBlockHash())
		}
		shape = append(shape, [3]string{lb.GetLayer().String(), lb.GetBlocks()[0].GetNodeId(), strings.Join(hashes, ",")})
	}
	return shape
}

// TestForceActionBypassRetrieveEnumeratesBlocks 覆盖旁路强制取回的块枚举（D125）：
// 注入同一形态数据时旁路响应与正常仲裁输出的块列表形状逐组一致，块期限同请求
// 同值；仲裁的迟滞比较未被调用；决策记录来源标 bypass、层位随块列表正常记录；
// 枚举成功不构成违约。
func TestForceActionBypassRetrieveEnumeratesBlocks(t *testing.T) {
	ab := newEnumArbiter(arbitrate.PathNVMeDirect)
	ab.formChunked = true
	ab.blocks = []arbitrate.HitBlock{
		{Key: testKey("hash-a"), Bytes: 1e6, Replicas: []arbitrate.Replica{{Layer: arbitrate.PathNVMeDirect, Node: "node-a"}}},
		{Key: testKey("hash-b"), Bytes: 1e6, Replicas: []arbitrate.Replica{{Layer: arbitrate.PathNVMeDirect, Node: "node-b"}}},
	}
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	col := &promiseCollector{}
	client, _ := startDecision(t,
		WithArbiter(ab), WithRecorder(rec), WithPromiseEvents(col), WithTableStatus(okTables{}),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req := &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a", "hash-b"}, BlockKeys: keysFor([]string{"hash-a", "hash-b"}),
		Session:       "sess-e",
		QueueLength:   2,
		LastAvgStepMs: 50,
	}

	// 正常仲裁先跑一次取其块列表形状作基准（算例取回账远小于重算账，输出取回）。
	normal, err := client.QueryDecision(ctx, req)
	if err != nil {
		t.Fatalf("normal query: %v", err)
	}
	if normal.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("normal action = %v, want retrieve baseline", normal.GetAction())
	}

	// 旁路强制取回：同一形态数据下块列表形状与正常仲裁一致。
	resp, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a", "hash-b"}, BlockKeys: keysFor([]string{"hash-a", "hash-b"}),
		Session:       "sess-e",
		RequestId:     "req-e",
		QueueLength:   2,
		LastAvgStepMs: 50,
		ForceAction:   api.ForceAction_FORCE_ACTION_RETRIEVE,
	})
	if err != nil {
		t.Fatalf("bypass query: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v, want forced retrieve with blocks", resp.GetAction())
	}
	if got, want := groupsShape(resp), groupsShape(normal); len(got) != len(want) {
		t.Fatalf("groups = %+v, want shape %+v", got, want)
	} else {
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("group %d = %+v, want %+v", i, got[i], want[i])
			}
		}
	}
	// 同请求各块期限同值（D56），且为正数绝对时刻（R54）。
	for _, lb := range resp.GetLayerBlocks() {
		first := lb.GetBlocks()[0].GetDeadlineMs()
		if first <= 0 {
			t.Errorf("deadline = %d, want positive monotonic ms", first)
		}
		for _, e := range lb.GetBlocks() {
			if e.GetDeadlineMs() != first || e.GetNodeId() != lb.GetBlocks()[0].GetNodeId() {
				t.Errorf("block entry = %+v, want same deadline and node as group", e)
			}
		}
	}
	if ab.decideCount() != 1 { // 仅正常查询一次，旁路未进迟滞比较
		t.Errorf("arbiter Decide calls = %d, want 1", ab.decideCount())
	}
	if len(col.snapshot()) != 0 {
		t.Errorf("promise events = %+v, want none on successful enumeration", col.snapshot())
	}

	// 决策记录：旁路行来源标 bypass、动作取回、层位随块列表记 local（D84、D125）。
	recs := readRecordLines(t, path)
	if len(recs) != 2 {
		t.Fatalf("record lines = %d, want 2", len(recs))
	}
	if recs[0].Source != record.SourceArbiter || recs[0].Action != record.ActionRetrieve {
		t.Errorf("normal record = %+v, want arbiter source with retrieve", recs[0])
	}
	if recs[1].Source != record.SourceBypass || recs[1].Action != record.ActionRetrieve ||
		recs[1].Layer != "local" || recs[1].RequestID != "req-e" {
		t.Errorf("bypass record = %+v, want bypass source with retrieve and local layer", recs[1])
	}
}

// TestForceActionBypassRetrieveMissedFallsBackRecompute 覆盖旁路枚举判不可取回
// 的退回语义（D125、D126）：形态不支持分块取回或候选路径全部缺行时不制造空块
// 列表响应，输出重算并按 bypass 注入记违约（优先于表缺失原因），决策记录来源
// 标 bypass、动作记重算。
func TestForceActionBypassRetrieveMissedFallsBackRecompute(t *testing.T) {
	col := &promiseCollector{}
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	// 形态不支持分块取回（D70）：旁路枚举直接判不可取回。
	ab := newEnumArbiter(arbitrate.PathNVMeDirect)
	ab.blocks = []arbitrate.HitBlock{
		{Key: testKey("hash-a"), Bytes: 1e6, Replicas: []arbitrate.Replica{{Layer: arbitrate.PathNVMeDirect, Node: "node-a"}}},
	}
	svc := NewDecisionService(
		WithArbiter(ab), WithRecorder(rec), WithPromiseEvents(col),
		WithTokensPerBlock(64), WithTableStatus(okTables{}),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := svc.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
		Session:     "sess-m",
		RequestId:   "req-m",
		MustFetch:   true,
		ForceAction: api.ForceAction_FORCE_ACTION_RETRIEVE,
	})
	if err != nil {
		t.Fatalf("bypass query: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE || len(resp.GetLayerBlocks()) != 0 {
		t.Fatalf("response = %+v, want recompute without block list", resp)
	}
	evs := col.snapshot()
	if len(evs) != 1 || evs[0].Reason != promise.ReasonBypassInject {
		t.Fatalf("events = %+v, want one bypass_inject", evs)
	}
	if evs[0].RecomputeTokens != 64 { // 命中段 1 块乘单块 64 token（D126 折算）
		t.Errorf("recompute_tokens = %d, want 64", evs[0].RecomputeTokens)
	}

	// 候选路径全部缺行（D92）：旁路枚举同样判不可取回并退回重算。
	ab2 := newEnumArbiter() // 无任何路径行
	ab2.formChunked = true
	ab2.blocks = ab.blocks
	svc2 := NewDecisionService(
		WithArbiter(ab2), WithPromiseEvents(col),
		WithFallback(fallback.New(fallback.Config{}, fallback.WithTables(unhealthyTables{}))),
		WithTableStatus(unhealthyTables{}),
	)
	if _, err := svc2.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
		Session:     "sess-m",
		RequestId:   "req-m2",
		MustFetch:   true,
		ForceAction: api.ForceAction_FORCE_ACTION_RETRIEVE,
	}); err != nil {
		t.Fatalf("bypass query missing rows: %v", err)
	}
	evs = col.snapshot()
	if len(evs) != 2 || evs[1].Reason != promise.ReasonBypassInject {
		t.Fatalf("events = %+v, want second bypass_inject ahead of table_missing", evs)
	}

	// 决策记录：旁路退回重算行来源标 bypass、动作记重算（D84、D125）。
	recs := readRecordLines(t, path)
	if len(recs) != 1 {
		t.Fatalf("record lines = %d, want 1", len(recs))
	}
	if recs[0].Source != record.SourceBypass || recs[0].Action != record.ActionRecompute {
		t.Errorf("bypass record = %+v, want bypass source with recompute", recs[0])
	}
}

// TestForceActionBypassRetrieveCoveredByFallback 覆盖旁路枚举成功但退回窗口覆盖
// 为重算（D125、D74）：覆盖后响应无块列表，must_fetch 违约记表缺失退回（枚举
// 成功不构成 bypass 注入，D126 三触发口径），决策记录动作记重算、来源标 bypass。
func TestForceActionBypassRetrieveCoveredByFallback(t *testing.T) {
	ab := newEnumArbiter(arbitrate.PathNVMeDirect)
	ab.formChunked = true
	ab.blocks = []arbitrate.HitBlock{
		{Key: testKey("hash-a"), Bytes: 1e6, Replicas: []arbitrate.Replica{{Layer: arbitrate.PathNVMeDirect, Node: "node-a"}}},
	}
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	col := &promiseCollector{}
	svc := NewDecisionService(
		WithArbiter(ab), WithRecorder(rec), WithPromiseEvents(col),
		WithFallback(fallback.New(fallback.Config{}, fallback.WithTables(unhealthyTables{}))),
		WithTableStatus(unhealthyTables{}),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := svc.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
		Session:     "sess-c",
		RequestId:   "req-c",
		MustFetch:   true,
		ForceAction: api.ForceAction_FORCE_ACTION_RETRIEVE,
	})
	if err != nil {
		t.Fatalf("bypass query: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE || len(resp.GetLayerBlocks()) != 0 {
		t.Fatalf("response = %+v, want fallback-covered recompute without blocks", resp)
	}
	evs := col.snapshot()
	if len(evs) != 1 || evs[0].Reason != promise.ReasonTableMissing {
		t.Fatalf("events = %+v, want table_missing on covered bypass retrieve", evs)
	}
	recs := readRecordLines(t, path)
	if len(recs) != 1 {
		t.Fatalf("record lines = %d, want 1", len(recs))
	}
	if recs[0].Source != record.SourceBypass || recs[0].Action != record.ActionRecompute {
		t.Errorf("bypass record = %+v, want bypass source with recompute", recs[0])
	}
}

// TestForceRetrieveWithRealArbiterServiceEnumeratesBlocks 覆盖生产仲裁装配
// （ArbiterService）的旁路枚举出口贯通（D125）：force retrieve 且索引命中时
// QueryDecision 输出取回且块列表非空，块定位与正常仲裁共用同一索引查找口径；
// 索引无命中时枚举不可行，退化输出重算、无块列表且原因留空（D125 退回重算语义，
// 与正常仲裁全未登记输出重算的现状口径一致）。决策记录两行来源均标 bypass。
func TestForceRetrieveWithRealArbiterServiceEnumeratesBlocks(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKey("hash-a"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	ix.Insert("node-1", testKey("hash-b"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 64, Length: 64})
	ab := newArbiterServiceWith(t, ix)
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	client, _ := startDecision(t, WithArbiter(ab), WithRecorder(rec))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a", "hash-b"}, BlockKeys: keysFor([]string{"hash-a", "hash-b"}),
		Session:     "sess-real",
		RequestId:   "req-real",
		ForceAction: api.ForceAction_FORCE_ACTION_RETRIEVE,
	})
	if err != nil {
		t.Fatalf("bypass query: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v reason %q, want retrieve with blocks", resp.GetAction(), resp.GetReason())
	}
	blocks := 0
	for _, lb := range resp.GetLayerBlocks() {
		first := lb.GetBlocks()[0].GetDeadlineMs()
		if first <= 0 {
			t.Errorf("deadline = %d, want positive monotonic ms", first)
		}
		for _, e := range lb.GetBlocks() {
			if e.GetBlockHash() != testHash("hash-a") && e.GetBlockHash() != testHash("hash-b") {
				t.Errorf("block hash = %q, want located prefix hash", e.GetBlockHash())
			}
			if e.GetBlockKey().GetLayoutId() != testLayout || e.GetBlockKey().GetBlockHash() != e.GetBlockHash() {
				t.Errorf("block key = %v, want three-segment key aligned with block hash", e.GetBlockKey())
			}
			blocks++
		}
	}
	if blocks != 2 {
		t.Fatalf("blocks = %d, want 2 located entries", blocks)
	}

	// 索引无命中：退化输出重算、无块列表、原因留空（bypass 枚举不可行退回语义）。
	resp2, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-x"}, BlockKeys: keysFor([]string{"hash-x"}),
		Session:     "sess-real",
		RequestId:   "req-real-miss",
		ForceAction: api.ForceAction_FORCE_ACTION_RETRIEVE,
	})
	if err != nil {
		t.Fatalf("bypass query missed: %v", err)
	}
	if resp2.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE ||
		len(resp2.GetLayerBlocks()) != 0 || resp2.GetReason() != "" {
		t.Fatalf("missed response = %+v, want recompute without blocks and empty reason", resp2)
	}

	// 决策记录：命中行动作取回、层位记 local；未命中行动作重算；来源均标 bypass。
	recs := readRecordLines(t, path)
	if len(recs) != 2 {
		t.Fatalf("record lines = %d, want 2", len(recs))
	}
	if recs[0].Source != record.SourceBypass || recs[0].Action != record.ActionRetrieve || recs[0].Layer != "local" {
		t.Errorf("hit record = %+v, want bypass source with retrieve and local layer", recs[0])
	}
	if recs[1].Source != record.SourceBypass || recs[1].Action != record.ActionRecompute {
		t.Errorf("missed record = %+v, want bypass source with recompute", recs[1])
	}
}

// ---- 保留查询（D129、D76） ----

// TestQueryRetentionRejectsInvalidRequest 覆盖保留查询请求校验（D129）：会话
// 缺失、块清单为空与近层占用越界按 InvalidArgument 拒绝。
func TestQueryRetentionRejectsInvalidRequest(t *testing.T) {
	client, _ := startDecision(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, tc := range []struct {
		name string
		req  *api.RetentionQueryRequest
	}{
		{"no session", &api.RetentionQueryRequest{BlockHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"})}},
		{"no blocks", &api.RetentionQueryRequest{Session: "sess-r"}},
		{"negative usage", &api.RetentionQueryRequest{Session: "sess-r", BlockHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), NearUsage: -0.1}},
		{"usage above one", &api.RetentionQueryRequest{Session: "sess-r", BlockHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), NearUsage: 1.1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.QueryRetention(ctx, tc.req)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("err = %v, want InvalidArgument", err)
			}
		})
	}
}

// TestQueryRetentionDecidesPerBlock 覆盖保留查询逐块判据贯通（D129、D76）：
// 逐块条目与请求块序一致，块哈希与会话透传判据输入，请求携带的近层占用进
// 判据（D76），动作、置信档与层位按决策输出映射。
func TestQueryRetentionDecidesPerBlock(t *testing.T) {
	var gotUsage float64
	decide := func(_ context.Context, req retention.Request, _ retention.IntervalStats, usage float64) (retention.Decision, error) {
		gotUsage = usage
		return retention.Decision{
			Session:    req.Session,
			Key:        req.Key,
			Action:     retention.ActionDrop,
			Confidence: retention.ConfidenceHigh,
		}, nil
	}
	tracker := retention.NewTracker(nil)
	svc := NewDecisionService(WithRetention(retention.NewDecider(retention.Options{
		Tracker: tracker,
		Decide:  decide,
	})))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := svc.QueryRetention(ctx, &api.RetentionQueryRequest{
		Session:     "sess-r",
		BlockHashes: []string{"hash-a", "hash-b"}, BlockKeys: keysFor([]string{"hash-a", "hash-b"}),
		NearUsage: 0.75,
	})
	if err != nil {
		t.Fatalf("retention query: %v", err)
	}
	if gotUsage != 0.75 {
		t.Errorf("usage passed to decider = %v, want 0.75", gotUsage)
	}
	if len(resp.GetDirectives()) != 2 {
		t.Fatalf("directives = %d, want 2", len(resp.GetDirectives()))
	}
	for i, want := range []string{"hash-a", "hash-b"} {
		d := resp.GetDirectives()[i]
		if d.GetBlockHash() != testHash(want) {
			t.Errorf("directive[%d] hash = %s, want %s", i, d.GetBlockHash(), want)
		}
		if d.GetBlockKey().GetLayoutId() != testLayout || d.GetBlockKey().GetBlockHash() != d.GetBlockHash() {
			t.Errorf("directive[%d] block key = %v, want three-segment key aligned with block hash", i, d.GetBlockKey())
		}
		if d.GetAction() != api.RetentionAction_RETENTION_ACTION_DROP {
			t.Errorf("directive[%d] action = %v, want drop", i, d.GetAction())
		}
		if d.GetConfidence() != api.RetentionConfidence_RETENTION_CONFIDENCE_HIGH {
			t.Errorf("directive[%d] confidence = %v, want high", i, d.GetConfidence())
		}
		if d.GetLayer() != storageapi.BlockLayer_BLOCK_LAYER_UNSPECIFIED {
			t.Errorf("directive[%d] layer = %v, want unspecified for drop", i, d.GetLayer())
		}
	}
}

// TestQueryRetentionSinkOnFailure 覆盖保留决策调用失败逐块沉远层（D129、D79）：
// 决策函数返回错误时全部条目输出沉远层、低档与远层位。
func TestQueryRetentionSinkOnFailure(t *testing.T) {
	decide := func(_ context.Context, req retention.Request, _ retention.IntervalStats, _ float64) (retention.Decision, error) {
		return retention.Decision{}, errors.New("decide boom")
	}
	svc := NewDecisionService(WithRetention(retention.NewDecider(retention.Options{Decide: decide})))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := svc.QueryRetention(ctx, &api.RetentionQueryRequest{
		Session:     "sess-r",
		BlockHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
	})
	if err != nil {
		t.Fatalf("retention query: %v", err)
	}
	if len(resp.GetDirectives()) != 1 {
		t.Fatalf("directives = %d, want 1", len(resp.GetDirectives()))
	}
	d := resp.GetDirectives()[0]
	if d.GetAction() != api.RetentionAction_RETENTION_ACTION_SINK_REMOTE {
		t.Errorf("action = %v, want sink_remote", d.GetAction())
	}
	if d.GetConfidence() != api.RetentionConfidence_RETENTION_CONFIDENCE_LOW {
		t.Errorf("confidence = %v, want low", d.GetConfidence())
	}
	if d.GetLayer() != storageapi.BlockLayer_BLOCK_LAYER_REMOTE {
		t.Errorf("layer = %v, want remote", d.GetLayer())
	}
}

// TestQueryRetentionWritesEvictEvents 覆盖驱逐事件表记账（D129、D86）：逐出的
// 保留动作、层级与置信档连同会话与块哈希落 evict 行。
func TestQueryRetentionWritesEvictEvents(t *testing.T) {
	path := filepath.Join(t.TempDir(), "evict.jsonl")
	svc := NewDecisionService(WithRetentionEvents(retention.NewFileWriter(path)))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := svc.QueryRetention(ctx, &api.RetentionQueryRequest{
		Session:     "sess-r",
		BlockHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
	}); err != nil {
		t.Fatalf("retention query: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read evict table: %v", err)
	}
	var e retention.Event
	if err := json.Unmarshal(raw, &e); err != nil {
		t.Fatalf("unmarshal evict row: %v", err)
	}
	if e.Kind != retention.KindRetention || e.SessionID != "sess-r" || e.BlockHash != testHash("hash-a") || e.LayoutID != testLayout {
		t.Errorf("event = %+v, want retention row for sess-r/hash-a with three-segment key", e)
	}
	if e.Action != retention.ActionSink.String() || e.Layer != retention.LayerRemote || e.Confidence != retention.ConfidenceLow.String() {
		t.Errorf("event = %+v, want sink/remote/low defaults", e)
	}
	if e.TimestampMs <= 0 {
		t.Errorf("timestamp_ms = %d, want positive", e.TimestampMs)
	}
}

// TestQueryDecisionAccumulatesRetentionSamples 覆盖决策查询处理的间隔样本累计
// （D129、D77）：请求到达即再活跃信号（D76），样本不足低档沉远层，样本足且
// 分布窄高档留近层，两侧共用同一组样本。
func TestQueryDecisionAccumulatesRetentionSamples(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tick := 0
	tracker := retention.NewTracker(func() time.Time {
		tick++
		return base.Add(time.Duration(tick) * 10 * time.Millisecond)
	})
	svc := NewDecisionService(WithRetentionTracker(tracker), WithArbiter(placeholderArbiter{}))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 0; i < 3; i++ {
		if _, err := svc.QueryDecision(ctx, &api.DecisionQueryRequest{
			PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
			Session: "sess-s",
		}); err != nil {
			t.Fatalf("decision query %d: %v", i, err)
		}
	}
	// 三次到达只有两个间隔样本，分布不足判低档，块沉远层（D77、D78）。
	resp, err := svc.QueryRetention(ctx, &api.RetentionQueryRequest{
		Session:     "sess-s",
		BlockHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
		NearUsage: 0.5,
	})
	if err != nil {
		t.Fatalf("retention query: %v", err)
	}
	if resp.GetDirectives()[0].GetConfidence() != api.RetentionConfidence_RETENTION_CONFIDENCE_LOW {
		t.Fatalf("confidence = %v, want low with insufficient samples", resp.GetDirectives()[0].GetConfidence())
	}
	// 第四次到达补足第三个样本，间隔恒定分布窄，高档留近层（D77、D78）。
	if _, err := svc.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
		Session: "sess-s",
	}); err != nil {
		t.Fatalf("decision query 4: %v", err)
	}
	resp, err = svc.QueryRetention(ctx, &api.RetentionQueryRequest{
		Session:     "sess-s",
		BlockHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
		NearUsage: 0.5,
	})
	if err != nil {
		t.Fatalf("retention query 2: %v", err)
	}
	d := resp.GetDirectives()[0]
	if d.GetConfidence() != api.RetentionConfidence_RETENTION_CONFIDENCE_HIGH ||
		d.GetAction() != api.RetentionAction_RETENTION_ACTION_KEEP_LOCAL ||
		d.GetLayer() != storageapi.BlockLayer_BLOCK_LAYER_LOCAL {
		t.Errorf("directive = %v, want high confidence keep local", d)
	}
}

// TestQueryDecisionRecordHitsAndCosts 覆盖决策记录行的命中与账值口径（D67、D84）：
// hit_depth 记进账的命中块数（登记哈希与请求链的交集，未登记哈希不进账，D89），
// 两笔账取当次仲裁随响应返回的值，不经全局最近值，并发决策下记录行不串号。
// 手算：2 块 × 64 字节，retrieve = 2 × 2e-4 + 128 ÷ 4e8；recompute = 16 token ×
// 1e-3 × 1.5。
func TestQueryDecisionRecordHitsAndCosts(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKey("hash-a"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	ix.Insert("node-1", testKey("hash-b"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 64, Length: 64})
	ab := newArbiterServiceWith(t, ix)
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	client, _ := startDecision(t, WithArbiter(ab), WithRecorder(rec))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{
		RequestId:    "req-hit",
		PrefixHashes: []string{"hash-a", "hash-miss", "hash-b"}, BlockKeys: keysFor([]string{"hash-a", "hash-miss", "hash-b"}),
	})
	if err != nil {
		t.Fatalf("query decision: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v reason %q, want retrieve", resp.GetAction(), resp.GetReason())
	}
	got, ok := rec.Lookup("req-hit")
	if !ok {
		t.Fatalf("record req-hit missing")
	}
	if got.HitDepth != 2 {
		t.Errorf("hit_depth = %d, want 2（命中块数，不是请求全长 3）", got.HitDepth)
	}
	wantRetrieve := 2*2e-4 + 128.0/4e8
	if math.Abs(got.RetrieveSec-wantRetrieve) > 1e-12 {
		t.Errorf("record retrieve = %v, want %v", got.RetrieveSec, wantRetrieve)
	}
	wantRecompute := 2.0 * 8 * 1e-3 * 1.5
	if math.Abs(got.RecomputeSec-wantRecompute) > 1e-12 {
		t.Errorf("record recompute = %v, want %v", got.RecomputeSec, wantRecompute)
	}
}

// rdmaRowTables 是 RDMA 装配用的表值注入桩：同主机 tcp-loopback 与跨机 rdma-pinned
// 两路径行给固定表值（D183），rdma-pinned 行带 soft-roce 口径由表文件承载，
// 仲裁对口径取值不做行为区分（D236）。
type rdmaRowTables struct{}

func (rdmaRowTables) FetchPath(p arbitrate.Path) (float64, float64, bool) {
	switch p {
	case arbitrate.PathTCPLoopback:
		return 5e8, 2e-4, true
	case arbitrate.PathRDMAPinned:
		return 4e8, 2e-4, true
	}
	return 0, 0, false
}

func (rdmaRowTables) FetchMinBlock(arbitrate.Path) (int64, float64, bool) { return 0, 0, false }

func (rdmaRowTables) ForwardDiscount(int, int) float64 { return 0.8 }
func (rdmaRowTables) TokenTime(int64) float64          { return 1e-3 }
func (rdmaRowTables) BackwardBoost(int, int) float64   { return 1.5 }
func (rdmaRowTables) HysteresisBand() float64          { return 0.8 }

// TestQueryDecisionRecordPathRowFollowsTransferPath 覆盖决策记录行来源 path_row
// （D84、D183）：rdma 装配（拓扑 pinned）下跨机登记块的取回落 rdma-pinned 行，
// 记录行 path_row 记首组来源层对应的表行路径键 rdma-pinned，与算账行同源；命中
// 请求取回成功（决策对表行口径取值不区分，D236）；无块列表的重算请求 path_row
// 留空（D84）。
func TestQueryDecisionRecordPathRowFollowsTransferPath(t *testing.T) {
	ix := index.New()
	ix.Insert("node-2", testKey("hash-r"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_REMOTE, Offset: 0, Length: 64})
	q := index.NewQuerier(ix, index.BuildForm(arbForm()), func() bool { return false }, nil)
	ab := NewArbiterService(q, arbForm(), arbitrate.New(rdmaRowTables{}),
		WithTransferPath(arbitrate.TransferRDMA, arbitrate.TopologyPinned))
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	client, _ := startDecision(t, WithArbiter(ab), WithRecorder(rec))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{
		RequestId:    "req-path",
		PrefixHashes: []string{"hash-r"}, BlockKeys: keysFor([]string{"hash-r"}),
	})
	if err != nil {
		t.Fatalf("query decision: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v reason %q, want retrieve", resp.GetAction(), resp.GetReason())
	}
	got, ok := rec.Lookup("req-path")
	if !ok {
		t.Fatalf("record req-path missing")
	}
	if got.Layer != "remote" {
		t.Errorf("record layer = %q, want remote", got.Layer)
	}
	if got.PathRow != "rdma-pinned" {
		t.Errorf("record path_row = %q, want rdma-pinned（D84、D183）", got.PathRow)
	}
	// 手算：rdma-pinned 行带宽 4e8，有效带宽 = 4e8 × 0.8（正向折扣）= 3.2e8，
	// 取回账 = 2e-4 + 64 ÷ 3.2e8 = 0.0002002，按 rdma-pinned 行计账。
	wantRetrieve := 2e-4 + 64.0/(4e8*0.8)
	if math.Abs(got.RetrieveSec-wantRetrieve) > 1e-12 {
		t.Errorf("record retrieve = %v, want %v billed by rdma-pinned row", got.RetrieveSec, wantRetrieve)
	}

	// 无块列表的请求（链上全部未登记，输出重算）path_row 留空（D84）。
	resp, err = client.QueryDecision(ctx, &api.DecisionQueryRequest{
		RequestId:    "req-noblocks",
		PrefixHashes: []string{"hash-miss"}, BlockKeys: keysFor([]string{"hash-miss"}),
	})
	if err != nil {
		t.Fatalf("query decision without blocks: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Fatalf("action = %v, want recompute without blocks", resp.GetAction())
	}
	got, ok = rec.Lookup("req-noblocks")
	if !ok {
		t.Fatalf("record req-noblocks missing")
	}
	if got.PathRow != "" {
		t.Errorf("record path_row = %q, want empty without block list（D84）", got.PathRow)
	}
}

// TestQueryDecisionValidatesBitmapAndSegments 覆盖位图与段字段校验（D262、
// D264）：位图长度须等于 ceil(bitmap_blocks/8)，块数与段字段非负，段不得越过
// 前缀长度，非法输入按 InvalidArgument 拒绝。
func TestQueryDecisionValidatesBitmapAndSegments(t *testing.T) {
	client, _ := startDecision(t)
	cases := []struct {
		name string
		req  *api.DecisionQueryRequest
	}{
		{
			name: "negative_bitmap_blocks",
			req: &api.DecisionQueryRequest{
				PrefixHashes: []string{"h0"}, BlockKeys: keysFor([]string{"h0"}), BitmapBlocks: -1,
			},
		},
		{
			name: "bitmap_length_mismatch",
			req: &api.DecisionQueryRequest{
				PrefixHashes: []string{"h0", "h1"}, BlockKeys: keysFor([]string{"h0", "h1"}),
				HitBitmap:    []byte{0x03},
				BitmapBlocks: 9,
			},
		},
		{
			name: "negative_segment_start",
			req: &api.DecisionQueryRequest{
				PrefixHashes: []string{"h0"}, BlockKeys: keysFor([]string{"h0"}),
				Segments: []*api.SegmentRange{{StartBlock: -1, BlockCount: 1}},
			},
		},
		{
			name: "zero_segment_count",
			req: &api.DecisionQueryRequest{
				PrefixHashes: []string{"h0"}, BlockKeys: keysFor([]string{"h0"}),
				Segments: []*api.SegmentRange{{StartBlock: 0, BlockCount: 0}},
			},
		},
		{
			name: "segment_exceeds_prefix",
			req: &api.DecisionQueryRequest{
				PrefixHashes: []string{"h0"}, BlockKeys: keysFor([]string{"h0"}),
				Segments: []*api.SegmentRange{{StartBlock: 0, BlockCount: 2}},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err := client.QueryDecision(ctx, tc.req)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("err = %v, want InvalidArgument", err)
			}
		})
	}
}

// TestQueryDecisionTimeoutReturnsRecomputeSegments 覆盖时限整批按重算返回
// （D264）：携带位图与段时，超时响应的驻留段动作置重算、期限清零、版本回显；
// 位图缺失段不出现在响应。
func TestQueryDecisionTimeoutReturnsRecomputeSegments(t *testing.T) {
	client, _ := startDecision(t,
		WithTimeout(20*time.Millisecond),
		WithArbiter(slowArbiter{delay: 200 * time.Millisecond}),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{
		PrefixHashes: []string{"h0", "h1", "h2", "h3"}, BlockKeys: keysFor([]string{"h0", "h1", "h2", "h3"}),
		HitBitmap:     []byte{0x0d}, // 块 0、2、3 驻留
		BitmapBlocks:  4,
		BitmapVersion: 3,
		Segments: []*api.SegmentRange{
			{StartBlock: 0, BlockCount: 2},
			{StartBlock: 2, BlockCount: 2},
		},
	})
	if err != nil {
		t.Fatalf("QueryDecision: %v", err)
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Fatalf("action = %v, want recompute", resp.GetAction())
	}
	if len(resp.GetSegments()) != 1 {
		t.Fatalf("segments = %+v, want only resident 2+2", resp.GetSegments())
	}
	seg := resp.GetSegments()[0]
	if seg.GetStartBlock() != 2 || seg.GetBlockCount() != 2 {
		t.Errorf("segment = %d+%d, want 2+2", seg.GetStartBlock(), seg.GetBlockCount())
	}
	if seg.GetAction() != api.SegmentAction_SEGMENT_ACTION_RECOMPUTE {
		t.Errorf("action = %v, want recompute", seg.GetAction())
	}
	if seg.GetDeadlineMs() != 0 {
		t.Errorf("deadline = %d, want 0", seg.GetDeadlineMs())
	}
	if seg.GetBitmapVersion() != 3 {
		t.Errorf("bitmap_version = %d, want 3", seg.GetBitmapVersion())
	}
}
