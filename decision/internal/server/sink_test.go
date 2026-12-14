package server

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/decision/internal/retention"
	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
	storageapi "github.com/TheWor1d877/KVFerry/storage/api"
)

// sinkStub 是 SinkBlock 端点桩（D76）：记录收到的下发请求供断言，可注入失败；
// arrived 通道存在时每受理一次发一条到达信号，供异步派发用例限时等待。
type sinkStub struct {
	mu      sync.Mutex
	got     []*storageapi.SinkBlockRequest
	err     error
	arrived chan *storageapi.SinkBlockRequest
}

func (s *sinkStub) SinkBlock(_ context.Context, in *storageapi.SinkBlockRequest, _ ...grpc.CallOption) (*storageapi.SinkBlockResponse, error) {
	s.mu.Lock()
	s.got = append(s.got, in)
	s.mu.Unlock()
	if s.arrived != nil {
		s.arrived <- in
	}
	return &storageapi.SinkBlockResponse{}, s.err
}

func (s *sinkStub) requests() []*storageapi.SinkBlockRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*storageapi.SinkBlockRequest(nil), s.got...)
}

// waitForArrivals 限时等待桩收到 n 条下发请求（D76 异步派发用例的确定性等待）。
func waitForArrivals(t *testing.T, s *sinkStub, n int) []*storageapi.SinkBlockRequest {
	t.Helper()
	var got []*storageapi.SinkBlockRequest
	timeout := time.After(5 * time.Second)
	for len(got) < n {
		select {
		case req := <-s.arrived:
			got = append(got, req)
		case <-timeout:
			t.Fatalf("sink arrivals = %d, want %d within timeout", len(got), n)
		}
	}
	return got
}

// waitForWarns 限时等待日志出现 n 条 warn（D76 下发失败打点在派发协程内落笔，
// 到达信号早于打点，断言按限时轮询收口）。
func waitForWarns(t *testing.T, logs *logCapture, n int) ([]string, []telemetry.Fields) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		levels, fields := logs.snapshot()
		warns := 0
		for _, lv := range levels {
			if lv == "warn" {
				warns++
			}
		}
		if warns >= n {
			return levels, fields
		}
		if time.Now().After(deadline) {
			t.Fatalf("warn logs = %d, want %d within timeout, got %+v", warns, n, fields)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestSinkDispatcherRoutesHashesByNode 覆盖下发模块按节点路由（D76）：sink_remote
// 块哈希逐节点发到各注册节点的 SinkBlock 端点，每笔请求块哈希与派发清单一致且
// 保序，node_id 携带决策服务自身标识（storage.proto SinkBlockRequest 链路排查
// 口径）；块哈希逐节点受理，由持有近层副本的节点执行下沉（D50）。
func TestSinkDispatcherRoutesHashesByNode(t *testing.T) {
	nodeA := &sinkStub{arrived: make(chan *storageapi.SinkBlockRequest, 8)}
	nodeB := &sinkStub{arrived: make(chan *storageapi.SinkBlockRequest, 8)}
	logs := &logCapture{}
	d := NewSinkDispatcher("decision-self",
		map[string]SinkClient{"node-a": nodeA, "node-b": nodeB},
		WithSinkLog(telemetry.NewWithHook(logs.hook)),
	)
	d.dispatch(context.Background(), "sess-s", []index.Key{testKey("hash-a"), testKey("hash-b")})

	for node, stub := range map[string]*sinkStub{"node-a": nodeA, "node-b": nodeB} {
		got := stub.requests()
		if len(got) != 2 {
			t.Fatalf("node %s requests = %d, want 2", node, len(got))
		}
		for i, want := range []string{testHash("hash-a"), testHash("hash-b")} {
			if got[i].GetBlockHash() != want {
				t.Errorf("node %s request[%d] hash = %s, want %s", node, i, got[i].GetBlockHash(), want)
			}
			if got[i].GetNodeId() != "decision-self" {
				t.Errorf("node %s request[%d] node_id = %s, want decision-self", node, i, got[i].GetNodeId())
			}
		}
	}
	levels, fields := logs.snapshot()
	oks := 0
	for i, f := range fields {
		if levels[i] == "info" && f.Result == "ok" && f.Session == "sess-s" &&
			(f.NodeID == "node-a" || f.NodeID == "node-b") {
			oks++
		}
	}
	if oks != 4 {
		t.Errorf("sink dispatch info logs = %d, want 4 (2 nodes x 2 blocks), got %+v", oks, fields)
	}
}

// TestSinkDispatcherFailureLogsNotBlocked 覆盖下发失败记日志不阻塞（D76）：端点
// 回错时派发照常走完其余块，失败按 warn 打点带节点标识、会话与块哈希失败原因。
func TestSinkDispatcherFailureLogsNotBlocked(t *testing.T) {
	stub := &sinkStub{
		err:     errors.New("sink boom"),
		arrived: make(chan *storageapi.SinkBlockRequest, 8),
	}
	logs := &logCapture{}
	d := NewSinkDispatcher("decision-self",
		map[string]SinkClient{"node-a": stub},
		WithSinkTimeout(50*time.Millisecond),
		WithSinkLog(telemetry.NewWithHook(logs.hook)),
	)
	d.dispatch(context.Background(), "sess-f", []index.Key{testKey("hash-a"), testKey("hash-b")})

	if got := stub.requests(); len(got) != 2 {
		t.Fatalf("requests = %d, want 2 (failure must not stop remaining blocks)", len(got))
	}
	levels, fields := waitForWarns(t, logs, 2)
	warns := 0
	for i, f := range fields {
		if levels[i] == "warn" && f.NodeID == "node-a" && f.Session == "sess-f" &&
			f.Result == "error" &&
			(strings.Contains(f.Reason, testKey("hash-a").String()) ||
				strings.Contains(f.Reason, testKey("hash-b").String())) {
			warns++
		}
	}
	if warns != 2 {
		t.Errorf("sink failure warns = %d, want 2 with node/session/reason, got %+v", warns, fields)
	}
}

// TestSinkDispatcherSkipsEmpty 覆盖空操作口径（D76）：nil 接收方、空块清单与
// 空客户端注册表均不派发，不产生下发请求。
func TestSinkDispatcherSkipsEmpty(t *testing.T) {
	var nilDispatcher *SinkDispatcher
	nilDispatcher.Dispatch("sess-e", []index.Key{testKey("hash-a")}) // nil 接收方不 panic

	stub := &sinkStub{}
	logs := &logCapture{}
	d := NewSinkDispatcher("decision-self",
		map[string]SinkClient{"node-a": stub},
		WithSinkLog(telemetry.NewWithHook(logs.hook)),
	)
	d.Dispatch("sess-e", nil)
	d.Dispatch("sess-e", []index.Key{testKey("hash-a")})
	empty := NewSinkDispatcher("decision-self", nil, WithSinkLog(telemetry.NewWithHook(logs.hook)))
	empty.Dispatch("sess-e", []index.Key{testKey("hash-a")})
	if got := stub.requests(); len(got) != 0 {
		t.Errorf("requests = %d, want 0", len(got))
	}
	levels, fields := logs.snapshot()
	for i, lv := range levels {
		if lv == "warn" && strings.Contains(fields[i].Reason, "hash-") {
			t.Errorf("unexpected sink warn log: %+v", fields[i])
		}
	}
}

// retentionDecideStub 按块哈希输出三态保留决策（D76）：hash-sink 沉远层、
// hash-drop 丢弃、其余留近层，供下发接线用例构造混合指令。
func retentionDecideStub(_ context.Context, req retention.Request, _ retention.IntervalStats, _ float64) (retention.Decision, error) {
	d := retention.Decision{
		Session:    req.Session,
		Key:        req.Key,
		Action:     retention.ActionKeep,
		Confidence: retention.ConfidenceHigh,
		Layer:      retention.LayerLocal,
	}
	switch req.Key.BlockHash {
	case testHash("hash-sink"):
		d.Action = retention.ActionSink
		d.Layer = retention.LayerRemote
	case testHash("hash-drop"):
		d.Action = retention.ActionDrop
		d.Layer = ""
	}
	return d, nil
}

// TestQueryRetentionDispatchesSinkRemote 覆盖保留查询的 sink_remote 下发接线
// （D129、D76）：沉远层指令的块哈希在响应返回之外异步到达存储节点 SinkBlock
// 端点且 node_id 为决策服务自身标识；留近层与丢弃指令不下发；响应指令完整且
// 与请求块序一致，不受下发影响。
func TestQueryRetentionDispatchesSinkRemote(t *testing.T) {
	stub := &sinkStub{arrived: make(chan *storageapi.SinkBlockRequest, 8)}
	svc := NewDecisionService(
		WithRetention(retention.NewDecider(retention.Options{Decide: retentionDecideStub})),
		WithSinkDispatcher(NewSinkDispatcher("decision-self", map[string]SinkClient{"node-a": stub})),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := svc.QueryRetention(ctx, &api.RetentionQueryRequest{
		Session:     "sess-q",
		BlockHashes: []string{"hash-keep", "hash-sink", "hash-drop"}, BlockKeys: keysFor([]string{"hash-keep", "hash-sink", "hash-drop"}),
	})
	if err != nil {
		t.Fatalf("retention query: %v", err)
	}
	if len(resp.GetDirectives()) != 3 {
		t.Fatalf("directives = %d, want 3", len(resp.GetDirectives()))
	}
	for i, want := range []struct {
		hash   string
		action api.RetentionAction
	}{
		{"hash-keep", api.RetentionAction_RETENTION_ACTION_KEEP_LOCAL},
		{"hash-sink", api.RetentionAction_RETENTION_ACTION_SINK_REMOTE},
		{"hash-drop", api.RetentionAction_RETENTION_ACTION_DROP},
	} {
		d := resp.GetDirectives()[i]
		if d.GetBlockHash() != testHash(want.hash) || d.GetAction() != want.action {
			t.Errorf("directive[%d] = %s/%v, want %s/%v", i, d.GetBlockHash(), d.GetAction(), want.hash, want.action)
		}
	}
	got := waitForArrivals(t, stub, 1)
	if got[0].GetBlockHash() != testHash("hash-sink") {
		t.Errorf("dispatched hash = %s, want hash-sink only", got[0].GetBlockHash())
	}
	if got[0].GetNodeId() != "decision-self" {
		t.Errorf("dispatched node_id = %s, want decision-self", got[0].GetNodeId())
	}
	if total := stub.requests(); len(total) != 1 {
		t.Errorf("total requests = %d, want 1 (keep_local and drop must not dispatch)", len(total))
	}
}

// TestQueryRetentionDispatchFailureNotBlockResponse 覆盖下发失败不阻塞保留查询
// 响应（D129、D76）：端点回错时查询照常返回完整指令且不回错，失败按 warn 打点
// 带节点标识、会话与块哈希失败原因。
func TestQueryRetentionDispatchFailureNotBlockResponse(t *testing.T) {
	stub := &sinkStub{
		err:     errors.New("sink boom"),
		arrived: make(chan *storageapi.SinkBlockRequest, 8),
	}
	logs := &logCapture{}
	svc := NewDecisionService(
		WithRetention(retention.NewDecider(retention.Options{Decide: retentionDecideStub})),
		WithSinkDispatcher(NewSinkDispatcher("decision-self",
			map[string]SinkClient{"node-a": stub},
			WithSinkLog(telemetry.NewWithHook(logs.hook)),
		)),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := svc.QueryRetention(ctx, &api.RetentionQueryRequest{
		Session:     "sess-q",
		BlockHashes: []string{"hash-keep", "hash-sink"}, BlockKeys: keysFor([]string{"hash-keep", "hash-sink"}),
	})
	if err != nil {
		t.Fatalf("retention query must not fail on dispatch error: %v", err)
	}
	if len(resp.GetDirectives()) != 2 {
		t.Fatalf("directives = %d, want 2 (response unaffected by dispatch failure)", len(resp.GetDirectives()))
	}
	waitForArrivals(t, stub, 1)
	levels, fields := waitForWarns(t, logs, 1)
	found := false
	for i, f := range fields {
		if levels[i] == "warn" && f.NodeID == "node-a" && f.Session == "sess-q" &&
			f.Result == "error" && strings.Contains(f.Reason, testKey("hash-sink").String()) {
			found = true
		}
	}
	if !found {
		t.Errorf("dispatch failure warn with node/session/reason not found, got %+v", fields)
	}
}
