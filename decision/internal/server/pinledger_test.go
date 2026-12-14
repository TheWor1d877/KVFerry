package server

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	decisionapi "github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	storageapi "github.com/TheWor1d877/KVFerry/storage/api"
)

// pinChange 构造账本下发的 pin 变更期望（D312）：三段键与裸哈希字段并行回填，
// 与 PinLedger 登记口径一致。
func pinChange(label string, pinned bool, ttlS int64) *storageapi.PinChange {
	return &storageapi.PinChange{BlockKey: testBlockKey(label), BlockHash: testHash(label), Pinned: pinned, PinTtlS: ttlS}
}

// TestPinLedgerPendingReflectsLatestState 覆盖账本登记与快照（D41、R25）：Pin 与
// Unpin 更新同块期望状态，Pending 返回按哈希排序的当前清单。
func TestPinLedgerPendingReflectsLatestState(t *testing.T) {
	l := NewPinLedger()
	if got := l.Pending(); len(got) != 0 {
		t.Fatalf("empty ledger pending = %v, want none", got)
	}
	l.Pin(testKey("hash-b"), 30)
	l.Pin(testKey("hash-a"), 60)
	l.Unpin(testKey("hash-b"))
	want := []*storageapi.PinChange{
		pinChange("hash-a", true, 60),
		pinChange("hash-b", false, 0),
	}
	if got := l.Pending(); !reflect.DeepEqual(got, want) {
		t.Errorf("pending = %v, want %v", got, want)
	}
}

// TestPinLedgerConcurrentAccess 覆盖并发登记与快照不串号（D41），go test -race 下运行。
func TestPinLedgerConcurrentAccess(t *testing.T) {
	l := NewPinLedger()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; n < 100; n++ {
				l.Pin(testKey("hash-a"), int64(n))
				l.Unpin(testKey("hash-b"))
				_ = l.Pending()
			}
		}()
	}
	wg.Wait()
	if got := l.Pending(); len(got) != 2 {
		t.Fatalf("pending entries = %d, want 2", len(got))
	}
}

// TestHeartbeatDeliversPinLedgerChanges 覆盖账本经心跳响应下发（D41、R25）：
// PinLedger 注入 Reporter 后心跳响应携带当前清单，未注入时不携带。
func TestHeartbeatDeliversPinLedgerChanges(t *testing.T) {
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"})
	ledger := NewPinLedger()
	ledger.Pin(testKey("hash-p"), 60)
	ledger.Unpin(testKey("hash-q"))
	client, _ := startReporter(t, rb, WithPins(ledger))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := &storageapi.HeartbeatRequest{NodeId: "node-1", ShardIndex: 0, ShardTotal: 1}
	resp, err := client.Heartbeat(ctx, req)
	if err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	want := []*storageapi.PinChange{
		pinChange("hash-p", true, 60),
		pinChange("hash-q", false, 0),
	}
	if !reflect.DeepEqual(resp.GetPinChanges(), want) {
		t.Errorf("pin changes = %v, want %v", resp.GetPinChanges(), want)
	}

	// 未注入 pin 源：响应不带变更（R25 决策只在心跳响应里回 pin 变更，无源即空）。
	client, _ = startReporter(t, rb)
	resp, err = client.Heartbeat(ctx, req)
	if err != nil {
		t.Fatalf("heartbeat without pins: %v", err)
	}
	if len(resp.GetPinChanges()) != 0 {
		t.Errorf("pin changes without source = %v, want none", resp.GetPinChanges())
	}
}

// TestQueryRegistersSessionPinChanges 覆盖会话 pin 状态差分登记（D255）：pin 会话
// 动作取回时同主机层命中块构成会话快照并登记 pin，下一轮快照缩水差分登记 release，
// 非取回轮不更新快照，缺省策略不登记，登记异步执行不阻塞响应路径。
func TestQueryRegistersSessionPinChanges(t *testing.T) {
	s := NewDecisionService(WithPinLedger(NewPinLedger()))
	local := func(hashes ...string) *decisionapi.LayerBlocks {
		blocks := make([]*decisionapi.BlockEntry, 0, len(hashes))
		for _, hash := range hashes {
			blocks = append(blocks, &decisionapi.BlockEntry{BlockKey: testBlockKey(hash), BlockHash: testHash(hash), NodeId: "node-1"})
		}
		return &decisionapi.LayerBlocks{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Blocks: blocks}
	}
	resp := func(action decisionapi.DecisionAction, lbs ...*decisionapi.LayerBlocks) *decisionapi.DecisionQueryResponse {
		return &decisionapi.DecisionQueryResponse{Action: action, LayerBlocks: lbs}
	}
	req := &decisionapi.DecisionQueryRequest{Session: "sess-1", SessionPolicy: decisionapi.SessionPolicy_SESSION_POLICY_PIN}
	defaultReq := &decisionapi.DecisionQueryRequest{Session: "sess-1"}

	// 首轮取回命中两块：差分登记两条 pin。
	s.registerPins(req, resp(decisionapi.DecisionAction_DECISION_ACTION_RETRIEVE, local("hash-a", "hash-b")))
	want := []*storageapi.PinChange{
		pinChange("hash-a", true, 0),
		pinChange("hash-b", true, 0),
	}
	waitFor(t, "first round pins", func() bool { return reflect.DeepEqual(s.pins.Pending(), want) })

	// 次轮取回只命中一块：快照缩水差分登记 release。
	s.registerPins(req, resp(decisionapi.DecisionAction_DECISION_ACTION_RETRIEVE, local("hash-a")))
	want = []*storageapi.PinChange{
		pinChange("hash-a", true, 0),
		pinChange("hash-b", false, 0),
	}
	waitFor(t, "shrink diff", func() bool { return reflect.DeepEqual(s.pins.Pending(), want) })

	// 非取回轮不更新快照：账本保持不变。
	s.registerPins(req, resp(decisionapi.DecisionAction_DECISION_ACTION_RECOMPUTE, local("hash-c")))
	time.Sleep(20 * time.Millisecond)
	if got := s.pins.Pending(); !reflect.DeepEqual(got, want) {
		t.Fatalf("pending after recompute round = %v, want unchanged %v", got, want)
	}

	// 缺省策略不登记（D295）：无策略会话取回不产 pin 变更。
	s.registerPins(defaultReq, resp(decisionapi.DecisionAction_DECISION_ACTION_RETRIEVE, local("hash-d")))
	time.Sleep(20 * time.Millisecond)
	if got := s.pins.Pending(); !reflect.DeepEqual(got, want) {
		t.Fatalf("pending after default-policy round = %v, want unchanged %v", got, want)
	}

	// 未注入账本时不登记，方法直接返回。
	NewDecisionService().registerPins(req, resp(decisionapi.DecisionAction_DECISION_ACTION_RETRIEVE, local("hash-a")))
}

// TestReleaseUnpinsSnapshotAndClearsSnapshot 覆盖 release 立即解除（D296、R165）：
// release 请求到达即按会话快照全量记 Unpin 并删除快照条目，撤除随账本下发，
// 快照删除后同会话的 pin 请求按新会话重建快照。
func TestReleaseUnpinsSnapshotAndClearsSnapshot(t *testing.T) {
	s := NewDecisionService(WithPinLedger(NewPinLedger()))
	local := func(hashes ...string) *decisionapi.LayerBlocks {
		blocks := make([]*decisionapi.BlockEntry, 0, len(hashes))
		for _, hash := range hashes {
			blocks = append(blocks, &decisionapi.BlockEntry{BlockKey: testBlockKey(hash), BlockHash: testHash(hash), NodeId: "node-1"})
		}
		return &decisionapi.LayerBlocks{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Blocks: blocks}
	}
	pinReq := &decisionapi.DecisionQueryRequest{Session: "sess-r", SessionPolicy: decisionapi.SessionPolicy_SESSION_POLICY_PIN}
	releaseReq := &decisionapi.DecisionQueryRequest{Session: "sess-r", SessionPolicy: decisionapi.SessionPolicy_SESSION_POLICY_RELEASE}
	retrieve := &decisionapi.DecisionQueryResponse{
		Action:      decisionapi.DecisionAction_DECISION_ACTION_RETRIEVE,
		LayerBlocks: []*decisionapi.LayerBlocks{local("hash-a", "hash-b")},
	}

	s.registerPins(pinReq, retrieve)
	waitFor(t, "pin round registered", func() bool {
		got := s.pins.Pending()
		return len(got) == 2
	})

	s.registerPins(releaseReq, &decisionapi.DecisionQueryResponse{Action: decisionapi.DecisionAction_DECISION_ACTION_RECOMPUTE})
	// 账本按哈希去重保当前期望状态（D41）：release 后两块都是 Unpin。
	want := []*storageapi.PinChange{
		pinChange("hash-a", false, 0),
		pinChange("hash-b", false, 0),
	}
	waitFor(t, "release unpins all", func() bool { return reflect.DeepEqual(s.pins.Pending(), want) })
	s.pinMu.Lock()
	_, snapshotLeft := s.pinSnapshots["sess-r"]
	s.pinMu.Unlock()
	if snapshotLeft {
		t.Fatalf("snapshot still present after release")
	}
}

// TestReleaseWithoutSnapshotIsNoOp 覆盖无快照会话的 release 解除（D296）：不产出
// pin 变更，不报错，快照表保持为空。
func TestReleaseWithoutSnapshotIsNoOp(t *testing.T) {
	s := NewDecisionService(WithPinLedger(NewPinLedger()))
	releaseReq := &decisionapi.DecisionQueryRequest{Session: "sess-empty", SessionPolicy: decisionapi.SessionPolicy_SESSION_POLICY_RELEASE}
	s.registerPins(releaseReq, &decisionapi.DecisionQueryResponse{Action: decisionapi.DecisionAction_DECISION_ACTION_RECOMPUTE})
	time.Sleep(20 * time.Millisecond)
	if got := s.pins.Pending(); len(got) != 0 {
		t.Fatalf("pending after release without snapshot = %v, want none", got)
	}
	s.pinMu.Lock()
	_, present := s.pinSnapshots["sess-empty"]
	s.pinMu.Unlock()
	if present {
		t.Fatalf("snapshot created by release without snapshot")
	}
}

// TestPinLedgerAliveEntriesStillDelivered 覆盖账本存留条目照常下发（D256）：
// 最后变更未超保留期的条目在 Pending 里原样返回，下发语义与无清理时一致。
func TestPinLedgerAliveEntriesStillDelivered(t *testing.T) {
	l := NewPinLedger()
	base := time.Unix(0, 0)
	cur := base
	l.now = func() time.Time { return cur }
	l.Pin(testKey("hash-a"), 60)
	l.Unpin(testKey("hash-b"))
	cur = base.Add(29 * time.Minute)
	want := []*storageapi.PinChange{
		pinChange("hash-a", true, 60),
		pinChange("hash-b", false, 0),
	}
	if got := l.Pending(); !reflect.DeepEqual(got, want) {
		t.Fatalf("pending within retention = %v, want %v", got, want)
	}
}

// TestPinLedgerExpiredEntriesCleared 覆盖账本条目保留期清理（D256）：最后变更
// 超过保留期的条目不再出现在 Pending，异步清除后从账本删除。
func TestPinLedgerExpiredEntriesCleared(t *testing.T) {
	l := NewPinLedger()
	base := time.Unix(0, 0)
	cur := base
	l.now = func() time.Time { return cur }
	l.Pin(testKey("hash-a"), 60)
	l.Unpin(testKey("hash-b"))
	cur = base.Add(31 * time.Minute)
	if got := l.Pending(); len(got) != 0 {
		t.Fatalf("pending after retention = %v, want none", got)
	}
	waitFor(t, "expired entries cleared", func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		return len(l.changes) == 0
	})
}

// TestPinLedgerRenewPreventsClear 覆盖账本清除与登记刷新的竞争（D256）：清除
// 执行体按当前时刻复核保留期，登记已刷新的条目跳过删除；两种执行顺序下同块
// 条目最终都在账本内可下发。
func TestPinLedgerRenewPreventsClear(t *testing.T) {
	l := NewPinLedger()
	base := time.Unix(0, 0)
	cur := base
	l.now = func() time.Time { return cur }
	l.Pin(testKey("hash-a"), 60)
	cur = base.Add(31 * time.Minute)
	_ = l.Pending()
	l.Pin(testKey("hash-a"), 60)
	waitFor(t, "renewed entry deliverable", func() bool {
		got := l.Pending()
		return len(got) == 1 && got[0].GetBlockHash() == testHash("hash-a") && got[0].GetPinned()
	})
}

// TestPinSnapshotTTLSweep 覆盖快照 TTL 清理（D256）：最后登记超过 TTL 的会话
// 快照删除，未超期的会话快照存留。
func TestPinSnapshotTTLSweep(t *testing.T) {
	s := NewDecisionService()
	base := time.Unix(0, 0)
	cur := base
	s.pinNow = func() time.Time { return cur }
	s.pinSnapshots["sess-old"] = &pinSnapshotEntry{blocks: map[index.Key]struct{}{testKey("hash-a"): {}}, seen: base}
	s.pinSnapshots["sess-new"] = &pinSnapshotEntry{blocks: map[index.Key]struct{}{testKey("hash-b"): {}}, seen: base.Add(9 * time.Minute)}
	cur = base.Add(11 * time.Minute)
	s.sweepPinSnapshots()
	if _, ok := s.pinSnapshots["sess-old"]; ok {
		t.Fatalf("snapshot beyond ttl still present")
	}
	if _, ok := s.pinSnapshots["sess-new"]; !ok {
		t.Fatalf("snapshot within ttl removed")
	}
}

// TestPinSnapshotCapSweepOldest 覆盖快照上限清理（D256）：会话数超上限时按最后
// 登记时刻从最旧删到上限内。
func TestPinSnapshotCapSweepOldest(t *testing.T) {
	s := NewDecisionService()
	base := time.Unix(0, 0)
	cur := base
	s.pinNow = func() time.Time { return cur }
	for i := 0; i < pinSnapshotCap+5; i++ {
		session := fmt.Sprintf("sess-%05d", i)
		s.pinSnapshots[session] = &pinSnapshotEntry{
			blocks: map[index.Key]struct{}{},
			seen:   base.Add(time.Duration(i) * time.Second),
		}
	}
	s.sweepPinSnapshots()
	if len(s.pinSnapshots) != pinSnapshotCap {
		t.Fatalf("snapshots after cap sweep = %d, want %d", len(s.pinSnapshots), pinSnapshotCap)
	}
	if _, ok := s.pinSnapshots["sess-00004"]; ok {
		t.Fatalf("oldest snapshot beyond cap still present")
	}
	if _, ok := s.pinSnapshots["sess-00005"]; !ok {
		t.Fatalf("snapshot within cap removed")
	}
}

// TestPinSnapshotSweepTriggeredByRegisterPins 覆盖登记路径异步清扫接线（D256）：
// 会话停止更新后快照过期，后续会话登记触发的异步清扫删除过期快照，新会话快照
// 存留，账本存留条目照常下发。
func TestPinSnapshotSweepTriggeredByRegisterPins(t *testing.T) {
	s := NewDecisionService(WithPinLedger(NewPinLedger()))
	base := time.Unix(0, 0)
	// 假时钟读写分属主测程与异步清扫执行体，访问互斥防数据竞争。
	var clockMu sync.Mutex
	cur := base
	s.pinNow = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return cur
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		cur = cur.Add(d)
		clockMu.Unlock()
	}
	local := func(hash string) *decisionapi.LayerBlocks {
		return &decisionapi.LayerBlocks{
			Layer:  storageapi.BlockLayer_BLOCK_LAYER_LOCAL,
			Blocks: []*decisionapi.BlockEntry{{BlockKey: testBlockKey(hash), BlockHash: testHash(hash), NodeId: "node-1"}},
		}
	}
	retrieve := func(hash string) *decisionapi.DecisionQueryResponse {
		return &decisionapi.DecisionQueryResponse{
			Action:      decisionapi.DecisionAction_DECISION_ACTION_RETRIEVE,
			LayerBlocks: []*decisionapi.LayerBlocks{local(hash)},
		}
	}
	req1 := &decisionapi.DecisionQueryRequest{Session: "sess-1", SessionPolicy: decisionapi.SessionPolicy_SESSION_POLICY_PIN}
	req2 := &decisionapi.DecisionQueryRequest{Session: "sess-2", SessionPolicy: decisionapi.SessionPolicy_SESSION_POLICY_PIN}

	// 首轮登记：sess-1 快照落表，账本登记 pin。
	s.registerPins(req1, retrieve("hash-a"))

	// 长跑推进：sess-1 停止更新，时钟推过快照 TTL，下一会话登记触发异步清扫。
	advance(11 * time.Minute)
	s.registerPins(req2, retrieve("hash-b"))
	waitFor(t, "expired snapshot swept", func() bool {
		s.pinMu.Lock()
		defer s.pinMu.Unlock()
		_, ok := s.pinSnapshots["sess-1"]
		return !ok
	})
	s.pinMu.Lock()
	_, ok := s.pinSnapshots["sess-2"]
	s.pinMu.Unlock()
	if !ok {
		t.Fatalf("fresh snapshot removed")
	}
	want := []*storageapi.PinChange{
		pinChange("hash-a", true, 0),
		pinChange("hash-b", true, 0),
	}
	waitFor(t, "ledger alive entries", func() bool { return reflect.DeepEqual(s.pins.Pending(), want) })
}

// TestPinSnapshotFromSegmentResponse 覆盖段级响应形态的快照构造（D255、D262-D264）：
// 响应无逐块列表时，来源层 local 的取回段按请求前缀链与段范围定位块哈希进快照；
// remote 层段与重算段不进快照。
func TestPinSnapshotFromSegmentResponse(t *testing.T) {
	s := NewDecisionService(WithPinLedger(NewPinLedger()))
	req := &decisionapi.DecisionQueryRequest{
		Session:       "sess-seg",
		SessionPolicy: decisionapi.SessionPolicy_SESSION_POLICY_PIN,
		PrefixHashes:  []string{"h0", "h1", "h2", "h3"}, BlockKeys: keysFor([]string{"h0", "h1", "h2", "h3"}),
	}
	resp := &decisionapi.DecisionQueryResponse{
		Action: decisionapi.DecisionAction_DECISION_ACTION_RETRIEVE,
		Segments: []*decisionapi.SegmentDecision{
			{StartBlock: 0, BlockCount: 2, Action: decisionapi.SegmentAction_SEGMENT_ACTION_RETRIEVE, Layer: "local"},
			{StartBlock: 2, BlockCount: 2, Action: decisionapi.SegmentAction_SEGMENT_ACTION_RETRIEVE, Layer: "remote"},
			{StartBlock: 2, BlockCount: 1, Action: decisionapi.SegmentAction_SEGMENT_ACTION_RECOMPUTE, Layer: "local"},
		},
	}
	s.registerPins(req, resp)
	waitFor(t, "segment snapshot pins", func() bool {
		got := s.pins.Pending()
		return len(got) == 2 && got[0].GetBlockHash() == testHash("h0") && got[0].GetPinned() &&
			got[1].GetBlockHash() == testHash("h1") && got[1].GetPinned()
	})
	s.pinMu.Lock()
	snap := s.pinSnapshots["sess-seg"]
	s.pinMu.Unlock()
	if snap == nil || len(snap.blocks) != 2 {
		t.Fatalf("segment snapshot = %v, want only h0 h1", snap)
	}
}
