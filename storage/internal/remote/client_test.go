package remote_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/block"
	"github.com/TheWor1d877/KVFerry/storage/internal/blocktest"
	"github.com/TheWor1d877/KVFerry/storage/internal/event"
	"github.com/TheWor1d877/KVFerry/storage/internal/remote"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// failingPeer 是读写都失败的远端传输桩（D51）。
type failingPeer struct {
	mu       sync.Mutex
	getCalls int
}

func (f *failingPeer) PutBlock(ctx context.Context, in *api.PutBlockRequest, opts ...grpc.CallOption) (*api.PutBlockResponse, error) {
	return nil, errors.New("peer write failed")
}

func (f *failingPeer) GetBlock(ctx context.Context, in *api.GetBlockRequest, opts ...grpc.CallOption) (*api.GetBlockResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getCalls++
	return nil, errors.New("peer read failed")
}

func (f *failingPeer) StoreBlock(ctx context.Context, in *api.StoreBlockRequest, opts ...grpc.CallOption) (*api.StoreBlockResponse, error) {
	return nil, errors.New("peer store failed")
}

func (f *failingPeer) FetchBlock(ctx context.Context, in *api.FetchBlockRequest, opts ...grpc.CallOption) (*api.FetchBlockResponse, error) {
	return nil, errors.New("peer fetch failed")
}

// stubEntryPeer 是入口桩（D281）：StoreBlock 回 acks=1，FetchBlock 按内存表命中。
type stubEntryPeer struct {
	api.BlockStoreClient
	data       map[string][]byte
	err        error
	storeCalls int
	fetchCalls int
}

func (s *stubEntryPeer) StoreBlock(ctx context.Context, in *api.StoreBlockRequest, opts ...grpc.CallOption) (*api.StoreBlockResponse, error) {
	s.storeCalls++
	if s.err != nil {
		return nil, s.err
	}
	if s.data == nil {
		s.data = make(map[string][]byte)
	}
	key, err := block.KeyFromProto(in.GetBlockKey())
	if err != nil {
		return nil, err
	}
	s.data[key.Canonical()] = in.GetBlockData()
	return &api.StoreBlockResponse{Success: true, Acks: 1}, nil
}

func (s *stubEntryPeer) FetchBlock(ctx context.Context, in *api.FetchBlockRequest, opts ...grpc.CallOption) (*api.FetchBlockResponse, error) {
	s.fetchCalls++
	if s.err != nil {
		return nil, s.err
	}
	key, err := block.KeyFromProto(in.GetBlockKey())
	if err != nil {
		return nil, err
	}
	if d, ok := s.data[key.Canonical()]; ok {
		return &api.FetchBlockResponse{BlockData: d, Hit: true}, nil
	}
	return &api.FetchBlockResponse{Hit: false}, nil
}

// TestEntryClientTriesEntriesInOrder 覆盖入口客户端按 remote_entry 顺序尝试（D281）：
// 首个入口不可达跳过，第二个成功；本地角色入口客户端不建环。
func TestEntryClientTriesEntriesInOrder(t *testing.T) {
	peer := &stubEntryPeer{}
	var attempts []string
	cl := remote.New(remote.Options{
		NodeID:   "node-1",
		Entries:  []string{"entry-1", "entry-2"},
		NodeSpec: testSpec(),
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			attempts = append(attempts, addr)
			if addr == "entry-1" {
				return nil, nil, errors.New("entry unreachable")
			}
			return peer, func() error { return nil }, nil
		},
	})
	defer func() { _ = cl.Close() }()
	if cl.HasRing() {
		t.Fatal("entry client built a ring, want none")
	}
	data := bytes.Repeat([]byte{0x5}, testBlockBytes)
	acks, err := cl.StoreEntry(context.Background(), blocktest.Key("hash-entry"), data)
	if err != nil || acks != 1 {
		t.Fatalf("entry store = acks %d, err %v; want 1, nil", acks, err)
	}
	got, hit := cl.FetchEntry(context.Background(), blocktest.Key("hash-entry"))
	if !hit || !bytes.Equal(got, data) {
		t.Fatalf("entry fetch = hit %v, want hit with data", hit)
	}
	// entry-2 的连接在 StoreEntry 时已缓存，FetchEntry 只重拨不可达的 entry-1。
	want := []string{"entry-1", "entry-2", "entry-1"}
	if len(attempts) != len(want) {
		t.Fatalf("dial attempts = %v, want %v", attempts, want)
	}
	for i := range want {
		if attempts[i] != want[i] {
			t.Fatalf("dial attempts = %v, want %v", attempts, want)
		}
	}
}

// TestEntryClientAllUnreachable 覆盖入口全部不可达（D281）：下沉回失败，回源按未命中。
func TestEntryClientAllUnreachable(t *testing.T) {
	dials := 0
	cl := remote.New(remote.Options{
		NodeID:   "node-1",
		Entries:  []string{"entry-1", "entry-2"},
		NodeSpec: testSpec(),
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			dials++
			return nil, nil, errors.New("entry unreachable")
		},
	})
	defer func() { _ = cl.Close() }()
	if _, err := cl.StoreEntry(context.Background(), blocktest.Key("hash-down"), make([]byte, testBlockBytes)); err == nil {
		t.Fatal("entry store = success, want error")
	}
	if _, hit := cl.FetchEntry(context.Background(), blocktest.Key("hash-down")); hit {
		t.Fatal("entry fetch = hit, want miss")
	}
	if dials != 4 {
		t.Fatalf("dial attempts = %d, want 4 (two entries per operation)", dials)
	}
}

// LookupBlocks 是 BlockStoreClient 新增方法的最小桩（D57）：远端读路径不使用批量查询，
// 这里只满足接口，调用即失败。
func (f *failingPeer) LookupBlocks(ctx context.Context, in *api.LookupBlocksRequest, opts ...grpc.CallOption) (*api.LookupBlocksResponse, error) {
	return nil, errors.New("peer lookup failed")
}

// SinkBlock 是 BlockStoreClient 新增方法的最小桩（D76）：远端传输桩不作为下沉
// 触发目标，这里只满足接口，调用即失败。
func (f *failingPeer) SinkBlock(ctx context.Context, in *api.SinkBlockRequest, opts ...grpc.CallOption) (*api.SinkBlockResponse, error) {
	return nil, errors.New("peer sink failed")
}

// CompleteRead 与 AbortRead 是 RDMA 暂存回收端点的桩（D184）：远端读桩不参与
// 暂存回收，只满足接口。
func (f *failingPeer) CompleteRead(ctx context.Context, in *api.CompleteReadRequest, opts ...grpc.CallOption) (*api.CompleteReadResponse, error) {
	return nil, errors.New("peer complete read failed")
}

func (f *failingPeer) AbortRead(ctx context.Context, in *api.AbortReadRequest, opts ...grpc.CallOption) (*api.AbortReadResponse, error) {
	return nil, errors.New("peer abort read failed")
}

func (f *failingPeer) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.getCalls
}

// TestPlaceBlockPushesToPeerAndEmitsDemote 覆盖入口放置成功与 demote 事件发布
// （D281、D47）：环上唯一目标收到且读回字节一致，事件 Kind 为 demote、层位转远端。
func TestPlaceBlockPushesToPeerAndEmitsDemote(t *testing.T) {
	nodeSpec := testSpec()
	events := &eventSpy{}
	peer := startTestNode(t, "remote-1", nodeSpec, 64*4096, nil)
	cl := remote.New(remote.Options{
		NodeID:   "node-1",
		Members:  []string{"remote-1"},
		NodeSpec: nodeSpec,
		Dial:     peer.dialOf(),
		Emit:     events.record,
	})
	defer func() { _ = cl.Close() }()
	data := bytes.Repeat([]byte{0x5A}, testBlockBytes)
	acks, err := cl.PlaceBlock(context.Background(), blocktest.Key("hash-demote"), data)
	if err != nil || acks != 1 {
		t.Fatalf("place = acks %d, err %v; want 1, nil", acks, err)
	}
	resp, err := peer.Client.GetBlock(context.Background(), &api.GetBlockRequest{BlockKey: blocktest.Obj("hash-demote").ToProto(), Spec: kvSpecProto(nodeSpec)})
	if err != nil {
		t.Fatalf("peer get: %v", err)
	}
	if !bytes.Equal(resp.BlockData, data) {
		t.Error("peer bytes differ from pushed block")
	}
	if events.count(event.KindDemote) != 1 {
		t.Fatalf("demote events = %d, want 1", events.count(event.KindDemote))
	}
	e := events.snapshot()[0]
	if e.BlockHash != blocktest.Key("hash-demote") || e.Layer != "remote" || e.NodeID != "node-1" || e.Reason != "sink" {
		t.Errorf("demote event = %+v", e)
	}
}

// TestPlaceBlockFailsWhenAllTargetsFail 覆盖全部目标写失败（D281）：回 acks=0 与
// 错误，日志 result=fallback，不发 demote 事件，块留本地。
func TestPlaceBlockFailsWhenAllTargetsFail(t *testing.T) {
	events := &eventSpy{}
	logs := &logSpy{}
	cl := remote.New(remote.Options{
		NodeID:   "node-1",
		Members:  []string{"remote-dead"},
		NodeSpec: testSpec(),
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			return nil, nil, errors.New("peer unreachable")
		},
		Emit: events.record,
		Log:  telemetry.NewWithHook(logs.record),
	})
	defer func() { _ = cl.Close() }()
	acks, err := cl.PlaceBlock(context.Background(), blocktest.Key("hash-fallback"), bytes.Repeat([]byte{0x9}, testBlockBytes))
	if err == nil || acks != 0 {
		t.Fatalf("place = acks %d, err %v; want 0, error", acks, err)
	}
	failed := logs.byMsg("storage sink")
	if len(failed) != 1 {
		t.Fatalf("storage sink logs = %d, want 1", len(failed))
	}
	if failed[0].f.BlockHash != blocktest.Key("hash-fallback") || failed[0].f.Target != "remote-dead" || failed[0].f.Reason == "" || failed[0].f.Result != "fallback" {
		t.Errorf("fallback log fields = %+v", failed[0].f)
	}
	if events.count(event.KindDemote) != 0 || events.count(event.KindEvict) != 0 {
		t.Errorf("fallback must not emit events, got %+v", events.snapshot())
	}
}

// TestPlaceBlockMinAckShortfall 覆盖 min_ack=2 且单目标失败（D281）：目标数 2、
// 成功数 1 不足最少确认数，回失败且 acks=1，日志 result=fallback。
func TestPlaceBlockMinAckShortfall(t *testing.T) {
	nodeSpec := testSpec()
	events := &eventSpy{}
	logs := &logSpy{}
	n1 := startTestNode(t, "ack-1", nodeSpec, 64*4096, nil)
	n2 := startTestNode(t, "ack-2", nodeSpec, 64*4096, nil)
	nodes := []string{"ack-1", "ack-2"}
	base := dialNodes(n1, n2)
	failing := &failingPeer{}
	first := remote.NewRing(nodes, nil).Replicas(blocktest.Key("hash-ack"), 2)[0]
	cl := remote.New(remote.Options{
		NodeID:            "node-1",
		Members:           nodes,
		NodeSpec:          nodeSpec,
		ReplicationFactor: 2,
		MinAck:            2,
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			if addr == first {
				return failing, func() error { return nil }, nil
			}
			return base(addr)
		},
		Emit: events.record,
		Log:  telemetry.NewWithHook(logs.record),
	})
	defer func() { _ = cl.Close() }()
	acks, err := cl.PlaceBlock(context.Background(), blocktest.Key("hash-ack"), bytes.Repeat([]byte{0x2}, testBlockBytes))
	if err == nil || acks != 1 {
		t.Fatalf("place = acks %d, err %v; want 1, error", acks, err)
	}
	sunk := logs.byMsg("storage sink")
	if len(sunk) != 1 || sunk[0].f.Result != "fallback" || sunk[0].f.Acks != 1 || sunk[0].f.MinAck != 2 {
		t.Fatalf("shortfall log = %+v", sunk)
	}
	if events.count(event.KindDemote) != 0 {
		t.Fatalf("demote events = %d, want 0", events.count(event.KindDemote))
	}
}

// TestFetchRingMissOnFailureSingleCall 覆盖单成员环读失败（D281）：返回未命中，
// 远端读只发生一次，不重复读同一节点。
func TestFetchRingMissOnFailureSingleCall(t *testing.T) {
	peer := &failingPeer{}
	cl := remote.New(remote.Options{
		NodeID:   "node-1",
		Members:  []string{"remote-1"},
		NodeSpec: testSpec(),
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			return peer, func() error { return nil }, nil
		},
	})
	defer func() { _ = cl.Close() }()
	data, ok := cl.FetchRing(context.Background(), blocktest.Key("hash-miss"))
	if ok || data != nil {
		t.Errorf("remote read on failure = ok %v, want miss", ok)
	}
	if n := peer.callCount(); n != 1 {
		t.Fatalf("remote get calls = %d, want 1", n)
	}
}

// TestRemoteLogHooks 覆盖入口写与入口读的打点（D281）：写日志带 acks、rf、min_ack、
// result 与耗时，读日志带 first_target、fallback、result 与耗时；环重建每次构造一条。
func TestRemoteLogHooks(t *testing.T) {
	nodeSpec := testSpec()
	logs := &logSpy{}
	peer := startTestNode(t, "remote-1", nodeSpec, 64*4096, nil)

	baseDial := peer.dialOf()
	ok := remote.New(remote.Options{
		NodeID:   "node-1",
		Members:  []string{"remote-1"},
		NodeSpec: nodeSpec,
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			cl, closeFn, err := baseDial(addr)
			if err != nil {
				return nil, nil, err
			}
			// 注入延迟让耗时进入毫秒刻度，duration_ms 断言不依赖机器快慢。
			time.Sleep(3 * time.Millisecond)
			return cl, closeFn, nil
		},
		Log: telemetry.NewWithHook(logs.record),
	})
	defer func() { _ = ok.Close() }()
	rings := logs.byMsg("remote ring rebuilt")
	if len(rings) != 1 || rings[0].f.NodesCount != 1 {
		t.Fatalf("ring logs = %+v, want one with node_count 1", rings)
	}

	if _, err := ok.PlaceBlock(context.Background(), blocktest.Key("hash-log"), bytes.Repeat([]byte{0x7}, testBlockBytes)); err != nil {
		t.Fatalf("place: %v", err)
	}
	sunk := logs.byMsg("storage sink")
	if len(sunk) != 1 {
		t.Fatalf("storage sink logs = %d, want 1", len(sunk))
	}
	if sunk[0].level != "info" || sunk[0].f.Target != "remote-1" || sunk[0].f.Result != "sunk" ||
		sunk[0].f.Acks != 1 || sunk[0].f.MinAck != 1 || sunk[0].f.ReplicationFactor != 1 {
		t.Errorf("storage sink log = %+v", sunk[0].f)
	}
	if sunk[0].f.DurationMs < 3 || !strings.Contains(sunk[0].line, `"duration_ms":`) ||
		!strings.Contains(sunk[0].line, `"acks":1`) || !strings.Contains(sunk[0].line, `"min_ack":1`) {
		t.Errorf("storage sink log line = %s", sunk[0].line)
	}

	if data, hit := ok.FetchRing(context.Background(), blocktest.Key("hash-log")); !hit || !bytes.Equal(data, bytes.Repeat([]byte{0x7}, testBlockBytes)) {
		t.Fatalf("fetch = hit %v", hit)
	}
	hits := logs.byMsg("storage fetch")
	if len(hits) != 1 || hits[0].f.Result != "hit" || hits[0].f.FirstTarget != "remote-1" || hits[0].f.Fallback != 0 {
		t.Errorf("storage fetch hit log = %+v", hits)
	}

	bad := remote.New(remote.Options{
		NodeID:   "node-1",
		Members:  []string{"dead-1"},
		NodeSpec: nodeSpec,
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			time.Sleep(3 * time.Millisecond)
			return nil, nil, errors.New("peer unreachable")
		},
		Log: telemetry.NewWithHook(logs.record),
	})
	defer func() { _ = bad.Close() }()
	if _, err := bad.PlaceBlock(context.Background(), blocktest.Key("hash-fail"), make([]byte, testBlockBytes)); err == nil {
		t.Fatal("place on dead peer = success, want error")
	}
	failed := logs.byMsg("storage sink")
	if len(failed) != 2 {
		t.Fatalf("storage sink logs total = %d, want 2", len(failed))
	}
	if failed[1].level != "warn" || failed[1].f.Result != "fallback" || failed[1].f.DurationMs < 3 {
		t.Errorf("fallback sink log = %+v", failed[1].f)
	}
	if _, hit := bad.FetchRing(context.Background(), blocktest.Key("hash-fail")); hit {
		t.Error("fetch on dead peer = hit, want miss")
	}
	reads := logs.byMsg("storage fetch")
	if len(reads) != 2 || reads[1].level != "warn" || reads[1].f.Result != "miss" || reads[1].f.FirstTarget != "dead-1" {
		t.Errorf("miss fetch log = %+v", reads)
	}
}

// TestPlaceBlockWritesAllReplicasAndDemotesOnce 覆盖 RF=2 时两个目标都写入（D281）：
// Replicas 选出的两个节点各存一份，第三个节点不存，demote 事件只发一次。
func TestPlaceBlockWritesAllReplicasAndDemotesOnce(t *testing.T) {
	nodeSpec := testSpec()
	events := &eventSpy{}
	n1 := startTestNode(t, "rf-1", nodeSpec, 64*4096, nil)
	n2 := startTestNode(t, "rf-2", nodeSpec, 64*4096, nil)
	n3 := startTestNode(t, "rf-3", nodeSpec, 64*4096, nil)
	nodes := []string{"rf-1", "rf-2", "rf-3"}
	cl := remote.New(remote.Options{
		NodeID:            "node-1",
		Members:           nodes,
		NodeSpec:          nodeSpec,
		Dial:              dialNodes(n1, n2, n3),
		Emit:              events.record,
		ReplicationFactor: 2,
	})
	defer func() { _ = cl.Close() }()
	data := bytes.Repeat([]byte{0x3}, testBlockBytes)
	acks, err := cl.PlaceBlock(context.Background(), blocktest.Key("hash-rf2"), data)
	if err != nil || acks != 2 {
		t.Fatalf("place = acks %d, err %v; want 2, nil", acks, err)
	}
	targets := remote.NewRing(nodes, nil).Replicas(blocktest.Key("hash-rf2"), 2)
	if len(targets) != 2 {
		t.Fatalf("replicas = %v, want 2", targets)
	}
	byID := map[string]*testNode{"rf-1": n1, "rf-2": n2, "rf-3": n3}
	for _, target := range targets {
		resp, err := byID[target].Client.GetBlock(context.Background(), &api.GetBlockRequest{BlockKey: blocktest.Obj("hash-rf2").ToProto(), Spec: kvSpecProto(nodeSpec)})
		if err != nil {
			t.Fatalf("replica %s get: %v", target, err)
		}
		if !bytes.Equal(resp.BlockData, data) {
			t.Errorf("replica %s bytes differ", target)
		}
	}
	if events.count(event.KindDemote) != 1 {
		t.Fatalf("demote events = %d, want 1", events.count(event.KindDemote))
	}
}

// TestPlaceBlockPartialReplicaKeepsGoingAndDemotesOnce 覆盖一个副本失败另一个成功
// （D281）：成功数 1 达到 min_ack=1，回成功，日志 result=partial，demote 只发一次。
func TestPlaceBlockPartialReplicaKeepsGoingAndDemotesOnce(t *testing.T) {
	nodeSpec := testSpec()
	events := &eventSpy{}
	logs := &logSpy{}
	n1 := startTestNode(t, "part-1", nodeSpec, 64*4096, nil)
	n2 := startTestNode(t, "part-2", nodeSpec, 64*4096, nil)
	nodes := []string{"part-1", "part-2"}
	base := dialNodes(n1, n2)
	failing := &failingPeer{}
	first := remote.NewRing(nodes, nil).Replicas(blocktest.Key("hash-partial"), 2)[0]
	cl := remote.New(remote.Options{
		NodeID:            "node-1",
		Members:           nodes,
		NodeSpec:          nodeSpec,
		ReplicationFactor: 2,
		MinAck:            1,
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			if addr == first {
				return failing, func() error { return nil }, nil
			}
			return base(addr)
		},
		Emit: events.record,
		Log:  telemetry.NewWithHook(logs.record),
	})
	defer func() { _ = cl.Close() }()
	acks, err := cl.PlaceBlock(context.Background(), blocktest.Key("hash-partial"), bytes.Repeat([]byte{0x4}, testBlockBytes))
	if err != nil || acks != 1 {
		t.Fatalf("place = acks %d, err %v; want 1, nil", acks, err)
	}
	sunk := logs.byMsg("storage sink")
	if len(sunk) != 1 || sunk[0].f.Result != "partial" || sunk[0].f.Target == first {
		t.Fatalf("partial sink log = %+v", sunk)
	}
	if events.count(event.KindDemote) != 1 {
		t.Fatalf("demote events = %d, want 1", events.count(event.KindDemote))
	}
}

// TestFetchRingFallsBackToSecondReplica 覆盖首选副本不可达时按成员顺序读回退（D281）：
// 第二个成员命中，首个成员只尝试一次。
func TestFetchRingFallsBackToSecondReplica(t *testing.T) {
	nodeSpec := testSpec()
	n1 := startTestNode(t, "fb-1", nodeSpec, 64*4096, nil)
	n2 := startTestNode(t, "fb-2", nodeSpec, 64*4096, nil)
	n3 := startTestNode(t, "fb-3", nodeSpec, 64*4096, nil)
	nodes := []string{"fb-1", "fb-2", "fb-3"}
	base := dialNodes(n1, n2, n3)
	data := bytes.Repeat([]byte{0x6}, testBlockBytes)
	failing := &failingPeer{}
	first := remote.NewRing(nodes, nil).Replicas(blocktest.Key("hash-fallback"), 2)[0]
	dial := func(addr string) (api.BlockStoreClient, func() error, error) {
		if addr == first {
			return failing, func() error { return nil }, nil
		}
		return base(addr)
	}
	seed := remote.New(remote.Options{NodeID: "node-1", Members: nodes, NodeSpec: nodeSpec, Dial: base, ReplicationFactor: 2})
	defer func() { _ = seed.Close() }()
	if acks, err := seed.PlaceBlock(context.Background(), blocktest.Key("hash-fallback"), data); err != nil || acks != 2 {
		t.Fatalf("seed place = acks %d, err %v", acks, err)
	}
	cl := remote.New(remote.Options{NodeID: "node-1", Members: nodes, NodeSpec: nodeSpec, Dial: dial, ReplicationFactor: 2})
	defer func() { _ = cl.Close() }()
	got, ok := cl.FetchRing(context.Background(), blocktest.Key("hash-fallback"))
	if !ok || !bytes.Equal(got, data) {
		t.Fatalf("fallback read = ok %v, bytes equal %v", ok, bytes.Equal(got, data))
	}
	if n := failing.callCount(); n != 1 {
		t.Fatalf("first replica get calls = %d, want 1", n)
	}
}

// TestCrossNodeSinkAndReadOverBufconn 覆盖双进程加临时目录加注入传输模拟跨机：
// 本地角色经入口 StoreBlock 下沉，远端角色按环放置并通过 FetchBlock 回源，读回
// 字节与写入一致（D281）。
func TestCrossNodeSinkAndReadOverBufconn(t *testing.T) {
	nodeSpec := testSpec()
	events := &eventSpy{}
	// 远端存储机节点进程组件（D55）：入口环客户端自连本节点，建环成员只含自身。
	var nodeB *testNode
	ringCl := remote.New(remote.Options{
		NodeID:            "remote-b",
		Members:           []string{"remote-b"},
		NodeSpec:          nodeSpec,
		Emit:              events.record,
		ReplicationFactor: 1,
		MinAck:            1,
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			if nodeB == nil || addr != "remote-b" {
				return nil, nil, fmt.Errorf("unknown remote node %s", addr)
			}
			return nodeB.Client, func() error { return nil }, nil
		},
	})
	defer func() { _ = ringCl.Close() }()
	nodeB = startTestNodeWithEntry(t, "remote-b", nodeSpec, 64*4096, ringCl)
	// 引擎同机存储节点进程组件（D55）：本地角色只持有入口客户端。
	entryCl := remote.New(remote.Options{
		NodeID:   "node-a",
		Entries:  []string{"remote-b"},
		NodeSpec: nodeSpec,
		Dial:     nodeB.dialOf(),
	})
	defer func() { _ = entryCl.Close() }()
	nodeA := startTestNode(t, "node-a", nodeSpec, 64*4096, entryCl)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	data := make([]byte, testBlockBytes)
	for i := range data {
		data[i] = byte(i)
	}
	if _, err := nodeA.Client.PutBlock(ctx, &api.PutBlockRequest{
		NodeId:    "node-a",
		BlockKey:  blocktest.Obj("hash-cross").ToProto(),
		Spec:      kvSpecProto(nodeSpec),
		BlockData: data,
	}); err != nil {
		t.Fatalf("local put: %v", err)
	}
	acks, err := entryCl.StoreEntry(ctx, blocktest.Key("hash-cross"), data)
	if err != nil || acks != 1 {
		t.Fatalf("entry store = acks %d, err %v; want 1, nil", acks, err)
	}
	got, ok := entryCl.FetchEntry(ctx, blocktest.Key("hash-cross"))
	if !ok {
		t.Fatal("cross-node read = miss, want hit")
	}
	if !bytes.Equal(got, data) {
		t.Error("cross-node read back bytes differ from written")
	}
	resp, err := nodeB.Client.GetBlock(ctx, &api.GetBlockRequest{BlockKey: blocktest.Obj("hash-cross").ToProto(), Spec: kvSpecProto(nodeSpec)})
	if err != nil {
		t.Fatalf("peer direct get: %v", err)
	}
	if !bytes.Equal(resp.BlockData, data) {
		t.Error("peer stored bytes differ from written")
	}
	// 同主机段保留：回收按普通驱逐流程由装配方编排，同主机读回仍成功。
	if _, _, err := nodeA.Store.Get(blocktest.Key("hash-cross")); err != nil {
		t.Errorf("local segment after store = %v, want retained", err)
	}
	if events.count(event.KindDemote) != 1 {
		t.Errorf("demote events = %d, want 1", events.count(event.KindDemote))
	}
}

// TestRemoteClientCarriesToken 覆盖节点互调鉴权（D283）：配置 Token 时入口与环内
// 请求都带 Bearer metadata 并通过校验；未配置时入口按 Unauthenticated 拒绝，读回
// 按未命中。
func TestRemoteClientCarriesToken(t *testing.T) {
	nodeSpec := testSpec()
	var seen string
	interceptor := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		values := md.Get("authorization")
		if len(values) == 0 || values[0] != "Bearer peer-token" {
			return nil, status.Error(codes.Unauthenticated, "missing token")
		}
		seen = values[0]
		return handler(ctx, req)
	}
	var peer *testNode
	ringCl := remote.New(remote.Options{
		NodeID:            "remote-1",
		Members:           []string{"remote-1"},
		NodeSpec:          nodeSpec,
		ReplicationFactor: 1,
		MinAck:            1,
		Token:             "peer-token",
		Dial: func(addr string) (api.BlockStoreClient, func() error, error) {
			if peer == nil || addr != "remote-1" {
				return nil, nil, fmt.Errorf("unknown remote node %s", addr)
			}
			return peer.Client, func() error { return nil }, nil
		},
	})
	defer func() { _ = ringCl.Close() }()
	peer = startTestNodeWithEntryInterceptor(t, "remote-1", nodeSpec, 64*4096, ringCl, interceptor)
	cl := remote.New(remote.Options{
		NodeID:   "node-1",
		Entries:  []string{"remote-1"},
		NodeSpec: nodeSpec,
		Dial:     peer.dialOf(),
		Token:    "peer-token",
	})
	defer func() { _ = cl.Close() }()
	data := bytes.Repeat([]byte{0x33}, testBlockBytes)
	acks, err := cl.StoreEntry(context.Background(), blocktest.Key("hash-token"), data)
	if err != nil || acks != 1 {
		t.Fatalf("entry store with token = acks %d, err %v; want 1, nil", acks, err)
	}
	if seen != "Bearer peer-token" {
		t.Fatalf("peer saw authorization = %q, want Bearer peer-token", seen)
	}

	// 环内放置走 PutBlock，环内回退读走 GetBlock，两处同样携带 token（D316）。
	seen = ""
	acks, err = ringCl.PlaceBlock(context.Background(), blocktest.Key("hash-place"), data)
	if err != nil || acks != 1 {
		t.Fatalf("place with token = acks %d, err %v; want 1, nil", acks, err)
	}
	if seen != "Bearer peer-token" {
		t.Fatalf("peer saw PutBlock authorization = %q, want Bearer peer-token", seen)
	}
	seen = ""
	if _, ok := ringCl.FetchRing(context.Background(), blocktest.Key("hash-token")); !ok {
		t.Fatal("FetchRing with token = miss, want hit")
	}
	if seen != "Bearer peer-token" {
		t.Fatalf("peer saw GetBlock authorization = %q, want Bearer peer-token", seen)
	}

	noToken := remote.New(remote.Options{
		NodeID:   "node-1",
		Entries:  []string{"remote-1"},
		NodeSpec: nodeSpec,
		Dial:     peer.dialOf(),
	})
	defer func() { _ = noToken.Close() }()
	if _, ok := noToken.FetchEntry(context.Background(), blocktest.Key("hash-token")); ok {
		t.Fatal("FetchEntry without token = hit, want miss after Unauthenticated")
	}
}
