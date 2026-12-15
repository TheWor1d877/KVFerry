package event

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
)

// fakeDecision 是事件流测试的决策端替身（D41）：按确认上限回 ack，可在指定条数后断流。
type fakeDecision struct {
	api.UnimplementedStorageReporterServer
	client    api.StorageReporterClient
	mu        sync.Mutex
	acked     int64
	ackLimit  int64
	dropAt    int
	dropped   bool
	conns     [][]*api.StorageEvent
	tokens    []string
	nodeIDs   []string
	connReady chan struct{}
	gsrv      *grpc.Server
	conn      *grpc.ClientConn
}

// stopFake 停掉决策端替身服务与连接：客户端保留，open 调用按不可达失败。
func (f *fakeDecision) stopFake() {
	if f.gsrv != nil {
		f.gsrv.Stop()
	}
	if f.conn != nil {
		f.conn.Close()
	}
}

func (f *fakeDecision) StreamEvents(stream api.StorageReporter_StreamEventsServer) error {
	token, nodeID := "", ""
	if md, ok := metadata.FromIncomingContext(stream.Context()); ok {
		if values := md.Get("authorization"); len(values) > 0 {
			token = values[0]
		}
		if values := md.Get("x-kvferry-node-id"); len(values) > 0 {
			nodeID = values[0]
		}
	}
	f.mu.Lock()
	idx := len(f.conns)
	f.conns = append(f.conns, nil)
	f.tokens = append(f.tokens, token)
	f.nodeIDs = append(f.nodeIDs, nodeID)
	f.mu.Unlock()
	if f.connReady != nil {
		f.connReady <- struct{}{}
	}
	for {
		ev, err := stream.Recv()
		if err != nil {
			return err
		}
		f.mu.Lock()
		f.conns[idx] = append(f.conns[idx], ev)
		// dropAt 只对首次连接生效，断流一次后后续连接完整收事件。
		drop := f.dropAt > 0 && !f.dropped && len(f.conns[idx]) >= f.dropAt
		if drop {
			f.dropped = true
		}
		// ackLimit 非正表示全部确认，正数表示确认上限。
		if ev.GetSeq() > f.acked && (f.ackLimit <= 0 || ev.GetSeq() <= f.ackLimit) {
			f.acked = ev.GetSeq()
		}
		ackVal := f.acked
		f.mu.Unlock()
		if err := stream.Send(&api.EventAck{LastConfirmedSeq: ackVal}); err != nil {
			return err
		}
		if drop {
			return errors.New("connection dropped")
		}
	}
}

func (f *fakeDecision) connCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.conns)
}

func (f *fakeDecision) connEvents(i int) []*api.StorageEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	if i >= len(f.conns) {
		return nil
	}
	return append([]*api.StorageEvent(nil), f.conns[i]...)
}

func (f *fakeDecision) connToken(i int) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if i >= len(f.tokens) {
		return ""
	}
	return f.tokens[i]
}

func (f *fakeDecision) connNodeID(i int) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if i >= len(f.nodeIDs) {
		return ""
	}
	return f.nodeIDs[i]
}

func startFake(t *testing.T, f *fakeDecision) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gsrv := grpc.NewServer()
	api.RegisterStorageReporterServer(gsrv, f)
	go func() { _ = gsrv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		gsrv.Stop()
	})
	f.client = api.NewStorageReporterClient(conn)
	f.gsrv = gsrv
	f.conn = conn
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// TestAckAdvancesConfirm 覆盖决策回确认序号推进续传位点（D41、D47）。
func TestAckAdvancesConfirm(t *testing.T) {
	f := &fakeDecision{}
	startFake(t, f)
	b := NewBuffer("node-1", 0, t.TempDir(), nil)
	s := NewStream("node-1", b, f.client, nil, StreamOptions{Backoff: 10 * time.Millisecond, Tick: 5 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)

	for i := 0; i < 3; i++ {
		b.Consume(segment.Event{Kind: KindRegister, BlockHash: "h", SegmentSeq: int64(i)})
	}
	waitFor(t, "ack 3", func() bool { return b.Acked() == 3 })
	if got, _ := b.Take(); len(got) != 0 {
		t.Fatalf("pending after ack 3 = %d events, want 0", len(got))
	}
}

// TestStreamEventsSendsBearerToken 覆盖流式 RPC 鉴权（D315）：StreamEvents
// 打开流时携带 authorization: Bearer metadata。
func TestStreamEventsSendsBearerToken(t *testing.T) {
	f := &fakeDecision{connReady: make(chan struct{}, 1)}
	startFake(t, f)
	b := NewBuffer("node-1", 0, t.TempDir(), nil)
	s := NewStream("node-1", b, f.client, nil, StreamOptions{
		Backoff: 10 * time.Millisecond,
		Tick:    5 * time.Millisecond,
		Token:   "rpc-secret",
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)

	select {
	case <-f.connReady:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for StreamEvents")
	}
	if got, want := f.connToken(0), "Bearer rpc-secret"; got != want {
		t.Fatalf("authorization = %q, want %q", got, want)
	}
}

// TestStreamEventsSendsNodeIDMetadataOnEmptyBuffer 覆盖空缓冲建流也带节点标识
// （D320）：事件流打开即随 metadata 发送 `x-kvferry-node-id`，不依赖首条事件。
func TestStreamEventsSendsNodeIDMetadataOnEmptyBuffer(t *testing.T) {
	f := &fakeDecision{connReady: make(chan struct{}, 1)}
	startFake(t, f)
	b := NewBuffer("node-7", 0, t.TempDir(), nil)
	s := NewStream("node-7", b, f.client, nil, StreamOptions{
		Backoff: 10 * time.Millisecond,
		Tick:    5 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)

	select {
	case <-f.connReady:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for StreamEvents")
	}
	if got, want := f.connNodeID(0), "node-7"; got != want {
		t.Fatalf("x-kvferry-node-id = %q, want %q", got, want)
	}
	if got, _ := b.Take(); len(got) != 0 {
		t.Fatalf("empty buffer sent %d events, want 0", len(got))
	}
}

// TestReconnectResumesFromAck 覆盖断线从确认 seq 续传与断线写 offline 事件（D41、D47、D51）。
func TestReconnectResumesFromAck(t *testing.T) {
	f := &fakeDecision{ackLimit: 2, dropAt: 3, connReady: make(chan struct{}, 8)}
	startFake(t, f)
	b := NewBuffer("node-1", 0, t.TempDir(), nil)
	s := NewStream("node-1", b, f.client, nil, StreamOptions{Backoff: 10 * time.Millisecond, Tick: 5 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)

	for i := 0; i < 5; i++ {
		b.Consume(segment.Event{Kind: KindRegister, BlockHash: "h", SegmentSeq: int64(i)})
	}
	waitFor(t, "ack 2", func() bool { return b.Acked() == 2 })
	// 第一连接收到 seq 1、2、3 后被决策端断流；断线后 offline 事件进入缓冲（seq 6）。
	waitFor(t, "offline event buffered", func() bool { return b.LastSeq() == 6 })
	waitFor(t, "second connection", func() bool { return f.connCount() >= 2 })
	waitFor(t, "second connection events", func() bool {
		evs := f.connEvents(1)
		return len(evs) > 0 && evs[0].Seq == 3
	})
	evs := f.connEvents(1)
	if evs[0].Seq != 3 {
		t.Fatalf("resume starts at seq %d, want 3", evs[0].Seq)
	}
	for _, ev := range evs {
		if ev.Seq <= 2 {
			t.Errorf("confirmed event seq %d resent after reconnect", ev.Seq)
		}
	}
	last := evs[len(evs)-1]
	if last.Kind != KindOffline || last.Seq != 6 {
		t.Fatalf("last resent event = kind %s seq %d, want offline at seq 6", last.Kind, last.Seq)
	}
}

// TestOpenFailureDoesNotBufferOffline 覆盖连接从未建立时 offline 不入缓冲（D47
// offline 断线语义的边界）：决策不可达的 open 失败重试只记断连打点，不产生
// offline 事件——重复 offline 会挤占环形缓冲触发 resync，装置轮转期间决策
// 按轮重启的重试窗口可达数十秒，逐秒写 offline 会把未确认事件覆盖丢失。
func TestOpenFailureDoesNotBufferOffline(t *testing.T) {
	f := &fakeDecision{}
	startFake(t, f)
	f.stopFake()
	b := NewBuffer("node-1", 0, t.TempDir(), nil)
	s := NewStream("node-1", b, f.client, nil, StreamOptions{Backoff: 5 * time.Millisecond, Tick: 5 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)
	for i := 0; i < 3; i++ {
		b.Consume(segment.Event{Kind: KindRegister, BlockHash: "h", SegmentSeq: int64(i)})
	}
	// 连续 open 失败按退避重试多轮后缓冲 seq 仍是入队事件本身，无 offline 追加。
	time.Sleep(60 * time.Millisecond)
	if got := b.LastSeq(); got != 3 {
		t.Fatalf("last seq = %d, want 3 (no offline buffered on open failure)", got)
	}
}

// TestNextStreamBackoffGrowsAndCaps 覆盖重连退避按两倍递增并封顶（D318）。
func TestNextStreamBackoffGrowsAndCaps(t *testing.T) {
	base := 10 * time.Millisecond
	capDelay := 50 * time.Millisecond
	if got := nextStreamBackoff(base, capDelay); got != 20*time.Millisecond {
		t.Fatalf("next(%v) = %v, want 20ms", base, got)
	}
	if got := nextStreamBackoff(20*time.Millisecond, capDelay); got != 40*time.Millisecond {
		t.Fatalf("next(20ms) = %v, want 40ms", got)
	}
	if got := nextStreamBackoff(40*time.Millisecond, capDelay); got != capDelay {
		t.Fatalf("next(40ms) = %v, want cap 50ms", got)
	}
	if got := nextStreamBackoff(capDelay, capDelay); got != capDelay {
		t.Fatalf("next(cap) = %v, want cap 50ms", got)
	}
}

// TestStreamReconnectsAfterOpenFailure 覆盖决策不可达期间连续打开流失败按退避重试、
// 决策恢复后自动建立新连接并续传未确认事件（D47、D51、D318）。
func TestStreamReconnectsAfterOpenFailure(t *testing.T) {
	f := &fakeDecision{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := lis.Addr().String()
	lis.Close()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	f.client = api.NewStorageReporterClient(conn)
	b := NewBuffer("node-1", 0, t.TempDir(), nil)
	s := NewStream("node-1", b, f.client, nil, StreamOptions{
		Backoff:    10 * time.Millisecond,
		MaxBackoff: 40 * time.Millisecond,
		Tick:       5 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)
	b.Consume(segment.Event{Kind: KindRegister, BlockHash: "h", SegmentSeq: 0})
	// 决策端口关闭期间多次打开流失败：按退避重试且不写 offline 事件。
	time.Sleep(120 * time.Millisecond)
	if got := b.LastSeq(); got != 1 {
		t.Fatalf("last seq while unreachable = %d, want 1 (no offline buffered)", got)
	}
	// 决策恢复：重新监听同一地址，事件流自动重连并续传未确认事件。
	lis2, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("relisten %s: %v", addr, err)
	}
	gsrv := grpc.NewServer()
	api.RegisterStorageReporterServer(gsrv, f)
	go func() { _ = gsrv.Serve(lis2) }()
	t.Cleanup(func() {
		gsrv.Stop()
		_ = lis2.Close()
	})
	waitFor(t, "reconnected after decision returns", func() bool { return f.connCount() >= 1 })
	waitFor(t, "buffered event acked after reconnect", func() bool { return b.Acked() == 1 })
	if evs := f.connEvents(0); len(evs) == 0 || evs[0].Seq != 1 {
		t.Fatalf("reconnected events = %+v, want first event seq 1", evs)
	}
}

// TestResyncFlagPropagates 覆盖缓冲不足置 resync 后出网事件带标记，清除后状态复位（D47）。
func TestResyncFlagPropagates(t *testing.T) {
	f := &fakeDecision{}
	startFake(t, f)
	b := NewBuffer("node-1", 2, t.TempDir(), nil)
	s := NewStream("node-1", b, f.client, nil, StreamOptions{Backoff: 10 * time.Millisecond, Tick: 5 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)

	for i := 0; i < 3; i++ {
		b.Consume(segment.Event{Kind: KindRegister, BlockHash: "h", SegmentSeq: int64(i)})
	}
	waitFor(t, "flagged events delivered", func() bool {
		for _, ev := range f.connEvents(0) {
			if ev.Resync {
				return true
			}
		}
		return false
	})
	waitFor(t, "all events acked", func() bool { return b.Acked() == 3 })
	// 环已满，之后任何新写入都覆盖最旧并按契约重新置位；此处只验证清除生效（D47）。
	b.ClearResync()
	if b.ResyncPending() {
		t.Fatal("resync must be cleared after clear")
	}
}
