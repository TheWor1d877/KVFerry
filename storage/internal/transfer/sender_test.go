package transfer

import (
	"bytes"
	"errors"

	"hash/crc32"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/internal/block"
	"github.com/TheWor1d877/KVFerry/storage/internal/blocktest"
	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/spec"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// canon 把裸块哈希拼成三段键规范形态（D313）：数据通道帧头放裸哈希，
// 段层与读缓存按三段键存取。
func canon(hash string) string {
	return block.Key{LayoutID: blocktest.LayoutID, Hash: hash}.Canonical()
}

// newSegmentFixture 建一个只有一个已写段的最小存储，返回段文件、块哈希、
// 块字节、数据偏移与块长度。块取 4 KiB，便于页对齐断言。
func newSegmentFixture(t *testing.T) (*segment.Store, string, []byte, int64, int64) {
	t.Helper()
	dir := t.TempDir()
	sp := spec.KVCacheSpec{BlockBytes: 4096, KVPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 4096}
	st, err := segment.Open(dir, "node-1", sp, 4096*16, segment.Options{})
	if err != nil {
		t.Fatalf("open segment store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	data := make([]byte, sp.BlockBytes)
	for i := range data {
		data[i] = byte(i % 251)
	}
	hash := blocktest.Obj("block-1").Hash
	if _, _, err := st.Put(canon(hash), data); err != nil {
		t.Fatalf("put block: %v", err)
	}
	_, off, n, ok := st.Lookup(canon(hash))
	if !ok {
		t.Fatalf("lookup block after put")
	}
	return st, hash, data, off, n
}

// startBlockConn 建立一条真实 TCP 回环连接，返回服务端与客户端两端。
func startBlockConn(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	type accepted struct {
		c   net.Conn
		err error
	}
	ch := make(chan accepted, 1)
	go func() {
		c, err := ln.Accept()
		ch <- accepted{c, err}
	}()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	got := <-ch
	if got.err != nil {
		t.Fatalf("accept: %v", got.err)
	}
	t.Cleanup(func() {
		_ = got.c.Close()
		_ = client.Close()
	})
	return got.c, client
}

func readTransferFrame(t *testing.T, c net.Conn, maxBlockBytes uint32) Frame {
	t.Helper()
	head := make([]byte, FrameHeaderSize)
	if _, err := io.ReadFull(c, head); err != nil {
		t.Fatalf("read frame header: %v", err)
	}
	h, err := decodeHeader(head)
	if err != nil {
		t.Fatalf("decode frame header: %v", err)
	}
	buf := head
	if h.Type == FrameData && h.Length > 0 {
		data := make([]byte, h.Length)
		if _, err := io.ReadFull(c, data); err != nil {
			t.Fatalf("read frame payload: %v", err)
		}
		buf = append(head, data...)
	}
	f, err := Decode(buf, maxBlockBytes)
	if err != nil {
		t.Fatalf("decode frame: %v", err)
	}
	return f
}

// TestSendfileServesBlockBytes 走 Server 与默认 sendfile，断言收到的数据帧
// 字节与段文件区间一致、CRC32C 正确。
func TestSendfileServesBlockBytes(t *testing.T) {
	st, hash, data, off, n := newSegmentFixture(t)
	snd := NewSender(st, cache.New(0), 1<<20, telemetry.New())
	_, ln, _ := startTestServer(t, 1<<20, snd)
	c := dialTestServer(t, ln)

	req := Frame{Type: FrameRequest, BlockID: hash, SegmentOffset: off}
	if _, err := c.Write(mustEncode(t, req)); err != nil {
		t.Fatalf("write request frame: %v", err)
	}
	got := readTransferFrame(t, c, 1<<20)
	if got.Type != FrameData {
		t.Fatalf("frame type = %d, want data", got.Type)
	}
	if got.BlockID != hash || got.SegmentOffset != off || got.Length != uint32(n) {
		t.Fatalf("frame header = %+v", got)
	}
	if !bytes.Equal(got.Data, data) {
		t.Fatalf("received bytes differ from segment data")
	}
	if want := crc32.Checksum(data, crc32cTable); got.CRC32C != want {
		t.Fatalf("crc32c = 0x%08x, want 0x%08x", got.CRC32C, want)
	}

	// 发确认帧，让 Sender 走一次确认分支。
	if _, err := c.Write(mustEncode(t, Frame{Type: FrameAck, Result: ResultOK, BlockID: hash})); err != nil {
		t.Fatalf("write ack frame: %v", err)
	}
}

// TestSendfileShortWriteLoop 用永远短写的分块函数验证循环补发，断言总字节一致。
func TestSendfileShortWriteLoop(t *testing.T) {
	const total int64 = 1 << 20
	var sent int64
	calls := 0
	chunk := func(rel, remaining int64) (int64, error) {
		calls++
		n := remaining
		if n > 7777 {
			n = 7777
		}
		if sent+n > total {
			n = total - sent
		}
		sent += n
		return n, nil
	}
	if err := sendRange(total, chunk); err != nil {
		t.Fatalf("sendRange: %v", err)
	}
	if sent != total {
		t.Fatalf("sent = %d, want %d", sent, total)
	}
	if calls < 2 {
		t.Fatalf("calls = %d, want at least 2 short writes", calls)
	}
}

// TestSendfileFadviseAfterCompleteAligned 断言 fadvise 在全部发送完成后才调用，
// 且区间按页向外取整。发送过程中调用记为失败。
func TestSendfileFadviseAfterCompleteAligned(t *testing.T) {
	st, hash, data, off, n := newSegmentFixture(t)
	snd := NewSender(st, cache.New(0), 1<<20, telemetry.New())

	var mu sync.Mutex
	var order []string
	fadviseCalls := 0
	midSendFadvise := false
	var fOff, fLen int64

	snd.sendFileFn = func(conn net.Conn, file *os.File, o, length int64) (int64, error) {
		mu.Lock()
		if fadviseCalls != 0 {
			midSendFadvise = true
		}
		order = append(order, "sendfile")
		mu.Unlock()
		buf := make([]byte, length)
		if _, err := file.ReadAt(buf, o); err != nil {
			return 0, err
		}
		if err := writeFull(conn, buf); err != nil {
			return 0, err
		}
		return length, nil
	}
	snd.fadviseFn = func(fd int, o, length int64) error {
		mu.Lock()
		defer mu.Unlock()
		fadviseCalls++
		fOff, fLen = o, length
		order = append(order, "fadvise")
		return nil
	}

	serverConn, clientConn := startBlockConn(t)
	drained := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, clientConn)
		close(drained)
	}()
	req := Frame{Type: FrameRequest, BlockID: hash, SegmentOffset: off}
	if err := snd.sendBlock(serverConn, "conn-test", req); err != nil {
		t.Fatalf("sendBlock: %v", err)
	}
	_ = clientConn.Close()
	<-drained

	mu.Lock()
	defer mu.Unlock()
	if midSendFadvise {
		t.Fatal("fadvise called before send finished")
	}
	if fadviseCalls != 1 {
		t.Fatalf("fadvise calls = %d, want 1", fadviseCalls)
	}
	page := int64(os.Getpagesize())
	wantStart := off / page * page
	wantEnd := (off + n + page - 1) / page * page
	if fOff != wantStart || fLen != wantEnd-wantStart {
		t.Fatalf("fadvise range = [%d,%d), want [%d,%d)", fOff, fOff+fLen, wantStart, wantEnd)
	}
	if len(order) != 2 || order[0] != "sendfile" || order[1] != "fadvise" {
		t.Fatalf("call order = %v, want [sendfile fadvise]", order)
	}
	_ = data
}

// fakeZeroCopy 记录 DRAM 命中分派，不碰内核错误队列。
type fakeZeroCopy struct {
	conn  net.Conn
	calls *int
}

func (f *fakeZeroCopy) Send(hash string, header, data []byte) error {
	*f.calls++
	if err := writeFull(f.conn, header); err != nil {
		return err
	}
	return writeFull(f.conn, data)
}

func (f *fakeZeroCopy) Completed() int64 { return int64(*f.calls) }
func (f *fakeZeroCopy) Close()           {}

// TestSendfileDispatchDramUsesZeroCopy 预置 LRU 命中块，断言走 zerocopy 而不走 sendfile。
func TestSendfileDispatchDramUsesZeroCopy(t *testing.T) {
	st, hash, data, off, n := newSegmentFixture(t)
	lru := cache.New(int64(n) * 4)
	lru.Put(canon(hash), data)
	snd := NewSender(st, lru, 1<<20, telemetry.New())

	zeroCopyCalls, sendfileCalls := 0, 0
	snd.sendFileFn = func(conn net.Conn, file *os.File, o, length int64) (int64, error) {
		sendfileCalls++
		return readWriteRange(conn, file, o, length)
	}
	snd.newZeroCopyFn = func(conn *net.TCPConn, _ *cache.LRU) (zeroCopySession, error) {
		return &fakeZeroCopy{conn: conn, calls: &zeroCopyCalls}, nil
	}

	serverConn, clientConn := startBlockConn(t)
	gotCh := make(chan struct {
		f   Frame
		err error
	}, 1)
	go func() {
		head := make([]byte, FrameHeaderSize)
		if _, err := io.ReadFull(clientConn, head); err != nil {
			gotCh <- struct {
				f   Frame
				err error
			}{err: err}
			return
		}
		h, err := decodeHeader(head)
		if err != nil {
			gotCh <- struct {
				f   Frame
				err error
			}{err: err}
			return
		}
		buf := head
		if h.Type == FrameData && h.Length > 0 {
			payload := make([]byte, h.Length)
			if _, err := io.ReadFull(clientConn, payload); err != nil {
				gotCh <- struct {
					f   Frame
					err error
				}{err: err}
				return
			}
			buf = append(head, payload...)
		}
		f, err := Decode(buf, 1<<20)
		gotCh <- struct {
			f   Frame
			err error
		}{f: f, err: err}
	}()

	req := Frame{Type: FrameRequest, BlockID: hash, SegmentOffset: off}
	if err := snd.sendBlock(serverConn, "conn-test", req); err != nil {
		t.Fatalf("sendBlock: %v", err)
	}
	got := <-gotCh
	if got.err != nil {
		t.Fatalf("read frame: %v", got.err)
	}
	if got.f.Type != FrameData || !bytes.Equal(got.f.Data, data) {
		t.Fatalf("data frame mismatch: %+v", got.f)
	}
	if zeroCopyCalls != 1 {
		t.Fatalf("zerocopy calls = %d, want 1", zeroCopyCalls)
	}
	if sendfileCalls != 0 {
		t.Fatalf("sendfile calls = %d, want 0 for DRAM hit", sendfileCalls)
	}
}

// TestSenderRateLimitWaitLogged 断言数据帧发送前取令牌，且等待时长写进日志。
func TestSenderRateLimitWaitLogged(t *testing.T) {
	st, hash, _, off, n := newSegmentFixture(t)

	var mu sync.Mutex
	var events []telemetry.Fields
	log := telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {
		mu.Lock()
		events = append(events, f)
		mu.Unlock()
	})
	snd := NewSender(st, cache.New(0), 1<<20, log)

	// 先耗尽初始令牌，下一次发送必须等待桶按 rate 补齐。
	lim, _ := newFakeLimiter(1, int(n))
	if w := lim.Take(int(n)); w != 0 {
		t.Fatalf("drain burst waited %v, want 0", w)
	}
	snd.SetLimiter(lim)

	serverConn, clientConn := startBlockConn(t)
	drained := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, clientConn)
		close(drained)
	}()
	req := Frame{Type: FrameRequest, BlockID: hash, SegmentOffset: off}
	if err := snd.sendBlock(serverConn, "conn-rate", req); err != nil {
		t.Fatalf("sendBlock: %v", err)
	}
	_ = clientConn.Close()
	<-drained

	mu.Lock()
	defer mu.Unlock()
	for _, f := range events {
		if f.BlockHash == hash && f.RateWaitMs > 0 {
			return
		}
	}
	t.Fatalf("no send event with rate_wait_ms > 0: %+v", events)
}

// TestDramHitLengthMismatchFallsBackToSendfile 预置缓存数据长度不等于块字节，
// 断言发送端不回长度不符的帧，回退 sendfile 且接收字节正确。
func TestDramHitLengthMismatchFallsBackToSendfile(t *testing.T) {
	st, hash, data, off, n := newSegmentFixture(t)

	var mu sync.Mutex
	var events []telemetry.Fields
	log := telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {
		mu.Lock()
		events = append(events, f)
		mu.Unlock()
	})
	lru := cache.New(int64(n) * 4)
	lru.Put(canon(hash), data[:len(data)-1])
	snd := NewSender(st, lru, 1<<20, log)

	sendfileCalls, zeroCopyCalls := 0, 0
	snd.sendFileFn = func(conn net.Conn, file *os.File, o, length int64) (int64, error) {
		sendfileCalls++
		return readWriteRange(conn, file, o, length)
	}
	snd.newZeroCopyFn = func(conn *net.TCPConn, _ *cache.LRU) (zeroCopySession, error) {
		return &fakeZeroCopy{conn: conn, calls: &zeroCopyCalls}, nil
	}

	serverConn, clientConn := startBlockConn(t)
	req := Frame{Type: FrameRequest, BlockID: hash, SegmentOffset: off}
	if err := snd.sendBlock(serverConn, "conn-mismatch", req); err != nil {
		t.Fatalf("sendBlock: %v", err)
	}
	got := readTransferFrame(t, clientConn, 1<<20)
	if got.Type != FrameData || got.Length != uint32(n) || !bytes.Equal(got.Data, data) {
		t.Fatalf("frame header = %+v, payload matches = %v", got, bytes.Equal(got.Data, data))
	}
	if sendfileCalls != 1 {
		t.Fatalf("sendfile calls = %d, want 1", sendfileCalls)
	}
	if zeroCopyCalls != 0 {
		t.Fatalf("zerocopy calls = %d, want 0 on length mismatch", zeroCopyCalls)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, f := range events {
		if f.BlockHash == hash && f.Reason == "length_mismatch" {
			return
		}
	}
	t.Fatalf("no length_mismatch warning for %s: %+v", hash, events)
}

// TestZeroCopyPartialSendFailurePairsRefCount 注入首段成功、次段失败：
// 已进入 pending 的引用保留到 Close，未进入 pending 的不留残留。
func TestZeroCopyPartialSendFailurePairsRefCount(t *testing.T) {
	lru := cache.New(1024)
	hash := canon(blocktest.Obj("dram-partial").Hash)
	data := bytes.Repeat([]byte{0x5a}, 512)
	lru.Put(hash, data)

	serverConn, _ := startBlockConn(t)
	tcp, ok := serverConn.(*net.TCPConn)
	if !ok {
		t.Fatalf("server conn type = %T, want *net.TCPConn", serverConn)
	}

	calls := 0
	z := &zeroCopySessionImpl{
		conn: tcp,
		lru:  lru,
		done: make(chan struct{}),
		sendMsgFn: func(p []byte) (int, error) {
			calls++
			if calls == 1 {
				return 256, nil
			}
			return 0, io.ErrClosedPipe
		},
	}
	z.OwnConn()
	if err := z.Send(hash, nil, data); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Send error = %v, want ErrClosedPipe", err)
	}
	if got := lru.RefCount(hash); got != 1 {
		t.Fatalf("refcount = %d, want 1 for the sent segment held by pending", got)
	}
	z.mu.Lock()
	pending := len(z.pending)
	z.mu.Unlock()
	if pending != 1 {
		t.Fatalf("pending = %d, want 1", pending)
	}

	// Close 走连接关闭路径，必须把 pending 里的引用全部回收。
	z.Close()
	if got := lru.RefCount(hash); got != 0 {
		t.Fatalf("refcount after Close = %d, want 0", got)
	}
	z.mu.Lock()
	pending = len(z.pending)
	z.mu.Unlock()
	if pending != 0 {
		t.Fatalf("pending after Close = %d, want 0", pending)
	}
}

// TestZeroCopyFirstSendFailureReleasesPin 注入首段就失败，断言未进入 pending
// 的引用立即回收，不留永久 Pin。
func TestZeroCopyFirstSendFailureReleasesPin(t *testing.T) {
	lru := cache.New(1024)
	hash := canon(blocktest.Obj("dram-first-fail").Hash)
	data := bytes.Repeat([]byte{0x33}, 16)
	lru.Put(hash, data)

	z := &zeroCopySessionImpl{
		lru:  lru,
		done: make(chan struct{}),
		sendMsgFn: func([]byte) (int, error) {
			return 0, io.ErrClosedPipe
		},
	}
	if err := z.Send(hash, nil, data); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Send error = %v, want ErrClosedPipe", err)
	}
	if got := lru.RefCount(hash); got != 0 {
		t.Fatalf("refcount = %d, want 0 after first segment failure", got)
	}
	z.mu.Lock()
	pending := len(z.pending)
	z.mu.Unlock()
	if pending != 0 {
		t.Fatalf("pending = %d, want 0", pending)
	}
	z.Close()
}

// TestZeroCopyCompletionReleasesPending 断言成功进入 pending 的引用只由完成
// 通知回收，且 Close 后不重复扣减。
func TestZeroCopyCompletionReleasesPending(t *testing.T) {
	lru := cache.New(1024)
	hash := canon(blocktest.Obj("dram-complete").Hash)
	data := make([]byte, 128)
	lru.Put(hash, data)

	z := &zeroCopySessionImpl{
		lru:  lru,
		done: make(chan struct{}),
		sendMsgFn: func(p []byte) (int, error) {
			return len(p), nil
		},
	}
	if err := z.Send(hash, nil, data); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := lru.RefCount(hash); got != 1 {
		t.Fatalf("refcount = %d, want 1 before completion", got)
	}
	z.unpinN(1)
	if got := lru.RefCount(hash); got != 0 {
		t.Fatalf("refcount = %d, want 0 after completion", got)
	}
	z.mu.Lock()
	pending := len(z.pending)
	z.mu.Unlock()
	if pending != 0 {
		t.Fatalf("pending = %d, want 0 after completion", pending)
	}
	z.Close()
	if got := lru.RefCount(hash); got != 0 {
		t.Fatalf("refcount after Close = %d, want 0", got)
	}
}

// TestSendDataSlowReaderTimesOut 用真实回环 TCP 验证 DRAM 命中的普通写路径：
// 对端设小接收缓冲且不读，socket 缓冲填满后 Write 阻塞，写期限到达后按
// ErrSendTimeout 失败，goroutine 不得永久阻塞。
func TestSendDataSlowReaderTimesOut(t *testing.T) {
	dir := t.TempDir()
	sp := spec.KVCacheSpec{BlockBytes: 4 << 20, KVPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 4096}
	st, err := segment.Open(dir, "node-1", sp, (4<<20)*2, segment.Options{})
	if err != nil {
		t.Fatalf("open segment store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	data := make([]byte, sp.BlockBytes)
	for i := range data {
		data[i] = byte(i % 251)
	}
	hash := blocktest.Obj("block-slow-read").Hash
	if _, _, err := st.Put(canon(hash), data); err != nil {
		t.Fatalf("put block: %v", err)
	}
	_, off, n, ok := st.Lookup(canon(hash))
	if !ok {
		t.Fatalf("lookup block after put")
	}
	if n != int64(len(data)) {
		t.Fatalf("lookup block bytes = %d, want %d", n, len(data))
	}

	lru := cache.New(int64(len(data)) * 2)
	lru.Put(canon(hash), data)
	snd := NewSender(st, lru, 4<<20, telemetry.New())
	// 禁用 zerocopy 会话，DRAM 命中确定性地走 writeDataFrame 普通写路径。
	snd.newZeroCopyFn = func(*net.TCPConn, *cache.LRU) (zeroCopySession, error) {
		return nil, ErrZeroCopyUnsupported
	}
	snd.writeTimeout = 200 * time.Millisecond

	serverConn, clientConn := startBlockConn(t)
	tcp, ok := clientConn.(*net.TCPConn)
	if !ok {
		t.Fatalf("client conn type = %T, want *net.TCPConn", clientConn)
	}
	if err := tcp.SetReadBuffer(4096); err != nil {
		t.Fatalf("set read buffer: %v", err)
	}

	const connID = "conn-slow-read"
	snd.RegisterConn(connID, serverConn)

	errCh := make(chan error, 1)
	go func() {
		errCh <- snd.HandleFrame(connID, Frame{Type: FrameRequest, BlockID: hash, SegmentOffset: off})
	}()
	select {
	case err := <-errCh:
		if !errors.Is(err, ErrSendTimeout) {
			t.Fatalf("HandleFrame error = %v, want ErrSendTimeout", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("HandleFrame did not return within 5s for a non-reading peer")
	}
}

// TestWriteFullWithTimeoutHeaderTimeout 用 net.Pipe 验证帧头写的期限：对端不读
// 时 Write 阻塞，期限到达后返回的错误包装为 ErrSendTimeout。
func TestWriteFullWithTimeoutHeaderTimeout(t *testing.T) {
	pipeA, pipeB := net.Pipe()
	defer func() { _ = pipeA.Close() }()
	defer func() { _ = pipeB.Close() }()

	errCh := make(chan error, 1)
	go func() {
		errCh <- writeFullWithTimeout(pipeA, make([]byte, FrameHeaderSize), 100*time.Millisecond)
	}()
	select {
	case err := <-errCh:
		if !errors.Is(err, ErrSendTimeout) {
			t.Fatalf("writeFullWithTimeout error = %v, want ErrSendTimeout", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("writeFullWithTimeout did not return within 2s on an unread pipe")
	}
}

// reuseOnLookupSource 包装真实段存储，模拟 Lookup 拿到偏移后段被回收复用的
// 竞态：Lookup 成功返回前执行 onLookup（驱逐旧块并写入新块），此后按段号的
// 段头与 CRC 读取读到的是新块，段文件区间也是新块字节。
type reuseOnLookupSource struct {
	*segment.Store
	onLookup func()
}

func (f *reuseOnLookupSource) Lookup(h string) (int64, int64, int64, bool) {
	seq, off, n, ok := f.Store.Lookup(h)
	if ok && f.onLookup != nil {
		fn := f.onLookup
		f.onLookup = nil
		fn()
	}
	return seq, off, n, ok
}

// headHashSource 覆盖段头哈希读取，模拟段头不可读或已被其他块复写的段，
// 其余能力委托真实段存储。
type headHashSource struct {
	*segment.Store
	hash string
	ok   bool
}

func (f *headHashSource) SegmentBlockHash(int64) (string, bool) { return f.hash, f.ok }

// newReuseFixture 建容量恰一个段的存储并写入块 A，返回存储、A 的哈希与字节、
// 数据偏移，以及将复用该段的块 B 的哈希与字节。A 被驱逐后位图只剩段 0，
// 写 B 必然复用同一段。
func newReuseFixture(t *testing.T) (*segment.Store, string, []byte, int64, string, []byte) {
	t.Helper()
	dir := t.TempDir()
	sp := spec.KVCacheSpec{BlockBytes: 4096, KVPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 4096}
	st, err := segment.Open(dir, "node-1", sp, 8192, segment.Options{})
	if err != nil {
		t.Fatalf("open segment store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	dataA := make([]byte, sp.BlockBytes)
	for i := range dataA {
		dataA[i] = byte(i % 251)
	}
	hashA := blocktest.Obj("block-a").Hash
	if _, _, err := st.Put(canon(hashA), dataA); err != nil {
		t.Fatalf("put block a: %v", err)
	}
	_, off, _, ok := st.Lookup(canon(hashA))
	if !ok {
		t.Fatalf("lookup block a after put")
	}
	return st, hashA, dataA, off, blocktest.Obj("block-b").Hash, bytes.Repeat([]byte{0xBB}, int(sp.BlockBytes))
}

// reuseSegmentA 在 Lookup 之后驱逐块 A 并写入块 B，强制复用 A 的段；
// 返回 B 是否确实落在了 A 的原段上。
func reuseSegmentA(t *testing.T, st *segment.Store, hashA string, seqA int64, hashB string, dataB []byte) bool {
	t.Helper()
	if _, ok := st.DropBlock(canon(hashA), "test_reuse"); !ok {
		t.Errorf("drop block a: not found")
		return false
	}
	seqB, _, err := st.Put(canon(hashB), dataB)
	if err != nil {
		t.Errorf("put block b: %v", err)
		return false
	}
	return seqB == seqA
}

// assertPeerGetsNoBytes 断言归属校验失败发生在任何字节发出之前：对端在期限
// 内读不到任何字节，连数据帧头都没有。
func assertPeerGetsNoBytes(t *testing.T, c net.Conn) {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(300 * time.Millisecond)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	if _, rerr := io.ReadFull(c, make([]byte, 1)); rerr == nil {
		t.Fatal("peer received a byte after rejected send")
	}
}

// TestSendBlockRejectsSegmentReused 构造 Lookup 后同段被新块复用的竞态：请求
// 指向块 A，Lookup 成功后块 A 被驱逐、块 B 复用同一段。发送端必须在任何字节
// 发出之前按 ErrSegmentReused 失败，对端收不到块 B 的字节。
func TestSendBlockRejectsSegmentReused(t *testing.T) {
	st, hashA, _, offA, hashB, dataB := newReuseFixture(t)
	seqA, _, _, ok := st.Lookup(canon(hashA))
	if !ok {
		t.Fatalf("lookup block a")
	}

	reused := false
	src := &reuseOnLookupSource{Store: st}
	src.onLookup = func() {
		reused = reuseSegmentA(t, st, hashA, seqA, hashB, dataB)
	}

	snd := NewSender(src, cache.New(0), 1<<20, telemetry.New())
	serverConn, clientConn := startBlockConn(t)
	req := Frame{Type: FrameRequest, BlockID: hashA, SegmentOffset: offA}
	err := snd.sendBlock(serverConn, "conn-reuse", req)

	if !reused {
		t.Fatal("race not constructed: block b did not reuse segment of block a")
	}
	if !errors.Is(err, ErrSegmentReused) {
		t.Fatalf("sendBlock error = %v, want ErrSegmentReused", err)
	}
	assertPeerGetsNoBytes(t, clientConn)
}

// TestSendBlockRejectsSegmentReusedOnDramFallback 同样的复用竞态叠加 DRAM
// 长度不匹配：预置 LRU 里块 A 的截断数据触发回退 sendfile，该路径同样要在
// 发出字节前做归属校验并按 ErrSegmentReused 失败。
func TestSendBlockRejectsSegmentReusedOnDramFallback(t *testing.T) {
	st, hashA, dataA, offA, hashB, dataB := newReuseFixture(t)
	seqA, _, _, ok := st.Lookup(canon(hashA))
	if !ok {
		t.Fatalf("lookup block a")
	}

	reused := false
	src := &reuseOnLookupSource{Store: st}
	src.onLookup = func() {
		reused = reuseSegmentA(t, st, hashA, seqA, hashB, dataB)
	}

	lru := cache.New(int64(len(dataA)) * 4)
	lru.Put(canon(hashA), dataA[:len(dataA)-1])
	snd := NewSender(src, lru, 1<<20, telemetry.New())

	serverConn, clientConn := startBlockConn(t)
	req := Frame{Type: FrameRequest, BlockID: hashA, SegmentOffset: offA}
	err := snd.sendBlock(serverConn, "conn-reuse-fallback", req)

	if !reused {
		t.Fatal("race not constructed: block b did not reuse segment of block a")
	}
	if !errors.Is(err, ErrSegmentReused) {
		t.Fatalf("sendBlock error = %v, want ErrSegmentReused", err)
	}
	assertPeerGetsNoBytes(t, clientConn)
}

// TestSendBlockFailsOnSegmentHeadUnavailable 覆盖归属校验的两个失败变体：
// 段头不可读（ok=false）与段头哈希是别的块（已被复写）。两者都按
// ErrSegmentReused 失败且不发任何字节。
func TestSendBlockFailsOnSegmentHeadUnavailable(t *testing.T) {
	st, hash, _, off, _ := newSegmentFixture(t)
	for _, tc := range []struct {
		name string
		hash string
		ok   bool
	}{
		{"unreadable head", "", false},
		{"foreign hash", "block-other", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &headHashSource{Store: st, hash: tc.hash, ok: tc.ok}
			snd := NewSender(src, cache.New(0), 1<<20, telemetry.New())

			serverConn, clientConn := startBlockConn(t)
			req := Frame{Type: FrameRequest, BlockID: hash, SegmentOffset: off}
			err := snd.sendBlock(serverConn, "conn-head", req)
			if !errors.Is(err, ErrSegmentReused) {
				t.Fatalf("sendBlock error = %v, want ErrSegmentReused", err)
			}
			assertPeerGetsNoBytes(t, clientConn)
		})
	}
}

// pinMissZeroCopy 模拟 Pin 失败的 zerocopy 会话：Send 恒返回
// ErrZeroCopyPinMiss 使发送回退普通写路径，Close 用一次性关闭的 channel
// 记录回收调用。
type pinMissZeroCopy struct {
	once   sync.Once
	closed chan struct{}
}

func newPinMissZeroCopy() *pinMissZeroCopy {
	return &pinMissZeroCopy{closed: make(chan struct{})}
}

func (z *pinMissZeroCopy) Send(string, []byte, []byte) error { return ErrZeroCopyPinMiss }
func (z *pinMissZeroCopy) Completed() int64                  { return 0 }
func (z *pinMissZeroCopy) Close() {
	z.once.Do(func() { close(z.closed) })
}

func (z *pinMissZeroCopy) wasClosed() bool {
	select {
	case <-z.closed:
		return true
	default:
		return false
	}
}

// newSlowReadSender 搭一个 4 MiB 块的发送端：块同时写进段存储与 LRU，
// 注入毫秒级写期限并禁用 zerocopy，让发送确定性地走普通写路径，
// 对端不读时按 ErrSendTimeout 失败。
func newSlowReadSender(t *testing.T, hash string, writeTimeout time.Duration) (*Sender, int64) {
	t.Helper()
	dir := t.TempDir()
	sp := spec.KVCacheSpec{BlockBytes: 4 << 20, KVPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 4096}
	st, err := segment.Open(dir, "node-1", sp, (4<<20)*2, segment.Options{})
	if err != nil {
		t.Fatalf("open segment store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	data := make([]byte, sp.BlockBytes)
	for i := range data {
		data[i] = byte(i % 251)
	}
	if _, _, err := st.Put(canon(hash), data); err != nil {
		t.Fatalf("put block: %v", err)
	}
	_, off, n, ok := st.Lookup(canon(hash))
	if !ok {
		t.Fatalf("lookup block after put")
	}
	if n != int64(len(data)) {
		t.Fatalf("lookup block bytes = %d, want %d", n, len(data))
	}

	lru := cache.New(int64(len(data)) * 2)
	lru.Put(canon(hash), data)
	snd := NewSender(st, lru, 4<<20, telemetry.New())
	snd.newZeroCopyFn = func(*net.TCPConn, *cache.LRU) (zeroCopySession, error) {
		return nil, ErrZeroCopyUnsupported
	}
	snd.writeTimeout = writeTimeout
	return snd, off
}

// assertConnClosedByServer 断言服务端已关闭连接。写超时会在服务端发送
// 缓冲滞留少量块字节，FIN 排在滞留数据之后：先扩接收缓冲打开对端发送
// 窗口，吸干在途字节后读到 FIN；连接未被关闭时 Read 只能以读超时告终，
// 据此区分两种结局。
func assertConnClosedByServer(t *testing.T, c net.Conn) {
	t.Helper()
	tcp, ok := c.(*net.TCPConn)
	if !ok {
		t.Fatalf("client conn type = %T, want *net.TCPConn", c)
	}
	if err := tcp.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	if err := tcp.SetReadBuffer(8 << 20); err != nil {
		t.Fatalf("enlarge read buffer: %v", err)
	}
	buf := make([]byte, 1<<20)
	for {
		if _, err := c.Read(buf); err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				t.Fatalf("client read timed out, server did not close the conn: %v", err)
			}
			return
		}
	}
}

// waitRegisteredConn 等待 Server 把连接注册进 Sender，返回服务端侧连接。
// 注册完成后把服务端发送缓冲缩小到与 client 接收缓冲同量级：写超时触发时
// 滞留在发送缓冲的块字节只有十几 KiB，断链后 client 侧毫秒级吸干并读到
// FIN，不依赖零窗口探测的长周期推进。
func waitRegisteredConn(t *testing.T, snd *Sender) net.Conn {
	t.Helper()
	var conn net.Conn
	waitFor(t, func() bool {
		snd.mu.Lock()
		defer snd.mu.Unlock()
		for _, c := range snd.conns {
			conn = c
			return true
		}
		return false
	})
	if tcp, ok := conn.(*net.TCPConn); !ok {
		t.Fatalf("server conn type = %T, want *net.TCPConn", conn)
	} else if err := tcp.SetWriteBuffer(4096); err != nil {
		t.Fatalf("shrink write buffer: %v", err)
	}
	return conn
}

// TestSendTimeoutDisconnectFullChain 端到端验证写超时后的断链处置行为链：
// 真实 Server 接真实 Sender，client 端不读触发写超时，HandleFrame 返回
// ErrSendTimeout 后由 readLoop 处置——断言 Sender 的连接注册被回收、
// Server.ActiveConns 归零、client 侧感知连接关闭，且之后 Server.Close
// 正常返回（serve goroutine 退出，wg.Wait 不悬挂）。
func TestSendTimeoutDisconnectFullChain(t *testing.T) {
	id := blocktest.Obj("block-disconnect").Hash
	snd, off := newSlowReadSender(t, id, 200*time.Millisecond)
	srv, ln, serveDone := startTestServer(t, 4<<20, snd)
	client := dialTestServer(t, ln)
	tcp, ok := client.(*net.TCPConn)
	if !ok {
		t.Fatalf("client conn type = %T, want *net.TCPConn", client)
	}
	if err := tcp.SetReadBuffer(4096); err != nil {
		t.Fatalf("set read buffer: %v", err)
	}
	waitRegisteredConn(t, snd)

	// client 写请求帧后不再读，服务端发送阻塞至写期限。
	if _, err := client.Write(mustEncode(t, Frame{Type: FrameRequest, BlockID: id, SegmentOffset: off})); err != nil {
		t.Fatalf("write request frame: %v", err)
	}

	// 处置阶段：readLoop 关闭连接并回收注册，注册表与活跃连接清零。
	waitFor(t, func() bool {
		snd.mu.Lock()
		defer snd.mu.Unlock()
		return len(snd.conns) == 0 && len(snd.zcs) == 0
	})
	waitFor(t, func() bool { return srv.ActiveConns() == 0 })

	// client 侧感知：连接被服务端关闭。
	assertConnClosedByServer(t, client)

	// 断链后关停不悬挂。
	if err := srv.Close(); err != nil {
		t.Fatalf("server close: %v", err)
	}
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("serve returned %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("serve did not exit after close")
	}
}

// TestSendTimeoutReclaimsZeroCopySession 覆盖注册表回收的 zerocopy 子项：
// 会话在发送开始时注册进 zcs，Send 恒 Pin 失败回退普通写并超时，断链处置
// 时 UnregisterConn 必须调用会话 Close 并清空 zcs 与 conns。
func TestSendTimeoutReclaimsZeroCopySession(t *testing.T) {
	id := blocktest.Obj("block-zc-reclaim").Hash
	snd, off := newSlowReadSender(t, id, 200*time.Millisecond)
	sess := newPinMissZeroCopy()
	snd.newZeroCopyFn = func(*net.TCPConn, *cache.LRU) (zeroCopySession, error) {
		return sess, nil
	}
	srv, ln, _ := startTestServer(t, 4<<20, snd)
	client := dialTestServer(t, ln)
	tcp, ok := client.(*net.TCPConn)
	if !ok {
		t.Fatalf("client conn type = %T, want *net.TCPConn", client)
	}
	if err := tcp.SetReadBuffer(4096); err != nil {
		t.Fatalf("set read buffer: %v", err)
	}
	waitRegisteredConn(t, snd)

	if _, err := client.Write(mustEncode(t, Frame{Type: FrameRequest, BlockID: id, SegmentOffset: off})); err != nil {
		t.Fatalf("write request frame: %v", err)
	}

	// 会话 Close 被回收路径调用，注册表与活跃连接清零，client 感知断链。
	waitFor(t, func() bool { return sess.wasClosed() })
	waitFor(t, func() bool {
		snd.mu.Lock()
		defer snd.mu.Unlock()
		return len(snd.zcs) == 0 && len(snd.conns) == 0
	})
	waitFor(t, func() bool { return srv.ActiveConns() == 0 })
	assertConnClosedByServer(t, client)
}

// TestSendBlockServesBlockRanges 表驱动覆盖块内范围请求（层段传输按块内
// 偏移与长度表达）：整块请求回归原路径，首段、中段、尾段与跨两层段的连续
// 范围按请求范围发送，载荷与帧 CRC 都取范围口径。
func TestSendBlockServesBlockRanges(t *testing.T) {
	st, hash, data, off, n := newSegmentFixture(t)
	const quarter = 1024
	for _, tc := range []struct {
		name string
		rel  int64
		want int64
	}{
		{"full block", 0, n},
		{"first segment", 0, quarter},
		{"middle segment", quarter, quarter},
		{"tail segment", 3 * quarter, n - 3*quarter},
		{"two segments", quarter, 2 * quarter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snd := NewSender(st, cache.New(0), 1<<20, telemetry.New())
			serverConn, clientConn := startBlockConn(t)
			req := Frame{Type: FrameRequest, BlockID: hash, SegmentOffset: off + tc.rel, Length: uint32(tc.want)}
			if err := snd.sendBlock(serverConn, "conn-range", req); err != nil {
				t.Fatalf("sendBlock: %v", err)
			}
			got := readTransferFrame(t, clientConn, 1<<20)
			if got.Type != FrameData {
				t.Fatalf("frame type = %d, want data", got.Type)
			}
			if got.SegmentOffset != off+tc.rel || got.Length != uint32(tc.want) {
				t.Fatalf("frame header = %+v, want offset %d length %d", got, off+tc.rel, tc.want)
			}
			want := data[tc.rel : tc.rel+tc.want]
			if !bytes.Equal(got.Data, want) {
				t.Fatalf("payload differs from segment range [%d,%d)", tc.rel, tc.rel+tc.want)
			}
			if wantCRC := crc32.Checksum(want, crc32cTable); got.CRC32C != wantCRC {
				t.Fatalf("crc32c = 0x%08x, want 0x%08x", got.CRC32C, wantCRC)
			}
		})
	}
}

// TestSendBlockRejectsOutOfRange 断言范围校验拒绝越界请求且任何字节都不发：
// 范围尾部越过块数据区、偏移落在数据起点之前（段头区）、偏移在块数据区外。
func TestSendBlockRejectsOutOfRange(t *testing.T) {
	st, hash, _, off, n := newSegmentFixture(t)
	for _, tc := range []struct {
		name   string
		offset int64
		length uint32
	}{
		{"tail out of range", off + n - 8, 16},
		{"offset before data start", off - 8, 16},
		{"offset beyond block", off + n, 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snd := NewSender(st, cache.New(0), 1<<20, telemetry.New())
			serverConn, clientConn := startBlockConn(t)
			req := Frame{Type: FrameRequest, BlockID: hash, SegmentOffset: tc.offset, Length: tc.length}
			err := snd.sendBlock(serverConn, "conn-out", req)
			if !errors.Is(err, ErrBadRequest) {
				t.Fatalf("sendBlock error = %v, want ErrBadRequest", err)
			}
			assertPeerGetsNoBytes(t, clientConn)
		})
	}
}

// TestSendBlockDramServesRangeFromCache 断言 DRAM 命中整块数据时块内范围
// 请求取子范围普通写：不调 zerocopy、不回退 sendfile，载荷与 CRC 取范围口径。
func TestSendBlockDramServesRangeFromCache(t *testing.T) {
	st, hash, data, off, n := newSegmentFixture(t)
	lru := cache.New(int64(n) * 4)
	lru.Put(canon(hash), data)
	snd := NewSender(st, lru, 1<<20, telemetry.New())

	zeroCopyCalls, sendfileCalls := 0, 0
	snd.sendFileFn = func(conn net.Conn, file *os.File, o, length int64) (int64, error) {
		sendfileCalls++
		return readWriteRange(conn, file, o, length)
	}
	snd.newZeroCopyFn = func(conn *net.TCPConn, _ *cache.LRU) (zeroCopySession, error) {
		return &fakeZeroCopy{conn: conn, calls: &zeroCopyCalls}, nil
	}

	serverConn, clientConn := startBlockConn(t)
	const rel, want = 1024, 2048
	req := Frame{Type: FrameRequest, BlockID: hash, SegmentOffset: off + rel, Length: want}
	if err := snd.sendBlock(serverConn, "conn-dram-range", req); err != nil {
		t.Fatalf("sendBlock: %v", err)
	}
	got := readTransferFrame(t, clientConn, 1<<20)
	if got.Length != want || !bytes.Equal(got.Data, data[rel:rel+want]) {
		t.Fatalf("frame length = %d, payload matches = %v", got.Length, bytes.Equal(got.Data, data[rel:rel+want]))
	}
	if wantCRC := crc32.Checksum(data[rel:rel+want], crc32cTable); got.CRC32C != wantCRC {
		t.Fatalf("crc32c = 0x%08x, want 0x%08x", got.CRC32C, wantCRC)
	}
	if zeroCopyCalls != 0 {
		t.Fatalf("zerocopy calls = %d, want 0 for range request", zeroCopyCalls)
	}
	if sendfileCalls != 0 {
		t.Fatalf("sendfile calls = %d, want 0 for DRAM hit", sendfileCalls)
	}
}

// TestServerServesRangeRequest 端到端走真实 Server 读循环：层段请求帧带
// 范围长度经 Decode 到达发送端，数据帧载荷取请求范围，确认帧形态不变。
func TestServerServesRangeRequest(t *testing.T) {
	st, hash, data, off, _ := newSegmentFixture(t)
	snd := NewSender(st, cache.New(0), 1<<20, telemetry.New())
	_, ln, _ := startTestServer(t, 1<<20, snd)
	c := dialTestServer(t, ln)

	const rel, want = 1024, 1024
	req := Frame{Type: FrameRequest, BlockID: hash, SegmentOffset: off + rel, Length: want}
	if _, err := c.Write(mustEncode(t, req)); err != nil {
		t.Fatalf("write request frame: %v", err)
	}
	got := readTransferFrame(t, c, 1<<20)
	if got.Type != FrameData || got.SegmentOffset != off+rel || got.Length != want {
		t.Fatalf("frame header = %+v, want offset %d length %d", got, off+rel, want)
	}
	if !bytes.Equal(got.Data, data[rel:rel+want]) {
		t.Fatalf("payload differs from segment range [%d,%d)", rel, rel+want)
	}

	// 确认帧仍不带长度，连接继续可用。
	if _, err := c.Write(mustEncode(t, Frame{Type: FrameAck, Result: ResultOK, BlockID: hash})); err != nil {
		t.Fatalf("write ack frame: %v", err)
	}
}

// TestSenderBatchLogAggregated 断言同一连接连续两块聚合为一条批次日志，连接
// 断开兜底落日志，字段覆盖 blocks、bytes、duration 与来源节点。
func TestSenderBatchLogAggregated(t *testing.T) {
	st, hash, _, off, n := newSegmentFixture(t)

	var mu sync.Mutex
	var batches []telemetry.Fields
	log := telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {
		if msg != "transfer batch sent" {
			return
		}
		mu.Lock()
		batches = append(batches, f)
		mu.Unlock()
	})
	snd := NewSender(st, cache.New(0), 1<<20, log)
	snd.SetNodeID("node-1")

	serverConn, clientConn := startBlockConn(t)
	drained := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, clientConn)
		close(drained)
	}()
	req := Frame{Type: FrameRequest, BlockID: hash, SegmentOffset: off}
	if err := snd.sendBlock(serverConn, "conn-batch", req); err != nil {
		t.Fatalf("sendBlock first: %v", err)
	}
	if err := snd.sendBlock(serverConn, "conn-batch", req); err != nil {
		t.Fatalf("sendBlock second: %v", err)
	}
	snd.UnregisterConn("conn-batch")
	_ = clientConn.Close()
	<-drained

	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 1 {
		t.Fatalf("batch logs = %d, want 1: %+v", len(batches), batches)
	}
	b := batches[0]
	if b.Blocks != 2 || b.Bytes != 2*n {
		t.Fatalf("batch blocks=%d bytes=%d, want blocks=2 bytes=%d", b.Blocks, b.Bytes, 2*n)
	}
	if b.NodeID != "node-1" || b.ConnID != "conn-batch" || b.Result != "ok" {
		t.Fatalf("batch node_id=%q conn_id=%q result=%q", b.NodeID, b.ConnID, b.Result)
	}
	if b.DurationMs < 0 {
		t.Fatalf("duration_ms = %d, want >= 0", b.DurationMs)
	}
}

// TestSenderBatchIdleGapSplitsBatches 断言相邻块完成间隔超过空闲阈值时拆成
// 两批各落一条日志，连接断开不再产生额外批次。
func TestSenderBatchIdleGapSplitsBatches(t *testing.T) {
	st, hash, _, off, n := newSegmentFixture(t)

	var mu sync.Mutex
	var batches []telemetry.Fields
	log := telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {
		if msg != "transfer batch sent" {
			return
		}
		mu.Lock()
		batches = append(batches, f)
		mu.Unlock()
	})
	snd := NewSender(st, cache.New(0), 1<<20, log)
	snd.SetNodeID("node-1")

	serverConn, clientConn := startBlockConn(t)
	drained := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, clientConn)
		close(drained)
	}()
	req := Frame{Type: FrameRequest, BlockID: hash, SegmentOffset: off}
	if err := snd.sendBlock(serverConn, "conn-gap", req); err != nil {
		t.Fatalf("sendBlock first: %v", err)
	}
	time.Sleep(batchIdleGap + 20*time.Millisecond)
	if err := snd.sendBlock(serverConn, "conn-gap", req); err != nil {
		t.Fatalf("sendBlock second: %v", err)
	}
	snd.UnregisterConn("conn-gap")
	_ = clientConn.Close()
	<-drained

	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 2 {
		t.Fatalf("batch logs = %d, want 2: %+v", len(batches), batches)
	}
	for _, b := range batches {
		if b.Blocks != 1 || b.Bytes != n {
			t.Fatalf("batch blocks=%d bytes=%d, want blocks=1 bytes=%d", b.Blocks, b.Bytes, n)
		}
	}
}
