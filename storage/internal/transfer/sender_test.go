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

	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/spec"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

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
	hash := "block-1"
	if _, _, err := st.Put(hash, data); err != nil {
		t.Fatalf("put block: %v", err)
	}
	_, off, n, ok := st.Lookup(hash)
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
	lru.Put(hash, data)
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
	lru.Put(hash, data[:len(data)-1])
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
	hash := "dram-partial"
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
	hash := "dram-first-fail"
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
	hash := "dram-complete"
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
