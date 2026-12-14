package transfer

import (
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

type recorder struct {
	mu     sync.Mutex
	frames []Frame
}

func (r *recorder) HandleFrame(_ string, f Frame) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.frames = append(r.frames, f)
	return nil
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.frames)
}

func (r *recorder) snapshot() []Frame {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Frame, len(r.frames))
	copy(out, r.frames)
	return out
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within 2s")
}

func startTestServer(t *testing.T, maxBlockBytes uint32, h Handler) (*Server, net.Listener, chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := New(maxBlockBytes, h, telemetry.New())
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ln)
		close(done)
	}()
	t.Cleanup(func() {
		_ = srv.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Errorf("serve did not exit after close")
		}
	})
	return srv, ln, done
}

func dialTestServer(t *testing.T, ln net.Listener) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestServerReceivesFramesInOrder(t *testing.T) {
	rec := &recorder{}
	_, ln, _ := startTestServer(t, 1<<20, rec)
	c := dialTestServer(t, ln)

	for i, id := range []string{"aa", "bb"} {
		f := Frame{Type: FrameRequest, BlockID: id, SegmentOffset: int64(i+1) * 4096}
		buf := mustEncode(t, f)
		if _, err := c.Write(buf); err != nil {
			t.Fatalf("write frame %d: %v", i, err)
		}
	}

	waitFor(t, func() bool { return rec.count() == 2 })
	frames := rec.snapshot()
	if frames[0].BlockID != "aa" || frames[0].SegmentOffset != 4096 {
		t.Fatalf("first frame = %+v", frames[0])
	}
	if frames[1].BlockID != "bb" || frames[1].SegmentOffset != 8192 {
		t.Fatalf("second frame = %+v", frames[1])
	}
}

func TestServerClosesOnBadMagic(t *testing.T) {
	rec := &recorder{}
	srv, ln, _ := startTestServer(t, 1<<20, rec)
	c := dialTestServer(t, ln)

	bad := mustEncode(t, Frame{Type: FrameRequest, BlockID: "aa"})
	bad[0] = 0
	if _, err := c.Write(bad); err != nil {
		t.Fatalf("write bad frame: %v", err)
	}

	// 服务端应关闭连接，客户端读回 EOF 或连接重置。
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatalf("expected connection closed after bad magic")
	}

	// 再写一帧合法请求，服务端不应再交给 handler。
	_ = c.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
	_, _ = c.Write(mustEncode(t, Frame{Type: FrameRequest, BlockID: "bb"}))

	time.Sleep(100 * time.Millisecond)
	if got := rec.count(); got != 0 {
		t.Fatalf("handler received %d frames after bad magic, want 0", got)
	}
	if got := srv.ActiveConns(); got != 0 {
		t.Fatalf("active conns = %d after bad magic, want 0", got)
	}
}

// TestServerRoutesExchangePreamble 覆盖交换前导接线（D184）：连接首 4 字节命中
// 交换魔数时把连接转交注入的交换处理，不按 88 字节帧解码。
func TestServerRoutesExchangePreamble(t *testing.T) {
	rec := &recorder{}
	srv, ln, _ := startTestServer(t, 1<<20, rec)
	called := make(chan struct{}, 1)
	srv.SetExchange(func(c net.Conn) error {
		buf := make([]byte, exchangePreambleSize-4)
		_, err := io.ReadFull(c, buf)
		if err == nil {
			called <- struct{}{}
		}
		return err
	})
	c := dialTestServer(t, ln)
	if _, err := c.Write(encodeExchangePreamble(2)); err != nil {
		t.Fatalf("write preamble: %v", err)
	}
	select {
	case <-called:
	case <-time.After(2 * time.Second):
		t.Fatal("exchange handler was not invoked")
	}
	if got := rec.count(); got != 0 {
		t.Fatalf("handler received %d frames, want 0", got)
	}
	waitFor(t, func() bool { return srv.ActiveConns() == 0 })
}

func TestServerCloseStopsAccept(t *testing.T) {
	rec := &recorder{}
	srv, ln, done := startTestServer(t, 1<<20, rec)
	c := dialTestServer(t, ln)

	if _, err := c.Write(mustEncode(t, Frame{Type: FrameRequest, BlockID: "aa"})); err != nil {
		t.Fatalf("write frame: %v", err)
	}
	waitFor(t, func() bool { return rec.count() == 1 })

	if err := srv.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve returned %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("serve did not exit after close")
	}
	if got := srv.ActiveConns(); got != 0 {
		t.Fatalf("active conns = %d after close, want 0", got)
	}
	// 重复关停不报错。
	if err := srv.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
}
