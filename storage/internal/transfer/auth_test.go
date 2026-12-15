package transfer

import (
	"bytes"
	"net"
	"testing"
	"time"
)

// staticVerifier 是数据通道测试用的白名单校验器（D316）。
type staticVerifier map[string]bool

func (v staticVerifier) Verify(token string) bool { return v[token] }

// TestAuthFrameRoundTrip 覆盖鉴权帧编解码（D316）：token、长度与 CRC 往返一致，
// 空 token、错魔数、错类型与 CRC 不符都拒绝。
func TestAuthFrameRoundTrip(t *testing.T) {
	buf, err := EncodeAuth("secret-token")
	if err != nil {
		t.Fatalf("EncodeAuth: %v", err)
	}
	token, err := DecodeAuth(buf)
	if err != nil {
		t.Fatalf("DecodeAuth: %v", err)
	}
	if token != "secret-token" {
		t.Errorf("token = %q, want secret-token", token)
	}
	if _, err := EncodeAuth(""); err == nil {
		t.Error("EncodeAuth(empty) accepted, want error")
	}

	badMagic := bytes.Clone(buf)
	badMagic[0] = 0
	if _, err := DecodeAuth(badMagic); err == nil {
		t.Error("DecodeAuth with bad magic accepted, want error")
	}
	badType := bytes.Clone(buf)
	badType[4] = FrameRequest
	if _, err := DecodeAuth(badType); err == nil {
		t.Error("DecodeAuth with wrong type accepted, want error")
	}
	badCRC := bytes.Clone(buf)
	badCRC[len(badCRC)-1] ^= 0xff
	if _, err := DecodeAuth(badCRC); err == nil {
		t.Error("DecodeAuth with bad CRC accepted, want error")
	}
	if _, err := DecodeAuth(buf[:AuthHeaderSize]); err == nil {
		t.Error("DecodeAuth with truncated frame accepted, want error")
	}
}

// TestServerDisconnectsWithoutAuthFrame 覆盖数据通道首帧缺 token（D316）：连接
// 建立后直接写 88 字节业务帧，服务端断开且不把帧交给 handler。
func TestServerDisconnectsWithoutAuthFrame(t *testing.T) {
	rec := &recorder{}
	srv, ln, _ := startTestServer(t, 1<<20, rec)
	srv.SetAuth(true, staticVerifier{"good-token": true})
	c := dialTestServer(t, ln)

	if _, err := c.Write(mustEncode(t, Frame{Type: FrameRequest, BlockID: "aa"})); err != nil {
		t.Fatalf("write frame: %v", err)
	}
	assertAuthClosed(t, c)
	if got := rec.count(); got != 0 {
		t.Fatalf("handler received %d frames without auth, want 0", got)
	}
	if got := srv.ActiveConns(); got != 0 {
		t.Fatalf("active conns = %d, want 0", got)
	}
}

// TestServerDisconnectsOnWrongToken 覆盖数据通道 token 不在白名单（D316）：鉴权帧
// 后写业务帧，服务端断开且不处理业务帧。
func TestServerDisconnectsOnWrongToken(t *testing.T) {
	rec := &recorder{}
	srv, ln, _ := startTestServer(t, 1<<20, rec)
	srv.SetAuth(true, staticVerifier{"good-token": true})
	c := dialTestServer(t, ln)

	auth, err := EncodeAuth("bad-token")
	if err != nil {
		t.Fatalf("EncodeAuth: %v", err)
	}
	if _, err := c.Write(append(auth, mustEncode(t, Frame{Type: FrameRequest, BlockID: "aa"})...)); err != nil {
		t.Fatalf("write auth and frame: %v", err)
	}
	assertAuthClosed(t, c)
	if got := rec.count(); got != 0 {
		t.Fatalf("handler received %d frames with bad token, want 0", got)
	}
}

// TestServerAcceptsAuthFrameBeforeFrames 覆盖数据通道先鉴权后业务帧（D316）：
// token 命中白名单后 88 字节帧照常交给 handler。
func TestServerAcceptsAuthFrameBeforeFrames(t *testing.T) {
	rec := &recorder{}
	srv, ln, _ := startTestServer(t, 1<<20, rec)
	srv.SetAuth(true, staticVerifier{"good-token": true})
	c := dialTestServer(t, ln)

	auth, err := EncodeAuth("good-token")
	if err != nil {
		t.Fatalf("EncodeAuth: %v", err)
	}
	if _, err := c.Write(append(auth, mustEncode(t, Frame{Type: FrameRequest, BlockID: "aa"})...)); err != nil {
		t.Fatalf("write auth and frame: %v", err)
	}
	waitFor(t, func() bool { return rec.count() == 1 })
	frames := rec.snapshot()
	if frames[0].BlockID != "aa" {
		t.Fatalf("frame = %+v, want block aa", frames[0])
	}
}

// TestServerRejectsExchangeWithoutAuthFrame 覆盖交换连接鉴权（D316）：未先发
// 鉴权帧就发交换前导，服务端断开且不转交交换处理。
func TestServerRejectsExchangeWithoutAuthFrame(t *testing.T) {
	rec := &recorder{}
	srv, ln, _ := startTestServer(t, 1<<20, rec)
	srv.SetAuth(true, staticVerifier{"good-token": true})
	called := false
	srv.SetExchange(func(net.Conn) error {
		called = true
		return nil
	})
	c := dialTestServer(t, ln)

	if _, err := c.Write(encodeExchangePreamble(1)); err != nil {
		t.Fatalf("write exchange preamble: %v", err)
	}
	assertAuthClosed(t, c)
	if called {
		t.Fatal("exchange handler invoked without auth frame")
	}
}

// TestServerRejectsExchangeWithWrongToken 覆盖交换连接鉴权（D316）：鉴权帧
// token 不在白名单时，后续交换前导不再转交交换处理。
func TestServerRejectsExchangeWithWrongToken(t *testing.T) {
	rec := &recorder{}
	srv, ln, _ := startTestServer(t, 1<<20, rec)
	srv.SetAuth(true, staticVerifier{"good-token": true})
	called := false
	srv.SetExchange(func(net.Conn) error {
		called = true
		return nil
	})
	c := dialTestServer(t, ln)

	auth, err := EncodeAuth("bad-token")
	if err != nil {
		t.Fatalf("EncodeAuth: %v", err)
	}
	if _, err := c.Write(append(auth, encodeExchangePreamble(1)...)); err != nil {
		t.Fatalf("write auth and exchange preamble: %v", err)
	}
	assertAuthClosed(t, c)
	if called {
		t.Fatal("exchange handler invoked with rejected token")
	}
}

// TestServerAcceptsExchangeAfterAuthFrame 覆盖交换连接鉴权（D316）：正确 token
// 通过后交换前导照常转交交换处理。
func TestServerAcceptsExchangeAfterAuthFrame(t *testing.T) {
	rec := &recorder{}
	srv, ln, _ := startTestServer(t, 1<<20, rec)
	srv.SetAuth(true, staticVerifier{"good-token": true})
	called := make(chan struct{}, 1)
	srv.SetExchange(func(net.Conn) error {
		called <- struct{}{}
		return nil
	})
	c := dialTestServer(t, ln)

	auth, err := EncodeAuth("good-token")
	if err != nil {
		t.Fatalf("EncodeAuth: %v", err)
	}
	if _, err := c.Write(append(auth, encodeExchangePreamble(1)...)); err != nil {
		t.Fatalf("write auth and exchange preamble: %v", err)
	}
	select {
	case <-called:
	case <-time.After(2 * time.Second):
		t.Fatal("exchange handler was not invoked after auth")
	}
}

// assertAuthClosed 断言服务端已断开连接。
func assertAuthClosed(t *testing.T, c net.Conn) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("expected connection closed after auth rejection")
	}
}
