package transfer

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
)

// startTransferPair 建一条真实 TCP 回环连接，返回服务端与客户端两端。
func startTransferPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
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
	dc, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	got := <-ch
	if got.err != nil {
		t.Fatalf("accept: %v", got.err)
	}
	t.Cleanup(func() {
		_ = got.c.Close()
		_ = dc.Close()
	})
	return got.c.(*net.TCPConn), dc.(*net.TCPConn)
}

// TestZeroCopyLoopbackBytes 在回环上传 1 MiB 以上，断言对端逐帧字节与 CRC
// 一致，并等错误队列完成通知数等于发送块数。内核不支持时跳过。
func TestZeroCopyLoopbackBytes(t *testing.T) {
	const blockBytes = 64 * 1024
	const blocks = 18 // 1.125 MiB，超过 1 MiB
	serverConn, clientConn := startTransferPair(t)
	lru := cache.New(int64(blockBytes) * blocks)

	zc, err := newZeroCopySession(serverConn, lru)
	if err != nil {
		if errors.Is(err, ErrZeroCopyUnsupported) {
			t.Skipf("MSG_ZEROCOPY unsupported on this kernel/loopback: %v", err)
		}
		t.Fatalf("new zerocopy session: %v", err)
	}
	defer zc.Close()

	type recvResult struct {
		blocks int
		err    error
	}
	resCh := make(chan recvResult, 1)
	go func() {
		got := 0
		for i := 0; i < blocks; i++ {
			head := make([]byte, FrameHeaderSize)
			if _, err := io.ReadFull(clientConn, head); err != nil {
				resCh <- recvResult{got, err}
				return
			}
			h, err := decodeHeader(head)
			if err != nil {
				resCh <- recvResult{got, err}
				return
			}
			payload := make([]byte, h.Length)
			if _, err := io.ReadFull(clientConn, payload); err != nil {
				resCh <- recvResult{got, err}
				return
			}
			f, err := Decode(append(head, payload...), blockBytes)
			if err != nil {
				resCh <- recvResult{got, err}
				return
			}
			if h.Length != blockBytes {
				resCh <- recvResult{got, fmt.Errorf("frame %d length %d", i, h.Length)}
				return
			}
			got++
			_ = f
		}
		resCh <- recvResult{got, nil}
	}()

	hashes := make([]string, 0, blocks)
	for i := 0; i < blocks; i++ {
		data := bytes.Repeat([]byte{byte(i)}, blockBytes)
		hash := fmt.Sprintf("dram-block-%02d", i)
		hashes = append(hashes, hash)
		lru.Put(hash, data)
		header, err := encodeDataHeader(Frame{
			Type:    FrameData,
			BlockID: hash,
			Length:  blockBytes,
		}, crc32.Checksum(data, crc32cTable))
		if err != nil {
			t.Fatalf("encode header: %v", err)
		}
		if err := zc.Send(hash, header, data); err != nil {
			t.Fatalf("zerocopy send block %d: %v", i, err)
		}
	}

	res := <-resCh
	if res.err != nil {
		t.Fatalf("peer read failed after %d blocks: %v", res.blocks, res.err)
	}
	if res.blocks != blocks {
		t.Fatalf("peer received %d blocks, want %d", res.blocks, blocks)
	}

	deadline := time.Now().Add(5 * time.Second)
	for zc.Completed() < int64(blocks) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := zc.Completed(); got != int64(blocks) {
		z, _ := zc.(*zeroCopySessionImpl)
		pending := 0
		if z != nil {
			z.mu.Lock()
			pending = len(z.pending)
			z.mu.Unlock()
		}
		t.Fatalf("zerocopy completions = %d (pending %d), want %d", got, pending, blocks)
	}
	for _, h := range hashes {
		if got := lru.RefCount(h); got != 0 {
			t.Fatalf("refcount of %s = %d after completion, want 0", h, got)
		}
	}
}

// TestZeroCopyPinPreventsEviction 断言 Pin 后驱逐跳过该块，Unpin 后可回收。
func TestZeroCopyPinPreventsEviction(t *testing.T) {
	lru := cache.New(40)
	lru.Put("a", make([]byte, 40))
	if !lru.Pin("a") {
		t.Fatal("pin existing block failed")
	}
	// 容量已满且唯一的队尾块被 pin，无法驱逐，b 仍可加入。
	lru.Put("b", make([]byte, 40))
	if _, ok := lru.Get("a"); !ok {
		t.Fatal("pinned block a must not be evicted")
	}
	if got := lru.RefCount("a"); got != 1 {
		t.Fatalf("refcount = %d, want 1", got)
	}

	lru.Unpin("a")
	if got := lru.RefCount("a"); got != 0 {
		t.Fatalf("refcount after unpin = %d, want 0", got)
	}
	lru.Put("c", make([]byte, 40))
	if _, ok := lru.Get("a"); ok {
		t.Fatal("block a should be reclaimable after unpin")
	}
}
