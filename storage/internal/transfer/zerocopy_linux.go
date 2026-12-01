//go:build linux

package transfer

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
)

// maxErrQueueOOB 是错误队列控制消息缓冲。一条 SO_EE_ORIGIN_ZEROCOPY 通知的
// cmsghdr 加 sock_extended_err 不超过 32 字节，128 字节留足余量。
const maxErrQueueOOB = 128

// zerocopyChunkMax 是单次 MSG_ZEROCOPY sendmsg 的数据分片上限。内核挂页预算
// 受 net.core.optmem_max 约束（缺省 128 KiB ≈ 32 页），单段超预算恒返 ENOBUFS；
// 64 KiB 一片留出余量，大块由 sendAll 逐片发送。
const zerocopyChunkMax = 64 * 1024

// zeroCopySessionImpl 是一条连接的 MSG_ZEROCOPY 会话。
// pending 按发送顺序记录块哈希，错误队列每收到一条完成通知就从队首 Unpin
// 一个块，保证内核读完页之前 LRU 不回收该块。
type zeroCopySessionImpl struct {
	conn *net.TCPConn
	raw  syscall.RawConn
	fd   int
	lru  *cache.LRU

	mu      sync.Mutex
	pending []string

	// sendMsgFn 仅供测试注入部分写与失败，nil 表示走真实 sendmsg。
	sendMsgFn func(p []byte) (int, error)

	completed atomic.Int64
	// ownConn 表示会话被登记为连接的唯一 zerocopy 会话，Close 时应关闭连接；
	// 并发首次发送产生的重复会话未登记，Discard 只停线程不碰连接。
	ownConn   atomic.Bool
	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

// newZeroCopySession 打开 SO_ZEROCOPY 并起错误队列读循环。内核不支持时返回
// ErrZeroCopyUnsupported，调用方回退普通写。
func newZeroCopySession(conn *net.TCPConn, lru *cache.LRU) (zeroCopySession, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return nil, err
	}
	var fd int
	var serr error
	if err := raw.Control(func(f uintptr) {
		fd = int(f)
		serr = unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_ZEROCOPY, 1)
	}); err != nil {
		return nil, err
	}
	if serr != nil {
		if errors.Is(serr, unix.EOPNOTSUPP) || errors.Is(serr, unix.ENOTSUP) || errors.Is(serr, unix.ENOPROTOOPT) {
			return nil, ErrZeroCopyUnsupported
		}
		return nil, serr
	}
	z := &zeroCopySessionImpl{
		conn: conn,
		raw:  raw,
		fd:   fd,
		lru:  lru,
		done: make(chan struct{}),
	}
	z.wg.Add(1)
	go z.readErrQueue()
	return z, nil
}

// Send 先 Pin 块再写帧头与数据。Pin 失败时未写任何字节，返回
// ErrZeroCopyPinMiss 让 Sender 安全退化；帧头未写出时数据段尚未进入 pending，
// 立即回收 Pin；数据段已进入 pending 的引用只由错误队列完成通知回收。
func (z *zeroCopySessionImpl) Send(hash string, header, data []byte) error {
	if !z.lru.Pin(hash) {
		return ErrZeroCopyPinMiss
	}
	if err := writeFullWithTimeout(z.conn, header, sendWaitTimeout); err != nil {
		z.lru.Unpin(hash)
		return err
	}
	return z.sendAll(hash, data)
}

// sendAll 用 MSG_ZEROCOPY 发送数据。一次 sendmsg 产生一条完成通知，第一次
// 发送复用 Send 里的 Pin，后续补发各自 Pin 一份，通知线程按 pending 逐条 Unpin。
// 发送按 zerocopyChunkMax 分片：内核 MSG_ZEROCOPY 的挂页预算受 optmem_max
// 约束（缺省 128 KiB，约 32 页），超过预算的 sendmsg 恒返 ENOBUFS，大块必须
// 分片；每片走完整的通知循环后再发下一片。
// 失败时只有未进入 pending 的引用立即回收，已进入 pending 的等完成通知。
func (z *zeroCopySessionImpl) sendAll(hash string, data []byte) error {
	send := z.sendMsg
	if z.sendMsgFn != nil {
		send = z.sendMsgFn
	}
	off := 0
	for off < len(data) {
		end := off + zerocopyChunkMax
		if end > len(data) {
			end = len(data)
		}
		n, err := send(data[off:end])
		if n > 0 {
			if off > 0 {
				z.lru.Pin(hash)
			}
			z.pushPending(hash)
			off += n
		}
		if err != nil {
			if off == 0 {
				// 没有任何片段进入 pending，Send 的 Pin 未被通知覆盖。
				z.lru.Unpin(hash)
			}
			return err
		}
		if n == 0 {
			if off == 0 {
				z.lru.Unpin(hash)
			}
			return io.ErrShortWrite
		}
	}
	if len(data) == 0 {
		// 没有数据段，Send 的 Pin 没有待通知覆盖。
		z.lru.Unpin(hash)
	}
	return nil
}

func (z *zeroCopySessionImpl) sendMsg(p []byte) (int, error) {
	deadline := time.Now().Add(sendWaitTimeout)
	for {
		var n int
		var serr error
		if err := z.raw.Control(func(fd uintptr) {
			n, serr = unix.SendmsgN(int(fd), p, nil, nil, unix.MSG_ZEROCOPY)
		}); err != nil {
			return n, err
		}
		switch {
		case serr == nil:
			return n, nil
		case serr == unix.EINTR:
			continue
		case serr == unix.EAGAIN || serr == unix.EWOULDBLOCK:
			if n > 0 {
				return n, nil
			}
			if err := waitWritable(z.fd, deadline); err != nil {
				return 0, err
			}
		case serr == unix.ENOBUFS:
			// 内核 zerocopy 通知内存暂满（大块一次挂页超出 optmem 预算），
			// 与 EAGAIN 同语义：等完成通知释放后重试，不当作发送失败。
			if n > 0 {
				return n, nil
			}
			if err := waitWritable(z.fd, deadline); err != nil {
				return 0, err
			}
		default:
			return n, serr
		}
	}
}

func (z *zeroCopySessionImpl) pushPending(hash string) {
	z.mu.Lock()
	z.pending = append(z.pending, hash)
	z.mu.Unlock()
}

// Completed 返回错误队列已收到的 zerocopy 完成通知数。
func (z *zeroCopySessionImpl) Completed() int64 {
	return z.completed.Load()
}

// OwnConn 标记本会话为该连接唯一的 zerocopy 会话，Close 时关闭连接。
func (z *zeroCopySessionImpl) OwnConn() {
	z.ownConn.Store(true)
}

// Close 关闭连接、停止错误队列读循环后回收 pending 里全部引用，可重复调用。
// 连接关闭后内核不再投递完成通知，剩余引用必须在这里兜底释放，否则 LRU 会
// 永久 Pin 住这些块。
func (z *zeroCopySessionImpl) Close() {
	z.closeOnce.Do(func() {
		if z.ownConn.Load() && z.conn != nil {
			_ = z.conn.Close()
		}
		close(z.done)
		z.wg.Wait()
		z.drainPending()
	})
}

// Discard 停止未被登记的重复会话，不关闭共享连接。
func (z *zeroCopySessionImpl) Discard() {
	z.closeOnce.Do(func() {
		close(z.done)
		z.wg.Wait()
		z.drainPending()
	})
}

// readErrQueue 独立于发送线程轮询错误队列。阻塞读会挂住连接关闭，这里用
// 100ms 超时轮询，既能让 Close 及时退出，又不占用发送路径。
// 无论是 Close 还是轮询出错退出，都把 pending 剩余引用一并回收。
func (z *zeroCopySessionImpl) readErrQueue() {
	defer z.wg.Done()
	buf := make([]byte, 1)
	oob := make([]byte, maxErrQueueOOB)
	pfd := []unix.PollFd{{Fd: int32(z.fd), Events: unix.POLLERR | unix.POLLIN}}
	for {
		select {
		case <-z.done:
			z.drainPending()
			return
		default:
		}
		n, err := unix.Poll(pfd, 100)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			z.drainPending()
			return
		}
		if n == 0 {
			continue
		}
		for {
			_, oobn, _, _, err := unix.Recvmsg(z.fd, buf, oob, unix.MSG_ERRQUEUE|unix.MSG_DONTWAIT)
			if err == unix.EAGAIN || err == unix.EWOULDBLOCK {
				break
			}
			if err != nil {
				z.drainPending()
				return
			}
			cnt, ok := zeroCopyProgress(oob[:oobn])
			if !ok {
				continue
			}
			// 内核会把连续多个发送的完成通知合并，ee_info 是已完成的最后一个
			// zerocopy id。按 id 水位算实际完成块数，而不是按消息条数。
			total := int64(cnt) + 1
			cur := z.completed.Load()
			if total <= cur {
				continue
			}
			z.completed.Store(total)
			z.unpinN(int(total - cur))
		}
	}
}

// drainPending 清空 pending 并回收全部剩余引用。Close 与错误队列退出路径共用，
// 两者都在读循环停止后调用，不会重复扣减。
func (z *zeroCopySessionImpl) drainPending() {
	z.mu.Lock()
	hashes := z.pending
	z.pending = nil
	z.mu.Unlock()
	for _, h := range hashes {
		z.lru.Unpin(h)
	}
}

// unpinN 从 pending 队首回收 cnt 个块。通知与发送同序，队首即最早未完成块。
func (z *zeroCopySessionImpl) unpinN(cnt int) {
	z.mu.Lock()
	var hashes []string
	for i := 0; i < cnt && len(z.pending) > 0; i++ {
		hashes = append(hashes, z.pending[0])
		z.pending = z.pending[1:]
	}
	z.mu.Unlock()
	for _, h := range hashes {
		z.lru.Unpin(h)
	}
}

// zeroCopyProgress 从 oob 里取 SO_EE_ORIGIN_ZEROCOPY 通知覆盖的最后 zerocopy id。
// sock_extended_err 的 ee_info 是本条通知的起始 id，ee_data 是结束 id；内核会把
// 连续多个发送合并成一条，取两者较大值作为已完成水位。
func zeroCopyProgress(oob []byte) (uint32, bool) {
	msgs, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return 0, false
	}
	var last uint32
	found := false
	for _, m := range msgs {
		// sock_extended_err：errno 0-4、origin 4、type 5、code 6、pad 7、
		// info 8-12、data 12-16。
		if len(m.Data) < 16 {
			continue
		}
		if m.Data[4] != unix.SO_EE_ORIGIN_ZEROCOPY {
			continue
		}
		info := binary.NativeEndian.Uint32(m.Data[8:12])
		data := binary.NativeEndian.Uint32(m.Data[12:16])
		if data > info {
			info = data
		}
		if !found || info > last {
			last = info
		}
		found = true
	}
	return last, found
}
