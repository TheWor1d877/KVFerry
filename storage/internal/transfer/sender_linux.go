//go:build linux

package transfer

import (
	"net"
	"os"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// sendFileRange 用 Linux sendfile 把段文件 [off, off+length) 写到连接，返回
// 本次写出的字节数。Go 的 socket fd 是非阻塞的，sendfile 会返回 EAGAIN，
// 这里先取可写再重试；EINTR 直接重试。短写交给外层 sendRange 循环补发。
func sendFileRange(conn net.Conn, file *os.File, off, length int64) (int64, error) {
	if length <= 0 {
		return 0, nil
	}
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		return readWriteRange(conn, file, off, length)
	}
	raw, err := tcp.SyscallConn()
	if err != nil {
		return 0, err
	}
	var fd int
	if err := raw.Control(func(f uintptr) { fd = int(f) }); err != nil {
		return 0, err
	}
	infd := int(file.Fd())
	deadline := time.Now().Add(sendWaitTimeout)
	for {
		var n int
		var serr error
		if err := raw.Control(func(uintptr) {
			n, serr = syscall.Sendfile(fd, infd, &off, int(length))
		}); err != nil {
			return int64(n), err
		}
		switch {
		case serr == nil:
			return int64(n), nil
		case serr == syscall.EINTR:
			continue
		case serr == syscall.EAGAIN || serr == syscall.EWOULDBLOCK:
			if n > 0 {
				return int64(n), nil
			}
			if err := waitWritable(fd, deadline); err != nil {
				return 0, err
			}
		default:
			return int64(n), serr
		}
	}
}

// fadviseDontNeed 释放段文件页缓存。syscall 包没有 Fadvise，用 x/sys/unix 的
// 同义封装，advice 与 R39 取 POSIX_FADV_DONTNEED。
func fadviseDontNeed(fd int, off, length int64) error {
	return unix.Fadvise(fd, off, length, unix.FADV_DONTNEED)
}

// waitWritable 等到 fd 可写或超时，避免对端不读时无限占住发送 goroutine。
func waitWritable(fd int, deadline time.Time) error {
	pfd := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLOUT}}
	for {
		if time.Now().After(deadline) {
			return ErrSendTimeout
		}
		n, err := unix.Poll(pfd, 100)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return err
		}
		if n > 0 {
			return nil
		}
	}
}
