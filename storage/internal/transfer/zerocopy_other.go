//go:build !linux

package transfer

import (
	"net"

	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
)

// newZeroCopySession 在非 linux 上恒返回 ErrZeroCopyUnsupported，
// Sender 记一条日志后回退普通写，保证跨平台编译。
func newZeroCopySession(conn *net.TCPConn, lru *cache.LRU) (zeroCopySession, error) {
	return nil, ErrZeroCopyUnsupported
}
