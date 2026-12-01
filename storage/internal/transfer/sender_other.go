//go:build !linux

package transfer

import (
	"net"
	"os"
)

// sendFileRange 在非 linux 上回退为普通读加写，保证跨平台编译。
// 该路径不满足直发语义，仅用于其他平台的构建与测试。
func sendFileRange(conn net.Conn, file *os.File, off, length int64) (int64, error) {
	return readWriteRange(conn, file, off, length)
}

// fadviseDontNeed 在非 linux 上是空操作，没有等价的页缓存释放接口。
func fadviseDontNeed(fd int, off, length int64) error {
	return nil
}
