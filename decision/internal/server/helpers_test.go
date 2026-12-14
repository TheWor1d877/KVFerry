package server

import (
	"fmt"
	"strings"

	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	storageapi "github.com/TheWor1d877/KVFerry/storage/api"
)

// testLayout 是测试固定布局指纹（D312）：16 位小写十六进制。
const testLayout = "0123456789abcdef"

// hashHexLen 是块哈希的定长十六进制位数（D312）。
const hashHexLen = 64

// testHash 把测试标签映射成 64 位小写十六进制块哈希（D312）：取标签字节的十六进制
// 后补零，同一标签稳定映射且保持标签字典序，便于用例按标签顺序断言下发清单。
func testHash(label string) string {
	h := fmt.Sprintf("%x", label)
	if len(h) >= hashHexLen {
		return h[:hashHexLen]
	}
	return h + strings.Repeat("0", hashHexLen-len(h))
}

// testKey 把测试标签转成三段键（D312）：布局取测试固定值，分片取零，块哈希由标签
// 派生。
func testKey(label string) index.Key {
	return index.Key{LayoutID: testLayout, BlockHash: testHash(label)}
}

// testKeyShard 按显式分片构造三段键（D312），供不同分片互不可见的用例。
func testKeyShard(label string, pp, dcp, tp uint32) index.Key {
	return index.Key{LayoutID: testLayout, PPRank: pp, DCPRank: dcp, TPRank: tp, BlockHash: testHash(label)}
}

// testBlockKey 把测试标签转成协议三段键（D312），供请求与上报报文构造。
func testBlockKey(label string) *storageapi.BlockKey {
	return testKey(label).ToBlockKey()
}

// keysFor 按裸哈希链构造同序并行的三段键链（D312），测试构造请求时与
// prefix_hashes / block_hashes 成对携带。
func keysFor(hashes []string) []*storageapi.BlockKey {
	out := make([]*storageapi.BlockKey, 0, len(hashes))
	for _, hash := range hashes {
		out = append(out, testBlockKey(hash))
	}
	return out
}
