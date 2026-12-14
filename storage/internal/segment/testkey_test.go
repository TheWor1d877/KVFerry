package segment

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/TheWor1d877/KVFerry/storage/internal/block"
)

// testLayoutID 是用例统一使用的布局指纹，取 16 位小写十六进制（D312）。
const testLayoutID = "0123456789abcdef"

// testKey 把用例短标识映射成合法三段键：布局固定、分片默认零、哈希取标识的 SHA-256。
// 用例只看键的同一性与互不可见，不关心哈希具体取值（D312）。
func testKey(id string) block.Key {
	sum := sha256.Sum256([]byte(id))
	return block.Key{LayoutID: testLayoutID, Hash: hex.EncodeToString(sum[:])}
}

// testKeyStr 返回用例三段键的规范形态，供段层字符串键位使用（D312）。
func testKeyStr(id string) string { return testKey(id).Canonical() }

// containsKey 判定列表是否含指定键，用于不依赖顺序的集合断言（D312）。
func containsKey(keys []string, want string) bool {
	for _, k := range keys {
		if k == want {
			return true
		}
	}
	return false
}
