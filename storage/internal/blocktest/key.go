// Package blocktest 提供测试用三段键构造器（D312），只被 *_test.go 引用。
package blocktest

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/block"
)

// LayoutID 是用例统一使用的布局指纹，取 16 位小写十六进制。
const LayoutID = "0123456789abcdef"

// Obj 把用例短标识映射成合法三段键：布局固定、分片默认零、哈希取标识的 SHA-256。
func Obj(id string) block.Key {
	sum := sha256.Sum256([]byte(id))
	return block.Key{LayoutID: LayoutID, Hash: hex.EncodeToString(sum[:])}
}

// Key 返回用例三段键的规范形态，供段层字符串键位使用。
func Key(id string) string { return Obj(id).Canonical() }

// Canonical 返回协议三段键的规范形态（D312），缺段或格式非法时回空串。
func Canonical(bk *api.BlockKey) string {
	k, err := block.KeyFromProto(bk)
	if err != nil {
		return ""
	}
	return k.Canonical()
}
