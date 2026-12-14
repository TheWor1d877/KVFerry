package index

import (
	"fmt"
	"strings"
)

// testLayout 是测试固定布局指纹（D312）：16 位小写十六进制。
const testLayout = "0123456789abcdef"

// testHash 把测试标签映射成 64 位小写十六进制块哈希（D312）：取标签字节的十六进制
// 后补零，同一标签稳定映射且保持标签字典序，便于用例按标签顺序断言。
func testHash(label string) string {
	h := fmt.Sprintf("%x", label)
	if len(h) >= 64 {
		return h[:64]
	}
	return h + strings.Repeat("0", 64-len(h))
}

// testKey 把测试标签转成三段键（D312）：分片取零值，布局取测试固定值，块哈希由
// 标签派生；同一标签在登记、查询与响应断言中指向同一键。
func testKey(label string) Key {
	return Key{LayoutID: testLayout, BlockHash: testHash(label)}
}
