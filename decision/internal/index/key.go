package index

import (
	"strconv"
	"strings"

	storageapi "github.com/TheWor1d877/KVFerry/storage/api"
	"google.golang.org/protobuf/proto"
)

// 三段键各段的格式口径（D312）：layout_id 取布局指纹 SHA-256 前 16 位十六进制，
// block_hash 取 64 位十六进制，均限小写；shard_id 三段为 uint32。大小写混用会让
// 同一布局或同一块落进两个键空间，入口一律拒绝而不归一化。
const (
	// layoutHexLen 是 layout_id 的定长十六进制位数（D312）。
	layoutHexLen = 16
	// hashHexLen 是 block_hash 的定长十六进制位数（D312）。
	hashHexLen = 64
)

// Key 是命中索引的三段键（布局，分片，块哈希）：vLLM 的块哈希只含 token 前缀，
// 不含模型、并行宽度、精度与块大小，同一块哈希在不同布局或不同分片下字节排布
// 不同，故索引键必须带布局与分片；同 block_hash 不同 layout_id 或不同 shard_id
// 的条目在索引内互不可见。值类型可直接作 map 键（D312）。
type Key struct {
	LayoutID  string // 布局指纹，十六进制字符串
	PPRank    uint32 // 流水线并行秩
	DCPRank   uint32 // 解码上下文并行秩
	TPRank    uint32 // 张量并行秩，调用方已按副本宽度归并的分片号
	BlockHash string // 块哈希
}

// ParseKey 从协议三段键构造索引键（D312）：layout_id、shard_id、block_hash 三段
// 任一缺失或格式非法即为非法，返回零值键与明确 reason，不回退裸哈希；调用方据此
// 拒绝请求或跳过条目。格式口径与存储侧一致：layout_id 为 16 位小写十六进制，
// block_hash 为 64 位小写十六进制。
func ParseKey(k *storageapi.BlockKey) (Key, string) {
	if k == nil {
		return Key{}, "block_key is required"
	}
	if k.GetLayoutId() == "" {
		return Key{}, "block_key.layout_id is required"
	}
	if !isLowerHex(k.GetLayoutId()) || len(k.GetLayoutId()) != layoutHexLen {
		return Key{}, "block_key.layout_id must be 16 lowercase hex chars"
	}
	if k.GetShardId() == nil {
		return Key{}, "block_key.shard_id is required"
	}
	if k.GetBlockHash() == "" {
		return Key{}, "block_key.block_hash is required"
	}
	if !isLowerHex(k.GetBlockHash()) || len(k.GetBlockHash()) != hashHexLen {
		return Key{}, "block_key.block_hash must be 64 lowercase hex chars"
	}
	sh := k.GetShardId()
	return Key{
		LayoutID:  k.GetLayoutId(),
		PPRank:    sh.GetPpRank(),
		DCPRank:   sh.GetDcpRank(),
		TPRank:    sh.GetTpRank(),
		BlockHash: k.GetBlockHash(),
	}, ""
}

// isLowerHex 判定字符串是否只含小写十六进制字符（D312）。
func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return len(s) > 0
}

// ParseKeys 逐条解析协议三段键列表：任一条非法即返回 false 与该条的 reason，
// out 只在选择返回时使用。
func ParseKeys(ks []*storageapi.BlockKey) ([]Key, string) {
	out := make([]Key, 0, len(ks))
	for _, k := range ks {
		key, reason := ParseKey(k)
		if reason != "" {
			return nil, reason
		}
		out = append(out, key)
	}
	return out, ""
}

// SameLayoutChain 校验整条前缀链布局一致（键空间升级口径）：布局不一致的块不
// 得出现在同一前缀链上，任一条 layout_id 与首条不同即返回 false 与明确 reason。
func SameLayoutChain(keys []Key) (string, bool) {
	if len(keys) == 0 {
		return "", true
	}
	layout := keys[0].LayoutID
	for _, k := range keys[1:] {
		if k.LayoutID != layout {
			return "layout_id differs within one prefix chain: " + layout + " vs " + k.LayoutID, false
		}
	}
	return "", true
}

// ToBlockKey 把索引键还原成协议三段键，供响应与下发报文回填（D312）。
func (k Key) ToBlockKey() *storageapi.BlockKey {
	return &storageapi.BlockKey{
		LayoutId:  proto.String(k.LayoutID),
		ShardId:   &storageapi.ShardId{PpRank: k.PPRank, DcpRank: k.DCPRank, TpRank: k.TPRank},
		BlockHash: proto.String(k.BlockHash),
	}
}

// WithShard 在同一逻辑块上换分片段（PDM2 布局分片集展开）：布局指纹与块哈希保持
// 不变，只替换分片三元组，供逐分片查命中索引。
func (k Key) WithShard(pp, dcp, tp uint32) Key {
	k.PPRank, k.DCPRank, k.TPRank = pp, dcp, tp
	return k
}

// IsZero 报告键是否零值（未填三段），调用方据此判断键缺失。
func (k Key) IsZero() bool {
	return k == Key{}
}

// String 是索引键的日志与导出形态：`layout-pp.dcp.tp-hash`，与存储侧
// storage/internal/block/key.go 的 Canonical 同形（D312），供打点、管理端点与
// 测试比对。
func (k Key) String() string {
	return k.LayoutID + "-" +
		strconv.FormatUint(uint64(k.PPRank), 10) + "." +
		strconv.FormatUint(uint64(k.DCPRank), 10) + "." +
		strconv.FormatUint(uint64(k.TPRank), 10) + "-" +
		k.BlockHash
}

// ParseKeyString 从 String() 形态还原索引键，供管理端点入参解析（D312）：形态与
// 存储侧 storage/internal/block/key.go 的 Canonical 同形，按 `-` 切三段、分片段
// 按 `.` 切三段，三段缺段或格式非法返回 false。
func ParseKeyString(s string) (Key, bool) {
	parts := strings.Split(s, "-")
	if len(parts) != 3 || parts[0] == "" || parts[2] == "" {
		return Key{}, false
	}
	if !isLowerHex(parts[0]) || len(parts[0]) != layoutHexLen {
		return Key{}, false
	}
	if !isLowerHex(parts[2]) || len(parts[2]) != hashHexLen {
		return Key{}, false
	}
	ranks := strings.Split(parts[1], ".")
	if len(ranks) != 3 {
		return Key{}, false
	}
	vals := make([]uint64, 3)
	for i, r := range ranks {
		v, err := strconv.ParseUint(r, 10, 32)
		if err != nil {
			return Key{}, false
		}
		vals[i] = v
	}
	return Key{
		LayoutID:  parts[0],
		PPRank:    uint32(vals[0]),
		DCPRank:   uint32(vals[1]),
		TPRank:    uint32(vals[2]),
		BlockHash: parts[2],
	}, true
}
