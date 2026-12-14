package block

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/TheWor1d877/KVFerry/storage/api"
)

// 三段键各段的格式口径（D312）：layout_id 取布局指纹 SHA-256 前 16 位十六进制，
// block_hash 沿用现有 64 位十六进制口径，均限小写；大小写混用会让同一布局或
// 同一块落进两个键空间，入口一律拒绝而不是归一化，避免猜测调用方意图。
const (
	// LayoutHexLen 是 layout_id 的定长十六进制位数。
	LayoutHexLen = 16
	// HashHexLen 是 block_hash 的定长十六进制位数。
	HashHexLen = 64
)

// 三段键校验的哨兵错误：gRPC 入口据此回 InvalidArgument 并带明确 reason（D312）。
var (
	// ErrMissingBlockKey 表示请求未携带 block_key。
	ErrMissingBlockKey = errors.New("block_key is required")
	// ErrMissingLayoutID 表示 block_key 未携带 layout_id。
	ErrMissingLayoutID = errors.New("block_key.layout_id is required")
	// ErrMissingShardID 表示 block_key 未携带 shard_id。
	ErrMissingShardID = errors.New("block_key.shard_id is required")
	// ErrMissingBlockHash 表示 block_key 未携带 block_hash。
	ErrMissingBlockHash = errors.New("block_key.block_hash is required")
	// ErrBadLayoutID 表示 layout_id 不是 16 位小写十六进制。
	ErrBadLayoutID = errors.New("layout_id must be 16 lowercase hex chars")
	// ErrBadHash 表示 block_hash 不是 64 位小写十六进制。
	ErrBadHash = errors.New("block_hash must be 64 lowercase hex chars")
	// ErrBadKeyFormat 表示三段键的规范化字符串形态格式非法。
	ErrBadKeyFormat = errors.New("block key is not in <layout>-<pp>.<dcp>.<tp>-<hash> form")
)

// Shard 是块布局分片号三元组，与 proto ShardId 一一对应。
// tp_rank 取除副本宽度归并后的分片号，由连接器侧推导。
type Shard struct {
	PPRank  uint32
	DCPRank uint32
	TPRank  uint32
}

// Key 是块三段键（layout_id，shard_id，block_hash）的内部表示（D312）。
// 段层映射、读缓存、pin 表、清单与环放置全部以本结构或其 Canonical()
// 规范化字符串为键；同一 block_hash 在不同布局或不同分片下键不相等，
// 任何路径都互不可见。
type Key struct {
	LayoutID string
	Shard    Shard
	Hash     string
}

// Canonical 返回三段键的规范化字符串：`layout-pp.dcp.tp-hash`，
// 十进制分片号无前置零。该串是进程内一切字符串键位的统一形态，
// 也是 ring 放置哈希的输入（带 layout_id 与 shard 三个维度）。
func (k Key) Canonical() string {
	var b strings.Builder
	b.Grow(LayoutHexLen + 1 + 11 + 1 + 11 + 1 + 11 + 1 + HashHexLen)
	b.WriteString(k.LayoutID)
	b.WriteByte('-')
	b.WriteString(strconv.FormatUint(uint64(k.Shard.PPRank), 10))
	b.WriteByte('.')
	b.WriteString(strconv.FormatUint(uint64(k.Shard.DCPRank), 10))
	b.WriteByte('.')
	b.WriteString(strconv.FormatUint(uint64(k.Shard.TPRank), 10))
	b.WriteByte('-')
	b.WriteString(k.Hash)
	return b.String()
}

func (k Key) String() string { return k.Canonical() }

// Valid 校验三段键各段是否满足格式口径。
func (k Key) Valid() error {
	if k.LayoutID == "" {
		return ErrMissingLayoutID
	}
	if !isLowerHex(k.LayoutID) || len(k.LayoutID) != LayoutHexLen {
		return fmt.Errorf("%w: got %q", ErrBadLayoutID, k.LayoutID)
	}
	if k.Hash == "" {
		return ErrMissingBlockHash
	}
	if !isLowerHex(k.Hash) || len(k.Hash) != HashHexLen {
		return fmt.Errorf("%w: got %d chars", ErrBadHash, len(k.Hash))
	}
	return nil
}

// KeyFromProto 把 proto BlockKey 转成内部三段键并校验（D312）。
// 任一段未携带或格式非法直接回错误，调用点按 InvalidArgument 拒绝，
// 不回退裸哈希、不做兼容分支。
func KeyFromProto(bk *api.BlockKey) (Key, error) {
	if bk == nil {
		return Key{}, ErrMissingBlockKey
	}
	if bk.LayoutId == nil {
		return Key{}, ErrMissingLayoutID
	}
	if bk.ShardId == nil {
		return Key{}, ErrMissingShardID
	}
	if bk.BlockHash == nil {
		return Key{}, ErrMissingBlockHash
	}
	k := Key{
		LayoutID: bk.GetLayoutId(),
		Shard: Shard{
			PPRank:  bk.GetShardId().GetPpRank(),
			DCPRank: bk.GetShardId().GetDcpRank(),
			TPRank:  bk.GetShardId().GetTpRank(),
		},
		Hash: bk.GetBlockHash(),
	}
	if err := k.Valid(); err != nil {
		return Key{}, err
	}
	return k, nil
}

// ToProto 把内部三段键转回 proto BlockKey，供出站请求与上报并行携带
// （三段键与旧裸哈希同发，旧字段只作过渡期兼容观察）。
func (k Key) ToProto() *api.BlockKey {
	return &api.BlockKey{
		LayoutId:  &k.LayoutID,
		BlockHash: &k.Hash,
		ShardId: &api.ShardId{
			PpRank:  k.Shard.PPRank,
			DcpRank: k.Shard.DCPRank,
			TpRank:  k.Shard.TPRank,
		},
	}
}

// ParseKey 反解 Canonical() 规范化字符串（管理面与 storagectl 入口用）。
// 分片号必须是无前置零的十进制，段格式同 Valid()，非法一律回 ErrBadKeyFormat。
func ParseKey(canonical string) (Key, error) {
	first := strings.IndexByte(canonical, '-')
	if first < 0 {
		return Key{}, fmt.Errorf("%w: %q", ErrBadKeyFormat, canonical)
	}
	last := strings.LastIndexByte(canonical, '-')
	if last <= first {
		return Key{}, fmt.Errorf("%w: %q", ErrBadKeyFormat, canonical)
	}
	k := Key{
		LayoutID: canonical[:first],
		Hash:     canonical[last+1:],
	}
	shardPart := canonical[first+1 : last]
	fields := strings.Split(shardPart, ".")
	if len(fields) != 3 {
		return Key{}, fmt.Errorf("%w: shard part %q", ErrBadKeyFormat, shardPart)
	}
	ranks := [3]*uint32{&k.Shard.PPRank, &k.Shard.DCPRank, &k.Shard.TPRank}
	names := [3]string{"pp_rank", "dcp_rank", "tp_rank"}
	for i, f := range fields {
		if f == "" || (len(f) > 1 && f[0] == '0') || strings.ContainsAny(f, "+xX") {
			return Key{}, fmt.Errorf("%w: %s %q", ErrBadKeyFormat, names[i], f)
		}
		v, err := strconv.ParseUint(f, 10, 32)
		if err != nil {
			return Key{}, fmt.Errorf("%w: %s %q", ErrBadKeyFormat, names[i], f)
		}
		*ranks[i] = uint32(v)
	}
	if err := k.Valid(); err != nil {
		return Key{}, err
	}
	return k, nil
}

// isLowerHex 判定字符串是否只含小写十六进制字符。
func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return len(s) > 0
}
