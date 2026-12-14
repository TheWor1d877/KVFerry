package index

import (
	"testing"

	storageapi "github.com/TheWor1d877/KVFerry/storage/api"
	"google.golang.org/protobuf/proto"
)

// TestParseKeyAcceptsThreeSegmentKey 覆盖合法三段键按三段原样构造索引键（D312）：
// 布局、分片与块哈希三段齐全且格式合法时通过，规范化字符串可还原同一键。
func TestParseKeyAcceptsThreeSegmentKey(t *testing.T) {
	raw := &storageapi.BlockKey{
		LayoutId:  proto.String(testLayout),
		ShardId:   &storageapi.ShardId{PpRank: 1, DcpRank: 2, TpRank: 3},
		BlockHash: proto.String(testHash("hash-a")),
	}
	key, reason := ParseKey(raw)
	if reason != "" {
		t.Fatalf("ParseKey reason = %q, want empty", reason)
	}
	if key.LayoutID != testLayout || key.PPRank != 1 || key.DCPRank != 2 || key.TPRank != 3 || key.BlockHash != testHash("hash-a") {
		t.Fatalf("key = %+v, want three segments from request", key)
	}
	back, ok := ParseKeyString(key.String())
	if !ok || back != key {
		t.Fatalf("ParseKeyString(%q) = %+v ok=%v, want %+v", key.String(), back, ok, key)
	}
}

// TestParseKeyRejectsMissingSegment 覆盖三段任一段缺失按非法拒绝（D312）：
// 缺 layout_id、缺 shard_id、缺 block_hash 三种都回明确 reason。
func TestParseKeyRejectsMissingSegment(t *testing.T) {
	shard := &storageapi.ShardId{}
	hash := proto.String(testHash("hash-a"))
	layout := proto.String(testLayout)
	cases := map[string]*storageapi.BlockKey{
		"nil key":        nil,
		"missing layout": {ShardId: shard, BlockHash: hash},
		"missing shard":  {LayoutId: layout, BlockHash: hash},
		"missing hash":   {LayoutId: layout, ShardId: shard},
	}
	for name, raw := range cases {
		if _, reason := ParseKey(raw); reason == "" {
			t.Errorf("%s: ParseKey reason = empty, want rejection", name)
		}
	}
}

// TestParseKeyRejectsMalformedSegment 覆盖段格式非法按拒绝（D312）：布局位数或字符
// 非法、块哈希位数或字符非法、大写十六进制都拒绝。
func TestParseKeyRejectsMalformedSegment(t *testing.T) {
	hash := proto.String(testHash("hash-a"))
	cases := map[string]*storageapi.BlockKey{
		"short layout": {
			LayoutId:  proto.String("0123456789abcde"),
			ShardId:   &storageapi.ShardId{},
			BlockHash: hash,
		},
		"uppercase layout": {
			LayoutId:  proto.String("0123456789ABCDEF"),
			ShardId:   &storageapi.ShardId{},
			BlockHash: hash,
		},
		"non hex layout": {
			LayoutId:  proto.String("0123456789abcdeg"),
			ShardId:   &storageapi.ShardId{},
			BlockHash: hash,
		},
		"short hash": {
			LayoutId:  proto.String(testLayout),
			ShardId:   &storageapi.ShardId{},
			BlockHash: proto.String("hash-a"),
		},
		"uppercase hash": {
			LayoutId:  proto.String(testLayout),
			ShardId:   &storageapi.ShardId{},
			BlockHash: proto.String("0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF"),
		},
	}
	for name, raw := range cases {
		if _, reason := ParseKey(raw); reason == "" {
			t.Errorf("%s: ParseKey reason = empty, want rejection", name)
		}
	}
}
