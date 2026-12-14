package server

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/block"
	"github.com/TheWor1d877/KVFerry/storage/internal/blocktest"
)

func protoSpec(specBytes int64) *api.KVSpec {
	return &api.KVSpec{BlockBytes: specBytes, KvPrecision: "fp16", BytesPerToken: 8}
}

// TestPutBlockRequiresCanonicalBlockKey 覆盖三段键入口校验（D312）：缺 block_key、
// 缺 layout_id、缺 shard_id、缺 block_hash 与格式非法均按 InvalidArgument 拒绝，
// 不以裸哈希兜底。
func TestPutBlockRequiresCanonicalBlockKey(t *testing.T) {
	e := startServer(t, baseSpec(), 1<<20, 64*4096, true, 0)
	hash := blocktest.Obj("key-check").Hash
	shard := &api.ShardId{}
	data := make([]byte, 64)

	cases := []struct {
		name string
		bk   *api.BlockKey
	}{
		{"missing block_key", nil},
		{"missing layout_id", &api.BlockKey{ShardId: shard, BlockHash: &hash}},
		{"missing shard_id", &api.BlockKey{LayoutId: strPtr("0123456789abcdef"), BlockHash: &hash}},
		{"missing block_hash", &api.BlockKey{LayoutId: strPtr("0123456789abcdef"), ShardId: shard}},
		{"bad layout_id", &api.BlockKey{LayoutId: strPtr("0123456789ABCDEF"), ShardId: shard, BlockHash: &hash}},
		{"bad block_hash", &api.BlockKey{LayoutId: strPtr("0123456789abcdef"), ShardId: shard, BlockHash: strPtr("not-a-hash")}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := e.Client.PutBlock(context.Background(), &api.PutBlockRequest{
				NodeId:    "node-1",
				BlockKey:  tc.bk,
				Spec:      protoSpec(64),
				BlockData: data,
			})
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("put err = %v, want InvalidArgument", err)
			}
		})
	}
}

// TestBlockKeyLayoutAndShardIsolation 覆盖三段键互不可见（D312）：同 block_hash
// 换布局或换分片都读不到原块，原键仍可读回。
func TestBlockKeyLayoutAndShardIsolation(t *testing.T) {
	e := startServer(t, baseSpec(), 1<<20, 64*4096, true, 0)
	key := block.Key{LayoutID: "0123456789abcdef", Hash: blocktest.Obj("iso").Hash}
	data := make([]byte, 64)
	for i := range data {
		data[i] = byte(i)
	}
	if _, err := e.Client.PutBlock(context.Background(), &api.PutBlockRequest{
		NodeId:    "node-1",
		BlockKey:  key.ToProto(),
		Spec:      protoSpec(64),
		BlockData: data,
	}); err != nil {
		t.Fatalf("put base key: %v", err)
	}

	otherLayout := key
	otherLayout.LayoutID = "fedcba9876543210"
	otherShard := key
	otherShard.Shard.TPRank = 1
	for name, k := range map[string]block.Key{"other layout": otherLayout, "other shard": otherShard} {
		t.Run(name, func(t *testing.T) {
			_, err := e.Client.GetBlock(context.Background(), &api.GetBlockRequest{
				BlockKey: k.ToProto(),
				Spec:     protoSpec(64),
			})
			if status.Code(err) != codes.NotFound {
				t.Fatalf("get err = %v, want NotFound", err)
			}
		})
	}

	resp, err := e.Client.GetBlock(context.Background(), &api.GetBlockRequest{BlockKey: key.ToProto(), Spec: protoSpec(64)})
	if err != nil {
		t.Fatalf("get base key: %v", err)
	}
	if string(resp.GetBlockData()) != string(data) {
		t.Error("base key read back bytes differ")
	}
}

func strPtr(s string) *string { return &s }
