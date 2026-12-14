package server

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/decision/api"
	storageapi "github.com/TheWor1d877/KVFerry/storage/api"
)

// TestQueryDecisionValidatesBlockKeys 覆盖决策查询的三段键校验（D312）：合法三段键
// 通过、缺段与格式非法拒绝、空键链拒绝、release 空前缀查询放行（D296）。块标识只有
// block_keys 一条来源，不存在平行哈希链的条数对齐校验。
func TestQueryDecisionValidatesBlockKeys(t *testing.T) {
	svc := NewDecisionService()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	layout, hash := testLayout, testHash("hash-a")
	shortLayout := "0123"
	cases := []struct {
		name string
		req  *api.DecisionQueryRequest
		code codes.Code
	}{
		{
			name: "valid three-segment key",
			req: &api.DecisionQueryRequest{
				BlockKeys: []*storageapi.BlockKey{testBlockKey("hash-a")},
			},
			code: codes.OK,
		},
		{
			name: "missing shard_id",
			req: &api.DecisionQueryRequest{
				BlockKeys: []*storageapi.BlockKey{{LayoutId: &layout, BlockHash: &hash}},
			},
			code: codes.InvalidArgument,
		},
		{
			name: "missing block_hash",
			req: &api.DecisionQueryRequest{
				BlockKeys: []*storageapi.BlockKey{{LayoutId: &layout, ShardId: &storageapi.ShardId{}}},
			},
			code: codes.InvalidArgument,
		},
		{
			name: "malformed layout_id",
			req: &api.DecisionQueryRequest{
				BlockKeys: []*storageapi.BlockKey{{
					LayoutId:  &shortLayout,
					ShardId:   &storageapi.ShardId{},
					BlockHash: &hash,
				}},
			},
			code: codes.InvalidArgument,
		},
		{
			name: "empty block_keys",
			req:  &api.DecisionQueryRequest{},
			code: codes.InvalidArgument,
		},
		{
			name: "release with empty prefix",
			req: &api.DecisionQueryRequest{
				SessionPolicy: api.SessionPolicy_SESSION_POLICY_RELEASE,
			},
			code: codes.OK,
		},
	}
	for _, tc := range cases {
		_, err := svc.QueryDecision(ctx, tc.req)
		if got := status.Code(err); got != tc.code {
			t.Errorf("%s: code = %v (err %v), want %v", tc.name, got, err, tc.code)
		}
	}
}

// TestQueryRetentionRejectsMalformedBlockKey 覆盖保留查询的三段键校验（D312）：空键链
// 与缺段、格式非法的键按 InvalidArgument 拒绝。块标识只有 block_keys 一条来源，不存在
// 平行哈希链的条数对齐校验。
func TestQueryRetentionRejectsMalformedBlockKey(t *testing.T) {
	svc := NewDecisionService()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	layout, hash := testLayout, testHash("hash-a")
	shortLayout := "0123"
	cases := []struct {
		name string
		req  *api.RetentionQueryRequest
	}{
		{
			name: "missing block_keys",
			req:  &api.RetentionQueryRequest{Session: "sess-r"},
		},
		{
			name: "missing shard_id",
			req: &api.RetentionQueryRequest{
				Session:   "sess-r",
				BlockKeys: []*storageapi.BlockKey{{LayoutId: &layout, BlockHash: &hash}},
			},
		},
		{
			name: "malformed layout_id",
			req: &api.RetentionQueryRequest{
				Session: "sess-r",
				BlockKeys: []*storageapi.BlockKey{{
					LayoutId:  &shortLayout,
					ShardId:   &storageapi.ShardId{},
					BlockHash: &hash,
				}},
			},
		},
	}
	for _, tc := range cases {
		if _, err := svc.QueryRetention(ctx, tc.req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: code = %v (err %v), want InvalidArgument", tc.name, status.Code(err), err)
		}
	}
}
