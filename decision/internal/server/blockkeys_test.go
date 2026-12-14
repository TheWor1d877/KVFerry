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
// 通过、缺段与格式非法拒绝、block_keys 与 prefix_hashes 条数不一致拒绝、release
// 空前缀查询放行（D296）。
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
				PrefixHashes: []string{hash},
				BlockKeys:    []*storageapi.BlockKey{testBlockKey("hash-a")},
			},
			code: codes.OK,
		},
		{
			name: "missing shard_id",
			req: &api.DecisionQueryRequest{
				PrefixHashes: []string{hash},
				BlockKeys:    []*storageapi.BlockKey{{LayoutId: &layout, BlockHash: &hash}},
			},
			code: codes.InvalidArgument,
		},
		{
			name: "malformed layout_id",
			req: &api.DecisionQueryRequest{
				PrefixHashes: []string{hash},
				BlockKeys: []*storageapi.BlockKey{{
					LayoutId:  &shortLayout,
					ShardId:   &storageapi.ShardId{},
					BlockHash: &hash,
				}},
			},
			code: codes.InvalidArgument,
		},
		{
			name: "block_keys count mismatch",
			req: &api.DecisionQueryRequest{
				PrefixHashes: []string{hash, testHash("hash-b")},
				BlockKeys:    []*storageapi.BlockKey{testBlockKey("hash-a")},
			},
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

// TestQueryRetentionRejectsBlockKeyCountMismatch 覆盖保留查询的三段键条数校验
// （D312）：block_keys 与 block_hashes 条数不一致按 InvalidArgument 拒绝。
func TestQueryRetentionRejectsBlockKeyCountMismatch(t *testing.T) {
	svc := NewDecisionService()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := svc.QueryRetention(ctx, &api.RetentionQueryRequest{
		Session:     "sess-r",
		BlockHashes: []string{testHash("hash-a")},
		BlockKeys:   []*storageapi.BlockKey{testBlockKey("hash-a"), testBlockKey("hash-b")},
	})
	if got := status.Code(err); got != codes.InvalidArgument {
		t.Fatalf("code = %v (err %v), want InvalidArgument", got, err)
	}
}
