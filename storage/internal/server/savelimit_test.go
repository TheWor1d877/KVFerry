package server

import (
	"context"
	"testing"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/blocktest"
	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/spec"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
	"github.com/TheWor1d877/KVFerry/storage/internal/transfer"
)

// saveLimitSpec 是限速用例的节点口径，块字节 64。
func saveLimitSpec() spec.KVCacheSpec {
	return spec.KVCacheSpec{BlockBytes: 64, KVPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 0}
}

// newSaveLimitServer 建立带可选限速器的 BlockStore 服务端，直接方法调用不经 gRPC。
func newSaveLimitServer(t *testing.T, limiter *transfer.Limiter) *Server {
	t.Helper()
	dir := t.TempDir()
	nodeSpec := saveLimitSpec()
	store, err := segment.Open(dir, "node-1", nodeSpec, 1<<20, segment.Options{})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return New(Deps{
		NodeID:          "node-1",
		Store:           store,
		Cache:           cache.New(0),
		NodeSpec:        nodeSpec,
		MaxMessageBytes: 1 << 20,
		SaveLimiter:     limiter,
		Log:             telemetry.New(),
	})
}

func saveLimitReq(hash string) *api.PutBlockRequest {
	data := make([]byte, 64)
	nodeSpec := saveLimitSpec()
	return &api.PutBlockRequest{
		NodeId:    "node-1",
		BlockKey:  keyProtoOf(hash),
		Spec:      &api.KVSpec{BlockBytes: nodeSpec.BlockBytes, KvPrecision: nodeSpec.KVPrecision, BytesPerToken: nodeSpec.BytesPerToken, AlignmentPad: nodeSpec.AlignmentPad},
		BlockData: data,
	}
}

// TestPutBlockRateLimiterThrottlesWrites 覆盖写入限速接线（R33）：注入限速器后
// save 写速率按比例口径受限，块字节超过桶容量时写入等待令牌补满后落盘；
// 限速器关闭或未注入时写入按盘能力执行，响应不受限速影响。
func TestPutBlockRateLimiterThrottlesWrites(t *testing.T) {
	// 桶容量 64 字节（一块），速率 1 Mbps：首块吃满桶，后续块等待补桶。
	limiter := transfer.NewLimiter(1, 64)
	s := newSaveLimitServer(t, limiter)
	ctx := context.Background()
	for i := 0; i < 4; i++ {
		resp, err := s.PutBlock(ctx, saveLimitReq(blocktest.Key("hash-limited")))
		if err != nil {
			t.Fatalf("put with limiter: %v", err)
		}
		if resp.GetSegmentSeq() < 0 {
			t.Errorf("segment seq = %d, want assigned", resp.GetSegmentSeq())
		}
	}
	if got := limiter.RateWait(); got <= 0 {
		t.Errorf("rate wait = %v, want positive while throttle active", got)
	}

	// 限速关闭（rate 为零）：令牌即取即得，无等待。
	off := transfer.NewLimiter(0, 0)
	s = newSaveLimitServer(t, off)
	for i := 0; i < 4; i++ {
		if _, err := s.PutBlock(ctx, saveLimitReq(blocktest.Key("hash-unthrottled"))); err != nil {
			t.Fatalf("put with limiter off: %v", err)
		}
	}
	if got := off.RateWait(); got != 0 {
		t.Errorf("rate wait = %v, want zero when limiter disabled", got)
	}

	// 未注入限速器：写入按盘能力执行。
	s = newSaveLimitServer(t, nil)
	for i := 0; i < 4; i++ {
		if _, err := s.PutBlock(ctx, saveLimitReq(blocktest.Key("hash-no-limiter"))); err != nil {
			t.Fatalf("put without limiter: %v", err)
		}
	}
}
