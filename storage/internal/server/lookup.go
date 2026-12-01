package server

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/block"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// LookupBlocks 一次处理整个块列表，按请求顺序逐块查段层，命中填偏移与长度（D57）。
// 未命中只置 found=false，偏移与长度保持零；整份列表走一次调用，不逐块发 RPC。
// 未就绪按 Unavailable 拒绝，与 GetBlock 一致（D46）。
func (s *Server) LookupBlocks(ctx context.Context, req *api.LookupBlocksRequest) (*api.LookupBlocksResponse, error) {
	start := time.Now()
	hashes := req.GetBlockHashes()
	first := ""
	if len(hashes) > 0 {
		first = hashes[0]
	}
	traceID := telemetry.NewTraceID("lookup", first, time.Now().String())

	if !s.ready() {
		s.log.Warn("lookupblocks rejected", telemetry.Fields{
			TraceID:    traceID,
			NodeID:     s.deps.NodeID,
			Result:     "failed",
			Reason:     block.ErrNotReady.Error(),
			DurationMs: time.Since(start).Milliseconds(),
		})
		return nil, status.Error(codes.Unavailable, block.ErrNotReady.Error())
	}

	entries := make([]*api.LookupEntry, 0, len(hashes))
	var hit, miss int64
	for _, h := range hashes {
		_, off, n, ok := s.deps.Store.Lookup(h)
		if !ok {
			entries = append(entries, &api.LookupEntry{BlockHash: h})
			miss++
			continue
		}
		// 段层按写入口径给出块字节；兜底用节点口径，避免零值长度进响应。
		if n <= 0 {
			n = s.deps.NodeSpec.BlockBytes
		}
		entries = append(entries, &api.LookupEntry{
			BlockHash:     h,
			Found:         true,
			SegmentOffset: off,
			BlockBytes:    n,
		})
		hit++
	}

	// 一次查询只打一条：只记命中与未命中计数，块哈希列表与块内容不进日志（D57）。
	s.log.Info("lookupblocks returned", telemetry.Fields{
		TraceID:    traceID,
		NodeID:     s.deps.NodeID,
		Result:     lookupResult(hit, miss),
		Hit:        hit,
		Miss:       miss,
		DurationMs: time.Since(start).Milliseconds(),
	})

	return &api.LookupBlocksResponse{Entries: entries}, nil
}

// lookupResult 把命中与未命中计数归一为日志 result 字段：hit、partial 或 miss。
func lookupResult(hit, miss int64) string {
	switch {
	case hit == 0 && miss > 0:
		return "miss"
	case hit > 0 && miss > 0:
		return "partial"
	default:
		return "hit"
	}
}
