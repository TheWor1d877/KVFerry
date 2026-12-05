package server

import (
	"context"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// CompleteRead 处理读完成回执，解掉该请求全部块的暂存 pin（D184）。
// 回执是暂存三源释放之一，不因节点就绪状态拒绝，保证已暂存资源能回收。
// 重复回执按幂等空操作处理。
func (s *Server) CompleteRead(ctx context.Context, req *api.CompleteReadRequest) (*api.CompleteReadResponse, error) {
	s.releaseStaging(req.GetBlockIds(), req.GetRequestId(), "read_complete", req.GetStatus())
	return &api.CompleteReadResponse{}, nil
}

// AbortRead 处理撤读通知，释放该请求全部块的暂存（D184）。
// 撤读与回执、rkey 超期三源并列，缺一不可；不因节点就绪状态拒绝。
func (s *Server) AbortRead(ctx context.Context, req *api.AbortReadRequest) (*api.AbortReadResponse, error) {
	s.releaseStaging(req.GetBlockIds(), req.GetRequestId(), "read_abort", "")
	return &api.AbortReadResponse{}, nil
}

func (s *Server) releaseStaging(blockIDs []string, requestID, reason, status string) {
	if s.deps.Cache != nil {
		for _, id := range blockIDs {
			s.deps.Cache.ReleaseStaging(id)
		}
	}
	bytes, _, pct := int64(0), 0, 0
	if s.deps.Cache != nil {
		bytes, _, pct = s.deps.Cache.StagingStats()
	}
	logFields := telemetry.Fields{
		TraceID:      telemetry.NewTraceID("staging-release", requestID, reason),
		NodeID:       s.deps.NodeID,
		RequestID:    requestID,
		Result:       "staging_released",
		Reason:       reason,
		Blocks:       int64(len(blockIDs)),
		StagingBytes: bytes,
		StagingPct:   pct,
	}
	if status != "" {
		logFields.StateTo = status
	}
	s.log.Info("rdma staging released", logFields)
}
