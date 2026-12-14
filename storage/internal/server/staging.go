package server

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// CompleteRead 处理读完成回执，解掉该请求全部块的暂存 pin（D184）。
// 块标识以 block_keys 为准（D312），任一条缺段或格式非法按 InvalidArgument 拒绝。
// 回执是暂存三源释放之一，不因节点就绪状态拒绝，保证已暂存资源能回收。
// 重复回执按幂等空操作处理。
func (s *Server) CompleteRead(ctx context.Context, req *api.CompleteReadRequest) (*api.CompleteReadResponse, error) {
	keys, err := resolveKeyList(req.GetBlockKeys())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	s.releaseStaging(keys, req.GetRequestId(), "read_complete", req.GetStatus())
	return &api.CompleteReadResponse{}, nil
}

// AbortRead 处理撤读通知，释放该请求全部块的暂存（D184）。
// 块标识以 block_keys 为准（D312），任一条缺段或格式非法按 InvalidArgument 拒绝。
// 撤读与回执、rkey 超期三源并列，缺一不可；不因节点就绪状态拒绝。
func (s *Server) AbortRead(ctx context.Context, req *api.AbortReadRequest) (*api.AbortReadResponse, error) {
	keys, err := resolveKeyList(req.GetBlockKeys())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	s.releaseStaging(keys, req.GetRequestId(), "read_abort", "")
	return &api.AbortReadResponse{}, nil
}

// resolveKeyList 解析三段键列表（D312）：任一条缺段或格式非法直接拒绝，返回按序
// 排列的三段键规范形态。
func resolveKeyList(bks []*api.BlockKey) ([]string, error) {
	out := make([]string, len(bks))
	for i, bk := range bks {
		key, err := resolveKey(bk)
		if err != nil {
			return nil, err
		}
		out[i] = key.Canonical()
	}
	return out, nil
}

func (s *Server) releaseStaging(blockIDs []string, requestID, reason, status string) {
	// 段 pin 释放（D246）：回执与撤读任一到达即解除，pin 表 Remove 幂等，键不存在
	// 为无害空操作；释放失败只记日志，不改变回执受理。
	if s.deps.Pins != nil && len(blockIDs) > 0 {
		for _, id := range blockIDs {
			if err := s.deps.Pins.Remove(id); err != nil {
				s.log.Warn("segment pin release failed", telemetry.Fields{
					NodeID:    s.deps.NodeID,
					BlockHash: id,
					Reason:    err.Error(),
					Result:    "pin_remove_failed",
				})
			}
		}
		s.log.Info("segment pin released", telemetry.Fields{
			TraceID:   telemetry.NewTraceID("segment-pin-release", requestID, reason),
			NodeID:    s.deps.NodeID,
			RequestID: requestID,
			Blocks:    int64(len(blockIDs)),
			Reason:    reason,
			Result:    "segment_pin_released",
		})
	}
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
