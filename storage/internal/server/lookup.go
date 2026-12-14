package server

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/block"
	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// LookupBlocks 一次处理整个块列表，按请求顺序逐块查段层，命中填偏移与长度（D57、D312）。
// 块标识以 block_keys 为准，任一条缺段或格式非法按 InvalidArgument 拒绝。
// 未命中只置 found=false，偏移与长度保持零；整份列表走一次调用，不逐块发 RPC。
// RDMA 路径命中块先暂存进读缓存并 pin，暂存完成才回注册地址、rkey 与源端 CRC
// （D182、D184、D200）；暂存未完成（到比例上限、注册失败、缓存关闭）的块按
// 未命中返回，不回地址。
// 直读定档下非暂存命中块走直读命中处理（D246）：现算整块 CRC32C 填 source_crc，
// 命中项携 segment_path，段加读 pin 防驱逐复用；现算或 pin 失败按未命中返回。
// 未就绪按 Unavailable 拒绝，与 GetBlock 一致（D46）。
func (s *Server) LookupBlocks(ctx context.Context, req *api.LookupBlocksRequest) (*api.LookupBlocksResponse, error) {
	start := time.Now()
	keysIn := req.GetBlockKeys()
	first := ""
	if len(keysIn) > 0 {
		first = keysIn[0].GetBlockHash()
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

	keys := make([]block.Key, len(keysIn))
	for i, bk := range keysIn {
		key, err := resolveKey(bk)
		if err != nil {
			s.log.Warn("lookupblocks rejected", telemetry.Fields{
				TraceID:    traceID,
				NodeID:     s.deps.NodeID,
				Result:     "failed",
				Reason:     err.Error(),
				DurationMs: time.Since(start).Milliseconds(),
			})
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		keys[i] = key
	}

	// 直读定档下命中项的段容器路径（D246）：段层是单一数据大文件，容器路径对
	// 全部命中项同值，循环外取一次。
	segPath := ""
	if s.deps.Direct {
		segPath = s.deps.Store.File().Name()
	}
	entries := make([]*api.LookupEntry, 0, len(keys))
	var hit, miss int64
	var stagingDeferred int64
	var directPinned int64
	for i, key := range keys {
		h := key.Canonical()
		_, off, n, ok := s.deps.Store.Lookup(h)
		if !ok {
			entries = append(entries, &api.LookupEntry{BlockKey: keys[i].ToProto()})
			miss++
			continue
		}
		// 段层按写入口径给出块字节；兜底用节点口径，避免零值长度进响应。
		if n <= 0 {
			n = s.deps.NodeSpec.BlockBytes
		}
		if s.deps.Staging {
			region, crc, err := s.stageBlock(h)
			if err != nil {
				// 暂存未完成不回地址，本次按未命中返回，决策走重算（D184）。
				entries = append(entries, &api.LookupEntry{BlockKey: keys[i].ToProto()})
				miss++
				stagingDeferred++
				continue
			}
			entries = append(entries, &api.LookupEntry{
				BlockKey:      keys[i].ToProto(),
				Found:         true,
				SegmentOffset: off,
				BlockBytes:    n,
				MemAddr:       region.Addr,
				Rkey:          region.RKey,
				SourceCrc:     crc,
			})
			hit++
			continue
		}
		// 直读定档命中处理（D246）：现算整块 CRC32C 填 source_crc，段加读 pin 防驱逐
		// 复用；现算失败或 pin 失败按未命中返回，决策走重算。
		if s.deps.Direct {
			data, _, err := s.deps.Store.Get(h)
			if err != nil {
				entries = append(entries, &api.LookupEntry{BlockKey: keys[i].ToProto()})
				miss++
				continue
			}
			if s.deps.Pins != nil {
				if err := s.deps.Pins.Add(h, s.deps.PinGrace); err != nil {
					entries = append(entries, &api.LookupEntry{BlockKey: keys[i].ToProto()})
					miss++
					continue
				}
			}
			entries = append(entries, &api.LookupEntry{
				BlockKey:      keys[i].ToProto(),
				Found:         true,
				SegmentOffset: off,
				BlockBytes:    n,
				SegmentPath:   segPath,
				SourceCrc:     block.CRC32C(data),
			})
			hit++
			directPinned++
			continue
		}
		entries = append(entries, &api.LookupEntry{
			BlockKey:      keys[i].ToProto(),
			Found:         true,
			SegmentOffset: off,
			BlockBytes:    n,
		})
		hit++
	}

	fields := telemetry.Fields{
		TraceID:    traceID,
		NodeID:     s.deps.NodeID,
		Result:     lookupResult(hit, miss),
		Count:      int64(len(keys)),
		Found:      hit,
		Missing:    miss,
		DurationMs: time.Since(start).Milliseconds(),
	}
	if s.deps.Staging {
		bytes, _, pct := s.deps.Cache.StagingStats()
		fields.StagingBytes = bytes
		fields.StagingPct = pct
		if stagingDeferred > 0 {
			fields.Reason = "staging_deferred"
		}
	}
	// 一次查询只打一条：记总块数、命中、未命中与暂存水位，块哈希列表与块内容不进日志（D279）。
	s.log.Info("lookup batch", fields)

	// 直读命中打点（D246）：本次查询存在加 pin 的直读命中段才打，blocks 记本次
	// 加 pin 的命中段数。
	if directPinned > 0 {
		s.log.Info("direct lookup pinned", telemetry.Fields{
			TraceID: traceID,
			NodeID:  s.deps.NodeID,
			Blocks:  directPinned,
			Result:  "direct_pinned",
		})
	}

	return &api.LookupBlocksResponse{Entries: entries}, nil
}

// stageBlock 把命中块暂存进读缓存（D182、D184）：缓存已有块直接用其注册地址，
// 未命中时从段层读进缓存。暂存完成才返回注册地址与 rkey，并带回暂存记录保存的
// 整块 CRC32C（D200）。key 取三段键规范形态（D312）。
func (s *Server) stageBlock(key string) (cache.Region, uint32, error) {
	if s.deps.Cache == nil {
		return cache.Region{}, 0, cache.ErrStagingDisabled
	}
	data, ok := s.deps.Cache.Get(key)
	if !ok {
		d, _, err := s.deps.Store.Get(key)
		if err != nil {
			return cache.Region{}, 0, err
		}
		data = d
	}
	region, err := s.deps.Cache.Stage(key, data)
	if err != nil {
		return cache.Region{}, 0, err
	}
	crc, _ := s.deps.Cache.StagingCRC(key)
	return region, crc, nil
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
