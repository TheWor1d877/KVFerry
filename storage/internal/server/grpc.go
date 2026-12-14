package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/block"
	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/pin"
	"github.com/TheWor1d877/KVFerry/storage/internal/remote"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/spec"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
	"github.com/TheWor1d877/KVFerry/storage/internal/transfer"
)

// Deps 聚合 BlockStore 服务依赖，main 装配注入（D40）。
type Deps struct {
	NodeID          string
	Store           *segment.Store
	Cache           *cache.LRU
	NodeSpec        spec.KVCacheSpec
	MaxMessageBytes int64
	// Ready 是节点就绪标志，由 main 注入；未就绪按 Unavailable 拒绝（D46）。
	Ready func() bool
	// Emit 是事件发射回调，oversized 事件经它发出（R35、D47）。
	Emit segment.EmitFunc
	// Pins 是 pin 表实例，请求带 pin 时块写入完成后把键写进清单并落盘（R34）；
	// 取 nil 时 pin 请求被忽略，写入照常成功。
	Pins *pin.Table
	// Remote 是本地角色的入口客户端（D281）：本地未命中时经入口回源，入口不可达
	// 或读失败按未命中返回；取 nil 时行为与不启用远端块服务一致（D42）。
	Remote *remote.Client
	// Entry 是远端角色的环客户端（D281）：收到 StoreBlock/FetchBlock 时按环放置
	// 副本或回退读，转发只调 PutBlock/GetBlock，不递归回入口；取 nil 时两个入口
	// 方法按未实现或未命中返回。
	Entry *remote.Client
	// Sink 是下沉触发编排入口（D76）：保留决策指定的块哈希到达时同步执行节点侧
	// 下沉流程（D50）；取 nil 时端点按受理完成返回，不触发下沉（D42）。
	Sink func(blockHash string)
	// SaveLimiter 是 save 写入限速器（R33）：save 写速率按静态能力表写方向
	// p25 带宽乘 save_rate_ratio 的比例口径受限，速率由装配按该口径折算注入；
	// 取 nil 或限速关闭时写入按盘能力执行。
	SaveLimiter *transfer.Limiter
	// Direct 是直读定档开关（D252）：true 时 LookupBlocks 直读命中项携 segment_path
	// 与现算 source_crc 并对段加读 pin；false 时命中项不携两字段不 pin 段。
	Direct bool
	// PinGrace 是段 pin 超期宽限（D254）：直读命中的段 pin 以该宽限为 TTL，
	// 超期由 pin 清扫释放。
	PinGrace time.Duration
	// Staging 为 true 时 LookupBlocks 命中块先暂存进读缓存并 pin，暂存完成才回注册
	// 地址与 rkey（D182、D184）；false 时按 TCP 口径只回偏移与长度。
	Staging bool
	// Metrics 是 Prometheus 指标集合（D153），nil 时打点跳过。
	Metrics *telemetry.StorageMetrics
	Log     *telemetry.Logger
}

// Server 实现 kvferry.storage.v1.BlockStore 两个方法（D40）。
type Server struct {
	api.UnimplementedBlockStoreServer
	deps Deps
	log  *telemetry.Logger
}

// New 建立 BlockStore 服务。
func New(d Deps) *Server {
	if d.Log == nil {
		d.Log = telemetry.New()
	}
	return &Server{deps: d, log: d.Log}
}

// MaxRecvMsgSize 由 rpc_max_message_mb 推导服务端接收上限（D40）。
// 额外加 1 MiB 余量，保证超限消息能进入应用层校验，按 InvalidArgument 拒收并记 oversized 事件（R35）。
func MaxRecvMsgSize(rpcMaxMessageMB int64) int {
	return int((rpcMaxMessageMB + 1) << 20)
}

func specFromProto(p *api.KVSpec) spec.KVCacheSpec {
	if p == nil {
		return spec.KVCacheSpec{}
	}
	return spec.KVCacheSpec{
		BlockBytes:    p.GetBlockBytes(),
		KVPrecision:   p.GetKvPrecision(),
		BytesPerToken: p.GetBytesPerToken(),
		AlignmentPad:  p.GetAlignmentPad(),
	}
}

func (s *Server) ready() bool {
	if s.deps.Ready == nil {
		return true
	}
	return s.deps.Ready()
}

func (s *Server) rejectFields(hash string, bytes int64, reason string, traceID string) telemetry.Fields {
	return telemetry.Fields{
		TraceID:   traceID,
		NodeID:    s.deps.NodeID,
		BlockHash: hash,
		Result:    "rejected",
		Reason:    reason,
		Bytes:     bytes,
		Layer:     "local",
	}
}

// resolveKey 解析请求携带的三段键（D312）：block_key 缺失、任一段缺失、布局指纹
// 或块哈希格式不符直接回错误，调用点按 InvalidArgument 拒绝。块标识只有这一条
// 来源，不读其他字段、不做裸哈希兜底。
func resolveKey(bk *api.BlockKey) (block.Key, error) {
	return block.KeyFromProto(bk)
}

// PutBlock 写入一个满块：入口三项校验（口径一致、字节超限、节点就绪）后走段层完整路径（D40、D46）。
// 键以 block_key 为准（D312），缺段或格式非法按 InvalidArgument 拒绝，不读其他字段。
// 请求带 pin 时块写入完成后把键写进 pin 表并落盘，pin 添加失败只记日志，
// 不改变写入成功的事实与响应（R34）。水位驱逐由段层 Put 内部触发（D42）。
// 入口生成请求级 trace_id，完成与拒收打点同源（D47）。
func (s *Server) PutBlock(ctx context.Context, req *api.PutBlockRequest) (*api.PutBlockResponse, error) {
	hash := req.GetBlockKey().GetBlockHash()
	data := req.GetBlockData()
	traceID := telemetry.NewTraceID("put", hash, time.Now().String())

	if !s.ready() {
		s.log.Warn("putblock rejected", s.rejectFields(hash, int64(len(data)), block.ErrNotReady.Error(), traceID))
		s.deps.Metrics.IncPut("rejected")
		return nil, status.Error(codes.Unavailable, block.ErrNotReady.Error())
	}

	key, err := resolveKey(req.GetBlockKey())
	if err != nil {
		s.log.Warn("putblock rejected", s.rejectFields(hash, int64(len(data)), err.Error(), traceID))
		s.deps.Metrics.IncPut("rejected")
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	hash = key.Canonical()

	err = block.ValidatePut(hash, data, specFromProto(req.GetSpec()), s.deps.NodeSpec, s.deps.MaxMessageBytes, func(bh string) {
		if s.deps.Emit != nil {
			s.deps.Emit(segment.Event{
				Kind:      "oversized",
				NodeID:    s.deps.NodeID,
				BlockHash: bh,
				Layer:     "local",
				Reason:    "block exceeds rpc_max_message_mb",
				TsMs:      time.Now().UnixMilli(),
			})
		}
	})
	if err != nil {
		s.log.Warn("putblock rejected", s.rejectFields(hash, int64(len(data)), err.Error(), traceID))
		s.deps.Metrics.IncPut("rejected")
		return nil, status.Error(block.MapError(err), err.Error())
	}

	// 写入限速（R33）：save 写速率按比例口径受限，取令牌在校验之后落盘之前，
	// 校验失败的块不占限速配额；限速器未注入或关闭时写入按盘能力执行。
	if s.deps.SaveLimiter != nil {
		s.deps.SaveLimiter.Take(len(data))
	}

	seq, isNew, err := s.deps.Store.Put(hash, data)
	if err != nil {
		s.log.Warn("putblock rejected", s.rejectFields(hash, int64(len(data)), err.Error(), traceID))
		s.deps.Metrics.IncPut("rejected")
		return nil, status.Error(block.MapError(err), err.Error())
	}

	s.deps.Cache.Put(hash, data)

	// 请求带 pin 时块写入完成后把键写进 pin 表并落盘；pin 添加失败只记日志，
	// 块写入成功的事实与响应不变（R34）。
	if req.GetPin() && s.deps.Pins != nil {
		if err := s.deps.Pins.Add(hash, time.Duration(req.GetPinTtlS())*time.Second); err != nil {
			s.log.Warn("pin add failed", telemetry.Fields{
				TraceID:   traceID,
				NodeID:    s.deps.NodeID,
				BlockHash: hash,
				Result:    "pin_add_failed",
				Reason:    err.Error(),
				Layer:     "local",
			})
		}
	}

	s.log.Info("putblock saved", telemetry.Fields{
		TraceID:    traceID,
		NodeID:     s.deps.NodeID,
		BlockHash:  hash,
		SegmentSeq: seq,
		Bytes:      int64(len(data)),
		Result:     putResult(isNew),
		Layer:      "local",
	})
	s.deps.Metrics.IncPut("saved")

	return &api.PutBlockResponse{SegmentSeq: seq, IsNewWrite: isNew}, nil
}

// GetBlock 按三段键读回块字节；先查读缓存，未命中走段层，读回后进读缓存（D40、D52、D312）。
// 响应 bytes 字段承载块字节，file_descriptor 与 registered_memory 预留恒为零（D52、R30）。
// 入口生成请求级 trace_id，返回与失败打点同源（D47）。
func (s *Server) GetBlock(ctx context.Context, req *api.GetBlockRequest) (*api.GetBlockResponse, error) {
	start := time.Now()
	hash := req.GetBlockKey().GetBlockHash()
	traceID := telemetry.NewTraceID("get", hash, time.Now().String())

	if !s.ready() {
		s.log.Warn("getblock failed", telemetry.Fields{
			TraceID:    traceID,
			NodeID:     s.deps.NodeID,
			BlockHash:  hash,
			Result:     "failed",
			Reason:     block.ErrNotReady.Error(),
			DurationMs: time.Since(start).Milliseconds(),
		})
		s.deps.Metrics.IncGet("failed")
		return nil, status.Error(codes.Unavailable, block.ErrNotReady.Error())
	}

	key, err := resolveKey(req.GetBlockKey())
	if err != nil {
		s.log.Warn("getblock failed", telemetry.Fields{
			TraceID:    traceID,
			NodeID:     s.deps.NodeID,
			BlockHash:  hash,
			Result:     "failed",
			Reason:     err.Error(),
			DurationMs: time.Since(start).Milliseconds(),
		})
		s.deps.Metrics.IncGet("failed")
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	hash = key.Canonical()

	if !specFromProto(req.GetSpec()).Equal(s.deps.NodeSpec) {
		err := fmt.Errorf("%w: getblock request spec differs from node spec", spec.ErrSpecMismatch)
		s.log.Warn("getblock failed", telemetry.Fields{
			TraceID:    traceID,
			NodeID:     s.deps.NodeID,
			BlockHash:  hash,
			Result:     "failed",
			Reason:     err.Error(),
			DurationMs: time.Since(start).Milliseconds(),
		})
		s.deps.Metrics.IncGet("failed")
		return nil, status.Error(block.MapError(err), err.Error())
	}

	if data, ok := s.deps.Cache.Get(hash); ok {
		s.log.Info("getblock hit", telemetry.Fields{
			TraceID:    traceID,
			NodeID:     s.deps.NodeID,
			BlockHash:  hash,
			Result:     "hit_cache",
			Layer:      "local",
			DurationMs: time.Since(start).Milliseconds(),
		})
		s.log.Info("block hit", telemetry.Fields{
			TraceID:    traceID,
			NodeID:     s.deps.NodeID,
			BlockHash:  hash,
			Bytes:      int64(len(data)),
			Result:     "hit",
			Layer:      "local",
			DurationMs: time.Since(start).Milliseconds(),
		})
		s.deps.Metrics.IncGet("hit_cache")
		return &api.GetBlockResponse{BlockData: data, FileDescriptor: 0, RegisteredMemory: 0}, nil
	}

	data, seq, err := s.deps.Store.Get(hash)
	if err != nil {
		// 本地未命中且启用远端块服务时按环取远端（D50）：远端不可达或读失败按未命中返回，
		// 不重试其他节点（D51）；CRC 失败与段损坏类数据错误不转远端（D46）。
		if s.deps.Remote != nil && isLocalMiss(err) {
			if rdata, ok := s.deps.Remote.FetchEntry(ctx, hash); ok {
				s.deps.Cache.Put(hash, rdata)
				s.log.Info("getblock returned", telemetry.Fields{
					TraceID:    traceID,
					NodeID:     s.deps.NodeID,
					BlockHash:  hash,
					Bytes:      int64(len(rdata)),
					Result:     "hit_remote",
					Layer:      "remote",
					DurationMs: time.Since(start).Milliseconds(),
				})
				s.log.Info("block hit", telemetry.Fields{
					TraceID:    traceID,
					NodeID:     s.deps.NodeID,
					BlockHash:  hash,
					Bytes:      int64(len(rdata)),
					Result:     "hit",
					Layer:      "remote",
					DurationMs: time.Since(start).Milliseconds(),
				})
				s.deps.Metrics.IncGet("hit_remote")
				return &api.GetBlockResponse{BlockData: rdata, FileDescriptor: 0, RegisteredMemory: 0}, nil
			}
			err = fmt.Errorf("%w: %s", segment.ErrNotFound, hash)
		}
		s.log.Warn("getblock failed", telemetry.Fields{
			TraceID:    traceID,
			NodeID:     s.deps.NodeID,
			BlockHash:  hash,
			Result:     "failed",
			Reason:     err.Error(),
			Layer:      "local",
			DurationMs: time.Since(start).Milliseconds(),
		})
		s.deps.Metrics.IncGet("failed")
		return nil, status.Error(block.MapError(err), err.Error())
	}

	s.deps.Cache.Put(hash, data)

	s.log.Info("getblock returned", telemetry.Fields{
		TraceID:    traceID,
		NodeID:     s.deps.NodeID,
		BlockHash:  hash,
		SegmentSeq: seq,
		Bytes:      int64(len(data)),
		Result:     "hit_nvme",
		Layer:      "local",
		DurationMs: time.Since(start).Milliseconds(),
	})
	s.log.Info("block hit", telemetry.Fields{
		TraceID:    traceID,
		NodeID:     s.deps.NodeID,
		BlockHash:  hash,
		SegmentSeq: seq,
		Bytes:      int64(len(data)),
		Result:     "hit",
		Layer:      "local",
		DurationMs: time.Since(start).Milliseconds(),
	})
	s.deps.Metrics.IncGet("hit_nvme")

	return &api.GetBlockResponse{BlockData: data, FileDescriptor: 0, RegisteredMemory: 0}, nil
}

// SinkBlock 触发节点侧下沉流程（D76）：入口以三段键为准解析后交给下沉编排（D50、D312），
// 同步执行完成后按受理完成返回；本地无该块或下沉失败不回传错误，结果经既有事件
// 链路上报（D47、D51）。编排未接线时同样按受理完成返回（D42）。
func (s *Server) SinkBlock(ctx context.Context, req *api.SinkBlockRequest) (*api.SinkBlockResponse, error) {
	start := time.Now()
	hash := req.GetBlockKey().GetBlockHash()
	traceID := telemetry.NewTraceID("sink", hash, time.Now().String())

	key, err := resolveKey(req.GetBlockKey())
	if err != nil {
		s.log.Warn("sinkblock rejected", telemetry.Fields{
			TraceID:    traceID,
			NodeID:     s.deps.NodeID,
			BlockHash:  hash,
			Result:     "rejected",
			Reason:     err.Error(),
			DurationMs: time.Since(start).Milliseconds(),
		})
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	if s.deps.Sink != nil {
		s.deps.Sink(key.Canonical())
	}

	s.log.Info("sinkblock accepted", telemetry.Fields{
		TraceID:    traceID,
		NodeID:     s.deps.NodeID,
		BlockHash:  key.Canonical(),
		Result:     "accepted",
		DurationMs: time.Since(start).Milliseconds(),
	})
	return &api.SinkBlockResponse{}, nil
}

// StoreBlock 是远端角色的入口写（D281）：键以三段键为准（D312），按环取副本目标并行
// 写入，成功数不小于 min_ack 时回成功并带 acks；不足时回 success=false 与已确认数，
// 由本地保留块，不回传错误。
func (s *Server) StoreBlock(ctx context.Context, req *api.StoreBlockRequest) (*api.StoreBlockResponse, error) {
	start := time.Now()
	hash := req.GetBlockKey().GetBlockHash()
	if s.deps.Entry == nil {
		return &api.StoreBlockResponse{Success: false}, nil
	}
	key, err := resolveKey(req.GetBlockKey())
	if err != nil {
		s.log.Warn("storeblock rejected", telemetry.Fields{
			TraceID:    telemetry.NewTraceID("store", hash, time.Now().String()),
			NodeID:     s.deps.NodeID,
			BlockHash:  hash,
			Result:     "rejected",
			Reason:     err.Error(),
			Layer:      "remote",
			DurationMs: time.Since(start).Milliseconds(),
		})
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	hash = key.Canonical()
	acks, err := s.deps.Entry.PlaceBlock(ctx, hash, req.GetBlockData())
	if err != nil {
		s.log.Warn("storeblock failed", telemetry.Fields{
			TraceID:    telemetry.NewTraceID("store", hash, time.Now().String()),
			NodeID:     s.deps.NodeID,
			BlockHash:  hash,
			Acks:       acks,
			Result:     "fallback",
			Reason:     err.Error(),
			Layer:      "remote",
			DurationMs: time.Since(start).Milliseconds(),
		})
		return &api.StoreBlockResponse{Success: false, Acks: int32(acks)}, nil
	}
	s.log.Info("storeblock accepted", telemetry.Fields{
		TraceID:    telemetry.NewTraceID("store", hash, time.Now().String()),
		NodeID:     s.deps.NodeID,
		BlockHash:  hash,
		Acks:       acks,
		Result:     "sunk",
		Layer:      "remote",
		DurationMs: time.Since(start).Milliseconds(),
	})
	return &api.StoreBlockResponse{Success: true, Acks: int32(acks)}, nil
}

// FetchBlock 是远端角色的入口读（D281、D312）：键以三段键为准，先查环第一目标，
// 未命中向其余成员逐个回退，首个命中即返回；全部未命中回 hit=false。
func (s *Server) FetchBlock(ctx context.Context, req *api.FetchBlockRequest) (*api.FetchBlockResponse, error) {
	if s.deps.Entry == nil {
		return &api.FetchBlockResponse{Hit: false}, nil
	}
	key, err := resolveKey(req.GetBlockKey())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	data, hit := s.deps.Entry.FetchRing(ctx, key.Canonical())
	if !hit {
		return &api.FetchBlockResponse{Hit: false}, nil
	}
	return &api.FetchBlockResponse{BlockData: data, Hit: true}, nil
}

// isLocalMiss 判定本地读失败是否为未命中（D50）：映射无键与段被回收复用两类转远端，
// CRC 失败与段损坏等数据错误不转（D46、D51）。
func isLocalMiss(err error) bool {
	return errors.Is(err, segment.ErrNotFound) || errors.Is(err, segment.ErrHashMismatch)
}

// putResult 把写入结果映射为日志 result 取值（D279）：新写 saved，覆写 existing。
func putResult(isNew bool) string {
	if isNew {
		return "saved"
	}
	return "existing"
}
