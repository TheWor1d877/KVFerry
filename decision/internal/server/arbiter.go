package server

import (
	"context"

	"github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	storageapi "github.com/TheWor1d877/KVFerry/storage/api"
)

// 编译期断言（D125）：生产仲裁装配实现旁路块枚举出口，force_action 强制取回
// 经同一索引口径产出真实块列表，旁路不再退化空响应。
var _ RetrieveEnumerator = (*ArbiterService)(nil)

// ArbiterService 把命中查询与决策算术装配成决策查询服务的仲裁出口（D70、D72）：
// 请求按前缀哈希链逐块查块索引定位命中块（D67、D89），同块多份登记全部进来源层
// 选路候选，索引未登记的哈希不进账，链上全部未登记时按缺行口径输出重算（D92）。
// 两笔账与命中块数随当次响应返回（D84、D67），不经全局最近值，并发决策下记录
// 行不串号。
type ArbiterService struct {
	querier *index.Querier
	form    index.FormConfig
	arb     *arbitrate.Arbiter
	tp      arbitrate.TransferPath // 装配期路径（D183），跨机登记块按它选表行，缺省 tcp
	topo    arbitrate.Topology     // 装配期拓扑（D183），rdma 路径下定 rdma-hbm 或 rdma-pinned
	direct  arbitrate.DirectMode   // 装配期直连定档（D248），同主机登记块按它映射 nvme-direct 或 tcp-loopback
}

// ArbiterOption 注入仲裁装配适配的装配期口径。
type ArbiterOption func(*ArbiterService)

// WithTransferPath 注入装配期路径与拓扑（D183）：跨机登记块的取回表行按它选
// rdma-hbm、rdma-pinned 或 tcp-remote，同主机登记块按装配期直连定档映射（D249）；
// 映射随装配期确定，决策查询期间不重读配置（D183）。未注入按 tcp 口径（缺省
// 部署形态）。
func WithTransferPath(tp arbitrate.TransferPath, topo arbitrate.Topology) ArbiterOption {
	return func(s *ArbiterService) { s.tp, s.topo = tp, topo }
}

// WithDirectMode 注入装配期直连定档（D248）：gds 与 compat 时同主机登记块映射
// nvme-direct 行，disabled 映射 tcp-loopback 行（D249）；未注入按 disabled 缺省
// （D248）。映射随装配期确定，决策查询期间不重读配置（D249）。
func WithDirectMode(mode arbitrate.DirectMode) ArbiterOption {
	return func(s *ArbiterService) { s.direct = mode }
}

// NewArbiterService 建立仲裁装配适配（D70）：querier 提供命中块定位，form 提供
// 形态裁决与块字节口径，arb 执行两笔耗时算术与迟滞，装配期路径与拓扑经 Option
// 注入（D183），装配期直连定档经 Option 注入（D248），未注入按 tcp 路径与
// disabled 定档缺省。
func NewArbiterService(querier *index.Querier, form index.FormConfig, arb *arbitrate.Arbiter, opts ...ArbiterOption) *ArbiterService {
	s := &ArbiterService{querier: querier, form: form, arb: arb, tp: arbitrate.TransferTCP, direct: arbitrate.DirectDisabled}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Decide 把决策查询请求转成仲裁输入执行裁决（D67、D72）：形态裁决在最前，
// 不支持分块取回直接输出不可取回，不查索引不查表（D70）；块定位经 locate 与
// 旁路枚举共用同一索引查找口径（D125）；链上全部未登记时按缺行口径输出重算
// （D92）。
func (s *ArbiterService) Decide(_ context.Context, req *api.DecisionQueryRequest) *api.DecisionQueryResponse {
	if !s.form.ChunkedRetrieval {
		return &api.DecisionQueryResponse{Action: api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE}
	}
	if len(req.GetHitBitmap()) > 0 && len(req.GetSegments()) > 0 {
		return s.decideSegments(req)
	}
	in := s.locate(req)
	if len(in.Blocks) == 0 {
		return &api.DecisionQueryResponse{
			Action: api.DecisionAction_DECISION_ACTION_RECOMPUTE,
			Reason: arbitrate.ReasonArithmetic,
		}
	}
	d := s.arb.Decide(in)
	resp := FromArbitration(d)
	// 命中块数随响应携带（D67、D89）：登记哈希与请求前缀链的交集块数，即进账
	// 的真实命中数，决策记录行按它记 hit_depth，不再记请求全长。
	resp.HitDepth = int64(len(in.Blocks))
	return resp
}

// decideSegments 按段裁决（D264）：段范围按前缀内绝对块号定位，缺失块不进
// 候选；缺失段不出现在响应中并按重算处理；段算术全部失败时整批按重算返回。
func (s *ArbiterService) decideSegments(req *api.DecisionQueryRequest) *api.DecisionQueryResponse {
	in := s.locateSegments(req)
	decisions := s.arb.DecideSegments(in)
	if len(decisions) == 0 {
		return recomputeResponse(req)
	}
	resp := &api.DecisionQueryResponse{
		Action: api.DecisionAction_DECISION_ACTION_RECOMPUTE,
	}
	hits := 0
	for _, b := range in.Blocks {
		if b.Hash != "" && len(b.Replicas) > 0 {
			hits++
		}
	}
	for _, d := range decisions {
		action := api.SegmentAction_SEGMENT_ACTION_RECOMPUTE
		if d.Action == arbitrate.ActionRetrieve {
			action = api.SegmentAction_SEGMENT_ACTION_RETRIEVE
			resp.Action = api.DecisionAction_DECISION_ACTION_RETRIEVE
		}
		resp.Segments = append(resp.Segments, &api.SegmentDecision{
			StartBlock:    int64(d.StartBlock),
			BlockCount:    int64(d.BlockCount),
			Action:        action,
			DeadlineMs:    d.DeadlineMs,
			Layer:         segmentLayerLabel(d.Layer),
			BitmapVersion: d.BitmapVersion,
		})
	}
	resp.HitDepth = int64(hits)
	return resp
}

// locateSegments 把请求转成段级裁决输入（D264）：块候选按前缀块号占位，索引
// 未登记或位图缺失的块留空，缺失块不进候选；段范围按请求顺序透传。
func (s *ArbiterService) locateSegments(req *api.DecisionQueryRequest) arbitrate.SegmentInput {
	in := arbitrate.SegmentInput{
		Snapshot:           SnapshotFromRequest(req),
		FormChunked:        s.form.ChunkedRetrieval,
		BytesPerToken:      s.form.BytesPerToken,
		ReplicaID:          req.GetReplicaId(),
		InflightBytesPerMs: req.GetInflightBytesPerMs(),
		Bitmap:             req.GetHitBitmap(),
		BitmapBlocks:       int(req.GetBitmapBlocks()),
		BitmapVersion:      req.GetBitmapVersion(),
	}
	in.Blocks = make([]arbitrate.HitBlock, len(req.GetPrefixHashes()))
	for index, hash := range req.GetPrefixHashes() {
		// 位图缺失块不进候选（D262、D264）：保留占位索引供段按绝对块号定位。
		if len(req.GetHitBitmap()) > 0 && index >= int(req.GetBitmapBlocks()) {
			continue
		}
		if len(req.GetHitBitmap()) > 0 &&
			req.GetHitBitmap()[index/8]&(1<<uint(index%8)) == 0 {
			continue
		}
		records := s.querier.Hits(hash, s.form.Spec)
		if len(records) == 0 {
			continue
		}
		b := arbitrate.HitBlock{Hash: hash, Bytes: s.form.Spec.BlockBytes}
		for _, rec := range records {
			b.Replicas = append(b.Replicas, arbitrate.Replica{Layer: s.pathOfLayer(rec.Layer), Node: rec.Node})
		}
		in.Blocks[index] = b
	}
	for _, seg := range req.GetSegments() {
		in.Segments = append(in.Segments, arbitrate.SegmentRange{
			StartBlock: int(seg.GetStartBlock()),
			BlockCount: int(seg.GetBlockCount()),
		})
	}
	return in
}

// segmentLayerLabel 把段来源层转成日志层位口径（D264）：同主机路径记 local，
// 跨机路径记 remote，无法映射时留空。
func segmentLayerLabel(p arbitrate.Path) string {
	switch layerFromArbitration(p) {
	case storageapi.BlockLayer_BLOCK_LAYER_LOCAL:
		return "local"
	case storageapi.BlockLayer_BLOCK_LAYER_REMOTE:
		return "remote"
	default:
		return ""
	}
}

// EnumerateRetrieve 旁路强制取回的块枚举（D125）：实现 RetrieveEnumerator，块
// 定位与正常仲裁共用同一 locate（同一索引查找口径），算术与期限经仲裁实现的
// 枚举出口执行，只旁路最终动作选择这一步比较；形态不支持分块取回（D70）、索引
// 无命中（D92 缺行口径，与 Decide 输出重算的现状语义一致）或任一块候选路径缺行
// 时返回未列出，由调用方退回重算语义，不制造空块列表响应。旁路不做迟滞比较，
// 不写最近一次裁决出口（D125 估计耗时不经旁路记录）。
func (s *ArbiterService) EnumerateRetrieve(_ context.Context, req *api.DecisionQueryRequest) (*api.DecisionQueryResponse, bool) {
	if !s.form.ChunkedRetrieval {
		return nil, false
	}
	in := s.locate(req)
	if len(in.Blocks) == 0 {
		return nil, false
	}
	d, ok := s.arb.EnumerateRetrieve(in)
	if !ok {
		return nil, false
	}
	resp := FromArbitration(d)
	resp.HitDepth = int64(len(in.Blocks))
	return resp, true
}

// locate 把决策查询请求转成仲裁输入（D67、D89）：逐块查块索引定位命中块，同块
// 多份登记全部进来源层选路候选，索引未登记的哈希不进账；排队延迟与在飞块数不
// 随请求携带，快照对应项为零值；在途占用比例随请求携带（inflight_bytes_per_ms，
// D88 快照随查询携带），经仲裁按表行带宽换算填进快照（D173）；登记层位到表行
// 路径的映射经 pathOfLayer 按装配期路径、拓扑与直连定档执行——同主机登记按装
// 配期直连定档映射 nvme-direct 或 tcp-loopback（D249），跨机登记按装配期
// transfer_path 选 rdma-hbm、rdma-pinned 或 tcp-remote（D183）。
// 正常仲裁与旁路枚举共用本定位，两条路径的索引查找口径一致（D125）。
func (s *ArbiterService) locate(req *api.DecisionQueryRequest) arbitrate.Input {
	in := arbitrate.Input{
		PrefixHashes:       req.GetPrefixHashes(),
		Snapshot:           SnapshotFromRequest(req),
		FormChunked:        s.form.ChunkedRetrieval,
		BytesPerToken:      s.form.BytesPerToken,
		ReplicaID:          req.GetReplicaId(),
		InflightBytesPerMs: req.GetInflightBytesPerMs(),
	}
	for _, hash := range req.GetPrefixHashes() {
		records := s.querier.Hits(hash, s.form.Spec)
		if len(records) == 0 {
			continue
		}
		b := arbitrate.HitBlock{Hash: hash, Bytes: s.form.Spec.BlockBytes}
		for _, rec := range records {
			b.Replicas = append(b.Replicas, arbitrate.Replica{Layer: s.pathOfLayer(rec.Layer), Node: rec.Node})
		}
		in.Blocks = append(in.Blocks, b)
	}
	return in
}

// LastGear 返回最近一次算账用的档位读数（D116），透传仲裁读数出口。
func (s *ArbiterService) LastGear() (gearBlocks, fullBlocks int64) {
	return s.arb.LastGear()
}

// pathOfLayer 把登记层位映射成表行路径（D91、D183、D249）：同主机登记块按装配
// 期直连定档映射——gds 与 compat 取 nvme-direct 行（同主机块的取回经存储节点段
// 文件直读通道，账目按实际路径的标定行估，D249），disabled 取 tcp-loopback 行；
// 跨机登记按装配期 transfer_path 选行——rdma 按装配期拓扑取 rdma-hbm 或
// rdma-pinned，tcp 取 tcp-remote（D183）。映射随装配期确定，决策查询期间不重读
// 配置（D183、D249）。
func (s *ArbiterService) pathOfLayer(l storageapi.BlockLayer) arbitrate.Path {
	return arbitrate.PathOfLayer(l == storageapi.BlockLayer_BLOCK_LAYER_REMOTE, s.tp, s.topo, s.direct)
}

// PathRowOf 把响应来源层位映射成表行路径键（D84、D183、D249）：决策记录行的 path_row
// 经本映射取值，与仲裁算账取同一装配期路径行映射（D183），同主机层按装配期直连
// 定档取 nvme-direct 或 tcp-loopback，跨机层按装配期 transfer_path 与拓扑取
// rdma-hbm、rdma-pinned 或 tcp-remote。
func (s *ArbiterService) PathRowOf(l storageapi.BlockLayer) string {
	return string(s.pathOfLayer(l))
}
