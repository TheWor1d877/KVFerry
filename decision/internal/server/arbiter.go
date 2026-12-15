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
// 请求按前缀块键链逐逻辑块查块索引定位命中块（D67、D89），逻辑块按请求携带的
// 布局分片集展开成全部分片逐片查索引，全部分片都有副本才算命中（PDM2）；同块
// 多份登记全部进来源层选路候选，索引未登记的块不进账，链上全部未登记时按缺行
// 口径输出重算（D92）。两笔账与命中块数随当次响应返回（D84、D67），不经全局
// 最近值，并发决策下记录行不串号。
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
		if !b.Key.IsZero() && len(b.Replicas) > 0 {
			hits++
		}
	}
	for _, d := range decisions {
		action := api.SegmentAction_SEGMENT_ACTION_RECOMPUTE
		if d.Action == arbitrate.ActionRetrieve {
			action = api.SegmentAction_SEGMENT_ACTION_RETRIEVE
			resp.Action = api.DecisionAction_DECISION_ACTION_RETRIEVE
		}
		// 两笔账按段累加随响应携带（D84）：段路径此前只回动作，决策记录里取回与
		// 重算耗时恒零，事后分不出重算来自缺行还是账目比较。
		resp.RetrieveSec += d.RetrieveSec
		resp.RecomputeSec += d.RecomputeSec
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

// locateSegments 把请求转成段级裁决输入（D264、D312）：块候选按前缀块号占位，
// 三段键缺失或非法的块留空占位，索引未登记的块同样留空；位图置位块照旧收全部
// 候选，位图缺失块仍查索引、只收跨机候选进段裁决（D303，本机副本被 sink 驱逐后
// 登记只剩远端）；段范围按请求顺序透传。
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
	in.Blocks = make([]arbitrate.HitBlock, len(req.GetBlockKeys()))
	for i, raw := range req.GetBlockKeys() {
		// 位图范围外的块不在驻留口径内，不进候选（D262、D264）。
		if len(req.GetHitBitmap()) > 0 && i >= int(req.GetBitmapBlocks()) {
			continue
		}
		key, reason := index.ParseKey(raw)
		if reason != "" {
			continue
		}
		// 位图缺失块收跨机候选（D303）：replica_id 为空或索引只剩本机登记
		// （索引过期）时不进候选，保留占位索引供段按绝对块号定位。
		resident := len(req.GetHitBitmap()) == 0 ||
			req.GetHitBitmap()[i/8]&(1<<uint(i%8)) != 0
		b, ok := s.blockCandidates(key, req.GetShards(), req.GetReplicaId(), resident)
		if !ok {
			continue
		}
		in.Blocks[i] = b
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

// locate 把决策查询请求转成仲裁输入（D67、D89、D312）：逐块按三段键查块索引
// 定位命中块，同块多份登记全部进来源层选路候选，索引未登记的块不进账；缺段或
// 非法三段键的块跳过，不回退裸哈希。每个逻辑块按请求携带的布局分片集展开成全部
// 分片逐片查索引，全部分片都有副本才算命中（PDM2），命中深度按逻辑块计。排队
// 延迟与在飞块数不随请求携带，快照对应项为零值；在途占用比例随请求携带
// （inflight_bytes_per_ms，D88 快照随查询携带），
// 经仲裁按表行带宽换算填进快照（D173）；登记块到表行路径的映射经 pathOfLayerFor
// 按装配期路径、拓扑与直连定档执行（D300）——登记节点等于引擎节点（同主机）按
// 装配期直连定档映射 nvme-direct 或 tcp-loopback（D249），登记节点不等于引擎节点
// 或层位跨机按装配期 transfer_path 选 rdma-hbm、rdma-pinned 或 tcp-remote
// （D183）。正常仲裁与旁路枚举共用本定位，两条路径的索引查找口径一致（D125）。
func (s *ArbiterService) locate(req *api.DecisionQueryRequest) arbitrate.Input {
	in := arbitrate.Input{
		Snapshot:           SnapshotFromRequest(req),
		FormChunked:        s.form.ChunkedRetrieval,
		BytesPerToken:      s.form.BytesPerToken,
		ReplicaID:          req.GetReplicaId(),
		InflightBytesPerMs: req.GetInflightBytesPerMs(),
	}
	for _, raw := range req.GetBlockKeys() {
		key, reason := index.ParseKey(raw)
		if reason != "" {
			continue
		}
		in.PrefixKeys = append(in.PrefixKeys, key)
		// 非段路径不做位图过滤，全部块按驻留口径收全部候选（D125 同一索引
		// 查找口径）；候选组装与段路径共用 blockCandidates（D303）。
		b, ok := s.blockCandidates(key, req.GetShards(), req.GetReplicaId(), true)
		if !ok {
			continue
		}
		in.Blocks = append(in.Blocks, b)
	}
	return in
}

// shardKeys 把一个逻辑块三段键展开成布局分片集的全部分片键（PDM2）：只换分片段，
// 布局指纹与块哈希保持不变；分片集为空表示单分片布局，按块键自带分片处理。
func shardKeys(key index.Key, shards []*storageapi.ShardId) []index.Key {
	if len(shards) == 0 {
		return []index.Key{key}
	}
	out := make([]index.Key, 0, len(shards))
	for _, sh := range shards {
		out = append(out, key.WithShard(sh.GetPpRank(), sh.GetDcpRank(), sh.GetTpRank()))
	}
	return out
}

// blockCandidates 按三段键查索引组装一个逻辑块的候选（D303、D312、PDM2）：逻辑块
// 按请求布局分片集展开成全部分片，逐分片查索引收候选；全部分片都有候选副本时该
// 逻辑块才算命中，任一分片无候选返回 false（缺行口径，D92），由调用方按重算处理。
// 驻留块收全部登记（本机与跨机），位图缺失块只收跨机登记——登记节点不等于查询方
// replica_id（replica_id 非空，D301）；replica_id 为空不收（缺 replica_id 部署维持
// 位图缺失不进候选的现状口径，不误判），索引只剩本机登记说明索引过期（本机实际已
// 驱逐）同样不收。逻辑块级候选取首个分片的候选，供在途占用换算与段驻留判据取层。
func (s *ArbiterService) blockCandidates(key index.Key, shards []*storageapi.ShardId, replicaID string, resident bool) (arbitrate.HitBlock, bool) {
	b := arbitrate.HitBlock{Key: key, Bytes: s.form.Spec.BlockBytes}
	for _, shardKey := range shardKeys(key, shards) {
		replicas := s.shardReplicas(shardKey, replicaID, resident)
		if len(replicas) == 0 {
			return arbitrate.HitBlock{}, false
		}
		b.Shards = append(b.Shards, arbitrate.ShardHit{Key: shardKey, Replicas: replicas})
	}
	b.Replicas = b.Shards[0].Replicas
	return b, true
}

// shardReplicas 按分片三段键查索引收该分片的候选副本：驻留口径下的全部登记按装配
// 期路径与直连定档映射来源层（D183、D249、D300），位图缺失口径下只收跨机登记；
// 无候选返回空（该分片不命中）。
func (s *ArbiterService) shardReplicas(key index.Key, replicaID string, resident bool) []arbitrate.Replica {
	records := s.querier.Hits(key, s.form.Spec)
	if len(records) == 0 {
		return nil
	}
	var replicas []arbitrate.Replica
	for _, rec := range records {
		if !resident && (replicaID == "" || rec.Node == replicaID) {
			continue
		}
		replicas = append(replicas, arbitrate.Replica{
			Layer: s.pathOfLayerFor(rec, replicaID),
			Node:  rec.Node,
		})
	}
	return replicas
}

// LastGear 返回最近一次算账用的档位读数（D116），透传仲裁读数出口。
func (s *ArbiterService) LastGear() (gearBlocks, fullBlocks int64) {
	return s.arb.LastGear()
}

// pathOfLayer 把层位映射成表行路径（D91、D183、D249）：同主机层按装配期直连
// 定档映射——gds 与 compat 取 nvme-direct 行（同主机块的取回经存储节点段文件
// 直读通道，账目按实际路径的标定行估，D249），disabled 取 tcp-loopback 行；跨机
// 层按装配期 transfer_path 选行——rdma 按装配期拓扑取 rdma-hbm 或 rdma-pinned，
// tcp 取 tcp-remote（D183）。响应层位到表行键的逆映射（PathRowOf）经本函数取
// 值；登记块到表行路径的判定经 pathOfLayerFor 按登记节点身份执行（D300）。映射
// 随装配期确定，决策查询期间不重读配置（D183、D249）。
func (s *ArbiterService) pathOfLayer(l storageapi.BlockLayer) arbitrate.Path {
	return arbitrate.PathOfLayer(l == storageapi.BlockLayer_BLOCK_LAYER_REMOTE, s.tp, s.topo, s.direct)
}

// pathOfLayerFor 把登记块映射成表行路径（D300）：storage 各节点的 manifest 登记
// 层位恒为同主机，跨机块只能靠节点身份区分——登记节点不等于查询方引擎节点
// （replica_id 非空，与 storage 登记同为节点名命名空间，D301）或登记层位本身
// 跨机，都按跨机选路（D183）；登记节点等于引擎节点按同主机直连定档映射
// （D249）；replica_id 为空保持按登记层位判定（D116 缺省口径），不误判。
func (s *ArbiterService) pathOfLayerFor(rec index.Record, replicaID string) arbitrate.Path {
	remote := rec.Layer == storageapi.BlockLayer_BLOCK_LAYER_REMOTE ||
		(replicaID != "" && rec.Node != replicaID)
	return arbitrate.PathOfLayer(remote, s.tp, s.topo, s.direct)
}

// PathRowOf 把响应来源层位映射成表行路径键（D84、D183、D249）：决策记录行的 path_row
// 经本映射取值，与仲裁算账取同一装配期路径行映射（D183），同主机层按装配期直连
// 定档取 nvme-direct 或 tcp-loopback，跨机层按装配期 transfer_path 与拓扑取
// rdma-hbm、rdma-pinned 或 tcp-remote。
func (s *ArbiterService) PathRowOf(l storageapi.BlockLayer) string {
	return string(s.pathOfLayer(l))
}
