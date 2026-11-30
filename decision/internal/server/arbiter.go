package server

import (
	"context"
	"sync"

	"github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	storageapi "github.com/TheWor1d877/KVFerry/storage/api"
)

// ArbiterService 把命中查询与决策算术装配成决策查询服务的仲裁出口（D70、D72）：
// 请求按前缀哈希链逐块查块索引定位命中块（D67、D89），同块多份登记全部进来源层
// 选路候选，索引未登记的哈希不进账，链上全部未登记时按缺行口径输出重算（D92）。
type ArbiterService struct {
	querier *index.Querier
	form    index.FormConfig
	arb     *arbitrate.Arbiter

	mu   sync.Mutex
	last arbitrate.Decision
}

// NewArbiterService 建立仲裁装配适配（D70）：querier 提供命中块定位，form 提供
// 形态裁决与块字节口径，arb 执行两笔耗时算术与迟滞。
func NewArbiterService(querier *index.Querier, form index.FormConfig, arb *arbitrate.Arbiter) *ArbiterService {
	return &ArbiterService{querier: querier, form: form, arb: arb}
}

// Decide 把决策查询请求转成仲裁输入执行裁决（D67、D72）：形态裁决在最前，
// 不支持分块取回直接输出不可取回，不查索引不查表（D70）；排队延迟、在途占用
// 比例与在飞块数不随请求携带，快照对应项为零值；登记层位到表行路径的映射按
// 本机 nvme-direct、远端 tcp-remote（D91）。
func (s *ArbiterService) Decide(_ context.Context, req *api.DecisionQueryRequest) *api.DecisionQueryResponse {
	if !s.form.ChunkedRetrieval {
		return &api.DecisionQueryResponse{Action: api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE}
	}
	in := arbitrate.Input{
		PrefixHashes:  req.GetPrefixHashes(),
		Snapshot:      SnapshotFromRequest(req),
		FormChunked:   s.form.ChunkedRetrieval,
		BytesPerToken: s.form.BytesPerToken,
		ReplicaID:     req.GetReplicaId(),
	}
	for _, hash := range req.GetPrefixHashes() {
		records := s.querier.Hits(hash, s.form.Spec)
		if len(records) == 0 {
			continue
		}
		b := arbitrate.HitBlock{Hash: hash, Bytes: s.form.Spec.BlockBytes}
		for _, rec := range records {
			b.Replicas = append(b.Replicas, arbitrate.Replica{Layer: pathOfLayer(rec.Layer), Node: rec.Node})
		}
		in.Blocks = append(in.Blocks, b)
	}
	if len(in.Blocks) == 0 {
		return &api.DecisionQueryResponse{
			Action: api.DecisionAction_DECISION_ACTION_RECOMPUTE,
			Reason: arbitrate.ReasonArithmetic,
		}
	}
	d := s.arb.Decide(in)
	s.mu.Lock()
	s.last = d
	s.mu.Unlock()
	return FromArbitration(d)
}

// LastCosts 返回最近一次裁决的取回与重算估计耗时（D84），并发决策下取完成
// 时间最近一次的结果。
func (s *ArbiterService) LastCosts() (retrieveSec, recomputeSec float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last.RetrieveSec, s.last.RecomputeSec
}

// LastGear 返回最近一次算账用的档位读数（D116），透传仲裁读数出口。
func (s *ArbiterService) LastGear() (gearBlocks, fullBlocks int64) {
	return s.arb.LastGear()
}

// pathOfLayer 把登记层位映射成表行路径（D91）：本机登记按 nvme-direct 路径行、
// 远端登记按 tcp-remote 路径行。
func pathOfLayer(l storageapi.BlockLayer) arbitrate.Path {
	if l == storageapi.BlockLayer_BLOCK_LAYER_REMOTE {
		return arbitrate.PathTCPRemote
	}
	return arbitrate.PathNVMeDirect
}
