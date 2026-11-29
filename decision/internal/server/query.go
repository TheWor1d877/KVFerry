package server

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
	"github.com/TheWor1d877/KVFerry/decision/internal/record"
	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
	storageapi "github.com/TheWor1d877/KVFerry/storage/api"
)

// DefaultTimeoutMs 是决策查询处理时限的缺省毫秒数（D69）：配置键 decision_rpc_timeout_ms
// 缺省 100，服务端限时与调用方超时共用该口径。
const DefaultTimeoutMs = 100

// Arbiter 输出决策动作（D70、D72）：按前缀哈希链查形态索引、算两笔耗时并按迟滞输出动作。
// 服务在时限内等待裁决结果，超时按重算处理（D69、R58）。
type Arbiter interface {
	Decide(ctx context.Context, req *api.DecisionQueryRequest) *api.DecisionQueryResponse
}

// placeholderArbiter 是动作裁决占位（D70）：形态算术未接线前一律输出不可取回，不查带宽表，
// 响应结构保持完整（D68）。
type placeholderArbiter struct{}

// Decide 返回不可取回占位响应（D70）。
func (placeholderArbiter) Decide(_ context.Context, _ *api.DecisionQueryRequest) *api.DecisionQueryResponse {
	return &api.DecisionQueryResponse{Action: api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE}
}

// QueryOption 注入 DecisionService 依赖。
type QueryOption func(*DecisionService)

// WithTimeout 注入决策查询处理时限（D69）。
func WithTimeout(d time.Duration) QueryOption {
	return func(s *DecisionService) { s.timeout = d }
}

// WithArbiter 注入动作裁决实现（D70、D72）。
func WithArbiter(a Arbiter) QueryOption {
	return func(s *DecisionService) { s.arbiter = a }
}

// WithDecisionLog 注入日志器。
func WithDecisionLog(l *telemetry.Logger) QueryOption {
	return func(s *DecisionService) { s.log = l }
}

// WithRecorder 注入决策记录写入器（D84、D93），回填报文写回对应记录行（D85、R55）。
func WithRecorder(r *record.Writer) QueryOption {
	return func(s *DecisionService) { s.rec = r }
}

// DecisionService 实现 kvferry.decision.v1.DecisionQuery（D73）：QueryDecision 限时执行
// 动作裁决并打查询与超时日志，ReportCompletion 接收取回完成回填（D85）。
type DecisionService struct {
	api.UnimplementedDecisionQueryServer
	timeout time.Duration
	arbiter Arbiter
	log     *telemetry.Logger
	rec     *record.Writer
}

// NewDecisionService 建立决策查询服务端（D73），时限缺省 100 毫秒（D69），依赖经
// QueryOption 注入。
func NewDecisionService(opts ...QueryOption) *DecisionService {
	s := &DecisionService{
		timeout: DefaultTimeoutMs * time.Millisecond,
		arbiter: placeholderArbiter{},
		log:     telemetry.New(),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// QueryDecision 校验请求三项（D67）后在时限内执行裁决（D69）：时限内返回透传结果并打
// 查询日志；超时按重算处理（D69、R58），响应原因留空（D68 的原因两值不含超时），触发
// 原因记超时日志。参数非法按 InvalidArgument 拒绝。
func (s *DecisionService) QueryDecision(ctx context.Context, req *api.DecisionQueryRequest) (*api.DecisionQueryResponse, error) {
	if len(req.GetPrefixHashes()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "prefix_hashes is required")
	}
	if req.GetQueueLength() < 0 {
		return nil, status.Error(codes.InvalidArgument, "queue_length must not be negative")
	}
	if req.GetLastCallbackMs() < 0 {
		return nil, status.Error(codes.InvalidArgument, "last_callback_ms must not be negative")
	}
	tctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	start := time.Now()
	done := make(chan *api.DecisionQueryResponse, 1)
	go func() { done <- s.arbiter.Decide(tctx, req) }()
	var resp *api.DecisionQueryResponse
	select {
	case resp = <-done:
	case <-tctx.Done():
	}
	dur := time.Since(start).Milliseconds()
	if resp == nil {
		// 超时按重算处理，退回事件记入退回与降级事件表，事件写入通路由退回状态机与
		// 记录链路接线（D74、D86），当前阶段以超时打点代记。
		s.log.Warn("decision query timeout", telemetry.Fields{
			TraceID:    req.GetTraceId(),
			RequestID:  req.GetRequestId(),
			Reason:     "timeout",
			DurationMs: dur,
			Result:     "timeout",
		})
		return &api.DecisionQueryResponse{Action: api.DecisionAction_DECISION_ACTION_RECOMPUTE}, nil
	}
	// prefix_depth 以 Entries 记命中深度块数（D67）。
	s.log.Info("decision query", telemetry.Fields{
		TraceID:    req.GetTraceId(),
		RequestID:  req.GetRequestId(),
		Session:    req.GetSession(),
		Action:     actionLabel(resp.GetAction()),
		Entries:    int64(len(req.GetPrefixHashes())),
		DurationMs: dur,
		Result:     "ok",
	})
	return resp, nil
}

// ReportCompletion 接收取回完成回填（D85）：报文携带请求 id、实际取回完成时刻与 TTFT，
// 经记录写入器按请求 id 定位重写对应行（D84、D93、R55），仍回确认；写回失败打点
// 不回错。
func (s *DecisionService) ReportCompletion(ctx context.Context, req *api.ReportCompletionRequest) (*api.ReportCompletionResponse, error) {
	start := time.Now()
	if req.GetRequestId() == "" {
		return nil, status.Error(codes.InvalidArgument, "request_id is required")
	}
	if req.GetCompletedMs() < 0 || req.GetTtftMs() < 0 {
		return nil, status.Error(codes.InvalidArgument, "completed_ms and ttft_ms must not be negative")
	}
	result := "ok"
	if s.rec != nil {
		if err := s.rec.Update(req.GetRequestId(), req.GetCompletedMs(), req.GetTtftMs()); err != nil {
			result = "error"
		}
	}
	s.log.Info("completion report", telemetry.Fields{
		RequestID:  req.GetRequestId(),
		DurationMs: time.Since(start).Milliseconds(),
		Result:     result,
	})
	return &api.ReportCompletionResponse{Accepted: true}, nil
}

// actionLabel 把决策动作枚举转成日志标签。
func actionLabel(a api.DecisionAction) string {
	switch a {
	case api.DecisionAction_DECISION_ACTION_RETRIEVE:
		return "retrieve"
	case api.DecisionAction_DECISION_ACTION_RECOMPUTE:
		return "recompute"
	case api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE:
		return "not_retrievable"
	default:
		return "unspecified"
	}
}

// FromArbitration 把仲裁输出转成决策查询响应（D68）：来源层块列表按（层路径，来源节点）
// 分组，组内块序即前缀深度顺序，每块携带来源节点标识（D68），每块期限取同值（D71、D56、R54）。
// 动作非取回时无块列表，原因随仲裁输出透传（D68）。
func FromArbitration(d arbitrate.Decision) *api.DecisionQueryResponse {
	resp := &api.DecisionQueryResponse{
		Action: actionFromArbitration(d.Action),
		Reason: d.Reason,
	}
	if d.Action != arbitrate.ActionRetrieve {
		return resp
	}
	for _, group := range d.Layers {
		lb := &api.LayerBlocks{Layer: layerFromArbitration(group.Layer)}
		for _, hash := range group.Hashes {
			lb.Blocks = append(lb.Blocks, &api.BlockEntry{
				BlockHash:  hash,
				DeadlineMs: d.DeadlineMs,
				NodeId:     group.Node,
			})
		}
		resp.LayerBlocks = append(resp.LayerBlocks, lb)
	}
	return resp
}

// actionFromArbitration 把仲裁动作转成决策动作枚举（D68）。
func actionFromArbitration(a arbitrate.Action) api.DecisionAction {
	switch a {
	case arbitrate.ActionRetrieve:
		return api.DecisionAction_DECISION_ACTION_RETRIEVE
	case arbitrate.ActionRecompute:
		return api.DecisionAction_DECISION_ACTION_RECOMPUTE
	case arbitrate.ActionNotRetrievable:
		return api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE
	default:
		return api.DecisionAction_DECISION_ACTION_UNSPECIFIED
	}
}

// layerFromArbitration 把来源层路径转成块层位（D68）：本机路径记近层，远端路径记远层。
func layerFromArbitration(p arbitrate.Path) storageapi.BlockLayer {
	switch p {
	case arbitrate.PathDRAM, arbitrate.PathNVMeDirect, arbitrate.PathNVMeStaged:
		return storageapi.BlockLayer_BLOCK_LAYER_LOCAL
	case arbitrate.PathTCPRemote:
		return storageapi.BlockLayer_BLOCK_LAYER_REMOTE
	default:
		return storageapi.BlockLayer_BLOCK_LAYER_UNSPECIFIED
	}
}
