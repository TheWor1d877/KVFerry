package server

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
	"github.com/TheWor1d877/KVFerry/decision/internal/costtable"
	"github.com/TheWor1d877/KVFerry/decision/internal/fallback"
	"github.com/TheWor1d877/KVFerry/decision/internal/record"
	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
	"github.com/TheWor1d877/KVFerry/decision/internal/warmup"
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

// WithFallback 注入退回状态机（D74）：仲裁结果经状态机仲裁后返回，退回窗口内
// 一律覆盖为重算。
func WithFallback(m *fallback.Machine) QueryOption {
	return func(s *DecisionService) { s.fb = m }
}

// WithTableStatus 注入代价表状态来源（D74、D84）：表版本经 costtable 装载链
// 提供，供决策记录行取值；未注入时记录行表版本留空。
func WithTableStatus(t fallback.TableStatusSource) QueryOption {
	return func(s *DecisionService) { s.tbl = t }
}

// WarmupDecider 是升温判定注入点（R59、D103）：决策查询处理内调用，指令随响应
// 填充；条件不满足输出空，响应升温字段置空（D68）。
type WarmupDecider interface {
	Judge(in warmup.Input) []warmup.Instruction
}

// WithWarmup 注入升温判定（R59）。
func WithWarmup(w WarmupDecider) QueryOption {
	return func(s *DecisionService) { s.warm = w }
}

// WithGearSlots 注入档位读数槽组（D117）：装配持有槽组并把它作为读数源注入仲裁
// （D116），未注入时服务自建空槽组，档位读数仍经 ReportGear 写入。
func WithGearSlots(g *GearSlots) QueryOption {
	return func(s *DecisionService) { s.gears = g }
}

// GearSource 返回档位读数槽组（D117）：装配把本值作为读数源注入仲裁（D116），
// ReportGear 写入与仲裁读取共用同一组槽。
func (s *DecisionService) GearSource() arbitrate.GearSource { return s.gears }

// WithStepTimeCache 注入步时间缓存（D88）：决策查询处理把请求携带的钩子聚合
// 步时间写入缓存，开销判据经装配读出（D75、D90）。
func WithStepTimeCache(c *StepTimeCache) QueryOption {
	return func(s *DecisionService) { s.steps = c }
}

// WarmupCosts 把代价表取回耗时查询适配成升温收益算式注入点（D81）：远层按远端
// 路径行、近层按本机 NVMe 直读路径行（D89 本机口径、R57），整批字节按线性加固定
// 开销计秒；缺行返回 false（D92）。tables 为 nil 时两路查询都缺行。
func WarmupCosts(tables *costtable.Tables) warmup.CostSource {
	return warmupTables{tables}
}

type warmupTables struct{ t *costtable.Tables }

func (w warmupTables) fetch(path arbitrate.Path, totalBytes int64) (float64, bool) {
	if w.t == nil || totalBytes <= 0 {
		return 0, false
	}
	bw, fixed, ok := w.t.FetchPath(path)
	if !ok || bw <= 0 {
		return 0, false
	}
	return fixed + float64(totalBytes)/bw, true
}

func (w warmupTables) RemoteFetchSec(totalBytes int64) (float64, bool) {
	return w.fetch(arbitrate.PathTCPRemote, totalBytes)
}

func (w warmupTables) LocalFetchSec(totalBytes int64) (float64, bool) {
	return w.fetch(arbitrate.PathNVMeDirect, totalBytes)
}

// CostSource 是仲裁实现可选提供的估计耗时出口（D84）：返回最近一次裁决的取回
// 与重算估计耗时。arbitrate.Arbiter 装配适配时实现本接口，占位裁决未提供，
// 记录行两字段保持零值。
type CostSource interface {
	LastCosts() (retrieveSec, recomputeSec float64)
}

// GearCostSource 是仲裁实现可选提供的当次算账档位读数出口（D116）：返回最近
// 一次裁决实际使用的档位块数与满额块数读数，决策查询返回打点带 gear_blocks
// 读数对账；占位裁决未提供，打点不带档位字段。
type GearCostSource interface {
	LastGear() (gearBlocks, fullBlocks int64)
}

// GearSlots 是档位读数按副本标识分槽（D117）：每副本一槽存最新读数，后到的
// 消息覆盖同槽旧值；槽在服务重启后随进程内存归零，对应副本首条消息到达前无槽，
// 读数按满额缺省（D116）。零值安全：读数为空映射返回零值，由消费侧折算满额。
type GearSlots struct {
	mu    sync.Mutex
	slots map[string]arbitrate.GearReading
}

// NewGearSlots 建立空档位读数槽组（D117）：装配持有槽组，写入经决策查询服务的
// ReportGear，读取经读数源注入仲裁（D116）。
func NewGearSlots() *GearSlots {
	return &GearSlots{slots: make(map[string]arbitrate.GearReading)}
}

// store 把读数更新到副本对应槽，最新值生效（D117）。
func (g *GearSlots) store(replicaID string, r arbitrate.GearReading) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.slots[replicaID] = r
}

// GearOf 取副本对应槽最新读数（D117）：实现 arbitrate.GearSource，装配把本值
// 注入仲裁按请求副本标识取槽（D116）；无槽副本返回零值读数按满额缺省（D116）。
func (g *GearSlots) GearOf(replicaID string) arbitrate.GearReading {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.slots[replicaID]
}

// TableStatusOf 把代价表装载结果适配成退回判据与记录行的表版本来源（D74、D84）：
// 生产装配由 main 把本值装配进退回状态机与决策查询服务（D123）。
func TableStatusOf(t *costtable.Tables) fallback.TableStatusSource {
	return tableStatus{t}
}

// tableStatus 把 costtable 装载结果适配成退回判据与记录行的表版本来源（D74、
// D84）：装载成功即版本校验已通过（D30 装载链拒绝版本不一致），版本号取公开
// 字段。
type tableStatus struct{ t *costtable.Tables }

func (s tableStatus) Healthy() bool { return s.t != nil }

func (s tableStatus) Version() string {
	if s.t == nil {
		return ""
	}
	return s.t.Version
}

// DecisionService 实现 kvferry.decision.v1.DecisionQuery（D73）：QueryDecision 限时执行
// 动作裁决并打查询与超时日志，ReportCompletion 接收取回完成回填（D85），ReportGear
// 接收档位上报（D99、D106）。
type DecisionService struct {
	api.UnimplementedDecisionQueryServer
	timeout time.Duration
	arbiter Arbiter
	log     *telemetry.Logger
	rec     *record.Writer
	fb      *fallback.Machine
	tbl     fallback.TableStatusSource
	warm    WarmupDecider
	gears   *GearSlots     // 档位读数按副本分槽（D117），装配读数源注入仲裁（D116）
	steps   *StepTimeCache // 钩子聚合步时间缓存（D88），开销判据分母来源（D75）
}

// NewDecisionService 建立决策查询服务端（D73），时限缺省 100 毫秒（D69），依赖经
// QueryOption 注入。
func NewDecisionService(opts ...QueryOption) *DecisionService {
	s := &DecisionService{
		timeout: DefaultTimeoutMs * time.Millisecond,
		arbiter: placeholderArbiter{},
		log:     telemetry.New(),
		gears:   NewGearSlots(),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// QueryDecision 校验请求四项（D67）后在时限内执行裁决（D69）：时限内返回透传结果并打
// 查询日志；超时按重算处理（D69、R58），响应原因留空（D68 的原因两值不含超时），触发
// 原因记超时日志。参数非法按 InvalidArgument 拒绝；副本标识空值是缺省满额口径（D116、
// D117），不作非法拒绝，仲裁按它取槽无读数时按满额缺省。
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
	// 钩子聚合三项随请求携带（D88）：零值表示无数据，负值非法拒绝（D67 校验口径）。
	if req.GetLastAvgStepMs() < 0 || req.GetLastDecodeBatch() < 0 || req.GetLastPrefillTokens() < 0 {
		return nil, status.Error(codes.InvalidArgument, "hook aggregates must not be negative")
	}
	// 步时间缓存（D88）：请求携带的近期平均 decode 步时间写入缓存，供开销判据
	// 装配读取（D75、D90）。
	if s.steps != nil {
		s.steps.Observe(req.GetLastAvgStepMs())
	}
	tctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	start := time.Now()
	trigger := triggerMs() // 触发时点取单调毫秒（R54、D84）
	done := make(chan *api.DecisionQueryResponse, 1)
	go func() { done <- s.arbiter.Decide(tctx, req) }()
	var resp *api.DecisionQueryResponse
	select {
	case resp = <-done:
	case <-tctx.Done():
	}
	elapsedMs := time.Since(start).Seconds() * 1000
	dur := int64(elapsedMs)
	if resp == nil {
		// 超时按重算处理（D69、R58）：超时以打点代记，不进退回与降级事件表
		// （D86 记账口径为退回进入与恢复、测量异常），也不推进退回状态机。
		s.log.Warn("decision query timeout", telemetry.Fields{
			TraceID:    req.GetTraceId(),
			RequestID:  req.GetRequestId(),
			Reason:     "timeout",
			DurationMs: dur,
			Result:     "timeout",
		})
		return &api.DecisionQueryResponse{Action: api.DecisionAction_DECISION_ACTION_RECOMPUTE}, nil
	}
	// 仲裁结果先经退回状态机仲裁（D74）：三类触发判据随本次决策推进一次，退回
	// 窗口内覆盖为重算再返回；开销判据以本次裁决自测耗时（D75 自测口径）与请求
	// 上报的上一次回调耗时（D67）为实测输入。
	if s.fb != nil {
		s.fb.Evaluate(elapsedMs, float64(req.GetLastCallbackMs()))
		resp = s.fb.Override(resp)
	}
	// 决策记录行（D84、D93）：仲裁后写完整一行，实际取回完成时刻与 TTFT 留空等
	// 回填（D85）；写失败打点不回错（R55）。
	if s.rec != nil {
		rec := record.Record{
			Session:      req.GetSession(),
			RequestID:    req.GetRequestId(),
			HitDepth:     int64(len(req.GetPrefixHashes())),
			Layer:        layerOf(resp),
			Action:       recordAction(resp.GetAction()),
			Reason:       resp.GetReason(),
			TriggerMs:    trigger,
			Confidence:   "", // 置信档当前无来源，传空值；升温与保留侧的置信档接线归 M11/M10 已有产物（D78、D84）
			TableVersion: s.tableVersion(),
		}
		if cs, ok := s.arbiter.(CostSource); ok {
			rec.RetrieveSec, rec.RecomputeSec = cs.LastCosts() // 估计耗时从仲裁结果取（D84）
		}
		if err := s.rec.Add(rec); err != nil {
			s.log.Warn("decision record add", telemetry.Fields{
				RequestID: req.GetRequestId(),
				Result:    "error",
			})
		}
	}
	// 升温判断嵌在决策查询处理内（R59）：动作是取回时按响应里登记在远层的命中块
	// 判升温（R57、D65），输出指令按来源节点拆条随响应携带（D103、D56）；条件不
	// 满足置空（D68）。判定输入的块序沿用前缀深度顺序，升温时记录深度取命中深度（D83）。
	if s.warm != nil && resp.GetAction() == api.DecisionAction_DECISION_ACTION_RETRIEVE {
		in := warmup.Input{
			Session:  req.GetSession(),
			HitDepth: int64(len(req.GetPrefixHashes())),
		}
		for _, lb := range resp.GetLayerBlocks() {
			if lb.GetLayer() != storageapi.BlockLayer_BLOCK_LAYER_REMOTE {
				continue
			}
			for _, e := range lb.GetBlocks() {
				in.Blocks = append(in.Blocks, warmup.RemoteBlock{Hash: e.GetBlockHash(), Node: e.GetNodeId()})
			}
		}
		for _, ins := range s.warm.Judge(in) {
			resp.Warmup = append(resp.Warmup, &api.WarmupInstruction{
				SourceNode:    ins.SourceNode,
				BlockHashes:   ins.BlockHashes,
				RateLimitMbps: ins.RateLimitMbps,
			})
		}
	}
	// prefix_depth 以 Entries 记命中深度块数（D67）；档位读数从仲裁取当次算账
	// 用的读数（D116），占位裁决未提供 GearCostSource 时不带档位字段。
	logFields := telemetry.Fields{
		TraceID:    req.GetTraceId(),
		RequestID:  req.GetRequestId(),
		Session:    req.GetSession(),
		Action:     actionLabel(resp.GetAction()),
		Entries:    int64(len(req.GetPrefixHashes())),
		DurationMs: dur,
		Result:     "ok",
	}
	if gs, ok := s.arbiter.(GearCostSource); ok {
		logFields.GearBlocks, logFields.FullBlocks = gs.LastGear()
	}
	s.log.Info("decision query", logFields)
	return resp, nil
}

// ReportCompletion 接收取回完成回填（D85）：报文携带请求 id、实际取回完成时刻、
// TTFT 与取回产出标记（D107），经记录写入器按请求 id 定位重写对应行（D84、D93、R55），
// 仍回确认；写回失败打点不回错。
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
		if err := s.rec.Update(req.GetRequestId(), req.GetCompletedMs(), req.GetTtftMs(), req.GetFetchOk()); err != nil {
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

// ReportGear 接收档位上报（D99、D106）：按消息副本标识把档位读数更新到对应槽
// （D117）并在日志落档位记录，仍回确认。读数按副本分槽保存、每副本一槽存最新值，
// 槽在服务重启后随进程内存归零，对应副本首条消息到达前按满额缺省；读数消费
// （档位折扣进取回侧有效带宽合成）由装配把槽注入仲裁（D116、R78）。副本标识缺失
// 或块数为负按 InvalidArgument 拒绝。
func (s *DecisionService) ReportGear(ctx context.Context, req *api.ReportGearRequest) (*api.ReportGearResponse, error) {
	start := time.Now()
	if req.GetReplicaId() == "" {
		return nil, status.Error(codes.InvalidArgument, "replica_id is required")
	}
	if req.GetGearBlocks() < 0 || req.GetFullBlocks() < 0 {
		return nil, status.Error(codes.InvalidArgument, "gear_blocks and full_blocks must not be negative")
	}
	s.gears.store(req.GetReplicaId(), arbitrate.GearReading{
		GearBlocks: req.GetGearBlocks(),
		FullBlocks: req.GetFullBlocks(),
	})
	s.log.Info("gear report", telemetry.Fields{
		ReplicaID:   req.GetReplicaId(),
		GearBlocks:  req.GetGearBlocks(),
		FullBlocks:  req.GetFullBlocks(),
		GearChanged: req.GetChanged(),
		GearTsMs:    req.GetTsMs(),
		DurationMs:  time.Since(start).Milliseconds(),
		Result:      "ok",
	})
	return &api.ReportGearResponse{Accepted: true}, nil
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

// recordAction 把决策动作枚举转成记录取值（D68、D84）。
func recordAction(a api.DecisionAction) string {
	switch a {
	case api.DecisionAction_DECISION_ACTION_RETRIEVE:
		return record.ActionRetrieve
	case api.DecisionAction_DECISION_ACTION_RECOMPUTE:
		return record.ActionRecompute
	case api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE:
		return record.ActionNotRetrievable
	default:
		return ""
	}
}

// layerOf 取首个来源层组的层位作为记录层位（D68、D84）：层位是单字段，多来源
// 层时记首组；无块列表时留空。
func layerOf(resp *api.DecisionQueryResponse) string {
	for _, lb := range resp.GetLayerBlocks() {
		switch lb.GetLayer() {
		case storageapi.BlockLayer_BLOCK_LAYER_LOCAL:
			return "local"
		case storageapi.BlockLayer_BLOCK_LAYER_REMOTE:
			return "remote"
		}
	}
	return ""
}

// tableVersion 取注入的表版本来源（D84）：未注入时记录行表版本留空。
func (s *DecisionService) tableVersion() string {
	if s.tbl == nil {
		return ""
	}
	return s.tbl.Version()
}

// triggerMs 返回触发时点读数，单调毫秒（R54），与块期限时钟同源（D56）。
func triggerMs() int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		return time.Now().UnixMilli()
	}
	return ts.Sec*1000 + ts.Nsec/1e6
}

// SnapshotFromRequest 把决策查询请求的快照输入字段填进仲裁快照（D67、D88）：
// 等待队列长度进期限算式（D71）；钩子聚合三项随请求携带（D88）——近期平均
// decode 步时间毫秒换算秒域，最近 decode 批与最近 prefill 段量进 T3 查表坐标
// （D28）。聚合值零值表示无数据，期限算式按保守缺省计（D71、D88）。排队延迟、
// 在途占用比例与在飞块数不随请求携带，由装配适配补齐，本函数不填。
func SnapshotFromRequest(req *api.DecisionQueryRequest) arbitrate.Snapshot {
	return arbitrate.Snapshot{
		QueueLength:      int(req.GetQueueLength()),
		AvgDecodeStepSec: float64(req.GetLastAvgStepMs()) / 1000,
		DecodeBatch:      int(req.GetLastDecodeBatch()),
		PrefillTokens:    int(req.GetLastPrefillTokens()),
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
