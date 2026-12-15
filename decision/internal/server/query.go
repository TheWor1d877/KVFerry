package server

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
	"github.com/TheWor1d877/KVFerry/decision/internal/costtable"
	"github.com/TheWor1d877/KVFerry/decision/internal/fallback"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/decision/internal/passive"
	"github.com/TheWor1d877/KVFerry/decision/internal/promise"
	"github.com/TheWor1d877/KVFerry/decision/internal/record"
	"github.com/TheWor1d877/KVFerry/decision/internal/retention"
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

// RetrieveEnumerator 是仲裁实现可选提供的旁路块枚举出口（D125）：与正常仲裁
// 共用同一块定位、形态判定、来源节点选路与逐块期限算式，force_action 强制取回
// 时按它产出真实块列表；形态或索引判不可取回时返回 false，旁路不制造空响应，
// 由调用方退回重算语义。占位裁决未提供本出口。
type RetrieveEnumerator interface {
	EnumerateRetrieve(ctx context.Context, req *api.DecisionQueryRequest) (*api.DecisionQueryResponse, bool)
}

// PathRowSource 是仲裁实现可选提供的记录行来源映射（D84、D183）：决策记录行的
// path_row 记首组来源层对应的表行路径键，映射随装配期路径与拓扑确定，与仲裁
// 算账取同一映射（D183）。占位裁决未提供本映射，记录行 path_row 留空。
type PathRowSource interface {
	PathRowOf(l storageapi.BlockLayer) string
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

// WithMetrics 注入指标注册器（D160、D162、D163、D164）：决策查询计数、耗时分
// 布与在飞裁决 gauge 经它登记，未注入时指标不登记、业务行为不变。
func WithMetrics(m *telemetry.Metrics) QueryOption {
	return func(s *DecisionService) {
		s.queryTotal = m.NewCounter("query_total",
			"决策查询计数（D67），action 标签取动作三值与超时（docs/metrics.md）", "action")
		s.queryDuration = m.NewHistogram("query_duration_seconds",
			"决策查询耗时分布（D69），供决策开销判定对账（D75、D90）")
		s.inflight = m.NewGauge("inflight_queries",
			"在飞裁决数（D73）：裁决 goroutine 进出场各增减")
	}
}

// WithPassive 注入被动统计聚合器的样本登记入口（D34、D167）：决策查询处理完成
// 后按会话登记决策查询间隔样本，未注入时样本不登记，业务行为不变。
func WithPassive(a passive.Aggregator) QueryOption {
	return func(s *DecisionService) { s.passive = a }
}

// WithRecorder 注入决策记录写入器（D84、D93），回填报文写回对应记录行（D85、R55）。
func WithRecorder(r *record.Writer) QueryOption {
	return func(s *DecisionService) { s.rec = r }
}

// WithPinLedger 注入 pin 变更账本（D255）：决策算账产出 pin 状态变更时经它登记，
// 变更随下一次心跳响应下发（R25）。未注入时不登记。
func WithPinLedger(l *PinLedger) QueryOption {
	return func(s *DecisionService) { s.pins = l }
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

// CostSnapshotSource 是决策进程代价表的快照源（D186）：Snapshot 返回当前表引用
// 与版本号，两值同一次读取取出（D187）。生产装配注入 costtable.Provider，仲裁、
// 升温 Costs 与开销基准三处经同一 Provider 取表（D186）。
type CostSnapshotSource interface {
	Snapshot() costtable.Snapshot
}

// 编译期断言（D186）：生产表持有 Provider 满足决策侧表快照源，仲裁、升温 Costs
// 与开销基准三处装配自同一 Provider。
var _ CostSnapshotSource = (*costtable.Provider)(nil)

// WithCostTable 注入表快照源（D186）：决策请求进入时取一次快照，决策记录行与
// 违约事件的表版本同源取该快照（D187）；未注入时表版本回落表状态来源（D84）。
func WithCostTable(p CostSnapshotSource) QueryOption {
	return func(s *DecisionService) { s.cost = p }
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

// WithPromiseEvents 注入违约事件清单写入器（D126），未注入时事件只打点不落盘。
func WithPromiseEvents(w promise.Writer) QueryOption {
	return func(s *DecisionService) { s.promise = w }
}

// WithRetention 注入保留决策入口（D129、D76）：保留查询 rpc 经它逐块执行保留
// 判据输出处置指令，未注入时服务自建缺省决策入口，判据按缺省口径执行。
func WithRetention(r *retention.Decider) QueryOption {
	return func(s *DecisionService) { s.ret = r }
}

// WithRetentionTracker 注入会话间隔统计（D129、D77）：决策查询处理对请求会话
// 累计间隔样本（D76 请求到达即再活跃信号），保留查询按同一组样本取分布读数，
// 两侧共用同一 Tracker 实例。
func WithRetentionTracker(t *retention.Tracker) QueryOption {
	return func(s *DecisionService) { s.retTracker = t }
}

// WithRetentionEvents 注入驱逐事件表写入器（D86、D129），未注入时事件只打点
// 不落盘。
func WithRetentionEvents(w retention.Writer) QueryOption {
	return func(s *DecisionService) { s.retEvents = w }
}

// WithSinkDispatcher 注入 sink_remote 指令下发模块（D76）：保留查询对沉远层处置
// 指令经它把块哈希发到存储节点 SinkBlock 端点，未注入时不下发。
func WithSinkDispatcher(d *SinkDispatcher) QueryOption {
	return func(s *DecisionService) { s.sink = d }
}

// WithTokensPerBlock 注入单块 token 数（D126）：违约事件的重算代价按命中段块数
// 乘它折算，未注入或非正值时重算代价记零。
func WithTokensPerBlock(n int64) QueryOption {
	return func(s *DecisionService) { s.tokensPerBlock = n }
}

// WithGearSlots 注入档位读数槽组（D117）：装配持有槽组并把它作为读数源注入仲裁
// （D116），未注入时服务自建空槽组，档位读数仍经 ReportGear 写入。
func WithGearSlots(g *GearSlots) QueryOption {
	return func(s *DecisionService) { s.gears = g }
}

// WithProbeSlots 注入探针偏差读数槽组（D130）：装配持有槽组并把它作为探针偏差
// 信号源注入退回状态机（D74、D130、D131），未注入时服务自建空槽组，偏差读数仍经
// ReportProbeDrift 写入。
func WithProbeSlots(p *ProbeSlots) QueryOption {
	return func(s *DecisionService) { s.probes = p }
}

// ProbeSource 返回探针偏差读数槽组（D130）：装配把本值作为信号源注入退回状态机
// （D74），ReportProbeDrift 写入与判据读取共用同一组槽。
func (s *DecisionService) ProbeSource() fallback.ProbeSource { return s.probes }

// GearSource 返回档位读数槽组（D117）：装配把本值作为读数源注入仲裁（D116），
// ReportGear 写入与仲裁读取共用同一组槽。
func (s *DecisionService) GearSource() arbitrate.GearSource { return s.gears }

// WithStepTimeCache 注入步时间缓存（D88）：决策查询处理把请求携带的钩子聚合
// 步时间写入缓存，开销判据经装配读出（D75、D90）。
func WithStepTimeCache(c *StepTimeCache) QueryOption {
	return func(s *DecisionService) { s.steps = c }
}

// WarmupCosts 把代价表取回耗时查询适配成升温收益算式注入点（D81）：收益里的
// 远层取回耗时按装配期 transfer_path 行取值（R117），搬运耗时按升温所走 TCP 路
// 径的 tcp-remote 行取值（R117），近层按同主机 NVMe 直读路径行（D89 同主机口径、
// R57），整批字节按线性加固定开销计秒；缺行返回 false（D92）。tables 为表快照
// 源（D186），每次查询取当前快照表；快照无表时各路查询都缺行。
func WarmupCosts(tables CostSnapshotSource, tp arbitrate.TransferPath, topo arbitrate.Topology) warmup.CostSource {
	return warmupTables{t: tables, tp: tp, topo: topo}
}

type warmupTables struct {
	t    CostSnapshotSource
	tp   arbitrate.TransferPath // 装配期路径（D183），收益远层行随它选（R117）
	topo arbitrate.Topology     // 装配期拓扑（D183）
}

func (w warmupTables) fetch(path arbitrate.Path, totalBytes int64) (float64, bool) {
	if w.t == nil || totalBytes <= 0 {
		return 0, false
	}
	tables := w.t.Snapshot().Tables
	if tables == nil {
		return 0, false
	}
	bw, fixed, ok := tables.FetchPath(path)
	if !ok || bw <= 0 {
		return 0, false
	}
	return fixed + float64(totalBytes)/bw, true
}

// RemoteFetchSec 返回收益算式的远层取回耗时（D81），按装配期 transfer_path 行
// 取值（R117）：跨机登记块的取回表行随装配期路径与拓扑映射（D183），映射不随
// 直连定档改变（D249），direct 参数传装配缺省 disabled。
func (w warmupTables) RemoteFetchSec(totalBytes int64) (float64, bool) {
	return w.fetch(arbitrate.PathOfLayer(true, w.tp, w.topo, arbitrate.DirectDisabled), totalBytes)
}

// MoveFetchSec 返回升温搬运所走 TCP 路径的整批取回耗时（D105），搬运耗时按
// tcp-remote 行取值（R117）：升温搬运动作走 TCP 通路，不随装配期路径选行。
func (w warmupTables) MoveFetchSec(totalBytes int64) (float64, bool) {
	return w.fetch(arbitrate.PathTCPRemote, totalBytes)
}

func (w warmupTables) LocalFetchSec(totalBytes int64) (float64, bool) {
	return w.fetch(arbitrate.PathNVMeDirect, totalBytes)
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
	timeout        time.Duration
	arbiter        Arbiter
	log            *telemetry.Logger
	rec            *record.Writer
	fb             *fallback.Machine
	tbl            fallback.TableStatusSource
	cost           CostSnapshotSource // 表快照源（D186），进入时快照版本供记录行与违约事件（D187）
	warm           WarmupDecider
	gears          *GearSlots         // 档位读数按副本分槽（D117），装配读数源注入仲裁（D116）
	probes         *ProbeSlots        // 探针偏差读数按路径分槽（D131），装配信号源注入退回状态机（D74）
	steps          *StepTimeCache     // 钩子聚合步时间缓存（D88），开销判据分母来源（D75）
	promise        promise.Writer     // 违约事件清单写入器（D126），未注入时事件只打点不落盘
	tokensPerBlock int64              // 单块 token 数（D126），违约事件重算代价折算用
	ret            *retention.Decider // 保留决策入口（D129、D76），保留查询逐块执行判据
	retTracker     *retention.Tracker // 会话间隔统计（D129、D77），决策查询处理累计样本
	retEvents      retention.Writer   // 驱逐事件表写入器（D86），未注入时事件只打点不落盘
	sink           *SinkDispatcher    // sink_remote 指令下发模块（D76），保留查询沉远层块哈希经它发到存储节点端点
	retDefault     bool               // 保留决策入口是否为缺省自建，供样本源归一
	pins           *PinLedger         // pin 变更账本（D255），未注入时不登记
	pinMu          sync.Mutex
	pinSnapshots   map[string]*pinSnapshotEntry // 会话期望 pin 快照（D255），差分登记用，按最后登记时刻清理（D256）
	pinNow         func() time.Time             // 快照清理时钟（D256），缺省 time.Now，测试注入假时钟
	pinLastSweep   time.Time                    // 上次快照清扫时刻（D256），登记路径限频触发用

	queryTotal    *prometheus.CounterVec // 决策查询计数（D162），action 标签
	queryDuration prometheus.Histogram   // 决策查询耗时分布（D163）
	inflight      prometheus.Gauge       // 在飞裁决数（D164），进出场各增减
	passive       passive.Aggregator     // 被动聚合样本登记入口（D167），未注入时不登记
	passiveMeter  *passive.Meter         // 决策查询间隔测量（D167），处理完成点配对取样本
}

// NewDecisionService 建立决策查询服务端（D73），时限缺省 100 毫秒（D69），依赖经
// QueryOption 注入。保留决策入口缺省自建（D129），判据按缺省口径执行；决策入口
// 与会话间隔统计共用同一 Tracker（D129、D77）：显式注入的 Tracker 优先，缺省
// 入口按它重建；未注入 Tracker 时以决策入口持有的实例为准。
func NewDecisionService(opts ...QueryOption) *DecisionService {
	s := &DecisionService{
		timeout:      DefaultTimeoutMs * time.Millisecond,
		arbiter:      placeholderArbiter{},
		log:          telemetry.New(),
		gears:        NewGearSlots(),
		probes:       NewProbeSlots(),
		ret:          retention.NewDecider(retention.Options{}),
		retDefault:   true,
		passiveMeter: passive.NewMeter(nil),
		pinSnapshots: make(map[string]*pinSnapshotEntry),
		pinNow:       time.Now,
	}
	for _, opt := range opts {
		opt(s)
	}
	if s.retTracker == nil {
		s.retTracker = s.ret.Tracker()
	} else if s.retDefault {
		s.ret = retention.NewDecider(retention.Options{Tracker: s.retTracker})
	}
	return s
}

// QueryDecision 校验请求四项（D67）后在时限内执行裁决（D69）：时限内返回透传结果并打
// 查询日志；超时按重算处理（D69、R58），响应原因留空（D68 的原因两值不含超时），触发
// 原因记超时日志。参数非法按 InvalidArgument 拒绝；副本标识空值是缺省满额口径（D116、
// D117），不作非法拒绝，仲裁按它取槽无读数时按满额缺省。force_action 非零时旁路：
// 跳过仲裁算术的最终动作比较直接输出指定动作（D125）；强制取回的块枚举、来源节点
// 与逐块期限仍走决策服务既有链路，经仲裁实现的枚举出口产出真实块列表，形态或索引
// 判不可取回时退回重算并记 bypass 注入违约（D126）；退回状态机照常推进与覆盖（D125），
// 动作来源标 bypass 写进决策记录（D125）；must_fetch 请求的承诺违约按 D126 判定
// 落清单。会话策略随请求携带（D295）：release 信号查询放行空前缀、不参与仲裁直
// 接输出重算，pin 解除按会话快照处理（D296）；pin 声明参与 pin 变更登记（D255）；
// 未知策略值非法拒绝（D295）。
func (s *DecisionService) QueryDecision(ctx context.Context, req *api.DecisionQueryRequest) (*api.DecisionQueryResponse, error) {
	// 前缀非空校验（D67）：release 信号查询允许空前缀（D296），其余请求
	// 空前缀按 InvalidArgument 拒绝。
	if len(req.GetBlockKeys()) == 0 && req.GetSessionPolicy() != api.SessionPolicy_SESSION_POLICY_RELEASE {
		return nil, status.Error(codes.InvalidArgument, "block_keys is required")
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
	// 命中位图与段范围字段校验（D262、D264）：位图长度取 ceil(bitmap_blocks/8)，
	// 块数、段起始与段块数非负且段不越过前缀长度。位图为空且块数为 0 表示未携带。
	if req.GetBitmapBlocks() < 0 {
		return nil, status.Error(codes.InvalidArgument, "bitmap_blocks must not be negative")
	}
	wantBitmapBytes := int((req.GetBitmapBlocks() + 7) / 8)
	if len(req.GetHitBitmap()) != wantBitmapBytes {
		return nil, status.Error(codes.InvalidArgument, "hit_bitmap length does not match bitmap_blocks")
	}
	for _, seg := range req.GetSegments() {
		if seg.GetStartBlock() < 0 || seg.GetBlockCount() < 0 {
			return nil, status.Error(codes.InvalidArgument, "segment fields must not be negative")
		}
		if seg.GetBlockCount() == 0 {
			return nil, status.Error(codes.InvalidArgument, "segment block_count must be positive")
		}
		if seg.GetStartBlock()+seg.GetBlockCount() > int64(len(req.GetBlockKeys())) {
			return nil, status.Error(codes.InvalidArgument, "segment exceeds prefix length")
		}
	}
	// 逐块三段键校验（D312）：块标识只有 block_keys 一条来源，任一条缺段、格式
	// 非法按 InvalidArgument 拒绝；release 信号查询的空键链为 0 条，照常放行（D296）。
	if _, err := validateBlockKeys(req.GetBlockKeys()); err != nil {
		return nil, err
	}
	// 布局分片集校验（PDM2）：分片项缺失或分片号重复按 InvalidArgument 拒绝，
	// 顺序由调用方固定、服务端不改写；空集表示单分片布局，按块键自带分片处理。
	if err := validateShards(req.GetShards()); err != nil {
		return nil, err
	}
	// force_action 枚举值校验（D125）：只接受未指定与旁路两值，未知值非法拒绝。
	switch req.GetForceAction() {
	case api.ForceAction_FORCE_ACTION_UNSPECIFIED, api.ForceAction_FORCE_ACTION_RETRIEVE, api.ForceAction_FORCE_ACTION_RECOMPUTE:
	default:
		return nil, status.Error(codes.InvalidArgument, "force_action is not a valid value")
	}
	// session_policy 枚举值校验（D295）：只接受未指定与 pin、release 三值，
	// 未知值非法拒绝。
	switch req.GetSessionPolicy() {
	case api.SessionPolicy_SESSION_POLICY_UNSPECIFIED, api.SessionPolicy_SESSION_POLICY_PIN, api.SessionPolicy_SESSION_POLICY_RELEASE:
	default:
		return nil, status.Error(codes.InvalidArgument, "session_policy is not a valid value")
	}
	// 步时间缓存（D88、D136）：请求携带的步时间 p50 与近期平均 decode 步时间
	// 写入缓存，开销判据装配读取（D75、D90、D136），判据以 p50 优先（D136）。
	if s.steps != nil {
		s.steps.Observe(req.GetLastStepP50Ms(), float64(req.GetLastAvgStepMs()))
	}
	// 会话间隔样本累计（D129、D77）：请求到达即再活跃信号（D76），决策查询处理
	// 对请求会话记一次到达，与保留查询共用同一组样本取分布读数。
	if s.retTracker != nil && req.GetSession() != "" {
		s.retTracker.Observe(req.GetSession())
	}
	tctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	start := time.Now()
	trigger := triggerMs() // 触发时点取单调毫秒（R54、D84）
	// 表版本进入时快照（D187）：决策请求进入时从快照源取一次版本，本次决策的
	// 记录行与违约事件表版本同源用该值，换引用只影响后续决策。
	tableVersion := s.tableVersion()
	bypass := req.GetForceAction() != api.ForceAction_FORCE_ACTION_UNSPECIFIED
	bypassMissed := false
	var resp *api.DecisionQueryResponse
	if req.GetSessionPolicy() == api.SessionPolicy_SESSION_POLICY_RELEASE {
		// release 信号查询（D296）：会话结束声明不参与仲裁，动作直接输出重算；
		// pin 解除由 registerPins 的 release 分支按会话快照处理，响应仍走统一
		// 尾部路径（决策记录、日志与计数照常产出）。
		resp = &api.DecisionQueryResponse{Action: api.DecisionAction_DECISION_ACTION_RECOMPUTE}
	} else if bypass {
		if req.GetForceAction() == api.ForceAction_FORCE_ACTION_RETRIEVE {
			// 强制取回（D125）：旁路只跳过最终动作选择这一步比较，块枚举、来源
			// 节点与逐块期限仍走既有链路，经仲裁实现的枚举出口产出真实块列表；
			// 出口未提供或形态、索引判不可取回时不制造空响应，退回重算语义并记
			// bypass 注入违约（D126、D74）。枚举限时同决策处理时限（D69）。
			done := make(chan *api.DecisionQueryResponse, 1)
			go func() {
				s.inflightChange(1) // 在飞裁决进场（D164）
				defer s.inflightChange(-1)
				done <- bypassRetrieve(s.arbiter, tctx, req)
			}()
			select {
			case r := <-done:
				if r == nil {
					bypassMissed = true
					resp = &api.DecisionQueryResponse{Action: api.DecisionAction_DECISION_ACTION_RECOMPUTE}
				} else {
					resp = r
				}
			case <-tctx.Done():
			}
		} else {
			// 强制重算（D125）：动作即重算，无需块列表，维持直接输出。
			resp = &api.DecisionQueryResponse{Action: api.DecisionAction_DECISION_ACTION_RECOMPUTE}
		}
	} else {
		done := make(chan *api.DecisionQueryResponse, 1)
		go func() {
			s.inflightChange(1) // 在飞裁决进场（D164）
			defer s.inflightChange(-1)
			done <- s.arbiter.Decide(tctx, req)
		}()
		select {
		case resp = <-done:
		case <-tctx.Done():
		}
	}
	elapsedMs := time.Since(start).Seconds() * 1000
	dur := int64(elapsedMs)
	s.observeDuration(elapsedMs) // 处理耗时分布（D163），超时与正常路径同记
	s.recordPassiveSample(req.GetSession())
	if resp == nil {
		// 超时按重算处理（D69、R58）：超时以打点代记，不进退回与降级事件表
		// （D86 记账口径为退回进入与恢复、测量异常），也不推进退回状态机。
		s.countQuery("timeout") // 决策查询计数（D162），超时以 timeout 标签记
		s.log.Warn("decision query timeout", telemetry.Fields{
			TraceID:    req.GetTraceId(),
			RequestID:  req.GetRequestId(),
			Reason:     "timeout",
			DurationMs: dur,
			Result:     "timeout",
		})
		return recomputeResponse(req), nil
	}
	// 仲裁结果先经退回状态机仲裁（D74）：三类触发判据随本次决策推进一次，退回
	// 窗口内覆盖为重算再返回；开销判据以本次裁决自测耗时（D75 自测口径）与请求
	// 上报的上一次回调耗时（D67，毫秒小数 D136）为实测输入。旁路状态下退回语义
	// 不变（D125）。
	if s.fb != nil {
		s.fb.Evaluate(elapsedMs, req.GetLastCallbackMs())
		resp = s.fb.Override(resp)
		if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
			forceRecomputeSegments(resp)
		}
	}
	// 决策记录行（D84、D93）：仲裁后写完整一行，实际取回完成时刻与 TTFT 留空等
	// 回填（D85）；动作来源随决策写入（D125），must_fetch 标记随决策写入（D126）；
	// hit_depth 记进账的命中块数（D67、D89），两笔账取当次仲裁随响应返回的估计
	// 耗时（D84），不经全局最近值，并发决策下记录行不串号；旁路不做仲裁比较，
	// 估计耗时保持零值，强制取回枚举路径的块列表相关字段（层位）随响应正常记录；
	// 写失败打点不回错（R55）。
	if s.rec != nil {
		rec := record.Record{
			Session:      req.GetSession(),
			RequestID:    req.GetRequestId(),
			HitDepth:     resp.GetHitDepth(), // 进账的真实命中数（D67、D89），不再记请求全长
			Layer:        layerOf(resp),
			PathRow:      pathRowOf(resp, s.arbiter), // 首组来源层对应的表行路径键（D84、D183）
			Action:       recordAction(resp.GetAction()),
			Reason:       resp.GetReason(),
			TriggerMs:    trigger,
			Confidence:   "",           // 置信档当前无来源，传空值；升温与保留侧的置信档复用已有产物（D78、D84）
			TableVersion: tableVersion, // 进入时快照版本（D187），与本次算术同源
			Source:       record.SourceArbiter,
			MustFetch:    req.GetMustFetch(),
		}
		if bypass {
			rec.Source = record.SourceBypass // 旁路动作来源标 bypass（D125）
		} else {
			rec.RetrieveSec = resp.GetRetrieveSec()   // 当次仲裁随响应返回的账（D84）
			rec.RecomputeSec = resp.GetRecomputeSec() // 不读全局最近值，并发决策下不串号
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
			HitDepth: int64(len(req.GetBlockKeys())),
		}
		for _, lb := range resp.GetLayerBlocks() {
			if lb.GetLayer() != storageapi.BlockLayer_BLOCK_LAYER_REMOTE {
				continue
			}
			for _, e := range lb.GetBlocks() {
				// 升温输入按三段键组装（D312）：响应条目回填三段键，缺段或非法
				// 条目不进升温判定，不回退裸哈希。
				key, reason := index.ParseKey(e.GetBlockKey())
				if reason != "" {
					continue
				}
				in.Blocks = append(in.Blocks, warmup.RemoteBlock{Key: key, Node: e.GetNodeId()})
			}
		}
		for _, ins := range s.warm.Judge(in) {
			resp.Warmup = append(resp.Warmup, &api.WarmupInstruction{
				SourceNode:    ins.SourceNode,
				BlockKeys:     blockKeysOf(ins.Keys),
				RateLimitMbps: ins.RateLimitMbps,
			})
		}
	}
	// 承诺违约判定（D126）：must_fetch 请求最终输出重算或不可取回即违约，本次
	// 决策可判定的三原因落违约事件清单。
	if req.GetMustFetch() {
		s.missOnQuery(req, resp, bypass, bypassMissed, trigger, tableVersion)
	}
	// 会话 pin 状态变更登记（D255）：动作取回时以同主机层命中块差分登记进 pin 变更
	// 账本，变更随下一次心跳响应下发（R25）。
	s.registerPins(req, resp)
	// prefix_depth 以 Entries 记命中深度块数（D67）；档位读数从仲裁取当次算账
	// 用的读数（D116），占位裁决未提供 GearCostSource 时不带档位字段。
	logFields := telemetry.Fields{
		TraceID:    req.GetTraceId(),
		RequestID:  req.GetRequestId(),
		Session:    req.GetSession(),
		Action:     actionLabel(resp.GetAction()),
		Policy:     sessionPolicyLabel(req.GetSessionPolicy()),
		Entries:    int64(len(req.GetBlockKeys())),
		DurationMs: dur,
		Result:     "ok",
	}
	if gs, ok := s.arbiter.(GearCostSource); ok && !bypass {
		logFields.GearBlocks, logFields.FullBlocks = gs.LastGear()
	}
	s.countQuery(actionLabel(resp.GetAction())) // 决策查询计数（D162），动作标签取覆盖后动作（D74）
	s.log.Info("decision query", logFields)
	return resp, nil
}

// sessionPolicyLabel 输出会话策略三值标签（D295）：unspecified、pin 或 release，
// 未知值输出 unspecified。
func sessionPolicyLabel(p api.SessionPolicy) string {
	switch p {
	case api.SessionPolicy_SESSION_POLICY_PIN:
		return "pin"
	case api.SessionPolicy_SESSION_POLICY_RELEASE:
		return "release"
	default:
		return "unspecified"
	}
}

// countQuery 累加决策查询计数（D162）：action 标签取动作三值或 timeout，指标
// 未注入时不计数，计数不改业务状态。
func (s *DecisionService) countQuery(action string) {
	if s.queryTotal != nil {
		s.queryTotal.WithLabelValues(action).Inc()
	}
}

// observeDuration 记决策查询处理耗时（D163）：毫秒小数换算秒域进直方图，指标
// 未注入时不记录。
func (s *DecisionService) observeDuration(elapsedMs float64) {
	if s.queryDuration != nil {
		s.queryDuration.Observe(elapsedMs / 1000)
	}
}

// inflightChange 增减在飞裁决 gauge（D164）：裁决 goroutine 进出场各调用一次，
// 指标未注入时不增减。
func (s *DecisionService) inflightChange(delta int) {
	if s.inflight != nil {
		if delta > 0 {
			s.inflight.Inc()
			return
		}
		s.inflight.Dec()
	}
}

// recordPassiveSample 在决策查询处理完成后登记间隔样本（D167）：会话非空才登
// 记（与间隔统计同口径），登记入口未注入时样本不登记；间隔测量器按会话配对
// 相邻两次处理完成时刻，首次完成只记时刻不产样本。
func (s *DecisionService) recordPassiveSample(session string) {
	if s.passive == nil || session == "" {
		return
	}
	if sample, ok := s.passiveMeter.Observe(session); ok {
		s.passive.Record(sample)
	}
}

// rejectArg 打入参拒收打点（docs/logging.md 决策侧表）：warn 级别记请求标识与
// 拒绝原因，result 固定 rejected；拒绝打点不改变拒绝回错路径。
func (s *DecisionService) rejectArg(msg string, f telemetry.Fields) {
	f.Result = "rejected"
	s.log.Warn(msg, f)
}

// ReportCompletion 接收取回完成回填（D85）：报文携带请求 id、实际取回完成时刻、
// TTFT、取回产出标记（D107）、取回结果成败（D85）与失败原因细分（D128），经记
// 录写入器按请求 id 定位重写对应行（D84、D93、R55），仍回确认；写回失败打点不
// 回错。成败为失败且该请求带 must_fetch 时触发承诺违约事件（D126），原因按失败
// 细分映射（D128）：期限错过细分落期限错过，其余细分落存储不可达。
func (s *DecisionService) ReportCompletion(ctx context.Context, req *api.ReportCompletionRequest) (*api.ReportCompletionResponse, error) {
	start := time.Now()
	if req.GetRequestId() == "" {
		s.rejectArg("completion report rejected", telemetry.Fields{
			RequestID: req.GetRequestId(),
			Reason:    "request_id is required",
		})
		return nil, status.Error(codes.InvalidArgument, "request_id is required")
	}
	if req.GetCompletedMs() < 0 || req.GetTtftMs() < 0 {
		s.rejectArg("completion report rejected", telemetry.Fields{
			RequestID: req.GetRequestId(),
			Reason:    "completed_ms and ttft_ms must not be negative",
		})
		return nil, status.Error(codes.InvalidArgument, "completed_ms and ttft_ms must not be negative")
	}
	// fetch_status 枚举值校验（D85）：只接受未携带与成败两值，未知值非法拒绝。
	switch req.GetFetchStatus() {
	case api.FetchStatus_FETCH_STATUS_UNSPECIFIED, api.FetchStatus_FETCH_STATUS_SUCCESS, api.FetchStatus_FETCH_STATUS_FAILED:
	default:
		s.rejectArg("completion report rejected", telemetry.Fields{
			RequestID: req.GetRequestId(),
			Reason:    "fetch_status is not a valid value",
		})
		return nil, status.Error(codes.InvalidArgument, "fetch_status is not a valid value")
	}
	// fetch_failure_kind 枚举值校验（D128）：只接受未携带与四细分值，未知值非法拒绝。
	switch req.GetFetchFailureKind() {
	case api.FetchFailureKind_FETCH_FAILURE_KIND_UNSPECIFIED,
		api.FetchFailureKind_FETCH_FAILURE_KIND_DEADLINE_MISSED,
		api.FetchFailureKind_FETCH_FAILURE_KIND_BINDING_FAILED,
		api.FetchFailureKind_FETCH_FAILURE_KIND_WORKER_REPORT_FAILED,
		api.FetchFailureKind_FETCH_FAILURE_KIND_OTHER:
	default:
		s.rejectArg("completion report rejected", telemetry.Fields{
			RequestID: req.GetRequestId(),
			Reason:    "fetch_failure_kind is not a valid value",
		})
		return nil, status.Error(codes.InvalidArgument, "fetch_failure_kind is not a valid value")
	}
	// 失败原因细分只随失败携带（D128）：成败非失败时携带细分按非法拒绝。
	if req.GetFetchStatus() != api.FetchStatus_FETCH_STATUS_FAILED &&
		req.GetFetchFailureKind() != api.FetchFailureKind_FETCH_FAILURE_KIND_UNSPECIFIED {
		s.rejectArg("completion report rejected", telemetry.Fields{
			RequestID: req.GetRequestId(),
			Reason:    "fetch_failure_kind requires fetch_status failed",
		})
		return nil, status.Error(codes.InvalidArgument, "fetch_failure_kind requires fetch_status failed")
	}
	result := "ok"
	if s.rec != nil {
		if err := s.rec.Update(req.GetRequestId(), req.GetCompletedMs(), req.GetTtftMs(), req.GetFetchOk(), fetchStatusLabel(req.GetFetchStatus())); err != nil {
			result = "error"
		}
		if req.GetFetchStatus() == api.FetchStatus_FETCH_STATUS_FAILED {
			s.missOnReport(req) // 取回失败退回重算构成承诺违约（D126）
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
		s.rejectArg("gear report rejected", telemetry.Fields{
			ReplicaID: req.GetReplicaId(),
			Reason:    "replica_id is required",
		})
		return nil, status.Error(codes.InvalidArgument, "replica_id is required")
	}
	if req.GetGearBlocks() < 0 || req.GetFullBlocks() < 0 {
		s.rejectArg("gear report rejected", telemetry.Fields{
			ReplicaID: req.GetReplicaId(),
			Reason:    "gear_blocks and full_blocks must not be negative",
		})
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

// ReportProbeDrift 接收探针偏差上报（D130）：按消息传输路径把窗口偏差读数更新
// 到对应槽（D131）并在日志落偏差记录，仍回确认。读数按路径分槽保存、每路径一槽
// 存最新值，槽在服务重启后随进程内存归零，未收到路径上报时聚合按无偏差处理，
// 探针偏差判据自然跳过（D74）；判据消费经装配把槽组作为信号源注入退回状态机
// （D131 ProbeSource）。路径标识缺失或偏差读数、上报时刻为负按 InvalidArgument
// 拒绝。
func (s *DecisionService) ReportProbeDrift(ctx context.Context, req *api.ReportProbeDriftRequest) (*api.ReportProbeDriftResponse, error) {
	start := time.Now()
	if req.GetProbePath() == "" {
		s.rejectArg("probe drift report rejected", telemetry.Fields{
			ProbePath: req.GetProbePath(),
			Reason:    "probe_path is required",
		})
		return nil, status.Error(codes.InvalidArgument, "probe_path is required")
	}
	if req.GetDeviationPct() < 0 || req.GetTsMs() < 0 {
		s.rejectArg("probe drift report rejected", telemetry.Fields{
			ProbePath: req.GetProbePath(),
			Reason:    "deviation_pct and ts_ms must not be negative",
		})
		return nil, status.Error(codes.InvalidArgument, "deviation_pct and ts_ms must not be negative")
	}
	s.probes.store(req.GetProbePath(), req.GetDrifted(), req.GetDeviationPct(), req.GetTsMs())
	s.log.Info("probe drift report", telemetry.Fields{
		ProbePath:    req.GetProbePath(),
		Drifted:      req.GetDrifted(),
		DeviationPct: req.GetDeviationPct(),
		ProbeTsMs:    req.GetTsMs(),
		DurationMs:   time.Since(start).Milliseconds(),
		Result:       "ok",
	})
	return &api.ReportProbeDriftResponse{Accepted: true}, nil
}

// QueryRetention 接收保留查询并执行保留判据（D129、D76）：save 回调侧在 KV 从
// HBM 逐出时携带会话编号、逐出块哈希清单与近层当前占用发起，服务按该会话再活跃
// 间隔的分布（D77）与请求携带的占用逐块执行保留判据，输出留近层、沉远层或丢弃
// 的处置指令与置信档（D76、D78），逐块条目与请求块序一致；保留决策调用失败或
// 超时逐块沉远层（D79）。输出沉远层的块哈希在响应返回之外经下发模块异步派发到
// 存储节点 SinkBlock 端点（D76），下发失败记日志不阻塞响应，下发模块未注入时
// 不下发。逐出的保留动作、层级与置信档记入驱逐事件表（D86），写入器未注入时
// 事件只打点不落盘，写失败打点不回错。会话缺失、块清单为空或占用越界按
// InvalidArgument 拒绝。
func (s *DecisionService) QueryRetention(ctx context.Context, req *api.RetentionQueryRequest) (*api.RetentionQueryResponse, error) {
	start := time.Now()
	if req.GetSession() == "" {
		s.rejectArg("retention query rejected", telemetry.Fields{
			Session: req.GetSession(),
			Reason:  "session is required",
		})
		return nil, status.Error(codes.InvalidArgument, "session is required")
	}
	if len(req.GetBlockKeys()) == 0 {
		s.rejectArg("retention query rejected", telemetry.Fields{
			Session: req.GetSession(),
			Reason:  "block_keys is required",
		})
		return nil, status.Error(codes.InvalidArgument, "block_keys is required")
	}
	usage := req.GetNearUsage()
	if usage < 0 || usage > 1 {
		s.rejectArg("retention query rejected", telemetry.Fields{
			Session: req.GetSession(),
			Reason:  "near_usage must be within 0 and 1",
		})
		return nil, status.Error(codes.InvalidArgument, "near_usage must be within 0 and 1")
	}
	resp := &api.RetentionQueryResponse{}
	// 逐块三段键校验（D312）：块标识只有 block_keys 一条来源，任一条缺段、格式
	// 非法按 InvalidArgument 拒绝。
	keys, err := validateBlockKeys(req.GetBlockKeys())
	if err != nil {
		s.rejectArg("retention query rejected", telemetry.Fields{
			Session: req.GetSession(),
			Reason:  status.Convert(err).Message(),
		})
		return nil, err
	}
	var sinkKeys []index.Key
	for _, key := range keys {
		d := s.ret.DecideWith(retention.Request{
			Session: req.GetSession(),
			Key:     key,
		}, usage)
		dir := directiveFromRetention(d)
		if dir.GetAction() == api.RetentionAction_RETENTION_ACTION_SINK_REMOTE {
			sinkKeys = append(sinkKeys, d.Key)
		}
		resp.Directives = append(resp.Directives, dir)
		s.emitRetentionEvent(d)
	}
	s.log.Info("retention query", telemetry.Fields{
		TraceID:    req.GetTraceId(),
		Session:    req.GetSession(),
		Entries:    int64(len(resp.GetDirectives())),
		DurationMs: time.Since(start).Milliseconds(),
		Result:     "ok",
	})
	// sink_remote 指令在响应返回之外触发下发（D76、D129）：沉远层块哈希经下发
	// 模块异步派发到存储节点 SinkBlock 端点，下发失败记日志不阻塞响应；下发
	// 模块未注入时不下发。
	s.sink.Dispatch(req.GetSession(), sinkKeys)
	return resp, nil
}

// directiveFromRetention 把保留决策输出转成处置指令（D129）：动作与置信档按枚举
// 映射，层位沿 D47 口径，丢弃输出不落层级记 unspecified。
func directiveFromRetention(d retention.Decision) *api.RetentionDirective {
	dir := &api.RetentionDirective{
		BlockKey:   d.Key.ToBlockKey(),
		Action:     actionFromRetention(d.Action),
		Confidence: confidenceFromRetention(d.Confidence),
	}
	switch d.Layer {
	case retention.LayerLocal:
		dir.Layer = storageapi.BlockLayer_BLOCK_LAYER_LOCAL
	case retention.LayerRemote:
		dir.Layer = storageapi.BlockLayer_BLOCK_LAYER_REMOTE
	}
	return dir
}

// actionFromRetention 把保留决策三态输出转成保留动作枚举（D129、D76）。
func actionFromRetention(a retention.Action) api.RetentionAction {
	switch a {
	case retention.ActionKeep:
		return api.RetentionAction_RETENTION_ACTION_KEEP_LOCAL
	case retention.ActionSink:
		return api.RetentionAction_RETENTION_ACTION_SINK_REMOTE
	case retention.ActionDrop:
		return api.RetentionAction_RETENTION_ACTION_DROP
	default:
		return api.RetentionAction_RETENTION_ACTION_UNSPECIFIED
	}
}

// confidenceFromRetention 把置信档三档转成置信档枚举（D129、D78）。
func confidenceFromRetention(c retention.Confidence) api.RetentionConfidence {
	switch c {
	case retention.ConfidenceLow:
		return api.RetentionConfidence_RETENTION_CONFIDENCE_LOW
	case retention.ConfidenceMid:
		return api.RetentionConfidence_RETENTION_CONFIDENCE_MID
	case retention.ConfidenceHigh:
		return api.RetentionConfidence_RETENTION_CONFIDENCE_HIGH
	default:
		return api.RetentionConfidence_RETENTION_CONFIDENCE_UNSPECIFIED
	}
}

// emitRetentionEvent 把逐出保留决策写入驱逐事件表（D86、D129）：写入器未注入时
// 事件只打点不落盘；写失败打点不回错，保留查询路径不受落盘结果影响。
func (s *DecisionService) emitRetentionEvent(d retention.Decision) {
	e := retention.Event{
		TimestampMs: triggerMs(),
		Kind:        retention.KindRetention,
		SessionID:   d.Session,
		LayoutID:    d.Key.LayoutID,
		PPRank:      d.Key.PPRank,
		DCPRank:     d.Key.DCPRank,
		TPRank:      d.Key.TPRank,
		BlockHash:   d.Key.BlockHash,
		Action:      d.Action.String(),
		Layer:       d.Layer,
		Confidence:  d.Confidence.String(),
	}
	var err error
	if s.retEvents != nil {
		err = s.retEvents.Append(e)
	}
	retention.Log(s.log, e, err)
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

// bypassRetrieve 旁路强制取回的块枚举（D125）：仲裁实现提供枚举出口时按既有
// 链路产出真实块列表；出口未提供或形态、索引判不可取回时返回 nil，由调用方
// 退回重算语义，不制造空块列表响应。
func bypassRetrieve(a Arbiter, ctx context.Context, req *api.DecisionQueryRequest) *api.DecisionQueryResponse {
	en, ok := a.(RetrieveEnumerator)
	if !ok {
		return nil
	}
	resp, listed := en.EnumerateRetrieve(ctx, req)
	if !listed {
		return nil
	}
	return resp
}

// fetchStatusLabel 把回填报文的成败枚举转成记录取值（D85）：未携带返回空串，
// 记录行成败字段写空值按旧口径（D85）。
func fetchStatusLabel(v api.FetchStatus) string {
	switch v {
	case api.FetchStatus_FETCH_STATUS_SUCCESS:
		return record.FetchStatusSuccess
	case api.FetchStatus_FETCH_STATUS_FAILED:
		return record.FetchStatusFailed
	default:
		return ""
	}
}

// pinSnapshotTTL 是会话快照条目自最后登记起的保留时长（D256）：超期无更新的
// 会话快照从表内清除。
const pinSnapshotTTL = 10 * time.Minute

// pinSnapshotCap 是快照会话数上限（D256）：超出时按最久未更新清理到上限内。
const pinSnapshotCap = 10000

// pinSnapshotSweepInterval 是快照清扫的触发间隔（D256）：登记路径按该间隔限频
// 发起异步清扫，避免逐请求遍历全表。
const pinSnapshotSweepInterval = time.Minute

// pinSnapshotEntry 是单会话快照：期望 pin 块集合与最后登记时刻（D256 的 TTL 与
// 上限清理按该时刻判定，差分登记每轮刷新）。集合成员为三段键（D312），不同布局
// 或分片的同块哈希互不可见。
type pinSnapshotEntry struct {
	blocks map[index.Key]struct{}
	seen   time.Time
}

// registerPins 按会话登记 pin 状态变更（D255、D296）。会话策略为 release 时
// 到达即解除：该会话快照的全部块记 Unpin 并删除快照条目，撤除随下一次心跳下发，
// 不等闲置清扫与节点侧 pin TTL；会话无快照时为空操作。会话策略为 pin 且动作是
// 取回时，本轮响应的同主机层命中块构成会话期望 pin 快照——连续前缀形态取逐块
// 列表，段级形态（D262-D264）按段范围与请求前缀链定位；快照与该会话上轮快照
// 差分——新增块登记 pin、退出块登记 release；快照表同步更新。缺省与 must_fetch
// 策略不产 pin 变更（D295、D126）。PinLedger 登记在独立执行体执行，不阻塞决策
// 响应路径。未注入账本或会话为空时不登记。
func (s *DecisionService) registerPins(req *api.DecisionQueryRequest, resp *api.DecisionQueryResponse) {
	if s.pins == nil || req.GetSession() == "" {
		return
	}
	session := req.GetSession()
	if req.GetSessionPolicy() == api.SessionPolicy_SESSION_POLICY_RELEASE {
		// release 立即解除（D296、R165）：快照读取与条目删除在同一临界区完成，
		// 撤除与打点在异步执行体执行；Unpin 对账本是幂等覆盖（D41），快照缺失
		// 时不产出撤除。
		s.pinMu.Lock()
		prev := s.pinSnapshots[session]
		delete(s.pinSnapshots, session)
		s.pinMu.Unlock()
		var keys []index.Key
		if prev != nil {
			for key := range prev.blocks {
				keys = append(keys, key)
			}
		}
		go func() {
			for _, key := range keys {
				s.pins.Unpin(key)
			}
			s.log.Info("pin session release", telemetry.Fields{
				Session: session,
				Entries: int64(len(keys)),
				Result:  "released",
			})
		}()
		return
	}
	if req.GetSessionPolicy() != api.SessionPolicy_SESSION_POLICY_PIN {
		return
	}
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		return
	}
	snapshot := make(map[index.Key]struct{})
	for _, lb := range resp.GetLayerBlocks() {
		if lb.GetLayer() != storageapi.BlockLayer_BLOCK_LAYER_LOCAL {
			continue
		}
		for _, e := range lb.GetBlocks() {
			key, reason := index.ParseKey(e.GetBlockKey())
			if reason != "" {
				continue
			}
			snapshot[key] = struct{}{}
		}
	}
	if len(resp.GetLayerBlocks()) == 0 {
		// 段级决策形态（D262-D264）：命中位图与段范围随请求携带时，响应按段
		// 输出动作与来源层，无逐块列表；取回段内块按请求三段键链与段范围定位，
		// 来源层 local 的取回段进快照（D255、D312）。
		for _, seg := range resp.GetSegments() {
			if seg.GetAction() != api.SegmentAction_SEGMENT_ACTION_RETRIEVE || seg.GetLayer() != "local" {
				continue
			}
			start, count := int(seg.GetStartBlock()), int(seg.GetBlockCount())
			if start < 0 || count <= 0 || start+count > len(req.GetBlockKeys()) {
				continue
			}
			for _, raw := range req.GetBlockKeys()[start : start+count] {
				key, reason := index.ParseKey(raw)
				if reason != "" {
					continue
				}
				snapshot[key] = struct{}{}
			}
		}
	}

	now := s.pinNow()
	s.pinMu.Lock()
	prev := s.pinSnapshots[session]
	var prevBlocks map[index.Key]struct{}
	if prev != nil {
		prevBlocks = prev.blocks
	}
	var added, removed []index.Key
	for key := range snapshot {
		if _, ok := prevBlocks[key]; !ok {
			added = append(added, key)
		}
	}
	for key := range prevBlocks {
		if _, ok := snapshot[key]; !ok {
			removed = append(removed, key)
		}
	}
	s.pinSnapshots[session] = &pinSnapshotEntry{blocks: snapshot, seen: now}
	// 清扫限频触发（D256）：距上次清扫超过间隔才在本次登记的异步路径发起清扫，
	// 判定与上次清扫时刻的更新在同一临界区完成，并发登记只触发一个清扫执行体。
	sweep := now.Sub(s.pinLastSweep) >= pinSnapshotSweepInterval
	if sweep {
		s.pinLastSweep = now
	}
	s.pinMu.Unlock()
	// 差分登记异步执行（D255）：登记不阻塞决策响应路径，pin 变更随下一次心跳
	// 响应下发（R25）。PinTtlS 取 0，节点按 pin_ttl_s 缺省口径给有效期。快照
	// 清扫同在异步路径执行（D256），不阻塞决策响应。
	go func() {
		for _, key := range added {
			s.pins.Pin(key, 0)
		}
		for _, key := range removed {
			s.pins.Unpin(key)
		}
		if sweep {
			s.sweepPinSnapshots()
		}
	}()
}

// sweepPinSnapshots 清理会话快照（D256）：最后登记超过 TTL 的条目删除；余量超
// 上限时按最后登记时刻从最旧删到上限内。由登记路径在异步执行体触发，不阻塞决策
// 响应；有清理产出时按清理动作打点。
func (s *DecisionService) sweepPinSnapshots() {
	now := s.pinNow()
	s.pinMu.Lock()
	expired := 0
	for session, e := range s.pinSnapshots {
		if now.Sub(e.seen) >= pinSnapshotTTL {
			delete(s.pinSnapshots, session)
			expired++
		}
	}
	capped := 0
	if len(s.pinSnapshots) > pinSnapshotCap {
		type seenEntry struct {
			session string
			seen    time.Time
		}
		all := make([]seenEntry, 0, len(s.pinSnapshots))
		for session, e := range s.pinSnapshots {
			all = append(all, seenEntry{session: session, seen: e.seen})
		}
		sort.Slice(all, func(i, j int) bool { return all[i].seen.Before(all[j].seen) })
		for i := 0; i < len(all)-pinSnapshotCap; i++ {
			delete(s.pinSnapshots, all[i].session)
			capped++
		}
	}
	s.pinMu.Unlock()
	if expired > 0 {
		s.log.Info("pin snapshot ttl sweep", telemetry.Fields{
			Entries: int64(expired),
			Reason:  "snapshot_ttl_expired",
			Result:  "cleared",
		})
	}
	if capped > 0 {
		s.log.Info("pin snapshot cap sweep", telemetry.Fields{
			Entries: int64(capped),
			Reason:  "snapshot_cap_lru",
			Result:  "cleared",
		})
	}
}

// missOnQuery 判 must_fetch 请求本次决策的承诺违约并落违约事件清单（D126）：
// 旁路注入重算与旁路取回枚举不可行退回重算同记 bypass 注入，表缺失退回覆盖
// 次之，形态不可取回第三；重算代价按命中段块数乘单块 token 数折算，档位记
// 当次决策档位读数；表版本取进入时快照版本（D187），与记录行同源。
func (s *DecisionService) missOnQuery(req *api.DecisionQueryRequest, resp *api.DecisionQueryResponse, bypass, bypassMissed bool, triggerMs int64, tableVersion string) {
	reason := ""
	switch {
	case bypass && req.GetForceAction() == api.ForceAction_FORCE_ACTION_RECOMPUTE:
		reason = promise.ReasonBypassInject
	case bypassMissed:
		reason = promise.ReasonBypassInject
	case s.fb != nil && s.fb.Fallbacked() &&
		resp.GetAction() == api.DecisionAction_DECISION_ACTION_RECOMPUTE &&
		s.tbl != nil && !s.tbl.Healthy():
		reason = promise.ReasonTableMissing
	case !bypass && resp.GetAction() == api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE:
		reason = promise.ReasonFormNotRetrievable
	}
	if reason == "" {
		return
	}
	gearBlocks, fullBlocks := s.lastGearReading(req, bypass)
	s.emitPromiseMissed(promise.Event{
		TimestampMs:     triggerMs,
		Kind:            promise.KindMissed,
		SessionID:       req.GetSession(),
		RequestID:       req.GetRequestId(),
		Promise:         promise.PromiseMustFetch,
		Reason:          reason,
		RecomputeTokens: int64(len(req.GetBlockKeys())) * s.tokensPerBlock,
		TableVersion:    tableVersion, // 进入时快照版本（D187），与记录行同源
		GearBlocks:      gearBlocks,
		FullBlocks:      fullBlocks,
	})
}

// missOnReport 判回填侧的承诺违约（D126）：取回结果成败为失败且决策记录行带
// must_fetch 即取回失败退回重算构成违约，原因按失败原因细分映射（D128）。会话
// 与表版本经记录行取回（D126），回填报文不携带副本标识，档位记零。
func (s *DecisionService) missOnReport(req *api.ReportCompletionRequest) {
	rec, ok := s.rec.Lookup(req.GetRequestId())
	if !ok || !rec.MustFetch {
		return
	}
	s.emitPromiseMissed(promise.Event{
		TimestampMs:  triggerMs(),
		Kind:         promise.KindMissed,
		SessionID:    rec.Session,
		RequestID:    req.GetRequestId(),
		Promise:      promise.PromiseMustFetch,
		Reason:       reportFailureReason(req.GetFetchFailureKind()),
		TableVersion: rec.TableVersion,
	})
}

// reportFailureReason 把回填报文的失败原因细分转成违约原因（D128）：期限错过
// 细分落期限错过；装配前置失败按 D126 既定口径归存储不可达（装配前置失败即取
// 回通路未建立、数据不可达），worker 回执失败的失败块来自传输链路取不到数据，
// 同归存储不可达；其他与未携带细分维持旧口径落存储不可达。
func reportFailureReason(k api.FetchFailureKind) string {
	if k == api.FetchFailureKind_FETCH_FAILURE_KIND_DEADLINE_MISSED {
		return promise.ReasonDeadlineMissed
	}
	return promise.ReasonStorageUnreachable
}

// lastGearReading 取违约事件的档位读数（D126）：正常路径取仲裁当次算账读数
// （D116），旁路无算术取请求副本标识对应槽的最新读数（D117），占位裁决未提供
// 读数出口时取槽，无槽副本按零值（D116 满额缺省由消费侧折算）。
func (s *DecisionService) lastGearReading(req *api.DecisionQueryRequest, bypass bool) (gearBlocks, fullBlocks int64) {
	if !bypass {
		if gs, ok := s.arbiter.(GearCostSource); ok {
			return gs.LastGear()
		}
	}
	r := s.gears.GearOf(req.GetReplicaId())
	return r.GearBlocks, r.FullBlocks
}

// emitPromiseMissed 把违约事件写入违约事件清单（D126）：写入器未注入时打点不
// 落盘；写失败打点不回错，决策与回填路径不受落盘结果影响。
func (s *DecisionService) emitPromiseMissed(e promise.Event) {
	var err error
	if s.promise != nil {
		err = s.promise.Append(e)
	}
	promise.Log(s.log, e, err)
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

// pathRowOf 取首组来源层对应的表行路径键作为记录行来源（D84、D183）：层位经
// 仲裁装配的路径行映射取键，混合多层记首组行，无块列表留空；仲裁实现未提供
// 映射（PathRowSource）时留空。
func pathRowOf(resp *api.DecisionQueryResponse, arb Arbiter) string {
	src, ok := arb.(PathRowSource)
	if !ok {
		return ""
	}
	for _, lb := range resp.GetLayerBlocks() {
		if key := src.PathRowOf(lb.GetLayer()); key != "" {
			return key
		}
	}
	return ""
}

// tableVersion 取决策请求进入时的表版本（D187）：表快照源注入时取当前快照版
// 本，快照引用与版本号同源（D186），本次决策的记录行与违约事件共用该值；未注
// 入时回落表状态来源（D84），两者皆无记录行表版本留空。
func (s *DecisionService) tableVersion() string {
	if s.cost != nil {
		return s.cost.Snapshot().Version
	}
	if s.tbl != nil {
		return s.tbl.Version()
	}
	return ""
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
// （D28）。聚合值零值表示无数据，期限算式按保守缺省计（D71、D88）。在途占用
// 比例经请求携带（inflight_bytes_per_ms，窗口聚合搬运速率，D100 窗口实测），
// 由仲裁侧按表行稳态带宽换算填进快照（D173），本函数不填；排队延迟与
// 在飞块数不随请求携带，由装配适配补齐。
func SnapshotFromRequest(req *api.DecisionQueryRequest) arbitrate.Snapshot {
	return arbitrate.Snapshot{
		QueueLength:      int(req.GetQueueLength()),
		AvgDecodeStepSec: float64(req.GetLastAvgStepMs()) / 1000,
		DecodeBatch:      int(req.GetLastDecodeBatch()),
		PrefillTokens:    int(req.GetLastPrefillTokens()),
	}
}

// FromArbitration 把仲裁输出转成决策查询响应（D68、D312）：来源层块列表按（层路径，来源节点）
// 分组，组内块序即前缀深度顺序，每块携带来源节点标识（D68）与三段键（D312），每块期限取同值
// （D71、D56、R54）。每个逻辑块一条块条目，条目按分片顺序携带全部来源分片的分片号、
// 来源节点与来源层（PDM2），同块各分片可落在不同节点，node_id 取首个分片的来源节点；
// 两笔账随响应携带（D84），决策记录行直取当次值；动作非取回时无块列表，原因随仲裁
// 输出透传（D68）。
func FromArbitration(d arbitrate.Decision) *api.DecisionQueryResponse {
	resp := &api.DecisionQueryResponse{
		Action:       actionFromArbitration(d.Action),
		Reason:       d.Reason,
		RetrieveSec:  d.RetrieveSec,  // 本次仲裁的取回账（D84），随响应携带
		RecomputeSec: d.RecomputeSec, // 本次仲裁的重算账（D84），随响应携带
	}
	if d.Action != arbitrate.ActionRetrieve {
		return resp
	}
	for _, group := range d.Layers {
		lb := &api.LayerBlocks{Layer: layerFromArbitration(group.Layer)}
		for _, placed := range group.Blocks {
			entry := &api.BlockEntry{
				BlockKey:   placed.Key.ToBlockKey(),
				DeadlineMs: d.DeadlineMs,
				NodeId:     group.Node,
			}
			for _, shard := range placed.Shards {
				entry.Shards = append(entry.Shards, &api.ShardPlacement{
					ShardId: &storageapi.ShardId{
						PpRank:  shard.Key.PPRank,
						DcpRank: shard.Key.DCPRank,
						TpRank:  shard.Key.TPRank,
					},
					NodeId: shard.Node,
					Layer:  layerFromArbitration(shard.Layer),
				})
			}
			lb.Blocks = append(lb.Blocks, entry)
		}
		resp.LayerBlocks = append(resp.LayerBlocks, lb)
	}
	return resp
}

// validateBlockKeys 校验逐块三段键（D312）：任一条缺段或格式非法即回 InvalidArgument，
// 不归一化；通过时返回按请求顺序排列的索引键，供下发与登记按位置对齐。
func validateBlockKeys(keys []*storageapi.BlockKey) ([]index.Key, error) {
	out := make([]index.Key, 0, len(keys))
	for _, raw := range keys {
		key, reason := index.ParseKey(raw)
		if reason != "" {
			return nil, status.Error(codes.InvalidArgument, reason)
		}
		out = append(out, key)
	}
	return out, nil
}

// shardIDKey 是分片号三元组的比较键，供布局分片集查重。
type shardIDKey struct {
	pp, dcp, tp uint32
}

// validateShards 校验请求携带的布局分片集（PDM2）：分片项不得缺失、分片号三元组
// 不得重复，顺序由调用方固定，本函数只校验不改写；空集表示单分片布局，按块键自带
// 分片处理。
func validateShards(shards []*storageapi.ShardId) error {
	seen := make(map[shardIDKey]struct{}, len(shards))
	for i, sh := range shards {
		if sh == nil {
			return status.Errorf(codes.InvalidArgument, "shards[%d] is required", i)
		}
		id := shardIDKey{pp: sh.GetPpRank(), dcp: sh.GetDcpRank(), tp: sh.GetTpRank()}
		if _, dup := seen[id]; dup {
			return status.Errorf(codes.InvalidArgument, "shards[%d] repeats a shard id", i)
		}
		seen[id] = struct{}{}
	}
	return nil
}

// blockKeysOf 把索引键链转成协议三段键链（D312）：块标识只回填三段键，供调用方
// 按三段键对齐响应条目。
func blockKeysOf(keys []index.Key) []*storageapi.BlockKey {
	out := make([]*storageapi.BlockKey, 0, len(keys))
	for _, key := range keys {
		out = append(out, key.ToBlockKey())
	}
	return out
}

// recomputeResponse 构造整批重算响应（D264）：携带段范围时按驻留位图过滤，
// 缺失段不出现在响应中，其余段动作置重算、期限为零、版本回显。位图为空或未
// 携带段范围时保持既有整请求重算响应。
func recomputeResponse(req *api.DecisionQueryRequest) *api.DecisionQueryResponse {
	resp := &api.DecisionQueryResponse{Action: api.DecisionAction_DECISION_ACTION_RECOMPUTE}
	if len(req.GetHitBitmap()) == 0 || len(req.GetSegments()) == 0 {
		return resp
	}
	for _, seg := range req.GetSegments() {
		if !segmentBitResident(req, seg) {
			continue
		}
		resp.Segments = append(resp.Segments, &api.SegmentDecision{
			StartBlock:    seg.GetStartBlock(),
			BlockCount:    seg.GetBlockCount(),
			Action:        api.SegmentAction_SEGMENT_ACTION_RECOMPUTE,
			BitmapVersion: req.GetBitmapVersion(),
		})
	}
	return resp
}

// forceRecomputeSegments 把退回覆盖后的段动作统一改为重算（D74、D264）：
// 时限或退回覆盖对整批判重算，段期限随动作清零，版本与来源层保留。
func forceRecomputeSegments(resp *api.DecisionQueryResponse) {
	for _, seg := range resp.GetSegments() {
		seg.Action = api.SegmentAction_SEGMENT_ACTION_RECOMPUTE
		seg.DeadlineMs = 0
	}
}

// segmentBitResident 判断请求段是否全部落在位图驻留范围内（D262）：位图为空
// 不移除段，由调用方保持既有连续口径；越出 bitmap_blocks 或任一位置位为 0
// 按缺失段处理。
func segmentBitResident(req *api.DecisionQueryRequest, seg *api.SegmentRange) bool {
	if seg.GetBlockCount() <= 0 {
		return false
	}
	for i := int64(0); i < seg.GetBlockCount(); i++ {
		blockNo := seg.GetStartBlock() + i
		if blockNo < 0 || blockNo >= req.GetBitmapBlocks() {
			return false
		}
		byteIndex := blockNo / 8
		if byteIndex >= int64(len(req.GetHitBitmap())) {
			return false
		}
		if req.GetHitBitmap()[byteIndex]&(1<<uint(blockNo%8)) == 0 {
			return false
		}
	}
	return true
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

// layerFromArbitration 把来源层路径转成块层位（D68）：同主机路径记近层，跨机路径
// 记远层——tcp-remote 与两条跨机 RDMA 行（rdma-hbm、rdma-pinned）都是跨机路径
// （D183）。
func layerFromArbitration(p arbitrate.Path) storageapi.BlockLayer {
	switch p {
	case arbitrate.PathDRAM, arbitrate.PathTCPLoopback, arbitrate.PathNVMeDirect, arbitrate.PathNVMeStaged:
		return storageapi.BlockLayer_BLOCK_LAYER_LOCAL
	case arbitrate.PathTCPRemote, arbitrate.PathRDMAHBM, arbitrate.PathRDMAPinned:
		return storageapi.BlockLayer_BLOCK_LAYER_REMOTE
	default:
		return storageapi.BlockLayer_BLOCK_LAYER_UNSPECIFIED
	}
}
