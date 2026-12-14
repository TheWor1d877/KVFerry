// Package warmup 实现升温决策、预算与落空（D80、D81、D82、D83、D86、D103、D104、D105）。
//
// 升温判断嵌在该会话请求的决策查询处理内（R59）：请求到达即再活跃信号，收益达标时
// 输出升温指令随决策响应下发（D68）。升温只搬远端块到同主机 NVMe 近层，不直达 HBM
// （R57、D65）。组级开关 warmup_enabled 缺省 true（D80），带宽预算 warmup_bandwidth_mbps
// 缺省取路径上限的 10%，按秒级滑动窗口控制，预算用尽即停本窗口升温指令（D82）。落空
// 判据触发中止搬运，已搬块留近层（D83），升温事件按 D86 记账。
package warmup

import (
	"sort"
	"sync"
	"time"

	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/decision/internal/retention"
	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
)

// LayerRemote 是升温判定的层位口径（R57）：只判登记在远层的命中块。
const LayerRemote = "remote"

// 落空判据取值（D83）：超 P50 间隔 3 倍仍无请求到达，或命中深度低于升温时记录深度
// 的 50%；取值随升温中止事件的 reason 落升温事件表（D86）。
const (
	ReasonNoReactivate = "no_reactivate"
	ReasonLowDepth     = "low_depth"
)

// EventKind 区分升温事件的两类记账时点（D86）。
type EventKind string

// 升温事件的两类记账时点（D86）：指令下发与落空中止各记一条。
const (
	EventDispatch EventKind = "dispatch"
	EventAbort    EventKind = "abort"
)

// Event 是升温事件（D86）：搬回字节、耗时、浪费字节与误判标记随会话与落空原因
// 落升温事件表，写入方经 Sink 注入，未注入时只打日志不外发。
type Event struct {
	Session       string
	Kind          EventKind
	BlockCount    int64
	RestoredBytes int64  // 搬回字节（D86、D127），下发时记计划字节；与 bench 侧 warmup.jsonl 行字段 restored_bytes 定名统一（D127，D86 同一口径）
	DurationMs    int64  // 耗时（D86），下发时记搬运估计耗时，中止时记下发到中止的时长
	WastedBytes   int64  // 浪费字节（D86），中止时记计划字节
	Misjudged     bool   // 误判标记（D86），落空中止置 true
	Reason        string // 落空判据取值（D83），非中止事件为空
}

// Instruction 是升温指令（D103、D65）：按来源节点拆条（D56），限速值随指令携带（D66）。
// 块清单按三段键（布局，分片，块哈希）给出，与决策查询请求的块键同序同值。
type Instruction struct {
	SourceNode    string
	Keys          []index.Key
	RateLimitMbps int64
}

// RemoteBlock 是一个待升温的远端块：三段键与远端块服务节点（D65）。
type RemoteBlock struct {
	Key  index.Key
	Node string
}

// Input 是一次升温判定的输入（R59）：块列表只收该会话登记在远层的命中块（R57），
// 块序即前缀深度序；HitDepth 是升温时记录的命中深度（D83）。
type Input struct {
	Session  string
	HitDepth int64
	Blocks   []RemoteBlock
}

// GroupConfig 是一个组的升温配置（D104）：Enabled 是组级开关 warmup_enabled（D80，
// 缺省 true）；BandwidthMbps 是组级预算 warmup_bandwidth_mbps（D82），非正值表示
// 未配置，按路径上限的 10% 缺省。
type GroupConfig struct {
	Enabled       bool
	BandwidthMbps int64
}

// CostSource 是收益算式的取回耗时查询注入点（D81）：收益里的远层取回耗时按装配
// 期 transfer_path 行取值（R117），搬运耗时按升温所走 TCP 路径的整批取回耗时取
// 值（D105、R117），两处取值分离；近层取回耗时按同主机行。ok 为 false 表示缺行
// （D92），对应耗时缺失不升温。
type CostSource interface {
	// RemoteFetchSec 返回收益算式的远层取回耗时（D81），按 transfer_path 行（R117）。
	RemoteFetchSec(totalBytes int64) (sec float64, ok bool)
	// LocalFetchSec 返回收益算式的近层取回耗时（D81）。
	LocalFetchSec(totalBytes int64) (sec float64, ok bool)
	// MoveFetchSec 返回升温搬运所走 TCP 路径的整批取回耗时（D105），概率折算
	// （D105）与一半判据（D81）都按它取值（R117）。
	MoveFetchSec(totalBytes int64) (sec float64, ok bool)
}

// Options 是 Decider 构造选项。
type Options struct {
	// Now 注入时钟，nil 时取真实时间。
	Now func() time.Time
	// GroupOf 关联请求 session 的组别（D104），nil 时组别按空串取缺省配置。
	GroupOf func(session string) string
	// GroupConfigOf 装载组级升温配置（D80、D82、R56），nil 时按缺省配置判（D104）。
	GroupConfigOf func(group string) GroupConfig
	// StatsOf 读该会话间隔分布（D77、D78），retention.Tracker 产物经接口注入；
	// nil 时返回零值读数（分布不足，置信档低档，不升温）。
	StatsOf func(session string) retention.IntervalStats
	// Costs 是收益算式的取回耗时查询（D81），nil 时不升温。
	Costs CostSource
	// PathLimitMbps 读当前路径上限 Mbps（D82 缺省 10% 的基准），nil 或非正值时
	// 未配置带宽的组不升温（D104）。
	PathLimitMbps func() int64
	// BlockBytes 是单块字节（装置口径），搬运耗时与预算记账按块数乘单块字节计。
	BlockBytes int64
	// Sink 是升温事件写入方注入口（D86），nil 时事件只打日志不外发。
	Sink func(Event)
	// Log 注入日志器，nil 时用默认。
	Log *telemetry.Logger
}

// pending 是一次进行中的升温任务（D83）：下发时刻、记录深度与计划字节供落空判定。
type pending struct {
	depth  int64
	blocks int64
	bytes  int64
	moveMs int64
	at     time.Time
	p50    time.Duration
}

// Decider 是升温决策入口（R59）：决策查询处理内按会话判升温，登记进行中任务并在
// 后续请求到达时按落空判据清账（D83）。
type Decider struct {
	now        func() time.Time
	groupOf    func(session string) string
	groupCfg   func(group string) GroupConfig
	statsOf    func(session string) retention.IntervalStats
	costs      CostSource
	pathLimit  func() int64
	blockBytes int64
	sink       func(Event)
	log        *telemetry.Logger

	mu      sync.Mutex
	pending map[string]pending
	budgets map[string]*Budget
}

// NewDecider 建立升温决策入口（R59）。
func NewDecider(opts Options) *Decider {
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	statsOf := opts.StatsOf
	if statsOf == nil {
		statsOf = func(string) retention.IntervalStats { return retention.IntervalStats{} }
	}
	log := opts.Log
	if log == nil {
		log = telemetry.New()
	}
	return &Decider{
		now:        now,
		groupOf:    opts.GroupOf,
		groupCfg:   opts.GroupConfigOf,
		statsOf:    statsOf,
		costs:      opts.Costs,
		pathLimit:  opts.PathLimitMbps,
		blockBytes: opts.BlockBytes,
		sink:       opts.Sink,
		log:        log,
		pending:    make(map[string]pending),
		budgets:    make(map[string]*Budget),
	}
}

// Judge 判该会话请求到达的升温搬运（R59）：请求到达即再活跃信号。先按落空判据清该
// 会话进行中的升温任务（D83），条件全满足时按来源节点拆条输出指令（D103、D56）并
// 登记进行中任务；任一条件不满足输出空（D68 的升温指令有则携带无则空）。
func (d *Decider) Judge(in Input) []Instruction {
	now := d.now()
	d.settle(in.Session, in.HitDepth, now)
	if len(in.Blocks) == 0 || in.HitDepth <= 0 {
		return nil
	}
	stats := d.statsOf(in.Session)
	if !confidenceHigh(stats) { // D78：升温执行限高档
		return nil
	}
	group := ""
	if d.groupOf != nil {
		group = d.groupOf(in.Session)
	}
	cfg := defaultGroupConfig()
	if d.groupCfg != nil {
		cfg = d.groupCfg(group)
	}
	if !cfg.Enabled { // D80：关闭时整组不升温
		return nil
	}
	if d.costs == nil {
		return nil
	}
	totalBytes := int64(len(in.Blocks)) * d.blockBytes
	if totalBytes <= 0 {
		return nil
	}
	remoteSec, ok := d.costs.RemoteFetchSec(totalBytes)
	if !ok {
		return nil // 远层耗时缺行（D92），收益无从算起
	}
	localSec, ok := d.costs.LocalFetchSec(totalBytes)
	if !ok {
		return nil
	}
	moveSec, ok := d.costs.MoveFetchSec(totalBytes)
	if !ok {
		return nil // 搬运耗时缺行（D92），不升温
	}
	// 收益按 D81 算式，再活跃概率按 D105 口径；收益里的远层取回耗时按 transfer_path
	// 行取值，搬运耗时按升温所走 TCP 路径行取值，两处取值分离（R117）。
	moveMs := int64(moveSec * 1000)
	gain := (remoteSec - localSec) * reactiveProb(stats.P50, moveSec)
	if !(gain > moveSec/2) { // D81：收益大于本次搬运耗时的一半才搬
		return nil
	}
	budgetMbps := d.budgetMbps(cfg) // D82：显式配置优先，未配置按路径上限 10%（D104）
	if budgetMbps <= 0 {
		return nil
	}
	budget := d.budgetFor(group, budgetMbps)
	ins := make([]Instruction, 0, 2)
	issued := 0
	var issuedBytes int64
	byNode := groupByNode(in.Blocks)
	nodes := make([]string, 0, len(byNode))
	for node := range byNode {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	for _, node := range nodes {
		bytes := int64(len(byNode[node])) * d.blockBytes
		if !budget.TryTake(bytes) { // D82：预算用尽即停止搬运
			break
		}
		ins = append(ins, Instruction{SourceNode: node, Keys: byNode[node], RateLimitMbps: budgetMbps})
		issued++
		issuedBytes += bytes
	}
	if issued == 0 {
		return nil
	}
	d.register(in.Session, pending{
		depth:  in.HitDepth,
		blocks: int64(issued),
		bytes:  issuedBytes,
		moveMs: moveMs,
		at:     now,
		p50:    stats.P50,
	})
	d.emit(Event{
		Session:       in.Session,
		Kind:          EventDispatch,
		BlockCount:    int64(issued),
		RestoredBytes: issuedBytes,
		DurationMs:    moveMs,
	})
	d.log.Info("warmup dispatch", telemetry.Fields{
		Session:    in.Session,
		Entries:    int64(issued),
		DurationMs: moveMs,
		Result:     "ok",
	})
	return ins
}

// settle 按落空判据清该会话进行中的升温任务（D83）：超 P50 间隔 3 倍仍无请求到达，
// 或本次命中深度低于升温时记录深度的 50%，中止搬运、已搬块留近层并记中止事件
// （D83、D86）；未落空时升温兑现，任务终结。
func (d *Decider) settle(session string, hitDepth int64, now time.Time) {
	d.mu.Lock()
	p, ok := d.pending[session]
	if ok {
		delete(d.pending, session)
	}
	d.mu.Unlock()
	if !ok {
		return
	}
	reason := ""
	if p.p50 > 0 && now.Sub(p.at) > 3*p.p50 {
		reason = ReasonNoReactivate // D83：间隔判据
	} else if hitDepth*2 < p.depth {
		reason = ReasonLowDepth // D83：深度判据
	}
	if reason == "" {
		return
	}
	d.emit(Event{
		Session:       session,
		Kind:          EventAbort,
		BlockCount:    p.blocks,
		RestoredBytes: p.bytes,
		DurationMs:    now.Sub(p.at).Milliseconds(),
		WastedBytes:   p.bytes,
		Misjudged:     true,
		Reason:        reason,
	})
	d.log.Warn("warmup abort", telemetry.Fields{
		Session:     session,
		Reason:      reason,
		WastedBytes: p.bytes,
		Result:      "ok",
	})
}

// register 登记进行中的升温任务（D83），同会话新任务覆盖旧任务。
func (d *Decider) register(session string, p pending) {
	d.mu.Lock()
	d.pending[session] = p
	d.mu.Unlock()
}

// budgetFor 取该组预算的滑动窗口（D82）：按组各持一窗，锁内懒创建。
func (d *Decider) budgetFor(group string, limitMbps int64) *Budget {
	d.mu.Lock()
	defer d.mu.Unlock()
	b, ok := d.budgets[group]
	if !ok {
		b = &Budget{now: d.now}
		d.budgets[group] = b
	}
	b.setLimit(limitMbps)
	return b
}

// budgetMbps 取该组预算 Mbps（D82、D104）：显式配置优先，未配置按路径上限的 10%；
// 路径上限不可得时返回非正值，不升温（D104）。
func (d *Decider) budgetMbps(cfg GroupConfig) int64 {
	if cfg.BandwidthMbps > 0 {
		return cfg.BandwidthMbps
	}
	if d.pathLimit == nil {
		return 0
	}
	limit := d.pathLimit()
	if limit <= 0 {
		return 0
	}
	return limit / 10
}

// defaultGroupConfig 是未装载到组级配置时的缺省（D104）：开关缺省 true（D80），
// 带宽未配置按路径上限 10% 口径在判定时折算（D82）。
func defaultGroupConfig() GroupConfig {
	return GroupConfig{Enabled: true}
}

// emit 记一条升温事件（D86）：写入方注入时外发，未注入时只打日志不落表。
func (d *Decider) emit(ev Event) {
	if d.sink != nil {
		d.sink(ev)
	}
}

// groupByNode 按来源节点归并待升温块（D56、D103）：组内保持前缀深度顺序，
// 块以三段键携带，同哈希不同布局或分片的块互不混排。
func groupByNode(blocks []RemoteBlock) map[string][]index.Key {
	m := make(map[string][]index.Key)
	for _, b := range blocks {
		m[b.Node] = append(m[b.Node], b.Key)
	}
	return m
}

// confidenceHigh 判置信档为高（D78）：样本足且 P90 与 P10 之差不超过 P50 为高档，
// 分布不足为低档，其余为中档；升温执行限高档。
func confidenceHigh(s retention.IntervalStats) bool {
	if s.Insufficient() {
		return false
	}
	return s.P90-s.P10 <= s.P50
}

// reactiveProb 按 D105 口径算再活跃概率（D81）：P50 间隔与搬运耗时之比封顶 1，
// P50 读数缺失或搬运耗时不正取零。
func reactiveProb(p50 time.Duration, moveSec float64) float64 {
	if moveSec <= 0 || p50 <= 0 {
		return 0
	}
	p := float64(p50) / (moveSec * float64(time.Second))
	if p > 1 {
		return 1
	}
	return p
}
