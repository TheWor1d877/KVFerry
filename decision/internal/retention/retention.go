// Package retention 实现保留决策与会话间隔统计（D76、D77、D78、D79）。
//
// KV 从 HBM 逐出时 save 回调把块交给保留决策（D76）：决策按该会话再活跃间隔的
// 分布与近层当前占用输出留近层、沉远层或丢弃，输出下沉时按该输出触发存储节点的
// 下沉流程（D76）。间隔样本由决策服务按会话记录相邻两次请求的时间得到（D77），
// 间隔样本少于 3 个，或 P90 与 P10 之差超过 P50 的 2 倍，判分布不足，块沉远层
// （D77）。置信档取高、中、低三档，低档走保守动作，块沉远层且不升温；升温执行限
// 高档；中档走正常保留输出且不升温（D78）。保留决策调用失败或超时，块沉远层
// （D79）。逐出的保留动作、层级与置信档记入驱逐事件表（D86），写入方为记录链路。
package retention

import (
	"context"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/TheWor1d877/KVFerry/decision/internal/index"
)

// minSamples 是分布可用与高档判据的样本下限（D77、D78）。
const minSamples = 3

// Layer 取值沿用事件 layer 口径：近层 local，远层 remote（D47）。
const (
	LayerLocal  = "local"
	LayerRemote = "remote"
)

// IntervalStats 是一个会话再活跃间隔的分布读数（D77）：Samples 是累计的间隔样本
// 数，P50、P90、P10 是样本的分位数。
type IntervalStats struct {
	Samples int
	P50     time.Duration
	P90     time.Duration
	P10     time.Duration
}

// Insufficient 判分布不足（D77）：间隔样本少于 3 个，或 P90 与 P10 之差超过 P50
// 的 2 倍。
func (s IntervalStats) Insufficient() bool {
	return s.Samples < minSamples || s.P90-s.P10 > 2*s.P50
}

// Confidence 是置信档三档（D78）：低档走保守动作，块沉远层且不升温；升温执行限
// 高档；中档走正常保留输出且不升温。
type Confidence int

const (
	ConfidenceLow Confidence = iota + 1
	ConfidenceMid
	ConfidenceHigh
)

// String 返回日志字段 confidence 的取值（高、中、低）。
func (c Confidence) String() string {
	switch c {
	case ConfidenceLow:
		return "low"
	case ConfidenceMid:
		return "mid"
	case ConfidenceHigh:
		return "high"
	default:
		return "unknown"
	}
}

// classify 按分布读数定置信档（D78）：间隔样本少于 3 个，或 P90 与 P10 之差超过
// P50 的 2 倍为低档；样本足且 P90 与 P10 之差不超过 P50 为高档；其余为中档。
func classify(s IntervalStats) Confidence {
	switch {
	case s.Insufficient():
		return ConfidenceLow
	case s.P90-s.P10 <= s.P50:
		return ConfidenceHigh
	default:
		return ConfidenceMid
	}
}

// Action 是保留决策三态输出（D76）：留近层、沉远层或丢弃。
type Action int

const (
	ActionKeep Action = iota + 1 // 留近层
	ActionSink                   // 沉远层
	ActionDrop                   // 丢弃
)

// String 返回日志字段 action 的保留决策取值（留近层、沉远层、丢弃）。
func (a Action) String() string {
	switch a {
	case ActionKeep:
		return "keep_local"
	case ActionSink:
		return "sink_remote"
	case ActionDrop:
		return "drop"
	default:
		return "unknown"
	}
}

// Decision 是保留决策输出（D76）：动作、层级与置信档三项供驱逐事件表记账（D86），
// 写入方为记录链路；丢弃输出不落层级。块定位取三段键（布局，分片，块哈希），
// 保留与下沉判定不跨布局、不跨分片。
type Decision struct {
	Session    string
	Key        index.Key
	Action     Action
	Layer      string
	Confidence Confidence
}

// maxSamples 是单会话间隔样本的保留上限：超出后只留最近样本，长会话样本不无限增长。
const maxSamples = 1024

// Tracker 按会话编号累计相邻两次请求的到达间隔（D77）：请求到达即再活跃信号（D76）。
type Tracker struct {
	now  func() time.Time
	mu   sync.Mutex
	last map[string]time.Time
	// samples 按会话存间隔样本，尾部是最近样本。
	samples map[string][]time.Duration
}

// NewTracker 建立会话间隔统计（D77）：now 注入时钟，nil 时取真实时间。
func NewTracker(now func() time.Time) *Tracker {
	if now == nil {
		now = time.Now
	}
	return &Tracker{
		now:     now,
		last:    make(map[string]time.Time),
		samples: make(map[string][]time.Duration),
	}
}

// Observe 记一次请求到达（D77）：与该会话上一次到达时刻的差成一个间隔样本，
// 首次到达只登记时刻。
func (t *Tracker) Observe(session string) {
	at := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()
	if prev, ok := t.last[session]; ok {
		s := append(t.samples[session], at.Sub(prev))
		if len(s) > maxSamples {
			s = s[len(s)-maxSamples:]
		}
		t.samples[session] = s
	}
	t.last[session] = at
}

// Stats 返回该会话的间隔分布读数（D77）：无样本的会话返回零值。
func (t *Tracker) Stats(session string) IntervalStats {
	t.mu.Lock()
	s := append([]time.Duration(nil), t.samples[session]...)
	t.mu.Unlock()
	if len(s) == 0 {
		return IntervalStats{}
	}
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return IntervalStats{
		Samples: len(s),
		P50:     percentile(s, 0.5),
		P90:     percentile(s, 0.9),
		P10:     percentile(s, 0.1),
	}
}

// percentile 取升序样本的最近秩分位数：序号按向上取整的 1 基位置取值。
func percentile(sorted []time.Duration, p float64) time.Duration {
	idx := int(math.Ceil(p * float64(len(sorted))))
	if idx < 1 {
		idx = 1
	}
	if idx > len(sorted) {
		idx = len(sorted)
	}
	return sorted[idx-1]
}

// Request 是一次保留决策输入（D76）：会话编号与块三段键。
type Request struct {
	Session string
	Key     index.Key
}

// DecideFunc 是保留决策函数注入点（D76）：输入该会话间隔分布与近层当前占用
// （0 到 1 的比例），输出三态之一。返回错误判保留决策调用失败，块沉远层（D79）。
type DecideFunc func(ctx context.Context, req Request, stats IntervalStats, nearUsage float64) (Decision, error)

// SinkTrigger 是下沉触发注入点（D76）：决策输出沉远层时按该输出触发存储节点的
// 下沉流程。
type SinkTrigger func(decision Decision)

// DefaultPolicy 返回默认保留输出（D76、D77、D78、R60）：分布不足即低档，块沉远层
// （D77、D78 保守动作）；中高档在近层占用达到 nearLimit 时沉远层、未达留近层
// （D76）；丢弃丢掉可能再活跃的块，默认输出不产丢弃，三态通路经决策函数注入点可达
// （R60）。
func DefaultPolicy(nearLimit float64) DecideFunc {
	return func(_ context.Context, req Request, stats IntervalStats, nearUsage float64) (Decision, error) {
		tier := classify(stats)
		d := Decision{
			Session:    req.Session,
			Key:        req.Key,
			Confidence: tier,
		}
		if tier == ConfidenceLow || nearUsage >= nearLimit {
			d.Action = ActionSink
			d.Layer = LayerRemote
			return d, nil
		}
		d.Action = ActionKeep
		d.Layer = LayerLocal
		return d, nil
	}
}

// defaultTimeout 是保留决策调用的超时预算缺省值（D79）。
const defaultTimeout = 100 * time.Millisecond

// Options 是 Decider 构造选项。
type Options struct {
	// Tracker 是会话间隔统计（D77），nil 时内部建立。
	Tracker *Tracker
	// NearUsage 读近层当前占用（D76），nil 视为 0。
	NearUsage func() float64
	// Decide 是保留决策函数（D76），nil 时用 DefaultPolicy(1)。
	Decide DecideFunc
	// Timeout 是决策调用超时预算（D79），非正取缺省值。
	Timeout time.Duration
	// OnSink 是下沉触发注入点（D76），nil 时输出下沉不外发。
	OnSink SinkTrigger
}

// Decider 是保留决策入口（D76）：HBM 逐出时 save 回调触发。
type Decider struct {
	tracker   *Tracker
	nearUsage func() float64
	decide    DecideFunc
	timeout   time.Duration
	onSink    SinkTrigger
}

// NewDecider 建立保留决策入口（D76）。
func NewDecider(opts Options) *Decider {
	tracker := opts.Tracker
	if tracker == nil {
		tracker = NewTracker(nil)
	}
	decide := opts.Decide
	if decide == nil {
		decide = DefaultPolicy(1)
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	return &Decider{
		tracker:   tracker,
		nearUsage: opts.NearUsage,
		decide:    decide,
		timeout:   timeout,
		onSink:    opts.OnSink,
	}
}

// Tracker 返回决策入口持有的会话间隔统计（D77）：装配与调用方按它对齐样本源，
// 决策查询处理的样本累计与保留查询的分布读数共用同一实例（D129）。
func (d *Decider) Tracker() *Tracker {
	return d.tracker
}

// Decide 处理一次 HBM 逐出（D76）：按该会话间隔分布与近层占用调决策函数，输出
// 三态之一；调用失败或超预算时块沉远层（D79）；输出沉远层时按该输出触发存储节点
// 的下沉流程（D76）。
func (d *Decider) Decide(req Request) Decision {
	var usage float64
	if d.nearUsage != nil {
		usage = d.nearUsage()
	}
	return d.decideOnce(req, usage)
}

// DecideWith 处理一次 HBM 逐出并显式携带近层占用（D76、D129）：保留查询 rpc
// 的近层占用由调用方随请求携带，判据、超时与失败去向语义与 Decide 一致
// （D76、D79）。
func (d *Decider) DecideWith(req Request, usage float64) Decision {
	return d.decideOnce(req, usage)
}

// decideOnce 是保留决策的单一执行路径（D76）：超时预算内调决策函数，调用失败
// 或超时块沉远层（D79），输出沉远层时按该输出触发下沉流程（D76）。
func (d *Decider) decideOnce(req Request, usage float64) Decision {
	stats := d.tracker.Stats(req.Session)
	type outcome struct {
		decision Decision
		err      error
	}
	ch := make(chan outcome, 1)
	ctx, cancel := context.WithTimeout(context.Background(), d.timeout)
	defer cancel()
	go func() {
		decision, err := d.decide(ctx, req, stats, usage)
		ch <- outcome{decision, err}
	}()
	var res outcome
	select {
	case res = <-ch:
	case <-ctx.Done():
		res = outcome{err: ctx.Err()}
	}
	if res.err != nil {
		// 保留决策调用失败或超时，块沉远层，不丢弃（D79）；置信档取低档的保守动作
		// （D78）。
		res.decision = Decision{
			Session:    req.Session,
			Key:        req.Key,
			Action:     ActionSink,
			Layer:      LayerRemote,
			Confidence: ConfidenceLow,
		}
	}
	if res.decision.Action == ActionSink && d.onSink != nil {
		d.onSink(res.decision)
	}
	return res.decision
}
