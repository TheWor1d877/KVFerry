// Package fallback 实现退回状态机（D74、D75、D90）：代价表缺失或过期、主动
// 探针偏差连续三窗口、决策开销超 1% 闸门三类触发进退回窗口，窗口内决策一律
// 输出重算，恢复条件满足回正常；退回进入与恢复、测量异常均记入退回与降级
// 事件表（D86）。
//
// 边界（R53）：本包只管决策查询侧的退回窗口与输出覆盖，不含 save 路径代码；
// 退回窗口内 save 路径照常，存储层继续接收新块，由保留决策链路独立执行。
//
// 边界（R61）：状态机只改新决策输出，不持有、不撤回任何已下发的取回指令；
// 在飞请求按已下发指令与期限继续执行到期限或完成，完成照常放行。
package fallback

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
	"golang.org/x/sys/unix"
)

// 退回状态取值（9.1 打点表 from_state、to_state）。
const (
	StateNormal   = "normal"
	StateFallback = "fallback"
)

// 退回三类触发的原因取值（9.1 打点表 reason；D74、D75）。
const (
	ReasonTableVersion = "table_version" // 代价表缺失或过期，表版本校验失败（D74）
	ReasonProbeDrift   = "probe_drift"   // 主动探针偏差连续三窗口，触发重标定（D74）
	ReasonOverhead     = "overhead"      // 决策开销合计超 decode 步时间 1% 闸门（D75）
)

// 测量异常的原因取值（D90）。
const ReasonMeasurementAnomaly = "measurement_anomaly"

// 事件种类取值（D86）：退回进入、退回恢复、测量异常。
const (
	EventEnter              = "enter"
	EventRecover            = "recover"
	EventMeasurementAnomaly = "measurement_anomaly"
)

// 判据参数缺省值（D32、D90、D75）：次数、倍数与下限可调，经 Config 或环境变量覆盖。
const (
	DefaultDriftConsecutive   = 3   // 探针偏差连续窗口数缺省（D32 drift_trigger_consecutive）
	DefaultAnomalyConsecutive = 3   // 测量异常连续次数缺省（D90 overhead_anomaly_consecutive）
	DefaultAnomalyRatio       = 5   // 测量异常偏离倍数缺省（D90 overhead_anomaly_ratio）
	DefaultOverheadFloorMs    = 2.0 // 开销闸门绝对下限缺省毫秒（D75：decode 步长 30ms 时 1% 仅 0.3ms，低于整毫秒上报粒度）
)

// TableStatusSource 是代价表可用性信号源（D74）：表版本校验失败或表缺失时
// Healthy 返回 false，表版本更新恢复。生产装配由代价表装载链注入适配，本包
// 不直接依赖代价表包。
type TableStatusSource interface {
	// Healthy 报告当前代价表已装载且版本校验通过；判据为表版本不匹配或超出
	// 有效期（D74）。
	Healthy() bool
	// Version 返回当前表版本号，供决策记录行取值（D84）；无表返回空。
	Version() string
}

// ProbeSource 是主动探针偏差信号源（D74）：决策侧读探针状态判连续窗口偏差，
// 阈值口径归探针实现（D32 drift_threshold_pct 缺省 20%）。现阶段无现成探针
// 信号源（探针运行时与重标定链路归标定侧），经接口注入留接线口，未注入
// （nil）时跳过该触发判据。
type ProbeSource interface {
	// Drifted 返回当前窗口探针读数对表基准的偏差是否超过阈值（D32、D74）。
	Drifted() bool
}

// OverheadSource 是决策开销判定的基准与步时间来源（D75、D90）：T4 基准对应
// 代价表 T4 两键，decode 步时间对应 D88 钩子上报；两者现均无公开读取通路，
// 经接口注入留接线口，未注入（nil）时跳过开销判据。
type OverheadSource interface {
	// LookupBaselineMs 返回 T4 lookup_s 同口径基准毫秒值（D28、D90）。
	LookupBaselineMs() (float64, bool)
	// RPCBaselineMs 返回 T4 rpc_s 同口径基准毫秒值（D28、D90）。
	RPCBaselineMs() (float64, bool)
	// DecodeStepMs 返回当前 decode 步时间毫秒值（D71、D88）；无来源返回 false，
	// 开销判据无分母不可计算，跳过判定。
	DecodeStepMs() (float64, bool)
}

// Config 是状态机判据参数（D32、D74、D90、D75）：零值字段在 New 内取缺省值。
type Config struct {
	DriftConsecutive   int     // 探针偏差连续窗口数（D32 drift_trigger_consecutive）
	AnomalyConsecutive int     // 测量异常连续次数（D90 overhead_anomaly_consecutive）
	AnomalyRatio       float64 // 测量异常偏离倍数（D90 overhead_anomaly_ratio）
	OverheadFloorMs    float64 // 开销闸门绝对下限毫秒（D75 整毫秒上报粒度补偿，KVFERRY_OVERHEAD_FLOOR_MS）
}

// Option 注入 Machine 依赖。
type Option func(*Machine)

// WithTables 注入代价表可用性信号源（D74）。
func WithTables(t TableStatusSource) Option {
	return func(m *Machine) { m.tables = t }
}

// WithProbes 注入探针偏差信号源（D74），未注入时跳过该触发判据。
func WithProbes(p ProbeSource) Option {
	return func(m *Machine) { m.probes = p }
}

// WithOverhead 注入开销判定基准与步时间来源（D75、D90），未注入时跳过开销判据。
func WithOverhead(o OverheadSource) Option {
	return func(m *Machine) { m.overhead = o }
}

// WithEvents 注入退回与降级事件表写入器（D86），未注入时事件只打点不落盘。
func WithEvents(w EventWriter) Option {
	return func(m *Machine) { m.events = w }
}

// WithLog 注入日志器。
func WithLog(l *telemetry.Logger) Option {
	return func(m *Machine) { m.log = l }
}

// WithNowMs 注入单调毫秒读数（R54），测试注入固定值，缺省读进程内单调时钟。
func WithNowMs(f func() int64) Option {
	return func(m *Machine) { m.nowMs = f }
}

// WithMetrics 注入指标注册器（D166）：退回进入计数经它登记，reason 标签取触发
// 原因（D74），未注入时不计数，状态机行为不变。
func WithMetrics(m *telemetry.Metrics) Option {
	return func(machine *Machine) {
		machine.metrics = m
		machine.enterTotal = m.NewCounter("fallback_enter_total",
			"退回进入计数（D74），reason 标签取触发原因（docs/metrics.md）", "reason")
	}
}

// Machine 是退回状态机（D74）：状态在正常与退回之间迁移，三类触发判据每次
// 决策推进一次，恢复条件随判据回落即时判定，事件经注入的写入器进退回与降级
// 事件表（D86）。
type Machine struct {
	mu         sync.Mutex
	state      string
	enteredAt  int64  // 进入退回的单调毫秒（R54）
	lastReason string // 最近一次生效的触发原因，窗口内重算输出携带（D74）

	triggers map[string]bool // 当前生效的触发原因集合（D74 三类）

	driftStreak             int  // 探针偏差连续窗口计数（D74、D32）
	lookupStreak, rpcStreak int  // 实测开销连续偏离基准计数（D90）
	anomalyMode             bool // 测量异常降级：改用 T4 基准做开销判定（D90）

	tables   TableStatusSource
	probes   ProbeSource
	overhead OverheadSource
	events   EventWriter
	log      *telemetry.Logger
	nowMs    func() int64
	cfg      Config

	enterTotal *prometheus.CounterVec // 退回进入计数（D166），reason 标签
	metrics    *telemetry.Metrics     // 指标注册器（D166），计数登记来源
}

// New 建立退回状态机（D74），初始为正常态，判据参数零值取 D32、D90 缺省。
func New(cfg Config, opts ...Option) *Machine {
	m := &Machine{
		state:    StateNormal,
		triggers: map[string]bool{},
		log:      telemetry.New(),
		nowMs:    monotonicMs,
		cfg:      cfg,
	}
	if m.cfg.DriftConsecutive <= 0 {
		m.cfg.DriftConsecutive = DefaultDriftConsecutive // D32
	}
	if m.cfg.AnomalyConsecutive <= 0 {
		m.cfg.AnomalyConsecutive = DefaultAnomalyConsecutive // D90
	}
	if m.cfg.AnomalyRatio <= 0 {
		m.cfg.AnomalyRatio = DefaultAnomalyRatio // D90
	}
	if m.cfg.OverheadFloorMs <= 0 {
		m.cfg.OverheadFloorMs = DefaultOverheadFloorMs // D75
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// Evaluate 在每次决策时推进状态机（D74、D75、D90）：代价表可用性、探针偏差
// 窗口与开销判据依次判定，触发与恢复随之迁移，返回当前是否处于退回窗口。
// lookupMs 为本次决策自测耗时（D75 查表算术自测口径），reportedMs 为请求携带
// 的上一次回调耗时（D67，滞后一拍），两者是实测开销数据。
func (m *Machine) Evaluate(lookupMs, reportedMs float64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	touched := ""
	// 一、代价表可用性（D74）：表版本校验失败即触发，表版本更新恢复。
	if m.tables != nil {
		if m.tables.Healthy() {
			if m.clearTrigger(ReasonTableVersion) {
				touched = ReasonTableVersion
			}
		} else if m.setTrigger(ReasonTableVersion) {
			touched = ReasonTableVersion
		}
	}
	// 二、主动探针偏差（D74、D32）：连续窗口数达标进退回并触发重标定（重标定
	// 链路归标定侧），偏差回落视为窗口结束恢复。
	if m.probes != nil {
		if m.probes.Drifted() {
			m.driftStreak++
			if m.driftStreak >= m.cfg.DriftConsecutive && m.setTrigger(ReasonProbeDrift) {
				touched = ReasonProbeDrift
			}
		} else {
			m.driftStreak = 0
			if m.clearTrigger(ReasonProbeDrift) {
				touched = ReasonProbeDrift
			}
		}
	}
	// 三、决策开销（D75 主判定、D90 测量异常降级）。
	m.evaluateOverhead(lookupMs, reportedMs, &touched)

	if len(m.triggers) > 0 && m.state == StateNormal {
		m.enter(touched)
	} else if len(m.triggers) == 0 && m.state == StateFallback {
		m.recover(touched)
	}
	return m.state == StateFallback
}

// evaluateOverhead 推进开销判据（D75、D90）：先做测量健康检查，实测连续偏离
// T4 同口径基准超倍数阈值判测量异常，改用基准值做开销判定并记测量异常事件
// （D90）；实测回到基准倍数内回实测判定。主判定为两项合计对照 decode 步时间
// 的 1% 与绝对下限的较大者，越线触发退回，回落恢复（D75：下限是整毫秒上报
// 粒度的补偿，降级判定同用该下限）。
func (m *Machine) evaluateOverhead(lookupMs, reportedMs float64, touched *string) {
	if m.overhead == nil {
		return // 判定数据未接线（T4 公开通路与 D88 钩子装配前），跳过
	}
	stepMs, ok := m.overhead.DecodeStepMs()
	if !ok || stepMs <= 0 {
		return // 步时间无来源时判据无分母，跳过（D88 接线后生效）
	}
	baseLookup, lok := m.overhead.LookupBaselineMs()
	baseRPC, rok := m.overhead.RPCBaselineMs()
	if lok && baseLookup > 0 {
		if lookupMs > baseLookup*m.cfg.AnomalyRatio {
			m.lookupStreak++
			if m.lookupStreak >= m.cfg.AnomalyConsecutive && !m.anomalyMode {
				m.anomalyMode = true
				m.recordAnomaly(m.lookupStreak, lookupMs/baseLookup)
			}
		} else {
			m.lookupStreak = 0
		}
	}
	if rok && baseRPC > 0 {
		if reportedMs > baseRPC*m.cfg.AnomalyRatio {
			m.rpcStreak++
			if m.rpcStreak >= m.cfg.AnomalyConsecutive && !m.anomalyMode {
				m.anomalyMode = true
				m.recordAnomaly(m.rpcStreak, reportedMs/baseRPC)
			}
		} else {
			m.rpcStreak = 0
		}
	}
	// 测量恢复回实测判定（D90）：两路读数都回到基准倍数内。
	if m.anomalyMode && m.lookupStreak == 0 && m.rpcStreak == 0 {
		m.anomalyMode = false
	}
	if m.anomalyMode && lok && rok {
		// 降级判定：改用 T4 基准合计（D90）；基准不可得时保持实测。
		if !arbitrate.OverheadWithinLimit(baseLookup, baseRPC, stepMs, m.cfg.OverheadFloorMs) {
			if m.setTrigger(ReasonOverhead) {
				*touched = ReasonOverhead
			}
		} else if m.clearTrigger(ReasonOverhead) {
			*touched = ReasonOverhead
		}
		return
	}
	if !arbitrate.OverheadWithinLimit(lookupMs, reportedMs, stepMs, m.cfg.OverheadFloorMs) {
		if m.setTrigger(ReasonOverhead) {
			*touched = ReasonOverhead
		}
	} else if m.clearTrigger(ReasonOverhead) {
		*touched = ReasonOverhead
	}
}

// setTrigger 生效一个触发原因，新增时记为最近触发原因并返回 true。
func (m *Machine) setTrigger(reason string) bool {
	if m.triggers[reason] {
		return false
	}
	m.triggers[reason] = true
	m.lastReason = reason
	return true
}

// clearTrigger 清除一个触发原因，确有清除时返回 true。
func (m *Machine) clearTrigger(reason string) bool {
	if !m.triggers[reason] {
		return false
	}
	delete(m.triggers, reason)
	return true
}

// enter 进入退回窗口（D74）：记退回进入事件与 warn 打点（9.1 状态切换日志，
// 带状态前后值与原因），退回进入计数按触发原因累加（D166）。
func (m *Machine) enter(reason string) {
	m.state = StateFallback
	m.enteredAt = m.nowMs()
	if reason == "" {
		reason = m.lastReason
	}
	if m.enterTotal != nil {
		m.enterTotal.WithLabelValues(reason).Inc()
	}
	m.writeEvent(Event{
		TimestampMs: m.enteredAt,
		Kind:        EventEnter,
		Reason:      reason,
		FromState:   StateNormal,
		ToState:     StateFallback,
	})
	m.log.Warn("fallback enter", telemetry.Fields{
		Reason:    reason,
		FromState: StateNormal,
		ToState:   StateFallback,
		Result:    "ok",
	})
}

// recover 恢复正常态（D74 恢复条件）：记退回恢复事件与 info 打点，带窗口时长。
func (m *Machine) recover(reason string) {
	m.state = StateNormal
	now := m.nowMs()
	if reason == "" {
		reason = m.lastReason
	}
	m.writeEvent(Event{
		TimestampMs: now,
		Kind:        EventRecover,
		Reason:      reason,
		FromState:   StateFallback,
		ToState:     StateNormal,
		DurationMs:  now - m.enteredAt,
	})
	m.log.Info("fallback recover", telemetry.Fields{
		Reason:     reason,
		FromState:  StateFallback,
		ToState:    StateNormal,
		DurationMs: now - m.enteredAt,
		Result:     "ok",
	})
}

// recordAnomaly 记测量异常事件入退回与降级事件表（D90）：状态不变，带连续
// 次数与偏离倍数读数；同时触发重标定，重标定链路归标定侧，本包只记账。
func (m *Machine) recordAnomaly(consecutive int, ratio float64) {
	m.writeEvent(Event{
		TimestampMs: m.nowMs(),
		Kind:        EventMeasurementAnomaly,
		Reason:      ReasonMeasurementAnomaly,
		FromState:   m.state,
		ToState:     m.state,
		Consecutive: consecutive,
		Ratio:       ratio,
	})
}

// writeEvent 把事件写入退回与降级事件表（D86）：写入器未注入时打点不落盘；
// 写失败打点不回错，状态迁移不受落盘结果影响。
func (m *Machine) writeEvent(e Event) {
	if m.events == nil {
		return
	}
	if err := m.events.Append(e); err != nil {
		m.log.Warn("fallback event write", telemetry.Fields{Result: "error"})
	}
}

// State 返回当前状态取值（9.1 打点表 from_state、to_state 口径）。
func (m *Machine) State() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state
}

// Fallbacked 报告当前是否处于退回窗口（D74）。
func (m *Machine) Fallbacked() bool {
	return m.State() == StateFallback
}

// Override 把仲裁结果经退回状态机仲裁（D74）：退回窗口内一律覆盖为重算并填
// 当前触发原因，块列表随重算清空（D68）；命中块数与两笔账随原响应透传（D67、
// D84），决策记录行仍记当次仲裁的账；窗口外透传原响应。构造新响应不改写
// 原对象：已下发的取回指令继续执行到期限或完成，状态机不撤回在飞（R61）。
func (m *Machine) Override(resp *api.DecisionQueryResponse) *api.DecisionQueryResponse {
	if resp == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state != StateFallback {
		return resp
	}
	return &api.DecisionQueryResponse{
		Action:       api.DecisionAction_DECISION_ACTION_RECOMPUTE,
		Reason:       m.lastReason,
		HitDepth:     resp.GetHitDepth(),
		RetrieveSec:  resp.GetRetrieveSec(),
		RecomputeSec: resp.GetRecomputeSec(),
	}
}

// monotonicMs 返回进程内单调时钟毫秒（R54）：基准为 CLOCK_MONOTONIC，与块期限
// 读数同源（D56），避免墙钟跳变；读失败时按墙钟毫秒兜底，正常路径不发生。
func monotonicMs() int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		return time.Now().UnixMilli()
	}
	return ts.Sec*1000 + ts.Nsec/1e6
}
