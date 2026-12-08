// Package passive 实现被动统计聚合器的决策侧样本登记通路（D34、D167）：聚合
// 器嵌决策进程（9.1），样本登记挂在决策链路上，决策查询处理完成后登记决策查
// 询间隔样本。登记入口与 calibrate/passive.py 的 PassiveAggregator.record 入口
// 约定一致：聚合器随服务启动按配置装载（D167），逐样本 Record 登记；内置窗口
// 聚合器按 D34 窗口纪律聚合样本并打点，T2 漂移判定与重标定链路归装置侧聚合器
// （calibrate/passive.py，装置侧待接），装置侧实现经 Aggregator 接口替换注入。
//
// 边界：登记与聚合只读不改业务状态，登记入口未注入（nil）时样本不登记，现有
// 行为不变（D167 配置缺省关闭口径）。
package passive

import (
	"sync"
	"time"

	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
)

// Sample 是决策查询间隔样本（D167）：会话编号标识样本归属，间隔秒值是相邻两
// 次决策查询处理完成时刻的差，与 D77 间隔样本同为相邻请求间隔口径（时点取处
// 理完成）。
type Sample struct {
	Session     string  // 会话编号
	IntervalSec float64 // 相邻两次决策查询处理完成的间隔，秒
}

// Aggregator 是被动统计聚合器的样本登记入口（D34、D167）：与 calibrate/passive.py
// 的 PassiveAggregator.record 入口约定一致，聚合器嵌决策进程、逐样本登记；装置
// 侧聚合器实现经本接口注入替换内置窗口聚合器。
type Aggregator interface {
	Record(sample Sample)
}

// Meter 测量相邻两次登记的间隔（D167）：按会话记上次登记时刻，首次登记只记
// 时刻不产样本，与决策查询处理完成点配对使用。
type Meter struct {
	mu   sync.Mutex
	last map[string]time.Time
	now  func() time.Time
}

// NewMeter 建立间隔测量器（D167）：now 注入时钟，nil 时取真实时间。
func NewMeter(now func() time.Time) *Meter {
	if now == nil {
		now = time.Now
	}
	return &Meter{last: make(map[string]time.Time), now: now}
}

// Observe 记一次处理完成并取间隔样本（D167）：该会话上次登记时刻与本次的差
// 成样本，秒域对齐 passive.py 样本的段耗时秒域；首次登记只记时刻返回 false。
func (m *Meter) Observe(session string) (Sample, bool) {
	at := m.now()
	m.mu.Lock()
	defer m.mu.Unlock()
	prev, ok := m.last[session]
	m.last[session] = at
	if !ok {
		return Sample{}, false
	}
	return Sample{Session: session, IntervalSec: at.Sub(prev).Seconds()}, true
}

// WindowConfig 是内置窗口聚合器的窗口纪律参数（D34、D32）：键值与 calibrate
// 配置同源，服务启动时按表库配置装载（D167）。
type WindowConfig struct {
	SampleMin    int // 窗口样本下限（D32 drift_sample_min）
	WindowMinSec int // 窗口开窗下限秒（D32 drift_window_min_s）
	WindowMaxSec int // 窗口上限秒（D32 drift_window_max_s）
}

// WindowAggregator 是内置窗口聚合器（D34、D167）：按 D34 窗口纪律聚合决策查
// 询间隔样本，窗口开满下限时长且样本凑齐时关窗打聚合读数，到上限仍不足样本
// 时整池丢弃重开新窗（样本不滚入、不产出读数）；T2 漂移判定与重标定链路归装
// 置侧聚合器（装置侧待接），本实现只承担样本登记与窗口纪律。
type WindowAggregator struct {
	cfg         WindowConfig
	log         *telemetry.Logger
	now         func() time.Time
	mu          sync.Mutex
	windowStart time.Time
	samples     []Sample
}

// NewWindowAggregator 建立内置窗口聚合器（D167）：cfg 参数取 D32 六键中的窗
// 口三项，非正值按 1 样本与立即关窗下限兜底，避免零值配置把窗口焊死。
func NewWindowAggregator(cfg WindowConfig, log *telemetry.Logger) *WindowAggregator {
	if cfg.SampleMin <= 0 {
		cfg.SampleMin = 1
	}
	if cfg.WindowMinSec <= 0 {
		cfg.WindowMinSec = 1
	}
	if cfg.WindowMaxSec <= 0 {
		cfg.WindowMaxSec = cfg.WindowMinSec
	}
	return &WindowAggregator{cfg: cfg, log: log, now: time.Now}
}

// Record 登记一个间隔样本（D34、D167）：样本进当前窗口，窗口纪律与 passive.py
// 的 record 一致——开满下限时长且样本凑齐即聚合关窗（样本不滚入下一窗口），
// 到上限仍不足样本时整池丢弃重开新窗（不产出读数）。
func (a *WindowAggregator) Record(sample Sample) {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.now()
	if len(a.samples) == 0 {
		a.windowStart = now // 首个有效样本到达时开窗（D34）
	}
	a.samples = append(a.samples, sample)
	elapsed := now.Sub(a.windowStart).Seconds()
	switch {
	case len(a.samples) >= a.cfg.SampleMin && elapsed >= float64(a.cfg.WindowMinSec):
		a.closeWindow()
	case elapsed >= float64(a.cfg.WindowMaxSec):
		// 窗口到上限仍不足样本：整池丢弃、重开新窗从零计样本（D34）。
		a.samples = a.samples[:0]
	}
}

// closeWindow 关窗打聚合读数（D34）：聚合值为窗口样本间隔均值（毫秒），样本
// 数与均值随行输出，关窗后样本池清空、下一窗从零计样本。
func (a *WindowAggregator) closeWindow() {
	total := 0.0
	for _, s := range a.samples {
		total += s.IntervalSec
	}
	avgMs := total / float64(len(a.samples)) * 1000
	a.log.Info("passive window", telemetry.Fields{
		Entries:    int64(len(a.samples)),
		DurationMs: int64(avgMs),
		Result:     "ok",
	})
	a.samples = a.samples[:0]
}
