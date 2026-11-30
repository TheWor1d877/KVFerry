package server

import "sync"

// ProbeSlots 是探针偏差读数按传输路径分槽（D130）：每路径一槽存最新读数，后到
// 的消息覆盖同槽旧值；槽在服务重启后随进程内存归零，路径首条消息到达前无槽，
// 聚合按无偏差处理。零值安全：空槽组 Drifted 返回 false，判据自然跳过。
type ProbeSlots struct {
	mu    sync.Mutex
	slots map[string]probeReading
}

// probeReading 是单路径的探针偏差读数（D129）：越阈布尔、偏差读数与上报时刻。
type probeReading struct {
	drifted      bool
	deviationPct float64
	tsMs         int64
}

// NewProbeSlots 建立空探针偏差读数槽组（D130）：装配持有槽组，写入经决策查询
// 服务的 ReportProbeDrift，读取经探针偏差信号源注入退回状态机（D74）。
func NewProbeSlots() *ProbeSlots {
	return &ProbeSlots{slots: make(map[string]probeReading)}
}

// store 把读数更新到路径对应槽，最新值生效（D130）。
func (p *ProbeSlots) store(path string, drifted bool, deviationPct float64, tsMs int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.slots[path] = probeReading{drifted: drifted, deviationPct: deviationPct, tsMs: tsMs}
}

// Drifted 聚合各槽最新读数（D130）：实现 fallback.ProbeSource（D74），任一路径
// 最新读数越阈即报偏差（R86）；无槽或全部未越阈返回 false，未收到上报时判据
// 自然跳过。
func (p *ProbeSlots) Drifted() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, r := range p.slots {
		if r.drifted {
			return true
		}
	}
	return false
}
