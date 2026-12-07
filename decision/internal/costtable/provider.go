package costtable

import (
	"sync"

	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
)

// 接口对齐（arbitrate.Tables）：Provider 作为仲裁侧表值入口注入算术器（D186）。
var _ arbitrate.Tables = (*Provider)(nil)

// EventTableSwitch 是表版本切换事件在退回与降级事件表的 kind 取值（D188）。
const EventTableSwitch = "table_switch"

// Snapshot 是 Provider 当前表的一份原子读数（D186）：表引用与版本号在同一次加
// 锁区间取出（D187），一次决策的算术查表与记录行表版本消费同一快照。
type Snapshot struct {
	Tables  *Tables // 当前表引用，装载后只读；漂移期间维持最近成功装载的引用（D132）
	Version string  // 与 Tables 同一次读取的版本号（D187）
}

// SwapEvent 是表版本切换事件（D188）：重读执行体经 Provider 换引用成功时产生，
// 含切换前与切换后版本号与切换时刻。
type SwapEvent struct {
	TimestampMs int64  `json:"timestamp_ms"` // 切换时刻，单调毫秒（R54）
	FromVersion string `json:"from_version"` // 切换前版本号（D188）
	ToVersion   string `json:"to_version"`   // 切换后版本号（D188）
}

// SwapEventWriter 是切换事件写入器（D188）：切换事件落退回与降级事件表（D124
// 路径注入），未注入时事件只打点不落盘。
type SwapEventWriter interface {
	AppendSwap(e SwapEvent) error
}

// Provider 是决策进程内代价表的单一持有者（D186、R120）：仲裁、升温 Costs 与
// 开销基准三处经同一 Provider 读表；换引用由重读执行体单点写入，Provider 不设
// 其他写路径；进行中的决策持有进入时的表引用，装载后只读，不受换引用影响
// （D187）。
type Provider struct {
	mu     sync.RWMutex
	tables *Tables
}

// NewProvider 以启动装载结果建立 Provider（D186）：tables 为启动装载链（D30、
// D36）产出，后续换引用仅由重读执行体写入。
func NewProvider(tables *Tables) *Provider {
	return &Provider{tables: tables}
}

// Snapshot 原子读当前快照（D186）：表引用与版本号同源（D187），无表时返回零值
// 读数。
func (p *Provider) Snapshot() Snapshot {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.tables == nil {
		return Snapshot{}
	}
	return Snapshot{Tables: p.tables, Version: p.tables.Version}
}

// Version 返回与快照同源的版本号（D187）：与 Snapshot 读同一互斥保护区，无表
// 时返回空串。
func (p *Provider) Version() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.tables == nil {
		return ""
	}
	return p.tables.Version
}

// setTables 换引用（D186）：仅重读执行体在装载成功沿调用，换引用后下一条决策
// 按新表算。
func (p *Provider) setTables(t *Tables) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tables = t
}

// current 在读锁内取当前表引用（D186）。
func (p *Provider) current() *Tables {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.tables
}

// FetchPath 返回当前表的 T1 路径行（D27）；无表或未标定路径返回 false 作缺行
// 信号（D92）。
func (p *Provider) FetchPath(path arbitrate.Path) (bandwidthBytesPerSec, fixedOverheadSec float64, ok bool) {
	if t := p.current(); t != nil {
		return t.FetchPath(path)
	}
	return 0, 0, false
}

// FetchMinBlock 返回当前表 T1 路径行的最小档字节数与 p25 直测耗时（D27）；无表
// 或最小档未标定返回 false，调用方按带宽项加固定开销直算。
func (p *Provider) FetchMinBlock(path arbitrate.Path) (minBlockBytes int64, minBlockSec float64, ok bool) {
	if t := p.current(); t != nil {
		return t.FetchMinBlock(path)
	}
	return 0, 0, false
}

// TokenTime 返回当前表的 T2 每 token 时间（D27），无表返回零。
func (p *Provider) TokenTime(tokens int64) float64 {
	if t := p.current(); t != nil {
		return t.TokenTime(tokens)
	}
	return 0
}

// ForwardDiscount 返回当前表的 T3 正向折扣（D28），无表返回 1（不折扣）。
func (p *Provider) ForwardDiscount(decodeBatch, prefillTokens int) float64 {
	if t := p.current(); t != nil {
		return t.ForwardDiscount(decodeBatch, prefillTokens)
	}
	return 1
}

// BackwardBoost 返回当前表的 T3 反向增幅（D28），无表返回 1（不增幅）。
func (p *Provider) BackwardBoost(inflightBlocks, decodeBatch int) float64 {
	if t := p.current(); t != nil {
		return t.BackwardBoost(inflightBlocks, decodeBatch)
	}
	return 1
}

// HysteresisBand 返回当前表的迟滞带宽定值（D72），无表返回零。
func (p *Provider) HysteresisBand() float64 {
	if t := p.current(); t != nil {
		return t.HysteresisBand()
	}
	return 0
}
