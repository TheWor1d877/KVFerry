package server

import (
	"sync"

	"github.com/TheWor1d877/KVFerry/decision/internal/costtable"
	"github.com/TheWor1d877/KVFerry/decision/internal/fallback"
)

// StepTimeCache 缓存最近一次决策查询请求携带的钩子聚合步时间（D88）：开销判据
// 的 decode 步时间分母来自本缓存，零值表示无数据（D75 步时间无来源时跳过判定）。
type StepTimeCache struct {
	mu sync.Mutex
	ms int64
}

// NewStepTimeCache 建立空步时间缓存（D88）：装配持有缓存，决策查询处理时写入，
// 开销判据装配读出。
func NewStepTimeCache() *StepTimeCache { return &StepTimeCache{} }

// Observe 更新最近请求携带的步时间毫秒值（D88）：负值非法不更新，零值保留为
// 无数据口径。
func (c *StepTimeCache) Observe(ms int64) {
	if ms < 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ms = ms
}

// Milliseconds 返回缓存步时间毫秒值（D75）：零值表示无数据返回 false，开销
// 判据无分母跳过。
func (c *StepTimeCache) Milliseconds() (float64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ms <= 0 {
		return 0, false
	}
	return float64(c.ms), true
}

// OverheadOf 把代价表 T4 基准与步时间缓存适配成开销判据来源（D75、D90）：
// T4 lookup_s 与 rpc_s 两键秒值转毫秒返回，tables 为 nil 或键缺失返回 false；
// 步时间透传缓存读数。
func OverheadOf(tables *costtable.Tables, steps *StepTimeCache) fallback.OverheadSource {
	return overheadSource{tables: tables, steps: steps}
}

type overheadSource struct {
	tables *costtable.Tables
	steps  *StepTimeCache
}

// LookupBaselineMs 返回 T4 lookup_s 基准毫秒值（D28、D90）：键缺失返回 false。
func (o overheadSource) LookupBaselineMs() (float64, bool) {
	if o.tables == nil {
		return 0, false
	}
	if sec, ok := o.tables.OverheadLookupSec(); ok && sec > 0 {
		return sec * 1000, true
	}
	return 0, false
}

// RPCBaselineMs 返回 T4 rpc_s 基准毫秒值（D28、D90）：键缺失返回 false。
func (o overheadSource) RPCBaselineMs() (float64, bool) {
	if o.tables == nil {
		return 0, false
	}
	if sec, ok := o.tables.OverheadRPCSec(); ok && sec > 0 {
		return sec * 1000, true
	}
	return 0, false
}

// DecodeStepMs 返回缓存步时间毫秒值（D88）：缓存未注入或无数据返回 false。
func (o overheadSource) DecodeStepMs() (float64, bool) {
	if o.steps == nil {
		return 0, false
	}
	return o.steps.Milliseconds()
}
