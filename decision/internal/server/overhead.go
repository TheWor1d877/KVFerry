package server

import (
	"sync"

	"github.com/TheWor1d877/KVFerry/decision/internal/costtable"
	"github.com/TheWor1d877/KVFerry/decision/internal/fallback"
)

// StepTimeCache 缓存最近一次决策查询请求携带的钩子聚合步时间（D88、D136）：
// 开销判据的 decode 步时间分母来自本缓存，缓存保存 p50 与平均两口径，零值表示
// 无数据（D75 步时间无来源时跳过判定）。
type StepTimeCache struct {
	mu  sync.Mutex
	p50 float64
	avg float64
}

// NewStepTimeCache 建立空步时间缓存（D88）：装配持有缓存，决策查询处理时写入，
// 开销判据装配读出。
func NewStepTimeCache() *StepTimeCache { return &StepTimeCache{} }

// Observe 更新最近请求携带的步时间毫秒读数（D88、D136）：p50Ms 是步时间 p50
// 毫秒小数，avgMs 是近期平均毫秒；任一负值非法整体不更新，零值保留为无数据
// 口径。
func (c *StepTimeCache) Observe(p50Ms, avgMs float64) {
	if p50Ms < 0 || avgMs < 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.p50 = p50Ms
	c.avg = avgMs
}

// Milliseconds 返回开销判据用的步时间毫秒值（D75、D136）：优先 p50 读数
// （D136 开销判据以 p50 为准），无 p50 样本回落平均读数（D136），两者皆无数据
// 返回 false，开销判据无分母跳过。
func (c *StepTimeCache) Milliseconds() (float64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.p50 > 0 {
		return c.p50, true
	}
	if c.avg > 0 {
		return c.avg, true
	}
	return 0, false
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
