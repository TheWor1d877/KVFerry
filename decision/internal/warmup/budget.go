package warmup

import (
	"sync"
	"time"
)

// budgetWindow 是预算滑动窗口宽度（D82）：秒级。
const budgetWindow = time.Second

// spend 是窗口内一次扣减记账。
type spend struct {
	at    time.Time
	bytes int64
}

// Budget 是一组升温带宽预算的秒级滑动窗口（D82）：窗口内累计扣减不超过预算换算的
// 字节上限，预算用尽即停本窗口升温指令。
type Budget struct {
	mu        sync.Mutex
	now       func() time.Time
	limitMbps int64
	spends    []spend
}

// setLimit 更新预算值（D82）：配置以最新装载为准，窗口内记账保留。
func (b *Budget) setLimit(limitMbps int64) {
	b.mu.Lock()
	b.limitMbps = limitMbps
	b.mu.Unlock()
}

// TryTake 扣 n 字节预算（D82）：先清出窗口外的旧扣减，窗口内累计不超上限才通过并
// 记账，超上限返回 false，预算用尽即停止搬运。
func (b *Budget) TryTake(n int64) bool {
	if n < 0 {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	cut := now.Add(-budgetWindow)
	kept := b.spends[:0]
	var used int64
	for _, s := range b.spends {
		if s.at.After(cut) {
			kept = append(kept, s)
			used += s.bytes
		}
	}
	b.spends = kept
	if used+n > b.limitMbps*1_000_000/8 {
		return false
	}
	b.spends = append(b.spends, spend{at: now, bytes: n})
	return true
}
