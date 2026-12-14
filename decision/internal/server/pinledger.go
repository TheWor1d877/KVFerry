package server

import (
	"sort"
	"sync"
	"time"

	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
	"github.com/TheWor1d877/KVFerry/storage/api"
)

// pinLedgerRetention 是账本条目自最后变更起的保留时长（D256）：保留期满的条目
// 从账本清除，心跳只下发存留条目，清除不下发撤除，节点侧未到期 pin 靠自身 TTL
// 兜底。
const pinLedgerRetention = 30 * time.Minute

// pinLedgerEntry 是账本单条登记：期望状态与最后变更时刻（D256 保留期按该时刻起算）。
type pinLedgerEntry struct {
	change  *api.PinChange
	changed time.Time
}

// PinLedger 是决策端 pin 变更账本（D41、R25）：按三段键（布局，分片，块哈希）登记最新期望状态，
// 心跳响应带回当前清单（R25）。清单按当前状态整表下发，变更幂等，节点重复
// 消费只刷新标记与有效期（R34 pin 语义是必须保留，持续下发维持节点侧标记）。
type PinLedger struct {
	mu        sync.Mutex
	changes   map[index.Key]*pinLedgerEntry
	retention time.Duration    // 条目保留时长（D256），缺省取 pinLedgerRetention
	now       func() time.Time // 保留期判定时钟，缺省 time.Now，测试注入假时钟
	log       *telemetry.Logger
}

// NewPinLedger 建立空账本。
func NewPinLedger() *PinLedger {
	return &PinLedger{
		changes:   make(map[index.Key]*pinLedgerEntry),
		retention: pinLedgerRetention,
		now:       time.Now,
		log:       telemetry.New(),
	}
}

// Pin 登记一块的 pin 期望，键是三段键，ttlS 是节点侧 pin 有效期秒数。变更
// 条目三段键与旧裸哈希字段并行回填，旧字段在调用点切换后随协议删除。
func (l *PinLedger) Pin(key index.Key, ttlS int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.changes[key] = &pinLedgerEntry{
		change:  &api.PinChange{BlockKey: key.ToBlockKey(), BlockHash: key.BlockHash, Pinned: true, PinTtlS: ttlS},
		changed: l.now(),
	}
}

// Unpin 登记一块的解除期望，键是三段键。
func (l *PinLedger) Unpin(key index.Key) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.changes[key] = &pinLedgerEntry{
		change:  &api.PinChange{BlockKey: key.ToBlockKey(), BlockHash: key.BlockHash, Pinned: false},
		changed: l.now(),
	}
}

// Pending 返回当前清单快照，条目按三段键串序排序（D41）。最后变更超过保留期的条目
// 不返回（D256 心跳只下发存留条目）；超期条目在异步路径清除，清除不下发撤除
// （D256），节点侧未到期 pin 靠自身 TTL 兜底。
func (l *PinLedger) Pending() []*api.PinChange {
	l.mu.Lock()
	now := l.now()
	keys := make([]index.Key, 0, len(l.changes))
	var expired []index.Key
	for key, e := range l.changes {
		if now.Sub(e.changed) >= l.retention {
			expired = append(expired, key)
			continue
		}
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
	changes := make([]*api.PinChange, 0, len(keys))
	for _, key := range keys {
		changes = append(changes, l.changes[key].change)
	}
	l.mu.Unlock()
	if len(expired) == 0 {
		return changes
	}
	// 超期条目异步清除（D256）：清除前按当前时刻复核保留期，期间被登记刷新的
	// 条目跳过，实际清除数打点。
	go func() {
		cleared := 0
		recheck := l.now()
		l.mu.Lock()
		for _, key := range expired {
			e, ok := l.changes[key]
			if !ok || recheck.Sub(e.changed) < l.retention {
				continue
			}
			delete(l.changes, key)
			cleared++
		}
		l.mu.Unlock()
		if cleared > 0 {
			l.log.Info("pin ledger expired entries cleared", telemetry.Fields{
				Entries: int64(cleared),
				Reason:  "ledger_expired",
				Result:  "cleared",
			})
		}
	}()
	return changes
}
