package index

import (
	"sync"

	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
	"github.com/TheWor1d877/KVFerry/storage/api"
)

// 事件类别取值（D47），与节点侧 kind 字符串一致。
const (
	KindRegister  = "register"
	KindDemote    = "demote"
	KindEvict     = "evict"
	KindOffline   = "offline"
	KindOversized = "oversized"
)

// Applier 是事件应用器（D47）：事件按节点按 seq 单调推进，seq 不大于已应用位置直接丢弃；
// 跳号置 resync 并等待节点全量重报，重报期间该节点新事件照常接收按待重建处理，
// 重报收齐替换登记后经 MarkRebuilt 清除 resync 恢复映射更新。
type Applier struct {
	mu      sync.Mutex
	ix      *Index
	applied map[string]int64
	resync  map[string]bool
	log     *telemetry.Logger
}

// NewApplier 建立事件应用器（D47）。
func NewApplier(ix *Index, logs ...*telemetry.Logger) *Applier {
	log := telemetry.New()
	if len(logs) > 0 && logs[0] != nil {
		log = logs[0]
	}
	return &Applier{
		ix:      ix,
		applied: make(map[string]int64),
		resync:  make(map[string]bool),
		log:     log,
	}
}

// Apply 应用一条节点事件（D47）：返回该事件是否按新 seq 处理，重复 seq 返回 false。
// 应用规则：register 插入登记，demote 更新层位，evict 只注销与事件 layer 同层的登记，
// offline 与 oversized 无登记变化（D46、D50）；映射变更一律按事件的三段键定位，
// block_key 缺失或三段非法时只推进确认位不动映射（不回退裸哈希），跳号置 resync
// 并等待节点全量重报，重报期间该节点新事件照常接收按待重建处理，重报收齐替换登记后
// 经 MarkRebuilt 清除 resync 恢复映射更新。
func (a *Applier) Apply(ev *api.StorageEvent) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.applyLocked(ev)
}

// ApplyBatch 一次锁内按到达序逐条应用一批事件（D168）：批内逐条走单条应用规则，
// 结果与逐条 Apply 完全一致；一批一次锁提交，调用方按批读确认位点回确认（D47）。
// 批内事件须同一节点，接收侧按流绑定节点过滤。
func (a *Applier) ApplyBatch(evs []*api.StorageEvent) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, ev := range evs {
		a.applyLocked(ev)
	}
}

func (a *Applier) applyLocked(ev *api.StorageEvent) bool {
	node := ev.GetNodeId()
	seq := ev.GetSeq()
	if node == "" || seq <= 0 {
		return false
	}
	last := a.applied[node]
	if seq <= last {
		return false
	}
	if seq > last+1 {
		a.resync[node] = true
	}
	if ev.GetResync() {
		// 节点缓冲不足或中间事件丢失时出网事件带 resync 标志，决策置该节点待重建，
		// 等该节点全量重报逐片收齐后经 MarkRebuilt 恢复（D47）。
		a.resync[node] = true
	}
	a.applied[node] = seq
	if a.resync[node] {
		return true
	}
	// 映射变更一律按事件的三段键定位：键缺失或三段任一非法时只推进确认位、
	// 不动映射（旧口径的空块哈希同款处理），并打点记拒绝原因供链路排查。
	key, reason := ParseKey(ev.GetBlockKey())
	switch ev.GetKind() {
	case KindRegister:
		if reason != "" {
			a.logSkip(ev, reason)
			break
		}
		a.ix.Insert(node, key, Record{Layer: ev.GetLayer()})
	case KindDemote:
		if reason != "" {
			a.logSkip(ev, reason)
			break
		}
		if r, ok := a.ix.Lookup(node, key); ok {
			r.Layer = ev.GetLayer()
			a.ix.Insert(node, key, r)
		}
	case KindEvict:
		// evict 只注销与事件 layer 同层的登记（D47）：同主机段回收的 evict(local)
		// 不注销已下沉的远端登记（D50）；普通本地驱逐删 local 登记行为不变。
		if reason != "" {
			a.logSkip(ev, reason)
			break
		}
		if r, ok := a.ix.Lookup(node, key); ok && r.Layer == ev.GetLayer() {
			a.ix.Delete(node, key)
		}
	case KindOffline, KindOversized:
		// 失联由状态机摘调度池，超限拒收未产生块（D46、D51）。
	}
	return true
}

// logSkip 记三段键非法被跳过的映射变更打点，result 固定 key_rejected。
func (a *Applier) logSkip(ev *api.StorageEvent, reason string) {
	a.log.Warn("event block key rejected", telemetry.Fields{
		NodeID: ev.GetNodeId(),
		Reason: reason,
		Result: "key_rejected",
	})
}

// Applied 返回节点已应用 seq 位，作为流确认的最高连续序号（D41、D47）。
func (a *Applier) Applied(node string) int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.applied[node]
}

// Resync 报告节点是否处于 resync 待重建状态（D47）。
func (a *Applier) Resync(node string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.resync[node]
}

// MarkRebuilt 清除节点 resync（D47）：全量重报逐片收齐替换登记后调用，恢复映射更新。
func (a *Applier) MarkRebuilt(node string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.resync, node)
}
