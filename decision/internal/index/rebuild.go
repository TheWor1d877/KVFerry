package index

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
)

var (
	// ErrUnknownNode 表示上报节点不在登记节点集合内（D49）。
	ErrUnknownNode = errors.New("manifest report from unregistered node")
	// ErrShardTotal 表示同一节点的总片数在片间不一致（D49）。
	ErrShardTotal = errors.New("manifest shard_total differs between shards")
	// ErrBadShardIndex 表示分片序号越界（D49）。
	ErrBadShardIndex = errors.New("manifest shard_index out of range")
)

// nodeShards 记录单节点的分片接收状态（D49）：各片可乱序到达，按片记录。
// entries 累计该节点已收条目数；fromWindow 区分窗口初始集合成员与重报加入的节点。
type nodeShards struct {
	total      int64
	shards     map[int64]map[Key]Record
	entries    int64
	fromWindow bool
}

// Rebuild 管理全量重报的逐片重建与重建窗口（D49、R32）。
// window 前缀字段只累计窗口初始集合的接收量，供关窗打点记本次重建语境的值；
// 重报加入的节点不计入窗口累计，其完成另打单节点重报完成打点。
type Rebuild struct {
	mu             sync.Mutex
	ix             *Index
	nodes          map[string]*nodeShards
	members        map[string]struct{}
	open           bool
	windowNodes    int
	windowShards   int64
	windowEntries  int64
	started        time.Time
	onNodeComplete func(node string)
	log            *telemetry.Logger
}

// SetNodeComplete 注册单节点重报完成回调（D49）：该节点全部片收齐替换登记后调用；
// 回调在重建锁内执行，不得重入 Shard。
func (rb *Rebuild) SetNodeComplete(fn func(node string)) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	rb.onNodeComplete = fn
}

// Enqueue 把节点纳入重报接收集合（D47、D49）：resync 触发的单节点重报与进程重启的
// 全量重建共用逐片接收路径；节点已在集合内（重建窗口收集中）时不动。
func (rb *Rebuild) Enqueue(node string) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	if _, ok := rb.nodes[node]; !ok {
		rb.nodes[node] = &nodeShards{shards: make(map[int64]map[Key]Record)}
	}
}

// StartRebuild 开启重建窗口（D49）：登记节点集合固定，全部节点收齐后窗口才关闭。
// 日志器由构造方注入，未注入时用默认 stdout 日志器；重建开始打点记录节点数。
func StartRebuild(ix *Index, nodes []string, logs ...*telemetry.Logger) *Rebuild {
	log := telemetry.New()
	if len(logs) > 0 && logs[0] != nil {
		log = logs[0]
	}
	rb := &Rebuild{
		ix:          ix,
		nodes:       make(map[string]*nodeShards, len(nodes)),
		members:     make(map[string]struct{}, len(nodes)),
		open:        true,
		windowNodes: len(nodes),
		started:     time.Now(),
		log:         log,
	}
	for _, node := range nodes {
		rb.nodes[node] = &nodeShards{shards: make(map[int64]map[Key]Record), fromWindow: true}
		rb.members[node] = struct{}{}
	}
	log.Info("rebuild started", telemetry.Fields{
		NodeID: "decision",
		Nodes:  int64(len(nodes)),
		Shards: 0,
		Result: "window_open",
	})
	return rb
}

// Shard 接收某节点某片（D49）：片数据按片暂存，节点全部片收齐后整体替换该节点登记；
// 全部登记节点的最后一片处理完才关闭重建窗口，部分节点先就绪不提前开闸（R32）。
// 窗口关闭后，启动配置名单内的节点再次上报按单节点重报接纳，逐片收齐替换登记，
// 窗口保持关闭；窗口开着或名单外节点按未登记节点拒绝（D320）。分片接收打点记录
// node_id、分片序号、条目数与耗时；最后一片关窗时打重建完成打点。
func (rb *Rebuild) Shard(node string, shardIndex, shardTotal int64, records map[Key]Record) error {
	received := time.Now()
	rb.mu.Lock()
	defer rb.mu.Unlock()
	ns, active := rb.nodes[node]
	if !active {
		// 窗口关闭后名单内节点启动重报按单节点重报接纳（D320、D49）：等价 Enqueue
		// 纳入接收集合，逐片收齐替换登记，窗口保持关闭；窗口开着或名单外节点仍拒绝。
		if rb.open {
			return fmt.Errorf("%w: %s", ErrUnknownNode, node)
		}
		if _, member := rb.members[node]; !member {
			return fmt.Errorf("%w: %s", ErrUnknownNode, node)
		}
		ns = &nodeShards{shards: make(map[int64]map[Key]Record)}
	}
	if shardIndex < 0 || shardIndex >= shardTotal {
		return fmt.Errorf("%w: node %s index %d of %d", ErrBadShardIndex, node, shardIndex, shardTotal)
	}
	if ns.total == 0 {
		ns.total = shardTotal
	} else if ns.total != shardTotal {
		return fmt.Errorf("%w: node %s want %d got %d", ErrShardTotal, node, ns.total, shardTotal)
	}
	if !active {
		rb.nodes[node] = ns
	}
	ns.shards[shardIndex] = records
	ns.entries += int64(len(records))
	if ns.fromWindow {
		rb.windowShards++
		rb.windowEntries += int64(len(records))
	}
	rb.log.Info("manifest shard received", telemetry.Fields{
		TraceID:    telemetry.NewTraceID(node, fmt.Sprintf("%d", shardIndex), time.Now().String()),
		NodeID:     node,
		ShardIndex: shardIndex,
		Entries:    int64(len(records)),
		DurationMs: time.Since(received).Milliseconds(),
		Result:     "shard_accepted",
	})
	if int64(len(ns.shards)) < ns.total {
		return nil
	}
	merged := make(map[Key]Record)
	for _, shard := range ns.shards {
		for key, r := range shard {
			merged[key] = r
		}
	}
	rb.ix.Replace(node, merged)
	delete(rb.nodes, node)
	if rb.onNodeComplete != nil {
		rb.onNodeComplete(node)
	}
	// 重报加入的节点收齐后按本次重报语境打点，字段记该节点的分片数与条目数（D47、D49）。
	if !ns.fromWindow {
		rb.log.Info("node rereport completed", telemetry.Fields{
			TraceID:    telemetry.NewTraceID(node, "rereport", time.Now().String()),
			NodeID:     node,
			Shards:     ns.total,
			Entries:    ns.entries,
			DurationMs: time.Since(rb.started).Milliseconds(),
			Result:     "rereport_completed",
		})
	}
	// 窗口初始集合全部收齐才关窗，打点记本次重建的节点数、分片数与条目数（D49、R32）。
	if rb.open && len(rb.nodes) == 0 {
		rb.open = false
		rb.log.Info("rebuild completed", telemetry.Fields{
			NodeID:     "decision",
			Nodes:      int64(rb.windowNodes),
			Shards:     rb.windowShards,
			Entries:    rb.windowEntries,
			DurationMs: time.Since(rb.started).Milliseconds(),
			Result:     "window_closed",
		})
	}
	return nil
}

// Open 报告重建窗口是否开着（D49）。
func (rb *Rebuild) Open() bool {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	return rb.open
}
