package remote

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// 迁移执行参数（D282）：并发 4 个块，单块最多 3 次尝试，退避基数 50ms 可注入。
const (
	DefaultMigrateConcurrency = 4
	DefaultMigrateRetries     = 3
	DefaultMigrateBackoff     = 50 * time.Millisecond
)

// MigrationStats 是一次迁移的块数统计（D282）：pushed 为写成功并回收本地的块，
// retained 为全部目标写失败保留本地的块，failed 为本地读不到的块，skipped 为
// 不满足迁移条件的块。
type MigrationStats struct {
	Pushed   int64
	Retained int64
	Failed   int64
	Skipped  int64
}

// MigrateOptions 是迁移入参（D282）。
type MigrateOptions struct {
	// NodeID 是本地存储节点编号。
	NodeID string
	// PrevRing 是上一个快照对应的环（D282）。
	PrevRing *Ring
	// NewRing 是当前远端成员对应的环（D282）。
	NewRing *Ring
	// ReplicationFactor 是新环上的远端副本数（D281）。
	ReplicationFactor int
	// PrevReplicationFactor 是上一个快照的副本数（D282），缺省取 ReplicationFactor；
	// 判定本地块在旧环上的归属时按旧副本集合计算，副本身份也算归属。
	PrevReplicationFactor int
	// Blocks 枚举本地块哈希。
	Blocks func() []string
	// GetLocal 读本地块字节。
	GetLocal func(blockHash string) ([]byte, bool)
	// Drop 回收本地副本，迁移写入成功后调用。
	Drop func(blockHash string)
	// Put 把块写到指定远端目标，供多副本写入复用。
	Put func(ctx context.Context, target, blockHash string, data []byte) error
	// Concurrency 是并发迁移的块数，缺省 DefaultMigrateConcurrency。
	Concurrency int
	// Retries 是单块最多尝试次数，缺省 DefaultMigrateRetries。
	Retries int
	// BackoffBase 是重试退避基数，缺省 DefaultMigrateBackoff。
	BackoffBase time.Duration
	// Log 为结构化日志器。
	Log *telemetry.Logger
}

// Migrate 执行一次环成员变化后的异步迁移（D282）：只迁移上一个环归属本地、
// 且新副本集合不含本地的块；先向新副本写，至少一个成功后回收本地副本。
func Migrate(ctx context.Context, opts MigrateOptions) MigrationStats {
	log := opts.Log
	if log == nil {
		log = telemetry.New()
	}
	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = DefaultMigrateConcurrency
	}
	retries := opts.Retries
	if retries <= 0 {
		retries = DefaultMigrateRetries
	}
	backoff := opts.BackoffBase
	if backoff <= 0 {
		backoff = DefaultMigrateBackoff
	}
	rf := opts.ReplicationFactor
	if rf < 1 {
		rf = 1
	}
	prevRF := opts.PrevReplicationFactor
	if prevRF < 1 {
		prevRF = rf
	}
	var blocks []string
	if opts.Blocks != nil {
		blocks = opts.Blocks()
	}
	// 本地节点不在上一个环成员里时整轮跳过（D282）：引擎侧存储节点不在
	// remote_nodes 名单内，普通落地块不迁走。
	if opts.PrevRing == nil || !containsNode(opts.PrevRing.Nodes(), opts.NodeID) {
		return MigrationStats{Skipped: int64(len(blocks))}
	}
	var pushed, retained, failed, skipped atomic.Int64
	jobs := make(chan string)
	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for hash := range jobs {
				if ctx.Err() != nil {
					return
				}
				stats := migrateOne(ctx, opts, hash, prevRF, rf, retries, backoff, log)
				switch stats {
				case "pushed":
					pushed.Add(1)
				case "retained":
					retained.Add(1)
				case "failed":
					failed.Add(1)
				default:
					skipped.Add(1)
				}
			}
		}()
	}
	for _, hash := range blocks {
		if ctx.Err() != nil {
			break
		}
		select {
		case jobs <- hash:
		case <-ctx.Done():
		}
	}
	close(jobs)
	wg.Wait()
	return MigrationStats{
		Pushed:   pushed.Load(),
		Retained: retained.Load(),
		Failed:   failed.Load(),
		Skipped:  skipped.Load(),
	}
}

// migrateOne 迁移单个块并返回结果取值（D282）：pushed、retained、failed 或 skipped。
func migrateOne(ctx context.Context, opts MigrateOptions, blockHash string, prevRF, rf, retries int, backoff time.Duration, log *telemetry.Logger) string {
	// 旧副本集合含本地节点才算归属本地；RF 大于 1 时副本身份同样要迁走（D282）。
	if !containsNode(opts.PrevRing.Replicas(blockHash, prevRF), opts.NodeID) {
		return "skipped"
	}
	targets := opts.NewRing.Replicas(blockHash, rf)
	if len(targets) == 0 || containsNode(targets, opts.NodeID) {
		return "skipped"
	}
	data, ok := opts.GetLocal(blockHash)
	if !ok {
		log.Warn("block rebalanced", telemetry.Fields{
			NodeID:    opts.NodeID,
			BlockHash: blockHash,
			Target:    strings.Join(targets, ","),
			Result:    "failed",
			Reason:    "local block missing",
			Layer:     "remote",
			Count:     1,
		})
		return "failed"
	}
	target := ""
	lastErr := ""
	for attempt := 0; attempt < retries; attempt++ {
		for _, candidate := range targets {
			if ctx.Err() != nil {
				return "skipped"
			}
			if opts.Put == nil {
				lastErr = "put not configured"
				break
			}
			if err := opts.Put(ctx, candidate, blockHash, data); err == nil {
				target = candidate
				break
			} else {
				lastErr = err.Error()
			}
		}
		if target != "" {
			break
		}
		if attempt < retries-1 && !sleepCtx(ctx, backoff<<attempt) {
			return "skipped"
		}
	}
	if target == "" {
		log.Warn("block rebalanced", telemetry.Fields{
			NodeID:    opts.NodeID,
			BlockHash: blockHash,
			Target:    strings.Join(targets, ","),
			Result:    "retained",
			Reason:    lastErr,
			Layer:     "remote",
			Bytes:     int64(len(data)),
			Count:     1,
		})
		return "retained"
	}
	if opts.Drop != nil {
		opts.Drop(blockHash)
	}
	log.Info("block rebalanced", telemetry.Fields{
		NodeID:    opts.NodeID,
		BlockHash: blockHash,
		Target:    target,
		Result:    "pushed",
		Layer:     "remote",
		Bytes:     int64(len(data)),
		Count:     1,
	})
	return "pushed"
}

// sleepCtx 按退避时长等待，ctx 取消时提前返回 false。
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func containsNode(nodes []string, node string) bool {
	for _, n := range nodes {
		if n == node {
			return true
		}
	}
	return false
}
