package telemetry

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"os"
	"strings"
	"time"
)

// Fields 是结构化日志字段，事件公共字段（node_id、block_hash、segment_seq、layer、reason、seq）命名与 D47 一致；块字节与内容不进日志，只记块哈希。
// TraceID 关联同一次链路，请求级打点必带，过程级打点可空。Retry 记事件流重试次数（D47）。
type Fields struct {
	TraceID      string
	NodeID       string
	BlockHash    string
	SegmentSeq   int64
	DurationMs   int64
	Result       string
	Reason       string
	Layer        string
	Seq          int64
	Bytes        int64
	WatermarkPct int
	Retry        int64
	ShardIndex   int64
	// Target 记远端目标节点（D50）。
	Target string
	// NodesCount 记环成员节点数（D50）。
	NodesCount int
	// Spec 记节点口径四项的紧凑描述（D44、D55）。
	Spec string
	// Segments 记段总数（D43、D55）。
	Segments int64
	// Shards 记清单分片总数（D48）。
	Shards int64
	// Entries 记清单条目数（D48、D55）。
	Entries int64
	// RequestID 记推理请求标识，传输引擎链路打点使用。
	RequestID string
	// SourceNode 记块来源存储节点，传输引擎链路打点使用。
	SourceNode string
	// StateFrom 与 StateTo 记块或请求状态迁移前后值，传输引擎链路打点使用。
	StateFrom string
	StateTo   string
	// RateWaitMs 记令牌桶等待耗时，传输引擎打点使用。
	RateWaitMs int64
	// Path 记传输路径，取 tcp 或 rdma。
	Path string
	// FrameType 记数据通道帧类型。
	FrameType string
	// ConnID 记数据通道连接标识。
	ConnID string
	// Hit 与 Miss 记批量查询命中与未命中块数。
	Hit  int64
	Miss int64
	// Count 记事件缓冲覆盖条数（D47）或批量查询总块数（D279）。
	Count int64
	// Members 与 OldMembers 记环成员快照，ReplicationFactor 记远端副本数（D282）。
	Members           string
	OldMembers        string
	ReplicationFactor int
	// Role、EntryCount 记存储角色与本地角色入口数（D281），启动打点输出。
	Role       string
	EntryCount int
	// Acks、MinAck 记入口写已确认副本数与最少确认数（D281）。
	Acks   int
	MinAck int
	// FirstTarget 与 Fallback 记入口读的第一目标与回退尝试次数（D281）。
	FirstTarget string
	Fallback    int
	// Found 与 Missing 记批量查询命中与未命中块数（D279）。
	Found   int64
	Missing int64
	// Blocks 记批级聚合的块数，数据面批次打点使用。
	Blocks int64
	// StagingBytes 与 StagingPct 记 RDMA 暂存水位（D182）。
	StagingBytes int64
	StagingPct   int
	// Config 记装配键生效值的紧凑描述（D252、D253、D254），装配打点输出。
	Config string
	// Version 记二进制版本，启动打点输出（docs/RELEASE.md）。
	Version string
	// Tenant 记租户，Limit 与 Used 记配额上限与当前驻留字节（D284）。
	Tenant string
	Limit  int64
	Used   int64
	// PinnedSet 标记本条打点携带 pin 变更布尔，Pinned 记 pin 变更标记（R25）：
	// 真值登记 pin，假值解除 pin；pin 变更消费打点两字段成对输出。
	PinnedSet bool
	Pinned    bool
}

// NewTraceID 从链路要素生成请求级 trace_id：要素含块哈希与时间戳，经短哈希得到，
// 同一次调用内共用一个标识，不同调用互不相同。
func NewTraceID(parts ...string) string {
	h := sha256.Sum256([]byte(strings.Join(parts, "|")))
	return hex.EncodeToString(h[:8])
}

// Hook 是可注入的日志钩子，line 为格式化后的 JSON 行，测试用钩子捕获断言。
type Hook func(level, msg string, f Fields, line []byte)

// Logger 输出 stdout JSON 行，每条带 component="storage"。
type Logger struct {
	hook Hook
	log  *slog.Logger
}

// New 建立默认日志器，写 stdout JSON 行。
func New() *Logger {
	return &Logger{log: slog.New(slog.NewJSONHandler(os.Stdout, nil))}
}

// NewWithHook 用注入钩子建立日志器，钩子与默认输出并行执行。
func NewWithHook(h Hook) *Logger {
	return &Logger{
		hook: h,
		log:  slog.New(slog.NewJSONHandler(os.Stdout, nil)),
	}
}

// Info 打一条 info 日志。
func (l *Logger) Info(msg string, f Fields) {
	l.emit("info", msg, f)
}

// Warn 打一条 warn 日志。
func (l *Logger) Warn(msg string, f Fields) {
	l.emit("warn", msg, f)
}

// Error 打一条 error 日志。
func (l *Logger) Error(msg string, f Fields) {
	l.emit("error", msg, f)
}

func (l *Logger) attrs(f Fields) []slog.Attr {
	attrs := []slog.Attr{slog.String("component", "storage")}
	if f.TraceID != "" {
		attrs = append(attrs, slog.String("trace_id", f.TraceID))
	}
	if f.NodeID != "" {
		attrs = append(attrs, slog.String("node_id", f.NodeID))
	}
	if f.BlockHash != "" {
		attrs = append(attrs, slog.String("block_hash", f.BlockHash))
	}
	if f.SegmentSeq != 0 {
		attrs = append(attrs, slog.Int64("segment_seq", f.SegmentSeq))
	}
	if f.DurationMs != 0 {
		attrs = append(attrs, slog.Int64("duration_ms", f.DurationMs))
	}
	if f.Result != "" {
		attrs = append(attrs, slog.String("result", f.Result))
	}
	if f.Reason != "" {
		attrs = append(attrs, slog.String("reason", f.Reason))
	}
	if f.Layer != "" {
		attrs = append(attrs, slog.String("layer", f.Layer))
	}
	if f.PinnedSet {
		attrs = append(attrs, slog.Bool("pinned", f.Pinned))
	}
	if f.Seq != 0 {
		attrs = append(attrs, slog.Int64("seq", f.Seq))
	}
	if f.Bytes != 0 {
		attrs = append(attrs, slog.Int64("bytes", f.Bytes))
	}
	if f.WatermarkPct != 0 {
		attrs = append(attrs, slog.Int("watermark_pct", f.WatermarkPct))
	}
	if f.Retry > 0 {
		attrs = append(attrs, slog.Int64("retry", f.Retry))
	}
	if f.ShardIndex != 0 {
		attrs = append(attrs, slog.Int64("shard_index", f.ShardIndex))
	}
	if f.Target != "" {
		attrs = append(attrs, slog.String("target", f.Target))
	}
	if f.NodesCount != 0 {
		attrs = append(attrs, slog.Int("node_count", f.NodesCount))
	}
	if f.Spec != "" {
		attrs = append(attrs, slog.String("spec", f.Spec))
	}
	if f.Config != "" {
		attrs = append(attrs, slog.String("config", f.Config))
	}
	if f.Segments != 0 {
		attrs = append(attrs, slog.Int64("segments", f.Segments))
	}
	if f.Shards != 0 {
		attrs = append(attrs, slog.Int64("shards", f.Shards))
	}
	if f.Entries != 0 {
		attrs = append(attrs, slog.Int64("entries", f.Entries))
	}
	if f.RequestID != "" {
		attrs = append(attrs, slog.String("request_id", f.RequestID))
	}
	if f.SourceNode != "" {
		attrs = append(attrs, slog.String("source_node", f.SourceNode))
	}
	if f.StateFrom != "" {
		attrs = append(attrs, slog.String("state_from", f.StateFrom))
	}
	if f.StateTo != "" {
		attrs = append(attrs, slog.String("state_to", f.StateTo))
	}
	if f.RateWaitMs != 0 {
		attrs = append(attrs, slog.Int64("rate_wait_ms", f.RateWaitMs))
	}
	if f.Path != "" {
		attrs = append(attrs, slog.String("path", f.Path))
	}
	if f.FrameType != "" {
		attrs = append(attrs, slog.String("frame_type", f.FrameType))
	}
	if f.ConnID != "" {
		attrs = append(attrs, slog.String("conn_id", f.ConnID))
	}
	if f.Hit != 0 {
		attrs = append(attrs, slog.Int64("hit", f.Hit))
	}
	if f.Miss != 0 {
		attrs = append(attrs, slog.Int64("miss", f.Miss))
	}
	if f.Count != 0 {
		attrs = append(attrs, slog.Int64("count", f.Count))
	}
	if f.Members != "" {
		attrs = append(attrs, slog.String("members", f.Members))
	}
	if f.OldMembers != "" {
		attrs = append(attrs, slog.String("old_members", f.OldMembers))
	}
	if f.ReplicationFactor != 0 {
		attrs = append(attrs, slog.Int("replication_factor", f.ReplicationFactor))
	}
	if f.Role != "" {
		attrs = append(attrs, slog.String("role", f.Role))
	}
	if f.EntryCount != 0 {
		attrs = append(attrs, slog.Int("entry_count", f.EntryCount))
	}
	if f.Acks != 0 {
		attrs = append(attrs, slog.Int("acks", f.Acks))
	}
	if f.MinAck != 0 {
		attrs = append(attrs, slog.Int("min_ack", f.MinAck))
	}
	if f.FirstTarget != "" {
		attrs = append(attrs, slog.String("first_target", f.FirstTarget))
	}
	if f.Fallback != 0 {
		attrs = append(attrs, slog.Int("fallback", f.Fallback))
	}
	if f.Found != 0 {
		attrs = append(attrs, slog.Int64("found", f.Found))
	}
	if f.Missing != 0 {
		attrs = append(attrs, slog.Int64("missing", f.Missing))
	}
	if f.Tenant != "" {
		attrs = append(attrs,
			slog.String("tenant", f.Tenant),
			slog.Int64("limit", f.Limit),
			slog.Int64("used", f.Used),
		)
	}
	if f.Blocks != 0 {
		attrs = append(attrs, slog.Int64("blocks", f.Blocks))
	}
	if f.StagingBytes != 0 {
		attrs = append(attrs, slog.Int64("staging_bytes", f.StagingBytes))
	}
	if f.StagingPct != 0 {
		attrs = append(attrs, slog.Int("staging_pct", f.StagingPct))
	}
	if f.Version != "" {
		attrs = append(attrs, slog.String("version", f.Version))
	}
	return attrs
}

func (l *Logger) emit(level, msg string, f Fields) {
	attrs := l.attrs(f)
	args := make([]any, len(attrs))
	for i, a := range attrs {
		args[i] = a
	}
	switch level {
	case "warn":
		l.log.Warn(msg, args...)
	case "error":
		l.log.Error(msg, args...)
	default:
		l.log.Info(msg, args...)
	}
	if l.hook != nil {
		var buf bytes.Buffer
		h := slog.NewJSONHandler(&buf, nil)
		r := slog.NewRecord(time.Now(), slog.LevelInfo, msg, 0)
		r.AddAttrs(attrs...)
		_ = h.Handle(context.Background(), r)
		l.hook(level, msg, f, buf.Bytes())
	}
}
