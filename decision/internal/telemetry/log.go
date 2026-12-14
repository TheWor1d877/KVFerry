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

// Fields 是结构化日志字段，覆盖索引重建四处打点所需的 node_id、shard_index、entries、
// nodes、shards、duration_ms 与 result（D49、D53）；块内容不进日志。
// TraceID 关联同一次链路，请求级打点必带，过程级打点可空。
// FromState 与 ToState 记状态迁移前后值，Retry 记重试次数（D51）。
// Session、RequestID、Action、Confidence、WastedBytes 是决策链路请求级字段（D68、D78、D86）：
// session 标识会话，request_id 标识请求，action 记决策动作，confidence 记置信档，
// wasted_bytes 记升温浪费字节。Policy 记会话策略三值标签（D295），决策查询打点
// 随请求携带输出 unspecified、pin 或 release。
// ReplicaID、GearBlocks、FullBlocks、GearChanged、GearTsMs 是档位记录五字段（D106），
// 档位上报打点全字段设置；决策查询返回打点按当次算账读数设置 GearBlocks 与
// FullBlocks（D116），GearChanged 与 GearTsMs 取零值。档位块数大于零时随行输出。
// ProbePath、Drifted、DeviationPct、ProbeTsMs 是探针偏差记录四字段（D130），
// 探针偏差上报打点全字段设置；路径标识非空即探针偏差上报打点，四字段随行输出。
type Fields struct {
	TraceID      string
	NodeID       string
	ReplicaID    string
	Session      string
	RequestID    string
	Action       string
	Confidence   string
	Policy       string
	ShardIndex   int64
	Entries      int64
	Nodes        int64
	Shards       int64
	DurationMs   int64
	WastedBytes  int64
	GearBlocks   int64
	FullBlocks   int64
	GearTsMs     int64
	GearChanged  bool
	ProbePath    string
	Drifted      bool
	DeviationPct float64
	ProbeTsMs    int64
	Result       string
	Reason       string
	// Config 记 resolved 配置键值紧凑描述，启动打点输出；Secret 类值由构造方
	// 脱敏后传入。
	Config string
	// TokenDigest 是被拒 token 的 SHA-256 摘要前缀，鉴权失败打点使用；token
	// 原文不进日志（D315）。
	TokenDigest string
	FromState   string
	ToState     string
	Retry       int64
	// Version 记二进制版本，启动打点输出（docs/RELEASE.md）。
	Version string
}

// NewTraceID 从链路要素生成请求级 trace_id：要素含块哈希或节点与分片序号加时间戳，
// 经短哈希得到，同一次调用内共用一个标识，不同调用互不相同。
func NewTraceID(parts ...string) string {
	h := sha256.Sum256([]byte(strings.Join(parts, "|")))
	return hex.EncodeToString(h[:8])
}

// Hook 是可注入的日志钩子，line 为格式化后的 JSON 行，测试用钩子捕获断言。
type Hook func(level, msg string, f Fields, line []byte)

// Logger 输出 stdout JSON 行，每条带 component="decision"。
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
	attrs := []slog.Attr{slog.String("component", "decision")}
	if f.TraceID != "" {
		attrs = append(attrs, slog.String("trace_id", f.TraceID))
	}
	if f.NodeID != "" {
		attrs = append(attrs, slog.String("node_id", f.NodeID))
	}
	if f.Session != "" {
		attrs = append(attrs, slog.String("session", f.Session))
	}
	if f.RequestID != "" {
		attrs = append(attrs, slog.String("request_id", f.RequestID))
	}
	if f.ReplicaID != "" {
		attrs = append(attrs, slog.String("replica_id", f.ReplicaID))
	}
	if f.GearBlocks > 0 {
		// 档位记录三字段随档位块数一起输出（D106）：gear_blocks 大于零即档位
		// 上报打点，gear_changed 与 gear_ts_ms 是布尔与上报时刻的合法值域。
		attrs = append(attrs, slog.Int64("gear_blocks", f.GearBlocks))
		attrs = append(attrs, slog.Int64("full_blocks", f.FullBlocks))
		attrs = append(attrs, slog.Bool("gear_changed", f.GearChanged))
		attrs = append(attrs, slog.Int64("gear_ts_ms", f.GearTsMs))
	}
	if f.ProbePath != "" {
		// 探针偏差记录四字段随路径标识一起输出（D130）：probe_path 非空即探针
		// 偏差上报打点，drifted 与 probe_ts_ms 是布尔与上报时刻的合法值域，
		// deviation_pct 取绝对值百分比（D35 口径）。
		attrs = append(attrs, slog.String("probe_path", f.ProbePath))
		attrs = append(attrs, slog.Bool("drifted", f.Drifted))
		attrs = append(attrs, slog.Float64("deviation_pct", f.DeviationPct))
		attrs = append(attrs, slog.Int64("probe_ts_ms", f.ProbeTsMs))
	}
	if f.Action != "" {
		attrs = append(attrs, slog.String("action", f.Action))
	}
	if f.Confidence != "" {
		attrs = append(attrs, slog.String("confidence", f.Confidence))
	}
	if f.Policy != "" {
		attrs = append(attrs, slog.String("session_policy", f.Policy))
	}
	// shard_index、entries、shards 与 duration_ms 无条件输出：0 是首片序号、空片
	// 条目数、重建开始已收分片数与瞬时查询耗时的合法值（D49）。
	attrs = append(attrs, slog.Int64("shard_index", f.ShardIndex))
	attrs = append(attrs, slog.Int64("entries", f.Entries))
	attrs = append(attrs, slog.Int64("shards", f.Shards))
	attrs = append(attrs, slog.Int64("duration_ms", f.DurationMs))
	if f.WastedBytes > 0 {
		attrs = append(attrs, slog.Int64("wasted_bytes", f.WastedBytes))
	}
	if f.Nodes > 0 {
		attrs = append(attrs, slog.Int64("nodes", f.Nodes))
	}
	if f.Result != "" {
		attrs = append(attrs, slog.String("result", f.Result))
	}
	if f.Reason != "" {
		attrs = append(attrs, slog.String("reason", f.Reason))
	}
	if f.Config != "" {
		attrs = append(attrs, slog.String("config", f.Config))
	}
	if f.TokenDigest != "" {
		attrs = append(attrs, slog.String("token_digest", f.TokenDigest))
	}
	if f.FromState != "" {
		attrs = append(attrs, slog.String("state_from", f.FromState))
	}
	if f.ToState != "" {
		attrs = append(attrs, slog.String("state_to", f.ToState))
	}
	if f.Retry > 0 {
		attrs = append(attrs, slog.Int64("retry", f.Retry))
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
