package server

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/TheWor1d877/KVFerry/decision/internal/health"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
	"github.com/TheWor1d877/KVFerry/storage/api"
)

// PinSource 提供随心跳下发的 pin 变更清单（D41、R25）：pin 清单经 PinSource 注入，
// 每次心跳响应带回当前清单；实现见 PinLedger。
type PinSource interface {
	Pending() []*api.PinChange
}

// Option 注入 Reporter 依赖。
type Option func(*Reporter)

// WithIndex 注入索引，心跳对账在其上补登与注销（D54）。
func WithIndex(ix *index.Index) Option {
	return func(r *Reporter) { r.ix = ix }
}

// WithApplier 注入事件应用器（D47）：事件经它按 seq 推进，重报收齐回调清除 resync。
func WithApplier(ap *index.Applier) Option {
	return func(r *Reporter) {
		r.applier = ap
		r.rebuild.SetNodeComplete(ap.MarkRebuilt)
	}
}

// WithPins 注入 pin 变更源（D41、R25）。
func WithPins(src PinSource) Option {
	return func(r *Reporter) { r.pins = src }
}

// WithHealth 注入失联状态机（D51）：流的建立与断开驱动状态迁移。
func WithHealth(h *health.Tracker) Option {
	return func(r *Reporter) { r.health = h }
}

// WithLog 注入日志器。
func WithLog(l *telemetry.Logger) Option {
	return func(r *Reporter) { r.log = l }
}

// nodeReconcile 记录单节点心跳对账的分片收集状态（D48、D54）：片 0 开新周期，
// 全部片收齐后做登记有而清单无的注销；分片集合以三段键为成员（D312）。
type nodeReconcile struct {
	total  int64
	shards map[int64]map[index.Key]struct{}
}

// Reporter 实现 kvferry.decision.v1.StorageReporter（D41）：ReportManifest 逐片接收交给
// 索引重建，StreamEvents 接收事件交应用器并回确认，Heartbeat 做心跳对账并回 pin 变更
// 与全量重报请求。
type Reporter struct {
	api.UnimplementedStorageReporterServer
	rebuild *index.Rebuild
	ix      *index.Index
	applier *index.Applier
	pins    PinSource
	health  *health.Tracker
	log     *telemetry.Logger
	mu      sync.Mutex
	rc      map[string]*nodeReconcile
}

// NewReporter 建立 StorageReporter 服务端（D41），依赖经 Option 注入。
func NewReporter(rebuild *index.Rebuild, opts ...Option) *Reporter {
	r := &Reporter{
		rebuild: rebuild,
		log:     telemetry.New(),
		rc:      make(map[string]*nodeReconcile),
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// ReportManifest 逐片接收清单并交给重建（D41、D49、D312）：
// 分片形态非法或块条目三段键缺段、格式非法按 InvalidArgument 拒绝，逐片收齐后
// 由重建替换该节点登记。
func (r *Reporter) ReportManifest(ctx context.Context, req *api.ReportManifestRequest) (*api.ReportManifestResponse, error) {
	node := req.GetNodeId()
	if node == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id is required")
	}
	total, shardIdx := req.GetShardTotal(), req.GetShardIndex()
	if total <= 0 {
		return nil, status.Error(codes.InvalidArgument, "shard_total must be positive")
	}
	if shardIdx < 0 || shardIdx >= total {
		return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("shard_index %d out of range [0, %d)", shardIdx, total))
	}
	records := make(map[index.Key]index.Record, len(req.GetEntries()))
	for _, e := range req.GetEntries() {
		key, reason := index.ParseKey(e.GetBlockKey())
		if reason != "" {
			return nil, status.Error(codes.InvalidArgument, "entry "+reason)
		}
		records[key] = index.Record{
			Layer:  e.GetLayer(),
			Offset: e.GetOffset(),
			Length: e.GetBlockBytes(),
		}
	}
	if err := r.rebuild.Shard(node, shardIdx, total, records); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return &api.ReportManifestResponse{Accepted: true}, nil
}

// eventBatchQueue 是事件接收与应用之间的通道缓冲条数（D168）：容量与存储侧事件
// 环形缓冲缺省容量同量级，补传批次整批入队不阻塞接收侧。
const eventBatchQueue = 4096

// eventBatchLimit 是单批应用的事件上限（D168）：一批一次锁提交与一次确认，
// 上限只防单批占内存过大。
const eventBatchLimit = 8192

// streamNodeID 读取事件流入口 metadata 绑定的节点标识（D320）：键为
// `x-kvferry-node-id`，值为节点自报 `node_id`；缺失或空串返回空，由首条事件回退绑定。
func streamNodeID(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	values := md.Get("x-kvferry-node-id")
	if len(values) == 0 {
		return ""
	}
	// 纯空白与缺失同义：trim 后为空即回退首条事件绑定，避免用空白节点名拦截合法事件。
	return strings.TrimSpace(values[0])
}

// StreamEvents 接收节点事件流（D41、D47、D168）：接收与应用分两个执行体，接收
// 侧逐条收事件入队，应用侧把传输通道内立即可用的事件攒成一批，一批一次锁提交
// 与一次确认；批内按到达序逐条走单条应用规则，与逐条应用同结果（D168）。流在入口
// 经 metadata `x-kvferry-node-id` 绑定节点（D320），连接建立与断开驱动失联状态机
// （D51）；metadata 缺失时回退为首条事件绑定（旧客户端兼容）。
func (r *Reporter) StreamEvents(stream api.StorageReporter_StreamEventsServer) error {
	node := streamNodeID(stream.Context())
	if node != "" && r.health != nil {
		r.health.Reconnected(node)
	}
	defer func() {
		if node != "" && r.health != nil {
			r.health.Disconnected(node)
		}
	}()

	events := make(chan *api.StorageEvent, eventBatchQueue)
	recvErr := make(chan error, 1)
	go func() {
		for {
			ev, err := stream.Recv()
			if err != nil {
				recvErr <- err
				close(events)
				return
			}
			if node == "" {
				node = ev.GetNodeId()
				if node == "" {
					recvErr <- status.Error(codes.InvalidArgument, "node_id is required")
					close(events)
					return
				}
				if r.health != nil {
					r.health.Reconnected(node)
				}
			}
			if ev.GetNodeId() != node {
				continue
			}
			select {
			case events <- ev:
			case <-stream.Context().Done():
				return
			}
		}
	}()

	if r.applier == nil {
		// 未注入应用器：只消费事件流绑定节点与驱动失联状态机，不应用不确认。
		for range events {
		}
		return <-recvErr
	}

	for ev := range events {
		batch := []*api.StorageEvent{ev}
	drain:
		for len(batch) < eventBatchLimit {
			select {
			case more, ok := <-events:
				if !ok {
					break drain
				}
				batch = append(batch, more)
			default:
				break drain
			}
		}
		start := time.Now()
		r.applier.ApplyBatch(batch)
		if r.log != nil && len(batch) > 1 {
			r.log.Info("events applied", telemetry.Fields{
				NodeID:     node,
				Entries:    int64(len(batch)),
				DurationMs: time.Since(start).Milliseconds(),
				Result:     "batch_applied",
			})
		}
		ack := &api.EventAck{LastConfirmedSeq: r.applier.Applied(node)}
		if err := stream.Send(ack); err != nil {
			return err
		}
	}
	return <-recvErr
}

// Heartbeat 接收心跳清单片（D41、D48）：补登清单有而登记无的条目，该节点全部片收齐后
// 注销登记有而清单无的条目（D54）；响应回 pin 变更（R25）与全量重报请求（D49、D47）。
// 心跳到达即证明节点连接存活，据此驱动失联状态机恢复（D257），恢复不依赖事件流有
// 事件可报。
func (r *Reporter) Heartbeat(ctx context.Context, req *api.HeartbeatRequest) (*api.HeartbeatResponse, error) {
	node := req.GetNodeId()
	if node == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id is required")
	}
	if r.health != nil {
		r.health.Reconnected(node)
		// 心跳到达后做一次只读状态求值（D51、D257）：滞回期满的空闲节点没有事件流
		// 事件触发惰性迁移，靠心跳把状态推回正常并打出 `node recovered` 日志。
		r.health.State(node)
	}
	r.reconcile(node, req)
	resp := &api.HeartbeatResponse{}
	if r.rebuild != nil && r.rebuild.Open() {
		resp.FullRereport = true
	}
	// 节点处于 resync 待重建时同样请求全量重报（D47）：跳号或缓冲溢出置位的 resync
	// 由重报逐片收齐后的完成回调清除，链路收敛。
	if r.applier != nil && r.applier.Resync(node) {
		resp.FullRereport = true
		if r.rebuild != nil {
			r.rebuild.Enqueue(node)
		}
	}
	if r.pins != nil {
		resp.PinChanges = r.pins.Pending()
	}
	return resp, nil
}

// reconcile 做心跳对账（D54、D312）：补登按片即时进行，注销等该节点全部片收齐后
// 按完整清单差集执行，避免单片清空其余片的登记；对账集合以三段键为成员，条目三段
// 缺段或格式非法时跳过该条、不动映射（不回退裸哈希）。
func (r *Reporter) reconcile(node string, req *api.HeartbeatRequest) {
	if r.ix == nil {
		return
	}
	seen := make(map[index.Key]struct{}, len(req.GetEntries()))
	for _, e := range req.GetEntries() {
		key, reason := index.ParseKey(e.GetBlockKey())
		if reason != "" {
			continue
		}
		seen[key] = struct{}{}
		if _, ok := r.ix.Lookup(node, key); !ok {
			r.ix.Insert(node, key, index.Record{
				Layer:  e.GetLayer(),
				Offset: e.GetOffset(),
				Length: e.GetBlockBytes(),
			})
		}
	}
	idx, total := req.GetShardIndex(), req.GetShardTotal()
	if idx < 0 || total <= 0 || idx >= total {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	rc := r.rc[node]
	if idx == 0 || rc == nil || rc.total != total {
		rc = &nodeReconcile{total: total, shards: make(map[int64]map[index.Key]struct{})}
		r.rc[node] = rc
	}
	rc.shards[idx] = seen
	if int64(len(rc.shards)) < total {
		return
	}
	full := make(map[index.Key]struct{})
	for _, shard := range rc.shards {
		for key := range shard {
			full[key] = struct{}{}
		}
	}
	for _, key := range r.ix.Keys(node) {
		if _, ok := full[key]; !ok {
			r.ix.Delete(node, key)
		}
	}
	delete(r.rc, node)
}
