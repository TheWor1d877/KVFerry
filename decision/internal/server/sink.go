package server

import (
	"context"
	"sort"
	"time"

	"google.golang.org/grpc"

	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
	storageapi "github.com/TheWor1d877/KVFerry/storage/api"
)

// DefaultSinkTimeoutMs 是单次 SinkBlock 下发时限的缺省毫秒数（D76）：端点受理
// 即同步执行完节点侧下沉流程（D50），时限放宽等受理返回；超时按下发失败记日志，
// 保留查询响应不受影响。
const DefaultSinkTimeoutMs = 5000

// SinkClient 是存储节点 SinkBlock 端点客户端的窄接口（D76）：storageapi.BlockStoreClient
// 满足本接口，测试注入桩实现。
type SinkClient interface {
	SinkBlock(ctx context.Context, in *storageapi.SinkBlockRequest, opts ...grpc.CallOption) (*storageapi.SinkBlockResponse, error)
}

// SinkOption 注入 SinkDispatcher 依赖。
type SinkOption func(*SinkDispatcher)

// WithSinkTimeout 注入单次下发时限（D76）。
func WithSinkTimeout(d time.Duration) SinkOption {
	return func(disp *SinkDispatcher) { disp.timeout = d }
}

// WithSinkLog 注入日志器。
func WithSinkLog(l *telemetry.Logger) SinkOption {
	return func(disp *SinkDispatcher) { disp.log = l }
}

// SinkDispatcher 把保留决策输出的沉远层块三段键下发到存储节点 SinkBlock 端点
// （D76）：按节点标识持有端点客户端，三段键逐节点发出，持有该块近层副本的
// 节点受理即执行下沉（D50），其余节点本地无该块按受理完成返回不下沉；下发
// 失败记日志不重试，保留查询响应不受下发耗时与失败影响。
type SinkDispatcher struct {
	// nodeID 是决策服务自身节点标识，随下发请求携带供链路排查，不承担目标
	// 寻址（storage.proto SinkBlockRequest 口径）。
	nodeID string
	// timeout 是单次下发时限（D76）。
	timeout time.Duration
	// clients 是节点标识到 SinkBlock 端点客户端的注册表（D76），装配注入。
	clients map[string]SinkClient
	log     *telemetry.Logger
}

// NewSinkDispatcher 建立下发模块（D76）：单次下发时限缺省 DefaultSinkTimeoutMs
// 毫秒，客户端注册表按节点标识装配注入，空注册表派发为空操作。
func NewSinkDispatcher(nodeID string, clients map[string]SinkClient, opts ...SinkOption) *SinkDispatcher {
	d := &SinkDispatcher{
		nodeID:  nodeID,
		timeout: DefaultSinkTimeoutMs * time.Millisecond,
		clients: clients,
		log:     telemetry.New(),
	}
	for _, opt := range opts {
		opt(d)
	}
	return d
}

// Dispatch 异步派发一次下沉下发（D76）：块三段键逐节点在后台发到 SinkBlock 端点，
// 派发后立即返回，调用方不等下发结果；下发失败记日志不重试。会话编号随打点
// 携带供链路对账。nil 接收方、空块清单或空客户端注册表为空操作。
func (d *SinkDispatcher) Dispatch(session string, keys []index.Key) {
	if d == nil || len(keys) == 0 || len(d.clients) == 0 {
		return
	}
	go d.dispatch(context.Background(), session, keys)
}

// dispatch 同步执行逐节点逐块下发（D76）：每块独立限时，失败记日志继续后续
// 块，单节点或单块失败不影响其余节点与其余块；节点按标识排序遍历保持打点
// 顺序稳定。
func (d *SinkDispatcher) dispatch(ctx context.Context, session string, keys []index.Key) {
	nodes := make([]string, 0, len(d.clients))
	for node := range d.clients {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	for _, node := range nodes {
		for _, key := range keys {
			start := time.Now()
			cctx, cancel := context.WithTimeout(ctx, d.timeout)
			// 下发报文三段键必携，旧裸哈希字段并行回填供调用点切换期对账。
			_, err := d.clients[node].SinkBlock(cctx, &storageapi.SinkBlockRequest{
				NodeId:    d.nodeID,
				BlockKey:  key.ToBlockKey(),
				BlockHash: key.BlockHash,
			})
			cancel()
			f := telemetry.Fields{
				NodeID:     node,
				Session:    session,
				Entries:    1,
				DurationMs: time.Since(start).Milliseconds(),
			}
			if err != nil {
				f.Result = "error"
				f.Reason = "block " + key.String() + ": " + err.Error()
				d.log.Warn("sink dispatch failed", f)
				continue
			}
			f.Result = "ok"
			d.log.Info("sink dispatch", f)
		}
	}
}
