package remote

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/event"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/spec"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// ErrNoRing 表示环上没有节点（D42、D50）：remote_nodes 缺省空表示不启用远端块服务，
// 空环上的下沉与远端读无目标可落。
var ErrNoRing = errors.New("remote ring has no node")

// ReasonSinkDiscard 是两侧写失败丢弃事件的原因取值（D47、D51）。
const ReasonSinkDiscard = "sink_fallback_failed"

// Dialer 建立到远端节点的传输连接（D50）：返回 BlockStore 客户端与连接释放函数。
// 远端节点复用 BlockStore 服务语义：对端收到 PutBlock 即同键幂等覆盖，GetBlock 读回。
// 真实跨机传输未定，测试注入 bufconn 连接，装配方注入 gRPC 连接。
type Dialer func(addr string) (api.BlockStoreClient, func() error, error)

// LocalPut 把块字节写回同主机段层（D51）：远端写失败回退落同主机由装配方接段层写入，
// 本包不触碰段层。
type LocalPut func(blockHash string, data []byte) error

// Outcome 是一次 Sink 的结果（D50、D51）。
type Outcome int

const (
	// SinkRemote 表示块已推到环上全部目标，同键在每个目标各留一份（D281、R26）。
	SinkRemote Outcome = iota + 1
	// KeepLocal 表示远端写失败回退落同主机，块留同主机（D51）。
	KeepLocal
	// Discard 表示远端与同主机都写不进，块丢弃并记事件（D51）。
	Discard
)

// Options 是 Client 构造选项。
type Options struct {
	// NodeID 是本存储节点编号，随事件与远端请求携带（D47）。
	NodeID string
	// Nodes 是 remote_nodes 节点列表（D42、D50），空列表表示不启用远端块服务。
	Nodes []string
	// NodeSpec 是本节点 KV 口径（D44），随远端请求携带，全集群口径一致。
	NodeSpec spec.KVCacheSpec
	// Dial 为传输注入；nil 时用不加密 gRPC 连接（D50）。
	Dial Dialer
	// TLS 是到远端节点的客户端 TLS 配置（D283）；nil 时保持不加密连接。
	TLS *tls.Config
	// Token 是节点互调携带的 Bearer token（D283）：auth_required=true 时远端
	// 节点按同一份白名单校验；空串不附 metadata，保持明文缺省行为。
	Token string
	// Emit 是事件发射回调，demote 与丢弃事件经它发布（D47）。
	Emit segment.EmitFunc
	// LocalPut 为回退落同主机入口（D51）；nil 时远端写失败按丢弃处理。
	LocalPut LocalPut
	// ReplicationFactor 是远端副本数（D281），缺省与小于 1 时按 1 处理。
	ReplicationFactor int
	// DataDir 是节点数据目录，成员快照 remote-ring.json 落在该目录下（D282）；
	// 快照读写由装配方执行，客户端不触碰文件。
	DataDir string
	// Log 为结构化日志器，nil 时用默认 stdout 日志器。
	Log *telemetry.Logger
}

type peerConn struct {
	client api.BlockStoreClient
	close  func() error
}

// Client 是远端块服务客户端（D50、D51）：下沉推送、远端写入与远端读。
type Client struct {
	nodeID   string
	spec     spec.KVCacheSpec
	ring     *Ring
	dial     Dialer
	emit     segment.EmitFunc
	localPut LocalPut
	rf       int
	token    string
	log      *telemetry.Logger

	mu    sync.Mutex
	conns map[string]*peerConn
}

// New 建立远端块服务客户端并按节点列表建环（D50、R27）：环成员只在启动时构建一次。
func New(opts Options) *Client {
	if opts.Log == nil {
		opts.Log = telemetry.New()
	}
	dial := opts.Dial
	if dial == nil {
		tlsConfig := opts.TLS
		dial = func(addr string) (api.BlockStoreClient, func() error, error) {
			return dialWithTLS(addr, tlsConfig)
		}
	}
	rf := opts.ReplicationFactor
	if rf < 1 {
		rf = 1
	}
	return &Client{
		nodeID:   opts.NodeID,
		spec:     opts.NodeSpec,
		ring:     NewRing(opts.Nodes, opts.Log),
		dial:     dial,
		emit:     opts.Emit,
		localPut: opts.LocalPut,
		rf:       rf,
		token:    opts.Token,
		log:      opts.Log,
		conns:    make(map[string]*peerConn),
	}
}

// Close 释放全部远端连接。
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var firstErr error
	for target, pc := range c.conns {
		if err := pc.close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(c.conns, target)
	}
	return firstErr
}

// peer 取到目标节点的连接，未建过时经 Dialer 建立；建连失败不缓存，下次重试。
func (c *Client) peer(target string) (*peerConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if pc, ok := c.conns[target]; ok {
		return pc, nil
	}
	cl, closeFn, err := c.dial(target)
	if err != nil {
		return nil, fmt.Errorf("dial remote node %s: %w", target, err)
	}
	pc := &peerConn{client: cl, close: closeFn}
	c.conns[target] = pc
	return pc, nil
}

// Sink 把块字节连同块哈希发到 Replicas 选出的全部目标（D281）：对端按同键幂等
// 覆盖，同键在每个目标各留一份。至少一个目标写成功即返回 SinkRemote 并发一次
// demote 事件（D47）；全部目标失败回退落同主机，同主机也写不进则丢弃并记事件（D51）。
// 日志 result 按 sunk、partial、fallback 区分，带目标列表与块字节数。
func (c *Client) Sink(ctx context.Context, blockHash string, data []byte) (Outcome, error) {
	targets := c.ring.Replicas(blockHash, c.rf)
	if len(targets) == 0 {
		return 0, ErrNoRing
	}
	start := time.Now()
	succeeded := make([]string, 0, len(targets))
	failed := make([]string, 0, len(targets))
	var firstErr error
	var reasons []string
	for _, target := range targets {
		if err := c.PutBlock(ctx, target, blockHash, data); err != nil {
			failed = append(failed, target)
			reasons = append(reasons, target+": "+err.Error())
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		succeeded = append(succeeded, target)
	}
	if len(succeeded) > 0 {
		result := "sunk"
		if len(failed) > 0 {
			result = "partial"
		}
		c.log.Info("block sink completed", telemetry.Fields{
			NodeID:     c.nodeID,
			BlockHash:  blockHash,
			Target:     strings.Join(succeeded, ","),
			DurationMs: time.Since(start).Milliseconds(),
			Result:     result,
			Layer:      "remote",
			Bytes:      int64(len(data)),
		})
		c.emitDemote(blockHash)
		return SinkRemote, nil
	}
	c.log.Warn("remote sink write failed", telemetry.Fields{
		NodeID:     c.nodeID,
		BlockHash:  blockHash,
		Target:     strings.Join(failed, ","),
		DurationMs: time.Since(start).Milliseconds(),
		Result:     "fallback",
		Reason:     strings.Join(reasons, "; "),
		Layer:      "remote",
		Bytes:      int64(len(data)),
	})
	if c.localPut != nil {
		if lerr := c.localPut(blockHash, data); lerr == nil {
			return KeepLocal, nil
		}
	}
	c.emitDiscard(blockHash)
	return Discard, firstErr
}

// PutBlock 把块字节写到指定远端节点（D281）：连接建立失败或对端写失败都按错误
// 返回，供多副本下沉与迁移复用。
// authContext 在配置了远端 token 时附 Bearer metadata（D283）：对端按同一份
// token 白名单校验；token 为空时原样返回，不改变明文缺省行为。
func (c *Client) authContext(ctx context.Context) context.Context {
	if c.token == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+c.token)
}

func (c *Client) PutBlock(ctx context.Context, target, blockHash string, data []byte) error {
	pc, err := c.peer(target)
	if err != nil {
		return err
	}
	_, err = pc.client.PutBlock(c.authContext(ctx), &api.PutBlockRequest{
		NodeId:    c.nodeID,
		BlockHash: blockHash,
		Spec:      toProtoSpec(c.spec),
		BlockData: data,
	})
	return err
}

// GetRemote 按键按副本顺序读回块字节（D281）：首个成功即返回；全部目标失败按
// 未命中返回并打一条日志，带目标列表与结果。
func (c *Client) GetRemote(ctx context.Context, blockHash string) ([]byte, bool) {
	targets := c.ring.Replicas(blockHash, c.rf)
	if len(targets) == 0 {
		return nil, false
	}
	start := time.Now()
	failed := make([]string, 0, len(targets))
	var lastErr error
	for _, target := range targets {
		pc, err := c.peer(target)
		if err != nil {
			failed = append(failed, target)
			lastErr = err
			continue
		}
		resp, err := pc.client.GetBlock(c.authContext(ctx), &api.GetBlockRequest{BlockHash: blockHash, Spec: toProtoSpec(c.spec)})
		if err != nil {
			failed = append(failed, target)
			lastErr = err
			continue
		}
		return resp.GetBlockData(), true
	}
	reason := ""
	if lastErr != nil {
		reason = lastErr.Error()
	}
	c.log.Warn("remote read failed", telemetry.Fields{
		NodeID:     c.nodeID,
		BlockHash:  blockHash,
		Target:     strings.Join(failed, ","),
		DurationMs: time.Since(start).Milliseconds(),
		Result:     "miss",
		Reason:     reason,
		Layer:      "remote",
	})
	return nil, false
}

// emitDemote 发布下沉事件（D47）：demote 记下沉，经现有 EmitFunc 回调发布，登记层位转远端。
func (c *Client) emitDemote(blockHash string) {
	if c.emit == nil {
		return
	}
	c.emit(segment.Event{
		Kind:      event.KindDemote,
		NodeID:    c.nodeID,
		BlockHash: blockHash,
		Layer:     "remote",
		Reason:    "sink",
		TsMs:      time.Now().UnixMilli(),
	})
}

// emitDiscard 发布丢弃事件（D51）：远端与同主机都写不进时块从集群消失，按 evict 记驱逐
// 让索引删除登记（D47）。
func (c *Client) emitDiscard(blockHash string) {
	if c.emit == nil {
		return
	}
	c.emit(segment.Event{
		Kind:      event.KindEvict,
		NodeID:    c.nodeID,
		BlockHash: blockHash,
		Layer:     "local",
		Reason:    ReasonSinkDiscard,
		TsMs:      time.Now().UnixMilli(),
	})
}

// dialWithTLS 建立到远端节点的 gRPC 连接（D50、D283）：tlsConfig 为 nil 时走
// 不加密连接，非 nil 时用同一 CA 与客户端证书做 mTLS。
func dialWithTLS(addr string, tlsConfig *tls.Config) (api.BlockStoreClient, func() error, error) {
	creds := insecure.NewCredentials()
	if tlsConfig != nil {
		creds = credentials.NewTLS(tlsConfig)
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, nil, fmt.Errorf("grpc dial %s: %w", addr, err)
	}
	return api.NewBlockStoreClient(conn), conn.Close, nil
}

// toProtoSpec 把节点口径转成请求消息口径（D44）。
func toProtoSpec(s spec.KVCacheSpec) *api.KVSpec {
	return &api.KVSpec{
		BlockBytes:    s.BlockBytes,
		KvPrecision:   s.KVPrecision,
		BytesPerToken: s.BytesPerToken,
		AlignmentPad:  s.AlignmentPad,
	}
}
