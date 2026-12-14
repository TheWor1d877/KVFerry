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
	"github.com/TheWor1d877/KVFerry/storage/internal/block"
	"github.com/TheWor1d877/KVFerry/storage/internal/event"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/spec"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// ErrNoRing 表示环上没有节点（D42、D50）：远端角色 members 为空时不会建环，
// 环上的放置与回退读无目标可落。
var ErrNoRing = errors.New("remote ring has no node")

// ErrNoEntry 表示本地角色没有配置入口地址（D281）：下沉与回源都无入口可试。
var ErrNoEntry = errors.New("remote entry list is empty")

// Dialer 建立到远端节点的传输连接（D50）：返回 BlockStore 客户端与连接释放函数。
// 远端节点复用 BlockStore 服务语义：对端收到 PutBlock 即同键幂等覆盖，GetBlock 读回。
// 真实跨机传输未定，测试注入 bufconn 连接，装配方注入 gRPC 连接。
type Dialer func(addr string) (api.BlockStoreClient, func() error, error)

// Options 是 Client 构造选项。
type Options struct {
	// NodeID 是本存储节点编号，随事件与远端请求携带（D47）。
	NodeID string
	// Members 是远端角色的环成员地址（D281、D282），非空时建环。
	Members []string
	// Entries 是本地角色的入口地址列表（D281），按顺序尝试，非空时不建环。
	Entries []string
	// NodeSpec 是本节点 KV 口径（D44），随远端请求携带，全集群口径一致。
	NodeSpec spec.KVCacheSpec
	// Dial 为传输注入；nil 时用不加密 gRPC 连接（D50）。
	Dial Dialer
	// TLS 是到远端节点的客户端 TLS 配置（D283）；nil 时保持不加密连接。
	TLS *tls.Config
	// Token 是节点互调携带的 Bearer token（D283）：auth_required=true 时远端
	// 节点按同一份白名单校验；空串不附 metadata，保持明文缺省行为。
	Token string
	// Emit 是事件发射回调，demote 事件经它发布（D47）。
	Emit segment.EmitFunc
	// ReplicationFactor 是远端副本数（D281），缺省与小于 1 时按 1 处理。
	ReplicationFactor int
	// MinAck 是入口写判定成功所需的最少确认副本数（D281），缺省与小于 1 时按 1 处理。
	MinAck int
	// DataDir 是节点数据目录，成员快照 remote-ring.json 落在该目录下（D282）；
	// 快照读写由装配方执行，客户端不触碰文件。
	DataDir string
	// MaxMessageBytes 是单条 gRPC 消息收发上限（D40）：块字节随 FetchBlock 与
	// GetBlock 回传，客户端默认 4 MiB 上限收不下大于该值的块。非正数按 4 MiB 处理。
	MaxMessageBytes int
	// Log 为结构化日志器，nil 时用默认 stdout 日志器。
	Log *telemetry.Logger
}

type peerConn struct {
	client api.BlockStoreClient
	close  func() error
}

// Client 是远端块服务客户端（D281）：本地角色经入口写读，远端角色按环放置与回退读。
type Client struct {
	nodeID  string
	spec    spec.KVCacheSpec
	ring    *Ring
	entries []string
	dial    Dialer
	emit    segment.EmitFunc
	rf      int
	minAck  int
	token   string
	log     *telemetry.Logger

	mu    sync.Mutex
	conns map[string]*peerConn
}

// New 建立远端块服务客户端（D281、D282）：Members 非空时按成员建环，Entries
// 非空时只保存入口地址，两条路径互斥由配置校验保证。
func New(opts Options) *Client {
	if opts.Log == nil {
		opts.Log = telemetry.New()
	}
	dial := opts.Dial
	maxMsg := opts.MaxMessageBytes
	if maxMsg <= 0 {
		maxMsg = 4 << 20
	}
	if dial == nil {
		tlsConfig := opts.TLS
		dial = func(addr string) (api.BlockStoreClient, func() error, error) {
			return dialWithTLS(addr, tlsConfig, maxMsg)
		}
	}
	rf := opts.ReplicationFactor
	if rf < 1 {
		rf = 1
	}
	minAck := opts.MinAck
	if minAck < 1 {
		minAck = 1
	}
	var ring *Ring
	if len(opts.Members) > 0 {
		ring = NewRing(opts.Members, opts.Log)
	}
	return &Client{
		nodeID:  opts.NodeID,
		spec:    opts.NodeSpec,
		ring:    ring,
		entries: append([]string(nil), opts.Entries...),
		dial:    dial,
		emit:    opts.Emit,
		rf:      rf,
		minAck:  minAck,
		token:   opts.Token,
		log:     opts.Log,
		conns:   make(map[string]*peerConn),
	}
}

// HasRing 报告客户端是否按成员建环（D281）：本地角色入口客户端不建环。
func (c *Client) HasRing() bool {
	return c.ring != nil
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

// keyProto 把三段键规范形态转成 proto BlockKey（D312）：出站请求只带 block_key，
// 不另发裸哈希；解不出三段时返回 nil，由对端按 InvalidArgument 拒绝。
func keyProto(key string) *api.BlockKey {
	k, err := block.ParseKey(key)
	if err != nil {
		return nil
	}
	return k.ToProto()
}

// StoreEntry 是本地角色的下沉入口（D281）：按 RemoteEntry 顺序尝试入口的 StoreBlock，
// 首个成功即返回入口回传的 acks；全部入口不可达或回失败时返回最后一条错误，块留本地。
// key 取三段键规范形态（D312）。
func (c *Client) StoreEntry(ctx context.Context, blockHash string, data []byte) (int, error) {
	if len(c.entries) == 0 {
		return 0, ErrNoEntry
	}
	start := time.Now()
	bestAcks := 0
	var lastErr error
	pk := keyProto(blockHash)
	for _, entry := range c.entries {
		pc, err := c.peer(entry)
		if err != nil {
			lastErr = err
			continue
		}
		resp, err := pc.client.StoreBlock(c.authContext(ctx), &api.StoreBlockRequest{
			NodeId:    c.nodeID,
			BlockKey:  pk,
			Spec:      toProtoSpec(c.spec),
			BlockData: data,
		})
		if err != nil {
			lastErr = err
			continue
		}
		if int(resp.GetAcks()) > bestAcks {
			bestAcks = int(resp.GetAcks())
		}
		if resp.GetSuccess() {
			c.log.Info("entry store completed", telemetry.Fields{
				NodeID:     c.nodeID,
				BlockHash:  blockHash,
				Target:     entry,
				Acks:       bestAcks,
				DurationMs: time.Since(start).Milliseconds(),
				Result:     "sunk",
				Layer:      "remote",
				Bytes:      int64(len(data)),
			})
			return bestAcks, nil
		}
		lastErr = fmt.Errorf("entry %s returned success=false with acks %d", entry, resp.GetAcks())
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no remote entry accepted block %s", blockHash)
	}
	c.log.Warn("entry store failed", telemetry.Fields{
		NodeID:     c.nodeID,
		BlockHash:  blockHash,
		Acks:       bestAcks,
		DurationMs: time.Since(start).Milliseconds(),
		Result:     "fallback",
		Reason:     lastErr.Error(),
		Layer:      "remote",
		Bytes:      int64(len(data)),
	})
	return bestAcks, lastErr
}

// FetchEntry 是本地角色的回源入口（D281）：按 RemoteEntry 顺序尝试 FetchBlock，
// 首个命中即返回；全部不可达或未命中按 miss 返回。
func (c *Client) FetchEntry(ctx context.Context, blockHash string) ([]byte, bool) {
	if len(c.entries) == 0 {
		return nil, false
	}
	start := time.Now()
	pk := keyProto(blockHash)
	for _, entry := range c.entries {
		pc, err := c.peer(entry)
		if err != nil {
			continue
		}
		resp, err := pc.client.FetchBlock(c.authContext(ctx), &api.FetchBlockRequest{
			NodeId:   c.nodeID,
			BlockKey: pk,
		})
		if err != nil || !resp.GetHit() {
			continue
		}
		c.log.Info("entry fetch completed", telemetry.Fields{
			NodeID:     c.nodeID,
			BlockHash:  blockHash,
			Target:     entry,
			DurationMs: time.Since(start).Milliseconds(),
			Result:     "hit",
			Layer:      "remote",
			Bytes:      int64(len(resp.GetBlockData())),
		})
		return resp.GetBlockData(), true
	}
	c.log.Warn("entry fetch missed", telemetry.Fields{
		NodeID:     c.nodeID,
		BlockHash:  blockHash,
		DurationMs: time.Since(start).Milliseconds(),
		Result:     "miss",
		Layer:      "remote",
	})
	return nil, false
}

// PlaceBlock 是远端角色的入口写（D281）：按块哈希环取 rf 个不同目标并行 PutBlock，
// 成功数不小于 min_ack 回成功；成功数等于目标数记 sunk，大于等于 min_ack 但不足
// 目标数记 partial，不足 min_ack 记 fallback。日志带 acks、rf、min_ack、result 与耗时。
func (c *Client) PlaceBlock(ctx context.Context, blockHash string, data []byte) (int, error) {
	if c.ring == nil {
		return 0, ErrNoRing
	}
	targets := c.ring.Replicas(blockHash, c.rf)
	if len(targets) == 0 {
		return 0, ErrNoRing
	}
	start := time.Now()
	ok := make([]bool, len(targets))
	errs := make([]error, len(targets))
	var wg sync.WaitGroup
	for i, target := range targets {
		wg.Add(1)
		go func(i int, target string) {
			defer wg.Done()
			errs[i] = c.PutBlock(ctx, target, blockHash, data)
			ok[i] = errs[i] == nil
		}(i, target)
	}
	wg.Wait()

	succeeded := make([]string, 0, len(targets))
	failed := make([]string, 0, len(targets))
	reasons := make([]string, 0, len(targets))
	for i, target := range targets {
		if ok[i] {
			succeeded = append(succeeded, target)
			continue
		}
		failed = append(failed, target)
		reasons = append(reasons, target+": "+errs[i].Error())
	}
	acks := len(succeeded)
	result := "fallback"
	if acks >= c.minAck {
		result = "partial"
		if acks == len(targets) {
			result = "sunk"
		}
	}
	fields := telemetry.Fields{
		NodeID:            c.nodeID,
		BlockHash:         blockHash,
		Target:            strings.Join(succeeded, ","),
		Acks:              acks,
		MinAck:            c.minAck,
		ReplicationFactor: c.rf,
		DurationMs:        time.Since(start).Milliseconds(),
		Result:            result,
		Layer:             "remote",
		Bytes:             int64(len(data)),
	}
	if acks >= c.minAck {
		c.log.Info("storage sink", fields)
		c.emitDemote(blockHash)
		return acks, nil
	}
	if fields.Target == "" {
		fields.Target = strings.Join(failed, ",")
	}
	fields.Reason = strings.Join(reasons, "; ")
	c.log.Warn("storage sink", fields)
	return acks, fmt.Errorf("sink acks %d below min_ack %d", acks, c.minAck)
}

// FetchRing 是远端角色的入口读（D281）：按环顺序先查第一目标，未命中向其余成员
// 逐个回退，首个命中即返回；全部未命中按 miss 返回。日志带 first_target、fallback、
// result 与耗时。
func (c *Client) FetchRing(ctx context.Context, blockHash string) ([]byte, bool) {
	if c.ring == nil {
		return nil, false
	}
	targets := c.ring.Replicas(blockHash, len(c.ring.Nodes()))
	if len(targets) == 0 {
		return nil, false
	}
	start := time.Now()
	first := targets[0]
	fallback := 0
	for i, target := range targets {
		if data, ok := c.getBlockFrom(ctx, target, blockHash); ok {
			if i > 0 {
				fallback = i
			}
			c.log.Info("storage fetch", telemetry.Fields{
				NodeID:      c.nodeID,
				BlockHash:   blockHash,
				Target:      target,
				FirstTarget: first,
				Fallback:    fallback,
				DurationMs:  time.Since(start).Milliseconds(),
				Result:      "hit",
				Layer:       "remote",
				Bytes:       int64(len(data)),
			})
			return data, true
		}
	}
	if len(targets) > 1 {
		fallback = len(targets) - 1
	}
	c.log.Warn("storage fetch", telemetry.Fields{
		NodeID:      c.nodeID,
		BlockHash:   blockHash,
		FirstTarget: first,
		Fallback:    fallback,
		DurationMs:  time.Since(start).Milliseconds(),
		Result:      "miss",
		Layer:       "remote",
	})
	return nil, false
}

// getBlockFrom 从指定成员读块（D281）：连接或对端读失败都按未命中返回，供回退读逐成员尝试。
func (c *Client) getBlockFrom(ctx context.Context, target, blockHash string) ([]byte, bool) {
	pc, err := c.peer(target)
	if err != nil {
		return nil, false
	}
	pk := keyProto(blockHash)
	resp, err := pc.client.GetBlock(c.authContext(ctx), &api.GetBlockRequest{BlockKey: pk, Spec: toProtoSpec(c.spec)})
	if err != nil {
		return nil, false
	}
	return resp.GetBlockData(), true
}

// PutBlock 把块字节写到指定远端节点（D281）：连接建立失败或对端写失败都按错误
// 返回，供多副本放置与迁移复用。
func (c *Client) PutBlock(ctx context.Context, target, blockHash string, data []byte) error {
	pc, err := c.peer(target)
	if err != nil {
		return err
	}
	pk := keyProto(blockHash)
	_, err = pc.client.PutBlock(c.authContext(ctx), &api.PutBlockRequest{
		NodeId:    c.nodeID,
		BlockKey:  pk,
		Spec:      toProtoSpec(c.spec),
		BlockData: data,
	})
	return err
}

// authContext 在配置了远端 token 时附 Bearer metadata（D283）：对端按同一份
// token 白名单校验；token 为空时原样返回，不改变明文缺省行为。
func (c *Client) authContext(ctx context.Context) context.Context {
	if c.token == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+c.token)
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

// dialWithTLS 建立到远端节点的 gRPC 连接（D50、D283）：tlsConfig 为 nil 时走
// 不加密连接，非 nil 时用同一 CA 与客户端证书做 mTLS。收发上限按 maxMsg 设置，
// 让大于默认 4 MiB 的块字节能随 GetBlock 回传（D40）。
func dialWithTLS(addr string, tlsConfig *tls.Config, maxMsg int) (api.BlockStoreClient, func() error, error) {
	creds := insecure.NewCredentials()
	if tlsConfig != nil {
		creds = credentials.NewTLS(tlsConfig)
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(maxMsg),
			grpc.MaxCallSendMsgSize(maxMsg),
		))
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
