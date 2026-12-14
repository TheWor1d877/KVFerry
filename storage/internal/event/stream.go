package event

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/metadata"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// StreamOptions 是事件流客户端可注入参数（D41、D47、D315、D318）：断线重试
// 初始退避、退避上限、发送轮询间隔与决策 RPC token；测试注入短值替代真实等待。
// Backoff 在连接建立后断开时从初值重算，连续打开流失败时按两倍递增到 MaxBackoff；
// Token 非空时 StreamEvents 打开流前附加 authorization: Bearer metadata。
type StreamOptions struct {
	Backoff    time.Duration
	MaxBackoff time.Duration
	Tick       time.Duration
	Token      string
}

const (
	defaultBackoff    = time.Second
	defaultMaxBackoff = 2 * time.Second
	defaultTick       = 100 * time.Millisecond
)

// Stream 是 StreamEvents 客户端（D41、D47）：事件按 seq 顺序出网，决策回确认序号推进
// 续传位点，断线后从决策确认的 seq 之后续传；连接断开时把 offline 事件写进缓冲。
// 传输连接经 api.StorageReporterClient 注入，测试用 bufconn。
type Stream struct {
	nodeID     string
	buf        *Buffer
	client     api.StorageReporterClient
	log        *telemetry.Logger
	backoff    time.Duration
	maxBackoff time.Duration
	tick       time.Duration
	token      string
	synced     atomic.Bool
}

// NewStream 建立事件流客户端（D41、D47）。
func NewStream(nodeID string, buf *Buffer, client api.StorageReporterClient, log *telemetry.Logger, opts StreamOptions) *Stream {
	if log == nil {
		log = telemetry.New()
	}
	if opts.Backoff <= 0 {
		opts.Backoff = defaultBackoff
	}
	if opts.MaxBackoff <= 0 {
		opts.MaxBackoff = defaultMaxBackoff
	}
	if opts.MaxBackoff < opts.Backoff {
		opts.MaxBackoff = opts.Backoff
	}
	if opts.Tick <= 0 {
		opts.Tick = defaultTick
	}
	return &Stream{
		nodeID:     nodeID,
		buf:        buf,
		client:     client,
		log:        log,
		backoff:    opts.Backoff,
		maxBackoff: opts.MaxBackoff,
		tick:       opts.Tick,
		token:      opts.Token,
	}
}

// ErrOpenFailed 是连接从未建立（open event stream 失败）的哨兵：Run 据此跳过
// offline 入缓冲（D47 offline 是断线语义，连接未建立时无断线可言；装置轮转
// 期间决策按轮重启，重试窗口可达数十秒，逐秒写 offline 会挤占环形缓冲把
// 未确认事件覆盖丢失，触发不必要的 resync）。
var ErrOpenFailed = errors.New("event stream open failed")

// Run 驱动事件流（D47、D318）：断线后写 offline 事件、记日志并按退避重连，重连先
// 补传事件；连接建立后再次断开的等待从初始退避起算，连续打开流失败时等待按两倍
// 递增到上限。ctx 取消即退出，退出不写 offline。
func (s *Stream) Run(ctx context.Context) {
	retry := int64(0)
	delay := s.backoff
	for {
		err := s.connectOnce(ctx, retry)
		if ctx.Err() != nil {
			return
		}
		retry++
		reason := "unknown"
		if err != nil {
			reason = err.Error()
		}
		established := err == nil || !errors.Is(err, ErrOpenFailed)
		// offline 只承载断线语义：连接建立后中断才写，open 失败的重试不写。
		if established {
			s.buf.Offline(reason)
			delay = s.backoff
		}
		s.log.Warn("event stream disconnected", telemetry.Fields{
			NodeID: s.nodeID,
			Seq:    s.buf.Acked(),
			Retry:  retry,
			Reason: reason,
			Result: "disconnected",
		})
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if !established {
			delay = nextStreamBackoff(delay, s.maxBackoff)
		}
	}
}

// nextStreamBackoff 返回下一轮重连等待时长（D318）：当前等待按两倍增长并夹在上限。
func nextStreamBackoff(current, max time.Duration) time.Duration {
	if current <= 0 {
		current = defaultBackoff
	}
	if max <= 0 {
		max = defaultMaxBackoff
	}
	if current >= max {
		return max
	}
	next := current * 2
	if next <= 0 || next > max {
		return max
	}
	return next
}

// connectOnce 走一次连接生命周期（D41）：建立流后重置发送位点从确认位点补传，
// 发送与接收各占一个 goroutine，任一侧失败即断开返回。
func (s *Stream) connectOnce(ctx context.Context, retry int64) error {
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// 连接建立即带节点标识（D320）：metadata 随 RPC 打开发送，空缓冲也有值，
	// 服务端据此在流入口绑定节点，不依赖首条事件。
	streamCtx = metadata.AppendToOutgoingContext(streamCtx, "x-kvferry-node-id", s.nodeID)
	if s.token != "" {
		streamCtx = metadata.AppendToOutgoingContext(streamCtx, "authorization", "Bearer "+s.token)
	}
	stream, err := s.client.StreamEvents(streamCtx)
	if err != nil {
		return fmt.Errorf("%w: open event stream: %v", ErrOpenFailed, err)
	}
	s.buf.ResetSent()
	// 首次补传未完成前心跳不报清单，保证重连后先补传事件再上报清单（D47）。
	s.synced.Store(false)
	s.log.Info("event stream connected", telemetry.Fields{
		NodeID: s.nodeID,
		Seq:    s.buf.Acked(),
		Retry:  retry,
		Result: "connected",
	})
	errCh := make(chan error, 2)
	go s.sendLoop(stream, streamCtx, errCh)
	go s.recvLoop(stream, errCh)
	select {
	case <-ctx.Done():
		_ = stream.CloseSend()
		return ctx.Err()
	case e := <-errCh:
		if e == nil {
			e = fmt.Errorf("event stream closed")
		}
		return e
	}
}

func (s *Stream) sendLoop(stream api.StorageReporter_StreamEventsClient, ctx context.Context, errCh chan<- error) {
	ticker := time.NewTicker(s.tick)
	defer ticker.Stop()
	first := true
	lastResync := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pending, resync := s.buf.Take()
			if resync != lastResync {
				s.log.Info("debug resync changed", telemetry.Fields{
					NodeID: s.nodeID,
					Seq:    s.buf.Acked(),
					Reason: fmt.Sprintf("resync=%v pending=%d", resync, len(pending)),
					Result: "ok",
				})
				lastResync = resync
			}
			for _, ev := range pending {
				// Take 返回的指针对象由发送方独占，resync 标志按当前缓冲状态写入（D47）。
				ev.Resync = resync
				if err := stream.Send(ev); err != nil {
					errCh <- err
					return
				}
			}
			if first {
				// 当前连接首轮发送完成：确认位点之后的存量事件已全部出网（D47）。
				first = false
				s.synced.Store(true)
			}
		}
	}
}

// Synced 报告当前连接是否已完成首次补传（D47）：连接建立后为 false，首轮发送完成后为
// true，断线重连重新置 false；心跳在上报清单前读取，保证重连后先补传事件再上报清单。
func (s *Stream) Synced() bool { return s.synced.Load() }

func (s *Stream) recvLoop(stream api.StorageReporter_StreamEventsClient, errCh chan<- error) {
	for {
		ack, err := stream.Recv()
		if err != nil {
			errCh <- err
			return
		}
		s.buf.Confirm(ack.GetLastConfirmedSeq())
	}
}
