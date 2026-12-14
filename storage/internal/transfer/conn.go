package transfer

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

const (
	// defaultReadTimeout 是单次读的上限。不设读超时，半开连接会一直挂在
	// io.ReadFull 上，连接与 goroutine 都收不回来；60 秒覆盖 8 MiB 块的
	// 回环与跨机往返，又不至于让死连接长期占位。
	defaultReadTimeout = 60 * time.Second
	// defaultKeepAlivePeriod 是 TCP 保活间隔。对端进程被强杀时内核按这个间隔
	// 探测，配合读超时在一两分钟内发现断链并回收连接。
	defaultKeepAlivePeriod = 30 * time.Second
)

// Handler 处理一条已解码的帧。发送端在实现里接发送逻辑；返回非 nil 表示该连接
// 无法继续，Server 关闭连接并记日志。
type Handler interface {
	HandleFrame(connID string, f Frame) error
}

// HandlerFunc 把函数适配成 Handler。
type HandlerFunc func(connID string, f Frame) error

// HandleFrame 实现 Handler。
func (h HandlerFunc) HandleFrame(connID string, f Frame) error { return h(connID, f) }

// ConnRegistry 是 Handler 的可选扩展：需要向请求方写回数据帧的发送端用它拿到
// 连接对象。Server 在连接建立与断开时回调，既有 Handler 行为不变。
type ConnRegistry interface {
	RegisterConn(connID string, c net.Conn)
	UnregisterConn(connID string)
}

// ExchangeHandler 处理 QP 参数交换连接（D184）：连接首 4 字节命中交换魔数时，
// Server 在解码 88 字节帧之前把连接转交该处理函数。返回非 nil 表示交换失败。
type ExchangeHandler func(net.Conn) error

// AuthVerifier 校验数据通道 Bearer token（D316）。
type AuthVerifier interface {
	Verify(token string) bool
}

// Server 是发送端的数据通道监听。每条连接一个 goroutine 跑读循环，解码后的帧
// 交给 Handler；Server 不做业务应答，数据帧回发送属于发送端。
type Server struct {
	maxBlockBytes uint32
	handler       Handler
	log           *telemetry.Logger
	authRequired  bool
	verifier      AuthVerifier

	mu       sync.Mutex
	ln       net.Listener
	conns    map[net.Conn]struct{}
	closed   bool
	exchange ExchangeHandler

	connSeq atomic.Uint64
	wg      sync.WaitGroup
}

// New 建立数据通道服务。handler 取 nil 时帧被丢弃，用于只验连接的场景。
func New(maxBlockBytes uint32, handler Handler, log *telemetry.Logger) *Server {
	if handler == nil {
		handler = HandlerFunc(func(string, Frame) error { return nil })
	}
	if log == nil {
		log = telemetry.New()
	}
	return &Server{
		maxBlockBytes: maxBlockBytes,
		handler:       handler,
		log:           log,
		conns:         make(map[net.Conn]struct{}),
	}
}

// SetExchange 注入交换连接处理函数（D184）：rdma 路径装配后由装配方注入
// ServeExchange；未注入时首字节命中交换魔数的连接按坏帧关闭。
func (s *Server) SetExchange(h ExchangeHandler) {
	s.mu.Lock()
	s.exchange = h
	s.mu.Unlock()
}

func (s *Server) exchangeHandler() ExchangeHandler {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.exchange
}

// SetAuth 配置连接鉴权（D316）：required 为 true 时每条连接的首个数据帧必须是
// 鉴权帧，token 不在白名单即断开；required 为 false 时不要求鉴权帧。
func (s *Server) SetAuth(required bool, verifier AuthVerifier) {
	s.mu.Lock()
	s.authRequired = required
	s.verifier = verifier
	s.mu.Unlock()
}

func (s *Server) authConfig() (bool, AuthVerifier) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.authRequired, s.verifier
}

// Listen 在 addr 上监听并阻塞服务，直到 Close 被调用。需要读取实际监听地址
// （端口取 0 的场景）时用 Serve 接收已打开的 listener。
func (s *Server) Listen(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

// Serve 接受连接直到 listener 关闭，每条连接一个 goroutine。Close 之后 Accept
// 返回的错误按正常退出处理，返回 nil。
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = ln.Close()
		return nil
	}
	s.ln = ln
	s.mu.Unlock()

	for {
		c, err := ln.Accept()
		if err != nil {
			if s.isClosed() {
				return nil
			}
			return err
		}
		s.track(c)
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.readLoop(c)
		}()
	}
}

// Addr 返回当前监听地址，尚未开始监听时返回 nil。
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return nil
	}
	return s.ln.Addr()
}

// ActiveConns 返回当前活跃连接数，关停后用零值判断连接已全部回收。
func (s *Server) ActiveConns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

// Close 关闭 listener 与所有活跃连接，并等待读循环退出，可重复调用。
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.wg.Wait()
		return nil
	}
	s.closed = true
	ln := s.ln
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}
	for _, c := range conns {
		_ = c.Close()
	}
	s.wg.Wait()
	return nil
}

func (s *Server) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *Server) track(c net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		_ = c.Close()
		return
	}
	s.conns[c] = struct{}{}
}

func (s *Server) drop(c net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.conns, c)
}

// readLoop 按 88 字节读满定长头，拿到类型与长度后读数据区，再交给 Decode。
// 解码错误或 IO 错误一律关闭连接并记日志，连接断开后这个 goroutine 退出，
// 该连接上后续的帧不会再交给 Handler。
func (s *Server) readLoop(c net.Conn) {
	connID := fmt.Sprintf("%s#%d", remoteAddr(c), s.connSeq.Add(1))
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(defaultKeepAlivePeriod)
		// 层段数据帧前有独立的小请求帧，Nagle 会把小帧压到前一段被确认后；
		// 单连接逐段流水需要小帧立即出站（D58）。
		_ = tc.SetNoDelay(true)
	}
	// 需要写回数据帧的 Handler 通过这个可选接口拿连接；未实现时与既有行为一致。
	if reg, ok := s.handler.(ConnRegistry); ok {
		reg.RegisterConn(connID, c)
		defer reg.UnregisterConn(connID)
	}
	defer func() {
		s.drop(c)
		_ = c.Close()
	}()

	br := bufio.NewReader(c)
	authRequired, verifier := s.authConfig()
	authenticated := !authRequired
	for {
		_ = c.SetReadDeadline(time.Now().Add(defaultReadTimeout))
		peek, err := br.Peek(4)
		if err != nil {
			s.logDisconnect(connID, "", err)
			return
		}
		// 鉴权帧必须是连接上的首帧，先于交换前导与 88 字节业务帧（D316）：
		// 缺失、格式错误或 token 不符都断开，交换连接与数据帧连接同一口径。
		if !authenticated {
			if !matchAuthMagic(peek) {
				s.logAuthRejected(connID, "missing_token", "")
				return
			}
			token, err := readAuthFrame(br, c)
			if err != nil {
				s.logAuthRejected(connID, "invalid_auth_frame", "")
				return
			}
			if verifier == nil || !verifier.Verify(token) {
				s.logAuthRejected(connID, "unknown_token", tokenDigest(token))
				return
			}
			authenticated = true
			continue
		}
		// 鉴权通过后 peek 4 字节区分交换连接与数据帧（D184）：命中交换魔数时
		// 把连接（连同已缓冲字节）转交交换处理，否则按 88 字节帧继续解码。
		if matchExchangeMagic(peek) {
			if handler := s.exchangeHandler(); handler != nil {
				exchangeErr := handler(&bufferedConn{Conn: c, r: br})
				if exchangeErr != nil {
					s.log.Warn("transfer exchange failed", telemetry.Fields{
						ConnID: connID,
						Path:   "rdma",
						Result: "failed",
						Reason: exchangeErr.Error(),
					})
				}
				return
			}
		}
		head := make([]byte, FrameHeaderSize)
		if _, err := io.ReadFull(br, head); err != nil {
			s.logDisconnect(connID, "", err)
			return
		}
		h, err := decodeHeader(head)
		if err != nil {
			s.logDisconnect(connID, frameTypeName(head[4]), err)
			return
		}
		typ := frameTypeName(h.Type)

		buf := head
		if h.Type == FrameData && h.Length > 0 {
			// 长度先按上限判定再分配，对端伪造大 length 不会拖垮进程。
			if h.Length > s.maxBlockBytes {
				s.logDisconnect(connID, typ, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, h.Length, s.maxBlockBytes))
				return
			}
			data := make([]byte, h.Length)
			_ = c.SetReadDeadline(time.Now().Add(defaultReadTimeout))
			if _, err := io.ReadFull(br, data); err != nil {
				s.logDisconnect(connID, typ, err)
				return
			}
			buf = make([]byte, 0, FrameHeaderSize+len(data))
			buf = append(buf, head...)
			buf = append(buf, data...)
		}

		f, err := Decode(buf, s.maxBlockBytes)
		if err != nil {
			s.logDisconnect(connID, typ, err)
			return
		}

		s.log.Info("transfer frame received", telemetry.Fields{
			ConnID:    connID,
			FrameType: typ,
			BlockHash: f.BlockID,
			Bytes:     int64(len(f.Data)),
			Result:    "ok",
		})
		if err := s.handler.HandleFrame(connID, f); err != nil {
			s.log.Warn("transfer handler failed", telemetry.Fields{
				ConnID:    connID,
				FrameType: typ,
				BlockHash: f.BlockID,
				StateFrom: "connected",
				StateTo:   "closed",
				Result:    "failed",
				Reason:    err.Error(),
			})
			return
		}
	}
}

// logDisconnect 记录连接关闭。正常 EOF 与本地关停记 info，其余 IO 与解码错误
// 记 warn；state_from 与 state_to 固定为 connected 到 closed。
func (s *Server) logDisconnect(connID, frameType string, err error) {
	f := telemetry.Fields{
		ConnID:    connID,
		FrameType: frameType,
		StateFrom: "connected",
		StateTo:   "closed",
		Reason:    err.Error(),
	}
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		f.Result = "closed"
		s.log.Info("transfer connection closed", f)
		return
	}
	f.Result = "failed"
	s.log.Warn("transfer connection failed", f)
}

// readAuthFrame 读取并解析一条鉴权帧（D316）：8 字节头后接 token 与 CRC32C。
func readAuthFrame(br *bufio.Reader, c net.Conn) (string, error) {
	head := make([]byte, AuthHeaderSize)
	_ = c.SetReadDeadline(time.Now().Add(defaultReadTimeout))
	if _, err := io.ReadFull(br, head); err != nil {
		return "", err
	}
	if binary.BigEndian.Uint32(head[0:4]) != AuthMagic || head[4] != FrameAuth {
		return "", ErrBadMagic
	}
	length := int(binary.BigEndian.Uint16(head[6:8]))
	if length == 0 || length > AuthTokenMax {
		return "", fmt.Errorf("%w: token length %d", ErrFrameTooLarge, length)
	}
	tail := make([]byte, length+4)
	_ = c.SetReadDeadline(time.Now().Add(defaultReadTimeout))
	if _, err := io.ReadFull(br, tail); err != nil {
		return "", err
	}
	buf := make([]byte, 0, AuthHeaderSize+length+4)
	buf = append(buf, head...)
	buf = append(buf, tail...)
	return DecodeAuth(buf)
}

func matchAuthMagic(head []byte) bool {
	return len(head) >= 4 && binary.BigEndian.Uint32(head[0:4]) == AuthMagic
}

// logAuthRejected 记录数据通道鉴权失败（D316）：reason 记缺失、格式错误或 token
// 不符，token 只输出摘要前缀。
func (s *Server) logAuthRejected(connID, reason, digest string) {
	s.log.Warn("transfer auth rejected", telemetry.Fields{
		ConnID:      connID,
		Path:        "tcp",
		Result:      "unauthenticated",
		Reason:      reason,
		TokenDigest: digest,
	})
}

func tokenDigest(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:8])
}

func remoteAddr(c net.Conn) string {
	if a := c.RemoteAddr(); a != nil {
		return a.String()
	}
	return "unknown"
}

func frameTypeName(t uint8) string {
	switch t {
	case FrameRequest:
		return "request"
	case FrameData:
		return "data"
	case FrameAck:
		return "ack"
	case FrameAuth:
		return "auth"
	}
	return fmt.Sprintf("unknown(%d)", t)
}

// bufferedConn 让交换处理继续读取 peek 之后已进 bufio 的字节（D184）：读走
// bufio 缓冲，写与期限沿用底层连接。
type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (b *bufferedConn) Read(p []byte) (int, error) { return b.r.Read(p) }
