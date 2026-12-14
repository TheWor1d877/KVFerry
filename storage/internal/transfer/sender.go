package transfer

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// 发送端哨兵错误。调用方与测试用 errors.Is 判定，Handler 返回非 nil 时
// Server 关闭连接，接收端按半块处理。
var (
	ErrBadRequest          = errors.New("transfer: bad request frame")
	ErrBlockNotFound       = errors.New("transfer: block not found")
	ErrSegmentMeta         = errors.New("transfer: segment metadata unavailable")
	ErrSegmentReused       = errors.New("transfer: segment reused for another block")
	ErrNoConn              = errors.New("transfer: connection not registered")
	ErrShortSend           = errors.New("transfer: send made no progress")
	ErrSendTimeout         = errors.New("transfer: send wait timeout")
	ErrZeroCopyUnsupported = errors.New("transfer: MSG_ZEROCOPY unsupported")
	ErrZeroCopyPinMiss     = errors.New("transfer: zerocopy pin missed")
)

// sendWaitTimeout 是内核返 EAGAIN 后等待可写的上限。阻塞语义的 sendfile 与
// sendmsg 在 Go 的非阻塞 fd 上会返回 EAGAIN，必须自己等可写，但不能无限等，
// 否则对端不读时连接会永久占住 goroutine。
const sendWaitTimeout = 60 * time.Second

// batchIdleGap 是批级聚合的空闲间隔。同一连接上相邻两块的完成时刻间隔超过
// 该值视为两批，对应接收端两次取回；批尾由下一块到达或连接断开兜底落日志。
// 纯旁路打点，聚合状态挂在既有连接读循环内，不引入同步点。
const batchIdleGap = 100 * time.Millisecond

// SegmentSource 是发送端从段层需要的只读能力（最小接口）。
// Store 实现 File、Lookup、SegmentDataCRC 与 SegmentBlockHash，本包不依赖段内部布局。
type SegmentSource interface {
	// File 返回段数据文件句柄，只读使用，调用方不得关闭。
	File() *os.File
	// Lookup 按三段键规范形态返回段号、数据偏移与块字节数。
	Lookup(blockKey string) (segmentSeq int64, dataOffset int64, blockBytes int64, ok bool)
	// KeyAt 返回块数据偏移所在段的三段键规范形态与段头裸块哈希（D313）。
	// 帧头块 id 槽只有 64 字节，发送端据请求偏移取回三段键再查段层。
	KeyAt(dataOffset int64) (key string, blockHash string, ok bool)
	// SegmentDataCRC 返回已写段的块数据 CRC32C。
	SegmentDataCRC(segmentSeq int64) (uint32, bool)
	// SegmentBlockHash 返回已写段段头记录的块哈希；段号越界、段头不可读、
	// 解码失败或状态非已写时 ok=false。发送端在按段偏移直发前据此做归属校验。
	SegmentBlockHash(segmentSeq int64) (string, bool)
}

// zeroCopySession 是一条连接的 MSG_ZEROCOPY 发送会话，平台实现见
// zerocopy_linux.go 与 zerocopy_other.go。
// Send 先 Pin 块再写帧头与数据，Pin 失败时不写任何字节，调用方可安全回退。
type zeroCopySession interface {
	Send(hash string, header, data []byte) error
	Completed() int64
	Close()
}

// zeroCopyConnOwner 由平台会话实现：登记为连接唯一会话后，Close 负责关闭连接。
type zeroCopyConnOwner interface {
	OwnConn()
}

// discardZeroCopy 停止并发首次发送产生的重复会话，不关闭共享连接。
func discardZeroCopy(zc zeroCopySession) {
	if d, ok := zc.(interface{ Discard() }); ok {
		d.Discard()
		return
	}
	zc.Close()
}

// Sender 实现数据通道的 Handler，处理数据通道上的请求帧、数据帧与确认帧。
// 一条连接一个读循环，同一连接上的发送串行；跨连接共享 DRAM LRU 与段文件。
type Sender struct {
	segments      SegmentSource
	lru           *cache.LRU
	maxBlockBytes uint32
	log           *telemetry.Logger

	// nodeID 是本存储节点标识，批级日志的 node_id 字段来源。连接接入前
	// 通过 SetNodeID 设置，与 SetLimiter 同一装配约定。
	nodeID string

	// batches 按连接聚合成功搬运批次，读循环 goroutine 独占批内字段，
	// map 访问走 mu。
	batches map[string]*sendBatch

	// limiter 只挂在数据帧发送前，nil 表示关闭限速（rate_limit_mbps=0）。
	limiter *Limiter

	// writeTimeout 是普通写路径的写期限。对端不读时 socket 缓冲填满，
	// net.Conn.Write 会无限阻塞，期限到达后按 ErrSendTimeout 失败。
	writeTimeout time.Duration

	// 三个钩子默认取平台实现，测试注入后用来断言分派、短写与 fadvise 时机。
	sendFileFn    func(conn net.Conn, file *os.File, off, length int64) (int64, error)
	fadviseFn     func(fd int, off, length int64) error
	newZeroCopyFn func(conn *net.TCPConn, lru *cache.LRU) (zeroCopySession, error)

	mu         sync.Mutex
	conns      map[string]net.Conn
	zcs        map[string]zeroCopySession
	zcDisabled map[string]bool
}

// NewSender 建立发送端。maxBlockBytes 是允许的块字节上限，与 Server 的口径一致；
// lru 命中走 zerocopy，未命中走段文件 sendfile。
func NewSender(segments SegmentSource, lru *cache.LRU, maxBlockBytes uint32, log *telemetry.Logger) *Sender {
	if log == nil {
		log = telemetry.New()
	}
	return &Sender{
		segments:      segments,
		lru:           lru,
		maxBlockBytes: maxBlockBytes,
		log:           log,
		writeTimeout:  sendWaitTimeout,
		conns:         make(map[string]net.Conn),
		zcs:           make(map[string]zeroCopySession),
		zcDisabled:    make(map[string]bool),
		batches:       make(map[string]*sendBatch),
	}
}

// SetNodeID 设置本存储节点标识，供批级日志的 node_id 字段使用。
// 应在连接接入前调用。
func (s *Sender) SetNodeID(nodeID string) {
	s.nodeID = nodeID
}

var _ Handler = (*Sender)(nil)
var _ ConnRegistry = (*Sender)(nil)

// SetLimiter 安装数据帧令牌桶；传 nil 关闭限速。应在连接接入前调用。
func (s *Sender) SetLimiter(l *Limiter) {
	s.limiter = l
}

// takeRate 在发送数据帧前取令牌，返回限速等待时长。nil 或 rate=0 不等待。
func (s *Sender) takeRate(n int64) time.Duration {
	if s.limiter == nil || n <= 0 {
		return 0
	}
	return s.limiter.Take(int(n))
}

// RegisterConn 由 Server 在连接建立时回调，发送端借此拿到连接对象。
func (s *Sender) RegisterConn(connID string, c net.Conn) {
	s.mu.Lock()
	s.conns[connID] = c
	s.mu.Unlock()
}

// UnregisterConn 由 Server 在连接断开时回调，同时回收该连接的 zerocopy 会话
// 与批级聚合残批：残批在锁内摘除、锁外落日志。
func (s *Sender) UnregisterConn(connID string) {
	s.mu.Lock()
	delete(s.conns, connID)
	delete(s.zcDisabled, connID)
	zc := s.zcs[connID]
	delete(s.zcs, connID)
	b := s.batches[connID]
	delete(s.batches, connID)
	s.mu.Unlock()
	if zc != nil {
		zc.Close()
	}
	if b != nil {
		s.emitBatch(connID, b)
	}
}

// HandleFrame 按帧类型分派：请求帧触发发送，确认帧只记日志，数据帧不处理。
// 返回非 nil 表示连接状态不可继续，由 Server 关闭连接。
func (s *Sender) HandleFrame(connID string, f Frame) error {
	switch f.Type {
	case FrameRequest:
		return s.handleRequest(connID, f)
	case FrameAck:
		result := "ok"
		if f.Result != ResultOK {
			result = "failed"
		}
		s.log.Info("transfer ack received", telemetry.Fields{
			TraceID:   telemetry.NewTraceID(connID, f.BlockID, "ack"),
			ConnID:    connID,
			BlockHash: f.BlockID,
			FrameType: "ack",
			StateFrom: "sending",
			StateTo:   "acked",
			Result:    result,
		})
		return nil
	default:
		return nil
	}
}

func (s *Sender) connFor(connID string) net.Conn {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conns[connID]
}

func (s *Sender) handleRequest(connID string, req Frame) error {
	conn := s.connFor(connID)
	if conn == nil {
		// 没有连接对象无法写回数据帧，返回错误让 Server 结束这条连接。
		s.log.Warn("transfer request without connection", telemetry.Fields{
			ConnID:    connID,
			BlockHash: req.BlockID,
			FrameType: "request",
			Result:    "failed",
			Reason:    ErrNoConn.Error(),
		})
		return ErrNoConn
	}
	return s.sendBlock(conn, connID, req)
}

// sendBlock 处理一条传输请求：先按块内范围校验，请求范围必须落在块数据区
// 内，整块请求是相对偏移零、长度取块字节的特例；再查 DRAM LRU，整块请求
// 命中走 zerocopy，块内范围请求命中整块数据取子范围普通写；未命中按请求
// 范围从段文件 sendfile。两种方式都在全部字节写进 socket 后才算完成；
// 未命中路径完成后再对发送范围做页对齐外扩的 DONTNEED，提前调用会把
// sendfile 还没读到的页释放掉。
func (s *Sender) sendBlock(conn net.Conn, connID string, req Frame) error {
	hash := req.BlockID
	start := time.Now()
	// 帧头块 id 槽只有 64 字节，放不下三段键；按请求偏移所在段头取回
	// 三段键规范形态（D313），段头裸哈希与请求不一致按段复用失败。
	key, headHash, ok := s.segments.KeyAt(req.SegmentOffset)
	if !ok {
		err := fmt.Errorf("%w: %s", ErrBlockNotFound, hash)
		s.logSendFailed(connID, hash, 0, int64(req.Length), start, err, 0)
		return err
	}
	if headHash != hash {
		err := fmt.Errorf("%w: segment head hash %q", ErrSegmentReused, headHash)
		s.logSendFailed(connID, hash, 0, int64(req.Length), start, err, 0)
		return err
	}
	// 请求帧带块内范围：SegmentOffset 取段层数据起点文件偏移加块内相对偏移，
	// Length 取范围字节数；Length 为零仍表示整块的既有形态。
	seq, off, blockBytes, ok := s.segments.Lookup(key)
	if !ok {
		err := fmt.Errorf("%w: %s", ErrBlockNotFound, hash)
		s.logSendFailed(connID, hash, 0, int64(req.Length), start, err, 0)
		return err
	}
	length := blockBytes
	if req.Length != 0 {
		length = int64(req.Length)
	}
	// 块内范围校验：请求范围必须落在块数据区 [off, off+blockBytes) 内。
	// 层段是块内范围，层段边界与层号推导在接收端做，发送端不持有层数（D148），
	// 不做层段边界校验；整块请求是相对偏移零、长度取块字节的特例，路径不变。
	rel := req.SegmentOffset - off
	if rel < 0 || rel+length > blockBytes || length == 0 || length > int64(s.maxBlockBytes) {
		err := fmt.Errorf("%w: offset %d/%d bytes %d/%d", ErrBadRequest, req.SegmentOffset, off, length, blockBytes)
		s.logSendFailed(connID, hash, seq, length, start, err, 0)
		return err
	}
	headerReq := req
	headerReq.Length = uint32(length)

	s.log.Info("transfer send start", telemetry.Fields{
		TraceID:    telemetry.NewTraceID(connID, hash),
		ConnID:     connID,
		BlockHash:  hash,
		SegmentSeq: seq,
		FrameType:  "request",
		StateFrom:  "queued",
		StateTo:    "sending",
		Bytes:      length,
	})

	// 数据帧发送前取令牌；控制面不经过限速。等待期间期限照旧计时，
	// 超期限的块由接收端撤读置失败。
	rateWait := s.takeRate(length)

	// DRAM 命中：块字节在进程内。整块请求走 MSG_ZEROCOPY，发送完成前不回收
	// 页引用；块内范围请求在缓存持有整块数据时取子范围普通写，帧 CRC 对范围
	// 字节现算，不回退 sendfile 重复读盘。缓存数据长度既不是发送长度也不是
	// 块字节口径时不能发帧头声明长度与载荷不一致的帧，回退 sendfile 直发。
	if data, hit := s.lru.Get(key); hit {
		switch {
		case rel == 0 && int64(len(data)) == length:
			crc := crc32.Checksum(data, crc32cTable)
			header, err := encodeDataHeader(headerReq, crc)
			if err != nil {
				s.logSendFailed(connID, hash, seq, length, start, err, rateWait)
				return err
			}
			if zc := s.zeroCopyFor(connID, conn); zc != nil {
				if err := zc.Send(key, header, data); err == nil {
					s.logSendDone(connID, hash, seq, length, start, "dram", rateWait)
					return nil
				} else if errors.Is(err, ErrZeroCopyPinMiss) {
					// Get 到 Send 之间被驱逐，Pin 失败且没写字节，退化到普通写。
					s.log.Warn("transfer zerocopy pin missed, fallback to write", telemetry.Fields{
						TraceID:    telemetry.NewTraceID(connID, hash),
						ConnID:     connID,
						BlockHash:  hash,
						SegmentSeq: seq,
						FrameType:  "data",
						StateFrom:  "sending",
						StateTo:    "fallback",
						Result:     "fallback",
						Reason:     err.Error(),
					})
				} else {
					s.logSendFailed(connID, hash, seq, length, start, err, rateWait)
					return err
				}
			}
			// 内核或回环不支持 MSG_ZEROCOPY 时回退普通写，不判失败。
			if err := s.writeDataFrame(conn, headerReq, crc, data); err != nil {
				s.logSendFailed(connID, hash, seq, length, start, err, rateWait)
				return err
			}
			s.logSendDone(connID, hash, seq, length, start, "dram", rateWait)
			return nil
		case int64(len(data)) == blockBytes:
			// 整块数据在 DRAM、请求是块内范围：取子范围普通写，层段请求是
			// 常态路径，不走下方的段文件回退。
			sub := data[rel : rel+length]
			crc := crc32.Checksum(sub, crc32cTable)
			if err := s.writeDataFrame(conn, headerReq, crc, sub); err != nil {
				s.logSendFailed(connID, hash, seq, length, start, err, rateWait)
				return err
			}
			s.logSendDone(connID, hash, seq, length, start, "dram", rateWait)
			return nil
		default:
			s.log.Warn("transfer dram length mismatch, fallback to sendfile", telemetry.Fields{
				TraceID:    telemetry.NewTraceID(connID, hash),
				ConnID:     connID,
				BlockHash:  hash,
				SegmentSeq: seq,
				FrameType:  "data",
				StateFrom:  "sending",
				StateTo:    "fallback",
				Bytes:      length,
				Result:     "fallback",
				Reason:     "length_mismatch",
			})
		}
	}

	// 未命中：从段文件按偏移直接发，不读进用户态 staging（R38）。
	// Lookup 与 sendfile 之间该段可能被回收复用、同偏移写入别的块；段 CRC 是
	// 写入时的元数据，复用后帧头会带上新块的 CRC，拦不住发错字节。发出任何
	// 字节之前读段头块哈希做归属校验，不符按失败处理。校验与 sendfile 之间
	// 仍留毫秒级窗口，按显著缩小窗口加失败兜底处理；DRAM 命中且长度匹配的
	// zerocopy 路径数据来自带 Pin 保护的 LRU 内存，不经过本分支。
	if headHash, ok := s.segments.SegmentBlockHash(seq); !ok || headHash != key {
		err := fmt.Errorf("%w: segment %d head hash %q", ErrSegmentReused, seq, headHash)
		s.logSendFailed(connID, hash, seq, length, start, err, rateWait)
		return err
	}
	file := s.segments.File()
	crc, ok := s.segments.SegmentDataCRC(seq)
	if !ok {
		err := fmt.Errorf("%w: segment %d", ErrSegmentMeta, seq)
		s.logSendFailed(connID, hash, seq, length, start, err, rateWait)
		return err
	}
	// 层段请求的数据帧载荷是请求范围字节，帧 CRC 必须对范围字节成立；段层
	// 只存整块 CRC（存储占有按块，R90），范围 CRC 在发送前读范围字节现算，
	// 读进来的字节只算校验不作发送 staging，R38 不变，sendfile 仍按偏移直发。
	// 整块请求保持段层整块 CRC，不读盘。
	if length != blockBytes {
		rc, err := rangeCRC(file, off+rel, length)
		if err != nil {
			err = fmt.Errorf("transfer: range crc segment %d [%d,%d): %w", seq, off+rel, off+rel+length, err)
			s.logSendFailed(connID, hash, seq, length, start, err, rateWait)
			return err
		}
		crc = rc
	}
	header, err := encodeDataHeader(headerReq, crc)
	if err != nil {
		s.logSendFailed(connID, hash, seq, length, start, err, rateWait)
		return err
	}
	if err := writeFullWithTimeout(conn, header, s.writeTimeout); err != nil {
		s.logSendFailed(connID, hash, seq, length, start, err, rateWait)
		return err
	}
	if err := s.sendFileRangeLoop(conn, file, off+rel, length); err != nil {
		s.logSendFailed(connID, hash, seq, length, start, err, rateWait)
		return err
	}
	// 全部字节写进 socket 之后才释放页缓存；失败只记日志，不影响已发送结果。
	// 释放范围跟随发送范围。
	if err := s.dontNeed(int(file.Fd()), off+rel, length); err != nil {
		s.log.Warn("transfer fadvise dontneed failed", telemetry.Fields{
			TraceID:    telemetry.NewTraceID(connID, hash),
			ConnID:     connID,
			BlockHash:  hash,
			SegmentSeq: seq,
			FrameType:  "data",
			StateFrom:  "sent",
			StateTo:    "sent",
			Result:     "failed",
			Reason:     err.Error(),
		})
	}
	s.logSendDone(connID, hash, seq, length, start, "nvme", rateWait)
	return nil
}

// sendFileRangeLoop 循环补发直到 length 字节全部写出。单次 sendfile 可能
// 只写出一部分，剩余部分从推进后的偏移继续发。
func (s *Sender) sendFileRangeLoop(conn net.Conn, file *os.File, off, length int64) error {
	fn := s.sendFileFn
	if fn == nil {
		fn = sendFileRange
	}
	return sendRange(length, func(rel, remaining int64) (int64, error) {
		return fn(conn, file, off+rel, remaining)
	})
}

// sendRange 是循环补发的纯逻辑，writeChunk 返回本次写出的字节数。
// 一次返回零字节且无错误视为无法推进，返回 ErrShortSend 防止死循环。
func sendRange(length int64, writeChunk func(rel, remaining int64) (int64, error)) error {
	var sent int64
	for sent < length {
		n, err := writeChunk(sent, length-sent)
		if n > 0 {
			sent += n
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrShortSend
		}
	}
	return nil
}

// dontNeed 把 [off, off+length) 按页向外取整后再调 fadvise。区间外扩是为了
// 覆盖块首尾共享的页；提前调用会把 sendfile 还没读到的页释放掉。
func (s *Sender) dontNeed(fd int, off, length int64) error {
	fn := s.fadviseFn
	if fn == nil {
		fn = fadviseDontNeed
	}
	page := int64(os.Getpagesize())
	start := off / page * page
	end := (off + length + page - 1) / page * page
	return fn(fd, start, end-start)
}

func (s *Sender) writeDataFrame(conn net.Conn, req Frame, crc uint32, data []byte) error {
	header, err := encodeDataHeader(req, crc)
	if err != nil {
		return err
	}
	if err := writeFullWithTimeout(conn, header, s.writeTimeout); err != nil {
		return err
	}
	return writeFullWithTimeout(conn, data, s.writeTimeout)
}

func (s *Sender) zeroCopyFor(connID string, conn net.Conn) zeroCopySession {
	s.mu.Lock()
	if zc := s.zcs[connID]; zc != nil {
		s.mu.Unlock()
		return zc
	}
	if s.zcDisabled[connID] {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()

	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		s.mu.Lock()
		s.zcDisabled[connID] = true
		s.mu.Unlock()
		return nil
	}
	factory := s.newZeroCopyFn
	if factory == nil {
		factory = newZeroCopySession
	}
	zc, err := factory(tcp, s.lru)
	if err != nil {
		// 内核或回环不支持时只记一条日志，之后该连接一直走普通写。
		s.log.Warn("transfer zerocopy unavailable, fallback to write", telemetry.Fields{
			ConnID:    connID,
			FrameType: "data",
			StateFrom: "sending",
			StateTo:   "fallback",
			Result:    "fallback",
			Reason:    err.Error(),
		})
		s.mu.Lock()
		s.zcDisabled[connID] = true
		s.mu.Unlock()
		return nil
	}
	s.mu.Lock()
	if cur := s.zcs[connID]; cur != nil {
		s.mu.Unlock()
		discardZeroCopy(zc)
		return cur
	}
	if owner, ok := zc.(zeroCopyConnOwner); ok {
		owner.OwnConn()
	}
	s.zcs[connID] = zc
	s.mu.Unlock()
	return zc
}

func (s *Sender) logSendDone(connID, hash string, seq, bytes int64, start time.Time, medium string, rateWait time.Duration) {
	done := time.Now()
	s.log.Info("transfer send done", telemetry.Fields{
		TraceID:    telemetry.NewTraceID(connID, hash),
		ConnID:     connID,
		BlockHash:  hash,
		SegmentSeq: seq,
		FrameType:  "data",
		StateFrom:  "sending",
		StateTo:    "sent",
		Bytes:      bytes,
		DurationMs: done.Sub(start).Milliseconds(),
		RateWaitMs: rateWait.Milliseconds(),
		Result:     "ok",
		Layer:      medium,
	})
	s.recordBatch(connID, bytes, start, done)
}

// sendBatch 聚合一条连接上连续成功搬运的一批块。字段只在连接读循环
// goroutine 内读写，map 归属由 Sender.mu 保护。
type sendBatch struct {
	count int64
	bytes int64
	start time.Time
	last  time.Time
}

// recordBatch 把一次成功搬运并入该连接的当前批。相邻块完成间隔超过
// batchIdleGap 时先落上一批日志再开新批；聚合状态不进数据面主路径，
// mu 只覆盖 map 归属，日志在锁外输出。
func (s *Sender) recordBatch(connID string, bytes int64, blockStart, blockDone time.Time) {
	s.mu.Lock()
	b := s.batches[connID]
	if b != nil && blockDone.Sub(b.last) > batchIdleGap {
		delete(s.batches, connID)
		s.mu.Unlock()
		s.emitBatch(connID, b)
		s.mu.Lock()
		b = nil
	}
	if b == nil {
		b = &sendBatch{}
		s.batches[connID] = b
	}
	if b.count == 0 {
		b.start = blockStart
	}
	b.count++
	b.bytes += bytes
	b.last = blockDone
	s.mu.Unlock()
}

// emitBatch 落一条批级日志：blocks 数、总字节、批内首块开始到最后一块完成
// 的耗时与来源节点。
func (s *Sender) emitBatch(connID string, b *sendBatch) {
	s.log.Info("transfer batch sent", telemetry.Fields{
		NodeID:     s.nodeID,
		ConnID:     connID,
		Blocks:     b.count,
		Bytes:      b.bytes,
		DurationMs: b.last.Sub(b.start).Milliseconds(),
		Result:     "ok",
	})
}

func (s *Sender) logSendFailed(connID, hash string, seq, bytes int64, start time.Time, err error, rateWait time.Duration) {
	s.log.Warn("transfer send failed", telemetry.Fields{
		TraceID:    telemetry.NewTraceID(connID, hash),
		ConnID:     connID,
		BlockHash:  hash,
		SegmentSeq: seq,
		FrameType:  "request",
		StateFrom:  "sending",
		StateTo:    "failed",
		Bytes:      bytes,
		DurationMs: time.Since(start).Milliseconds(),
		RateWaitMs: rateWait.Milliseconds(),
		Result:     "failed",
		Reason:     err.Error(),
	})
}

// encodeDataHeader 只编码 88 字节定长头。sendfile 数据不经用户态，不能走
// Frame.Encode 把块数据拼进编码缓冲；这里复用包内块 id 编码与 D58 布局常量。
func encodeDataHeader(f Frame, crc uint32) ([]byte, error) {
	id, err := encodeBlockID(f.BlockID)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, FrameHeaderSize)
	binary.BigEndian.PutUint32(buf[0:4], Magic)
	buf[4] = FrameData
	buf[5] = ResultNA
	copy(buf[8:8+blockIDSize], id[:])
	binary.BigEndian.PutUint64(buf[72:80], uint64(f.SegmentOffset))
	binary.BigEndian.PutUint32(buf[80:84], f.Length)
	binary.BigEndian.PutUint32(buf[84:88], crc)
	return buf, nil
}

// writeFull 写满 p，net.Conn.Write 在超时或错误时可能只写一部分。
func writeFull(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if n > 0 {
			p = p[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrShortSend
		}
	}
	return nil
}

// deadlineWriter 是支持写期限的 Writer，net.Conn 都实现。
type deadlineWriter interface {
	SetWriteDeadline(t time.Time) error
}

// writeFullWithTimeout 先设写期限再写满 p，写完清除期限。对端不读导致缓冲
// 填满时，Write 在期限到达后返回超时错误，包装为 ErrSendTimeout；不支持
// 期限的 Writer 退回无期限写满。期限从本函数进入时起算，覆盖整块写出的
// 补发循环。
func writeFullWithTimeout(w io.Writer, p []byte, timeout time.Duration) error {
	// 空载荷无字节可写，不设期限直接返回；writeFull 对空切片本就是 no-op，
	// 这里保持同一语义，避免在未连接或测试注入的空连接上触碰期限接口。
	if len(p) == 0 {
		return nil
	}
	d, ok := w.(deadlineWriter)
	if !ok || timeout <= 0 {
		return writeFull(w, p)
	}
	if err := d.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	err := writeFull(w, p)
	_ = d.SetWriteDeadline(time.Time{})
	var ne net.Error
	if err != nil && errors.As(err, &ne) && ne.Timeout() {
		return fmt.Errorf("%w: %v", ErrSendTimeout, err)
	}
	return err
}

// rangeCRC 读段文件 [off, off+length) 算 CRC32C，按页块分多次读避免为
// CRC 一次性分配整块缓冲。层段请求的帧 CRC 对范围字节成立，段层只有整块
// CRC，范围值在发送前现算。
func rangeCRC(file *os.File, off, length int64) (uint32, error) {
	if length <= 0 {
		return 0, fmt.Errorf("range crc length %d <= 0", length)
	}
	buf := make([]byte, 64*1024)
	var crc uint32
	var done int64
	for done < length {
		want := int64(len(buf))
		if want > length-done {
			want = length - done
		}
		n, err := file.ReadAt(buf[:want], off+done)
		if n > 0 {
			crc = crc32.Update(crc, crc32cTable, buf[:n])
			done += int64(n)
		}
		if err != nil {
			return 0, err
		}
		if n == 0 {
			return 0, io.ErrUnexpectedEOF
		}
	}
	return crc, nil
}

// readWriteRange 是非 sendfile 环境的回退：从段偏移读一块写向连接。
// 只用于非 TCPConn 或非 linux 构建，linux sendfile 正常路径不会走到这里。
func readWriteRange(conn net.Conn, file *os.File, off, length int64) (int64, error) {
	if length <= 0 {
		return 0, nil
	}
	buf := make([]byte, 64*1024)
	if int64(len(buf)) > length {
		buf = buf[:length]
	}
	n, rerr := file.ReadAt(buf, off)
	if n > 0 {
		if werr := writeFullWithTimeout(conn, buf[:n], sendWaitTimeout); werr != nil {
			return 0, werr
		}
		return int64(n), nil
	}
	if rerr != nil {
		return 0, rerr
	}
	return 0, io.ErrUnexpectedEOF
}
