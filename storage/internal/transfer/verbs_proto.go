package transfer

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"
)

// verbs 绑定层的平台无关部分：参数结构、调用面接口、QP 参数帧与 READ 拆段。
// 平台实现见 verbs_linux.go（linux && cgo）与 verbs_stub_other.go（其余形态）。

const (
	// maxWRPayloadBytes 是单次 RDMA READ work request 的载荷上限（R140）：
	// Soft-RoCE 内核把单 WR 载荷上限定为 2 GiB，真实网卡上限各不相同，统一按
	// 该上限保守取值，拆段不按设备分支。
	maxWRPayloadBytes = int64(2) << 30
	// defaultStripeThresholdBytes 是条带化阈值缺省值，对应 D60 的
	// rdma_stripe_threshold_mib 缺省 64 MiB；配置键未接入 storage 配置面，
	// 当前以该常量为缺省。
	defaultStripeThresholdBytes = int64(64) << 20
	// defaultPollBatch 是 CQ 轮询单批完成事件数缺省值（D60
	// rdma_cq_poll_batch 缺省 32）。
	defaultPollBatch = 32
	// defaultCQDepth 是 CQ 深度缺省值，覆盖单块最大段数与在飞块聚合。
	defaultCQDepth = 256
	// defaultQPCount 是 QP 数缺省值（D60 rdma_qp_count 口径）；配置键未接入
	// storage 配置面，装配取单 QP。
	defaultQPCount = 1
	// defaultReleaseGrace 是撤读与 rkey 超期触发的暂存释放宽限间隔（R141）：
	// RTS 重传参数 timeout=14 约 67 毫秒、retry=7 的完整重传序列的量级，单段
	// 传输按段长上限给秒级余量，合计取 2 秒。
	defaultReleaseGrace = 2 * time.Second
	// defaultPortNum 是 RoCE 形态的端口号缺省值。
	defaultPortNum = 1
	// stagingPSNBase 是装配期起始 PSN 基值，逐 QP 递增。取 0 与标定探针的
	// 起始 PSN 口径一致（D239）：被动方响应流起始 PSN 由其 RTR 的 rq_psn
	// 决定，两侧 PSN 从同值对齐可避免 rxe 响应流失配。
	stagingPSNBase = uint32(0)
	// gidTableScanMax 是自动选 GID 的扫描上限，超出真实表长的项由 query_gid
	// 报错跳过。
	gidTableScanMax = 1024
)

// IB 规范数值，与 libibverbs 实现版本无关，三迁取值与标定探针同口径（D239）。
const (
	// ibvPathMTU1024 是 IB 规范 path MTU 编码中 1024 字节的取值。被动方以它为
	// 本端 path MTU 上界上报，最终 RTR 取 min(本端, 对端)（D185）；rxe 端口
	// active MTU 为 1024，硬编码 2048 会与发起方取小值后不一致。
	ibvPathMTU1024 = uint32(3)
	// rtrMaxDestRDAtomic 是被动方允许的对端 RDMA 读请求上限，取 1 与探针同口径。
	rtrMaxDestRDAtomic = uint32(1)
	// rtrMinRNRTimer 是被动方 RNR 定时器，取 12（640 微秒）与探针同口径。
	rtrMinRNRTimer = uint32(12)
)

// VerbsConfig 是真实装配器的参数（D185）。零值经 withDefaults
// 补缺省；数值口径与 D60 的 RDMA 配置键对应，配置键接入后由配置面填入。
type VerbsConfig struct {
	// DeviceName 是 verbs 设备名；空取第一台。
	DeviceName string
	// PortNum 是端口号，RoCE 形态缺省 1。
	PortNum uint8
	// GIDIndex 是本端 gid index；0 表示自动选择：取 gid 表首个 IPv4 mapped
	// 项，与标定探针的缺省口径一致（D237），Soft-RoCE 上 link-local 项不可用。
	// 显式指定非零 index 时跳过自动选择。
	GIDIndex int
	// QPCount 是 QP 数（D60 rdma_qp_count 口径），缺省 1。
	QPCount int
	// CQDepth 是完成队列深度，缺省 256。
	CQDepth int
	// PollBatch 是 CQ 轮询单批完成事件数（D60），缺省 32。
	PollBatch int
	// StripeThreshold 是条带化阈值字节（D60 rdma_stripe_threshold_mib），缺省 64 MiB。
	StripeThreshold int64
	// MaxWRPayload 是单 WR 载荷上限字节（R140），缺省 2 GiB。
	MaxWRPayload int64
	// ReleaseGrace 是撤读与 rkey 超期的释放宽限间隔（R141），缺省 2 秒。
	ReleaseGrace time.Duration
}

// withDefaults 补零值参数的缺省，返回值不修改原结构。GIDIndex 保留 0 语义
// （自动选择），不在缺省阶段改写。
func (c VerbsConfig) withDefaults() VerbsConfig {
	if c.PortNum == 0 {
		c.PortNum = defaultPortNum
	}
	if c.QPCount <= 0 {
		c.QPCount = defaultQPCount
	}
	if c.CQDepth <= 0 {
		c.CQDepth = defaultCQDepth
	}
	if c.PollBatch <= 0 {
		c.PollBatch = defaultPollBatch
	}
	if c.StripeThreshold <= 0 {
		c.StripeThreshold = defaultStripeThresholdBytes
	}
	if c.MaxWRPayload <= 0 {
		c.MaxWRPayload = maxWRPayloadBytes
	}
	if c.ReleaseGrace <= 0 {
		c.ReleaseGrace = defaultReleaseGrace
	}
	return c
}

// wcSuccess 是成功完成事件的状态值，与 IBV_WC_SUCCESS 一致。
const wcSuccess = uint32(0)

// qpInitParams 是 QP INIT 迁移参数（D185：本地参数）。访问标志由实现统一置
// LOCAL_WRITE 与 REMOTE_READ，两端一致，READ 目标端依赖 REMOTE_READ（D239）。
type qpInitParams struct {
	PortNum uint8
}

// qpRTRParams 是 QP RTR 迁移参数（D185：对端参数）。数值项取 IB 规范编码。
type qpRTRParams struct {
	DestQPN         uint32
	DGID            [16]byte
	SGIDIndex       uint8
	RQPSN           uint32
	PortNum         uint8
	PathMTU         uint32
	MaxDestRDAtomic uint32
	MinRNRTimer     uint32
}

// qpRTSParams 是 QP RTS 迁移参数（D185：本地重传参数）。数值项取 IB 规范编码。
type qpRTSParams struct {
	SQPSN       uint32
	Timeout     uint32
	RetryCnt    uint32
	RNRRetryCnt uint32
	MaxRDAtomic uint32
}

// mrReg 是一次内存注册的句柄与属性（D184）：注册基址、本地键与远端键。
// BufRef 是注册缓冲的引用，由实现解释（真实实现是绑定层句柄），接口层不作
// 任何指针换算。
type mrReg struct {
	Handle uintptr
	Addr   uint64
	LKey   uint32
	RKey   uint32
	BufRef uintptr
}

// wcEntry 是一条完成队列事件（D185）：READ 段完成按 WrID 归段聚合。
type wcEntry struct {
	WrID    uint64
	Status  uint32
	ByteLen uint32
}

// verbsAPI 是 libibverbs 绑定的最小调用面（R139）：装配器、暂存注册与 READ
// 发起端只经该接口访问 verbs，真实实现经 cgo 调 C shim，测试注入假实现覆盖
// 建立成功与失败、三迁参数与生命周期时序（D121、D185）。句柄取 uintptr，
// 零值表示未建立；失败返回 error，装配层包装 ErrRDMAUnavailable（D121）。
type verbsAPI interface {
	DeviceCount() (int, error)
	DeviceName(index int) (string, error)
	OpenDevice(name string) (uintptr, error)
	CloseDevice(dev uintptr) error
	QueryGID(dev uintptr, port uint8, index int) ([16]byte, error)
	GIDTableLen(dev uintptr, port uint8) (int, error)

	AllocPD(dev uintptr) (uintptr, error)
	DeallocPD(pd uintptr) error

	CreateCompChannel(dev uintptr) (uintptr, error)
	DestroyCompChannel(ch uintptr) error
	CreateCQ(dev, ch uintptr, cqe int) (uintptr, error)
	DestroyCQ(cq uintptr) error

	CreateQP(pd, cq uintptr, maxSendWR, maxRecvWR uint32) (uintptr, error)
	QPNum(qp uintptr) uint32
	DestroyQP(qp uintptr) error
	QPToInit(qp uintptr, p qpInitParams) error
	QPToRTR(qp uintptr, p qpRTRParams) error
	QPToRTS(qp uintptr, p qpRTSParams) error

	// RegMR 注册 size 字节内存；remoteRead 置真时加 REMOTE_READ 访问位，
	// 供对端 READ 暂存块（D184）。注册缓冲由实现分配与释放。
	RegMR(pd uintptr, size int64, remoteRead bool) (mrReg, error)
	// DeregMR 释放一次注册，随注册缓冲一并释放。
	DeregMR(m mrReg) error
	// MRView 返回注册缓冲的字节视图，供暂存写入与落点消费。
	MRView(m mrReg, size int) []byte

	// PostRead 发一次 RDMA READ 请求（D185）：从 remote_addr 读 length 字节
	// 写进 local_addr，localAddr 是注册基址内的段偏移地址。
	PostRead(qp uintptr, wrID uint64, localAddr uint64, lkey uint32, length uint32, remoteAddr uint64, rkey uint32) error
	// PollCQ 从完成队列取至多 max 条完成事件，无事件返回空切片。
	PollCQ(cq uintptr, max int) ([]wcEntry, error)
}

// qpParamsFrameSize 是定长 QP 参数帧长度（D184、D239）。
const qpParamsFrameSize = 44

// qpParams 是一帧 QP 参数：gid_index、gid、qpn、psn、rkey、addr、path_mtu，
// 网络字节序，与连接器交换协议同布局（D184、D239）。传输面交换时 RKey 与 Addr
// 置零占位，块级寻址用查询应答的注册地址与 rkey（D184）。PathMTU 是本端 path
// MTU 编码，两端各取 min(local, peer)（D185）。
type qpParams struct {
	GIDIndex uint32
	GID      [16]byte
	QPN      uint32
	PSN      uint32
	RKey     uint32
	Addr     uint64
	PathMTU  uint32
}

// encodeQPParams 按七项定长布局大端编码：偏移 0 gid_index(4)、4 gid(16)、
// 20 qpn(4)、24 psn(4)、28 rkey(4)、32 addr(8)、40 path_mtu(4)。
func encodeQPParams(p qpParams) []byte {
	b := make([]byte, qpParamsFrameSize)
	binary.BigEndian.PutUint32(b[0:4], p.GIDIndex)
	copy(b[4:20], p.GID[:])
	binary.BigEndian.PutUint32(b[20:24], p.QPN)
	binary.BigEndian.PutUint32(b[24:28], p.PSN)
	binary.BigEndian.PutUint32(b[28:32], p.RKey)
	binary.BigEndian.PutUint64(b[32:40], p.Addr)
	binary.BigEndian.PutUint32(b[40:44], p.PathMTU)
	return b
}

// decodeQPParams 解码一帧 40 字节 QP 参数，长度不符按解码失败返回。
func decodeQPParams(b []byte) (qpParams, error) {
	if len(b) != qpParamsFrameSize {
		return qpParams{}, fmt.Errorf("qp params frame %d bytes, want %d", len(b), qpParamsFrameSize)
	}
	var p qpParams
	p.GIDIndex = binary.BigEndian.Uint32(b[0:4])
	copy(p.GID[:], b[4:20])
	p.QPN = binary.BigEndian.Uint32(b[20:24])
	p.PSN = binary.BigEndian.Uint32(b[24:28])
	p.RKey = binary.BigEndian.Uint32(b[28:32])
	p.Addr = binary.BigEndian.Uint64(b[32:40])
	p.PathMTU = binary.BigEndian.Uint32(b[40:44])
	return p, nil
}

// effectivePathMTU 取两端 path MTU 编码的较小值（D185）：编码 1..5 与字节数
// 单调对应，直接比较编码即可。本端编码非法时回落到 1024，对端非法时用本端。
func effectivePathMTU(local, peer uint32) uint32 {
	if local < 1 || local > 5 {
		local = ibvPathMTU1024
	}
	if peer < 1 || peer > 5 {
		return local
	}
	if peer < local {
		return peer
	}
	return local
}

// readQPParamsFrame 从连接读满一帧 QP 参数。读期限与 TCP 数据通道同口径，
// 对端挂起不会占死交换（D184）。
func readQPParamsFrame(conn net.Conn) (qpParams, error) {
	_ = conn.SetReadDeadline(time.Now().Add(defaultReadTimeout))
	buf := make([]byte, qpParamsFrameSize)
	if _, err := io.ReadFull(conn, buf); err != nil {
		return qpParams{}, fmt.Errorf("read qp params frame: %w", err)
	}
	return decodeQPParams(buf)
}

// writeQPParamsFrame 向连接写出一帧 QP 参数。
func writeQPParamsFrame(conn net.Conn, p qpParams) error {
	_ = conn.SetWriteDeadline(time.Now().Add(sendWaitTimeout))
	if _, err := conn.Write(encodeQPParams(p)); err != nil {
		return fmt.Errorf("write qp params frame: %w", err)
	}
	return nil
}

// exchangeMagic 标识 QP 参数交换连接，取 ASCII "KVFX"（D184）。数据通道在读
// 88 字节帧前 peek 4 字节，命中该魔数即把连接转交交换处理。
const exchangeMagic uint32 = 0x4B564658

// exchangePreambleSize 是交换前导长度（D184）：定长 40 字节，前 8 字节为魔数与
// QP 数，其余保留置零，与 QP 参数帧定长一致。
const exchangePreambleSize = 40

// encodeExchangePreamble 编码交换前导：魔数(4)、QP 数(4) 与保留位。
func encodeExchangePreamble(qpCount int) []byte {
	b := make([]byte, exchangePreambleSize)
	binary.BigEndian.PutUint32(b[0:4], exchangeMagic)
	binary.BigEndian.PutUint32(b[4:8], uint32(qpCount))
	return b
}

// decodeExchangePreamble 校验魔数并返回对端 QP 数；魔数不符按解码失败返回。
func decodeExchangePreamble(b []byte) (int, error) {
	if len(b) != exchangePreambleSize {
		return 0, fmt.Errorf("exchange preamble %d bytes, want %d", len(b), exchangePreambleSize)
	}
	if binary.BigEndian.Uint32(b[0:4]) != exchangeMagic {
		return 0, fmt.Errorf("exchange preamble magic mismatch")
	}
	return int(binary.BigEndian.Uint32(b[4:8])), nil
}

// matchExchangeMagic 判定 peek 到的 4 字节是否为交换前导魔数。
func matchExchangeMagic(head []byte) bool {
	return len(head) >= 4 && binary.BigEndian.Uint32(head[0:4]) == exchangeMagic
}

// readExchangePreamble 从连接读满交换前导并返回对端 QP 数（D184）。读期限与
// 帧读同口径，对端挂起不会占死交换。
func readExchangePreamble(conn net.Conn) (int, error) {
	_ = conn.SetReadDeadline(time.Now().Add(defaultReadTimeout))
	buf := make([]byte, exchangePreambleSize)
	if _, err := io.ReadFull(conn, buf); err != nil {
		return 0, fmt.Errorf("read exchange preamble: %w", err)
	}
	return decodeExchangePreamble(buf)
}

// writeExchangePreamble 向连接写出交换前导。
func writeExchangePreamble(conn net.Conn, qpCount int) error {
	_ = conn.SetWriteDeadline(time.Now().Add(sendWaitTimeout))
	if _, err := conn.Write(encodeExchangePreamble(qpCount)); err != nil {
		return fmt.Errorf("write exchange preamble: %w", err)
	}
	return nil
}
