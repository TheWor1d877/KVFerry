//go:build linux && cgo

package transfer

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// verbsResources 是装配期建立的 verbs 资源集合：设备、保护域、完成通道、完成
// 队列、QP 组与注册内存。teardown 按建立反序销毁，句柄零值跳过，失败路径与
// 正常关闭共用（D121：装配失败关闭部分通道）。
type verbsResources struct {
	dev uintptr
	pd  uintptr
	ch  uintptr
	cq  uintptr
	qps []uintptr
	mrs []mrReg
}

// teardown 销毁全部资源；各项销毁错误只记入返回值聚合，不影响其余资源回收。
func (r *verbsResources) teardown(api verbsAPI) error {
	var firstErr error
	record := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, qp := range r.qps {
		record(api.DestroyQP(qp))
	}
	r.qps = nil
	for _, m := range r.mrs {
		record(api.DeregMR(m))
	}
	r.mrs = nil
	if r.cq != 0 {
		record(api.DestroyCQ(r.cq))
		r.cq = 0
	}
	if r.ch != 0 {
		record(api.DestroyCompChannel(r.ch))
		r.ch = 0
	}
	if r.pd != 0 {
		record(api.DeallocPD(r.pd))
		r.pd = 0
	}
	if r.dev != 0 {
		record(api.CloseDevice(r.dev))
		r.dev = 0
	}
	return firstErr
}

// VerbsAssembler 是 verbs 真实装配器（D121、R139）：Assemble 探测 ib_uverbs
// 设备、打开 verbs 通道、建立被动端 QP 组并注册暂存 DRAM 注册区（D184）。
type VerbsAssembler struct {
	api   verbsAPI
	cfg   VerbsConfig
	probe func() bool
	log   *telemetry.Logger
}

// NewVerbsAssembler 建立真实装配器，绑定层取 cgo 实现，设备探测走运行时探测。
func NewVerbsAssembler(cfg VerbsConfig, log *telemetry.Logger) *VerbsAssembler {
	return &VerbsAssembler{
		api:   newCgoAPI(),
		cfg:   cfg,
		probe: uverbsDevicePresent,
		log:   log,
	}
}

// newVerbsAssemblerWithAPI 以注入的调用面与探测函数建立装配器，测试用（R139）。
func newVerbsAssemblerWithAPI(api verbsAPI, cfg VerbsConfig, probe func() bool) *VerbsAssembler {
	return &VerbsAssembler{api: api, cfg: cfg, probe: probe}
}

// Assemble 建立被动端 verbs 通道并注册暂存内存区（D184、D185）：无 ib_uverbs
// 设备或任一资源建立失败返回包装 ErrRDMAUnavailable 的错误，不退化 TCP（D121）。
// 返回的 RDMARegion 是暂存 DRAM 注册区的基址、rkey 与字节数；块级注册经返回的
// RDMAVerbs 执行（D184）。
func (a *VerbsAssembler) Assemble(stagingBytes int64) (RDMAVerbs, RDMARegion, error) {
	cfg := a.cfg.withDefaults()
	if stagingBytes <= 0 {
		return nil, RDMARegion{}, fmt.Errorf("verbs staging bytes must be positive, got %d", stagingBytes)
	}
	if !a.probe() {
		return nil, RDMARegion{}, fmt.Errorf("%w: no ib_uverbs device", ErrRDMAUnavailable)
	}
	s := &VerbsStaging{api: a.api, cfg: cfg, blocks: make(map[uint64]mrReg), log: a.log}
	if err := s.open(stagingBytes); err != nil {
		_ = s.res.teardown(s.api)
		return nil, RDMARegion{}, fmt.Errorf("%w: %v", ErrRDMAUnavailable, err)
	}
	region := RDMARegion{Addr: s.region.Addr, RKey: s.region.RKey, Bytes: stagingBytes}
	return s, region, nil
}

// open 按序建立设备、保护域、完成通道、完成队列、被动 QP 组（INIT 迁移）与
// 区级暂存 MR（D185）。任一步失败返回错误，已建资源由调用方 teardown 回收。
func (s *VerbsStaging) open(stagingBytes int64) error {
	api := s.api
	name := s.cfg.DeviceName
	if name == "" {
		var err error
		if _, err = api.DeviceCount(); err != nil {
			return fmt.Errorf("count verbs devices: %w", err)
		}
		if name, err = api.DeviceName(0); err != nil {
			return fmt.Errorf("query verbs device name: %w", err)
		}
	}
	dev, err := api.OpenDevice(name)
	if err != nil {
		return fmt.Errorf("open device %s: %w", name, err)
	}
	s.res.dev = dev
	gidIndex := s.cfg.GIDIndex
	if gidIndex == 0 {
		// GIDIndex 缺省自动选择：取 gid 表首个 IPv4 mapped 项，与标定探针
		// 缺省口径一致（D237）；Soft-RoCE 的 link-local 项在 lo 上做不了
		// L2 解析，RTR 迁移会报 ENETDOWN。
		gidIndex, err = pickGIDIndex(api, s.res.dev, s.cfg.PortNum)
		if err != nil {
			return fmt.Errorf("pick gid index: %w", err)
		}
		s.cfg.GIDIndex = gidIndex
	}
	gid, err := api.QueryGID(s.res.dev, s.cfg.PortNum, gidIndex)
	if err != nil {
		return fmt.Errorf("query gid: %w", err)
	}
	s.gid = gid
	pd, err := api.AllocPD(s.res.dev)
	if err != nil {
		return fmt.Errorf("alloc pd: %w", err)
	}
	s.res.pd = pd
	ch, err := api.CreateCompChannel(s.res.dev)
	if err != nil {
		return fmt.Errorf("create comp channel: %w", err)
	}
	s.res.ch = ch
	cq, err := api.CreateCQ(s.res.dev, s.res.ch, s.cfg.CQDepth)
	if err != nil {
		return fmt.Errorf("create cq: %w", err)
	}
	s.res.cq = cq
	for i := 0; i < s.cfg.QPCount; i++ {
		qp, err := api.CreateQP(s.res.pd, s.res.cq, 1, 1)
		if err != nil {
			return fmt.Errorf("create qp %d: %w", i, err)
		}
		s.res.qps = append(s.res.qps, qp)
		// INIT 访问标志两端统一 LOCAL_WRITE 与 REMOTE_READ，与探针同口径（D239）。
		if err := api.QPToInit(qp, qpInitParams{PortNum: s.cfg.PortNum}); err != nil {
			return fmt.Errorf("qp %d to INIT: %w", i, err)
		}
		s.qpPSNs = append(s.qpPSNs, stagingPSNBase+uint32(i))
	}
	region, err := api.RegMR(s.res.pd, stagingBytes, true)
	if err != nil {
		return fmt.Errorf("register staging region: %w", err)
	}
	s.region = region
	// 区级注册区随资源集合释放：装配失败与关闭两条路径都经 teardown 回收。
	s.res.mrs = append(s.res.mrs, region)
	return nil
}

// VerbsStaging 是发送侧 verbs 暂存通道（D184、D185）：块级注册进 DRAM 注册区、
// 被动方地址交换、三源释放（回执直接执行，撤读与 rkey 超期延迟宽限，R141）。
type VerbsStaging struct {
	api    verbsAPI
	cfg    VerbsConfig
	res    verbsResources
	gid    [16]byte
	region mrReg
	qpPSNs []uint32
	log    *telemetry.Logger

	mu      sync.Mutex
	blocks  map[uint64]mrReg
	closed  bool
	graceWG sync.WaitGroup
}

// Register 注册块字节（D184）：块字节进实现侧分配的注册内存并加 REMOTE_READ
// 访问位，返回块级地址与 rkey；暂存块 pin 住到回执为止内存不变，地址供 READ
// 直读（R118）。注册失败释放已分配缓冲，本次不回地址。
func (s *VerbsStaging) Register(data []byte) (cache.Region, error) {
	if len(data) == 0 {
		return cache.Region{}, errors.New("register empty staging block")
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return cache.Region{}, errors.New("verbs staging closed")
	}
	m, err := s.api.RegMR(s.res.pd, int64(len(data)), true)
	if err != nil {
		return cache.Region{}, fmt.Errorf("register staging block: %w", err)
	}
	if view := s.api.MRView(m, len(data)); view != nil {
		copy(view, data)
	}
	s.mu.Lock()
	s.blocks[m.Addr] = m
	s.mu.Unlock()
	return cache.Region{Addr: m.Addr, RKey: m.RKey}, nil
}

// Unregister 释放块级注册（D184）：回执触发的释放走该入口，在途已排空直接执行
// （R141）；地址未注册时为无害空操作，与重复回执的幂等口径一致。
func (s *VerbsStaging) Unregister(region cache.Region) error {
	s.mu.Lock()
	m, ok := s.blocks[region.Addr]
	if ok {
		delete(s.blocks, region.Addr)
	}
	s.mu.Unlock()
	if !ok {
		return nil
	}
	if err := s.api.DeregMR(m); err != nil {
		return fmt.Errorf("deregister staging block: %w", err)
	}
	return nil
}

// ReleaseAfter 延迟宽限执行注销（R141）：撤读通知与 rkey 超期触发的释放延迟
// 一个宽限间隔执行 Unregister，宽限覆盖接收端在飞段的重传与落定，等价保证
// 注销前在途 READ 完成；回执触发的释放走 Unregister 直接执行。注册记录立即从
// 账本摘除，宽限期间或宽限后的 Unregister 均为幂等空操作。
func (s *VerbsStaging) ReleaseAfter(region cache.Region, grace time.Duration) {
	s.mu.Lock()
	m, ok := s.blocks[region.Addr]
	closed := s.closed
	if ok {
		delete(s.blocks, region.Addr)
	}
	s.mu.Unlock()
	if !ok || closed {
		return
	}
	s.graceWG.Add(1)
	go func() {
		defer s.graceWG.Done()
		time.Sleep(grace)
		_ = s.api.DeregMR(m)
	}()
}

// ServeExchange 执行被动方地址交换（D184、D185）：逐帧收对端参数迁 RTR、回己方
// 参数；帧内 rkey 与 addr 置零占位，块级寻址用查询应答值（D184）。双方 QP 数
// 一致时帧序列逐帧对齐，发起方发完全部帧后交换结束。
func (s *VerbsStaging) ServeExchange(conn net.Conn) error {
	for i, qp := range s.res.qps {
		peer, err := readQPParamsFrame(conn)
		if err != nil {
			return err
		}
		rtr := qpRTRParams{
			DestQPN:         peer.QPN,
			DGID:            peer.GID,
			SGIDIndex:       uint8(s.cfg.GIDIndex),
			RQPSN:           s.qpPSNs[i],
			PortNum:         s.cfg.PortNum,
			PathMTU:         ibvPathMTU2048,
			MaxDestRDAtomic: rtrMaxDestRDAtomic,
			MinRNRTimer:     rtrMinRNRTimer,
		}
		if err := s.api.QPToRTR(qp, rtr); err != nil {
			// 任一步迁移失败整组装配失败（D185）。
			return fmt.Errorf("qp %d to RTR: %w", i, err)
		}
		mine := qpParams{
			GIDIndex: uint32(s.cfg.GIDIndex),
			GID:      s.gid,
			QPN:      s.api.QPNum(qp),
			PSN:      s.qpPSNs[i],
		}
		if err := writeQPParamsFrame(conn, mine); err != nil {
			return err
		}
	}
	return nil
}

// Close 关闭通道：先等待宽限释放收尾，再释放账本残留块级注册与全部 verbs
// 资源，可重复调用。
func (s *VerbsStaging) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	blocks := s.blocks
	s.blocks = make(map[uint64]mrReg)
	s.mu.Unlock()
	s.graceWG.Wait()
	for _, m := range blocks {
		_ = s.api.DeregMR(m)
	}
	return s.res.teardown(s.api)
}

// verbsReader 是 RDMA READ 发起端（D185）：主动方地址交换迁 RTR 与 RTS，落点
// 注册按缓冲区复用，CQ 轮询线程按段聚合完成事件，落点分档校验（R118）。
type VerbsReader struct {
	api    verbsAPI
	cfg    VerbsConfig
	res    verbsResources
	gid    [16]byte
	qpPSNs []uint32

	mu     sync.Mutex
	blocks map[uint64]*readBlock
	sinks  []*readSink
	closed bool

	nextBlockID atomic.Uint64

	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

// readSink 是一次注册的 READ 落点（D185：落点 MR 各注册一次按缓冲区复用）。
type readSink struct {
	mr   mrReg
	view []byte
}

// Addr 返回落点注册地址。
func (k *readSink) Addr() uint64 { return k.mr.Addr }

// LKey 返回本地键，post READ 时写本地 SGE。
func (k *readSink) LKey() uint32 { return k.mr.LKey }

// View 返回落点缓冲视图：READ 数据由网卡直写进注册内存，完成后经视图消费与校验。
func (k *readSink) View() []byte { return k.view }

// readBlock 是一个在飞 READ 块的聚合状态：段完成事件收齐后按落点分档校验。
type readBlock struct {
	mu        sync.Mutex
	remaining int
	sink      *readSink
	total     int64
	sourceCRC uint32
	kind      DestKind
	done      chan error
}

// report 投递块级结果，首次生效；期限摘除后的重复收尾丢弃。
func (b *readBlock) report(err error) bool {
	select {
	case b.done <- err:
		return true
	default:
		return false
	}
}

// verify 按落点分档校验（R118）：主机中转档对整块现算 CRC32C 与地址交换捎带的
// 源端 CRC 比对一次（D200）；直落显存档 CPU 不接触数据，不做整块比对。
func (b *readBlock) verify() error {
	if b.kind == DestGPU {
		return nil
	}
	got := crc32.Checksum(b.sink.view[:b.total], crc32cTable)
	if got != b.sourceCRC {
		return fmt.Errorf("rdma read crc mismatch: got 0x%08x, want 0x%08x", got, b.sourceCRC)
	}
	return nil
}

// NewVerbsReader 建立 READ 发起端（D185）：打开设备、建保护域与完成队列、建
// 发起端 QP 组并迁 INIT，随后起 CQ 轮询线程。资源建立失败返回包装
// ErrRDMAUnavailable 的错误（D121）。
func NewVerbsReader(cfg VerbsConfig, log *telemetry.Logger) (*VerbsReader, error) {
	return newVerbsReaderWithAPI(newCgoAPI(), cfg, uverbsDevicePresent, log)
}

// newVerbsReaderWithAPI 以注入的调用面与探测函数建立发起端，测试用（R139）。
func newVerbsReaderWithAPI(api verbsAPI, cfg VerbsConfig, probe func() bool, log *telemetry.Logger) (*VerbsReader, error) {
	_ = log
	cfg = cfg.withDefaults()
	if !probe() {
		return nil, fmt.Errorf("%w: no ib_uverbs device", ErrRDMAUnavailable)
	}
	r := &VerbsReader{
		api:    api,
		cfg:    cfg,
		blocks: make(map[uint64]*readBlock),
		done:   make(chan struct{}),
	}
	name := cfg.DeviceName
	if name == "" {
		var err error
		if _, err = api.DeviceCount(); err != nil {
			_ = r.res.teardown(api)
			return nil, fmt.Errorf("count verbs devices: %w", err)
		}
		if name, err = api.DeviceName(0); err != nil {
			_ = r.res.teardown(api)
			return nil, fmt.Errorf("query verbs device name: %w", err)
		}
	}
	dev, err := api.OpenDevice(name)
	if err != nil {
		_ = r.res.teardown(api)
		return nil, fmt.Errorf("open device %s: %w", name, err)
	}
	r.res.dev = dev
	gidIndex := cfg.GIDIndex
	if gidIndex == 0 {
		// GIDIndex 缺省自动选择，与标定探针缺省口径一致（D237）。
		gidIndex, err = pickGIDIndex(api, r.res.dev, cfg.PortNum)
		if err != nil {
			_ = r.res.teardown(api)
			return nil, fmt.Errorf("pick gid index: %w", err)
		}
		r.cfg.GIDIndex = gidIndex
	}
	gid, err := api.QueryGID(r.res.dev, cfg.PortNum, gidIndex)
	if err != nil {
		_ = r.res.teardown(api)
		return nil, fmt.Errorf("query gid: %w", err)
	}
	r.gid = gid
	pd, err := api.AllocPD(r.res.dev)
	if err != nil {
		_ = r.res.teardown(api)
		return nil, fmt.Errorf("alloc pd: %w", err)
	}
	r.res.pd = pd
	ch, err := api.CreateCompChannel(r.res.dev)
	if err != nil {
		_ = r.res.teardown(api)
		return nil, fmt.Errorf("create comp channel: %w", err)
	}
	r.res.ch = ch
	cq, err := api.CreateCQ(r.res.dev, r.res.ch, cfg.CQDepth)
	if err != nil {
		_ = r.res.teardown(api)
		return nil, fmt.Errorf("create cq: %w", err)
	}
	r.res.cq = cq
	for i := 0; i < cfg.QPCount; i++ {
		qp, err := api.CreateQP(r.res.pd, r.res.cq, 64, 1)
		if err != nil {
			_ = r.res.teardown(api)
			return nil, fmt.Errorf("create qp %d: %w", i, err)
		}
		r.res.qps = append(r.res.qps, qp)
		// INIT 访问标志由实现统一置 LOCAL_WRITE 与 REMOTE_READ（D239）。
		if err := api.QPToInit(qp, qpInitParams{PortNum: cfg.PortNum}); err != nil {
			_ = r.res.teardown(api)
			return nil, fmt.Errorf("qp %d to INIT: %w", i, err)
		}
		// 起始 PSN 与被动端同基值逐 QP 递增：RC 的请求与响应共用同一 PSN 序列，
		// 被动方响应流从其 rq_psn（发起方帧内 PSN）派生，两侧对称才能对齐。
		r.qpPSNs = append(r.qpPSNs, stagingPSNBase+uint32(i))
	}
	r.wg.Add(1)
	go r.pollLoop()
	return r, nil
}

// Exchange 执行发起方地址交换（D184、D185）：逐帧发己方参数（rkey 与 addr 置零
// 占位）、收对端参数迁 RTR，再迁 RTS（本地重传参数）；任一步迁移失败整组装配
// 失败（D185）。
func (r *VerbsReader) Exchange(conn net.Conn) error {
	for i, qp := range r.res.qps {
		mine := qpParams{
			GIDIndex: uint32(r.cfg.GIDIndex),
			GID:      r.gid,
			QPN:      r.api.QPNum(qp),
			PSN:      r.qpPSNs[i],
		}
		if err := writeQPParamsFrame(conn, mine); err != nil {
			return err
		}
		peer, err := readQPParamsFrame(conn)
		if err != nil {
			return err
		}
		rtr := qpRTRParams{
			DestQPN:         peer.QPN,
			DGID:            peer.GID,
			SGIDIndex:       uint8(r.cfg.GIDIndex),
			RQPSN:           peer.PSN,
			PortNum:         r.cfg.PortNum,
			PathMTU:         ibvPathMTU2048,
			MaxDestRDAtomic: rtrMaxDestRDAtomic,
			MinRNRTimer:     rtrMinRNRTimer,
		}
		if err := r.api.QPToRTR(qp, rtr); err != nil {
			return fmt.Errorf("qp %d to RTR: %w", i, err)
		}
		rts := qpRTSParams{
			SQPSN:       r.qpPSNs[i],
			Timeout:     rtsTimeoutExp,
			RetryCnt:    rtsRetryCnt,
			RNRRetryCnt: rtsRNRRetryCnt,
			MaxRDAtomic: rtsMaxRDAtomic,
		}
		if err := r.api.QPToRTS(qp, rts); err != nil {
			return fmt.Errorf("qp %d to RTS: %w", i, err)
		}
	}
	return nil
}

// RegisterSink 注册 READ 落点（D185：落点 MR 注册后按缓冲区复用，传输路径不再
// 注册）。落点大小按一次可能的最大整块取，后续 Read 复用同一落点。
func (r *VerbsReader) RegisterSink(size int64) (*readSink, error) {
	m, err := r.api.RegMR(r.res.pd, size, false)
	if err != nil {
		return nil, fmt.Errorf("register read sink: %w", err)
	}
	k := &readSink{mr: m, view: r.api.MRView(m, int(size))}
	r.mu.Lock()
	r.sinks = append(r.sinks, k)
	r.mu.Unlock()
	return k, nil
}

// Read 发起一次 RDMA READ（D185）：按段拆分逐段 post，等待全部段完成事件聚合；
// 主机中转档整块现算 CRC32C 与源端 CRC 比对一次，直落显存档不做整块比对
// （R118）。post 失败按段失败、整块失败（D185）；期限到期按整块失败返回，
// 语义与 TCP 口径一致（D185）。
func (r *VerbsReader) Read(ctx context.Context, sink *readSink, remoteAddr uint64, rkey uint32, total int64, sourceCRC uint32, kind DestKind) error {
	if sink == nil || total <= 0 || total > int64(len(sink.view)) {
		return errors.New("rdma read sink or length invalid")
	}
	segs := readSegments(total, r.cfg.QPCount, r.cfg.StripeThreshold, r.cfg.MaxWRPayload)
	id := r.nextBlockID.Add(1)
	blk := &readBlock{
		remaining: len(segs),
		sink:      sink,
		total:     total,
		sourceCRC: sourceCRC,
		kind:      kind,
		done:      make(chan error, 1),
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return errors.New("verbs reader closed")
	}
	r.blocks[id] = blk
	r.mu.Unlock()

	if err := r.postSegments(id, sink, remoteAddr, rkey, segs); err != nil {
		// post 失败按段失败、整块失败（D185），已 post 段的完成事件随摘除丢弃。
		r.mu.Lock()
		delete(r.blocks, id)
		r.mu.Unlock()
		return err
	}
	select {
	case err := <-blk.done:
		return err
	case <-ctx.Done():
		// 期限摘除后，迟到段完成事件在 dispatch 里按未知块丢弃。
		r.mu.Lock()
		delete(r.blocks, id)
		r.mu.Unlock()
		return fmt.Errorf("rdma read deadline exceeded: %w", ctx.Err())
	case <-r.done:
		r.mu.Lock()
		delete(r.blocks, id)
		r.mu.Unlock()
		return errors.New("verbs reader closed")
	}
}

// postSegments 把段序列逐段 post 到 QP 组：段按 QP 数轮转，段 i 落在落点缓冲
// 偏移 off 起始的区间（D185）。
func (r *VerbsReader) postSegments(id uint64, sink *readSink, remoteAddr uint64, rkey uint32, segs []int64) error {
	var off int64
	for i, n := range segs {
		qp := r.res.qps[i%len(r.res.qps)]
		wrID := id<<32 | uint64(i)
		err := r.api.PostRead(qp, wrID, sink.mr.Addr+uint64(off), sink.mr.LKey,
			uint32(n), remoteAddr+uint64(off), rkey)
		if err != nil {
			return fmt.Errorf("post read segment %d: %w", i, err)
		}
		off += n
	}
	return nil
}

// pollLoop 是 CQ 轮询线程（D185）：按 rdma_cq_poll_batch 口径批量取完成事件，
// 逐条分发给在飞块聚合；轮询错误时全部在飞块按失败上报。
func (r *VerbsReader) pollLoop() {
	defer r.wg.Done()
	for {
		select {
		case <-r.done:
			return
		default:
		}
		wcs, err := r.api.PollCQ(r.res.cq, r.cfg.PollBatch)
		if err != nil {
			r.failAll(fmt.Errorf("poll cq: %w", err))
			time.Sleep(time.Millisecond)
			continue
		}
		for _, wc := range wcs {
			r.dispatch(wc)
		}
		if len(wcs) == 0 {
			time.Sleep(200 * time.Microsecond)
		}
	}
}

// dispatch 处理一条完成事件：WrID 高 32 位是块号、低 32 位是段号；状态错误按
// 段失败、整块失败（D185），段收齐后按落点分档校验（R118）。
func (r *VerbsReader) dispatch(wc wcEntry) {
	id := wc.WrID >> 32
	r.mu.Lock()
	blk, ok := r.blocks[id]
	r.mu.Unlock()
	if !ok {
		return
	}
	var err error
	if wc.Status != wcSuccess {
		err = fmt.Errorf("rdma read segment %d failed with status %d", uint32(wc.WrID), wc.Status)
	} else {
		blk.mu.Lock()
		blk.remaining--
		done := blk.remaining <= 0
		blk.mu.Unlock()
		if !done {
			return
		}
		err = blk.verify()
	}
	if !blk.report(err) {
		return
	}
	r.mu.Lock()
	delete(r.blocks, id)
	r.mu.Unlock()
}

// failAll 把全部在飞块按失败收尾，CQ 轮询不可恢复时兜底（D185）。
func (r *VerbsReader) failAll(cause error) {
	r.mu.Lock()
	blocks := r.blocks
	r.blocks = make(map[uint64]*readBlock)
	r.mu.Unlock()
	for _, blk := range blocks {
		blk.report(fmt.Errorf("rdma read aborted: %w", cause))
	}
}

// Close 关闭发起端：停轮询线程、释放落点注册与全部 verbs 资源，可重复调用。
func (r *VerbsReader) Close() error {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		sinks := r.sinks
		r.sinks = nil
		r.mu.Unlock()
		close(r.done)
		r.wg.Wait()
		for _, k := range sinks {
			_ = r.api.DeregMR(k.mr)
		}
		_ = r.res.teardown(r.api)
	})
	return nil
}

// pickGIDIndex 自动选择 gid index：取 gid 表首个 IPv4 mapped 项（前缀
// ::ffff:0:0/96），与标定探针的缺省口径一致（D237）。Soft-RoCE 的 link-local
// 项在回环网口上无法完成 RTR 迁移的 L2 解析；找不到 mapped 项按装配失败返回。
func pickGIDIndex(api verbsAPI, dev uintptr, port uint8) (int, error) {
	tableLen, err := api.GIDTableLen(dev, port)
	if err != nil || tableLen <= 0 {
		return 0, fmt.Errorf("query gid table length: %v", err)
	}
	if tableLen > gidTableScanMax {
		tableLen = gidTableScanMax
	}
	for i := 0; i < tableLen; i++ {
		gid, err := api.QueryGID(dev, port, i)
		if err != nil {
			continue
		}
		if isIPv4MappedGID(gid) {
			return i, nil
		}
	}
	return 0, fmt.Errorf("gid table has no IPv4 mapped entry, set GIDIndex explicitly")
}

// isIPv4MappedGID 判定 gid 是否为 IPv4 mapped 形态：前 10 字节为零、随后
// 两字节为 0xffff。
func isIPv4MappedGID(gid [16]byte) bool {
	for i := 0; i < 10; i++ {
		if gid[i] != 0 {
			return false
		}
	}
	return gid[10] == 0xff && gid[11] == 0xff
}

// NewPlatformAssembler 是装配器工厂（R139、D121）：cgo 构建下返回真实装配器
// （参数从 rdma_* 配置键构造，D60），ib_uverbs 设备缺失由 Assemble 内部探测并
// 返回 ErrRDMAUnavailable，rdma 路径按装配失败退出，不退化 TCP（D121）；非
// Linux 或 CGO_ENABLED=0 构建编入回环装配器（verbs_stub_other.go）。
func NewPlatformAssembler(cfg VerbsConfig) RDMAAssembler {
	return NewVerbsAssembler(cfg, nil)
}
