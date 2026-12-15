//go:build linux && cgo

package transfer

import (
	"errors"
	"fmt"
	"net"
	"sync"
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

// ServeExchange 执行被动方地址交换（D184、D185）：每条交换连接独立建立并持有
// 自己的 QP 组，读前导校验 QP 数后逐帧收对端参数迁 RTR、回己方参数；帧内 rkey
// 与 addr 置零占位，块级寻址用查询应答值（D184）。交换连接即该组会话，连接断开
// 后回收本组 QP；MR 为 PD 级资源，由所有连接共享。
func (s *VerbsStaging) ServeExchange(conn net.Conn) error {
	peerQPCount, err := readExchangePreamble(conn)
	if err != nil {
		return err
	}
	if peerQPCount != s.cfg.QPCount {
		return fmt.Errorf("exchange qp count %d mismatches local %d", peerQPCount, s.cfg.QPCount)
	}
	qps, psns, err := s.newConnectionQPs()
	if err != nil {
		return err
	}
	defer s.destroyQPs(qps)
	for i := range qps {
		qp := qps[i]
		psn := psns[i]
		peer, err := readQPParamsFrame(conn)
		if err != nil {
			return err
		}
		rtr := qpRTRParams{
			DestQPN:         peer.QPN,
			DGID:            peer.GID,
			SGIDIndex:       uint8(s.cfg.GIDIndex),
			RQPSN:           psn,
			PortNum:         s.cfg.PortNum,
			PathMTU:         effectivePathMTU(ibvPathMTU1024, peer.PathMTU),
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
			PSN:      psn,
			PathMTU:  ibvPathMTU1024,
		}
		if err := writeQPParamsFrame(conn, mine); err != nil {
			return err
		}
	}
	// 交换连接持有到发起方关闭：本组 QP 在其存活期间供 RDMA READ 使用，断开后
	// 由 defer 回收，避免与其它 connector 的连接互相重置。
	_ = conn.SetReadDeadline(time.Time{})
	buf := make([]byte, 1)
	for {
		if _, err := conn.Read(buf); err != nil {
			return nil
		}
	}
}

// newConnectionQPs 为一条交换连接建立独立 QP 组并迁 INIT（D185）；失败回收已建
// QP，PSN 从基值逐 QP 递增。
func (s *VerbsStaging) newConnectionQPs() ([]uintptr, []uint32, error) {
	qps := make([]uintptr, 0, s.cfg.QPCount)
	psns := make([]uint32, 0, s.cfg.QPCount)
	for i := 0; i < s.cfg.QPCount; i++ {
		qp, err := s.api.CreateQP(s.res.pd, s.res.cq, 1, 1)
		if err != nil {
			s.destroyQPs(qps)
			return nil, nil, fmt.Errorf("create connection qp %d: %w", i, err)
		}
		qps = append(qps, qp)
		if err := s.api.QPToInit(qp, qpInitParams{PortNum: s.cfg.PortNum}); err != nil {
			s.destroyQPs(qps)
			return nil, nil, fmt.Errorf("connection qp %d to INIT: %w", i, err)
		}
		psns = append(psns, stagingPSNBase+uint32(i))
	}
	return qps, psns, nil
}

// destroyQPs 回收一条连接持有的 QP 组（D185）。
func (s *VerbsStaging) destroyQPs(qps []uintptr) {
	for _, qp := range qps {
		_ = s.api.DestroyQP(qp)
	}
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
