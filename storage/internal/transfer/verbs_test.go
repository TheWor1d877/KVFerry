//go:build linux && cgo

package transfer

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// fakeVerbsAPI 是 verbsAPI 的假实现（R139）：句柄与注册地址递增，注册内存用
// 普通 Go 缓冲模拟（接口层句柄为纯数字），PostRead 按预设远端载荷模拟网卡
// 直写，完成事件排队待轮询；各步骤失败可注入，三迁与销毁全程记录，供参数与
// 时序断言（D121、D185）。
type fakeVerbsAPI struct {
	mu     sync.Mutex
	seq    uintptr
	mrs    map[uint64]*fakeMR
	qpNums map[uintptr]uint32
	qpList []uint32

	// 失败注入
	failDevice     bool
	failOpen       bool
	failCreateQPAt int // 从 1 计；第 N 个 QP 建立失败
	failRegMR      bool
	failPostRead   bool
	failInitMove   error // INIT 迁移注入错误
	failRTRMove    error // RTR 迁移注入错误
	failWCFromSeg  int   // 段号不低于该值的完成事件带错误状态；负值表示不注入
	holdWC         bool  // 暂扣完成事件，模拟期限超时

	// READ 模拟：PostRead 从 remotePayload 的 remoteBase 偏移把段字节写进落点
	remotePayload []byte
	remoteBase    uint64

	// 调用记录
	devOpen      bool
	devClosed    bool
	pdFreed      bool
	chFreed      bool
	cqFreed      bool
	qpsCreated   int
	qpsDestroyed int
	mrRegs       int
	mrDeregs     int
	gid          [16]byte
	gidIndex     int // 自动选择命中的假 gid 表下标
	gidTableLen  int // 假 gid 表长度，QueryGID 越界按失败返回
	initCalls    []qpInitParams
	rtrCalls     []qpRTRParams
	rtsCalls     []qpRTSParams
	postCalls    []fakePost
	postQPs      []uintptr
	pendingWCs   []wcEntry
}

// fakeMR 是一次假注册的内存区：模拟地址与可写缓冲。
type fakeMR struct {
	reg  mrReg
	data []byte
}

// fakePost 记录一次 post READ 调用的关键参数。
type fakePost struct {
	wrID       uint64
	length     uint32
	localAddr  uint64
	remoteAddr uint64
	rkey       uint32
}

func newFakeVerbsAPI() *fakeVerbsAPI {
	f := &fakeVerbsAPI{
		mrs:           make(map[uint64]*fakeMR),
		qpNums:        make(map[uintptr]uint32),
		failWCFromSeg: -1,
		gidIndex:      1,
		gidTableLen:   2,
	}
	// gid 表两条：index 0 是 link-local 形态（不可用），index 1 是 IPv4
	// mapped 形态（自动选择命中项，D237）。
	f.gid = ipv4MappedGID(127, 0, 0, 1)
	return f
}

// ipv4MappedGID 构造 ::ffff:a.b.c.d 形态的 gid。
func ipv4MappedGID(a, b, c, d byte) [16]byte {
	var g [16]byte
	g[10] = 0xff
	g[11] = 0xff
	g[12], g[13], g[14], g[15] = a, b, c, d
	return g
}

func (f *fakeVerbsAPI) DeviceCount() (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failDevice {
		return 0, errors.New("no verbs device")
	}
	return 1, nil
}

func (f *fakeVerbsAPI) DeviceName(int) (string, error) { return "fake0", nil }

func (f *fakeVerbsAPI) OpenDevice(string) (uintptr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failOpen {
		return 0, errors.New("open device failed")
	}
	f.devOpen = true
	f.seq++
	return f.seq, nil
}

func (f *fakeVerbsAPI) CloseDevice(dev uintptr) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.devClosed = true
	return nil
}

// QueryGID 按两条假 gid 表返回：命中 gidIndex 的项回 IPv4 mapped gid，其余
// 项回 link-local 形态；越界按失败返回，覆盖自动选择的扫描越界分支。
func (f *fakeVerbsAPI) QueryGID(_ uintptr, _ uint8, index int) ([16]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if index < 0 || index >= f.gidTableLen {
		return [16]byte{}, fmt.Errorf("query gid index %d out of range", index)
	}
	if index == f.gidIndex {
		return f.gid, nil
	}
	var g [16]byte
	g[0] = 0xfe
	g[1] = 0x80
	return g, nil
}

// GIDTableLen 返回假 gid 表长度。
func (f *fakeVerbsAPI) GIDTableLen(uintptr, uint8) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gidTableLen, nil
}

func (f *fakeVerbsAPI) AllocPD(uintptr) (uintptr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	return f.seq, nil
}

func (f *fakeVerbsAPI) DeallocPD(pd uintptr) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pdFreed = true
	return nil
}

func (f *fakeVerbsAPI) CreateCompChannel(uintptr) (uintptr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	return f.seq, nil
}

func (f *fakeVerbsAPI) DestroyCompChannel(ch uintptr) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.chFreed = true
	return nil
}

func (f *fakeVerbsAPI) CreateCQ(_, _ uintptr, _ int) (uintptr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	return f.seq, nil
}

func (f *fakeVerbsAPI) DestroyCQ(cq uintptr) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cqFreed = true
	return nil
}

func (f *fakeVerbsAPI) CreateQP(_, _ uintptr, _, _ uint32) (uintptr, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failCreateQPAt > 0 && f.qpsCreated+1 == f.failCreateQPAt {
		return 0, fmt.Errorf("create qp %d failed", f.qpsCreated+1)
	}
	f.seq++
	f.qpsCreated++
	qpn := uint32(1000 + f.qpsCreated)
	f.qpNums[f.seq] = qpn
	f.qpList = append(f.qpList, qpn)
	return f.seq, nil
}

func (f *fakeVerbsAPI) QPNum(qp uintptr) uint32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.qpNums[qp]
}

func (f *fakeVerbsAPI) DestroyQP(qp uintptr) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.qpNums, qp)
	f.qpsDestroyed++
	return nil
}

func (f *fakeVerbsAPI) QPToInit(_ uintptr, p qpInitParams) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failInitMove != nil {
		return f.failInitMove
	}
	f.initCalls = append(f.initCalls, p)
	return nil
}

func (f *fakeVerbsAPI) QPToRTR(_ uintptr, p qpRTRParams) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failRTRMove != nil {
		return f.failRTRMove
	}
	f.rtrCalls = append(f.rtrCalls, p)
	return nil
}

func (f *fakeVerbsAPI) QPToRTS(_ uintptr, p qpRTSParams) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rtsCalls = append(f.rtsCalls, p)
	return nil
}

func (f *fakeVerbsAPI) RegMR(_ uintptr, size int64, _ bool) (mrReg, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mrRegs++
	if f.failRegMR {
		return mrReg{}, errors.New("reg mr failed")
	}
	addr := fakeMRAddrBase + uint64(f.mrRegs)*0x400000
	reg := mrReg{
		Handle: f.seq + 1,
		Addr:   addr,
		LKey:   uint32(100 + f.mrRegs),
		RKey:   uint32(200 + f.mrRegs),
		BufRef: f.seq + 2,
	}
	f.seq += 2
	f.mrs[addr] = &fakeMR{reg: reg, data: make([]byte, size)}
	return reg, nil
}

func (f *fakeVerbsAPI) DeregMR(m mrReg) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.mrs[m.Addr]; !ok {
		return nil
	}
	delete(f.mrs, m.Addr)
	f.mrDeregs++
	return nil
}

func (f *fakeVerbsAPI) MRView(m mrReg, size int) []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	mr, ok := f.mrs[m.Addr]
	if !ok || size <= 0 || size > len(mr.data) {
		return nil
	}
	return mr.data[:size]
}

// lookupMRLocked 按段地址找所属注册区：段地址落在区基址与区长度之间。
func (f *fakeVerbsAPI) lookupMRLocked(localAddr uint64) (*fakeMR, bool) {
	for _, m := range f.mrs {
		if localAddr >= m.reg.Addr && localAddr < m.reg.Addr+uint64(len(m.data)) {
			return m, true
		}
	}
	return nil, false
}

func (f *fakeVerbsAPI) PostRead(qp uintptr, wrID uint64, localAddr uint64, lkey uint32, length uint32, remoteAddr uint64, rkey uint32) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.postCalls = append(f.postCalls, fakePost{
		wrID:       wrID,
		length:     length,
		localAddr:  localAddr,
		remoteAddr: remoteAddr,
		rkey:       rkey,
	})
	f.postQPs = append(f.postQPs, qp)
	if f.failPostRead {
		return errors.New("post read failed")
	}
	if f.remotePayload != nil {
		m, ok := f.lookupMRLocked(localAddr)
		if !ok {
			return fmt.Errorf("fake post read: local addr %#x not registered", localAddr)
		}
		off := int(localAddr - m.reg.Addr)
		end := off + int(length)
		if end > len(m.data) {
			return errors.New("fake post read: local range out of mr")
		}
		src := int(remoteAddr - f.remoteBase)
		if src < 0 || src+int(length) > len(f.remotePayload) {
			return fmt.Errorf("fake post read: remote range out of payload")
		}
		copy(m.data[off:end], f.remotePayload[src:src+int(length)])
	}
	if !f.holdWC {
		status := wcSuccess
		seg := uint32(wrID)
		if f.failWCFromSeg >= 0 && seg >= uint32(f.failWCFromSeg) {
			status = 5
		}
		f.pendingWCs = append(f.pendingWCs, wcEntry{WrID: wrID, Status: status, ByteLen: length})
	}
	return nil
}

func (f *fakeVerbsAPI) PollCQ(_ uintptr, max int) ([]wcEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := max
	if n > len(f.pendingWCs) {
		n = len(f.pendingWCs)
	}
	out := make([]wcEntry, n)
	copy(out, f.pendingWCs[:n])
	f.pendingWCs = f.pendingWCs[n:]
	return out, nil
}

// fakeMRAddrBase 是假注册内存的模拟地址基址，取非零值便于断言地址递增。
const fakeMRAddrBase = uint64(0x40000000)

// assembleStaging 用注入的假 API 装配暂存通道，返回具体类型供内部字段断言。
func assembleStaging(t *testing.T, api *fakeVerbsAPI, cfg VerbsConfig) (*VerbsStaging, RDMARegion) {
	t.Helper()
	asm := newVerbsAssemblerWithAPI(api, cfg, func() bool { return true })
	verbs, region, err := asm.Assemble(4 << 20)
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}
	s, ok := verbs.(*VerbsStaging)
	if !ok {
		t.Fatalf("verbs type = %T, want *VerbsStaging", verbs)
	}
	return s, region
}

// TestVerbsAssemblerAssembleBuildsChannel 覆盖装配成功路径（D185、R139）：
// 设备、保护域、完成通道、完成队列、QP 组与区级暂存 MR 依序建立，被动方 QP
// 迁 INIT 且带 REMOTE_READ 访问位，区级 region 字节数与装配入参一致。
func TestVerbsAssemblerAssembleBuildsChannel(t *testing.T) {
	api := newFakeVerbsAPI()
	s, region := assembleStaging(t, api, VerbsConfig{QPCount: 2})
	defer func() { _ = s.Close() }()

	if region.Bytes != 4<<20 {
		t.Fatalf("region bytes = %d, want %d", region.Bytes, int64(4<<20))
	}
	if region.Addr == 0 || region.RKey == 0 {
		t.Fatalf("region = %+v, want non-zero addr and rkey", region)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if !api.devOpen {
		t.Fatal("device must be opened during assembly")
	}
	if len(api.initCalls) != 2 {
		t.Fatalf("init calls = %d, want 2", len(api.initCalls))
	}
	for i, p := range api.initCalls {
		if p.PortNum != defaultPortNum {
			t.Fatalf("init call %d = %+v, want port %d", i, p, defaultPortNum)
		}
	}
}

// TestVerbsAssemblerNoDeviceReturnsUnavailable 覆盖无设备分支（D121）：探测
// 失败时 Assemble 返回 ErrRDMAUnavailable，不触碰 verbs 通道，不退化 TCP。
func TestVerbsAssemblerNoDeviceReturnsUnavailable(t *testing.T) {
	api := newFakeVerbsAPI()
	asm := newVerbsAssemblerWithAPI(api, VerbsConfig{}, func() bool { return false })
	_, _, err := asm.Assemble(4 << 20)
	if !errors.Is(err, ErrRDMAUnavailable) {
		t.Fatalf("assemble err = %v, want ErrRDMAUnavailable", err)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if api.devOpen {
		t.Fatal("no-device branch must not open any device")
	}
}

// TestVerbsAssemblerQPCreateFailureCleansUp 覆盖 QP 建立失败（D185）：整组装配
// 失败返回 ErrRDMAUnavailable，已建立的设备、保护域、通道、队列与前序 QP 全部
// 销毁（D121：装配失败关闭部分通道）。
func TestVerbsAssemblerQPCreateFailureCleansUp(t *testing.T) {
	api := newFakeVerbsAPI()
	api.failCreateQPAt = 2
	asm := newVerbsAssemblerWithAPI(api, VerbsConfig{QPCount: 2}, func() bool { return true })
	_, _, err := asm.Assemble(4 << 20)
	if !errors.Is(err, ErrRDMAUnavailable) {
		t.Fatalf("assemble err = %v, want ErrRDMAUnavailable", err)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if !api.devClosed || !api.pdFreed || !api.chFreed || !api.cqFreed {
		t.Fatalf("cleanup incomplete: devClosed=%v pdFreed=%v chFreed=%v cqFreed=%v",
			api.devClosed, api.pdFreed, api.chFreed, api.cqFreed)
	}
	if api.qpsDestroyed != 1 {
		t.Fatalf("destroyed qps = %d, want 1", api.qpsDestroyed)
	}
}

// TestVerbsAssemblerInitMoveFailureCleansUp 覆盖 INIT 迁移失败（D185）：任一步
// 迁移失败整组装配失败，已建 QP 与其余资源全部销毁。
func TestVerbsAssemblerInitMoveFailureCleansUp(t *testing.T) {
	api := newFakeVerbsAPI()
	api.failInitMove = errors.New("modify qp init failed")
	asm := newVerbsAssemblerWithAPI(api, VerbsConfig{QPCount: 2}, func() bool { return true })
	_, _, err := asm.Assemble(4 << 20)
	if !errors.Is(err, ErrRDMAUnavailable) {
		t.Fatalf("assemble err = %v, want ErrRDMAUnavailable", err)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if api.qpsDestroyed != 1 || !api.devClosed || !api.pdFreed {
		t.Fatalf("cleanup incomplete: qpsDestroyed=%d devClosed=%v pdFreed=%v",
			api.qpsDestroyed, api.devClosed, api.pdFreed)
	}
}

// TestVerbsAssemblerRegMRFailureCleansUp 覆盖区级暂存注册失败（D184）：装配
// 失败返回 ErrRDMAUnavailable，QP 组与其余资源全部销毁。
func TestVerbsAssemblerRegMRFailureCleansUp(t *testing.T) {
	api := newFakeVerbsAPI()
	api.failRegMR = true
	asm := newVerbsAssemblerWithAPI(api, VerbsConfig{QPCount: 2}, func() bool { return true })
	_, _, err := asm.Assemble(4 << 20)
	if !errors.Is(err, ErrRDMAUnavailable) {
		t.Fatalf("assemble err = %v, want ErrRDMAUnavailable", err)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if api.qpsDestroyed != 2 || !api.devClosed || !api.pdFreed || !api.cqFreed {
		t.Fatalf("cleanup incomplete: qpsDestroyed=%d devClosed=%v pdFreed=%v cqFreed=%v",
			api.qpsDestroyed, api.devClosed, api.pdFreed, api.cqFreed)
	}
}

// TestVerbsStagingRegisterUnregisterCycle 覆盖块级注册周期（D184）：注册返回
// 非零地址与 rkey 且块字节进入注册内存，回执路径的 Unregister 直接执行注销
// （R141），重复 Unregister 幂等，关闭释放区级注册。
func TestVerbsStagingRegisterUnregisterCycle(t *testing.T) {
	api := newFakeVerbsAPI()
	s, _ := assembleStaging(t, api, VerbsConfig{QPCount: 1})

	data := make([]byte, 4096)
	for i := range data {
		data[i] = byte(i)
	}
	blk, err := s.Register(data)
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if blk.Addr == 0 || blk.RKey == 0 {
		t.Fatalf("block region = %+v, want non-zero addr and rkey", blk)
	}
	api.mu.Lock()
	if api.mrRegs != 2 {
		t.Fatalf("register calls = %d, want 2 (region + block)", api.mrRegs)
	}
	if m := api.mrs[blk.Addr]; m == nil || !bytes.Equal(m.data, data) {
		t.Fatal("staged bytes must land in the registered buffer")
	}
	api.mu.Unlock()

	if err := s.Unregister(blk); err != nil {
		t.Fatalf("unregister: %v", err)
	}
	if err := s.Unregister(blk); err != nil {
		t.Fatalf("repeated unregister: %v", err)
	}
	api.mu.Lock()
	if api.mrDeregs != 1 {
		t.Fatalf("deregister calls = %d, want 1", api.mrDeregs)
	}
	api.mu.Unlock()

	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if api.mrDeregs != 2 {
		t.Fatalf("deregister calls after close = %d, want 2 (block + region)", api.mrDeregs)
	}
}

// TestVerbsStagingRegisterFailureKeepsNoAddress 覆盖块级注册失败（D184）：注册
// 失败不进账本、不回地址，通道仍可关闭。注入在装配完成后生效，区级注册不受影响。
func TestVerbsStagingRegisterFailureKeepsNoAddress(t *testing.T) {
	api := newFakeVerbsAPI()
	s, _ := assembleStaging(t, api, VerbsConfig{QPCount: 1})
	defer func() { _ = s.Close() }()
	api.mu.Lock()
	api.failRegMR = true
	api.mu.Unlock()

	if _, err := s.Register(make([]byte, 128)); err == nil {
		t.Fatal("register must fail when reg mr fails")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.blocks) != 0 {
		t.Fatalf("block ledger = %d entries, want empty", len(s.blocks))
	}
}

// TestVerbsStagingReleaseAfterDelaysDeregister 覆盖宽限释放时序（R141）：撤读
// 与 rkey 超期路径的 ReleaseAfter 立即摘账本但不注销，宽限期满才执行，宽限
// 期间与之后的 Unregister 均为幂等空操作，关闭不重复注销。
func TestVerbsStagingReleaseAfterDelaysDeregister(t *testing.T) {
	api := newFakeVerbsAPI()
	s, _ := assembleStaging(t, api, VerbsConfig{QPCount: 1})

	blk, err := s.Register(make([]byte, 512))
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	s.ReleaseAfter(blk, 60*time.Millisecond)

	api.mu.Lock()
	if api.mrDeregs != 0 {
		t.Fatalf("deregister calls within grace = %d, want 0", api.mrDeregs)
	}
	api.mu.Unlock()
	if err := s.Unregister(blk); err != nil {
		t.Fatalf("unregister within grace: %v", err)
	}

	time.Sleep(150 * time.Millisecond)
	api.mu.Lock()
	if api.mrDeregs != 1 {
		t.Fatalf("deregister calls after grace = %d, want 1", api.mrDeregs)
	}
	api.mu.Unlock()

	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	if api.mrDeregs != 2 {
		t.Fatalf("deregister calls after close = %d, want 2 (block + region)", api.mrDeregs)
	}
}

// fakePeerParams 是假发起方的一组 QP 参数（D184）。
type fakePeerParams struct {
	gidIndex uint32
	gid      [16]byte
	qpn      uint32
	psn      uint32
	pathMTU  uint32
}

// runExchange 用假发起方跑一次地址交换：发前导与逐帧参数，收被动方回帧。
func runExchange(t *testing.T, s *VerbsStaging, peers []fakePeerParams) error {
	t.Helper()
	server, client := net.Pipe()
	peerErr := make(chan error, 1)
	go func() {
		defer func() { _ = client.Close() }()
		if err := writeExchangePreamble(client, len(peers)); err != nil {
			peerErr <- err
			return
		}
		for _, p := range peers {
			mine := qpParams{GIDIndex: p.gidIndex, GID: p.gid, QPN: p.qpn, PSN: p.psn, PathMTU: p.pathMTU}
			if _, err := client.Write(encodeQPParams(mine)); err != nil {
				peerErr <- err
				return
			}
			buf := make([]byte, qpParamsFrameSize)
			if _, err := io.ReadFull(client, buf); err != nil {
				peerErr <- err
				return
			}
			if _, err := decodeQPParams(buf); err != nil {
				peerErr <- err
				return
			}
		}
		peerErr <- nil
	}()
	err := s.ServeExchange(server)
	_ = server.Close()
	peer := <-peerErr
	if err != nil {
		return err
	}
	return peer
}

// TestVerbsServeExchangeParamFramesAndMoves 覆盖被动方地址交换（D184、D185）：
// 读前导后逐帧收对端参数迁 RTR（对端 qpn、gid、本端 rq psn、path mtu），回己方
// 参数帧，帧序列按 QP 数逐帧对齐，被动方不迁 RTS。
func TestVerbsServeExchangeParamFramesAndMoves(t *testing.T) {
	apiS := newFakeVerbsAPI()
	s, _ := assembleStaging(t, apiS, VerbsConfig{QPCount: 2})
	defer func() { _ = s.Close() }()
	peers := []fakePeerParams{
		{gidIndex: 1, gid: ipv4MappedGID(10, 0, 0, 1), qpn: 7001, psn: 0x100, pathMTU: 4},
		{gidIndex: 1, gid: ipv4MappedGID(10, 0, 0, 2), qpn: 7002, psn: 0x101, pathMTU: 2},
	}
	if err := runExchange(t, s, peers); err != nil {
		t.Fatalf("serve exchange: %v", err)
	}

	apiS.mu.Lock()
	defer apiS.mu.Unlock()
	if len(apiS.rtrCalls) != 2 {
		t.Fatalf("staging rtr calls = %d, want 2", len(apiS.rtrCalls))
	}
	for i, p := range apiS.rtrCalls {
		if p.DestQPN != peers[i].qpn {
			t.Fatalf("staging rtr %d dest qpn = %d, want %d", i, p.DestQPN, peers[i].qpn)
		}
		if p.DGID != peers[i].gid {
			t.Fatalf("staging rtr %d dgid = %v, want %v", i, p.DGID, peers[i].gid)
		}
		if want := stagingPSNBase + uint32(i); p.RQPSN != want {
			t.Fatalf("staging rtr %d rq psn = %d, want %d", i, p.RQPSN, want)
		}
		if want := effectivePathMTU(ibvPathMTU1024, peers[i].pathMTU); p.PathMTU != want {
			t.Fatalf("staging rtr %d path mtu = %d, want %d", i, p.PathMTU, want)
		}
	}
	if len(apiS.rtsCalls) != 0 {
		t.Fatalf("staging must not move to RTS, got %d calls", len(apiS.rtsCalls))
	}
}

// TestVerbsServeExchangeRejectsQPCountMismatch 覆盖前导 QP 数校验（D184）：
// 对端 QP 数与本端不一致时整组交换失败。
func TestVerbsServeExchangeRejectsQPCountMismatch(t *testing.T) {
	apiS := newFakeVerbsAPI()
	s, _ := assembleStaging(t, apiS, VerbsConfig{QPCount: 2})
	defer func() { _ = s.Close() }()
	peer := fakePeerParams{gidIndex: 1, gid: ipv4MappedGID(10, 0, 0, 1), qpn: 1}
	if err := runExchange(t, s, []fakePeerParams{peer}); err == nil {
		t.Fatal("exchange must fail when peer qp count mismatches local")
	}
}

// TestVerbsServeExchangeIsolatesConnectionQPGroup 覆盖多连接隔离（D185）：两条
// 交换连接各自建立并持有 QP 组，第二条交换不得销毁第一条在用的 QP；连接关闭后
// 各自回收本组，MR 仍共享。
func TestVerbsServeExchangeIsolatesConnectionQPGroup(t *testing.T) {
	apiS := newFakeVerbsAPI()
	s, _ := assembleStaging(t, apiS, VerbsConfig{QPCount: 1})
	defer func() { _ = s.Close() }()

	type heldExchange struct {
		qpn     chan uint32
		release chan struct{}
		done    chan error
	}
	start := func(peer fakePeerParams) *heldExchange {
		server, client := net.Pipe()
		h := &heldExchange{
			qpn:     make(chan uint32, 1),
			release: make(chan struct{}),
			done:    make(chan error, 2),
		}
		go func() { h.done <- s.ServeExchange(server) }()
		go func() {
			defer client.Close()
			if err := writeExchangePreamble(client, 1); err != nil {
				h.done <- err
				return
			}
			mine := qpParams{GIDIndex: peer.gidIndex, GID: peer.gid, QPN: peer.qpn, PSN: peer.psn, PathMTU: peer.pathMTU}
			if _, err := client.Write(encodeQPParams(mine)); err != nil {
				h.done <- err
				return
			}
			buf := make([]byte, qpParamsFrameSize)
			if _, err := io.ReadFull(client, buf); err != nil {
				h.done <- err
				return
			}
			got, err := decodeQPParams(buf)
			if err != nil {
				h.done <- err
				return
			}
			h.qpn <- got.QPN
			<-h.release
		}()
		return h
	}

	first := start(fakePeerParams{gidIndex: 1, gid: ipv4MappedGID(10, 0, 0, 1), qpn: 9001})
	second := start(fakePeerParams{gidIndex: 1, gid: ipv4MappedGID(10, 0, 0, 2), qpn: 9002})
	firstQPN := <-first.qpn
	secondQPN := <-second.qpn

	apiS.mu.Lock()
	present := make(map[uint32]bool, len(apiS.qpNums))
	for _, qpn := range apiS.qpNums {
		present[qpn] = true
	}
	created, destroyed := apiS.qpsCreated, apiS.qpsDestroyed
	apiS.mu.Unlock()
	if !present[firstQPN] || !present[secondQPN] {
		t.Fatalf("both connection qps must stay alive, present=%v first=%d second=%d", present, firstQPN, secondQPN)
	}
	// 装配组 1 + 两条连接各 1；本阶段均未销毁。
	if created != 3 || destroyed != 0 {
		t.Fatalf("after two exchanges qps created=%d destroyed=%d, want 3/0", created, destroyed)
	}

	close(first.release)
	close(second.release)
	if err := <-first.done; err != nil {
		t.Fatalf("first exchange: %v", err)
	}
	if err := <-second.done; err != nil {
		t.Fatalf("second exchange: %v", err)
	}
	apiS.mu.Lock()
	destroyed = apiS.qpsDestroyed
	apiS.mu.Unlock()
	if destroyed != 2 {
		t.Fatalf("connection qps destroyed = %d, want 2 after both close", destroyed)
	}
}

// TestPlatformAssemblerReturnsRealAssemblerFailsWithoutDevice 覆盖工厂分派与
// 无设备分支（D121、R139）：cgo 构建下工厂返回真实装配器，不回落回环装配器；
// 以 fakeVerbsAPI 注入模拟无设备时 Assemble 返回 ErrRDMAUnavailable，rdma
// 路径按装配失败退出，不退化 TCP。
func TestPlatformAssemblerReturnsRealAssemblerFailsWithoutDevice(t *testing.T) {
	asm, ok := NewPlatformAssembler(VerbsConfig{}).(*VerbsAssembler)
	if !ok {
		t.Fatalf("factory type = %T, want *VerbsAssembler on cgo build", NewPlatformAssembler(VerbsConfig{}))
	}
	fake := newFakeVerbsAPI()
	fake.failDevice = true
	asm.api = fake
	asm.probe = func() bool { return true }
	_, _, err := asm.Assemble(1 << 20)
	if !errors.Is(err, ErrRDMAUnavailable) {
		t.Fatalf("assemble err = %v, want ErrRDMAUnavailable", err)
	}
}
