package transfer

import (
	"errors"
	"sync"

	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
)

// loopbackBaseAddr 是回环注册内存的基址（D121）：取非零值，保证块级注册地址
// 不与「未回地址」的零值混淆（D184）。
const loopbackBaseAddr = uint64(1) << 20

// LoopbackAssembler 是回环 verbs 装配器（D121）：Assemble 按暂存字节数建立
// 配额并回区级地址，块级注册经 LoopbackVerbs 走注册契约（D184）。本机回环
// 形态无 IB 网卡，注册内存按块驻留（内存占用跟随实际暂存字节，不按配额
// 预分配），字节搬运由接收端回环桩按注册地址模拟（D185）。
type LoopbackAssembler struct{}

// NewLoopbackAssembler 建立回环 verbs 装配器。
func NewLoopbackAssembler() *LoopbackAssembler {
	return &LoopbackAssembler{}
}

// Assemble 建立回环通道并注册暂存内存区（D121）：配额字节数与入参一致，
// 区级地址取基址，rkey 在块级注册时逐次递增。
func (LoopbackAssembler) Assemble(stagingBytes int64) (RDMAVerbs, RDMARegion, error) {
	if stagingBytes <= 0 {
		return nil, RDMARegion{}, errors.New("loopback staging bytes must be positive")
	}
	return newLoopbackVerbs(stagingBytes), RDMARegion{Addr: loopbackBaseAddr, Bytes: stagingBytes}, nil
}

// loopbackVerbs 用块级驻留模拟注册内存（D121）：Register 把块字节驻留为注册
// 块并回递增地址与 rkey，Unregister 释放注册块；驻留字节超出配额按注册失败
// 返回，本次不回地址（D184）。
type loopbackVerbs struct {
	mu       sync.Mutex
	quota    int64
	curBytes int64
	base     uint64
	nextSlot uint64
	rkey     uint32
	blocks   map[uint64][]byte
	closed   bool
}

// newLoopbackVerbs 建立回环注册内存：配额取暂存字节数，地址与 rkey 逐次递增。
func newLoopbackVerbs(quota int64) *loopbackVerbs {
	return &loopbackVerbs{
		quota:  quota,
		base:   loopbackBaseAddr,
		blocks: make(map[uint64][]byte),
	}
}

// Register 注册块缓冲（D184）：块字节驻留为注册块，地址按槽序递增；配额
// 放不下按注册失败返回。
func (v *loopbackVerbs) Register(data []byte) (cache.Region, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return cache.Region{}, errors.New("loopback verbs closed")
	}
	if len(data) == 0 || v.curBytes+int64(len(data)) > v.quota {
		return cache.Region{}, errors.New("loopback staging quota exceeded")
	}
	v.nextSlot++
	v.rkey++
	addr := v.base + v.nextSlot
	stored := make([]byte, len(data))
	copy(stored, data)
	v.blocks[addr] = stored
	v.curBytes += int64(len(data))
	return cache.Region{Addr: addr, RKey: v.rkey}, nil
}

// Unregister 释放块缓冲（D184）：驻留字节随注册块释放回配额；地址未注册时
// 为无害空操作，与重复回执的幂等口径一致。
func (v *loopbackVerbs) Unregister(region cache.Region) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return errors.New("loopback verbs closed")
	}
	data, ok := v.blocks[region.Addr]
	if !ok {
		return nil
	}
	delete(v.blocks, region.Addr)
	v.curBytes -= int64(len(data))
	return nil
}

// Close 关闭回环通道：注册内存随之不可再用。
func (v *loopbackVerbs) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.closed = true
	v.blocks = nil
	return nil
}
