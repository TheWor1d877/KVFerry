package cache

import (
	"errors"
	"hash/crc32"
	"time"
)

// crc32cTable 是 Castagnoli 多项式的查表，与段层块字节校验同一条口径（D200）。
var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// blockCRC32C 对整块字节现算 CRC32C（D200）。
func blockCRC32C(data []byte) uint32 {
	return crc32.Checksum(data, crc32cTable)
}

// 暂存路径的哨兵错误（D182）。调用方据错误决定本次是否回地址：
// 到比例上限、缓存关闭、注册失败与块字节不符都不回地址。
var (
	// ErrStagingDisabled 表示读缓存关闭或未启用暂存区。
	ErrStagingDisabled = errors.New("rdma staging disabled")
	// ErrStagingLimit 表示暂存占读缓存比例到 rdma_staging_pin_pct 上限，本次延迟回地址。
	ErrStagingLimit = errors.New("rdma staging exceeds rdma_staging_pin_pct")
	// ErrStagingRegister 表示块缓冲注册失败，本次不回地址。
	ErrStagingRegister = errors.New("rdma staging register failed")
	// ErrStagingSize 表示块字节与节点口径不符或超过读缓存容量。
	ErrStagingSize = errors.New("rdma staging block size invalid")
)

// DefaultStagingPinPct 是暂存占读缓存比例的缺省上限（D182）。
const DefaultStagingPinPct = 50

// DefaultStagingTTL 是 rkey 有效期缺省值：块期限 60 秒加宽限（D184、D119）。
const DefaultStagingTTL = 75 * time.Second

// StagingOptions 是 RDMA 暂存区构造选项（D182、D184）。
type StagingOptions struct {
	// PinPct 是暂存占读缓存容量的比例上限，缺省 DefaultStagingPinPct，取值 0 到 100。
	PinPct int
	// TTL 是 rkey 有效期；无回执且无撤读时到期释放暂存。
	TTL time.Duration
	// BlockBytes 是节点口径单块字节，用于校验暂存块长度；取 0 不校验。
	BlockBytes int64
	// Registrar 是装配期注入的注册内存抽象（D184、D185）；nil 时暂存无法回地址。
	Registrar Registrar
	// Clock 为 rkey 超期判定提供时刻，nil 用系统时钟；测试注入假时钟。
	Clock func() time.Time
}

type stagingEntry struct {
	// refs 是按请求累计的暂存引用数：一次暂存加一，回执或撤读各减一，归零才解 pin（D184）。
	refs int
	// expiresAt 是 rkey 到期时刻，到期由 SweepStaging 释放（D184）。
	expiresAt time.Time
	// crc 是暂存完成时对整块算出的 CRC32C，暂存块 pin 住到回执为止内存不变，
	// 值随暂存记录保存供 LookupBlocks 应答捎带（D200）。
	crc uint32
}

// NewStaging 建立兼作 RDMA 暂存注册区的读缓存（D182、R116）。
// 暂存复用同一 LRU 与 pin 计数，不另开缓冲池；注册器由装配期 verbs 通道注入。
func NewStaging(capBytes int64, opts StagingOptions) *LRU {
	lru := newLRU(capBytes, opts.Registrar)
	pct := opts.PinPct
	if pct < 0 || pct > 100 {
		pct = DefaultStagingPinPct
	}
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = DefaultStagingTTL
	}
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}
	lru.staging = make(map[string]*stagingEntry)
	lru.stagingPct = pct
	lru.stagingTTL = ttl
	lru.blockBytes = opts.BlockBytes
	lru.clock = clock
	return lru
}

// StagingEnabled 返回是否为暂存区实例（D182）。
func (c *LRU) StagingEnabled() bool { return c.staging != nil }

// Stage 把块放进读缓存并 pin 住，返回其注册地址与 rkey（D182、D184）。
// 暂存完成前不回地址；同一块重复暂存按请求计数加一，回执或撤读逐次减一。
// 到比例上限、注册失败、缓存关闭或块字节不符时返回错误，本次不回地址。
func (c *LRU) Stage(hash string, data []byte) (Region, error) {
	if c.staging == nil || c.capBytes <= 0 {
		return Region{}, ErrStagingDisabled
	}
	if c.blockBytes > 0 && int64(len(data)) != c.blockBytes {
		return Region{}, ErrStagingSize
	}
	if int64(len(data)) > c.capBytes {
		return Region{}, ErrStagingSize
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock()

	if st, ok := c.staging[hash]; ok {
		el, exists := c.entries[hash]
		if !exists {
			delete(c.staging, hash)

			return Region{}, ErrStagingDisabled
		}
		e := el.Value.(*entry)
		if !c.ensureRegisteredLocked(e) {
			return Region{}, ErrStagingRegister
		}
		st.refs++
		st.expiresAt = now.Add(c.stagingTTL)
		e.refs++
		c.ll.MoveToFront(el)
		return e.region, nil
	}

	if c.stagedBytes+int64(len(data)) > c.stagingLimitLocked() {
		return Region{}, ErrStagingLimit
	}

	el, exists := c.entries[hash]
	if !exists {
		c.putLocked(hash, data)
		el, exists = c.entries[hash]
		if !exists {
			return Region{}, ErrStagingSize
		}
	}
	e := el.Value.(*entry)
	if !c.ensureRegisteredLocked(e) {
		return Region{}, ErrStagingRegister
	}
	e.refs++
	c.ll.MoveToFront(el)
	c.staging[hash] = &stagingEntry{refs: 1, expiresAt: now.Add(c.stagingTTL), crc: blockCRC32C(data)}
	c.stagedBytes += int64(len(e.data))
	return e.region, nil
}

// StagingCRC 返回暂存记录保存的整块 CRC32C（D200）：暂存完成时算出，随
// LookupBlocks 应答捎带给接收端（R118）；块不在暂存集合时返回 false。
func (c *LRU) StagingCRC(hash string) (uint32, bool) {
	if c.staging == nil || c.capBytes <= 0 {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.staging[hash]
	if !ok {
		return 0, false
	}
	return st.crc, true
}

// ReleaseStaging 减一次暂存引用，对应读完成回执或撤读通知（D184）。
// 引用归零时解 pin，块回到普通 LRU 可驱逐；键不在暂存集合时为无害空操作。
func (c *LRU) ReleaseStaging(hash string) {
	if c.staging == nil || c.capBytes <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.releaseStagingLocked(hash, 1)
}

// SweepStaging 释放 rkey 到期的暂存并返回块哈希（D184）。
// 无回执且无撤读时按 TTL 到期回收；装配方周期调用。
func (c *LRU) SweepStaging() []string {
	if c.staging == nil || c.capBytes <= 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock()
	var released []string
	for hash, st := range c.staging {
		if now.After(st.expiresAt) {
			c.releaseStagingLocked(hash, st.refs)
			released = append(released, hash)
		}
	}
	return released
}

// releaseStagingLocked 按次数减暂存引用，归零后删除暂存记录并解 pin，调用方须持锁。
func (c *LRU) releaseStagingLocked(hash string, n int) {
	st, ok := c.staging[hash]
	if !ok {
		return
	}
	if n > st.refs {
		n = st.refs
	}
	for i := 0; i < n; i++ {
		if el, exists := c.entries[hash]; exists {
			if e := el.Value.(*entry); e.refs > 0 {
				e.refs--
			}
		}
		st.refs--
		if st.refs == 0 {
			break
		}
	}
	if st.refs > 0 {
		return
	}
	if el, exists := c.entries[hash]; exists {
		c.stagedBytes -= int64(len(el.Value.(*entry).data))
	}
	delete(c.staging, hash)
}

// stagingLimitLocked 返回暂存字节上限，调用方须持锁（D182）。
func (c *LRU) stagingLimitLocked() int64 {
	return c.capBytes * int64(c.stagingPct) / 100
}

// StagingStats 返回暂存占用字节数、暂存块数与比例上限（D182），供打点与诊断。
func (c *LRU) StagingStats() (bytes int64, blocks int, pct int) {
	if c.staging == nil {
		return 0, 0, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stagedBytes, len(c.staging), c.stagingPct
}

// Region 返回块已注册的地址与 rkey；未注册或块不在缓存时返回 false（D184）。
func (c *LRU) Region(hash string) (Region, bool) {
	if c.capBytes <= 0 {
		return Region{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[hash]
	if !ok {
		return Region{}, false
	}
	e := el.Value.(*entry)
	if !e.registered {
		return Region{}, false
	}
	return e.region, true
}
