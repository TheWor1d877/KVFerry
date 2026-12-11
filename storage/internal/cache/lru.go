package cache

import (
	"container/list"
	"sync"
	"sync/atomic"
	"time"
)

// Region 是注册内存区中的一块：地址与远端注册键（D184）。
type Region struct {
	Addr uint64
	RKey uint32
}

// Registrar 是注册内存的抽象（D182、D184）：装配期由 verbs 通道注入，测试用替身。
// Register 返回块缓冲的地址与 rkey，Unregister 在缓存淘汰或覆盖时释放注册。
type Registrar interface {
	Register(data []byte) (Region, error)
	Unregister(Region) error
}

// LRU 是 DRAM 读缓存，按块哈希做键，容量按字节计（D42）。
// 命中移队首，容量满淘汰队尾；容量取 0 时整块关闭，所有读直接走 NVMe，命中计数恒为零。
// 读缓存兼 RDMA 暂存注册区（D182、R116）：暂存块复用同一 LRU 与 pin 计数，
// 不另开缓冲池。
type LRU struct {
	mu       sync.Mutex
	capBytes int64
	curBytes int64
	ll       *list.List
	entries  map[string]*list.Element
	hits     atomic.Int64
	// reg 为 nil 时按纯 TCP 读缓存运行，不建立内存注册（D42、D121）。
	reg Registrar
	// 暂存状态（D182）：staging 记录按请求计数的暂存引用与 rkey 到期时刻，
	// stagedBytes 与 stagingPct 控制暂存占读缓存的比例上限。
	staging     map[string]*stagingEntry
	stagedBytes int64
	stagingPct  int
	stagingTTL  time.Duration
	blockBytes  int64
	clock       func() time.Time
}

type entry struct {
	hash string
	data []byte
	// refs 是发送端 zerocopy 与 RDMA 暂存的引用计数。大于零表示内核可能仍在读块页
	// 或对端仍要经 RDMA READ 读该块，驱逐与覆写必须跳过该块（R38、D182）。
	refs int
	// region 是块缓冲的注册地址；registered 为 false 表示注册失败或未启用注册。
	region     Region
	registered bool
}

// New 建立读缓存，capBytes 取 0 时缓存关闭（D42）。
func New(capBytes int64) *LRU {
	return newLRU(capBytes, nil)
}

func newLRU(capBytes int64, reg Registrar) *LRU {
	return &LRU{
		capBytes: capBytes,
		ll:       list.New(),
		entries:  make(map[string]*list.Element),
		reg:      reg,
		clock:    time.Now,
	}
}

// Get 返回缓存命中结果；命中把该键移到队首并累加命中计数。
// 返回的切片与缓存内部共享，调用方只读不得修改。
// 关闭状态下恒未命中（D42）。
func (c *LRU) Get(hash string) ([]byte, bool) {
	if c.capBytes <= 0 {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[hash]; ok {
		c.ll.MoveToFront(el)
		c.hits.Add(1)
		return el.Value.(*entry).data, true
	}
	return nil, false
}

// Put 写入缓存；容量满时从队尾淘汰，单块超过总容量的块不缓存（D42）。
// 关闭状态下为空操作。
// 引用计数大于零的块正在被 zerocopy 发送或 RDMA 暂存，覆写会换掉内核仍在读的页，
// 此时只把它提到队首、保持原数据；驱逐循环也跳过这类块（D182）。
func (c *LRU) Put(hash string, data []byte) {
	if c.capBytes <= 0 || int64(len(data)) > c.capBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.putLocked(hash, data)
}

// putLocked 是 Put 的持锁实现；暂存路径沿用同一入口，不重复一套插入逻辑（R116）。
func (c *LRU) putLocked(hash string, data []byte) {
	if el, ok := c.entries[hash]; ok {
		old := el.Value.(*entry)
		if old.refs > 0 {
			c.ll.MoveToFront(el)
			return
		}
		c.unregisterLocked(old)
		c.curBytes += int64(len(data) - len(old.data))
		old.data = data
		c.registerLocked(old)
		c.ll.MoveToFront(el)
	} else {
		el := c.ll.PushFront(&entry{hash: hash, data: data})
		c.entries[hash] = el
		c.curBytes += int64(len(data))
		c.registerLocked(el.Value.(*entry))
	}
	for c.curBytes > c.capBytes {
		victim := c.evictableLocked()
		if victim == nil {
			// 全部条目都在发送或暂存中，暂不回收，等 Unpin 后的下一次 Put 再收敛。
			break
		}
		e := victim.Value.(*entry)
		c.unregisterLocked(e)
		c.ll.Remove(victim)
		delete(c.entries, e.hash)
		if _, staged := c.staging[e.hash]; staged {
			delete(c.staging, e.hash)
			c.stagedBytes -= int64(len(e.data))
		}
		c.curBytes -= int64(len(e.data))
	}
}

// registerLocked 为条目注册内存；未注入注册器时保持未注册，纯 TCP 路径不受影响。
func (c *LRU) registerLocked(e *entry) {
	e.registered = false
	e.region = Region{}
	if c.reg == nil {
		return
	}
	if r, err := c.reg.Register(e.data); err == nil {
		e.region = r
		e.registered = true
	}
}

// ensureRegisteredLocked 为条目补注册，返回是否可用作 RDMA 暂存（D184）。
// 普通 Put 注册失败只影响地址回报，Stage 在此处把失败作为不回地址处理。
func (c *LRU) ensureRegisteredLocked(e *entry) bool {
	if e.registered {
		return true
	}
	c.registerLocked(e)
	return e.registered
}

// unregisterLocked 释放条目已建立的注册；未注册或注册器缺失时为空操作。
func (c *LRU) unregisterLocked(e *entry) {
	if !e.registered || c.reg == nil {
		return
	}
	_ = c.reg.Unregister(e.region)
	e.registered = false
	e.region = Region{}
}

// evictableLocked 从队尾向前找第一个引用计数为零的条目，调用方须持锁。
// 只驱逐可回收块，pinned 块留在原位置等待通知到达后的 Unpin（D182）。
func (c *LRU) evictableLocked() *list.Element {
	for el := c.ll.Back(); el != nil; el = el.Prev() {
		if el.Value.(*entry).refs == 0 {
			return el
		}
	}
	return nil
}

// Pin 给一个在缓存中的块加引用，发送端 zerocopy 前调用。
// 块不在缓存时返回 false，调用方回退到 sendfile 路径。
func (c *LRU) Pin(hash string) bool {
	if c.capBytes <= 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[hash]
	if !ok {
		return false
	}
	el.Value.(*entry).refs++
	return true
}

// Unpin 减一次引用，收到 zerocopy 完成通知后调用；下限为零。
func (c *LRU) Unpin(hash string) {
	if c.capBytes <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[hash]
	if !ok {
		return
	}
	if e := el.Value.(*entry); e.refs > 0 {
		e.refs--
	}
}

// Remove 从读缓存移除一个块（D293）：显式释放与下沉回收后，同一哈希不再命中
// 旧数据。引用计数大于零时跳过，内核可能仍在读块页，交给后续淘汰收敛。
func (c *LRU) Remove(hash string) {
	if c.capBytes <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[hash]
	if !ok {
		return
	}
	e := el.Value.(*entry)
	if e.refs > 0 {
		return
	}
	c.unregisterLocked(e)
	c.ll.Remove(el)
	delete(c.entries, hash)
	if _, staged := c.staging[e.hash]; staged {
		delete(c.staging, e.hash)
		c.stagedBytes -= int64(len(e.data))
	}
	c.curBytes -= int64(len(e.data))
}

// RefCount 返回块的当前引用计数，用于测试与诊断；块不在缓存时返回 0。
func (c *LRU) RefCount(hash string) int {
	if c.capBytes <= 0 {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[hash]
	if !ok {
		return 0
	}
	return el.Value.(*entry).refs
}

// Hits 返回命中计数；关闭状态下恒为零（D42）。
func (c *LRU) Hits() int64 {
	return c.hits.Load()
}

// Len 返回缓存条目数。
func (c *LRU) Len() int {
	if c.capBytes <= 0 {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}

// Bytes 返回当前缓存字节数。
func (c *LRU) Bytes() int64 {
	if c.capBytes <= 0 {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.curBytes
}
