package cache

import (
	"container/list"
	"sync"
	"sync/atomic"
)

// LRU 是 DRAM 读缓存，按块哈希做键，容量按字节计（D42）。
// 命中移队首，容量满淘汰队尾；容量取 0 时整块关闭，所有读直接走 NVMe，命中计数恒为零。
type LRU struct {
	mu       sync.Mutex
	capBytes int64
	curBytes int64
	ll       *list.List
	entries  map[string]*list.Element
	hits     atomic.Int64
}

type entry struct {
	hash string
	data []byte
	// refs 是发送端 zerocopy 的引用计数。大于零表示内核可能仍在读块页，
	// 驱逐必须跳过该块，否则对端收到的块字节与 CRC 对不上（R38 对应的坑）。
	refs int
}

// New 建立读缓存，capBytes 取 0 时缓存关闭（D42）。
func New(capBytes int64) *LRU {
	return &LRU{
		capBytes: capBytes,
		ll:       list.New(),
		entries:  make(map[string]*list.Element),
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
// 引用计数大于零的块正在被 zerocopy 发送，覆写会换掉内核仍在读的页，
// 此时只把它提到队首、保持原数据；驱逐循环也跳过这类块。
func (c *LRU) Put(hash string, data []byte) {
	if c.capBytes <= 0 || int64(len(data)) > c.capBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.entries[hash]; ok {
		old := el.Value.(*entry)
		if old.refs > 0 {
			c.ll.MoveToFront(el)
			return
		}
		c.curBytes += int64(len(data) - len(old.data))
		old.data = data
		c.ll.MoveToFront(el)
	} else {
		el := c.ll.PushFront(&entry{hash: hash, data: data})
		c.entries[hash] = el
		c.curBytes += int64(len(data))
	}
	for c.curBytes > c.capBytes {
		victim := c.evictableLocked()
		if victim == nil {
			// 全部条目都在发送中，暂不回收，等 Unpin 后的下一次 Put 再收敛。
			break
		}
		e := victim.Value.(*entry)
		c.ll.Remove(victim)
		delete(c.entries, e.hash)
		c.curBytes -= int64(len(e.data))
	}
}

// evictableLocked 从队尾向前找第一个引用计数为零的条目，调用方须持锁。
// 只驱逐可回收块，pinned 块留在原位置等待通知到达后的 Unpin。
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
