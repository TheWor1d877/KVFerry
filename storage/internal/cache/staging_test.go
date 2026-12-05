package cache

import (
	"bytes"
	"errors"
	"sync"
	"testing"
	"time"
)

type fakeRegistrar struct {
	mu            sync.Mutex
	next          uint64
	registerCalls int
	unregCalls    int
	fail          bool
}

func newFakeRegistrar() *fakeRegistrar { return &fakeRegistrar{} }

func (r *fakeRegistrar) Register(data []byte) (Region, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.registerCalls++
	if r.fail {
		return Region{}, errors.New("register failed")
	}
	r.next++
	return Region{Addr: 0x1000 * r.next, RKey: uint32(r.next)}, nil
}

func (r *fakeRegistrar) Unregister(Region) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unregCalls++
	return nil
}

func (r *fakeRegistrar) calls() (int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.registerCalls, r.unregCalls
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Unix(1000, 0)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newStagingLRU(capBytes int64, pct int, reg Registrar, clock *fakeClock) *LRU {
	return NewStaging(capBytes, StagingOptions{
		PinPct:     pct,
		TTL:        10 * time.Second,
		BlockBytes: 40,
		Registrar:  reg,
		Clock:      clock.Now,
	})
}

// TestStagingEntersCacheAndPin 覆盖暂存进读缓存并 pin（D182、R116）：暂存块留在
// 同一 LRU，引用计数加一，注册地址可回。
func TestStagingEntersCacheAndPin(t *testing.T) {
	reg := newFakeRegistrar()
	lru := newStagingLRU(100, 50, reg, newFakeClock())

	region, err := lru.Stage("a", make([]byte, 40))
	if err != nil {
		t.Fatalf("stage: %v", err)
	}
	if region.Addr == 0 || region.RKey == 0 {
		t.Fatalf("stage region = %+v, want non-zero addr and rkey", region)
	}
	if !lru.StagingEnabled() {
		t.Fatal("staging must be enabled for NewStaging")
	}
	if got := lru.RefCount("a"); got != 1 {
		t.Fatalf("refcount = %d, want 1", got)
	}
	if _, ok := lru.Get("a"); !ok {
		t.Fatal("staged block must stay in read cache")
	}
	got, ok := lru.Region("a")
	if !ok || got != region {
		t.Fatalf("cached region = %+v ok=%v, want %+v", got, ok, region)
	}
	bytes_, blocks, pct := lru.StagingStats()
	if bytes_ != 40 || blocks != 1 || pct != 50 {
		t.Fatalf("staging stats = %d/%d/%d, want 40/1/50", bytes_, blocks, pct)
	}
}

// TestStagingNotEvictedOrOverwritten 覆盖暂存期间不驱逐不覆写（D182）：pin 住的块
// 被 LRU 跳过，覆盖写保持原字节。
func TestStagingNotEvictedOrOverwritten(t *testing.T) {
	lru := newStagingLRU(100, 100, newFakeRegistrar(), newFakeClock())
	original := bytes.Repeat([]byte{0xAA}, 40)
	if _, err := lru.Stage("a", original); err != nil {
		t.Fatalf("stage: %v", err)
	}
	lru.Put("b", make([]byte, 40))
	lru.Put("c", make([]byte, 40))
	if _, ok := lru.Get("a"); !ok {
		t.Fatal("staged block must survive eviction pressure")
	}
	lru.Put("a", bytes.Repeat([]byte{0xBB}, 40))
	got, ok := lru.Get("a")
	if !ok {
		t.Fatal("staged block missing after overwrite attempt")
	}
	if !bytes.Equal(got, original) {
		t.Fatal("staged block must not be overwritten while pinned")
	}
	if rc := lru.RefCount("a"); rc != 1 {
		t.Fatalf("refcount = %d, want 1", rc)
	}
}

// TestStagingLimitDefersAddress 覆盖比例上限延迟回地址（D182）：到上限时本次
// 暂存失败且不进缓存，释放后下一次可暂存。
func TestStagingLimitDefersAddress(t *testing.T) {
	lru := newStagingLRU(100, 50, newFakeRegistrar(), newFakeClock())
	if _, err := lru.Stage("a", make([]byte, 40)); err != nil {
		t.Fatalf("stage a: %v", err)
	}
	if _, err := lru.Stage("b", make([]byte, 40)); !errors.Is(err, ErrStagingLimit) {
		t.Fatalf("stage b err = %v, want ErrStagingLimit", err)
	}
	if _, ok := lru.Get("b"); ok {
		t.Fatal("block over staging limit must not enter cache")
	}
	lru.ReleaseStaging("a")
	if _, err := lru.Stage("b", make([]byte, 40)); err != nil {
		t.Fatalf("stage b after release: %v", err)
	}
	if rc := lru.RefCount("b"); rc != 1 {
		t.Fatalf("refcount b = %d, want 1", rc)
	}
}

// TestStagingAckUnpins 覆盖读完成回执解 pin（D184）：回执后引用归零，块回到
// 普通 LRU 可驱逐，暂存水位归零。
func TestStagingAckUnpins(t *testing.T) {
	lru := newStagingLRU(40, 100, newFakeRegistrar(), newFakeClock())
	if _, err := lru.Stage("a", make([]byte, 40)); err != nil {
		t.Fatalf("stage: %v", err)
	}
	lru.ReleaseStaging("a")
	if rc := lru.RefCount("a"); rc != 0 {
		t.Fatalf("refcount after ack = %d, want 0", rc)
	}
	if bytes_, blocks, _ := lru.StagingStats(); bytes_ != 0 || blocks != 0 {
		t.Fatalf("staging stats after ack = %d/%d, want 0/0", bytes_, blocks)
	}
	lru.Put("b", make([]byte, 40))
	if _, ok := lru.Get("a"); ok {
		t.Fatal("acked block must be evictable again")
	}
}

// TestStagingAbortAndDuplicateRefs 覆盖撤读释放与按请求计数（D184）：重复暂存
// 同块各计一次，撤读逐次减一，两个来源都到达才解 pin。
func TestStagingAbortAndDuplicateRefs(t *testing.T) {
	lru := newStagingLRU(100, 100, newFakeRegistrar(), newFakeClock())
	if _, err := lru.Stage("a", make([]byte, 40)); err != nil {
		t.Fatalf("stage first: %v", err)
	}
	if _, err := lru.Stage("a", make([]byte, 40)); err != nil {
		t.Fatalf("stage second: %v", err)
	}
	if rc := lru.RefCount("a"); rc != 2 {
		t.Fatalf("refcount = %d, want 2", rc)
	}
	lru.ReleaseStaging("a")
	if rc := lru.RefCount("a"); rc != 1 {
		t.Fatalf("refcount after abort = %d, want 1", rc)
	}
	lru.ReleaseStaging("a")
	if rc := lru.RefCount("a"); rc != 0 {
		t.Fatalf("refcount after ack = %d, want 0", rc)
	}
	lru.ReleaseStaging("a")
	if rc := lru.RefCount("a"); rc != 0 {
		t.Fatalf("extra release refcount = %d, want 0", rc)
	}
}

// TestStagingRKeyExpiry 覆盖 rkey 超期释放（D184）：未到期不动，到期回收暂存。
func TestStagingRKeyExpiry(t *testing.T) {
	clock := newFakeClock()
	lru := newStagingLRU(100, 100, newFakeRegistrar(), clock)
	if _, err := lru.Stage("a", make([]byte, 40)); err != nil {
		t.Fatalf("stage: %v", err)
	}
	clock.Advance(9 * time.Second)
	if released := lru.SweepStaging(); len(released) != 0 {
		t.Fatalf("released before expiry = %v, want none", released)
	}
	clock.Advance(2 * time.Second)
	released := lru.SweepStaging()
	if len(released) != 1 || released[0] != "a" {
		t.Fatalf("released = %v, want [a]", released)
	}
	if rc := lru.RefCount("a"); rc != 0 {
		t.Fatalf("refcount after expiry = %d, want 0", rc)
	}
	if bytes_, blocks, _ := lru.StagingStats(); bytes_ != 0 || blocks != 0 {
		t.Fatalf("staging stats after expiry = %d/%d, want 0/0", bytes_, blocks)
	}
}

// TestStagingRegisterFailure 覆盖注册失败不回地址（D121、D184）：暂存返回
// ErrStagingRegister 且不建立暂存 pin。
func TestStagingRegisterFailure(t *testing.T) {
	reg := newFakeRegistrar()
	reg.fail = true
	lru := newStagingLRU(100, 100, reg, newFakeClock())
	if _, err := lru.Stage("a", make([]byte, 40)); !errors.Is(err, ErrStagingRegister) {
		t.Fatalf("stage err = %v, want ErrStagingRegister", err)
	}
	if rc := lru.RefCount("a"); rc != 0 {
		t.Fatalf("refcount = %d, want 0 after register failure", rc)
	}
	if bytes_, blocks, _ := lru.StagingStats(); bytes_ != 0 || blocks != 0 {
		t.Fatalf("staging stats after failure = %d/%d, want 0/0", bytes_, blocks)
	}
}

// TestStagingReusesCachedRegion 覆盖 DRAM 已有块直接返回其注册地址（D184）：
// 已在读缓存的块不再重复注册。
func TestStagingReusesCachedRegion(t *testing.T) {
	reg := newFakeRegistrar()
	lru := newStagingLRU(100, 100, reg, newFakeClock())
	data := make([]byte, 40)
	lru.Put("a", data)
	cached, ok := lru.Region("a")
	if !ok {
		t.Fatal("cache put must register block")
	}
	before, _ := reg.calls()
	region, err := lru.Stage("a", data)
	if err != nil {
		t.Fatalf("stage cached: %v", err)
	}
	after, _ := reg.calls()
	if region != cached {
		t.Fatalf("stage region = %+v, want cached %+v", region, cached)
	}
	if after != before {
		t.Fatalf("register calls = %d, want unchanged %d", after, before)
	}
}
