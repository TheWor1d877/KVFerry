package transfer

import (
	"sync"
	"testing"
	"time"
)

// fakeLimiterClock 用互斥量保护可推进的假时间，供限速测试注入。
type fakeLimiterClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeLimiterClock() *fakeLimiterClock {
	return &fakeLimiterClock{now: time.Unix(0, 0)}
}

func (c *fakeLimiterClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeLimiterClock) Sleep(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func newFakeLimiter(rateMbps, burstBytes int) (*Limiter, *fakeLimiterClock) {
	clock := newFakeLimiterClock()
	l := NewLimiter(rateMbps, burstBytes)
	l.now = clock.Now
	l.sleep = clock.Sleep
	l.last = clock.Now()
	return l, clock
}

// TestLimiterZeroRateNoWait 断言 rate=0 时 Take 立即返回，不等待。
func TestLimiterZeroRateNoWait(t *testing.T) {
	l := NewLimiter(0, 1<<20)
	if got := l.Take(1 << 20); got != 0 {
		t.Fatalf("Take with rate=0 waited %v, want 0", got)
	}
	if l.Enabled() {
		t.Fatal("limiter with rate=0 should be disabled")
	}

	var nilLimiter *Limiter
	if got := nilLimiter.Take(1 << 20); got != 0 {
		t.Fatalf("nil limiter waited %v, want 0", got)
	}
}

// TestLimiterWaitMatchesTheory 用假时钟验证 N 字节耗时与 N/rate 同量级。
func TestLimiterWaitMatchesTheory(t *testing.T) {
	// 8 Mbps = 1,000,000 bytes/s，桶容量 1 MiB。
	l, _ := newFakeLimiter(8, 1<<20)
	if got := l.Take(1 << 20); got != 0 {
		t.Fatalf("first burst Take waited %v, want 0", got)
	}

	const n = 2 << 20
	// 首块已耗尽桶，第二块 2 MiB 的理论等待是 2 MiB / 1 MB/s。
	want := time.Duration(float64(n) / 1_000_000 * float64(time.Second))
	got := l.Take(n)
	if got < want*9/10 || got > want*11/10 {
		t.Fatalf("Take(%d) waited %v, want about %v", n, got, want)
	}
	if l.RateWait() != got {
		t.Fatalf("RateWait = %v, want %v", l.RateWait(), got)
	}
}

// TestLimiterConcurrentTakeNoDeadlock 断言并发取令牌不会互相挂住。
func TestLimiterConcurrentTakeNoDeadlock(t *testing.T) {
	// 高带宽让等待落在假时钟上，测试本身不依赖真实睡眠。
	l, _ := newFakeLimiter(100000, 1<<20)

	const goroutines = 8
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			_ = l.Take(1 << 20)
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent Take deadlocked")
	}
}
