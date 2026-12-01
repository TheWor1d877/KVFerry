package transfer

import (
	"math"
	"sync"
	"time"
)

// Limiter 是数据帧发送路径上的令牌桶。rate 记字节/秒，burst 记令牌容量（字节）。
// 只作用于数据帧，控制面 gRPC 不经过这里；rate 为零表示关闭。
type Limiter struct {
	rate  float64
	burst float64

	mu       sync.Mutex
	tokens   float64
	last     time.Time
	lastWait time.Duration

	// now 与 sleep 可注入，测试用假时钟推进而不用真实 sleep 卡边界。
	now   func() time.Time
	sleep func(time.Duration)
}

// NewLimiter 按 rate_limit_mbps 与 burstBytes 建令牌桶。rateMbps <= 0 关闭限速；
// burstBytes <= 0 时取一秒的令牌量，至少一字节。
func NewLimiter(rateMbps, burstBytes int) *Limiter {
	l := &Limiter{now: time.Now, sleep: time.Sleep}
	if rateMbps <= 0 {
		return l
	}
	l.rate = float64(rateMbps) * 125000 // Mbps -> bytes/s
	if burstBytes <= 0 {
		burstBytes = int(l.rate)
		if burstBytes < 1 {
			burstBytes = 1
		}
	}
	l.burst = float64(burstBytes)
	// 标准令牌桶起步装满，避免连接建立后的首块被无谓推迟。
	l.tokens = l.burst
	l.last = l.now()
	return l
}

// Enabled 报告限速是否生效，nil 或 rate 为零时为 false。
func (l *Limiter) Enabled() bool {
	return l != nil && l.rate > 0
}

// Take 取 n 个令牌并返回累计等待时长。n 大于 burst 时按 burst 分段取，
// 避免块字节大于桶容量导致永远等不满。
func (l *Limiter) Take(n int) time.Duration {
	if l == nil || l.rate <= 0 || n <= 0 {
		return 0
	}
	remaining := float64(n)
	var waited time.Duration
	for remaining > 0 {
		l.mu.Lock()
		l.refillLocked(l.now())
		target := math.Min(remaining, l.burst)
		if l.tokens >= target {
			l.tokens -= target
			remaining -= target
			l.mu.Unlock()
			continue
		}
		// 先吃掉当前桶里的令牌，再等缺口补满；等待期间不改动剩余需求。
		avail := l.tokens
		remaining -= avail
		l.tokens = 0
		deficit := target - avail
		wait := time.Duration(deficit / l.rate * float64(time.Second))
		if wait <= 0 {
			wait = time.Nanosecond
		}
		l.mu.Unlock()
		// 睡眠期间释放锁，其他发送者可继续取令牌，不会互相挂住。
		l.sleep(wait)
		waited += wait
	}
	l.mu.Lock()
	l.lastWait = waited
	l.mu.Unlock()
	return waited
}

// RateWait 返回最近一次 Take 的累计等待时长，供发送日志的 rate_wait_ms 使用。
func (l *Limiter) RateWait() time.Duration {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lastWait
}

func (l *Limiter) refillLocked(now time.Time) {
	if l.last.IsZero() {
		l.last = now
		return
	}
	elapsed := now.Sub(l.last).Seconds()
	if elapsed <= 0 {
		return
	}
	l.tokens = math.Min(l.burst, l.tokens+elapsed*l.rate)
	l.last = now
}
