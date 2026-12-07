package costtable

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sys/unix"

	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
)

// DefaultReloadInterval 是表版本运行期重读的探测节流间隔缺省值（D132）。
const DefaultReloadInterval = time.Second

// Reloader 是代价表运行期重读判据源（D132）：以启动装载结果为初始状态，
// Healthy 在判据读取点先比对表库签名，签名变化时按启动装载同一装载链重读
// （D29、D30），装载成功恢复健康并更新版本号，装载失败判表版本漂移置为不
// 健康。Healthy 与 Version 实现 fallback.TableStatusSource（D74），生产装配
// 把本值注入退回状态机与决策查询服务。装载成功经表持有 Provider 原子换引用
// （D186），下一条决策按新表算，决策记录行表版本取进入时快照版本（D187），
// 换引用成功记表版本切换事件（D188）。
type Reloader struct {
	mu          sync.Mutex
	root        string
	declared    string
	tables      *Tables                // 最近一次成功装载的表，漂移期间保留旧表（D132）
	provider    *Provider              // 换引用目标（D186），未注入时重读结果只服务判据与版本号
	swap        SwapEventWriter        // 切换事件写入器（D188），未注入时事件只打点不落盘
	switchTotal *prometheus.CounterVec // 切换计数指标（D205），未注入不计数
	healthy     bool
	version     string    // 最近一次成功装载的版本号（D132、D84）
	sig         string    // 最近一次探测的表库签名
	last        time.Time // 上次探测时刻，节流基准
	interval    time.Duration
	now         func() time.Time
	log         *telemetry.Logger
}

// ReloadOption 注入 Reloader 依赖。
type ReloadOption func(*Reloader)

// WithReloadInterval 注入探测节流间隔（D132），非正值取缺省 1 秒。
func WithReloadInterval(d time.Duration) ReloadOption {
	return func(r *Reloader) {
		if d > 0 {
			r.interval = d
		}
	}
}

// WithReloadNow 注入时刻读数（R54 单调口径同风格），测试注入可控值，缺省读
// 墙钟。
func WithReloadNow(f func() time.Time) ReloadOption {
	return func(r *Reloader) { r.now = f }
}

// WithReloadLog 注入日志器（D132）：重读失败判漂移的翻转沿打 warn，未注入
// 不打点。
func WithReloadLog(l *telemetry.Logger) ReloadOption {
	return func(r *Reloader) { r.log = l }
}

// WithSwapTarget 注入换引用目标 Provider（D186）：重读装载成功沿经它原子换引
// 用，仲裁、升温 Costs 与开销基准三处经同一 Provider 取新表；未注入时不换引用。
func WithSwapTarget(p *Provider) ReloadOption {
	return func(r *Reloader) { r.provider = p }
}

// WithSwapEvents 注入切换事件写入器（D188）：换引用成功沿的切换事件落退回与
// 降级事件表（D124 路径注入），未注入时事件只打点不落盘。
func WithSwapEvents(w SwapEventWriter) ReloadOption {
	return func(r *Reloader) { r.swap = w }
}

// WithReloadMetrics 注入指标注册器（D205）：切换计数经它登记，未注入不登记，
// 业务行为不变。
func WithReloadMetrics(m *telemetry.Metrics) ReloadOption {
	return func(r *Reloader) {
		r.switchTotal = m.NewCounter("costtable_switch_total",
			"代价表版本切换计数（D205），重读成功换引用一次计一")
	}
}

// StartReloader 以启动装载结果建立运行期重读判据源（D132）：tables 为启动装
// 载链（D30、D36）产出，root 与 declaredVersion 与启动装载同源，判据初始健康
// 即启动装载结果。
func StartReloader(tables *Tables, root, declaredVersion string, opts ...ReloadOption) *Reloader {
	r := &Reloader{
		root:     root,
		declared: versionUnknown,
		healthy:  tables != nil,
		interval: DefaultReloadInterval,
		now:      time.Now,
		log:      telemetry.New(),
	}
	if tables != nil {
		r.tables = tables
		r.version = tables.Version
	}
	if declaredVersion != "" {
		r.declared = declaredVersion
	}
	for _, opt := range opts {
		opt(r)
	}
	r.sig = r.signature()
	r.last = r.now()
	return r
}

// Healthy 报告当前代价表可用性（D132、D74）：先按节流间隔推进一次探测，签名
// 变化时重读装载，装载成功恢复健康，装载失败判漂移置为不健康。
func (r *Reloader) Healthy() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.probe()
	return r.healthy
}

// Version 返回最近一次成功装载的版本号（D132、D84）：漂移期间维持该值供决策
// 记录行取值，重读成功后更新为当前版本。
func (r *Reloader) Version() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.version
}

// probe 在持有锁的前提下推进一次探测（D132）：节流间隔内跳过；签名未变维持
// 现值；签名变化重读装载，成功沿更新表、版本号与健康位，失败沿置不健康并在
// 翻转沿打 warn，重复失败不刷屏。
func (r *Reloader) probe() {
	now := r.now()
	if now.Sub(r.last) < r.interval {
		return
	}
	r.last = now
	sig := r.signature()
	if sig == r.sig {
		return
	}
	t, err := Load(r.root, r.declared)
	if err != nil {
		if r.healthy {
			r.log.Warn("cost table reload drifted", telemetry.Fields{
				Reason: err.Error(),
				Result: "error",
			})
		}
		r.healthy = false
		r.sig = sig
		return
	}
	from := r.version
	r.tables = t
	r.version = t.Version
	r.healthy = true
	r.sig = sig
	if r.provider != nil {
		r.provider.setTables(t) // 重读执行体单点换引用（D186）
	}
	r.recordSwitch(from, t.Version)
}

// recordSwitch 记表版本切换（D188）：换引用成功沿产生切换事件（含切换前后版本
// 号与切换时刻）落退回与降级事件表，写入器未注入时只打点不落盘，写失败打点
// 不回错；切换计数加一（D205），指标未注入不计数。
func (r *Reloader) recordSwitch(from, to string) {
	e := SwapEvent{TimestampMs: monotonicMs(), FromVersion: from, ToVersion: to}
	var err error
	if r.swap != nil {
		err = r.swap.AppendSwap(e)
	}
	if r.switchTotal != nil {
		r.switchTotal.WithLabelValues().Inc()
	}
	if err != nil {
		r.log.Warn("cost table switched", telemetry.Fields{
			FromState: from,
			ToState:   to,
			Reason:    err.Error(),
			Result:    "error",
		})
		return
	}
	r.log.Info("cost table switched", telemetry.Fields{
		FromState: from,
		ToState:   to,
		Result:    "ok",
	})
}

// monotonicMs 返回单调毫秒读数（R54），切换事件时刻与决策记录触发时点同源。
func monotonicMs() int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		return time.Now().UnixMilli()
	}
	return ts.Sec*1000 + ts.Nsec/1e6
}

// signature 计算表库探测签名（D132）：unknown 声明时含根目录下全部版本目录名
// 清单（新增版本目录即签名变化，D30 按目录名字典序取最新），声明版本时版本目
// 录固定；两部分共用当前版本目录六份文件的修改时刻与大小。目录或文件不可读
// 以错误文本入签，触发重读由装载结果定健康。
func (r *Reloader) signature() string {
	var b strings.Builder
	if r.declared == versionUnknown {
		entries, err := os.ReadDir(r.root)
		if err != nil {
			b.WriteString("root:" + err.Error())
			return b.String()
		}
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			if e.IsDir() && dirNameRE.MatchString(e.Name()) {
				names = append(names, e.Name())
			}
		}
		slices.Sort(names)
		b.WriteString(strings.Join(names, ","))
		b.WriteByte('\n')
	}
	if v := r.currentVersion(); v != "" {
		dir := filepath.Join(r.root, v)
		for _, name := range tableFiles {
			fileStamp(&b, filepath.Join(dir, name))
		}
		fileStamp(&b, filepath.Join(dir, manifestFile))
	}
	return b.String()
}

// currentVersion 取签名探测的当前版本目录名（D132）：声明版本非 unknown 时目
// 录固定，unknown 时取最近一次成功装载的版本目录。
func (r *Reloader) currentVersion() string {
	if r.declared != versionUnknown {
		return r.declared
	}
	return r.version
}

// fileStamp 把单份文件的修改时刻与大小写进签名（D132）：不可读记 missing。
func fileStamp(b *strings.Builder, path string) {
	fi, err := os.Stat(path)
	if err != nil {
		b.WriteString("missing\n")
		return
	}
	fmt.Fprintf(b, "%d:%d\n", fi.ModTime().UnixNano(), fi.Size())
}
