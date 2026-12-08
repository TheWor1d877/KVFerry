package telemetry

import (
	"fmt"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

// 指标通用约定（docs/metrics.md）：指标名统一 kferry_decision_ 前缀，标签先带
// module 区分组件，决策服务固定 module=decision。
const (
	metricsPrefix = "kferry_decision_"
	moduleLabel   = "module"
	moduleValue   = "decision"
)

// Metrics 是决策服务指标注册器（docs/metrics.md 通用约定）：持有进程唯一的
// prometheus.Registry，构造的指标统一 kferry_decision_ 前缀与 module=decision
// 常量标签并登记进注册器，注册器经 /metrics 端点输出 Prometheus 文本（D161）。
type Metrics struct {
	reg *prometheus.Registry
}

// NewMetrics 建立指标注册器（D160）：进程装配持有一个实例，各业务侧经构造
// 方法登记指标，端点经 Registry 输出。
func NewMetrics() *Metrics {
	return &Metrics{reg: prometheus.NewRegistry()}
}

// Registry 返回底层注册器：/metrics 端点经 promhttp.HandlerFor 输出（D161）。
func (m *Metrics) Registry() *prometheus.Registry {
	return m.reg
}

// NewCounter 建立计数指标（D160）：名称补 kferry_decision_ 前缀，module=decision
// 常量标签先挂，labelNames 是业务标签，顺序即 WithLabelValues 的取值顺序；
// 构造即登记进注册器，同名重复构造由 prometheus 注册语义拒绝。
func (m *Metrics) NewCounter(name, help string, labelNames ...string) *prometheus.CounterVec {
	mustName(name)
	c := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name:        metricsPrefix + name,
		Help:        help,
		ConstLabels: prometheus.Labels{moduleLabel: moduleValue},
	}, labelNames)
	m.reg.MustRegister(c)
	return c
}

// NewGauge 建立无标签 gauge（D160）：名称补 kferry_decision_ 前缀，module=decision
// 常量标签承载组件维度；构造即登记进注册器。
func (m *Metrics) NewGauge(name, help string) prometheus.Gauge {
	mustName(name)
	g := prometheus.NewGauge(prometheus.GaugeOpts{
		Name:        metricsPrefix + name,
		Help:        help,
		ConstLabels: prometheus.Labels{moduleLabel: moduleValue},
	})
	m.reg.MustRegister(g)
	return g
}

// NewGaugeFunc 建立无标签采集器 gauge（D160）：每次抓取时调 fn 取读数，采集
// 只读不写业务状态；名称补 kferry_decision_ 前缀，构造即登记进注册器。
func (m *Metrics) NewGaugeFunc(name, help string, fn func() float64) prometheus.GaugeFunc {
	mustName(name)
	g := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name:        metricsPrefix + name,
		Help:        help,
		ConstLabels: prometheus.Labels{moduleLabel: moduleValue},
	}, fn)
	// GaugeFunc 静态接口只声明 Metric，client_golang 的采集器实现动态类型
	// 实现 Collector，经断言登记进注册器。
	m.reg.MustRegister(g.(prometheus.Collector))
	return g
}

// NewHistogram 建立无标签直方图（D160）：桶取 client_golang 缺省桶，名称补
// kferry_decision_ 前缀，构造即登记进注册器。
func (m *Metrics) NewHistogram(name, help string) prometheus.Histogram {
	mustName(name)
	h := prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:        metricsPrefix + name,
		Help:        help,
		ConstLabels: prometheus.Labels{moduleLabel: moduleValue},
	})
	m.reg.MustRegister(h)
	return h
}

// mustName 校验业务侧传入的指标短名：非空、不含非 [a-zA-Z0-9_] 字符、不带
// kferry_decision_ 前缀，防构造期拼出重复前缀或越约定名称（D160），违规构造
// 即 panic。
func mustName(name string) {
	if name == "" {
		panic(fmt.Sprintf("指标名为空（D160）"))
	}
	if strings.HasPrefix(name, metricsPrefix) {
		panic(fmt.Sprintf("指标名 %q 已带 %s 前缀，构造方只传短名（D160）", name, metricsPrefix))
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_') {
			panic(fmt.Sprintf("指标名 %q 含非 [a-zA-Z0-9_] 字符（D160）", name))
		}
	}
}
