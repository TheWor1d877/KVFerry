package telemetry

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// metricsPrefix 是存储节点指标名前缀（D153），与 docs/metrics.md 的 kferry_<模块>_<指标名> 约定一致。
const metricsPrefix = "kferry_storage_"

// moduleLabel 是存储节点指标的默认标签（D153），全部指标带 module=storage。
var moduleLabel = prometheus.Labels{"module": "storage"}

// usedSegmentsDesc 与 eventLagDesc 是两个抓取期采集 gauge 的描述（D158、D159），标签 node_id。
var (
	usedSegmentsDesc = prometheus.NewDesc(
		metricsPrefix+"used_segments",
		"当前占用段数，容量水位按段总数换算。",
		[]string{"node_id"},
		moduleLabel,
	)
	eventLagDesc = prometheus.NewDesc(
		metricsPrefix+"event_lag",
		"事件缓冲未确认的 seq 数。",
		[]string{"node_id"},
		moduleLabel,
	)
)

// SegmentsSource 提供占用段数读数（D158），由段层实例注入。
type SegmentsSource interface {
	UsedSegments() int
}

// EventLagSource 提供事件缓冲未确认 seq 数读数（D159），由事件环形缓冲注入。
type EventLagSource interface {
	EventLag() int64
}

// StorageMetrics 是存储节点指标集合（D153）：counter 指标在业务打点分支递增，
// gauge 指标在抓取时经注入的读数来源采集，采集只读业务状态不改写业务状态。
// nil 接收器的 Inc 方法为空操作，未装配指标的路径与测试免判空。
type StorageMetrics struct {
	reg      *prometheus.Registry
	nodeID   string
	segments SegmentsSource
	lag      EventLagSource

	// GetTotal 是读回计数（D155），result 取 hit_nvme、hit_cache、hit_remote、failed。
	GetTotal *prometheus.CounterVec
	// PutTotal 是写入计数（D156），result 取 saved、rejected。
	PutTotal *prometheus.CounterVec
	// EvictTotal 是驱逐计数（D157），reason 取 watermark_exceeded、pin_quota_exceeded、
	// audit_hash_mismatch、explicit_release、ttl_expired。
	EvictTotal *prometheus.CounterVec
	// VerifyTotal 是逐块校验计数（D279），result 取 ok、fail。
	VerifyTotal *prometheus.CounterVec
	// ProbeTotal 是盘路径探测计数（D190），result 取 ok、failed。
	ProbeTotal *prometheus.CounterVec
	// MigrationTotal 是环成员变化后的迁移块计数（D282），result 取 pushed、
	// retained、failed、skipped。
	MigrationTotal *prometheus.CounterVec
	// QuotaRejectedTotal 是按租户的配额拒收计数（D285），标签 tenant。
	QuotaRejectedTotal *prometheus.CounterVec
}

// NewStorageMetrics 建立指标集合（D153）：独立 Registry，counter 名加 kferry_storage_
// 前缀，全部默认带 module=storage 标签，nodeID 作 gauge 的 node_id 标签取值。
func NewStorageMetrics(nodeID string) *StorageMetrics {
	reg := prometheus.NewRegistry()
	m := &StorageMetrics{reg: reg, nodeID: nodeID}
	counter := func(name, help, label string) *prometheus.CounterVec {
		c := prometheus.NewCounterVec(prometheus.CounterOpts{
			Name:        metricsPrefix + name,
			Help:        help,
			ConstLabels: moduleLabel,
		}, []string{label})
		reg.MustRegister(c)
		return c
	}
	m.GetTotal = counter("get_total", "读回请求计数。", "result")
	m.PutTotal = counter("put_total", "写入计数。", "result")
	m.EvictTotal = counter("evict_total", "驱逐计数。", "reason")
	m.VerifyTotal = counter("verify_total", "逐块校验计数。", "result")
	m.ProbeTotal = counter("probe_total", "盘路径探测计数。", "result")
	m.MigrationTotal = counter("migration_total", "环成员变化后的迁移块计数。", "result")
	m.QuotaRejectedTotal = counter("quota_rejected_total", "按租户的配额拒收计数。", "tenant")
	reg.MustRegister(m)
	return m
}

// SetSegmentsSource 注入占用段数读数来源（D158），段层装配后调用。
func (m *StorageMetrics) SetSegmentsSource(s SegmentsSource) {
	if m != nil {
		m.segments = s
	}
}

// SetEventLagSource 注入事件缓冲读数来源（D159），缓冲装配后调用。
func (m *StorageMetrics) SetEventLagSource(s EventLagSource) {
	if m != nil {
		m.lag = s
	}
}

// IncGet 记读回计数（D155）。
func (m *StorageMetrics) IncGet(result string) {
	if m == nil {
		return
	}
	m.GetTotal.WithLabelValues(result).Inc()
}

// IncPut 记写入计数（D156）。
func (m *StorageMetrics) IncPut(result string) {
	if m == nil {
		return
	}
	m.PutTotal.WithLabelValues(result).Inc()
}

// IncEvict 记驱逐计数（D157）。
func (m *StorageMetrics) IncEvict(reason string) {
	if m == nil {
		return
	}
	m.EvictTotal.WithLabelValues(reason).Inc()
}

// IncVerify 记逐块校验计数（D279），result 取 ok、fail。
func (m *StorageMetrics) IncVerify(result string) {
	if m == nil {
		return
	}
	m.VerifyTotal.WithLabelValues(result).Inc()
}

// IncProbe 记盘路径探测计数（D190）。
func (m *StorageMetrics) IncProbe(result string) {
	if m == nil {
		return
	}
	m.ProbeTotal.WithLabelValues(result).Inc()
}

// IncMigration 记迁移块计数（D282），result 取 pushed、retained、failed、skipped。
func (m *StorageMetrics) IncMigration(result string) {
	m.AddMigration(result, 1)
}

// IncQuotaRejected 记按租户的配额拒收计数（D285）。
func (m *StorageMetrics) IncQuotaRejected(tenant string) {
	if m == nil {
		return
	}
	m.QuotaRejectedTotal.WithLabelValues(tenant).Inc()
}

// AddMigration 按块数累加迁移块计数（D282），供一次迁移结束后按统计快照累加。
func (m *StorageMetrics) AddMigration(result string, n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.MigrationTotal.WithLabelValues(result).Add(float64(n))
}

// Describe 输出两个抓取期 gauge 的描述（D158、D159）。
func (m *StorageMetrics) Describe(ch chan<- *prometheus.Desc) {
	ch <- usedSegmentsDesc
	ch <- eventLagDesc
}

// Collect 抓取期读占用段数与事件缓冲 lag（D158、D159）：读数来源未注入时不出对应指标行。
func (m *StorageMetrics) Collect(ch chan<- prometheus.Metric) {
	if m.segments != nil {
		ch <- prometheus.MustNewConstMetric(usedSegmentsDesc, prometheus.GaugeValue, float64(m.segments.UsedSegments()), m.nodeID)
	}
	if m.lag != nil {
		ch <- prometheus.MustNewConstMetric(eventLagDesc, prometheus.GaugeValue, float64(m.lag.EventLag()), m.nodeID)
	}
}

// Handler 返回 /metrics 抓取处理器（D154），Prometheus 文本格式。
func (m *StorageMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}
