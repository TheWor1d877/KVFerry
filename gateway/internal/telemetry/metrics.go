package telemetry

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
)

// 指标命名与标签遵循 docs/metrics.md 通用约定：kferry_gateway_ 前缀，全部指标
// 默认带 module=gateway 标签。网关不引入 Prometheus 客户端依赖，计数与文本
// 输出由本包手写。
const (
	removeTotalName  = "kferry_gateway_remove_total"
	rerouteTotalName = "kferry_gateway_reroute_total"
	healthyName      = "kferry_gateway_healthy_upstreams"

	moduleLabel = "module"
	moduleValue = "gateway"

	// RerouteOK 与 RerouteFailed 是 reroute_total 的 result 标签取值（D20）。
	RerouteOK     = "ok"
	RerouteFailed = "failed"

	metricsContentType = "text/plain; version=0.0.4; charset=utf-8"
)

// Metrics 是网关进程指标集合：摘除与改路为带标签计数，健康副本数为 gauge。
// 摘除与恢复按副本地址累计移除深度，同一地址重复摘除时 gauge 逐次递减。
type Metrics struct {
	mu sync.Mutex

	total        int
	removed      map[string]uint64
	removedCount int
	removeTotal  map[string]uint64
	rerouteTotal map[string]uint64
}

// NewMetrics 以启动时的健康副本数建立指标集合；全部副本初始健康（D21）。
func NewMetrics(healthyUpstreams int) *Metrics {
	if healthyUpstreams < 0 {
		healthyUpstreams = 0
	}
	return &Metrics{
		total:        healthyUpstreams,
		removed:      make(map[string]uint64),
		removeTotal:  make(map[string]uint64),
		rerouteTotal: map[string]uint64{RerouteOK: 0, RerouteFailed: 0},
	}
}

// Remove 记一次探针摘除：remove_total{node} 加一，健康副本数减一（D21）。
func (m *Metrics) Remove(node string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	m.removeTotal[node]++
	m.removed[node]++
	m.removedCount++
}

// Recover 记一次探针恢复：健康副本数加一；未配对的恢复不改变 gauge（D21）。
func (m *Metrics) Recover(node string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	depth := m.removed[node]
	if depth == 0 {
		return
	}
	if depth == 1 {
		delete(m.removed, node)
	} else {
		m.removed[node] = depth - 1
	}
	m.removedCount--
}

// Reroute 按改路结果计数，result 取 RerouteOK 或 RerouteFailed（D20）。
func (m *Metrics) Reroute(result string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	m.rerouteTotal[result]++
}

// Handler 服务 GET /metrics：输出 Prometheus 文本格式，与 /health 同端口，
// 不要求鉴权（D20、D21）。
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", metricsContentType)
		_ = m.WritePrometheus(w)
	})
}

// WritePrometheus 输出三族指标：计数按标签值排序，保证同一进程输出顺序稳定。
func (m *Metrics) WritePrometheus(w io.Writer) error {
	var buf bytes.Buffer
	if m == nil {
		writeHelpAndType(&buf)
		_, err := w.Write(buf.Bytes())
		return err
	}

	m.mu.Lock()
	removeTotal := make(map[string]uint64, len(m.removeTotal))
	for node, count := range m.removeTotal {
		removeTotal[node] = count
	}
	rerouteTotal := make(map[string]uint64, len(m.rerouteTotal))
	for result, count := range m.rerouteTotal {
		rerouteTotal[result] = count
	}
	healthy := m.total - m.removedCount
	m.mu.Unlock()

	if healthy < 0 {
		healthy = 0
	}

	writeHelpAndType(&buf)

	for _, node := range sortedKeys(removeTotal) {
		fmt.Fprintf(&buf, "%s{%s=\"%s\",node=\"%s\"} %d\n",
			removeTotalName, moduleLabel, moduleValue, escapeLabelValue(node), removeTotal[node])
	}
	for _, result := range sortedKeys(rerouteTotal) {
		fmt.Fprintf(&buf, "%s{%s=\"%s\",result=\"%s\"} %d\n",
			rerouteTotalName, moduleLabel, moduleValue, escapeLabelValue(result), rerouteTotal[result])
	}
	fmt.Fprintf(&buf, "%s{%s=\"%s\"} %d\n", healthyName, moduleLabel, moduleValue, healthy)

	_, err := w.Write(buf.Bytes())
	return err
}

// writeHelpAndType 固定输出三族指标的 HELP 与 TYPE 行，未发生事件时也保留指标族。
func writeHelpAndType(buf *bytes.Buffer) {
	buf.WriteString("# HELP " + removeTotalName + " 探针摘除计数。\n")
	buf.WriteString("# TYPE " + removeTotalName + " counter\n")
	buf.WriteString("# HELP " + rerouteTotalName + " 改路计数。\n")
	buf.WriteString("# TYPE " + rerouteTotalName + " counter\n")
	buf.WriteString("# HELP " + healthyName + " 健康副本数。\n")
	buf.WriteString("# TYPE " + healthyName + " gauge\n")
}

// sortedKeys 返回 map 键的字典序切片，固定文本输出顺序。
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// escapeLabelValue 按 Prometheus 文本格式转义标签值中的反斜杠、双引号与换行。
func escapeLabelValue(value string) string {
	if !strings.ContainsAny(value, "\\\"\n") {
		return value
	}
	replacer := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return replacer.Replace(value)
}
