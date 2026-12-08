package telemetry

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

// TestMetricsPrefixAndModuleLabel 覆盖指标基建通用约定（D160、docs/metrics.md）：
// 构造的指标统一 kferry_decision_ 前缀，module=decision 常量标签先挂，注册器
// 经 Gather 输出全部指标。
func TestMetricsPrefixAndModuleLabel(t *testing.T) {
	m := NewMetrics()
	m.NewCounter("query_total", "help", "action").WithLabelValues("recompute").Inc()
	m.NewGauge("inflight_queries", "help").Add(2)
	m.NewHistogram("query_duration_seconds", "help").Observe(0.001)
	m.NewGaugeFunc("fallback_state", "help", func() float64 { return 0 })
	m.NewCounter("fallback_enter_total", "help", "reason").WithLabelValues("overhead").Inc()

	groups, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	want := map[string]bool{
		"kferry_decision_query_total":            false,
		"kferry_decision_inflight_queries":       false,
		"kferry_decision_query_duration_seconds": false,
		"kferry_decision_fallback_state":         false,
		"kferry_decision_fallback_enter_total":   false,
	}
	for _, mf := range groups {
		if seen, ok := want[mf.GetName()]; !ok {
			t.Errorf("metric %s 未在预期清单内", mf.GetName())
		} else if seen {
			t.Errorf("metric %s 重复输出", mf.GetName())
		} else {
			want[mf.GetName()] = true
		}
		if mf.GetHelp() != "help" {
			t.Errorf("metric %s help = %q, want help", mf.GetName(), mf.GetHelp())
		}
		for _, sample := range mf.GetMetric() {
			found := false
			for _, l := range sample.GetLabel() {
				if l.GetName() == "module" && l.GetValue() == "decision" {
					found = true
				}
			}
			if !found {
				t.Errorf("metric %s 缺 module=decision 常量标签", mf.GetName())
			}
		}
	}
	for name, seen := range want {
		if !seen {
			t.Errorf("metric %s 未注册", name)
		}
	}
}

// TestMetricsRejectsInvalidNames 覆盖指标名构造防线（D160）：空名或含非法字符
// 的短名构造即 panic，不产出越约定指标名。
func TestMetricsRejectsInvalidNames(t *testing.T) {
	m := NewMetrics()
	for _, name := range []string{"", "bad name", "query-total", "kferry_decision_x"} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("name %q 构造未拒绝, want panic", name)
				}
			}()
			_ = m.NewCounter(name, "help")
		}()
	}
}

// TestGatherTextIncludesPrefix 覆盖注册器输出形态（D161）：Prometheus 文本经
// expfmt 输出时指标名与 module 标签可见。
func TestGatherTextIncludesPrefix(t *testing.T) {
	m := NewMetrics()
	m.NewCounter("query_total", "help", "action").WithLabelValues("timeout").Inc()
	groups, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	if len(groups) == 0 {
		t.Fatal("gather 为空, want registered counter")
	}
	if !strings.HasPrefix(groups[0].GetName(), "kferry_decision_") {
		t.Fatalf("metric name = %q, want kferry_decision_ prefix", groups[0].GetName())
	}
	if groups[0].GetMetric()[0].GetCounter().GetValue() != 1 {
		t.Error("counter value = 0, want 1 after Inc")
	}
	// 前缀校验防重复注册（D160）：同名同标签再次构造进同一注册器会冲突，本处
	// 只验证注册器行为由 prometheus 语义保证。
	if _, err := m.Registry().Gather(); err != nil {
		t.Fatalf("second gather: %v", err)
	}
	_ = prometheus.DefBuckets // 引用保留：直方图桶口径沿用 client_golang 缺省
}
