package telemetry

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func renderMetrics(t *testing.T, m *Metrics) string {
	t.Helper()
	var buf strings.Builder
	if err := m.WritePrometheus(&buf); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	return buf.String()
}

func TestMetricsRemoveAndRecoverTrackHealthyCount(t *testing.T) {
	m := NewMetrics(2)
	m.Remove("up-a:9000")

	text := renderMetrics(t, m)
	for _, want := range []string{
		`kferry_gateway_remove_total{module="gateway",node="up-a:9000"} 1`,
		`kferry_gateway_healthy_upstreams{module="gateway"} 1`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("metrics missing %q:\n%s", want, text)
		}
	}

	m.Recover("up-a:9000")
	text = renderMetrics(t, m)
	if !strings.Contains(text, `kferry_gateway_healthy_upstreams{module="gateway"} 2`) {
		t.Errorf("healthy gauge not restored after recover:\n%s", text)
	}
	if !strings.Contains(text, `kferry_gateway_remove_total{module="gateway",node="up-a:9000"} 1`) {
		t.Errorf("remove_total changed after recover:\n%s", text)
	}

	// 未配对的恢复不能让健康副本数超过启动值。
	m.Recover("up-a:9000")
	if text = renderMetrics(t, m); !strings.Contains(text, `kferry_gateway_healthy_upstreams{module="gateway"} 2`) {
		t.Errorf("unmatched recover raised healthy gauge above startup count:\n%s", text)
	}
}

func TestMetricsRerouteRecordsBothResults(t *testing.T) {
	m := NewMetrics(1)
	m.Reroute(RerouteOK)
	m.Reroute(RerouteOK)
	m.Reroute(RerouteFailed)

	text := renderMetrics(t, m)
	for _, want := range []string{
		`kferry_gateway_reroute_total{module="gateway",result="ok"} 2`,
		`kferry_gateway_reroute_total{module="gateway",result="failed"} 1`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("metrics missing %q:\n%s", want, text)
		}
	}
}

func TestMetricsHandlerReturnsThreeFamilies(t *testing.T) {
	m := NewMetrics(3)
	m.Remove("up-a:9000")
	m.Reroute(RerouteOK)

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Errorf("Content-Type = %q, want Prometheus text format", ct)
	}

	body := rec.Body.String()
	for _, want := range []string{
		"# TYPE kferry_gateway_remove_total counter",
		"# TYPE kferry_gateway_reroute_total counter",
		"# TYPE kferry_gateway_healthy_upstreams gauge",
		`kferry_gateway_remove_total{module="gateway",node="up-a:9000"} 1`,
		`kferry_gateway_reroute_total{module="gateway",result="ok"} 1`,
		`kferry_gateway_healthy_upstreams{module="gateway"} 2`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics body missing %q:\n%s", want, body)
		}
	}
}

func TestMetricsEscapesLabelValues(t *testing.T) {
	m := NewMetrics(1)
	m.Remove("up\"a\\b\nc")

	text := renderMetrics(t, m)
	want := `kferry_gateway_remove_total{module="gateway",node="up\"a\\b\nc"} 1`
	if !strings.Contains(text, want) {
		t.Errorf("metrics missing escaped label %q:\n%s", want, text)
	}
}
