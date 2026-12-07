package telemetry

import (
	"testing"

	dto "github.com/prometheus/client_model/go"
)

// TestStorageMetricsPrefixAndModuleLabel 覆盖指标基建（D153）：counter 名加 kferry_storage_
// 前缀，每条指标默认带 module=storage 标签，counter 按标签取值递增。
func TestStorageMetricsPrefixAndModuleLabel(t *testing.T) {
	m := NewStorageMetrics("node-1")
	m.IncGet("hit_nvme")
	m.IncGet("hit_nvme")
	m.IncPut("rejected")
	m.IncEvict("audit_hash_mismatch")

	want := map[string]float64{
		"kferry_storage_get_total":   2,
		"kferry_storage_put_total":   1,
		"kferry_storage_evict_total": 1,
	}
	families, err := m.reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	seen := map[string]bool{}
	for _, fam := range families {
		seen[fam.GetName()] = true
		val, ok := want[fam.GetName()]
		if !ok {
			continue
		}
		if len(fam.Metric) != 1 {
			t.Fatalf("%s metric rows = %d, want 1", fam.GetName(), len(fam.Metric))
		}
		mm := fam.Metric[0]
		if got := mm.GetCounter().GetValue(); got != val {
			t.Errorf("%s value = %v, want %v", fam.GetName(), got, val)
		}
		if !hasLabel(mm, "module", "storage") {
			t.Errorf("%s missing module=storage label", fam.GetName())
		}
	}
	for name := range want {
		if !seen[name] {
			t.Errorf("metric %s not gathered", name)
		}
	}
}

func hasLabel(m *dto.Metric, name, value string) bool {
	for _, l := range m.GetLabel() {
		if l.GetName() == name && l.GetValue() == value {
			return true
		}
	}
	return false
}

// fakeSegmentsSource 与 fakeLagSource 是 gauge 读数替身。
type fakeSegmentsSource struct{ used int }

func (f fakeSegmentsSource) UsedSegments() int { return f.used }

type fakeLagSource struct{ lag int64 }

func (f fakeLagSource) EventLag() int64 { return f.lag }

// TestStorageMetricsGaugeCollect 覆盖两个 gauge 的抓取期采集（D158、D159）：值与
// node_id 标签来自注入的读数来源，module=storage 默认标签保留。
func TestStorageMetricsGaugeCollect(t *testing.T) {
	m := NewStorageMetrics("node-1")
	m.SetSegmentsSource(fakeSegmentsSource{used: 7})
	m.SetEventLagSource(fakeLagSource{lag: 3})

	families, err := m.reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	want := map[string]float64{
		"kferry_storage_used_segments": 7,
		"kferry_storage_event_lag":     3,
	}
	for _, fam := range families {
		val, ok := want[fam.GetName()]
		if !ok {
			continue
		}
		delete(want, fam.GetName())
		if len(fam.Metric) != 1 {
			t.Fatalf("%s rows = %d, want 1", fam.GetName(), len(fam.Metric))
		}
		mm := fam.Metric[0]
		if got := mm.GetGauge().GetValue(); got != val {
			t.Errorf("%s value = %v, want %v", fam.GetName(), got, val)
		}
		if !hasLabel(mm, "module", "storage") {
			t.Errorf("%s missing module=storage label", fam.GetName())
		}
		if !hasLabel(mm, "node_id", "node-1") {
			t.Errorf("%s missing node_id=node-1 label", fam.GetName())
		}
	}
	for name := range want {
		t.Errorf("gauge %s not gathered", name)
	}
}

// TestStorageMetricsGaugeAbsentWithoutSource 覆盖读数来源未注入时 gauge 不出指标行。
func TestStorageMetricsGaugeAbsentWithoutSource(t *testing.T) {
	m := NewStorageMetrics("node-1")
	families, err := m.reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, fam := range families {
		if fam.GetName() == "kferry_storage_used_segments" || fam.GetName() == "kferry_storage_event_lag" {
			t.Errorf("gauge %s gathered without source, want absent", fam.GetName())
		}
	}
}

// TestNilStorageMetricsIncIsNoop 覆盖 nil 接收器打点为空操作，未装配路径免判空。
func TestNilStorageMetricsIncIsNoop(t *testing.T) {
	var m *StorageMetrics
	m.IncGet("hit_nvme")
	m.IncPut("saved")
	m.IncEvict("watermark_exceeded")
	m.SetSegmentsSource(fakeSegmentsSource{})
	m.SetEventLagSource(fakeLagSource{})
}
