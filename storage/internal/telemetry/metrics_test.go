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
	m.IncVerify("ok")
	m.IncVerify("fail")

	want := map[string]float64{
		"kferry_storage_get_total":    2,
		"kferry_storage_put_total":    1,
		"kferry_storage_evict_total":  1,
		"kferry_storage_verify_total": 2,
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
			if fam.GetName() == "kferry_storage_verify_total" {
				var sum float64
				for _, mm := range fam.Metric {
					sum += mm.GetCounter().GetValue()
					if !hasLabel(mm, "module", "storage") {
						t.Errorf("%s missing module=storage label", fam.GetName())
					}
				}
				if sum != val {
					t.Errorf("%s value = %v, want %v", fam.GetName(), sum, val)
				}
				continue
			}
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

// TestVerifyTotalLabels 覆盖逐块校验计数（D279）：result 取 ok 与 fail，两条独立累加。
func TestVerifyTotalLabels(t *testing.T) {
	m := NewStorageMetrics("node-1")
	m.IncVerify("ok")
	m.IncVerify("ok")
	m.IncVerify("fail")
	families, err := m.reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	want := map[string]float64{"ok": 2, "fail": 1}
	for _, fam := range families {
		if fam.GetName() != "kferry_storage_verify_total" {
			continue
		}
		for _, mm := range fam.Metric {
			for result, val := range want {
				if hasLabel(mm, "result", result) {
					if got := mm.GetCounter().GetValue(); got != val {
						t.Errorf("verify_total{result=%s} = %v, want %v", result, got, val)
					}
					delete(want, result)
				}
			}
			if !hasLabel(mm, "module", "storage") {
				t.Error("verify_total missing module=storage label")
			}
		}
	}
	for result := range want {
		t.Errorf("verify_total{result=%s} not gathered", result)
	}
}

// TestMigrationTotalLabels 覆盖迁移计数（D282）：result 取 pushed、retained、
// failed、skipped，按块数累加。
func TestMigrationTotalLabels(t *testing.T) {
	m := NewStorageMetrics("node-1")
	m.IncMigration("pushed")
	m.AddMigration("pushed", 2)
	m.IncMigration("retained")
	m.IncMigration("failed")
	m.IncMigration("skipped")
	families, err := m.reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	want := map[string]float64{"pushed": 3, "retained": 1, "failed": 1, "skipped": 1}
	for _, fam := range families {
		if fam.GetName() != "kferry_storage_migration_total" {
			continue
		}
		for _, mm := range fam.Metric {
			for result, val := range want {
				if hasLabel(mm, "result", result) {
					if got := mm.GetCounter().GetValue(); got != val {
						t.Errorf("migration_total{result=%s} = %v, want %v", result, got, val)
					}
					delete(want, result)
				}
			}
			if !hasLabel(mm, "module", "storage") {
				t.Error("migration_total missing module=storage label")
			}
		}
	}
	for result := range want {
		t.Errorf("migration_total{result=%s} not gathered", result)
	}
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

// TestQuotaRejectedTotalLabels 覆盖按租户的配额拒收计数（D285）：tenant 标签区分
// 租户，多次拒收累加。
func TestQuotaRejectedTotalLabels(t *testing.T) {
	m := NewStorageMetrics("node-1")
	m.IncQuotaRejected("tenant-a")
	m.IncQuotaRejected("tenant-a")
	m.IncQuotaRejected("tenant-b")
	families, err := m.reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	want := map[string]float64{"tenant-a": 2, "tenant-b": 1}
	for _, fam := range families {
		if fam.GetName() != "kferry_storage_quota_rejected_total" {
			continue
		}
		for _, mm := range fam.Metric {
			for tenant, val := range want {
				if !hasLabel(mm, "tenant", tenant) {
					continue
				}
				if got := mm.GetCounter().GetValue(); got != val {
					t.Errorf("quota_rejected_total{tenant=%s} = %v, want %v", tenant, got, val)
				}
				delete(want, tenant)
			}
			if !hasLabel(mm, "module", "storage") {
				t.Error("quota_rejected_total missing module=storage label")
			}
		}
	}
	for tenant := range want {
		t.Errorf("quota_rejected_total{tenant=%s} not gathered", tenant)
	}
}

// TestNilStorageMetricsIncIsNoop 覆盖 nil 接收器打点为空操作，未装配路径免判空。
func TestNilStorageMetricsIncIsNoop(t *testing.T) {
	var m *StorageMetrics
	m.IncGet("hit_nvme")
	m.IncPut("saved")
	m.IncEvict("watermark_exceeded")
	m.IncMigration("pushed")
	m.AddMigration("retained", 2)
	m.IncQuotaRejected("tenant-a")
	m.SetSegmentsSource(fakeSegmentsSource{})
	m.SetEventLagSource(fakeLagSource{})
}
