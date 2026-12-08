package record

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
)

// logCapture 经日志钩子捕获打点级别与字段供断言。
type logCapture struct {
	mu     sync.Mutex
	levels []string
	fields []telemetry.Fields
}

func (c *logCapture) hook(level, msg string, f telemetry.Fields, line []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.levels = append(c.levels, level)
	c.fields = append(c.fields, f)
}

func (c *logCapture) snapshot() ([]string, []telemetry.Fields) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.levels...), append([]telemetry.Fields(nil), c.fields...)
}

// sampleRecord 造一条取回动作的决策记录，字段全集对齐 D84。
func sampleRecord(id string) Record {
	return Record{
		Session:      "sess-1",
		RequestID:    id,
		HitDepth:     7,
		Layer:        "/mnt/nvme1",
		PathRow:      "rdma-pinned",
		Action:       ActionRetrieve,
		RetrieveSec:  0.012,
		RecomputeSec: 0.4,
		TriggerMs:    1000,
		Confidence:   "high",
		TableVersion: "t-v3",
	}
}

// readLines 读文件并返回非空行。
func readLines(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var lines []string
	for _, l := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(l) != "" {
			lines = append(lines, l)
		}
	}
	return lines
}

// TestAddWritesFullLineWithEmptyCompletionFields 覆盖决策时写完整一行（D84、D93）：
// 字段全集落 JSON 行，实际取回完成时刻与 TTFT 两字段为空值，调用方传入的同类取值
// 不落盘。
func TestAddWritesFullLineWithEmptyCompletionFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	w, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	rec := sampleRecord("req-1")
	done, ttft := int64(1234), int64(87)
	rec.CompletedMs, rec.TTFTMs = &done, &ttft
	if err := w.Add(rec); err != nil {
		t.Fatalf("add: %v", err)
	}
	lines := readLines(t, path)
	if len(lines) != 1 {
		t.Fatalf("lines = %d, want 1", len(lines))
	}
	var got Record
	if err := json.Unmarshal([]byte(lines[0]), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Session != "sess-1" || got.RequestID != "req-1" || got.HitDepth != 7 ||
		got.Layer != "/mnt/nvme1" || got.PathRow != "rdma-pinned" ||
		got.Action != ActionRetrieve ||
		got.RetrieveSec != 0.012 || got.RecomputeSec != 0.4 || got.TriggerMs != 1000 ||
		got.Confidence != "high" || got.TableVersion != "t-v3" || got.Reason != "" {
		t.Errorf("record fields = %+v", got)
	}
	if got.CompletedMs != nil || got.TTFTMs != nil {
		t.Errorf("completion fields = %v/%v, want empty", got.CompletedMs, got.TTFTMs)
	}
}

// TestAddAppendsOneLinePerRequest 覆盖追加写入与请求一一对应（D8）：多次 Add 逐行
// 追加，行数与请求条数相等，行序与追加序一致。
func TestAddAppendsOneLinePerRequest(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	w, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	want := []string{"req-1", "req-2", "req-3"}
	for _, id := range want {
		if err := w.Add(sampleRecord(id)); err != nil {
			t.Fatalf("add %s: %v", id, err)
		}
	}
	lines := readLines(t, path)
	if len(lines) != len(want) {
		t.Fatalf("lines = %d, want %d", len(lines), len(want))
	}
	for i, id := range want {
		var got Record
		if err := json.Unmarshal([]byte(lines[i]), &got); err != nil {
			t.Fatalf("unmarshal line %d: %v", i, err)
		}
		if got.RequestID != id {
			t.Errorf("line %d request_id = %q, want %q", i, got.RequestID, id)
		}
	}
}

// TestUpdateRewritesSingleLineInPlace 覆盖回填按请求 id 定位重写该行（D85、D93）：
// 只改目标行的完成时刻与 TTFT 两字段，其余字段保持原值，未命中的行不动，
// 回填后仍每请求一条（D8）。
func TestUpdateRewritesSingleLineInPlace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	w, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := w.Add(sampleRecord("req-1")); err != nil {
		t.Fatalf("add: %v", err)
	}
	if err := w.Add(sampleRecord("req-2")); err != nil {
		t.Fatalf("add: %v", err)
	}
	if err := w.Update("req-2", 1234, 87, true, ""); err != nil {
		t.Fatalf("update: %v", err)
	}
	lines := readLines(t, path)
	if len(lines) != 2 {
		t.Fatalf("lines = %d, want 2", len(lines))
	}
	var first, second Record
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if first.RequestID != "req-1" || first.CompletedMs != nil || first.TTFTMs != nil || first.FetchOk != nil {
		t.Errorf("unrelated line changed: %+v", first)
	}
	if second.CompletedMs == nil || *second.CompletedMs != 1234 ||
		second.TTFTMs == nil || *second.TTFTMs != 87 ||
		second.FetchOk == nil || !*second.FetchOk {
		t.Errorf("backfilled fields = %v/%v/%v, want 1234/87/true",
			second.CompletedMs, second.TTFTMs, second.FetchOk)
	}
	if second.Session != "sess-1" || second.HitDepth != 7 || second.TriggerMs != 1000 ||
		second.TableVersion != "t-v3" {
		t.Errorf("updated line lost other fields: %+v", second)
	}
}

// TestUpdateMissingRequestIDLogsNotErrors 覆盖未找到请求 id 时打点不报错（D85、R55）：
// 文件缺失与行缺失均返回 nil，打 warn 带 request_id 与 miss 结果，不打 error，
// 文件内容不动。
func TestUpdateMissingRequestIDLogsNotErrors(t *testing.T) {
	logs := &logCapture{}
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	w, err := Open(path, WithLog(telemetry.NewWithHook(logs.hook)))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := w.Update("req-x", 1, 1, false, ""); err != nil {
		t.Fatalf("update on missing file should not error: %v", err)
	}
	if err := w.Add(sampleRecord("req-1")); err != nil {
		t.Fatalf("add: %v", err)
	}
	if err := w.Update("req-x", 1, 1, false, ""); err != nil {
		t.Fatalf("update on missing id should not error: %v", err)
	}
	levels, fields := logs.snapshot()
	miss := 0
	for i := range fields {
		if levels[i] == "warn" && fields[i].RequestID == "req-x" && fields[i].Result == "miss" {
			miss++
		}
	}
	if miss != 2 {
		t.Errorf("miss warns = %d, want 2", miss)
	}
	for _, lv := range levels {
		if lv == "error" {
			t.Errorf("unexpected error log, got levels %v", levels)
		}
	}
	lines := readLines(t, path)
	if len(lines) != 1 {
		t.Errorf("lines = %d, want 1 unchanged", len(lines))
	}
}

// TestConcurrentAddAndUpdate 覆盖并发写入与回填安全（D8、D93、R55）：并发 Add 各
// 请求一行，并发 Update 各自定位重写，行数与请求一一对应且每行完成两字段到位。
func TestConcurrentAddAndUpdate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	w, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	const n = 8
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("req-%d", i)
	}
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if err := w.Add(sampleRecord(id)); err != nil {
				t.Errorf("add %s: %v", id, err)
			}
		}(id)
	}
	wg.Wait()
	for _, id := range ids {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if err := w.Update(id, 500, 20, true, ""); err != nil {
				t.Errorf("update %s: %v", id, err)
			}
		}(id)
	}
	wg.Wait()
	lines := readLines(t, path)
	if len(lines) != n {
		t.Fatalf("lines = %d, want %d", len(lines), n)
	}
	seen := map[string]bool{}
	for _, l := range lines {
		var got Record
		if err := json.Unmarshal([]byte(l), &got); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if seen[got.RequestID] {
			t.Errorf("duplicate line for %s", got.RequestID)
		}
		seen[got.RequestID] = true
		if got.CompletedMs == nil || *got.CompletedMs != 500 ||
			got.TTFTMs == nil || *got.TTFTMs != 20 {
			t.Errorf("backfill fields for %s = %v/%v, want 500/20",
				got.RequestID, got.CompletedMs, got.TTFTMs)
		}
	}
	for _, id := range ids {
		if !seen[id] {
			t.Errorf("missing record for %s", id)
		}
	}
}

// TestFetchStatusRoundTrip 覆盖取回结果成败字段贯通（D85）：决策时写空值，
// 回填带成败时填值重写，回填未携带（空串）时保持空值按旧口径。
func TestFetchStatusRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	w, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := w.Add(sampleRecord("req-1")); err != nil {
		t.Fatalf("add: %v", err)
	}
	lines := readLines(t, path)
	var before Record
	if err := json.Unmarshal([]byte(lines[0]), &before); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if before.FetchStatus != nil {
		t.Errorf("fetch_status = %v before backfill, want nil", before.FetchStatus)
	}
	if err := w.Update("req-1", 2000, 90, false, FetchStatusFailed); err != nil {
		t.Fatalf("update: %v", err)
	}
	lines = readLines(t, path)
	var after Record
	if err := json.Unmarshal([]byte(lines[0]), &after); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if after.FetchStatus == nil || *after.FetchStatus != FetchStatusFailed {
		t.Errorf("fetch_status = %v, want %q", after.FetchStatus, FetchStatusFailed)
	}
	if after.CompletedMs == nil || *after.CompletedMs != 2000 || after.FetchOk == nil || *after.FetchOk {
		t.Errorf("backfill fields = %v/%v, want 2000/false", after.CompletedMs, after.FetchOk)
	}
	// 未携带成败（空串）时字段写空值（D85 旧口径）。
	if err := w.Add(sampleRecord("req-2")); err != nil {
		t.Fatalf("add: %v", err)
	}
	if err := w.Update("req-2", 3000, 80, true, ""); err != nil {
		t.Fatalf("update without status: %v", err)
	}
	lines = readLines(t, path)
	var second Record
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if second.FetchStatus != nil {
		t.Errorf("fetch_status = %v, want nil when status not carried", second.FetchStatus)
	}
}

// TestLookupReturnsRecordRow 覆盖按请求 id 读回记录行（D126）：命中返回整行，
// 未命中返回 false。
func TestLookupReturnsRecordRow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	w, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, ok := w.Lookup("req-1"); ok {
		t.Error("lookup on empty file reported found")
	}
	rec := sampleRecord("req-1")
	rec.MustFetch = true
	if err := w.Add(rec); err != nil {
		t.Fatalf("add: %v", err)
	}
	got, ok := w.Lookup("req-1")
	if !ok {
		t.Fatal("lookup missed existing record")
	}
	if got.Session != "sess-1" || got.TableVersion != "t-v3" || !got.MustFetch {
		t.Errorf("lookup = %+v, want session, table version and must_fetch carried", got)
	}
	if _, ok := w.Lookup("req-x"); ok {
		t.Error("lookup on missing id reported found")
	}
}

// TestOpenTruncatesPreviousRoundResidue 覆盖每轮打开截断（P11）：同一路径先有
// 旧轮内容，Open 后 Add 只留新行，旧轮记录不残留。
func TestOpenTruncatesPreviousRoundResidue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	if err := os.WriteFile(path, []byte("{\"request_id\":\"old-round\"}\n"), 0o644); err != nil {
		t.Fatalf("seed old record: %v", err)
	}
	w, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := w.Add(sampleRecord("req-new")); err != nil {
		t.Fatalf("add: %v", err)
	}
	lines := readLines(t, path)
	if len(lines) != 1 {
		t.Fatalf("lines = %d, want 1 (old round residue must be truncated)", len(lines))
	}
	var got Record
	if err := json.Unmarshal([]byte(lines[0]), &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.RequestID != "req-new" {
		t.Errorf("request_id = %q, want req-new", got.RequestID)
	}
}
