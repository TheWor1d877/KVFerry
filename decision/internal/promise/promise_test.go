package promise

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
)

// readEvents 读清单文件并解析非空行（D126）。
func readEvents(t *testing.T, path string) []Event {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var evs []Event
	for _, l := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(l) == "" {
			continue
		}
		var e Event
		if err := json.Unmarshal([]byte(l), &e); err != nil {
			t.Fatalf("unmarshal line %q: %v", l, err)
		}
		evs = append(evs, e)
	}
	return evs
}

// TestFileWriterAppendsFullFields 覆盖违约事件清单行字段齐全（D126）：事件类型
// promise_missed、session_id 与 request_id、承诺类型、违约原因、重算代价、表版本
// 与档位逐字段落盘，多行追加每事件一条。
func TestFileWriterAppendsFullFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "promise.jsonl")
	w := NewFileWriter(path)
	first := Event{
		TimestampMs:     1000,
		Kind:            KindMissed,
		SessionID:       "sess-1",
		RequestID:       "req-1",
		Promise:         PromiseMustFetch,
		Reason:          ReasonBypassInject,
		RecomputeTokens: 512,
		TableVersion:    "t-2026",
		GearBlocks:      6,
		FullBlocks:      48,
	}
	if err := w.Append(first); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := w.Append(Event{
		TimestampMs:  2000,
		Kind:         KindMissed,
		SessionID:    "sess-2",
		RequestID:    "req-2",
		Promise:      PromiseMustFetch,
		Reason:       ReasonTableMissing,
		TableVersion: "t-2026",
	}); err != nil {
		t.Fatalf("append second: %v", err)
	}
	evs := readEvents(t, path)
	if len(evs) != 2 {
		t.Fatalf("events = %d, want 2", len(evs))
	}
	got := evs[0]
	if got.Kind != KindMissed || got.Promise != PromiseMustFetch {
		t.Errorf("kind/promise = %q/%q, want %q/%q", got.Kind, got.Promise, KindMissed, PromiseMustFetch)
	}
	if got.SessionID != "sess-1" || got.RequestID != "req-1" {
		t.Errorf("session/request = %q/%q, want sess-1/req-1", got.SessionID, got.RequestID)
	}
	if got.Reason != ReasonBypassInject {
		t.Errorf("reason = %q, want %q", got.Reason, ReasonBypassInject)
	}
	if got.RecomputeTokens != 512 || got.TableVersion != "t-2026" || got.GearBlocks != 6 || got.FullBlocks != 48 {
		t.Errorf("cost/table/gear = %d/%q/%d/%d, want 512/t-2026/6/48",
			got.RecomputeTokens, got.TableVersion, got.GearBlocks, got.FullBlocks)
	}
	if evs[1].SessionID != "sess-2" || evs[1].Reason != ReasonTableMissing {
		t.Errorf("second event = %+v, want sess-2 with table_missing", evs[1])
	}
}

// TestAppendConcurrentSafe 覆盖并发追加（D126）：多请求并发违约落清单不丢行、
// 不交叉损坏。
func TestAppendConcurrentSafe(t *testing.T) {
	path := filepath.Join(t.TempDir(), "promise.jsonl")
	w := NewFileWriter(path)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			_ = w.Append(Event{
				Kind:      KindMissed,
				SessionID: "sess",
				RequestID: string(rune('a' + n)),
				Promise:   PromiseMustFetch,
				Reason:    ReasonFormNotRetrievable,
			})
		}(i)
	}
	wg.Wait()
	evs := readEvents(t, path)
	if len(evs) != 8 {
		t.Fatalf("events = %d, want 8", len(evs))
	}
	seen := map[string]bool{}
	for _, e := range evs {
		seen[e.RequestID] = true
	}
	if len(seen) != 8 {
		t.Errorf("distinct requests = %d, want 8", len(seen))
	}
}

// TestLogCoversMissingWriterAndWriteFailure 覆盖打点兜底（D126）：写入器未注入
// 与写失败都打 warn，不打 error，路径不回错。
func TestLogCoversMissingWriterAndWriteFailure(t *testing.T) {
	logs := &logCapture{}
	Log(telemetry.NewWithHook(logs.hook), Event{
		Kind:      KindMissed,
		SessionID: "sess-1",
		RequestID: "req-1",
		Reason:    ReasonBypassInject,
	}, os.ErrNotExist)
	levels, fields := logs.snapshot()
	if len(levels) != 1 || levels[0] != "warn" {
		t.Fatalf("levels = %v, want single warn", levels)
	}
	if fields[0].Result != "error" || fields[0].Session != "sess-1" {
		t.Errorf("fields = %+v, want error result with session", fields[0])
	}
}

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
