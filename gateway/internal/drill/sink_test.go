package drill

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func openTestSink(t *testing.T) (*Sink, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "drill-events.jsonl")
	sink, err := OpenSink(path)
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	t.Cleanup(func() { _ = sink.Close() })
	return sink, path
}

// TestSinkAppendSurvivesRestart 覆盖追加写重启保留：进程关闭后重新打开，历史事件全部可读。
func TestSinkAppendSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "drill-events.jsonl")

	sink, err := OpenSink(path)
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	first := Event{TsMs: 1, Node: "10.0.0.1:6379", Action: ActionRemove}
	second := Event{TsMs: 2, Node: "10.0.0.2:6379", Action: ActionReroute, RequestID: "req-2"}
	if err := sink.Append(first); err != nil {
		t.Fatalf("Append first: %v", err)
	}
	if err := sink.Append(second); err != nil {
		t.Fatalf("Append second: %v", err)
	}
	if err := sink.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := OpenSink(path)
	if err != nil {
		t.Fatalf("reopen sink: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })

	events, cursor, err := reopened.ReadFrom(0)
	if err != nil {
		t.Fatalf("ReadFrom(0): %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("event count = %d, want 2: %+v", len(events), events)
	}
	if events[0] != first || events[1] != second {
		t.Fatalf("events mismatch: %+v", events)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat file: %v", err)
	}
	if cursor != info.Size() {
		t.Fatalf("cursor = %d, want file size %d", cursor, info.Size())
	}
}

// TestSinkAppendWritesJSONL 覆盖每条事件整行 JSONL 落盘。
func TestSinkAppendWritesJSONL(t *testing.T) {
	sink, path := openTestSink(t)
	e := Event{TsMs: 42, Node: "10.0.0.9:6379", Action: ActionReroute, RequestID: "req-9"}
	if err := sink.Append(e); err != nil {
		t.Fatalf("Append: %v", err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if !strings.HasSuffix(string(raw), "\n") {
		t.Fatalf("file does not end with newline: %q", raw)
	}
	lines := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
	if len(lines) != 1 {
		t.Fatalf("line count = %d, want 1: %q", len(lines), raw)
	}

	var back Event
	if err := json.Unmarshal([]byte(lines[0]), &back); err != nil {
		t.Fatalf("unmarshal line: %v", err)
	}
	if back != e {
		t.Fatalf("roundtrip mismatch: got %+v, want %+v", back, e)
	}
}

// TestSinkReadFromCursorIncrement 覆盖游标增量语义：同游标重复读取一致，推进后取后续增量。
func TestSinkReadFromCursorIncrement(t *testing.T) {
	sink, _ := openTestSink(t)
	e1 := Event{TsMs: 1, Node: "n1", Action: ActionRemove}
	e2 := Event{TsMs: 2, Node: "n2", Action: ActionRecover}
	if err := sink.Append(e1); err != nil {
		t.Fatalf("Append e1: %v", err)
	}
	if err := sink.Append(e2); err != nil {
		t.Fatalf("Append e2: %v", err)
	}

	events, cursor, err := sink.ReadFrom(0)
	if err != nil {
		t.Fatalf("ReadFrom(0): %v", err)
	}
	if len(events) != 2 || events[0] != e1 || events[1] != e2 {
		t.Fatalf("first read mismatch: cursor=%d events=%+v", cursor, events)
	}
	if cursor <= 0 {
		t.Fatalf("cursor = %d, want positive", cursor)
	}

	again, againCursor, err := sink.ReadFrom(0)
	if err != nil {
		t.Fatalf("repeated ReadFrom(0): %v", err)
	}
	if len(again) != 2 || againCursor != cursor {
		t.Fatalf("repeated read not idempotent: cursor=%d want %d, events=%d want 2", againCursor, cursor, len(again))
	}

	empty, emptyCursor, err := sink.ReadFrom(cursor)
	if err != nil {
		t.Fatalf("ReadFrom(cursor): %v", err)
	}
	if empty == nil || len(empty) != 0 {
		t.Fatalf("empty increment = %+v, want non-nil empty slice", empty)
	}
	if emptyCursor != cursor {
		t.Fatalf("empty increment cursor = %d, want unchanged %d", emptyCursor, cursor)
	}

	e3 := Event{TsMs: 3, Node: "n3", Action: ActionReroute, RequestID: "r3"}
	if err := sink.Append(e3); err != nil {
		t.Fatalf("Append e3: %v", err)
	}
	later, next, err := sink.ReadFrom(cursor)
	if err != nil {
		t.Fatalf("ReadFrom(cursor) after append: %v", err)
	}
	if len(later) != 1 || later[0] != e3 {
		t.Fatalf("incremental read mismatch: %+v", later)
	}
	if next <= cursor {
		t.Fatalf("next cursor = %d, want greater than %d", next, cursor)
	}
}

// TestSinkReadFromSkipsPartialTail 覆盖不完整尾行：残行不返回、游标不越过，补全后可读。
func TestSinkReadFromSkipsPartialTail(t *testing.T) {
	sink, path := openTestSink(t)
	e1 := Event{TsMs: 1, Node: "n1", Action: ActionRemove}
	if err := sink.Append(e1); err != nil {
		t.Fatalf("Append e1: %v", err)
	}
	line1, err := json.Marshal(e1)
	if err != nil {
		t.Fatalf("marshal e1: %v", err)
	}
	line1Bytes := int64(len(line1) + 1)

	partial := `{"ts_ms":2,"node":"n2","action":"remove"`
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatalf("open for partial write: %v", err)
	}
	if _, err := f.WriteString(partial); err != nil {
		t.Fatalf("write partial line: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close after partial write: %v", err)
	}

	events, cursor, err := sink.ReadFrom(0)
	if err != nil {
		t.Fatalf("ReadFrom(0) with partial tail: %v", err)
	}
	if len(events) != 1 || events[0] != e1 {
		t.Fatalf("events with partial tail = %+v, want only e1", events)
	}
	if cursor != line1Bytes {
		t.Fatalf("cursor = %d, want end of complete line %d", cursor, line1Bytes)
	}

	f, err = os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatalf("reopen for tail completion: %v", err)
	}
	if _, err := f.WriteString("}\n"); err != nil {
		t.Fatalf("complete partial line: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close after completion: %v", err)
	}

	e2 := Event{TsMs: 2, Node: "n2", Action: ActionRemove}
	completed, next, err := sink.ReadFrom(cursor)
	if err != nil {
		t.Fatalf("ReadFrom(cursor) after completion: %v", err)
	}
	if len(completed) != 1 || completed[0] != e2 {
		t.Fatalf("completed line events = %+v, want e2", completed)
	}
	if next != line1Bytes+int64(len(partial)+2) {
		t.Fatalf("next cursor = %d, want %d", next, line1Bytes+int64(len(partial)+2))
	}
}

// TestSinkAppendFailureWarns 覆盖落盘失败 warn 路径：句柄失效后 Append 返回错误并打 warn。
func TestSinkAppendFailureWarns(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	sink, path := openTestSink(t)
	if err := sink.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if err := sink.Append(Event{TsMs: 1, Node: "n1", Action: ActionRemove}); err == nil {
		t.Fatal("Append after Close succeeded, want error")
	}

	out := buf.String()
	if !strings.Contains(out, `"level":"WARN"`) || !strings.Contains(out, "drill event persist failed") {
		t.Fatalf("warn log missing: %s", out)
	}
	if !strings.Contains(out, `"path":"`+path+`"`) {
		t.Fatalf("warn log missing path %q: %s", path, out)
	}
}
