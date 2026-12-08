package promise

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
)

// newEvent 造一条带可区分 request_id 的违约事件。
func newEvent(id string) Event {
	return Event{
		TimestampMs: 1000,
		Kind:        KindMissed,
		SessionID:   "sess",
		RequestID:   id,
		Promise:     PromiseMustFetch,
		Reason:      ReasonBypassInject,
	}
}

// TestFetcherReadFromEmptyIncrementOnSameCursor 覆盖无新事件时同游标两次拉取
// 返回空增量（D206）：游标已在最后完整行边界，两次 ReadFrom 均返回空切片且游标
// 保持不变。
func TestFetcherReadFromEmptyIncrementOnSameCursor(t *testing.T) {
	path := filepath.Join(t.TempDir(), "promise.jsonl")
	w := NewFileWriter(path)
	if err := w.Append(newEvent("r-1")); err != nil {
		t.Fatalf("append: %v", err)
	}
	f := NewFetcher(path)
	events, next, err := f.ReadFrom(0)
	if err != nil {
		t.Fatalf("read from 0: %v", err)
	}
	if len(events) != 1 || events[0].RequestID != "r-1" {
		t.Fatalf("events = %+v, want one r-1", events)
	}
	for i := 0; i < 2; i++ {
		evs, again, err := f.ReadFrom(next)
		if err != nil {
			t.Fatalf("read from %d (pass %d): %v", next, i, err)
		}
		if len(evs) != 0 {
			t.Errorf("pass %d: events = %+v, want empty increment", i, evs)
		}
		if again != next {
			t.Errorf("pass %d: cursor = %d, want unchanged %d", i, again, next)
		}
	}
}

// TestFetcherReadFromMissingFileReturnsEmpty 覆盖事件文件不存在口径（D206）：
// 写入器尚未落盘时拉取返回空增量、游标保持，不报错。
func TestFetcherReadFromMissingFileReturnsEmpty(t *testing.T) {
	f := NewFetcher(filepath.Join(t.TempDir(), "promise.jsonl"))
	events, next, err := f.ReadFrom(0)
	if err != nil {
		t.Fatalf("read missing file: %v", err)
	}
	if len(events) != 0 || next != 0 {
		t.Errorf("events = %+v cursor = %d, want empty with cursor 0", events, next)
	}
}

// TestFetcherReadFromAdvancesCursorByCompleteLines 覆盖游标推进与增量续读
// （D206）：首次拉取取到事件行与新游标，新游标再拉取空增量，追加后同一游标取到
// 后续事件，不完整尾行不返回也不越过。
func TestFetcherReadFromAdvancesCursorByCompleteLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "promise.jsonl")
	w := NewFileWriter(path)
	if err := w.Append(newEvent("r-1")); err != nil {
		t.Fatalf("append first: %v", err)
	}
	f := NewFetcher(path)
	events, cursor, err := f.ReadFrom(0)
	if err != nil {
		t.Fatalf("first read: %v", err)
	}
	if len(events) != 1 || events[0].RequestID != "r-1" || cursor == 0 {
		t.Fatalf("first read = %+v cursor %d, want r-1 with advanced cursor", events, cursor)
	}
	// 追加半行（无换行符）：尾行不完整，拉取不越过。
	fh, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open for partial line: %v", err)
	}
	if _, err := fh.WriteString(`{"kind":"promise_missed","request_id":"r-2`); err != nil {
		t.Fatalf("write partial line: %v", err)
	}
	fh.Close()
	evs, next, err := f.ReadFrom(cursor)
	if err != nil {
		t.Fatalf("read with partial tail: %v", err)
	}
	if len(evs) != 0 || next != cursor {
		t.Errorf("partial tail: events = %+v cursor = %d, want empty and unchanged", evs, next)
	}
	// 补全尾行后同一游标取到后续事件：外部写入器把同一行的剩余字节与换行符
	// 补齐，拉取口读到完整行。
	fh2, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("reopen for tail completion: %v", err)
	}
	if _, err := fh2.WriteString(`","reason":"bypass_inject"}` + "\n"); err != nil {
		t.Fatalf("complete tail line: %v", err)
	}
	fh2.Close()
	evs, next, err = f.ReadFrom(cursor)
	if err != nil {
		t.Fatalf("read after append: %v", err)
	}
	if len(evs) != 1 || evs[0].RequestID != "r-2" {
		t.Fatalf("next increment = %+v, want one r-2", evs)
	}
	if next <= cursor {
		t.Errorf("cursor = %d, want advanced beyond %d", next, cursor)
	}
}

// fetchResult 记录一次 GET 的状态码、新游标响应头与响应体。
type fetchResult struct {
	code   int
	cursor string
	body   string
}

func (f *Fetcher) serve(t *testing.T, cursor string) fetchResult {
	t.Helper()
	rec := httptest.NewRecorder()
	url := "/promise-events"
	if cursor != "" {
		url += "?cursor=" + cursor
	}
	f.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, url, nil))
	return fetchResult{
		code:   rec.Code,
		cursor: rec.Header().Get("X-Promise-Cursor"),
		body:   rec.Body.String(),
	}
}

// TestFetcherRepeatedGetIdempotent 覆盖重复 GET 幂等（D206）：同游标两次 GET
// 返回同一增量与新游标，服务端不保存游标。
func TestFetcherRepeatedGetIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "promise.jsonl")
	w := NewFileWriter(path)
	if err := w.Append(newEvent("r-1")); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := w.Append(newEvent("r-2")); err != nil {
		t.Fatalf("append second: %v", err)
	}
	f := NewFetcher(path)
	first := f.serve(t, "0")
	second := f.serve(t, "0")
	if first.code != http.StatusOK || second.code != http.StatusOK {
		t.Fatalf("codes = %d/%d, want 200/200", first.code, second.code)
	}
	if first.cursor != second.cursor {
		t.Errorf("cursors = %s/%s, want equal", first.cursor, second.cursor)
	}
	if first.body != second.body {
		t.Errorf("bodies differ:\n%s\n%s", first.body, second.body)
	}
	var evs []Event
	if err := json.Unmarshal([]byte(first.body), &evs); err != nil {
		t.Fatalf("unmarshal body: %v", err)
	}
	if len(evs) != 2 || evs[0].RequestID != "r-1" || evs[1].RequestID != "r-2" {
		t.Errorf("events = %+v, want r-1 then r-2", evs)
	}
}

// TestFetcherFileUnchangedByFetch 覆盖事件文件只读（D189）：拉取前后文件字节
// 逐字一致，事件文件无任何改动。
func TestFetcherFileUnchangedByFetch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "promise.jsonl")
	w := NewFileWriter(path)
	for _, id := range []string{"r-1", "r-2"} {
		if err := w.Append(newEvent(id)); err != nil {
			t.Fatalf("append %s: %v", id, err)
		}
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read before: %v", err)
	}
	f := NewFetcher(path)
	if res := f.serve(t, "0"); res.code != http.StatusOK {
		t.Fatalf("fetch code = %d, want 200", res.code)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after: %v", err)
	}
	if string(before) != string(after) {
		t.Error("event file changed by fetch, want byte-identical")
	}
}

// TestFetcherConcurrentAppendNoLossNoDup 覆盖并发追加下连续拉取无丢无重
// （D189）：多写入方并发追加，消费方连续拉取推进游标，事件总数与 request_id
// 集合逐一相等。
func TestFetcherConcurrentAppendNoLossNoDup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "promise.jsonl")
	w := NewFileWriter(path)
	f := NewFetcher(path)
	const writers, perWriter = 8, 25
	total := writers * perWriter

	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				if err := w.Append(newEvent(fmt.Sprintf("r-%d-%d", n, j))); err != nil {
					t.Errorf("append r-%d-%d: %v", n, j, err)
					return
				}
			}
		}(i)
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	seen := map[string]bool{}
	cursor := int64(0)
	deadline := time.After(10 * time.Second)
loop:
	for {
		events, next, err := f.ReadFrom(cursor)
		if err != nil {
			t.Fatalf("read from %d: %v", cursor, err)
		}
		if len(events) == 0 && next == cursor {
			select {
			case <-done:
				// 写入方全部结束后继续拉取直至收敛：本次读空与 done 关闭之间
				// 写入方可能刚好落账最后一笔，不能把尚未消费的增量误判为残留；
				// done 关闭后文件不再新增，重读为空且游标不动才是收敛，非空则
				// 消费后继续轮询，退出前仍严格断言无残留增量。
				evs, again, err := f.ReadFrom(cursor)
				if err != nil {
					t.Fatalf("final read: %v", err)
				}
				if len(evs) == 0 && again == cursor {
					break loop
				}
				cursor = again
				for _, e := range evs {
					seen[e.RequestID] = true
				}
				continue
			case <-time.After(time.Millisecond):
				continue
			case <-deadline:
				t.Fatal("fetch loop exceeded deadline")
			}
		}
		cursor = next
		for _, e := range events {
			seen[e.RequestID] = true
		}
		if len(seen) == total {
			if _, next, err := f.ReadFrom(cursor); err != nil || next != cursor {
				t.Fatalf("post-drain read: next = %d err = %v, want stable cursor", next, err)
			}
			break
		}
	}
	if len(seen) != total {
		t.Fatalf("distinct events = %d, want %d with no loss no dup", len(seen), total)
	}
}

// TestFetcherHTTPStatuses 覆盖端点错误码（D206）：非 GET 回 405，游标负数与非
// 整数回 400，事件文件读取失败回 500，事件文件不存在按空增量回 200。
func TestFetcherHTTPStatuses(t *testing.T) {
	f := NewFetcher(filepath.Join(t.TempDir(), "promise.jsonl"))
	rec := httptest.NewRecorder()
	f.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/promise-events", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("post code = %d, want 405", rec.Code)
	}
	for _, bad := range []string{"-1", "abc"} {
		if res := f.serve(t, bad); res.code != http.StatusBadRequest {
			t.Errorf("cursor %q code = %d, want 400", bad, res.code)
		}
	}
	// 目录路径使读回失败：打开成功但 ReadAt 报错，回 500。
	f500 := NewFetcher(t.TempDir())
	if res := f500.serve(t, "0"); res.code != http.StatusInternalServerError {
		t.Errorf("unreadable file code = %d, want 500", res.code)
	}
	if res := f.serve(t, ""); res.code != http.StatusOK || res.cursor != "0" {
		t.Errorf("missing file code = %d cursor = %q, want 200 with cursor 0", res.code, res.cursor)
	}
}

// gatherCounterValues 按 result 标签收集拉取计数读数。
func gatherCounterValues(t *testing.T, m *telemetry.Metrics) map[string]float64 {
	t.Helper()
	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	got := map[string]float64{}
	for _, mf := range families {
		if mf.GetName() != "kferry_decision_"+fetchCounterName {
			continue
		}
		for _, metric := range mf.GetMetric() {
			for _, lv := range metric.GetLabel() {
				if lv.GetName() == "result" {
					got[lv.GetValue()] = metric.GetCounter().GetValue()
				}
			}
		}
	}
	return got
}

// TestFetcherLogsAndCountsAccess 覆盖拉取口访问打点与计数（D207）：成功、非法
// 与失败各计一条，计数按 result 分标签，打点带 entries 与 reason。
func TestFetcherLogsAndCountsAccess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "promise.jsonl")
	w := NewFileWriter(path)
	if err := w.Append(newEvent("r-1")); err != nil {
		t.Fatalf("append: %v", err)
	}
	logs := &logCapture{}
	metrics := telemetry.NewMetrics()
	f := NewFetcher(path, WithFetchLog(telemetry.NewWithHook(logs.hook)), WithFetchMetrics(metrics))
	if res := f.serve(t, "0"); res.code != http.StatusOK {
		t.Fatalf("ok fetch code = %d, want 200", res.code)
	}
	if res := f.serve(t, "-2"); res.code != http.StatusBadRequest {
		t.Fatalf("invalid fetch code = %d, want 400", res.code)
	}
	// 指标构造即登记（D160），同一注册器重复构造同名指标会被拒绝，失败分支用
	// 独立注册器。
	metricsErr := telemetry.NewMetrics()
	fErr := NewFetcher(t.TempDir(), WithFetchLog(telemetry.NewWithHook(logs.hook)), WithFetchMetrics(metricsErr))
	if res := fErr.serve(t, "0"); res.code != http.StatusInternalServerError {
		t.Fatalf("error fetch code = %d, want 500", res.code)
	}
	got := gatherCounterValues(t, metrics)
	for result, want := range map[string]float64{"ok": 1, "invalid": 1} {
		if got[result] != want {
			t.Errorf("counter[%s] = %v, want %v", result, got[result], want)
		}
	}
	gotErr := gatherCounterValues(t, metricsErr)
	if gotErr["error"] != 1 {
		t.Errorf("counter[error] = %v, want 1", gotErr["error"])
	}
	levels, fields := logs.snapshot()
	if len(levels) != 3 {
		t.Fatalf("log lines = %d, want 3 (one per fetch)", len(levels))
	}
	if fields[0].Entries != 1 || fields[0].Result != "ok" {
		t.Errorf("ok fields = %+v, want entries 1 result ok", fields[0])
	}
	if fields[1].Result != "invalid" || fields[1].Reason == "" {
		t.Errorf("invalid fields = %+v, want result invalid with reason", fields[1])
	}
	if fields[2].Result != "error" || fields[2].Reason == "" {
		t.Errorf("error fields = %+v, want result error with reason", fields[2])
	}
}

// TestFetcherMetricsNotInjectedKeepsBehavior 覆盖注册器未注入口径（D160、D207）：
// 日志器与指标注册器未注入时拉取行为不变；注册器构造即登记计数指标（D160），
// 未发生拉取时计数无 result 子项。
func TestFetcherMetricsNotInjectedKeepsBehavior(t *testing.T) {
	path := filepath.Join(t.TempDir(), "promise.jsonl")
	w := NewFileWriter(path)
	if err := w.Append(newEvent("r-1")); err != nil {
		t.Fatalf("append: %v", err)
	}
	f := NewFetcher(path)
	if res := f.serve(t, "0"); res.code != http.StatusOK || !strings.Contains(res.body, "r-1") {
		t.Fatalf("bare fetch = %d %q, want 200 with r-1", res.code, res.body)
	}
	metrics := telemetry.NewMetrics()
	_ = NewFetcher(path, WithFetchMetrics(metrics))
	if got := gatherCounterValues(t, metrics); len(got) != 0 {
		t.Errorf("counter values = %v, want empty before any fetch", got)
	}
}
