package drill

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestDrillHTTPCursorIncrement 覆盖游标只读增量：同游标重放一致，推进后返回空增量与后续增量。
func TestDrillHTTPCursorIncrement(t *testing.T) {
	sink, _ := openTestSink(t)
	b := NewBuffer(1024)
	b.Attach(sink)
	b.Record(Event{TsMs: 111, Node: "10.0.0.1:6379", Action: ActionRemove})
	b.Record(Event{TsMs: 222, Node: "10.0.0.2:6379", Action: ActionReroute, RequestID: "req-222"})

	handler := Handler(b)

	first := httptest.NewRecorder()
	handler.ServeHTTP(first, httptest.NewRequest(http.MethodGet, "/drill-events", nil))

	if first.Code != http.StatusOK {
		t.Fatalf("first GET status = %d, want 200", first.Code)
	}
	if ct := first.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("first GET Content-Type = %q, want application/json", ct)
	}
	cursor := first.Header().Get("X-Drill-Cursor")
	if cursor == "" {
		t.Fatal("X-Drill-Cursor header missing on first GET")
	}

	var events []Event
	if err := json.Unmarshal(first.Body.Bytes(), &events); err != nil {
		t.Fatalf("decode first GET body: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("first GET event count = %d, want 2", len(events))
	}
	if events[0].TsMs != 111 || events[0].Node != "10.0.0.1:6379" || events[0].Action != ActionRemove || events[0].RequestID != "" {
		t.Fatalf("first event mismatch: %+v", events[0])
	}
	if events[1].TsMs != 222 || events[1].Node != "10.0.0.2:6379" || events[1].Action != ActionReroute || events[1].RequestID != "req-222" {
		t.Fatalf("second event mismatch: %+v", events[1])
	}

	second := httptest.NewRecorder()
	handler.ServeHTTP(second, httptest.NewRequest(http.MethodGet, "/drill-events", nil))

	if second.Code != http.StatusOK {
		t.Fatalf("second GET status = %d, want 200", second.Code)
	}
	if second.Body.String() != first.Body.String() {
		t.Fatalf("repeated GET body = %q, want identical %q", second.Body.String(), first.Body.String())
	}
	if second.Header().Get("X-Drill-Cursor") != cursor {
		t.Fatalf("repeated GET cursor = %q, want %q", second.Header().Get("X-Drill-Cursor"), cursor)
	}

	third := httptest.NewRecorder()
	handler.ServeHTTP(third, httptest.NewRequest(http.MethodGet, "/drill-events?cursor="+cursor, nil))

	if third.Code != http.StatusOK {
		t.Fatalf("advanced GET status = %d, want 200", third.Code)
	}
	if body := strings.TrimSpace(third.Body.String()); body != "[]" {
		t.Fatalf("advanced GET body = %q, want []", body)
	}
	if third.Header().Get("X-Drill-Cursor") != cursor {
		t.Fatalf("advanced GET cursor = %q, want unchanged %q", third.Header().Get("X-Drill-Cursor"), cursor)
	}

	b.Record(Event{TsMs: 333, Node: "10.0.0.3:6379", Action: ActionRecover})

	fourth := httptest.NewRecorder()
	handler.ServeHTTP(fourth, httptest.NewRequest(http.MethodGet, "/drill-events?cursor="+cursor, nil))

	if fourth.Code != http.StatusOK {
		t.Fatalf("incremental GET status = %d, want 200", fourth.Code)
	}
	var later []Event
	if err := json.Unmarshal(fourth.Body.Bytes(), &later); err != nil {
		t.Fatalf("decode incremental GET body: %v", err)
	}
	if len(later) != 1 {
		t.Fatalf("incremental GET event count = %d, want 1", len(later))
	}
	if later[0].TsMs != 333 || later[0].Node != "10.0.0.3:6379" || later[0].Action != ActionRecover {
		t.Fatalf("incremental event mismatch: %+v", later[0])
	}
	if fourth.Header().Get("X-Drill-Cursor") == cursor {
		t.Fatalf("incremental GET cursor = %q, want advanced", fourth.Header().Get("X-Drill-Cursor"))
	}
}

// TestDrillHTTPInvalidCursor 覆盖非法游标回 400。
func TestDrillHTTPInvalidCursor(t *testing.T) {
	handler := Handler(NewBuffer(16))

	for _, query := range []string{"cursor=-1", "cursor=abc", "cursor=1.5"} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/drill-events?"+query, nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("GET %s status = %d, want 400", query, rec.Code)
		}
	}
}

// TestDrillHTTPPostRejectedWithoutDrain 覆盖非 GET 回 405 且不改游标读取结果。
func TestDrillHTTPPostRejectedWithoutDrain(t *testing.T) {
	sink, _ := openTestSink(t)
	b := NewBuffer(1024)
	b.Attach(sink)
	b.Record(Event{TsMs: 1, Node: "10.0.0.1:6379", Action: ActionRecover})

	handler := Handler(b)

	post := httptest.NewRecorder()
	handler.ServeHTTP(post, httptest.NewRequest(http.MethodPost, "/drill-events", nil))
	if post.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d, want 405", post.Code)
	}

	get := httptest.NewRecorder()
	handler.ServeHTTP(get, httptest.NewRequest(http.MethodGet, "/drill-events", nil))

	var events []Event
	if err := json.Unmarshal(get.Body.Bytes(), &events); err != nil {
		t.Fatalf("decode GET body after POST: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("GET event count after POST = %d, want 1", len(events))
	}
	if events[0].TsMs != 1 || events[0].Node != "10.0.0.1:6379" || events[0].Action != ActionRecover {
		t.Fatalf("event after POST mismatch: %+v", events[0])
	}
}
