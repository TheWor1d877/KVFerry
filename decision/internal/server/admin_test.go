package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/TheWor1d877/KVFerry/decision/internal/index"
)

// TestIndexAdminHandlerExportsSortedHashes 覆盖索引导出（D280）：hashes 升序、
// count 为返回条数、prefix 按小写十六进制过滤。
func TestIndexAdminHandlerExportsSortedHashes(t *testing.T) {
	ix := index.New()
	for _, hash := range []string{"ff02", "00aa", "00bb", "01cc"} {
		ix.Insert("node-1", index.Key{LayoutID: testLayout, BlockHash: hash}, index.Record{})
	}
	h := IndexAdminHandler(ix)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/index?node=node-1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d, want 200", rec.Code)
	}
	var all indexAdminResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &all); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if all.Node != "node-1" || all.Count != 4 {
		t.Errorf("node = %q count = %d, want node-1 4", all.Node, all.Count)
	}
	want := []string{"00aa", "00bb", "01cc", "ff02"}
	if len(all.Hashes) != len(want) {
		t.Fatalf("hashes = %v, want %v", all.Hashes, want)
	}
	for i := range want {
		if all.Hashes[i] != want[i] {
			t.Errorf("hashes = %v, want %v", all.Hashes, want)
			break
		}
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/index?node=node-1&prefix=00", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("prefix code = %d, want 200", rec.Code)
	}
	var filtered indexAdminResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &filtered); err != nil {
		t.Fatalf("decode prefix: %v", err)
	}
	if filtered.Count != 2 || len(filtered.Hashes) != 2 || filtered.Hashes[0] != "00aa" || filtered.Hashes[1] != "00bb" {
		t.Errorf("filtered = %+v, want 00aa and 00bb", filtered)
	}
}

// TestIndexAdminHandlerEmptyPrefixMatch 覆盖无匹配前缀（D280）：hashes 为空数组，
// count 为零。
func TestIndexAdminHandlerEmptyPrefixMatch(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", index.Key{LayoutID: testLayout, BlockHash: "aabb"}, index.Record{})
	rec := httptest.NewRecorder()
	IndexAdminHandler(ix).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/index?node=node-1&prefix=ff", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d, want 200", rec.Code)
	}
	var got indexAdminResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Count != 0 || len(got.Hashes) != 0 {
		t.Errorf("hashes = %v count = %d, want empty", got.Hashes, got.Count)
	}
	if string(rec.Body.Bytes()) == "" || got.Hashes == nil {
		t.Error("hashes must encode as an empty array, not null")
	}
}

// TestIndexAdminHandlerValidation 覆盖 node 为空回 400、非 GET 回 405 并带 Allow、
// 路径不符回 404（D280）。
func TestIndexAdminHandlerValidation(t *testing.T) {
	h := IndexAdminHandler(index.New())

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/index", nil))
	if rec.Code != http.StatusBadRequest {
		t.Errorf("missing node code = %d, want 400", rec.Code)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/index?node=node-1", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("post code = %d, want 405", rec.Code)
	}
	if got := rec.Header().Get("Allow"); got != http.MethodGet {
		t.Errorf("Allow = %q, want GET", got)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/other?node=node-1", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("unknown path code = %d, want 404", rec.Code)
	}
}
