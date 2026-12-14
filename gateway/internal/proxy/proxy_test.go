package proxy

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/TheWor1d877/KVFerry/internal/config"
	"github.com/TheWor1d877/KVFerry/internal/drill"
	"github.com/TheWor1d877/KVFerry/internal/probe"
	"github.com/TheWor1d877/KVFerry/internal/route"
	"github.com/TheWor1d877/KVFerry/internal/telemetry"
)

// upstreamRecorder 记录到达模拟上游的请求，并按配置回响应。
type upstreamRecorder struct {
	mu         sync.Mutex
	hits       int
	method     string
	path       string
	host       string
	header     http.Header
	body       []byte
	status     int
	respBody   string
	respHeader http.Header
}

func (u *upstreamRecorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	u.mu.Lock()
	u.hits++
	u.method = r.Method
	u.path = r.URL.Path
	u.host = r.Host
	u.header = r.Header.Clone()
	u.body = body
	u.mu.Unlock()

	for name, values := range u.respHeader {
		for _, value := range values {
			w.Header().Add(name, value)
		}
	}
	status := u.status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = io.WriteString(w, u.respBody)
}

func (u *upstreamRecorder) snapshot() (int, string, string, string, http.Header, []byte) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.hits, u.method, u.path, u.host, u.header.Clone(), append([]byte(nil), u.body...)
}

func (u *upstreamRecorder) hitCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.hits
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("url.Parse(%q): %v", raw, err)
	}
	return u
}

func newGateway(t *testing.T, upstreams []string) http.Handler {
	t.Helper()
	cfg := config.Config{Upstreams: upstreams}
	probes := probe.NewManager(cfg, probe.Callbacks{})
	events := drill.NewBuffer(16)
	return New(cfg, "", probes, events, telemetry.NewMetrics(len(upstreams)))
}

func newGatewayServer(t *testing.T, upstreams []string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(newGateway(t, upstreams))
	t.Cleanup(srv.Close)
	return srv
}

func doRequest(t *testing.T, gwURL, method, path, body string, header http.Header) *http.Response {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, gwURL+path, reader)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	for name, values := range header {
		for _, value := range values {
			req.Header.Add(name, value)
		}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	buf := &bytes.Buffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return buf
}

// pickKey 搜索满足条件的路由键，测试按 route.Pick 的确定性结果构造用例。
func pickKey(t *testing.T, accept func(string) bool) string {
	t.Helper()
	for i := 0; i < 100000; i++ {
		key := fmt.Sprintf("key-%d", i)
		if accept(key) {
			return key
		}
	}
	t.Fatal("no key satisfies routing predicate")
	return ""
}

// keyForNode 返回在当前节点集上确定性选中 want 的路由键。
func keyForNode(t *testing.T, nodes []string, want string) string {
	t.Helper()
	return pickKey(t, func(key string) bool {
		return route.Pick(key, nodes) == want
	})
}

func TestProxyForwardsRequestVerbatim(t *testing.T) {
	up := &upstreamRecorder{respBody: `{"ok":true}`, respHeader: http.Header{"X-Upstream": {"yes"}}}
	upSrv := httptest.NewServer(up)
	t.Cleanup(upSrv.Close)
	upAddr := upSrv.Listener.Addr().String()

	gw := newGatewayServer(t, []string{upAddr})

	const body = `{"session_id":"s1","model":"m"}`
	header := http.Header{
		"Content-Type": {"application/json"},
		"X-Session-ID": {"s1"},
		"X-Request-Id": {"rid-1"},
	}
	resp := doRequest(t, gw.URL, http.MethodPost, "/v1/chat/completions", body, header)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	hits, method, path, host, gotHeader, gotBody := up.snapshot()
	if hits != 1 {
		t.Fatalf("upstream hits = %d, want 1", hits)
	}
	if method != http.MethodPost {
		t.Errorf("upstream method = %q, want POST", method)
	}
	if path != "/v1/chat/completions" {
		t.Errorf("upstream path = %q, want /v1/chat/completions", path)
	}
	if host != upAddr {
		t.Errorf("upstream host = %q, want %q", host, upAddr)
	}
	if got := gotHeader.Get("X-Session-ID"); got != "s1" {
		t.Errorf("upstream X-Session-ID = %q, want s1", got)
	}
	if got := gotHeader.Get("X-Request-Id"); got != "rid-1" {
		t.Errorf("upstream X-Request-Id = %q, want rid-1", got)
	}
	if got := gotHeader.Get("Content-Type"); got != "application/json" {
		t.Errorf("upstream Content-Type = %q, want application/json", got)
	}
	if string(gotBody) != body {
		t.Errorf("upstream body = %q, want %q", gotBody, body)
	}
	if values := gotHeader.Values("X-Forwarded-For"); len(values) != 0 {
		t.Errorf("upstream received X-Forwarded-For = %v, want none", values)
	}
}

func TestProxyForwardsForwardedHeaders(t *testing.T) {
	up := &upstreamRecorder{}
	upSrv := httptest.NewServer(up)
	t.Cleanup(upSrv.Close)

	gw := newGatewayServer(t, []string{upSrv.Listener.Addr().String()})

	want := http.Header{
		"Forwarded":         {"for=203.0.113.7;proto=https;by=203.0.113.1"},
		"X-Forwarded-For":   {"198.51.100.9", "198.51.100.10"},
		"X-Forwarded-Host":  {"edge.example.test"},
		"X-Forwarded-Proto": {"https"},
	}
	resp := doRequest(t, gw.URL, http.MethodGet, "/v1/models", "", want)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	hits, _, _, _, gotHeader, _ := up.snapshot()
	if hits != 1 {
		t.Fatalf("upstream hits = %d, want 1", hits)
	}
	for name, values := range want {
		got := gotHeader.Values(name)
		if len(got) != len(values) {
			t.Errorf("upstream %s = %v, want %v", name, got, values)
			continue
		}
		for i := range values {
			if got[i] != values[i] {
				t.Errorf("upstream %s[%d] = %q, want %q", name, i, got[i], values[i])
			}
		}
	}
}

func TestProxyPassthroughResponse(t *testing.T) {
	up := &upstreamRecorder{
		status:     http.StatusCreated,
		respBody:   `{"created":true}`,
		respHeader: http.Header{"X-Upstream": {"yes"}, "Content-Type": {"application/json"}},
	}
	upSrv := httptest.NewServer(up)
	t.Cleanup(upSrv.Close)

	gw := newGatewayServer(t, []string{upSrv.Listener.Addr().String()})

	resp := doRequest(t, gw.URL, http.MethodGet, "/v1/models", "", nil)
	if resp.StatusCode != http.StatusCreated {
		t.Errorf("status = %d, want 201", resp.StatusCode)
	}
	if got := resp.Header.Get("X-Upstream"); got != "yes" {
		t.Errorf("X-Upstream = %q, want yes", got)
	}
	if got := resp.Header.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	if string(raw) != `{"created":true}` {
		t.Errorf("response body = %q, want {\"created\":true}", raw)
	}
}

func TestProxySessionlessRequestIDFallback(t *testing.T) {
	first := &upstreamRecorder{}
	firstSrv := httptest.NewServer(first)
	t.Cleanup(firstSrv.Close)
	second := &upstreamRecorder{}
	secondSrv := httptest.NewServer(second)
	t.Cleanup(secondSrv.Close)

	firstAddr := firstSrv.Listener.Addr().String()
	secondAddr := secondSrv.Listener.Addr().String()
	addrs := []string{firstAddr, secondAddr}
	gw := newGatewayServer(t, addrs)

	idFirst := keyForNode(t, addrs, firstAddr)
	idSecond := keyForNode(t, addrs, secondAddr)

	doRequest(t, gw.URL, http.MethodGet, "/v1/models", "", http.Header{"X-Request-Id": {idFirst}})
	doRequest(t, gw.URL, http.MethodGet, "/v1/models", "", http.Header{"X-Request-Id": {idFirst}})
	doRequest(t, gw.URL, http.MethodGet, "/v1/models", "", http.Header{"X-Request-Id": {idSecond}})

	if got := first.hitCount(); got != 2 {
		t.Errorf("first upstream hits = %d, want 2", got)
	}
	if got := second.hitCount(); got != 1 {
		t.Errorf("second upstream hits = %d, want 1", got)
	}
}

func TestProxySessionlessRemoteAddrFallback(t *testing.T) {
	first := &upstreamRecorder{}
	firstSrv := httptest.NewServer(first)
	t.Cleanup(firstSrv.Close)
	second := &upstreamRecorder{}
	secondSrv := httptest.NewServer(second)
	t.Cleanup(secondSrv.Close)

	firstAddr := firstSrv.Listener.Addr().String()
	secondAddr := secondSrv.Listener.Addr().String()
	addrs := []string{firstAddr, secondAddr}
	handler := newGateway(t, addrs)

	remoteFor := func(want string) string {
		for i := 0; i < 100000; i++ {
			addr := fmt.Sprintf("192.0.2.1:%d", 20000+i)
			if route.Pick(addr, addrs) == want {
				return addr
			}
		}
		t.Fatalf("no remote address routes to %s", want)
		return ""
	}

	cases := []struct {
		remote string
		want   *upstreamRecorder
	}{
		{remoteFor(firstAddr), first},
		{remoteFor(secondAddr), second},
	}
	for _, tc := range cases {
		beforeFirst := first.hitCount()
		beforeSecond := second.hitCount()
		req := httptest.NewRequest(http.MethodGet, "http://gateway.test/v1/models", nil)
		req.RemoteAddr = tc.remote
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status for remote %s = %d, want 200", tc.remote, rec.Code)
		}
		if tc.want == first {
			if first.hitCount() != beforeFirst+1 || second.hitCount() != beforeSecond {
				t.Errorf("remote %s routed wrong: first %d->%d, second %d->%d",
					tc.remote, beforeFirst, first.hitCount(), beforeSecond, second.hitCount())
			}
		} else {
			if second.hitCount() != beforeSecond+1 || first.hitCount() != beforeFirst {
				t.Errorf("remote %s routed wrong: first %d->%d, second %d->%d",
					tc.remote, beforeFirst, first.hitCount(), beforeSecond, second.hitCount())
			}
		}
	}
}

func TestProxySessionDeterministicRoute(t *testing.T) {
	first := &upstreamRecorder{}
	firstSrv := httptest.NewServer(first)
	t.Cleanup(firstSrv.Close)
	second := &upstreamRecorder{}
	secondSrv := httptest.NewServer(second)
	t.Cleanup(secondSrv.Close)
	firstAddr := firstSrv.Listener.Addr().String()
	secondAddr := secondSrv.Listener.Addr().String()
	addrs := []string{firstAddr, secondAddr}

	gw := newGatewayServer(t, addrs)
	expected := route.Pick("s1", addrs)

	header := http.Header{"X-Session-ID": {"s1"}, "Content-Type": {"application/json"}}
	doRequest(t, gw.URL, http.MethodPost, "/v1/chat/completions", `{"model":"m"}`, header)
	doRequest(t, gw.URL, http.MethodPost, "/v1/chat/completions", `{"model":"m"}`, header)

	firstHits, secondHits := first.hitCount(), second.hitCount()
	wantFirst, wantSecond := 0, 0
	if expected == firstAddr {
		wantFirst = 2
	} else {
		wantSecond = 2
	}
	if firstHits != wantFirst || secondHits != wantSecond {
		t.Fatalf("upstream hits = %d, %d; want %d, %d (expected %s)", firstHits, secondHits, wantFirst, wantSecond, expected)
	}
}

func TestProxyReplicasAgreeOnSessionRoute(t *testing.T) {
	first := &upstreamRecorder{}
	firstSrv := httptest.NewServer(first)
	t.Cleanup(firstSrv.Close)
	second := &upstreamRecorder{}
	secondSrv := httptest.NewServer(second)
	t.Cleanup(secondSrv.Close)
	addrs := []string{firstSrv.Listener.Addr().String(), secondSrv.Listener.Addr().String()}

	gw1 := newGatewayServer(t, addrs)
	gw2 := newGatewayServer(t, addrs)

	for i := 0; i < 8; i++ {
		session := fmt.Sprintf("replica-session-%d", i)
		want := route.Pick(session, addrs)
		header := http.Header{"X-Session-ID": {session}}

		beforeFirst, beforeSecond := first.hitCount(), second.hitCount()
		doRequest(t, gw1.URL, http.MethodGet, "/v1/models", "", header)
		got1 := hitDelta(first, second, addrs[0], addrs[1], beforeFirst, beforeSecond)

		beforeFirst, beforeSecond = first.hitCount(), second.hitCount()
		doRequest(t, gw2.URL, http.MethodGet, "/v1/models", "", header)
		got2 := hitDelta(first, second, addrs[0], addrs[1], beforeFirst, beforeSecond)

		if got1 != want || got2 != want {
			t.Errorf("session %q: replica1 picked %q, replica2 picked %q, want %q", session, got1, got2, want)
		}
	}
}

// hitDelta 返回本次请求命中的节点地址；命中数不是恰好一个节点时返回空串。
func hitDelta(first, second *upstreamRecorder, firstAddr, secondAddr string, beforeFirst, beforeSecond int) string {
	dFirst := first.hitCount() - beforeFirst
	dSecond := second.hitCount() - beforeSecond
	switch {
	case dFirst == 1 && dSecond == 0:
		return firstAddr
	case dSecond == 1 && dFirst == 0:
		return secondAddr
	default:
		return ""
	}
}

// TestProxyRestartSelectsSameNode 验证重启后的新 handler 对同会话选择与旧 handler 相同，不依赖进程内计数。
func TestProxyRestartSelectsSameNode(t *testing.T) {
	first := &upstreamRecorder{}
	firstSrv := httptest.NewServer(first)
	t.Cleanup(firstSrv.Close)
	second := &upstreamRecorder{}
	secondSrv := httptest.NewServer(second)
	t.Cleanup(secondSrv.Close)
	firstAddr := firstSrv.Listener.Addr().String()
	secondAddr := secondSrv.Listener.Addr().String()
	addrs := []string{firstAddr, secondAddr}

	gw1 := newGatewayServer(t, addrs)
	doRequest(t, gw1.URL, http.MethodGet, "/v1/models", "", http.Header{"X-Request-Id": {"unrelated-request"}})
	header := http.Header{"X-Session-ID": {"s1"}}
	expected := route.Pick("s1", addrs)

	beforeFirst, beforeSecond := first.hitCount(), second.hitCount()
	doRequest(t, gw1.URL, http.MethodPost, "/v1/chat/completions", `{"model":"m"}`, header)
	got1 := hitDelta(first, second, firstAddr, secondAddr, beforeFirst, beforeSecond)

	// 丢弃旧 handler，新建 handler 模拟进程重启。
	gw2 := newGatewayServer(t, addrs)
	beforeFirst, beforeSecond = first.hitCount(), second.hitCount()
	doRequest(t, gw2.URL, http.MethodPost, "/v1/chat/completions", `{"model":"m"}`, header)
	got2 := hitDelta(first, second, firstAddr, secondAddr, beforeFirst, beforeSecond)

	if got1 != expected || got2 != expected {
		t.Errorf("session s1 picked %q before restart and %q after restart, want %q", got1, got2, expected)
	}
}

func TestProxyNoHealthyUpstream(t *testing.T) {
	gw := newGatewayServer(t, nil)

	resp := doRequest(t, gw.URL, http.MethodPost, "/v1/chat/completions", `{"model":"m"}`, nil)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", resp.StatusCode)
	}
	if got := resp.Header.Get("x-kvferry-gateway"); got != "unavailable" {
		t.Errorf("x-kvferry-gateway = %q, want unavailable", got)
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	if string(raw) != unavailableBody {
		t.Errorf("response body = %q, want %q", raw, unavailableBody)
	}
}

func TestProxyUpstreamConnectionRefused(t *testing.T) {
	closed := httptest.NewServer(http.NotFoundHandler())
	closedAddr := closed.Listener.Addr().String()
	closed.Close()

	logs := captureLogs(t)
	gw := newGatewayServer(t, []string{closedAddr})

	header := http.Header{"X-Request-Id": {"rid-502"}}
	resp := doRequest(t, gw.URL, http.MethodGet, "/v1/models", "", header)
	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("status = %d, want 502", resp.StatusCode)
	}
	if got := resp.Header.Get("x-kvferry-gateway"); got != "" {
		t.Errorf("x-kvferry-gateway = %q, want empty", got)
	}
	if entry := logs.String(); !strings.Contains(entry, `"level":"ERROR"`) ||
		!strings.Contains(entry, `"request_id":"rid-502"`) ||
		!strings.Contains(entry, `"error":"`) {
		t.Errorf("request failure log missing fields: %s", entry)
	}
}

func TestProxyBodyReadErrorReturns400(t *testing.T) {
	up := &upstreamRecorder{}
	upSrv := httptest.NewServer(up)
	t.Cleanup(upSrv.Close)

	logs := captureLogs(t)
	handler := newGateway(t, []string{upSrv.Listener.Addr().String()})

	req := &http.Request{
		Method:        http.MethodPost,
		URL:           mustParseURL(t, "http://gateway.test/v1/chat/completions"),
		Header:        http.Header{},
		Body:          io.NopCloser(failingBody{}),
		ContentLength: 16,
	}
	req.Header.Set("X-Request-Id", "rid-400")

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	res := rec.Result()

	if res.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", res.StatusCode)
	}
	if got := res.Header.Get("x-kvferry-gateway"); got != "" {
		t.Errorf("x-kvferry-gateway = %q, want empty", got)
	}
	hits, _, _, _, _, _ := up.snapshot()
	if hits != 0 {
		t.Errorf("upstream hits = %d, want 0 for rejected request", hits)
	}
	if entry := logs.String(); !strings.Contains(entry, `"level":"ERROR"`) ||
		!strings.Contains(entry, `"request_id":"rid-400"`) ||
		!strings.Contains(entry, `"error":"`) {
		t.Errorf("400 log missing fields: %s", entry)
	}
}

// TestProxyOverridesAuthorizationWithEngineKey 验证网关用 engine key 覆盖入站
// Authorization，客户端 token 不落到上游（D314）。
func TestProxyOverridesAuthorizationWithEngineKey(t *testing.T) {
	up := &upstreamRecorder{respBody: `{"ok":true}`}
	upSrv := httptest.NewServer(up)
	t.Cleanup(upSrv.Close)

	cfg := config.Config{Upstreams: []string{strings.TrimPrefix(upSrv.URL, "http://")}}
	probes := probe.NewManager(cfg, probe.Callbacks{})
	events := drill.NewBuffer(16)
	gw := httptest.NewServer(New(cfg, "engine-key", probes, events, telemetry.NewMetrics(1)))
	t.Cleanup(gw.Close)

	header := http.Header{"Authorization": {"Bearer client-token"}}
	resp := doRequest(t, gw.URL, http.MethodGet, "/v1/models", "", header)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	_, _, _, _, gotHeader, _ := up.snapshot()
	if got := gotHeader.Get("Authorization"); got != "Bearer engine-key" {
		t.Errorf("upstream Authorization = %q, want Bearer engine-key", got)
	}
}
