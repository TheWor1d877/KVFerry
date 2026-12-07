package main

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"

	"testing"
)

func get(t *testing.T, url string) *http.Response {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func body(t *testing.T, resp *http.Response) string {
	t.Helper()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return string(raw)
}

// D195：GET /health 返回 200。
func TestHealthEndpointReturns200(t *testing.T) {
	srv := httptest.NewServer(newServeMux())
	defer srv.Close()

	resp := get(t, srv.URL+"/health")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /health status = %d, want 200", resp.StatusCode)
	}
}

// D196：任意路径与方法返回 200，响应体为固定 JSON 对象。
func TestAnswerSurfaceFixedBody(t *testing.T) {
	srv := httptest.NewServer(newServeMux())
	defer srv.Close()

	cases := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/v1/completions"},
		{http.MethodPost, "/v1/chat/completions"},
		{http.MethodPut, "/anything/else"},
		{http.MethodDelete, "/"},
		// 非 GET 的 /health 落应答面（D196 任意路径与方法），健康端点只承诺 GET。
		{http.MethodPost, "/health"},
	}
	for _, c := range cases {
		req, err := http.NewRequest(c.method, srv.URL+c.path, nil)
		if err != nil {
			t.Fatalf("build %s %s: %v", c.method, c.path, err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", c.method, c.path, err)
		}
		got := body(t, resp)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("%s %s status = %d, want 200", c.method, c.path, resp.StatusCode)
		}
		if got != `{"mock": true}` {
			t.Errorf("%s %s body = %q, want fixed JSON", c.method, c.path, got)
		}
	}
}

// D196：请求携带 X-Request-Id 时响应头回显同值，未携带时不加该头。
func TestAnswerSurfaceRequestIdEcho(t *testing.T) {
	srv := httptest.NewServer(newServeMux())
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/completions", nil)
	req.Header.Set("X-Request-Id", "req-42")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST with id: %v", err)
	}
	if got := resp.Header.Get("X-Request-Id"); got != "req-42" {
		t.Errorf("X-Request-Id = %q, want echo req-42", got)
	}
	_ = resp.Body.Close()

	resp = get(t, srv.URL+"/v1/completions")
	if got := resp.Header.Get("X-Request-Id"); got != "" {
		t.Errorf("X-Request-Id = %q, want absent when request has none", got)
	}
	_ = resp.Body.Close()
}

// D195：统一监听地址是 :8080。
func TestListenAddrIs8080(t *testing.T) {
	if listenAddr != ":8080" {
		t.Fatalf("listenAddr = %q, want :8080", listenAddr)
	}
}

// D198：可解析的副本配置通过校验。
func TestLoadReplicaConfigAcceptsValidYAML(t *testing.T) {
	path := writeTemp(t, "kv_pool_gib: 16\nblock_bytes: 1048576\ntransfer_path: tcp\n")
	if err := loadReplicaConfig(path); err != nil {
		t.Fatalf("loadReplicaConfig valid yaml: %v", err)
	}
}

// D198：YAML 不可解析时报错，mock 进程不启动。
func TestLoadReplicaConfigRejectsInvalidYAML(t *testing.T) {
	path := writeTemp(t, "kv_pool_gib: [unclosed\n")
	if err := loadReplicaConfig(path); err == nil {
		t.Fatal("loadReplicaConfig invalid yaml: want error")
	}
}

// 配置文件不存在时报错，错误带读取上下文。
func TestLoadReplicaConfigMissingFile(t *testing.T) {
	if err := loadReplicaConfig(filepath.Join(t.TempDir(), "nope.yaml")); err == nil {
		t.Fatal("loadReplicaConfig missing file: want error")
	}
}

// 缺 --config 时 parseArgs 报 errMissingConfig，进程以退出码 1 结束。
func TestParseArgsMissingConfig(t *testing.T) {
	_, err := parseArgs([]string{})
	if !errors.Is(err, errMissingConfig) {
		t.Fatalf("parseArgs no flags: err = %v, want errMissingConfig", err)
	}
}

// --config 传入路径时 parseArgs 返回该路径。
func TestParseArgsReturnsConfigPath(t *testing.T) {
	got, err := parseArgs([]string{"--config", "/etc/kvferry/config.yaml"})
	if err != nil {
		t.Fatalf("parseArgs: %v", err)
	}
	if got != "/etc/kvferry/config.yaml" {
		t.Fatalf("parseArgs path = %q", got)
	}
}

// 未知 flag 归入 errFlagParse，run 据此返回 2。
func TestParseArgsUnknownFlag(t *testing.T) {
	if code := run([]string{"--unknown"}); code != 2 {
		t.Fatalf("run unknown flag exit = %d, want 2", code)
	}
}

// loadReplicaConfig 失败时 run 以退出码 1 结束。
func TestRunBadConfigExitCode(t *testing.T) {
	path := writeTemp(t, "kv_pool_gib: [unclosed\n")
	if code := run([]string{"--config", path}); code != 1 {
		t.Fatalf("run bad config exit = %d, want 1", code)
	}
}

func writeTemp(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	return path
}
