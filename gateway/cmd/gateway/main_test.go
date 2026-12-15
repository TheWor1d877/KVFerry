package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/internal/config"
	"github.com/TheWor1d877/KVFerry/internal/drill"
	"github.com/TheWor1d877/KVFerry/internal/probe"
	"github.com/TheWor1d877/KVFerry/internal/telemetry"
)

const mainTestTwoUpstreams = `
listen: 127.0.0.1:9000
upstreams:
  - 127.0.0.1:8001
  - 127.0.0.1:8002
drill:
  events_path: /var/lib/kvferry/drill-events.jsonl
auth:
  token_file: /etc/kvferry/auth/token
engine:
  api_key_file: /etc/kvferry/engine/api-key
`

func writeMainConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "gateway.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func TestLoadConfigRequiresConfigFlag(t *testing.T) {
	for _, args := range [][]string{nil, {"--set", "listen=127.0.0.1:19000"}} {
		if _, _, err := loadConfig(args); err == nil || !strings.Contains(err.Error(), "--config is required") {
			t.Fatalf("loadConfig(%v) err = %v, want --config is required", args, err)
		}
	}
}

func TestLoadConfigRejectsBadYAML(t *testing.T) {
	path := writeMainConfig(t, "upstreams: [\n")
	if _, _, err := loadConfig([]string{"--config", path}); err == nil {
		t.Fatal("loadConfig succeeded on invalid YAML, want error")
	}
}

func TestLoadConfigRejectsMissingUpstreams(t *testing.T) {
	path := writeMainConfig(t, "listen: 127.0.0.1:9000\n")
	if _, _, err := loadConfig([]string{"--config", path}); err == nil {
		t.Fatal("loadConfig succeeded without upstreams, want error")
	}
}

func TestLoadConfigSetOverrides(t *testing.T) {
	path := writeMainConfig(t, mainTestTwoUpstreams)
	cfg, _, err := loadConfig([]string{
		"--config", path,
		"--set", "listen=127.0.0.1:18080",
		"--set", "probe.interval=250ms",
	})
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	if cfg.Listen != "127.0.0.1:18080" {
		t.Errorf("Listen = %q, want 127.0.0.1:18080", cfg.Listen)
	}
	if cfg.ProbeInterval != 250*time.Millisecond {
		t.Errorf("ProbeInterval = %v, want 250ms", cfg.ProbeInterval)
	}
	if len(cfg.Upstreams) != 2 {
		t.Errorf("Upstreams = %v, want the two file entries", cfg.Upstreams)
	}
}

func TestLoadConfigSetUpstreamsCommaList(t *testing.T) {
	path := writeMainConfig(t, mainTestTwoUpstreams)
	cfg, _, err := loadConfig([]string{"--config", path, "--set", "upstreams=10.0.0.1:8001, 10.0.0.2:8002"})
	if err != nil {
		t.Fatalf("loadConfig: %v", err)
	}
	want := []string{"10.0.0.1:8001", "10.0.0.2:8002"}
	if len(cfg.Upstreams) != len(want) {
		t.Fatalf("Upstreams = %v, want %v", cfg.Upstreams, want)
	}
	for i := range want {
		if cfg.Upstreams[i] != want[i] {
			t.Errorf("Upstreams[%d] = %q, want %q", i, cfg.Upstreams[i], want[i])
		}
	}
}

func TestLoadConfigRejectsUnknownSetKey(t *testing.T) {
	path := writeMainConfig(t, mainTestTwoUpstreams)
	if _, _, err := loadConfig([]string{"--config", path, "--set", "probe.retries=2"}); err == nil {
		t.Fatal("loadConfig succeeded on unknown override key, want error")
	}
}

// captureRunStderr 把 os.Stderr 换成管道，返回读取函数；读取函数关闭写端后取回全部输出。
func captureRunStderr(t *testing.T) func() string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	previous := os.Stderr
	os.Stderr = w
	t.Cleanup(func() {
		os.Stderr = previous
		_ = w.Close()
		_ = r.Close()
	})

	var once sync.Once
	var output string
	return func() string {
		once.Do(func() {
			_ = w.Close()
			raw, _ := io.ReadAll(r)
			_ = r.Close()
			output = string(raw)
		})
		return output
	}
}

// TestRunConfigErrorsExitCode1 验证缺 --config 与配置加载失败都在进入监听之前以退出码 1 结束。
func TestRunConfigErrorsExitCode1(t *testing.T) {
	badYAML := writeMainConfig(t, "upstreams: [\n")
	missing := filepath.Join(t.TempDir(), "absent.yaml")

	cases := []struct {
		name string
		args []string
	}{
		{"missing config flag", nil},
		{"bad yaml", []string{"--config", badYAML}},
		{"missing config file", []string{"--config", missing}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			read := captureRunStderr(t)
			if code := run(tc.args); code != 1 {
				t.Fatalf("run(%v) = %d, want 1", tc.args, code)
			}
			if out := read(); strings.TrimSpace(out) == "" {
				t.Errorf("stderr empty, want diagnostic for %v", tc.args)
			}
		})
	}
}

// TestRunUnknownFlagExitCode2 验证非法 flag 沿用 flag 包语义：stderr 有错误与 usage，退出码 2。
func TestRunUnknownFlagExitCode2(t *testing.T) {
	read := captureRunStderr(t)
	if code := run([]string{"--bad"}); code != 2 {
		t.Fatalf("run(--bad) = %d, want 2", code)
	}
	out := read()
	if !strings.Contains(out, "flag provided but not defined") {
		t.Errorf("stderr = %q, want flag parse error", out)
	}
	if !strings.Contains(out, "Usage of gateway") {
		t.Errorf("stderr = %q, want usage text", out)
	}
}

func newTestMux(t *testing.T) http.Handler {
	t.Helper()
	return newTestMuxWithMetrics(t, telemetry.NewMetrics(1))
}

func newTestMuxWithMetrics(t *testing.T, metrics *telemetry.Metrics) http.Handler {
	t.Helper()
	cfg := config.Config{Upstreams: []string{"127.0.0.1:1"}, ProbeTimeout: time.Second}
	return newMux(
		"entry-token",
		"engine-key",
		cfg,
		[]config.Entry{{Key: "listen", Value: ":9000", Layer: "L0", Source: "代码缺省"}},
		probe.NewManager(cfg, probe.Callbacks{}),
		drill.NewBuffer(8),
		metrics,
	)
}

func serveMux(t *testing.T, handler http.Handler, method, path, auth string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

// TestMuxHealthExemptFromBearer 验证 /health 不要求 token（D314）。
func TestMuxHealthExemptFromBearer(t *testing.T) {
	handler := newTestMux(t)
	if rec := serveMux(t, handler, http.MethodGet, "/health", ""); rec.Code != http.StatusOK {
		t.Fatalf("/health without token = %d, want 200", rec.Code)
	}
}

// TestMuxMetricsExemptFromBearer 验证 /metrics 与 /health 同端口且不要求 token，
// 输出三族指标（D20、D21）。
func TestMuxMetricsExemptFromBearer(t *testing.T) {
	metrics := telemetry.NewMetrics(2)
	metrics.Remove("127.0.0.1:8001")
	metrics.Reroute(telemetry.RerouteOK)
	handler := newTestMuxWithMetrics(t, metrics)

	rec := serveMux(t, handler, http.MethodGet, "/metrics", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics without token = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"# TYPE kferry_gateway_remove_total counter",
		"# TYPE kferry_gateway_reroute_total counter",
		"# TYPE kferry_gateway_healthy_upstreams gauge",
		`kferry_gateway_remove_total{module="gateway",node="127.0.0.1:8001"} 1`,
		`kferry_gateway_reroute_total{module="gateway",result="ok"} 1`,
		`kferry_gateway_healthy_upstreams{module="gateway"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics body missing %q:\n%s", want, body)
		}
	}
}

// TestProbeCallbacksRecordMetricsAndEvents 验证探针摘除与恢复同时更新指标与事件。
func TestProbeCallbacksRecordMetricsAndEvents(t *testing.T) {
	metrics := telemetry.NewMetrics(2)
	events := drill.NewBuffer(8)
	cb := probeCallbacks(metrics, events)

	cb.OnRemove("127.0.0.1:8001")
	var buf strings.Builder
	if err := metrics.WritePrometheus(&buf); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	for _, want := range []string{
		`kferry_gateway_remove_total{module="gateway",node="127.0.0.1:8001"} 1`,
		`kferry_gateway_healthy_upstreams{module="gateway"} 1`,
	} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("metrics after remove missing %q:\n%s", want, buf.String())
		}
	}
	removed := events.Snapshot()
	if len(removed) != 1 || removed[0].Action != drill.ActionRemove || removed[0].Node != "127.0.0.1:8001" {
		t.Errorf("remove events = %+v, want one remove for 127.0.0.1:8001", removed)
	}

	cb.OnRecover("127.0.0.1:8001")
	buf.Reset()
	if err := metrics.WritePrometheus(&buf); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	if want := `kferry_gateway_healthy_upstreams{module="gateway"} 2`; !strings.Contains(buf.String(), want) {
		t.Errorf("metrics after recover missing %q:\n%s", want, buf.String())
	}
	recovered := events.Snapshot()
	if len(recovered) != 1 || recovered[0].Action != drill.ActionRecover || recovered[0].Node != "127.0.0.1:8001" {
		t.Errorf("recover events = %+v, want one recover for 127.0.0.1:8001", recovered)
	}
}

// TestMuxProtectedRoutesRequireBearer 验证代理入口与管理端点无 token 回 401，
// 正确 token 放行（D314）。
func TestMuxProtectedRoutesRequireBearer(t *testing.T) {
	handler := newTestMux(t)
	for _, path := range []string{"/admin/config", "/drill-events", "/v1/models"} {
		if rec := serveMux(t, handler, http.MethodGet, path, ""); rec.Code != http.StatusUnauthorized {
			t.Errorf("%s without token = %d, want 401", path, rec.Code)
		}
		if rec := serveMux(t, handler, http.MethodGet, path, "Bearer wrong"); rec.Code != http.StatusUnauthorized {
			t.Errorf("%s with wrong token = %d, want 401", path, rec.Code)
		}
	}
	if rec := serveMux(t, handler, http.MethodGet, "/admin/config", "Bearer entry-token"); rec.Code != http.StatusOK {
		t.Fatalf("/admin/config with token = %d, want 200", rec.Code)
	}
}

// TestRunMissingTokenFileExitCode1 验证 token 文件缺失或为空时启动失败（D314）。
func TestRunMissingTokenFileExitCode1(t *testing.T) {
	dir := t.TempDir()
	empty := filepath.Join(dir, "empty-token")
	if err := os.WriteFile(empty, []byte(" \n"), 0o600); err != nil {
		t.Fatalf("write empty token: %v", err)
	}
	engineKey := filepath.Join(dir, "api-key")
	if err := os.WriteFile(engineKey, []byte("engine-key\n"), 0o600); err != nil {
		t.Fatalf("write engine key: %v", err)
	}
	missing := filepath.Join(dir, "absent-token")

	for _, tokenPath := range []string{missing, empty} {
		body := "listen: 127.0.0.1:1\nupstreams:\n  - 127.0.0.1:8001\ndrill:\n  events_path: " + filepath.Join(dir, "events.jsonl") + "\nauth:\n  token_file: " + tokenPath + "\nengine:\n  api_key_file: " + engineKey + "\n"
		read := captureRunStderr(t)
		if code := run([]string{"--config", writeMainConfig(t, body)}); code != 1 {
			t.Fatalf("run with token file %s = %d, want 1", tokenPath, code)
		}
		if out := read(); !strings.Contains(out, "auth.token_file") {
			t.Errorf("stderr = %q, want auth.token_file diagnostic", out)
		}
	}
}
