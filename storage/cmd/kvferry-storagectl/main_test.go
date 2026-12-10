package main

import (
	"bytes"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// adminStub 记录请求并按路径回固定 JSON（D276）。
type adminStub struct {
	method string
	path   string
	query  string
	auth   string
	body   string
	status int
}

func (a *adminStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.method = r.Method
	a.path = r.URL.Path
	a.query = r.URL.RawQuery
	a.auth = r.Header.Get("Authorization")
	if a.status != 0 {
		w.WriteHeader(a.status)
		_, _ = w.Write([]byte("boom"))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(a.body))
}

func newStubServer(t *testing.T, stub *adminStub) string {
	t.Helper()
	srv := httptest.NewServer(stub)
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://")
}

// TestRequestTLSWithCA 覆盖 --ca 分支（D283）：用 CA 校验证书后走 HTTPS。
func TestRequestTLSWithCA(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	}))
	t.Cleanup(srv.Close)

	caPath := filepath.Join(t.TempDir(), "ca.crt")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caPath, certPEM, 0o600); err != nil {
		t.Fatalf("write ca: %v", err)
	}
	addr := strings.TrimPrefix(srv.URL, "https://")
	var stdout, stderr bytes.Buffer
	if code := request(http.MethodGet, addr, "", caPath, "/admin/stats", &stdout, &stderr); code != 0 {
		t.Fatalf("request = %d, stderr = %s", code, stderr.String())
	}
	if stdout.String() != "ok\n" {
		t.Errorf("stdout = %q, want ok", stdout.String())
	}
}

// TestRunList 覆盖 list 子命令成功路径（D276）：前缀、条数与令牌进请求，JSON
// 响应原样写 stdout。
func TestRunList(t *testing.T) {
	stub := &adminStub{body: `{"blocks":[{"block_hash":"aa01","segment_seq":0,"block_bytes":64}],"count":1}` + "\n"}
	addr := newStubServer(t, stub)
	var stdout, stderr bytes.Buffer

	code := run([]string{"list", "--addr", addr, "--token", "secret", "--prefix", "aa", "--limit", "5"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if stub.method != http.MethodGet || stub.path != "/admin/blocks" {
		t.Errorf("request = %s %s, want GET /admin/blocks", stub.method, stub.path)
	}
	if !strings.Contains(stub.query, "prefix=aa") || !strings.Contains(stub.query, "limit=5") {
		t.Errorf("query = %s, want prefix and limit", stub.query)
	}
	if stub.auth != "Bearer secret" {
		t.Errorf("authorization = %q, want Bearer secret", stub.auth)
	}
	if !strings.Contains(stdout.String(), "\"block_hash\":\"aa01\"") {
		t.Errorf("stdout = %q, want block payload", stdout.String())
	}
}

// TestRunDelete 覆盖 delete 子命令成功路径（D276）：块哈希进路径。
func TestRunDelete(t *testing.T) {
	stub := &adminStub{body: `{"deleted":true,"segment_seq":2}` + "\n"}
	addr := newStubServer(t, stub)
	var stdout, stderr bytes.Buffer

	code := run([]string{"delete", "--addr", addr, "--block", "aa01"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if stub.method != http.MethodDelete || stub.path != "/admin/blocks/aa01" {
		t.Errorf("request = %s %s, want DELETE /admin/blocks/aa01", stub.method, stub.path)
	}
	if !strings.Contains(stdout.String(), "\"deleted\":true") {
		t.Errorf("stdout = %q, want deleted true", stdout.String())
	}
}

// TestRunStats 覆盖 stats 子命令成功路径（D276）。
func TestRunStats(t *testing.T) {
	stub := &adminStub{body: `{"capacity_bytes":1024,"used_segments":0,"total_segments":4,"registered_blocks":0,"high_water":0}` + "\n"}
	addr := newStubServer(t, stub)
	var stdout, stderr bytes.Buffer

	code := run([]string{"stats", "--addr", addr}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if stub.method != http.MethodGet || stub.path != "/admin/stats" {
		t.Errorf("request = %s %s, want GET /admin/stats", stub.method, stub.path)
	}
	if !strings.Contains(stdout.String(), "\"capacity_bytes\":1024") {
		t.Errorf("stdout = %q, want stats payload", stdout.String())
	}
}

// TestRunVerify 覆盖 verify 子命令成功路径（D276）：块哈希进查询参数。
func TestRunVerify(t *testing.T) {
	stub := &adminStub{body: `{"block_hash":"aa01","status":"ok"}` + "\n"}
	addr := newStubServer(t, stub)
	var stdout, stderr bytes.Buffer

	code := run([]string{"verify", "--addr", addr, "--block", "aa01"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if stub.method != http.MethodGet || stub.path != "/admin/verify" {
		t.Errorf("request = %s %s, want GET /admin/verify", stub.method, stub.path)
	}
	if !strings.Contains(stub.query, "block_hash=aa01") {
		t.Errorf("query = %s, want block_hash=aa01", stub.query)
	}
	if !strings.Contains(stdout.String(), "\"status\":\"ok\"") {
		t.Errorf("stdout = %q, want ok status", stdout.String())
	}
}

// TestRunHTTPErrorExitsOne 覆盖远端 500 退出码 1（D276）。
func TestRunHTTPErrorExitsOne(t *testing.T) {
	stub := &adminStub{status: http.StatusInternalServerError}
	addr := newStubServer(t, stub)
	var stdout, stderr bytes.Buffer

	if code := run([]string{"stats", "--addr", addr}, &stdout, &stderr); code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "http 500") {
		t.Errorf("stderr = %q, want http 500", stderr.String())
	}
}

// TestRunMissingBlockExitsTwo 覆盖缺 --block 参数退出码 2（D276）。
func TestRunMissingBlockExitsTwo(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"delete", "--addr", "127.0.0.1:9102"}, &stdout, &stderr); code != 2 {
		t.Errorf("delete without block exit = %d, want 2", code)
	}
	if code := run([]string{"verify", "--addr", "127.0.0.1:9102"}, &stdout, &stderr); code != 2 {
		t.Errorf("verify without block exit = %d, want 2", code)
	}
	if code := run([]string{"bogus"}, &stdout, &stderr); code != 2 {
		t.Errorf("unknown subcommand exit = %d, want 2", code)
	}
}
