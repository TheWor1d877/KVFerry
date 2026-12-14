package main

import (
	"bytes"
	"encoding/json"
	"encoding/pem"
	"io"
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

	requests    []stubRequest
	contentType string
	reqBody     []byte
}

// stubRequest 是 stub 收到的一次请求快照（M4）。
type stubRequest struct {
	method      string
	path        string
	query       string
	contentType string
	body        []byte
}

func (a *adminStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.method = r.Method
	a.path = r.URL.Path
	a.query = r.URL.RawQuery
	a.auth = r.Header.Get("Authorization")
	body, _ := io.ReadAll(r.Body)
	a.reqBody = body
	a.contentType = r.Header.Get("Content-Type")
	a.requests = append(a.requests, stubRequest{
		method:      r.Method,
		path:        r.URL.Path,
		query:       r.URL.RawQuery,
		contentType: r.Header.Get("Content-Type"),
		body:        body,
	})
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

// testKey 拼出三段键规范形态（D312）：布局固定 16 位、分片全零、哈希取重复字符。
func testKey(hashChar string) string {
	return "0123456789abcdef-0.0.0-" + strings.Repeat(hashChar, 64)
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

// TestRunList 覆盖 list 子命令成功路径（D276）：前缀、条数、布局与分片过滤进
// 请求，JSON 响应原样写 stdout；分片号为零时不写查询参数（D312）。
func TestRunList(t *testing.T) {
	stub := &adminStub{body: `{"blocks":[{"block_key":"0123456789abcdef-0.0.1-aa01","segment_seq":0,"block_bytes":64}],"count":1}` + "\n"}
	addr := newStubServer(t, stub)
	var stdout, stderr bytes.Buffer
	prefix := "0123456789abcdef-0.0.0-"

	code := run([]string{"list", "--addr", addr, "--token", "secret", "--prefix", prefix, "--limit", "5",
		"--layout-id", "0123456789abcdef", "--pp-rank", "0", "--tp-rank", "1"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if stub.method != http.MethodGet || stub.path != "/admin/blocks" {
		t.Errorf("request = %s %s, want GET /admin/blocks", stub.method, stub.path)
	}
	for _, want := range []string{"prefix=" + prefix, "limit=5", "layout_id=0123456789abcdef", "tp_rank=1"} {
		if !strings.Contains(stub.query, want) {
			t.Errorf("query = %s, want %s", stub.query, want)
		}
	}
	if strings.Contains(stub.query, "pp_rank=") || strings.Contains(stub.query, "dcp_rank=") {
		t.Errorf("query = %s, zero ranks should be omitted", stub.query)
	}
	if stub.auth != "Bearer secret" {
		t.Errorf("authorization = %q, want Bearer secret", stub.auth)
	}
	if !strings.Contains(stdout.String(), "\"block_key\":\"0123456789abcdef-0.0.1-aa01\"") {
		t.Errorf("stdout = %q, want block payload", stdout.String())
	}
}

// TestRunDelete 覆盖 delete 子命令成功路径（D276）：三段键进路径。
func TestRunDelete(t *testing.T) {
	stub := &adminStub{body: `{"deleted":true,"segment_seq":2}` + "\n"}
	addr := newStubServer(t, stub)
	var stdout, stderr bytes.Buffer
	key := testKey("a")

	code := run([]string{"delete", "--addr", addr, "--block", key}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if stub.method != http.MethodDelete || stub.path != "/admin/blocks/"+key {
		t.Errorf("request = %s %s, want DELETE /admin/blocks/%s", stub.method, stub.path, key)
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

// TestRunVerify 覆盖 verify 子命令成功路径（D276）：三段键进 block_key 查询参数（D312）。
func TestRunVerify(t *testing.T) {
	stub := &adminStub{body: `{"block_key":"0123456789abcdef-0.0.0-aa01","status":"ok"}` + "\n"}
	addr := newStubServer(t, stub)
	var stdout, stderr bytes.Buffer
	key := testKey("a")

	code := run([]string{"verify", "--addr", addr, "--block", key}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if stub.method != http.MethodGet || stub.path != "/admin/verify" {
		t.Errorf("request = %s %s, want GET /admin/verify", stub.method, stub.path)
	}
	if !strings.Contains(stub.query, "block_key="+key) {
		t.Errorf("query = %s, want block_key=%s", stub.query, key)
	}
	if strings.Contains(stub.query, "block_hash=") {
		t.Errorf("query = %s, block_hash must not be sent", stub.query)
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

// TestRunGet 覆盖 get 子命令（M4）：GET /admin/blocks/{hash}/bytes 的原始字节
// 写到 --out 文件。
func TestRunGet(t *testing.T) {
	stub := &adminStub{body: "raw-bytes"}
	addr := newStubServer(t, stub)
	out := filepath.Join(t.TempDir(), "block.bin")
	var stdout, stderr bytes.Buffer

	key := testKey("a")
	code := run([]string{"get", "--addr", addr, "--hash", key, "--out", out}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if stub.method != http.MethodGet || stub.path != "/admin/blocks/"+key+"/bytes" {
		t.Errorf("request = %s %s, want GET /admin/blocks/%s/bytes", stub.method, stub.path, key)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read out: %v", err)
	}
	if string(data) != "raw-bytes" {
		t.Errorf("out = %q, want raw-bytes", data)
	}
	if !strings.Contains(stdout.String(), "\"bytes\":9") {
		t.Errorf("stdout = %q, want byte count", stdout.String())
	}
}

// TestRunPut 覆盖 put 子命令（M4）：文件字节作为 PUT 请求体，Content-Type 为
// application/octet-stream。
func TestRunPut(t *testing.T) {
	stub := &adminStub{body: `{"block_key":"0123456789abcdef-0.0.0-aa01","segment_seq":0,"block_bytes":4}` + "\n"}
	addr := newStubServer(t, stub)
	file := filepath.Join(t.TempDir(), "block.bin")
	if err := os.WriteFile(file, []byte("data"), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}
	var stdout, stderr bytes.Buffer

	key := testKey("a")
	code := run([]string{"put", "--addr", addr, "--hash", key, "--file", file}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if stub.method != http.MethodPut || stub.path != "/admin/blocks/"+key {
		t.Errorf("request = %s %s, want PUT /admin/blocks/%s", stub.method, stub.path, key)
	}
	if stub.contentType != "application/octet-stream" {
		t.Errorf("content type = %q, want application/octet-stream", stub.contentType)
	}
	if string(stub.reqBody) != "data" {
		t.Errorf("request body = %q, want data", stub.reqBody)
	}
	if !strings.Contains(stdout.String(), "\"block_key\":\"0123456789abcdef-0.0.0-aa01\"") {
		t.Errorf("stdout = %q, want put payload", stdout.String())
	}
}

// TestRunCopy 覆盖 copy 子命令（M4）：先从源读原始字节，再按同一哈希写到目标。
func TestRunCopy(t *testing.T) {
	src := &adminStub{body: "payload"}
	dst := &adminStub{body: `{"block_hash":"aa01"}` + "\n"}
	srcAddr := newStubServer(t, src)
	dstAddr := newStubServer(t, dst)
	var stdout, stderr bytes.Buffer

	key := testKey("a")
	code := run([]string{"copy", "--hash", key, "--from", srcAddr, "--to", dstAddr}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if src.method != http.MethodGet || src.path != "/admin/blocks/"+key+"/bytes" {
		t.Errorf("source request = %s %s, want GET bytes", src.method, src.path)
	}
	if dst.method != http.MethodPut || dst.path != "/admin/blocks/"+key {
		t.Errorf("target request = %s %s, want PUT block", dst.method, dst.path)
	}
	if string(dst.reqBody) != "payload" {
		t.Errorf("target body = %q, want payload", dst.reqBody)
	}
}

// TestRunSinkMultiple 覆盖 sink 子命令（M4）：每个 --hash 发一次 POST
// /admin/sink?block_key=（D312）。
func TestRunSinkMultiple(t *testing.T) {
	stub := &adminStub{body: `{"block_key":"0123456789abcdef-0.0.0-aa01","result":"accepted"}` + "\n"}
	addr := newStubServer(t, stub)
	var stdout, stderr bytes.Buffer
	keys := []string{testKey("a"), testKey("b")}

	code := run([]string{"sink", "--addr", addr, "--hash", keys[0], "--hash", keys[1]}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if len(stub.requests) != 2 {
		t.Fatalf("requests = %d, want 2", len(stub.requests))
	}
	for i, want := range keys {
		req := stub.requests[i]
		if req.method != http.MethodPost || req.path != "/admin/sink" {
			t.Errorf("request %d = %s %s, want POST /admin/sink", i, req.method, req.path)
		}
		if !strings.Contains(req.query, "block_key="+want) {
			t.Errorf("request %d query = %s, want block_key=%s", i, req.query, want)
		}
		if strings.Contains(req.query, "block_hash=") {
			t.Errorf("request %d query = %s, block_hash must not be sent", i, req.query)
		}
	}
}

// TestRunKeyParamContract 对照服务端只读 block_key 的口径（D312）：sink、verify、
// where 三条路径在缺少 block_key 或带 block_hash 时服务端回 400，用例必须全部成功。
func TestRunKeyParamContract(t *testing.T) {
	key := testKey("a")
	strict := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/admin/ring":
			_, _ = w.Write([]byte(`{"role":"local"}` + "\n"))
			return
		case "/admin/sink", "/admin/verify":
			q := r.URL.Query()
			if q.Get("block_key") != key || q.Get("block_hash") != "" {
				http.Error(w, "only block_key accepted", http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{"block_key":"` + key + `","status":"ok"}` + "\n"))
			return
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(strict.Close)
	addr := strings.TrimPrefix(strict.URL, "http://")

	var stdout, stderr bytes.Buffer
	if code := run([]string{"sink", "--addr", addr, "--hash", key}, &stdout, &stderr); code != 0 {
		t.Errorf("sink exit = %d, stderr = %s", code, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"verify", "--addr", addr, "--block", key}, &stdout, &stderr); code != 0 {
		t.Errorf("verify exit = %d, stderr = %s", code, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := run([]string{"where", "--hash", key, "--addr", addr}, &stdout, &stderr); code != 0 {
		t.Errorf("where exit = %d, stderr = %s", code, stderr.String())
	}
}

// TestRunDeleteMultiple 覆盖 delete 子命令的多哈希与 --hash-file（M4）：重复
// --hash、位置参数与文件行都各发一次 DELETE。
func TestRunDeleteMultiple(t *testing.T) {
	stub := &adminStub{body: `{"deleted":true,"segment_seq":1}` + "\n"}
	addr := newStubServer(t, stub)
	hashFile := filepath.Join(t.TempDir(), "hashes.txt")
	keyFileA, keyFileB := testKey("c"), testKey("d")
	if err := os.WriteFile(hashFile, []byte(keyFileA+"\n\n"+keyFileB+"\n"), 0o644); err != nil {
		t.Fatalf("write hash file: %v", err)
	}
	var stdout, stderr bytes.Buffer
	keys := []string{testKey("a"), testKey("b"), testKey("e")}

	code := run([]string{"delete", "--addr", addr, "--hash", keys[0], "--hash", keys[1], "--hash-file", hashFile, keys[2]}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	want := []string{
		"/admin/blocks/" + keys[0],
		"/admin/blocks/" + keys[1],
		"/admin/blocks/" + keys[2],
		"/admin/blocks/" + keyFileA,
		"/admin/blocks/" + keyFileB,
	}
	if len(stub.requests) != len(want) {
		t.Fatalf("requests = %d, want %d", len(stub.requests), len(want))
	}
	for i, path := range want {
		req := stub.requests[i]
		if req.method != http.MethodDelete || req.path != path {
			t.Errorf("request %d = %s %s, want DELETE %s", i, req.method, req.path, path)
		}
	}
}

// TestRunWhere 覆盖 where 子命令（M4）：逐节点查角色与块状态，校验走 block_key（D312）。
func TestRunWhere(t *testing.T) {
	key := testKey("a")
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/admin/ring":
			_, _ = w.Write([]byte(`{"role":"remote","members":["n1","n2"],"replication_factor":2,"min_ack":1,"remote_entry_count":0}` + "\n"))
		case "/admin/verify":
			if r.URL.Query().Get("block_key") != key {
				http.Error(w, "missing block_key", http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{"block_key":"` + key + `","status":"ok"}` + "\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(remote.Close)
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/admin/ring":
			_, _ = w.Write([]byte(`{"role":"local","members":[],"replication_factor":0,"min_ack":0,"remote_entry_count":1}` + "\n"))
		case "/admin/verify":
			if r.URL.Query().Get("block_key") != key {
				http.Error(w, "missing block_key", http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{"block_key":"` + key + `","status":"missing"}` + "\n"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(local.Close)
	remoteAddr := strings.TrimPrefix(remote.URL, "http://")
	localAddr := strings.TrimPrefix(local.URL, "http://")
	var stdout, stderr bytes.Buffer

	code := run([]string{"where", "--hash", key, "--addr", remoteAddr, "--addr", localAddr}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	var items []whereItem
	for _, line := range strings.Split(strings.TrimSpace(stdout.String()), "\n") {
		var item whereItem
		if err := json.Unmarshal([]byte(line), &item); err != nil {
			t.Fatalf("decode %q: %v", line, err)
		}
		items = append(items, item)
	}
	if len(items) != 2 {
		t.Fatalf("items = %d, want 2", len(items))
	}
	if items[0].Layer != "remote" || !items[0].Present || items[0].Addr != remoteAddr {
		t.Errorf("remote item = %+v, want remote present", items[0])
	}
	if items[1].Layer != "local" || items[1].Present || items[1].Addr != localAddr {
		t.Errorf("local item = %+v, want local missing", items[1])
	}
}

// TestRunRing 覆盖 ring 子命令（M4）：GET /admin/ring 的 JSON 原样写到 stdout。
func TestRunRing(t *testing.T) {
	stub := &adminStub{body: `{"role":"local","members":[],"replication_factor":0,"min_ack":0,"remote_entry_count":1}` + "\n"}
	addr := newStubServer(t, stub)
	var stdout, stderr bytes.Buffer

	code := run([]string{"ring", "--addr", addr}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if stub.method != http.MethodGet || stub.path != "/admin/ring" {
		t.Errorf("request = %s %s, want GET /admin/ring", stub.method, stub.path)
	}
	if !strings.Contains(stdout.String(), "\"role\":\"local\"") {
		t.Errorf("stdout = %q, want local role", stdout.String())
	}
}

// TestRunNewCommandsMissingArgs 覆盖新子命令的参数校验退出码 2（M4）。
func TestRunNewCommandsMissingArgs(t *testing.T) {
	var stdout, stderr bytes.Buffer
	cases := [][]string{
		{"get", "--addr", "127.0.0.1:9102", "--hash", "aa01"},
		{"put", "--addr", "127.0.0.1:9102", "--hash", "aa01"},
		{"copy", "--hash", "aa01", "--from", "a"},
		{"sink", "--addr", "127.0.0.1:9102"},
		{"where", "--addr", "127.0.0.1:9102"},
		{"ring"},
	}
	for _, args := range cases {
		if code := run(args, &stdout, &stderr); code != 2 {
			t.Errorf("run(%v) exit = %d, want 2", args, code)
		}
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
