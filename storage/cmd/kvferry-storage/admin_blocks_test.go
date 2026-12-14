package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/TheWor1d877/KVFerry/storage/internal/block"
	"github.com/TheWor1d877/KVFerry/storage/internal/blocktest"
	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/config"
	"github.com/TheWor1d877/KVFerry/storage/internal/server"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// contentHash 生成长度稳定的 64 位十六进制哈希文本，只用于测试端点。
func contentHash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// adminKey 把裸块哈希拼成三段键规范形态（D312）：布局固定、分片为零。
func adminKey(hash string) string {
	return block.Key{LayoutID: blocktest.LayoutID, Hash: hash}.Canonical()
}

// adminKeyWith 按指定布局与分片拼出三段键规范形态（D312），供过滤用例造键。
func adminKeyWith(layoutID string, shard block.Shard, hash string) string {
	return block.Key{LayoutID: layoutID, Shard: shard, Hash: hash}.Canonical()
}

// TestAdminBlockBytesRoundTrip 覆盖 PUT /admin/blocks/{hash} 与
// GET /admin/blocks/{hash}/bytes（M4）：原始字节落盘后可按同一哈希读回。
func TestAdminBlockBytesRoundTrip(t *testing.T) {
	s := openAdminStore(t)
	data := bytes.Repeat([]byte{0x5a}, 64)
	hash := contentHash(data)
	handler := adminMux(s, "node-1", adminQuietLogger())

	key := adminKey(hash)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, "/admin/blocks/"+key, bytes.NewReader(data))
	req.Header.Set("Content-Type", "application/octet-stream")
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("put status = %d body = %q, want 200", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "\"block_key\":\""+key+"\"") ||
		strings.Contains(rec.Body.String(), "\"block_hash\"") {
		t.Errorf("put body = %q, want only canonical block key", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/blocks/"+key+"/bytes", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("get status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/octet-stream" {
		t.Errorf("content type = %q, want application/octet-stream", ct)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Errorf("get body length = %d, want %d", rec.Body.Len(), len(data))
	}
}

// TestAdminPutBlockOpaqueHash 覆盖块哈希按调用方给出（M4）：哈希不是块字节的
// 内容哈希也接受；块长度不符仍回 400，且不落盘。
func TestAdminPutBlockOpaqueHash(t *testing.T) {
	s := openAdminStore(t)
	handler := adminMux(s, "node-1", adminQuietLogger())

	data := bytes.Repeat([]byte{0x11}, 64)
	opaqueHash := contentHash(bytes.Repeat([]byte{0x22}, 64))
	opaqueKey := adminKey(opaqueHash)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/admin/blocks/"+opaqueKey, bytes.NewReader(data)))
	if rec.Code != http.StatusOK {
		t.Fatalf("opaque hash status = %d, want 200", rec.Code)
	}
	got, _, err := s.Get(opaqueKey)
	if err != nil {
		t.Fatalf("get persisted block %s: %v", opaqueKey, err)
	}
	if !bytes.Equal(got, data) {
		t.Errorf("persisted block %s bytes = %d, want %d", opaqueKey, len(got), len(data))
	}

	short := bytes.Repeat([]byte{0x33}, 32)
	shortHash := contentHash(short)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/admin/blocks/"+adminKey(shortHash), bytes.NewReader(short)))
	if rec.Code != http.StatusBadRequest {
		t.Errorf("short block status = %d, want 400", rec.Code)
	}
}

// TestAdminDeleteClearsReadCache 覆盖显式释放同步清读缓存（D293）：删除后
// 同一哈希不再从缓存命中。
func TestAdminDeleteClearsReadCache(t *testing.T) {
	s := openAdminStore(t)
	lru := cache.New(1 << 20)
	data := bytes.Repeat([]byte{0x44}, 64)
	hash := contentHash(data)
	key := adminKey(hash)
	if _, _, err := s.Put(key, data); err != nil {
		t.Fatalf("put block: %v", err)
	}
	lru.Put(key, data)
	handler := adminMuxWithOptions(s, "node-1", adminQuietLogger(), adminOptions{cache: lru})

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/admin/blocks/"+key, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("delete status = %d, want 200", rec.Code)
	}
	if _, ok := lru.Get(key); ok {
		t.Error("deleted block should not hit read cache")
	}

	// 段文件没有该块、缓存有回源字节时同样清缓存（D293）：deleted=false。
	cachedOnly := adminKey(contentHash(bytes.Repeat([]byte{0x55}, 64)))
	lru.Put(cachedOnly, bytes.Repeat([]byte{0x55}, 64))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/admin/blocks/"+cachedOnly, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("cached-only delete status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "\"deleted\":false") {
		t.Errorf("cached-only delete body = %q, want deleted false", rec.Body.String())
	}
	if _, ok := lru.Get(cachedOnly); ok {
		t.Error("cached-only block should not hit read cache after delete")
	}
}

// TestAdminBlockBytesNotFound 覆盖块不存在时 GET bytes 回 404（M4）。
func TestAdminBlockBytesNotFound(t *testing.T) {
	s := openAdminStore(t)
	handler := adminMux(s, "node-1", adminQuietLogger())

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/blocks/"+adminKey(strings.Repeat("0", 64))+"/bytes", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("missing block status = %d, want 404", rec.Code)
	}
}

// TestAdminSinkRoleGate 覆盖下沉端点的角色门（M4）：本地注入 sink 回 202，
// 远端（sink 为 nil）回 409 并说明角色，缺 block_key 回 400。
func TestAdminSinkRoleGate(t *testing.T) {
	s := openAdminStore(t)
	var sunk []string
	local := adminMuxWithOptions(s, "node-1", adminQuietLogger(), adminOptions{
		role: "local",
		sink: func(hash string) { sunk = append(sunk, hash) },
	})

	key := adminKey(strings.Repeat("ab", 32))
	rec := httptest.NewRecorder()
	local.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/sink?block_key="+key, nil))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("local sink status = %d body = %q, want 202", rec.Code, rec.Body.String())
	}
	if len(sunk) != 1 || sunk[0] != key {
		t.Errorf("sink calls = %v, want [%s]", sunk, key)
	}

	remote := adminMuxWithOptions(s, "node-2", adminQuietLogger(), adminOptions{role: "remote"})
	rec = httptest.NewRecorder()
	remote.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/sink?block_key="+key, nil))
	if rec.Code != http.StatusConflict {
		t.Fatalf("remote sink status = %d, want 409", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "role remote") {
		t.Errorf("remote sink body = %q, want role remote", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	local.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/sink", nil))
	if rec.Code != http.StatusBadRequest {
		t.Errorf("missing hash status = %d, want 400", rec.Code)
	}
}

// TestAdminRingJSON 覆盖环端点（M4）：本地角色 members 为空、rf 与 min_ack 为 0；
// 远端角色输出成员、rf、min_ack 与入口数。
func TestAdminRingJSON(t *testing.T) {
	s := openAdminStore(t)

	local := adminMuxWithOptions(s, "node-1", adminQuietLogger(), adminOptions{
		role:             "local",
		remoteEntryCount: 2,
	})
	rec := httptest.NewRecorder()
	local.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/ring", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("ring status = %d, want 200", rec.Code)
	}
	var got adminRing
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode ring: %v", err)
	}
	if got.Role != "local" || len(got.Members) != 0 || got.ReplicationFactor != 0 || got.MinAck != 0 || got.RemoteEntryCount != 2 {
		t.Errorf("local ring = %+v, want local with empty members and zero rf/min_ack", got)
	}
	if !strings.Contains(rec.Body.String(), "\"members\":[]") {
		t.Errorf("local ring body = %q, want empty members array", rec.Body.String())
	}

	remote := adminMuxWithOptions(s, "node-2", adminQuietLogger(), adminOptions{
		role:              "remote",
		members:           []string{"n1", "n2", "n3"},
		replicationFactor: 2,
		minAck:            1,
	})
	rec = httptest.NewRecorder()
	remote.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/ring", nil))
	got = adminRing{}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode ring: %v", err)
	}
	if got.Role != "remote" || len(got.Members) != 3 || got.ReplicationFactor != 2 || got.MinAck != 1 {
		t.Errorf("remote ring = %+v, want remote with 3 members rf=2 min_ack=1", got)
	}

	rec = httptest.NewRecorder()
	local.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/ring", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("ring POST status = %d, want 405", rec.Code)
	}
}

// TestAdminBlockRouteMethods 覆盖单块路由的方法约束（M4）：bytes 只接受 GET，
// 裸哈希只接受 PUT 与 DELETE。
func TestAdminBlockRouteMethods(t *testing.T) {
	s := openAdminStore(t)
	handler := adminMux(s, "node-1", adminQuietLogger())

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/admin/blocks/aa01/bytes", nil))
	if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != http.MethodGet {
		t.Errorf("bytes PUT status = %d Allow = %q, want 405 with GET", rec.Code, rec.Header().Get("Allow"))
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/blocks/aa01", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("hash GET status = %d, want 405", rec.Code)
	}
	if allow := rec.Header().Get("Allow"); allow != http.MethodPut+", "+http.MethodDelete {
		t.Errorf("Allow = %q, want PUT, DELETE", allow)
	}
}

// TestAdminPutLogsDebugMarker 覆盖导入日志的调试标记（M4）：管理面导入打点的
// 消息含 debug=true，与数据面正常写入区分。
func TestAdminPutLogsDebugMarker(t *testing.T) {
	s := openAdminStore(t)
	var messages []string
	log := telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {
		messages = append(messages, msg)
	})
	handler := adminMuxWithOptions(s, "node-1", log, adminOptions{})

	data := bytes.Repeat([]byte{0x44}, 64)
	hash := contentHash(data)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/admin/blocks/"+adminKey(hash), bytes.NewReader(data)))
	if rec.Code != http.StatusOK {
		t.Fatalf("put status = %d, want 200", rec.Code)
	}
	found := false
	for _, msg := range messages {
		if strings.Contains(msg, "debug=true") {
			found = true
		}
	}
	if !found {
		t.Errorf("log messages = %v, want one with debug=true", messages)
	}
}

// TestAdminConfigEndpoint 覆盖 GET /admin/config：authRequired 开启时校验
// Bearer token（D283），未认证回 401，认证后输出配置来源条目，Secret 类值以
// 脱敏形态返回。
func TestAdminConfigEndpoint(t *testing.T) {
	entries := []config.Entry{
		{Key: "role", Value: "local", Layer: "L2", Source: "config.yaml"},
		{Key: "remote_token", Value: "***", Layer: "L2", Source: "config.yaml"},
	}
	handler := adminMuxWithOptions(nil, "node-1", adminQuietLogger(), adminOptions{
		authRequired:  true,
		verifier:      server.NewTokenVerifier([]string{"secret-token"}),
		configEntries: entries,
	})

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/config", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", rec.Code)
	}

	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/admin/config", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("authenticated status = %d body = %q, want 200", rec.Code, rec.Body.String())
	}
	var resp struct {
		Entries []config.Entry `json:"entries"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(resp.Entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(resp.Entries))
	}
	if resp.Entries[0].Key != "role" || resp.Entries[0].Layer != "L2" || resp.Entries[0].Source != "config.yaml" {
		t.Errorf("entry[0] = %+v, want role with L2 and config file source", resp.Entries[0])
	}
	if resp.Entries[1].Value != "***" {
		t.Errorf("entry[1] value = %v, want masked", resp.Entries[1].Value)
	}
}

// TestAdminConfigMethodNotAllowed 覆盖 /admin/config 的方法校验：非 GET 回 405
// 并带 Allow 头（D276）。
func TestAdminConfigMethodNotAllowed(t *testing.T) {
	handler := adminMuxWithOptions(nil, "node-1", adminQuietLogger(), adminOptions{})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/config", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rec.Code)
	}
	if allow := rec.Header().Get("Allow"); allow != http.MethodGet {
		t.Errorf("allow = %q, want GET", allow)
	}
}

// TestAdminBlocksFilterByLayoutAndShard 覆盖管理列表按布局与分片过滤（D312）：
// layout_id 精确匹配，pp/dcp/tp 任一带上即按三元组分片精确匹配，格式非法回 400。
func TestAdminBlocksFilterByLayoutAndShard(t *testing.T) {
	s := openAdminStore(t)
	data := make([]byte, 64)
	layoutA := "0123456789abcdef"
	layoutB := "fedcba9876543210"
	keys := []string{
		adminKeyWith(layoutA, block.Shard{}, contentHash([]byte("a-0"))),
		adminKeyWith(layoutA, block.Shard{PPRank: 1}, contentHash([]byte("a-1"))),
		adminKeyWith(layoutA, block.Shard{TPRank: 1}, contentHash([]byte("a-tp1"))),
		adminKeyWith(layoutB, block.Shard{}, contentHash([]byte("b-0"))),
	}
	for _, key := range keys {
		if _, _, err := s.Put(key, data); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
	}
	handler := adminMux(s, "node-1", adminQuietLogger())

	cases := []struct {
		name  string
		query string
		want  int
	}{
		{"layout a", "?layout_id=" + layoutA, 3},
		{"layout b", "?layout_id=" + layoutB, 1},
		{"layout a tp1", "?layout_id=" + layoutA + "&tp_rank=1", 1},
		{"layout a pp1", "?layout_id=" + layoutA + "&pp_rank=1", 1},
		{"layout a zero shard", "?layout_id=" + layoutA + "&pp_rank=0&dcp_rank=0&tp_rank=0", 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/blocks"+tc.query, nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d body = %q, want 200", rec.Code, rec.Body.String())
			}
			var body adminBlockList
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("decode list: %v", err)
			}
			if body.Count != tc.want {
				t.Errorf("count = %d, want %d", body.Count, tc.want)
			}
		})
	}

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/blocks?layout_id=bad", nil))
	if rec.Code != http.StatusBadRequest {
		t.Errorf("bad layout status = %d, want 400", rec.Code)
	}
}
