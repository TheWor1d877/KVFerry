package main

import (
	"io"
	"net/http"
	"net/http/httptest"

	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/server"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// adminTestToken 是管理面测试共用的白名单 token（D316）。
const adminTestToken = "admin-test-token"

func testAdminVerifier() *server.TokenVerifier {
	return server.NewTokenVerifier([]string{adminTestToken})
}

// testAdminOptions 在未显式注入 verifier 时补测试白名单；显式 verifier 保持
// 原样，供鉴权失败用例使用。
func testAdminOptions(opts adminOptions) adminOptions {
	if opts.verifier == nil {
		opts.verifier = testAdminVerifier()
	}
	return opts
}

func testAdminMux(store *segment.Store, nodeID string, log *telemetry.Logger) http.Handler {
	return adminMuxWithOptions(store, nodeID, log, testAdminOptions(adminOptions{}))
}

func testAdminMuxWithMigration(store *segment.Store, nodeID string, log *telemetry.Logger, migration migrationProvider) http.Handler {
	return adminMuxWithOptions(store, nodeID, log, testAdminOptions(adminOptions{migration: migration}))
}

func testAdminMuxWithOptions(store *segment.Store, nodeID string, log *telemetry.Logger, opts adminOptions) http.Handler {
	return adminMuxWithOptions(store, nodeID, log, testAdminOptions(opts))
}

// adminReq 构造带测试白名单 Bearer token 的管理面请求。
func adminReq(method, target string, body io.Reader) *http.Request {
	req := httptest.NewRequest(method, target, body)
	req.Header.Set("Authorization", "Bearer "+adminTestToken)
	return req
}
