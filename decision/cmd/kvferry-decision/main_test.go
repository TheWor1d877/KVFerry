package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestLoadFormRequiresPositiveNumbers 覆盖形态配置必填项（D122）：块字节与每
// token 字节数缺项或非正数时返回错误，错误消息带键名。
func TestLoadFormRequiresPositiveNumbers(t *testing.T) {
	if _, err := loadForm(func(string) string { return "" }); err == nil || !strings.Contains(err.Error(), envFormBlockBytes) {
		t.Fatalf("err = %v, want %s required", err, envFormBlockBytes)
	}
	env := map[string]string{envFormBlockBytes: "64"}
	if _, err := loadForm(func(k string) string { return env[k] }); err == nil || !strings.Contains(err.Error(), envFormBytesPerToken) {
		t.Fatalf("err = %v, want %s required", err, envFormBytesPerToken)
	}
	env[envFormBlockBytes] = "0"
	if _, err := loadForm(func(k string) string { return env[k] }); err == nil {
		t.Fatal("err = nil, want non-positive block bytes rejected")
	}
}

// TestLoadFormChunkedKeyAndDefaults 覆盖能否分块取回键的取值口径（D122）：1 或
// true 为支持，0、false 与空缺省不支持，其余取值拒绝；其余项缺省零值或空串。
func TestLoadFormChunkedKeyAndDefaults(t *testing.T) {
	env := map[string]string{envFormBlockBytes: "64", envFormBytesPerToken: "8"}
	cfg, err := loadForm(func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.ChunkedRetrieval {
		t.Error("chunked default = true, want false")
	}
	if cfg.Spec.BlockBytes != 64 || cfg.Spec.BytesPerToken != 8 || cfg.BytesPerToken != 8 {
		t.Errorf("config = %+v, want block bytes 64 and bytes per token 8", cfg)
	}
	env[envFormChunked] = "true"
	env[envFormKVPrecision] = "fp16"
	env[envFormKVShape] = "3d"
	env[envFormMigrationUnit] = "64"
	env[envFormAlignmentPad] = "0"
	cfg, err = loadForm(func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !cfg.ChunkedRetrieval || cfg.KVShape != "3d" || cfg.MigrationUnit != 64 ||
		cfg.Spec.KVPrecision != "fp16" || cfg.Spec.AlignmentPad != 0 {
		t.Errorf("config = %+v, want chunked with form fields populated", cfg)
	}
	env[envFormChunked] = "yes"
	if _, err = loadForm(func(k string) string { return env[k] }); err == nil {
		t.Fatal("err = nil, want invalid chunked value rejected")
	}
}

// TestRunExitsWhenCostTableMissing 覆盖代价表装配必填（D123）：表库根缺失时
// run 返回非零退出码。
func TestRunExitsWhenCostTableMissing(t *testing.T) {
	t.Setenv("KVFERRY_COST_TABLE_ROOT", "/nonexistent-kvferry-table-root")
	if code := run(nil); code == 0 {
		t.Fatal("run exit = 0, want nonzero when cost table load fails")
	}
}
// TestHealthzHandlerMirrorsReadyCriterion 覆盖 HTTP 健康探针与 D87 判据的
// 对应：判据真 200 serving，判据假 503 not_serving。
func TestHealthzHandlerMirrorsReadyCriterion(t *testing.T) {
	serving := httptest.NewRecorder()
	healthzHandler(func() bool { return true }).ServeHTTP(serving, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if serving.Code != http.StatusOK || !strings.Contains(serving.Body.String(), "serving") {
		t.Fatalf("ready handler: code=%d body=%q, want 200 serving", serving.Code, serving.Body.String())
	}
	notServing := httptest.NewRecorder()
	healthzHandler(func() bool { return false }).ServeHTTP(notServing, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if notServing.Code != http.StatusServiceUnavailable || !strings.Contains(notServing.Body.String(), "not_serving") {
		t.Fatalf("not-ready handler: code=%d body=%q, want 503 not_serving", notServing.Code, notServing.Body.String())
	}
}
