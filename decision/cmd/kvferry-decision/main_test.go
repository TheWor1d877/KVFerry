package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
	"github.com/TheWor1d877/KVFerry/decision/internal/server"
	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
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

// TestLoadTransferPathDefaultsAndValues 覆盖装配期路径与拓扑键的取值口径
// （D183）：路径取 tcp 或 rdma，缺省 tcp；拓扑取 hbm 或 pinned，缺省 pinned；
// 非法取值报错且错误消息带键名，tcp 路径下拓扑非法取值同样报错。
func TestLoadTransferPathDefaultsAndValues(t *testing.T) {
	tp, topo, err := loadTransferPath(func(string) string { return "" })
	if err != nil || tp != arbitrate.TransferTCP || topo != arbitrate.TopologyPinned {
		t.Fatalf("defaults = (%q, %q, %v), want tcp/pinned nil err", tp, topo, err)
	}
	env := map[string]string{envDecisionTransferPath: "rdma", envDecisionRDMATopology: "hbm"}
	tp, topo, err = loadTransferPath(func(k string) string { return env[k] })
	if err != nil || tp != arbitrate.TransferRDMA || topo != arbitrate.TopologyHBM {
		t.Fatalf("rdma/hbm = (%q, %q, %v), want rdma/hbm nil err", tp, topo, err)
	}
	delete(env, envDecisionRDMATopology)
	tp, topo, err = loadTransferPath(func(k string) string { return env[k] })
	if err != nil || topo != arbitrate.TopologyPinned {
		t.Fatalf("empty topo = (%q, %v), want pinned nil err", topo, err)
	}
	env[envDecisionTransferPath] = "udp"
	if _, _, err = loadTransferPath(func(k string) string { return env[k] }); err == nil || !strings.Contains(err.Error(), envDecisionTransferPath) {
		t.Fatalf("err = %v, want invalid transfer path rejected with key", err)
	}
	env[envDecisionTransferPath] = "rdma"
	env[envDecisionRDMATopology] = "cx5"
	if _, _, err = loadTransferPath(func(k string) string { return env[k] }); err == nil || !strings.Contains(err.Error(), envDecisionRDMATopology) {
		t.Fatalf("err = %v, want invalid topology rejected with key", err)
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

// TestBuildSinkDispatcherWithoutAddr 覆盖下发地址未配置口径（D76）：名单为空或
// 仅空白段时返回 nil 模块与 nil 连接，服务侧未注入即不下发。
func TestBuildSinkDispatcherWithoutAddr(t *testing.T) {
	for _, addrs := range []string{"", "   ", ", ,"} {
		disp, conns, err := buildSinkDispatcher("decision", addrs, telemetry.New())
		if err != nil {
			t.Fatalf("addrs %q: err = %v, want nil", addrs, err)
		}
		if disp != nil || conns != nil {
			t.Errorf("addrs %q: disp = %v conns = %v, want both nil (no dispatch without addr)",
				addrs, disp != nil, conns != nil)
		}
	}
}

// TestBuildSinkDispatcherBuildsClients 覆盖地址名单解析（D76）：逗号分隔多地址
// 各建一条 SinkBlock 客户端连接，地址串作目标标识，空白段忽略；连接可关闭。
func TestBuildSinkDispatcherBuildsClients(t *testing.T) {
	disp, conns, err := buildSinkDispatcher("decision", "127.0.0.1:9101, 127.0.0.2:9102 ,", telemetry.New())
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if disp == nil {
		t.Fatal("dispatcher = nil, want built for non-empty addr list")
	}
	if len(conns) != 2 {
		t.Fatalf("conns = %d, want 2 for two addrs", len(conns))
	}
	for i, conn := range conns {
		if err := conn.Close(); err != nil {
			t.Errorf("conn[%d] close: %v", i, err)
		}
	}
}

// TestBuildSinkDispatcherInjectsIntoService 覆盖装配注入面（D76、D129）：构造
// 产出的下发模块经 WithSinkDispatcher 注入决策查询服务成立，未配置（nil 注入）
// 同样构造成功；注入生效链路（保留查询沉远层指令经模块下发）由 server 包下发
// 用例覆盖。
func TestBuildSinkDispatcherInjectsIntoService(t *testing.T) {
	disp, conns, err := buildSinkDispatcher("decision", "127.0.0.1:9103", telemetry.New())
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if svc := server.NewDecisionService(server.WithSinkDispatcher(disp)); svc == nil {
		t.Error("service with dispatcher = nil, want built")
	}
	if svc := server.NewDecisionService(); svc == nil {
		t.Error("service without dispatcher = nil, want built")
	}
	for _, conn := range conns {
		_ = conn.Close()
	}
}
