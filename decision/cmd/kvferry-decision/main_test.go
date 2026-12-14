package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
	"github.com/TheWor1d877/KVFerry/decision/internal/costtable"
	"github.com/TheWor1d877/KVFerry/decision/internal/fallback"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/decision/internal/promise"
	"github.com/TheWor1d877/KVFerry/decision/internal/server"
	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
)

// TestSwapEventWriterAdaptsToFallbackEventTable 覆盖切换事件写入适配（D188）：
// 切换事件经适配器落退回与降级事件表，行 kind 取表版本切换并携前后版本号与
// 切换时刻。
func TestSwapEventWriterAdaptsToFallbackEventTable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fallback.jsonl")
	w := swapEventWriter{w: fallback.NewFileWriter(path)}
	if err := w.AppendSwap(costtable.SwapEvent{
		TimestampMs: 1234,
		FromVersion: "20260101T000101Z",
		ToVersion:   "20260101T000201Z",
	}); err != nil {
		t.Fatalf("append swap: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read events: %v", err)
	}
	var e fallback.Event
	if err := json.Unmarshal(data, &e); err != nil {
		t.Fatalf("unmarshal event: %v", err)
	}
	if e.Kind != costtable.EventTableSwitch {
		t.Errorf("kind = %q, want %s（D188）", e.Kind, costtable.EventTableSwitch)
	}
	if e.FromVersion != "20260101T000101Z" || e.ToVersion != "20260101T000201Z" {
		t.Errorf("versions = (%q, %q), want switch from and to（D188）", e.FromVersion, e.ToVersion)
	}
	if e.TimestampMs != 1234 {
		t.Errorf("timestamp = %d, want 1234", e.TimestampMs)
	}
}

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

// TestLoadDeadlineParamsDefaultsAndValues 覆盖期限算式口径的环境变量接线（D71）：
// 未设置取包内缺省；三项各自可覆盖；非法取值、非正取值与下限大于上限报错退出，
// 不静默吞配置。
func TestLoadDeadlineParamsDefaultsAndValues(t *testing.T) {
	p, err := loadDeadlineParams(func(string) string { return "" })
	if err != nil || p != arbitrate.DefaultDeadlineParams() {
		t.Fatalf("defaults = (%+v, %v), want package defaults nil err", p, err)
	}
	env := map[string]string{
		envDecisionFetchFloorBytesPerSec: "52428800",
		envDecisionDeadlineFloorMs:       "300",
		envDecisionDeadlineCapMs:         "9000",
	}
	p, err = loadDeadlineParams(func(k string) string { return env[k] })
	if err != nil || p.FetchFloorBytesPerSec != 52428800 || p.FloorMs != 300 || p.CapMs != 9000 {
		t.Fatalf("overrides = (%+v, %v), want 52428800/300/9000 nil err", p, err)
	}
	if p.FixedTailMs != arbitrate.DefaultDeadlineParams().FixedTailMs {
		t.Fatalf("fixed tail = %d, want package default", p.FixedTailMs)
	}
	for key, bad := range map[string]string{
		envDecisionFetchFloorBytesPerSec: "0",
		envDecisionDeadlineFloorMs:       "-5",
		envDecisionDeadlineCapMs:         "abc",
	} {
		env = map[string]string{key: bad}
		if _, err = loadDeadlineParams(func(k string) string { return env[k] }); err == nil || !strings.Contains(err.Error(), key) {
			t.Fatalf("err = %v, want invalid %s rejected with key", err, key)
		}
	}
	env = map[string]string{envDecisionDeadlineFloorMs: "6000", envDecisionDeadlineCapMs: "5000"}
	if _, err = loadDeadlineParams(func(k string) string { return env[k] }); err == nil || !strings.Contains(err.Error(), envDecisionDeadlineFloorMs) {
		t.Fatalf("err = %v, want floor above cap rejected", err)
	}
}

// TestLoadDirectModeDefaultsAndValues 覆盖装配期直连定档键的取值口径（D248）：
// 定档取 gds、compat 或 disabled，未设置缺省 disabled；非法取值报错且错误消息
// 带键名 KVFERRY_DECISION_DIRECT_MODE。
func TestLoadDirectModeDefaultsAndValues(t *testing.T) {
	dm, err := loadDirectMode(func(string) string { return "" })
	if err != nil || dm != arbitrate.DirectDisabled {
		t.Fatalf("default = (%q, %v), want disabled nil err", dm, err)
	}
	env := map[string]string{envDecisionDirectMode: "gds"}
	dm, err = loadDirectMode(func(k string) string { return env[k] })
	if err != nil || dm != arbitrate.DirectGDS {
		t.Fatalf("gds = (%q, %v), want gds nil err", dm, err)
	}
	env[envDecisionDirectMode] = "compat"
	dm, err = loadDirectMode(func(k string) string { return env[k] })
	if err != nil || dm != arbitrate.DirectCompat {
		t.Fatalf("compat = (%q, %v), want compat nil err", dm, err)
	}
	env[envDecisionDirectMode] = "disabled"
	dm, err = loadDirectMode(func(k string) string { return env[k] })
	if err != nil || dm != arbitrate.DirectDisabled {
		t.Fatalf("disabled = (%q, %v), want disabled nil err", dm, err)
	}
	env[envDecisionDirectMode] = "turbo"
	if _, err = loadDirectMode(func(k string) string { return env[k] }); err == nil || !strings.Contains(err.Error(), envDecisionDirectMode) {
		t.Fatalf("err = %v, want invalid direct mode rejected with key", err)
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

// TestAssemblePromiseWithoutPath 覆盖违约事件清单路径未注入口径（D126、D206）：
// 路径为空时写入器与拉取口都不装配，事件只打点不落盘、拉取端点不挂载。
func TestAssemblePromiseWithoutPath(t *testing.T) {
	writer, fetcher := assemblePromise("", telemetry.New(), telemetry.NewMetrics())
	if writer != nil || fetcher != nil {
		t.Errorf("writer = %v fetcher = %v, want both nil without path", writer != nil, fetcher != nil)
	}
}

// TestAssemblePromiseWiresWriterAndFetcher 覆盖路径注入装配（D126、D206）：写
// 入器与拉取口读同一文件，写入器追加的事件经拉取口按游标读出。
func TestAssemblePromiseWiresWriterAndFetcher(t *testing.T) {
	path := filepath.Join(t.TempDir(), "promise.jsonl")
	writer, fetcher := assemblePromise(path, telemetry.New(), telemetry.NewMetrics())
	if writer == nil || fetcher == nil {
		t.Fatalf("writer = %v fetcher = %v, want both assembled for non-empty path", writer != nil, fetcher != nil)
	}
	if err := writer.Append(promise.Event{
		Kind:      promise.KindMissed,
		SessionID: "sess-1",
		RequestID: "req-1",
		Promise:   promise.PromiseMustFetch,
		Reason:    promise.ReasonBypassInject,
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	events, next, err := fetcher.ReadFrom(0)
	if err != nil {
		t.Fatalf("read from 0: %v", err)
	}
	if len(events) != 1 || events[0].RequestID != "req-1" || next == 0 {
		t.Errorf("events = %+v cursor = %d, want req-1 with advanced cursor", events, next)
	}
}

// TestAdminMuxHidesPromiseEndpointWithoutFetcher 覆盖 admin 开关复用与端点隐
// 藏（D189、D206）：拉取口未装配时 /promise-events 不挂载（404），装配后同一
// mux 返回 200；/healthz 挂载不受影响。
func TestAdminMuxHidesPromiseEndpointWithoutFetcher(t *testing.T) {
	ready := func() bool { return true }
	ix := index.New()
	without := buildAdminMux(ready, telemetry.NewMetrics(), nil, ix, "", nil)
	rec := httptest.NewRecorder()
	without.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/promise-events", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("without fetcher: code = %d, want 404", rec.Code)
	}
	path := filepath.Join(t.TempDir(), "promise.jsonl")
	_, fetcher := assemblePromise(path, telemetry.New(), telemetry.NewMetrics())
	with := buildAdminMux(ready, telemetry.NewMetrics(), fetcher, ix, "", nil)
	rec = httptest.NewRecorder()
	with.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/promise-events", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("with fetcher: code = %d, want 200", rec.Code)
	}
	rec = httptest.NewRecorder()
	with.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("healthz code = %d, want 200", rec.Code)
	}
	// 索引导出端点随 admin 开关挂载（D280）：返回节点登记哈希。
	ix.Insert("node-1", index.Key{LayoutID: "0123456789abcdef", BlockHash: "hash-a"}, index.Record{})
	rec = httptest.NewRecorder()
	with.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/index?node=node-1", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "hash-a") {
		t.Errorf("admin index: code = %d body = %q, want 200 with hash-a", rec.Code, rec.Body.String())
	}
}

// TestAdminMuxRequiresBearerToken 覆盖管理端点鉴权（D286）：配置 token 后
// /healthz 始终放行，指标与索引导出缺 token 或 token 不符回 401，正确 token 放行。
func TestAdminMuxRequiresBearerToken(t *testing.T) {
	ready := func() bool { return true }
	ix := index.New()
	ix.Insert("node-1", index.Key{LayoutID: "0123456789abcdef", BlockHash: "hash-a"}, index.Record{})
	mux := buildAdminMux(ready, telemetry.NewMetrics(), nil, ix, "secret", nil)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("healthz code = %d, want 200", rec.Code)
	}

	for _, path := range []string{"/metrics", "/admin/index?node=node-1"} {
		rec = httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s without token: code = %d, want 401", path, rec.Code)
		}
		if got := rec.Header().Get("WWW-Authenticate"); got != "Bearer" {
			t.Errorf("%s WWW-Authenticate = %q, want Bearer", path, got)
		}
	}

	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/admin/index?node=node-1", nil)
	req.Header.Set("Authorization", "Bearer wrong")
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("wrong token: code = %d, want 401", rec.Code)
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/admin/index?node=node-1", nil)
	req.Header.Set("Authorization", "Bearer secret")
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "hash-a") {
		t.Errorf("valid token: code = %d body = %q, want 200 with hash-a", rec.Code, rec.Body.String())
	}
}

// TestServerKeepaliveParamsDefaults 覆盖决策 gRPC 服务端 keepalive 缺省参数
// （D227）：缺省 ping 间隔 15 秒、ack 等待 10 秒，合计不超过 30 秒。
func TestServerKeepaliveParamsDefaults(t *testing.T) {
	p := serverKeepaliveParams(keepaliveDefaultTimeS*time.Second, keepaliveDefaultTimeoutS*time.Second)
	if p.Time != 15*time.Second || p.Timeout != 10*time.Second {
		t.Fatalf("params = (%v, %v), want (15s, 10s)（D227）", p.Time, p.Timeout)
	}
	if p.Time+p.Timeout > 30*time.Second {
		t.Fatalf("time+timeout = %v, want within 30s（D227）", p.Time+p.Timeout)
	}
}

// TestServerKeepaliveParamsFollowFlags 覆盖 flag 注入口径（D227）：ping 间隔与
// ack 等待取 flag 值。
func TestServerKeepaliveParamsFollowFlags(t *testing.T) {
	p := serverKeepaliveParams(5*time.Second, 3*time.Second)
	if p.Time != 5*time.Second || p.Timeout != 3*time.Second {
		t.Fatalf("params = (%v, %v), want flag values（D227）", p.Time, p.Timeout)
	}
}

// TestNewDecisionGRPCServerBuildsServer 覆盖服务端装配（D227）：装配函数携带
// keepalive 参数构造服务端成功。
func TestNewDecisionGRPCServerBuildsServer(t *testing.T) {
	if gsrv := newDecisionGRPCServer(15*time.Second, 10*time.Second); gsrv == nil {
		t.Fatal("server = nil, want built with keepalive params（D227）")
	}
}

// TestBuildConfigEntriesSources 覆盖配置来源条目判定：flag 显式传值记 L1，
// 环境变量设置记 L3，未配置记 L0 代码缺省；admin token 值脱敏为 ***。
func TestBuildConfigEntriesSources(t *testing.T) {
	visited := map[string]bool{"listen": true, "admin-token": true}
	env := map[string]string{
		envDecisionRecordPath: "/var/lib/kvferry/record.jsonl",
		envWarmupEnabled:      "false",
	}
	entries := buildConfigEntries(visited, decisionFlagValues{
		listen:         ":9300",
		adminListen:    ":19300",
		adminToken:     "secret-token",
		nodes:          "node-1",
		sinkAddr:       "",
		queryTimeoutMs: 100,
		keepaliveTimeS: 15,
	}, "secret-token", func(key string) string { return env[key] })

	byKey := map[string]configEntry{}
	for _, e := range entries {
		byKey[e.Key] = e
	}
	e := byKey["listen"]
	if e.Layer != "L1" || e.Source != "命令行 flag" || e.Value != ":9300" {
		t.Errorf("listen entry = %+v, want L1 with flag source", e)
	}
	e = byKey["nodes"]
	if e.Layer != "L0" || e.Source != "代码缺省" {
		t.Errorf("nodes entry = %+v, want L0 default", e)
	}
	e = byKey["admin-token"]
	if e.Value != "***" || e.Layer != "L1" {
		t.Errorf("admin-token entry = %+v, want masked L1", e)
	}
	if strings.Contains(e.Value, "secret-token") {
		t.Errorf("admin-token entry leaks token: %+v", e)
	}
	e = byKey[envDecisionRecordPath]
	if e.Layer != "L3" || e.Source != envDecisionRecordPath || e.Value != "/var/lib/kvferry/record.jsonl" {
		t.Errorf("record path entry = %+v, want L3 with env source", e)
	}
	e = byKey[envWarmupEnabled]
	if e.Value != "false" || e.Layer != "L3" {
		t.Errorf("warmup enabled entry = %+v, want L3", e)
	}
	e = byKey[envDecisionTransferPath]
	if e.Layer != "L0" || e.Value != "" {
		t.Errorf("transfer path entry = %+v, want L0 empty", e)
	}
	if compactConfigEntries(entries) == "" {
		t.Error("compact entries = empty, want key=value list")
	}
}

// TestAdminConfigEndpointAuth 覆盖 /admin/config 的鉴权与输出（D286）：配置
// token 后未认证回 401，正确 token 输出 entries；空 token 时不校验。
func TestAdminConfigEndpointAuth(t *testing.T) {
	ready := func() bool { return true }
	ix := index.New()
	entries := []configEntry{{Key: "listen", Value: ":9200", Layer: "L0", Source: "代码缺省"}}
	mux := buildAdminMux(ready, telemetry.NewMetrics(), nil, ix, "secret", entries)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/config", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", rec.Code)
	}

	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/admin/config", nil)
	req.Header.Set("Authorization", "Bearer secret")
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("authenticated status = %d body = %q, want 200", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"layer":"L0"`) || !strings.Contains(rec.Body.String(), `"key":"listen"`) {
		t.Errorf("body = %q, want key and layer fields", rec.Body.String())
	}

	open := buildAdminMux(ready, telemetry.NewMetrics(), nil, ix, "", entries)
	rec = httptest.NewRecorder()
	open.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/config", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("open admin status = %d, want 200 without token", rec.Code)
	}
}
