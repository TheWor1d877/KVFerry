package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
	"github.com/TheWor1d877/KVFerry/decision/internal/costtable"
	"github.com/TheWor1d877/KVFerry/decision/internal/fallback"
)

// writeTableRoot 落一套最小合法版本目录（D26、D29）：五份表文件与 manifest 哈
// 希自洽，返回版本目录路径，供表版本运行期重读的端到端测试（D132）。
func writeTableRoot(t *testing.T, root, version string) string {
	t.Helper()
	files := map[string]map[string]any{
		"t1_fetch.json": {"version": version, "t1": map[string]any{
			"dram":        map[string]any{"bandwidth_gib_s_p25": 2.0, "fixed_cost_s_p25": 1e-4, "min_block_mib": 8, "min_block_s_median": 4e-3, "min_block_s_p25": 4e-3},
			"tcp-remote":  map[string]any{"bandwidth_gib_s_p25": 1.0, "fixed_cost_s_p25": 2e-4, "min_block_mib": 8, "min_block_s_median": 8e-3, "min_block_s_p25": 8e-3},
			"rdma-hbm":    map[string]any{"bandwidth_gib_s_p25": 8.0, "fixed_cost_s_p25": 5e-4, "min_block_mib": 8, "min_block_s_median": 1e-3, "min_block_s_p25": 1e-3},
			"rdma-pinned": map[string]any{"bandwidth_gib_s_p25": 4.0, "fixed_cost_s_p25": 6e-4, "min_block_mib": 8, "min_block_s_median": 2e-3, "min_block_s_p25": 2e-3},
			"nvme-direct": map[string]any{"bandwidth_gib_s_p25": 3.0, "fixed_cost_s_p25": 3e-4, "min_block_mib": 8, "min_block_s_median": 2.8e-3, "min_block_s_p25": 2.8e-3},
		}},
		"t2_recompute.json":    {"version": version, "t2": map[string]any{"prefill-only": map[string]any{"1024": map[string]any{"per_token_s_p25": 3e-6}}, "mixed": map[string]any{"1024": map[string]any{"per_token_s_p25": 4e-6}}}},
		"t3_interference.json": {"version": version, "t3_forward": map[string]any{"1": map[string]any{"0": 1.0}}, "t3_reverse": map[string]any{"1": map[string]any{"1": 1.0}}},
		"t4_decision.json":     {"version": version, "t4": map[string]any{"lookup_s": 1e-5, "rpc_s": 2e-4}},
		"tuned.json":           {"version": version, "tuned": map[string]any{"hysteresis": 0.8, "gate_pct": 5.0, "concurrency_cap": 8.0}},
	}
	dir := filepath.Join(root, version)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	manifestFiles := map[string]any{}
	for _, name := range []string{"t1_fetch.json", "t2_recompute.json", "t3_interference.json", "t4_decision.json", "tuned.json"} {
		data, err := json.Marshal(files[name])
		if err != nil {
			t.Fatal(err)
		}
		content := append(data, '\n')
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o644); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(content)
		manifestFiles[name] = map[string]any{"version": version, "sha256": hex.EncodeToString(sum[:])}
	}
	manifest, err := json.Marshal(map[string]any{"version": version, "files": manifestFiles})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), append(manifest, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// readFallbackEvents 读事件表文件并解析非空行（D86），供端到端落盘断言。
func readFallbackEvents(t *testing.T, path string) []fallback.Event {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var events []fallback.Event
	for _, l := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(l) == "" {
			continue
		}
		var e fallback.Event
		if err := json.Unmarshal([]byte(l), &e); err != nil {
			t.Fatalf("unmarshal event: %v", err)
		}
		events = append(events, e)
	}
	return events
}

// TestWarmupCostsSplitFetchAndMoveRows 覆盖升温耗时的两处取值分离接线（R117）：
// 收益里的远层取回耗时按装配期 transfer_path 行取值（rdma+hbm 装配取 rdma-hbm
// 行），搬运耗时按升温所走 TCP 路径的 tcp-remote 行取值，近层按同主机 NVMe 直读
// 行；整批字节按线性加固定开销计秒（D81）。
// 手算（带宽 8×2^30 字节/秒，固定 5e-4）：RemoteFetchSec(1<<30) = 5e-4 +
// 2^30 ÷ (8×2^30) = 0.1255；MoveFetchSec = 2e-4 + 2^30 ÷ (1×2^30) = 1.0002；
// LocalFetchSec = 3e-4 + 2^30 ÷ (3×2^30) ≈ 3.33363e-1。
func TestWarmupCostsSplitFetchAndMoveRows(t *testing.T) {
	root := t.TempDir()
	version := "20260101T000102Z"
	writeTableRoot(t, root, version)
	tb, err := costtable.Load(root, version)
	if err != nil {
		t.Fatalf("load fixture: %v", err)
	}
	w := WarmupCosts(costtable.NewProvider(tb), arbitrate.TransferRDMA, arbitrate.TopologyHBM)
	sec, ok := w.RemoteFetchSec(1 << 30)
	if !ok || math.Abs(sec-0.1255) > 1e-12 {
		t.Errorf("remote fetch = (%v, %v), want rdma-hbm row value 0.1255", sec, ok)
	}
	sec, ok = w.MoveFetchSec(1 << 30)
	if !ok || math.Abs(sec-1.0002) > 1e-12 {
		t.Errorf("move fetch = (%v, %v), want tcp-remote row value 1.0002", sec, ok)
	}
	sec, ok = w.LocalFetchSec(1 << 30)
	if !ok || math.Abs(sec-(3e-4+1.0/3.0)) > 1e-9 {
		t.Errorf("local fetch = (%v, %v), want nvme-direct row value %v", sec, ok, 3e-4+1.0/3.0)
	}

	// tcp 装配下收益远层行取 tcp-remote，与搬运行同源（R117 TCP 部署两值同源）。
	wTCP := WarmupCosts(costtable.NewProvider(tb), arbitrate.TransferTCP, arbitrate.TopologyPinned)
	sec, ok = wTCP.RemoteFetchSec(1 << 30)
	if !ok || math.Abs(sec-1.0002) > 1e-12 {
		t.Errorf("tcp-assembly remote fetch = (%v, %v), want tcp-remote row value 1.0002", sec, ok)
	}

	// 装配期拓扑定 rdma-pinned 行（D183 映射口径一致）。
	wPinned := WarmupCosts(costtable.NewProvider(tb), arbitrate.TransferRDMA, arbitrate.TopologyPinned)
	sec, ok = wPinned.RemoteFetchSec(1 << 30)
	if !ok || math.Abs(sec-(6e-4+0.25)) > 1e-12 {
		t.Errorf("pinned-assembly remote fetch = (%v, %v), want rdma-pinned row value %v", sec, ok, 6e-4+0.25)
	}
}

// TestQueryDecisionTableVersionDriftFallsBackAndWritesEvent 覆盖表版本运行期漂
// 移触发退回并落事件（D74、D86、D124、D132）：运行期改表版本号使装载链拒绝
// （D30），下一次判据读取翻转进退回，窗口内决策覆盖重算并携带 table_version
// 原因，事件文件落退回进入行；修复表文件后表版本更新恢复（D74），事件记恢复
// 行，窗口外透传占位输出。
func TestQueryDecisionTableVersionDriftFallsBackAndWritesEvent(t *testing.T) {
	root := t.TempDir()
	version := "20260101T000101Z"
	dir := writeTableRoot(t, root, version)
	t1Path := filepath.Join(dir, "t1_fetch.json")
	raw, err := os.ReadFile(t1Path)
	if err != nil {
		t.Fatalf("read t1: %v", err)
	}
	tb, err := costtable.Load(root, version)
	if err != nil {
		t.Fatalf("load fixture: %v", err)
	}

	ts := time.Now()
	reloader := costtable.StartReloader(tb, root, version, costtable.WithReloadNow(func() time.Time { return ts }))
	eventPath := filepath.Join(t.TempDir(), "fallback.jsonl")
	m := fallback.New(fallback.Config{},
		fallback.WithTables(reloader),
		fallback.WithEvents(fallback.NewFileWriter(eventPath)),
	)
	client, _ := startDecision(t, WithFallback(m), WithTableStatus(reloader))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	query := func() *api.DecisionQueryResponse {
		t.Helper()
		resp, err := client.QueryDecision(ctx, &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"})})
		if err != nil {
			t.Fatalf("query decision: %v", err)
		}
		return resp
	}

	// 装载成功判据健康：决策不进退回，占位输出透传。
	if resp := query(); resp.GetAction() != api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE || resp.GetReason() != "" {
		t.Fatalf("healthy query = (%v, %q), want passthrough not_retrievable", resp.GetAction(), resp.GetReason())
	}

	// 运行期改表版本号：t1 文件 version 字段改写为其他版本，重读装载链拒绝
	// （D30），判据翻转进退回（D132）。
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("unmarshal t1: %v", err)
	}
	payload["version"] = "20991231T235959Z"
	drifted, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(t1Path, append(drifted, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	ts = ts.Add(2 * costtable.DefaultReloadInterval) // 推过节流间隔（D132）

	resp := query()
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE || resp.GetReason() != fallback.ReasonTableVersion {
		t.Fatalf("drifted query = (%v, %q), want recompute covered with table_version", resp.GetAction(), resp.GetReason())
	}
	events := readFallbackEvents(t, eventPath)
	if len(events) != 1 || events[0].Kind != fallback.EventEnter || events[0].Reason != fallback.ReasonTableVersion {
		t.Fatalf("drift events = %+v, want enter with table_version", events)
	}

	// 修复表文件回装载成功内容：表版本更新恢复（D74），事件记恢复行，窗口外
	// 透传。
	if err := os.WriteFile(t1Path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	ts = ts.Add(2 * costtable.DefaultReloadInterval)
	resp = query()
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE || resp.GetReason() != "" {
		t.Fatalf("recovered query = (%v, %q), want passthrough not_retrievable", resp.GetAction(), resp.GetReason())
	}
	events = readFallbackEvents(t, eventPath)
	if len(events) != 2 || events[1].Kind != fallback.EventRecover || events[1].Reason != fallback.ReasonTableVersion {
		t.Fatalf("recover events = %+v, want recover with table_version", events)
	}
}

// TestQueryDecisionRecordsDriftedTableVersion 覆盖漂移期间决策记录行表版本口径
// （D84、D132）：重读失败判漂移时版本号维持最近一次成功装载值。
func TestQueryDecisionRecordsDriftedTableVersion(t *testing.T) {
	root := t.TempDir()
	version := "20260101T000101Z"
	dir := writeTableRoot(t, root, version)
	t1Path := filepath.Join(dir, "t1_fetch.json")
	raw, err := os.ReadFile(t1Path)
	if err != nil {
		t.Fatalf("read t1: %v", err)
	}
	tb, err := costtable.Load(root, version)
	if err != nil {
		t.Fatalf("load fixture: %v", err)
	}
	ts := time.Now()
	reloader := costtable.StartReloader(tb, root, version, costtable.WithReloadNow(func() time.Time { return ts }))
	if !reloader.Healthy() {
		t.Fatal("healthy after successful load")
	}

	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("unmarshal t1: %v", err)
	}
	payload["version"] = "20991231T235959Z"
	drifted, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(t1Path, append(drifted, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	ts = ts.Add(2 * costtable.DefaultReloadInterval)

	// 漂移翻转后版本号维持最近一次成功装载值（D84），决策记录行表版本同口径。
	if reloader.Healthy() {
		t.Fatal("drift should flip Healthy to false")
	}
	if v := reloader.Version(); v != version {
		t.Fatalf("version during drift = %s, want %s", v, version)
	}
}
