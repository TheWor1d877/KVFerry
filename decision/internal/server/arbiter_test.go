package server

import (
	"context"
	"fmt"
	"math"
	"path/filepath"
	"sync"
	"testing"

	"github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/decision/internal/record"
	storageapi "github.com/TheWor1d877/KVFerry/storage/api"
)

// stubTables 是表值注入桩（D27）：同主机 tcp-loopback、跨机 tcp-remote 与直连
// nvme-direct 三路径行给固定表值，其余路径缺行；每 token 时间取大值让取回账小于
// 重算账，仲裁输出取回。
type stubTables struct{}

func (stubTables) FetchPath(p arbitrate.Path) (float64, float64, bool) {
	switch p {
	case arbitrate.PathTCPLoopback:
		return 5e8, 2e-4, true
	case arbitrate.PathTCPRemote:
		return 1e8, 1e-3, true
	case arbitrate.PathNVMeDirect:
		return 2e8, 4e-4, true
	}
	return 0, 0, false
}

func (stubTables) FetchMinBlock(arbitrate.Path) (int64, float64, bool) { return 0, 0, false }

func (stubTables) ForwardDiscount(int, int) float64 { return 0.8 }
func (stubTables) TokenTime(int64) float64          { return 1e-3 }
func (stubTables) BackwardBoost(int, int) float64   { return 1.5 }
func (stubTables) HysteresisBand() float64          { return 0.8 }

// arbForm 是仲裁适配的形态口径（D44、D53）：支持分块取回，块字节 64，每 token 8 字节。
func arbForm() index.FormConfig {
	return index.FormConfig{
		ChunkedRetrieval: true,
		BytesPerToken:    8,
		Spec:             index.Spec{BlockBytes: 64, KVPrecision: "fp16", BytesPerToken: 8},
	}
}

// newArbiterServiceWith 建立仲裁适配： querier 绑定给定索引与形态，仲裁注入桩表。
func newArbiterServiceWith(t *testing.T, ix *index.Index, arbOpts ...arbitrate.Option) *ArbiterService {
	t.Helper()
	q := index.NewQuerier(ix, index.BuildForm(arbForm()), func() bool { return false }, nil)
	return NewArbiterService(q, arbForm(), arbitrate.New(stubTables{}, arbOpts...))
}

// arbReq 按标签构造决策查询请求（D312）：块标识只带三段键链，仲裁按三段键查索引
// 定位。
func arbReq(hashes ...string) *api.DecisionQueryRequest {
	req := &api.DecisionQueryRequest{}
	for _, hash := range hashes {
		req.BlockKeys = append(req.BlockKeys, testBlockKey(hash))
	}
	return req
}

// TestArbiterServiceFormNotChunkedOutputsNotRetrievable 覆盖形态不支持分块取回时
// 输出不可取回，不进块定位与算术（D70）。
func TestArbiterServiceFormNotChunkedOutputsNotRetrievable(t *testing.T) {
	form := arbForm()
	form.ChunkedRetrieval = false
	q := index.NewQuerier(index.New(), index.BuildForm(form), func() bool { return false }, nil)
	s := NewArbiterService(q, form, arbitrate.New(stubTables{}))
	resp := s.Decide(context.Background(), arbReq("hash-a"))
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE {
		t.Fatalf("action = %v, want not_retrievable", resp.GetAction())
	}
	if resp.GetRetrieveSec() != 0 || resp.GetRecomputeSec() != 0 {
		t.Errorf("costs = (%v, %v), want zero", resp.GetRetrieveSec(), resp.GetRecomputeSec())
	}
}

// TestArbiterServiceLocatesBlocksOutputsRetrieve 覆盖命中块定位与来源层选路：
// 未注入装配期路径按 tcp 缺省，同主机登记选 tcp-loopback 行、远端登记选 tcp-remote
// 行（D89、D183），动作输出取回且块列表按层分组携带来源节点（D68）。
func TestArbiterServiceLocatesBlocksOutputsRetrieve(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKey("hash-a"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	ix.Insert("node-2", testKey("hash-b"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_REMOTE, Offset: 8, Length: 64})
	s := newArbiterServiceWith(t, ix)
	resp := s.Decide(context.Background(), arbReq("hash-a", "hash-b"))
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v reason %q, want retrieve", resp.GetAction(), resp.GetReason())
	}
	groups := map[storageapi.BlockLayer]string{}
	for _, lb := range resp.GetLayerBlocks() {
		for _, e := range lb.GetBlocks() {
			groups[lb.GetLayer()] = e.GetNodeId()
		}
	}
	if groups[storageapi.BlockLayer_BLOCK_LAYER_LOCAL] != "node-1" {
		t.Errorf("local group node = %q, want node-1", groups[storageapi.BlockLayer_BLOCK_LAYER_LOCAL])
	}
	if groups[storageapi.BlockLayer_BLOCK_LAYER_REMOTE] != "node-2" {
		t.Errorf("remote group node = %q, want node-2", groups[storageapi.BlockLayer_BLOCK_LAYER_REMOTE])
	}
	retrieve, recompute := resp.GetRetrieveSec(), resp.GetRecomputeSec()
	if retrieve <= 0 || recompute <= 0 {
		t.Errorf("response costs = (%v, %v), want both positive", retrieve, recompute)
	}
}

// TestArbiterServicePathRowsFollowTransferPath 覆盖装配期路径行映射接线（D183）：
// 跨机登记块按注入的 transfer_path 与拓扑选 rdma-hbm、rdma-pinned 或 tcp-remote
// 行；未注入直连定档按 disabled 缺省（D248），同主机登记块取 tcp-loopback 行
// （D249 的 direct 维度断言见 TestArbiterServiceDirectModeSelectsLocalRow）；
// 映射随装配期确定，决策查询期间不重读配置（D183），未注入按 tcp 缺省口径。
func TestArbiterServicePathRowsFollowTransferPath(t *testing.T) {
	cases := []struct {
		set  bool
		tp   arbitrate.TransferPath
		topo arbitrate.Topology
		want arbitrate.Path
	}{
		{set: false, want: arbitrate.PathTCPRemote},
		{set: true, tp: arbitrate.TransferTCP, topo: arbitrate.TopologyPinned, want: arbitrate.PathTCPRemote},
		{set: true, tp: arbitrate.TransferRDMA, topo: arbitrate.TopologyHBM, want: arbitrate.PathRDMAHBM},
		{set: true, tp: arbitrate.TransferRDMA, topo: arbitrate.TopologyPinned, want: arbitrate.PathRDMAPinned},
	}
	for _, c := range cases {
		q := index.NewQuerier(index.New(), index.BuildForm(arbForm()), func() bool { return false }, nil)
		var s *ArbiterService
		if c.set {
			s = NewArbiterService(q, arbForm(), arbitrate.New(stubTables{}), WithTransferPath(c.tp, c.topo))
		} else {
			s = NewArbiterService(q, arbForm(), arbitrate.New(stubTables{}))
		}
		if got := s.pathOfLayer(storageapi.BlockLayer_BLOCK_LAYER_REMOTE); got != c.want {
			t.Errorf("remote path (set=%v, tp=%q, topo=%q) = %q, want %q", c.set, c.tp, c.topo, got, c.want)
		}
		// 未注入直连定档按 disabled 缺省（D248）：同主机登记块取 tcp-loopback 行（D249）。
		if got := s.pathOfLayer(storageapi.BlockLayer_BLOCK_LAYER_LOCAL); got != arbitrate.PathTCPLoopback {
			t.Errorf("local path (set=%v, tp=%q, topo=%q, direct default disabled) = %q, want tcp-loopback", c.set, c.tp, c.topo, got)
		}
	}
}

// TestArbiterServicePathRowsFollowReplicaNode 覆盖跨机判定按登记节点身份（D300、
// D301）：storage 各节点 manifest 登记层位恒为同主机，跨机块靠登记节点与查询方
// 引擎节点（replica_id，与 storage 登记同节点名命名空间）区分——同节点按同主机
// 直连定档映射（缺省 tcp-loopback，D249），异节点按装配期路径选跨机行（缺省
// tcp-remote，D183）；层位本身跨机仍按跨机选路；replica_id 为空保持按登记层位
// 判定（D116 缺省口径），不误判。
func TestArbiterServicePathRowsFollowReplicaNode(t *testing.T) {
	q := index.NewQuerier(index.New(), index.BuildForm(arbForm()), func() bool { return false }, nil)
	s := NewArbiterService(q, arbForm(), arbitrate.New(stubTables{}))
	resident := index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Node: "node-1"}
	remote := index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_REMOTE, Node: "node-2"}
	cases := []struct {
		name      string
		rec       index.Record
		replicaID string
		want      arbitrate.Path
	}{
		{"同节点同主机登记", resident, "node-1", arbitrate.PathTCPLoopback},
		{"异节点同主机登记", resident, "node-2", arbitrate.PathTCPRemote},
		{"replica_id 为空同主机登记", resident, "", arbitrate.PathTCPLoopback},
		{"异节点跨机层位", remote, "node-1", arbitrate.PathTCPRemote},
		{"同节点跨机层位", remote, "node-2", arbitrate.PathTCPRemote},
		{"replica_id 为空跨机层位", remote, "", arbitrate.PathTCPRemote},
	}
	for _, c := range cases {
		if got := s.pathOfLayerFor(c.rec, c.replicaID); got != c.want {
			t.Errorf("%s: path = %q, want %q", c.name, got, c.want)
		}
	}
}

// TestArbiterServiceLocateMapsReplicaLayerByNode 覆盖 locate 块候选组装走节点
// 身份判定（D300）：同节点登记块在仲裁输入里映射 tcp-loopback 行，异节点登记块
// （replica_id 非空）映射 tcp-remote 行，登记节点名随候选透传。
func TestArbiterServiceLocateMapsReplicaLayerByNode(t *testing.T) {
	ix := index.New()
	ix.Insert("kvferry-dev-worker", testKey("hash-a"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	ix.Insert("kvferry-dev-worker2", testKey("hash-b"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 8, Length: 64})
	s := newArbiterServiceWith(t, ix)
	req := arbReq("hash-a", "hash-b")
	req.ReplicaId = "kvferry-dev-worker"
	in := s.locate(req)
	if len(in.Blocks) != 2 {
		t.Fatalf("blocks = %d, want 2", len(in.Blocks))
	}
	if got := in.Blocks[0].Replicas[0].Layer; got != arbitrate.PathTCPLoopback {
		t.Errorf("resident replica layer = %q, want tcp-loopback", got)
	}
	if got := in.Blocks[1].Replicas[0].Layer; got != arbitrate.PathTCPRemote {
		t.Errorf("cross-node replica layer = %q, want tcp-remote", got)
	}
	if in.Blocks[1].Replicas[0].Node != "kvferry-dev-worker2" {
		t.Errorf("cross-node replica node = %q, want kvferry-dev-worker2", in.Blocks[1].Replicas[0].Node)
	}
}

// TestArbiterServiceDirectModeSelectsLocalRow 覆盖装配期直连定档注入的映射口径
// （D248、D249）：注入 gds 与 compat 时同主机登记块取 nvme-direct 行，disabled
// 注入与未注入（缺省 disabled）取 tcp-loopback 行；跨机登记块映射不变，rdma 装
// 配下注入 gds 仍按拓扑取 rdma-hbm 行。
func TestArbiterServiceDirectModeSelectsLocalRow(t *testing.T) {
	cases := []struct {
		set       bool
		mode      arbitrate.DirectMode
		wantLocal arbitrate.Path
	}{
		{set: false, wantLocal: arbitrate.PathTCPLoopback},
		{set: true, mode: arbitrate.DirectDisabled, wantLocal: arbitrate.PathTCPLoopback},
		{set: true, mode: arbitrate.DirectGDS, wantLocal: arbitrate.PathNVMeDirect},
		{set: true, mode: arbitrate.DirectCompat, wantLocal: arbitrate.PathNVMeDirect},
	}
	for _, c := range cases {
		q := index.NewQuerier(index.New(), index.BuildForm(arbForm()), func() bool { return false }, nil)
		var s *ArbiterService
		if c.set {
			s = NewArbiterService(q, arbForm(), arbitrate.New(stubTables{}), WithDirectMode(c.mode))
		} else {
			s = NewArbiterService(q, arbForm(), arbitrate.New(stubTables{}))
		}
		if got := s.pathOfLayer(storageapi.BlockLayer_BLOCK_LAYER_LOCAL); got != c.wantLocal {
			t.Errorf("local path (set=%v, mode=%q) = %q, want %q", c.set, c.mode, got, c.wantLocal)
		}
	}
	// 跨机映射不随直连定档改变（D249）：gds 定档下 rdma 装配的跨机登记块仍取
	// rdma-hbm 行。
	q := index.NewQuerier(index.New(), index.BuildForm(arbForm()), func() bool { return false }, nil)
	s := NewArbiterService(q, arbForm(), arbitrate.New(stubTables{}),
		WithTransferPath(arbitrate.TransferRDMA, arbitrate.TopologyHBM), WithDirectMode(arbitrate.DirectGDS))
	if got := s.pathOfLayer(storageapi.BlockLayer_BLOCK_LAYER_REMOTE); got != arbitrate.PathRDMAHBM {
		t.Errorf("remote path under gds = %q, want rdma-hbm unchanged", got)
	}
}

// TestArbiterServiceDirectModeBillsNVMeDirectRow 覆盖 gds 定档下同主机登记块的
// 取回账按 nvme-direct 行计（D249）。手算：stub 表 nvme-direct 行带宽 2e8、固定
// 开销 4e-4，折扣 0.8、keep 1，有效带宽 1.6e8，取回 = 4e-4 + 64 ÷ 1.6e8 ≈ 4.004e-4
// 小于重算账（8 token × 1e-3 × 1.5 = 0.012），输出取回；disabled 定档下同块按
// tcp-loopback 行计（2e-4 + 64 ÷ 4e8），两档账目各行其行。
func TestArbiterServiceDirectModeBillsNVMeDirectRow(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKey("hash-a"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	q := index.NewQuerier(ix, index.BuildForm(arbForm()), func() bool { return false }, nil)
	s := NewArbiterService(q, arbForm(), arbitrate.New(stubTables{}), WithDirectMode(arbitrate.DirectGDS))
	resp := s.Decide(context.Background(), arbReq("hash-a"))
	want := 4e-4 + 64.0/(2e8*0.8)
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("gds action = %v reason %q, want retrieve", resp.GetAction(), resp.GetReason())
	}
	if math.Abs(resp.GetRetrieveSec()-want) > 1e-12 {
		t.Errorf("gds retrieve = %v, want %v billed by nvme-direct row", resp.GetRetrieveSec(), want)
	}
	s2 := NewArbiterService(q, arbForm(), arbitrate.New(stubTables{}), WithDirectMode(arbitrate.DirectDisabled))
	resp = s2.Decide(context.Background(), arbReq("hash-a"))
	want = 2e-4 + 64.0/(5e8*0.8)
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("disabled action = %v reason %q, want retrieve", resp.GetAction(), resp.GetReason())
	}
	if math.Abs(resp.GetRetrieveSec()-want) > 1e-12 {
		t.Errorf("disabled retrieve = %v, want %v billed by tcp-loopback row", resp.GetRetrieveSec(), want)
	}
}

// TestArbiterServiceRDMARowMissingFallsBackToRecompute 覆盖 RDMA 行缺表值的退
// 回口径（D183、D92）：rdma 装配下跨机登记块映射 rdma-hbm 行，表无该行时候选
// 缺行按 D92 输出重算，不产出无表值依据的账。
func TestArbiterServiceRDMARowMissingFallsBackToRecompute(t *testing.T) {
	ix := index.New()
	ix.Insert("node-2", testKey("hash-r"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_REMOTE, Offset: 0, Length: 64})
	q := index.NewQuerier(ix, index.BuildForm(arbForm()), func() bool { return false }, nil)
	s := NewArbiterService(q, arbForm(), arbitrate.New(stubTables{}), WithTransferPath(arbitrate.TransferRDMA, arbitrate.TopologyHBM))
	resp := s.Decide(context.Background(), arbReq("hash-r"))
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Fatalf("action = %v reason %q, want recompute when rdma row missing", resp.GetAction(), resp.GetReason())
	}
	if resp.GetReason() != arbitrate.ReasonArithmetic {
		t.Errorf("reason = %q, want %q", resp.GetReason(), arbitrate.ReasonArithmetic)
	}
	// 取回账无表值依据为 0；重算账按命中段照常计：8 token × 1e-3 × 1.5 = 0.012。
	if resp.GetRetrieveSec() != 0 {
		t.Errorf("retrieve = %v, want zero without table row", resp.GetRetrieveSec())
	}
	if math.Abs(resp.GetRecomputeSec()-0.012) > 1e-12 {
		t.Errorf("recompute = %v, want 0.012 (8 tokens × 1e-3 × 1.5)", resp.GetRecomputeSec())
	}
}

// TestArbiterServiceAllMissedOutputsRecompute 覆盖链上全部未登记时按缺行口径输出
// 重算（D92），估计耗时保持零值。
func TestArbiterServiceAllMissedOutputsRecompute(t *testing.T) {
	s := newArbiterServiceWith(t, index.New())
	resp := s.Decide(context.Background(), arbReq("hash-x"))
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Fatalf("action = %v, want recompute", resp.GetAction())
	}
	if resp.GetReason() != arbitrate.ReasonArithmetic {
		t.Errorf("reason = %q, want %q", resp.GetReason(), arbitrate.ReasonArithmetic)
	}
	if resp.GetRetrieveSec() != 0 || resp.GetRecomputeSec() != 0 {
		t.Errorf("response costs = (%v, %v), want zero", resp.GetRetrieveSec(), resp.GetRecomputeSec())
	}
}

// TestArbiterServiceRebuildWindowOutputsRecompute 覆盖重建窗口开着时命中查询一律
// 未命中，请求按缺行口径输出重算（D49、R32、D92）。
func TestArbiterServiceRebuildWindowOutputsRecompute(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKey("hash-a"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	windowOpen := true
	q := index.NewQuerier(ix, index.BuildForm(arbForm()), func() bool { return windowOpen }, nil)
	s := NewArbiterService(q, arbForm(), arbitrate.New(stubTables{}))
	resp := s.Decide(context.Background(), arbReq("hash-a"))
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Fatalf("action = %v, want recompute inside rebuild window", resp.GetAction())
	}
}

// TestArbiterServiceGearReadsThroughReportGear 覆盖档位读数槽的写读共用链路
// （D116、D117）：ReportGear 写入的槽读数经读数源进入仲裁，LastGear 透传当次
// 算账读数对账。
func TestArbiterServiceGearReadsThroughReportGear(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKey("hash-a"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	gears := NewGearSlots()
	s := newArbiterServiceWith(t, ix, arbitrate.WithGearSource(gears))
	svc := NewDecisionService(WithGearSlots(gears))
	if _, err := svc.ReportGear(context.Background(), &api.ReportGearRequest{
		ReplicaId:  "rep-1",
		GearBlocks: 2,
		FullBlocks: 8,
	}); err != nil {
		t.Fatalf("report gear: %v", err)
	}
	req := arbReq("hash-a")
	req.ReplicaId = "rep-1"
	resp := s.Decide(context.Background(), req)
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v reason %q, want retrieve", resp.GetAction(), resp.GetReason())
	}
	gearBlocks, fullBlocks := s.LastGear()
	if gearBlocks != 2 || fullBlocks != 8 {
		t.Errorf("last gear = (%d, %d), want (2, 8)", gearBlocks, fullBlocks)
	}
}

// TestArbiterServiceEnumerateRetrieveMatchesDecide 覆盖旁路枚举与正常仲裁共用
// 同一块定位（D125）：同一索引数据下枚举输出取回且块列表形状与正常仲裁（取回时）
// 逐组一致，组内块序与来源节点同口径；枚举不写最近一次裁决出口，LastCosts 保持
// 正常裁决读数（D125 估计耗时不经旁路记录）。
func TestArbiterServiceEnumerateRetrieveMatchesDecide(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKey("hash-a"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	ix.Insert("node-2", testKey("hash-b"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_REMOTE, Offset: 8, Length: 64})
	s := newArbiterServiceWith(t, ix)
	resp := s.Decide(context.Background(), arbReq("hash-a", "hash-b"))
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("decide action = %v reason %q, want retrieve baseline", resp.GetAction(), resp.GetReason())
	}
	enumResp, ok := s.EnumerateRetrieve(context.Background(), arbReq("hash-a", "hash-b"))
	if !ok || enumResp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("enumerate = (%v, %v), want retrieve listed", enumResp, ok)
	}
	blocks := 0
	for _, lb := range enumResp.GetLayerBlocks() {
		blocks += len(lb.GetBlocks())
	}
	if blocks != 2 {
		t.Fatalf("enumerate blocks = %d, want 2 located entries", blocks)
	}
	if got, want := groupsShape(enumResp), groupsShape(resp); len(got) != len(want) {
		t.Fatalf("groups = %+v, want shape %+v", got, want)
	} else {
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("group %d = %+v, want %+v", i, got[i], want[i])
			}
		}
	}
	retrieve, recompute := resp.GetRetrieveSec(), resp.GetRecomputeSec()
	if retrieve <= 0 || recompute <= 0 {
		t.Errorf("decide response costs = (%v, %v), want both positive", retrieve, recompute)
	}
	if enumResp.GetRetrieveSec() <= 0 || enumResp.GetRecomputeSec() <= 0 {
		t.Errorf("enum response costs = (%v, %v), want both positive", enumResp.GetRetrieveSec(), enumResp.GetRecomputeSec())
	}
}

// TestArbiterServiceEnumerateRetrieveMissedUnlisted 覆盖旁路枚举的不可行退化
// （D125、D70、D92）：索引无命中与形态不支持分块取回都返回未列出、响应为 nil，
// 不制造空块列表响应，由调用方退回重算语义。
func TestArbiterServiceEnumerateRetrieveMissedUnlisted(t *testing.T) {
	s := newArbiterServiceWith(t, index.New())
	if resp, ok := s.EnumerateRetrieve(context.Background(), arbReq("hash-x")); ok || resp != nil {
		t.Errorf("all missed = (%v, %v), want unlisted nil response", resp, ok)
	}
	form := arbForm()
	form.ChunkedRetrieval = false
	q := index.NewQuerier(index.New(), index.BuildForm(form), func() bool { return false }, nil)
	s2 := NewArbiterService(q, form, arbitrate.New(stubTables{}))
	if resp, ok := s2.EnumerateRetrieve(context.Background(), arbReq("hash-a")); ok || resp != nil {
		t.Errorf("form not chunked = (%v, %v), want unlisted nil response", resp, ok)
	}
}

// TestArbiterServiceInflightRateShiftsCosts 覆盖请求携带的窗口聚合速率经仲裁
// 换算进取回账（D88 快照随查询携带、D173 keep 项）：stub 表同主机行带宽 5e8 字节/秒、
// 折扣 0.8、固定开销 2e-4，块字节 64。零值账 = 2e-4 + 64 ÷ 4e8 = 2.0016e-4；
// 上报 500 字节/毫秒即 5e5 字节/秒，比例 1e-3，keep = 0.999，账 =
// 2e-4 + 64 ÷ 3.996e8 ≈ 2.0016016e-4，账变大且与手算一致；零值用例锁定现状口径。
func TestArbiterServiceInflightRateShiftsCosts(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKey("hash-a"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	s := newArbiterServiceWith(t, ix)
	resp := s.Decide(context.Background(), arbReq("hash-a"))
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("zero action = %v reason %q, want retrieve", resp.GetAction(), resp.GetReason())
	}
	zero := resp.GetRetrieveSec()
	wantZero := 2e-4 + 64.0/(5e8*0.8)
	if math.Abs(zero-wantZero) > 1e-12 {
		t.Errorf("zero retrieve = %v, want %v", zero, wantZero)
	}
	req := arbReq("hash-a")
	req.InflightBytesPerMs = 500
	resp = s.Decide(context.Background(), req)
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("rate action = %v reason %q, want retrieve", resp.GetAction(), resp.GetReason())
	}
	rate := resp.GetRetrieveSec()
	wantRate := 2e-4 + 64.0/(5e8*0.8*(1-1e-3))
	if math.Abs(rate-wantRate) > 1e-12 {
		t.Errorf("rate retrieve = %v, want %v", rate, wantRate)
	}
	if rate <= zero {
		t.Errorf("rate retrieve %v not above zero-case %v", rate, zero)
	}
}

// TestArbiterServiceHitDepthCountsHitBlocks 覆盖响应 hit_depth 记进账的命中块数
// （D67、D89）：登记哈希与请求前缀链的交集块数，未登记哈希不进账——请求链 3 项、
// 登记 2 项时 hit_depth=2，不再记请求全长。
func TestArbiterServiceHitDepthCountsHitBlocks(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKey("hash-a"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	ix.Insert("node-1", testKey("hash-b"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 64, Length: 64})
	s := newArbiterServiceWith(t, ix)
	resp := s.Decide(context.Background(), arbReq("hash-a", "hash-miss", "hash-b"))
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v reason %q, want retrieve", resp.GetAction(), resp.GetReason())
	}
	if got := resp.GetHitDepth(); got != 2 {
		t.Errorf("hit_depth = %d, want 2（命中块数，不是请求全长 3）", got)
	}
}

// TestArbiterServiceConcurrentCostsNoCrossTalk 覆盖并发决策下记录行账值不串号
// （D84）：两笔账随当次响应返回，记录行直取当次值，不经全局最近值。8 个请求
// 块数递增并发裁决，每请求的响应账值与落盘记录行账值都和自身块数的手算值一致。
func TestArbiterServiceConcurrentCostsNoCrossTalk(t *testing.T) {
	ix := index.New()
	for i := 0; i < 8; i++ {
		ix.Insert("node-1", testKey(fmt.Sprintf("hash-%d", i)), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: int64(i) * 64, Length: 64})
	}
	q := index.NewQuerier(ix, index.BuildForm(arbForm()), func() bool { return false }, nil)
	ab := NewArbiterService(q, arbForm(), arbitrate.New(stubTables{}))
	path := filepath.Join(t.TempDir(), "decision.jsonl")
	rec, err := record.Open(path)
	if err != nil {
		t.Fatalf("open recorder: %v", err)
	}
	svc := NewDecisionService(WithArbiter(ab), WithRecorder(rec))
	wantRetrieve := func(blocks int) float64 {
		return float64(blocks)*2e-4 + float64(blocks)*64.0/4e8
	}
	wantRecompute := func(blocks int) float64 { return float64(blocks) * 8 * 1e-3 * 1.5 }
	var wg sync.WaitGroup
	for n := 0; n < 8; n++ {
		wg.Add(1)
		go func(blocks int) {
			defer wg.Done()
			hashes := make([]string, blocks)
			for i := range hashes {
				hashes[i] = fmt.Sprintf("hash-%d", i)
			}
			req := arbReq(hashes...)
			req.RequestId = fmt.Sprintf("req-%d", blocks)
			resp, err := svc.QueryDecision(context.Background(), req)
			if err != nil {
				t.Errorf("query %d blocks: %v", blocks, err)
				return
			}
			if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
				t.Errorf("query %d blocks action = %v reason %q, want retrieve", blocks, resp.GetAction(), resp.GetReason())
				return
			}
			if resp.GetHitDepth() != int64(blocks) {
				t.Errorf("query %d blocks hit_depth = %d, want %d", blocks, resp.GetHitDepth(), blocks)
			}
			if math.Abs(resp.GetRetrieveSec()-wantRetrieve(blocks)) > 1e-12 {
				t.Errorf("query %d blocks retrieve = %v, want %v", blocks, resp.GetRetrieveSec(), wantRetrieve(blocks))
			}
			if math.Abs(resp.GetRecomputeSec()-wantRecompute(blocks)) > 1e-12 {
				t.Errorf("query %d blocks recompute = %v, want %v", blocks, resp.GetRecomputeSec(), wantRecompute(blocks))
			}
		}(n + 1)
	}
	wg.Wait()
	for blocks := 1; blocks <= 8; blocks++ {
		id := fmt.Sprintf("req-%d", blocks)
		got, ok := rec.Lookup(id)
		if !ok {
			t.Errorf("record %s missing", id)
			continue
		}
		if got.HitDepth != int64(blocks) {
			t.Errorf("record %s hit_depth = %d, want %d", id, got.HitDepth, blocks)
		}
		if math.Abs(got.RetrieveSec-wantRetrieve(blocks)) > 1e-12 {
			t.Errorf("record %s retrieve = %v, want %v", id, got.RetrieveSec, wantRetrieve(blocks))
		}
		if math.Abs(got.RecomputeSec-wantRecompute(blocks)) > 1e-12 {
			t.Errorf("record %s recompute = %v, want %v", id, got.RecomputeSec, wantRecompute(blocks))
		}
	}
}

// probeTables 是已知答案探针的实测口径表桩（D27）：0.78 GiB/s 共享带宽、固定
// 开销 1e-3、折扣 0.8、每 token 时间 1.85e-7、反向增幅 1.5、迟滞带 0.8，两笔账
// 同量级，复刻 bulk 判重算排查场景的表口径。
type probeTables struct{}

func (probeTables) FetchPath(arbitrate.Path) (float64, float64, bool) {
	return 8.37e8, 1e-3, true
}

func (probeTables) FetchMinBlock(arbitrate.Path) (int64, float64, bool) { return 0, 0, false }

func (probeTables) ForwardDiscount(int, int) float64 { return 0.8 }
func (probeTables) TokenTime(int64) float64          { return 1.85e-7 }
func (probeTables) BackwardBoost(int, int) float64   { return 1.5 }
func (probeTables) HysteresisBand() float64          { return 0.8 }

// TestArbiterServiceKnownAnswerProbeRecompute 是已知答案探针（排查回归锚）：
// hit_depth=31、bulk 并发（queue=4、窗口无样本）场景。固定开销按块请求计
// （D62）：31 块各付 1e-3，取回账 ≈ 3.4034e-2 大于重算账 ≈ 4.4045e-3，判重算。
// 修复前固定开销按来源节点只计一次，取回账 ≈ 4.0338e-3，会把该场景误判取回。
// 手算：31 块 × 65536 字节 = 2031616 字节；取回 = 31 × 1e-3 + 2031616 ÷ 6.696e8
// ≈ 3.4034e-2；重算 = 31 × 512 token × 1.85e-7 × 1.5 ≈ 4.4045e-3。
func TestArbiterServiceKnownAnswerProbeRecompute(t *testing.T) {
	ix := index.New()
	hashes := make([]string, 31)
	for i := range hashes {
		hashes[i] = fmt.Sprintf("hash-%02d", i)
		ix.Insert("node-1", testKey(hashes[i]), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: int64(i) * 65536, Length: 65536})
	}
	form := index.FormConfig{
		ChunkedRetrieval: true,
		BytesPerToken:    128,
		Spec:             index.Spec{BlockBytes: 65536, KVPrecision: "fp16", BytesPerToken: 128},
	}
	q := index.NewQuerier(ix, index.BuildForm(form), func() bool { return false }, nil)
	s := NewArbiterService(q, form, arbitrate.New(probeTables{}))
	req := arbReq(hashes...)
	req.QueueLength = 4
	resp := s.Decide(context.Background(), req)
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Fatalf("action = %v reason %q, want recompute", resp.GetAction(), resp.GetReason())
	}
	if got := resp.GetHitDepth(); got != 31 {
		t.Errorf("hit_depth = %d, want 31", got)
	}
	wantRetrieve := 31.0*1e-3 + 31.0*65536.0/(8.37e8*0.8)
	if math.Abs(resp.GetRetrieveSec()-wantRetrieve) > 1e-12 {
		t.Errorf("retrieve = %v, want %v", resp.GetRetrieveSec(), wantRetrieve)
	}
	wantRecompute := 31.0 * (65536.0 / 128.0) * 1.85e-7 * 1.5
	if math.Abs(resp.GetRecomputeSec()-wantRecompute) > 1e-12 {
		t.Errorf("recompute = %v, want %v", resp.GetRecomputeSec(), wantRecompute)
	}
	if resp.GetRetrieveSec() <= resp.GetRecomputeSec() {
		t.Errorf("retrieve %v not above recompute %v", resp.GetRetrieveSec(), resp.GetRecomputeSec())
	}
}

// TestArbiterServiceSegmentsLocateResidentOnly 覆盖段模式定位与版本回显（D264）：
// 段按前缀内绝对块号定位，含位图缺失块的段不出现在响应，驻留段输出取回动作、
// 来源层与绝对期限，位图版本原样透传。
func TestArbiterServiceSegmentsLocateResidentOnly(t *testing.T) {
	ix := index.New()
	for _, hash := range []string{"h0", "h1", "h2", "h3"} {
		ix.Insert("node-1", testKey(hash), index.Record{
			Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64,
		})
	}
	s := newArbiterServiceWith(t, ix)
	req := &api.DecisionQueryRequest{
		BlockKeys:     keysFor([]string{"h0", "h1", "h2", "h3"}),
		HitBitmap:     []byte{0x0d}, // 块 0、2、3 驻留
		BitmapBlocks:  4,
		BitmapVersion: 9,
		Segments: []*api.SegmentRange{
			{StartBlock: 0, BlockCount: 2},
			{StartBlock: 2, BlockCount: 2},
		},
	}
	resp := s.Decide(context.Background(), req)
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v, want retrieve", resp.GetAction())
	}
	if len(resp.GetSegments()) != 1 {
		t.Fatalf("segments = %+v, want only resident segment 2+2", resp.GetSegments())
	}
	seg := resp.GetSegments()[0]
	if seg.GetStartBlock() != 2 || seg.GetBlockCount() != 2 {
		t.Errorf("segment = %d+%d, want 2+2", seg.GetStartBlock(), seg.GetBlockCount())
	}
	if seg.GetAction() != api.SegmentAction_SEGMENT_ACTION_RETRIEVE {
		t.Errorf("action = %v, want retrieve", seg.GetAction())
	}
	if seg.GetBitmapVersion() != 9 {
		t.Errorf("bitmap_version = %d, want 9", seg.GetBitmapVersion())
	}
	if seg.GetLayer() != "local" {
		t.Errorf("layer = %q, want local", seg.GetLayer())
	}
	if seg.GetDeadlineMs() <= 0 {
		t.Errorf("deadline = %d, want positive absolute ms", seg.GetDeadlineMs())
	}
	if resp.GetHitDepth() != 3 {
		t.Errorf("hit_depth = %d, want 3", resp.GetHitDepth())
	}
}

// TestArbiterServiceEmptyBitmapKeepsContinuous 覆盖位图为空时保持既有连续前缀
// 行为（D264）：段字段不触发段模式，响应仍按块列表输出。
func TestArbiterServiceEmptyBitmapKeepsContinuous(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKey("h0"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	ix.Insert("node-1", testKey("h1"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 64, Length: 64})
	s := newArbiterServiceWith(t, ix)
	resp := s.Decide(context.Background(), &api.DecisionQueryRequest{
		BlockKeys: keysFor([]string{"h0", "h1"}),
		Segments:  []*api.SegmentRange{{StartBlock: 0, BlockCount: 2}},
	})
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v, want retrieve", resp.GetAction())
	}
	if len(resp.GetSegments()) != 0 {
		t.Errorf("segments = %+v, want empty continuous response", resp.GetSegments())
	}
	if len(resp.GetLayerBlocks()) == 0 {
		t.Errorf("layer_blocks empty, want continuous block list")
	}
}

// TestArbiterServiceSegmentsAdmitRemoteMissedBlocks 覆盖位图缺失块的跨机候选进
// 段裁决（D303）：块被 sink 下沉远端后本机副本已驱逐，位图 miss、索引登记只剩
// 远端节点，replica_id 非空时跨机候选进段裁决并按 tcp-remote 账，段输出取回与
// remote 层，命中数含跨机块。
func TestArbiterServiceSegmentsAdmitRemoteMissedBlocks(t *testing.T) {
	ix := index.New()
	for _, hash := range []string{"h0", "h1"} {
		ix.Insert("node-2", testKey(hash), index.Record{
			Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64,
		})
	}
	s := newArbiterServiceWith(t, ix)
	req := &api.DecisionQueryRequest{
		BlockKeys:     keysFor([]string{"h0", "h1"}),
		ReplicaId:     "node-1",
		HitBitmap:     []byte{0x00}, // 两块本机位图 miss（本机副本已驱逐）
		BitmapBlocks:  2,
		BitmapVersion: 7,
		Segments:      []*api.SegmentRange{{StartBlock: 0, BlockCount: 2}},
	}
	resp := s.Decide(context.Background(), req)
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v, want retrieve", resp.GetAction())
	}
	if len(resp.GetSegments()) != 1 {
		t.Fatalf("segments = %+v, want remote miss segment 0+2", resp.GetSegments())
	}
	seg := resp.GetSegments()[0]
	if seg.GetStartBlock() != 0 || seg.GetBlockCount() != 2 {
		t.Errorf("segment = %d+%d, want 0+2", seg.GetStartBlock(), seg.GetBlockCount())
	}
	if seg.GetAction() != api.SegmentAction_SEGMENT_ACTION_RETRIEVE {
		t.Errorf("action = %v, want retrieve", seg.GetAction())
	}
	if seg.GetLayer() != "remote" {
		t.Errorf("layer = %q, want remote", seg.GetLayer())
	}
	if seg.GetDeadlineMs() <= 0 {
		t.Errorf("deadline = %d, want positive absolute ms", seg.GetDeadlineMs())
	}
	if resp.GetHitDepth() != 2 {
		t.Errorf("hit_depth = %d, want 2", resp.GetHitDepth())
	}
}

// TestArbiterServiceSegmentsMixedResidentAndRemoteMiss 覆盖混合段的驻留判定放宽
// （D303）：段内本机置位块与位图 miss 跨机块并存，segmentResident 放行，段输出
// 取回，来源层取首组本机路径标签。
func TestArbiterServiceSegmentsMixedResidentAndRemoteMiss(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKey("h0"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	ix.Insert("node-2", testKey("h1"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 64, Length: 64})
	s := newArbiterServiceWith(t, ix)
	req := &api.DecisionQueryRequest{
		BlockKeys:     keysFor([]string{"h0", "h1"}),
		ReplicaId:     "node-1",
		HitBitmap:     []byte{0x01}, // 块 0 驻留，块 1 位图 miss（sink 远端）
		BitmapBlocks:  2,
		BitmapVersion: 3,
		Segments:      []*api.SegmentRange{{StartBlock: 0, BlockCount: 2}},
	}
	resp := s.Decide(context.Background(), req)
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v, want retrieve", resp.GetAction())
	}
	if len(resp.GetSegments()) != 1 {
		t.Fatalf("segments = %+v, want mixed segment 0+2", resp.GetSegments())
	}
	seg := resp.GetSegments()[0]
	if seg.GetAction() != api.SegmentAction_SEGMENT_ACTION_RETRIEVE {
		t.Errorf("action = %v, want retrieve", seg.GetAction())
	}
	if seg.GetLayer() != "local" {
		t.Errorf("layer = %q, want local", seg.GetLayer())
	}
	if seg.GetDeadlineMs() <= 0 {
		t.Errorf("deadline = %d, want positive absolute ms", seg.GetDeadlineMs())
	}
	if resp.GetHitDepth() != 2 {
		t.Errorf("hit_depth = %d, want 2", resp.GetHitDepth())
	}
}

// TestArbiterServiceSegmentsDropStaleLocalMisses 覆盖索引过期保护（D303）：位图
// miss 块索引只剩本机登记（本机实际已驱逐），不进候选，段按缺失段丢弃，整批
// 输出重算。
func TestArbiterServiceSegmentsDropStaleLocalMisses(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKey("h0"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	ix.Insert("node-1", testKey("h1"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 64, Length: 64})
	s := newArbiterServiceWith(t, ix)
	req := &api.DecisionQueryRequest{
		BlockKeys:     keysFor([]string{"h0", "h1"}),
		ReplicaId:     "node-1",
		HitBitmap:     []byte{0x01}, // 块 1 位图 miss 且索引只剩本机登记
		BitmapBlocks:  2,
		BitmapVersion: 3,
		Segments:      []*api.SegmentRange{{StartBlock: 0, BlockCount: 2}},
	}
	resp := s.Decide(context.Background(), req)
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Fatalf("action = %v, want recompute", resp.GetAction())
	}
	if len(resp.GetSegments()) != 0 {
		t.Errorf("segments = %+v, want none", resp.GetSegments())
	}

}

// TestArbiterServiceSegmentsMissedBlocksNeedReplicaID 覆盖缺 replica_id 部署的
// 误判保护（D303）：replica_id 为空时位图 miss 块不进候选（维持位图缺失不进
// 候选的现状口径），段按缺失段丢弃。
func TestArbiterServiceSegmentsMissedBlocksNeedReplicaID(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKey("h0"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	ix.Insert("node-2", testKey("h1"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 64, Length: 64})
	s := newArbiterServiceWith(t, ix)
	req := &api.DecisionQueryRequest{
		BlockKeys:     keysFor([]string{"h0", "h1"}),
		HitBitmap:     []byte{0x01}, // 块 1 位图 miss，无 replica_id
		BitmapBlocks:  2,
		BitmapVersion: 3,
		Segments:      []*api.SegmentRange{{StartBlock: 0, BlockCount: 2}},
	}
	resp := s.Decide(context.Background(), req)
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
		t.Fatalf("action = %v, want recompute", resp.GetAction())
	}
	if len(resp.GetSegments()) != 0 {
		t.Errorf("segments = %+v, want none", resp.GetSegments())
	}
}

// shardsTP2 返回 TP=2 的布局分片集（pp、dcp 取零，tp 取 0 与 1），顺序固定（PDM2）。
func shardsTP2() []*storageapi.ShardId {
	return []*storageapi.ShardId{{TpRank: 0}, {TpRank: 1}}
}

// shardReq 按标签链与布局分片集构造决策查询请求（PDM2）：块键分片取分片集首项，
// 逻辑块按集合展开由服务端完成，请求只携带块键与分片集。
func layoutShardReq(shards []*storageapi.ShardId, labels ...string) *api.DecisionQueryRequest {
	req := &api.DecisionQueryRequest{Shards: shards}
	for _, label := range labels {
		key := testKey(label)
		if len(shards) > 0 {
			key = key.WithShard(shards[0].GetPpRank(), shards[0].GetDcpRank(), shards[0].GetTpRank())
		}
		req.BlockKeys = append(req.BlockKeys, key.ToBlockKey())
	}
	return req
}

// blockEntries 按层分组顺序收集响应里的全部块条目，供逐逻辑块断言分片来源（PDM2）。
func blockEntries(resp *api.DecisionQueryResponse) []*api.BlockEntry {
	var out []*api.BlockEntry
	for _, lb := range resp.GetLayerBlocks() {
		out = append(out, lb.GetBlocks()...)
	}
	return out
}

// TestArbiterServiceSingleShardKeepsSinglePlacement 覆盖布局分片集缺省的单分片回归
// （PDM2）：不带 shards 时每个逻辑块按块键自带分片查索引，响应每块一条分片来源，
// 分片号与块键一致，命中深度与取回账维持单分片口径。
// 手算：同主机块按 tcp-loopback 行（5e8、2e-4），有效带宽系数 0.8，
// 取回 = 2e-4 + 64 ÷ 4e8 = 2.0016e-4；重算 = 8 token × 1e-3 × 1.5 = 0.012。
func TestArbiterServiceSingleShardKeepsSinglePlacement(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKey("hash-a"), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	s := newArbiterServiceWith(t, ix)
	resp := s.Decide(context.Background(), arbReq("hash-a"))
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v reason %q, want retrieve", resp.GetAction(), resp.GetReason())
	}
	entries := blockEntries(resp)
	if len(entries) != 1 || resp.GetHitDepth() != 1 {
		t.Fatalf("entries = %d, hit_depth = %d, want 1/1", len(entries), resp.GetHitDepth())
	}
	shards := entries[0].GetShards()
	if len(shards) != 1 {
		t.Fatalf("placements = %+v, want 单分片一条", shards)
	}
	shard := shards[0]
	if shard.GetShardId().GetPpRank() != 0 || shard.GetShardId().GetDcpRank() != 0 || shard.GetShardId().GetTpRank() != 0 {
		t.Errorf("shard_id = %+v, want 块键自带零分片", shard.GetShardId())
	}
	if shard.GetNodeId() != "node-1" || shard.GetLayer() != storageapi.BlockLayer_BLOCK_LAYER_LOCAL {
		t.Errorf("placement = (%q, %v), want node-1/local", shard.GetNodeId(), shard.GetLayer())
	}
	if entries[0].GetNodeId() != "node-1" {
		t.Errorf("entry node = %q, want node-1", entries[0].GetNodeId())
	}
	if math.Abs(resp.GetRetrieveSec()-2.0016e-4) > 1e-12 {
		t.Errorf("retrieve = %v, want 2.0016e-4", resp.GetRetrieveSec())
	}
	if math.Abs(resp.GetRecomputeSec()-0.012) > 1e-12 {
		t.Errorf("recompute = %v, want 0.012", resp.GetRecomputeSec())
	}
}

// TestArbiterServiceAllShardsHitOneBlockEntry 覆盖 TP=2 两分片全命中的响应口径
// （PDM2）：一个逻辑块展开成两个分片逐片查索引，全部分片都有副本时输出一条块条目，
// 条目携带两个分片的来源节点；命中深度按逻辑块计 1，不按分片计 2。
// 手算：两分片同在 node-1 走 tcp-loopback 行，固定开销取该节点最大值 2e-4 各计
// 一次，取回 = 2 × 2e-4 + 2 × 64 ÷ 4e8 = 4.0032e-4；重算仍按单分片块字节计 0.012。
func TestArbiterServiceAllShardsHitOneBlockEntry(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKeyShard("hash-a", 0, 0, 0), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	ix.Insert("node-1", testKeyShard("hash-a", 0, 0, 1), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 64, Length: 64})
	s := newArbiterServiceWith(t, ix)
	resp := s.Decide(context.Background(), layoutShardReq(shardsTP2(), "hash-a"))
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v reason %q, want retrieve", resp.GetAction(), resp.GetReason())
	}
	entries := blockEntries(resp)
	if len(entries) != 1 {
		t.Fatalf("entries = %d, want 1（按逻辑块一条）", len(entries))
	}
	if got := resp.GetHitDepth(); got != 1 {
		t.Errorf("hit_depth = %d, want 1（命中深度按逻辑块计）", got)
	}
	shards := entries[0].GetShards()
	if len(shards) != 2 {
		t.Fatalf("placements = %+v, want 两条分片来源", shards)
	}
	for i, want := range []uint32{0, 1} {
		if shards[i].GetShardId().GetTpRank() != want {
			t.Errorf("placement[%d] shard tp = %d, want %d（顺序与请求分片集一致）", i, shards[i].GetShardId().GetTpRank(), want)
		}
		if shards[i].GetNodeId() != "node-1" {
			t.Errorf("placement[%d] node = %q, want node-1", i, shards[i].GetNodeId())
		}
		if shards[i].GetLayer() != storageapi.BlockLayer_BLOCK_LAYER_LOCAL {
			t.Errorf("placement[%d] layer = %v, want local", i, shards[i].GetLayer())
		}
	}
	if math.Abs(resp.GetRetrieveSec()-4.0032e-4) > 1e-12 {
		t.Errorf("retrieve = %v, want 4.0032e-4（两分片各计固定开销与字节项）", resp.GetRetrieveSec())
	}
	if math.Abs(resp.GetRecomputeSec()-0.012) > 1e-12 {
		t.Errorf("recompute = %v, want 0.012（不随分片数放大）", resp.GetRecomputeSec())
	}
}

// TestArbiterServiceMissingShardDropsBlock 覆盖分片缺一即整块不命中（PDM2）：两分片
// 只登记一个、或登记后删除一个，逻辑块都不算命中；前缀中段块缺分片时按截断口径
// 只保留前面的完整逻辑块，命中深度按逻辑块计。
func TestArbiterServiceMissingShardDropsBlock(t *testing.T) {
	cases := []struct {
		name  string
		setup func(ix *index.Index)
		want  int64
	}{
		{
			name: "missing from the start",
			setup: func(ix *index.Index) {
				ix.Insert("node-1", testKeyShard("hash-a", 0, 0, 0), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
			},
			want: 0,
		},
		{
			name: "evicted after both registered",
			setup: func(ix *index.Index) {
				key := testKeyShard("hash-a", 0, 0, 1)
				ix.Insert("node-1", testKeyShard("hash-a", 0, 0, 0), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
				ix.Insert("node-1", key, index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 64, Length: 64})
				ix.Delete("node-1", key)
			},
			want: 0,
		},
		{
			name: "prefix keeps complete blocks only",
			setup: func(ix *index.Index) {
				ix.Insert("node-1", testKeyShard("hash-a", 0, 0, 0), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
				ix.Insert("node-1", testKeyShard("hash-a", 0, 0, 1), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 64, Length: 64})
				ix.Insert("node-1", testKeyShard("hash-b", 0, 0, 0), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 128, Length: 64})
			},
			want: 1,
		},
	}
	for _, tc := range cases {
		ix := index.New()
		tc.setup(ix)
		s := newArbiterServiceWith(t, ix)
		resp := s.Decide(context.Background(), layoutShardReq(shardsTP2(), "hash-a", "hash-b"))
		if got := resp.GetHitDepth(); got != tc.want {
			t.Errorf("%s: hit_depth = %d, want %d", tc.name, got, tc.want)
		}
		entries := blockEntries(resp)
		if int64(len(entries)) != tc.want {
			t.Errorf("%s: entries = %d, want %d", tc.name, len(entries), tc.want)
		}
		if tc.want == 0 && resp.GetAction() != api.DecisionAction_DECISION_ACTION_RECOMPUTE {
			t.Errorf("%s: action = %v, want recompute", tc.name, resp.GetAction())
		}
	}
}

// TestArbiterServiceShardsPickOwnSourceNode 覆盖分片各选各的来源节点（PDM2）：两分片
// 落不同节点时，块条目的分片来源节点分别正确——同主机分片走 tcp-loopback 行，
// 跨机分片走 tcp-remote 行，条目 node_id 取首分片的来源节点。
// 手算：固定开销 2e-4 + 1e-3，字节项 64 ÷ 4e8 + 64 ÷ 8e7，取回 = 1.20096e-3。
func TestArbiterServiceShardsPickOwnSourceNode(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", testKeyShard("hash-a", 0, 0, 0), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	ix.Insert("node-2", testKeyShard("hash-a", 0, 0, 1), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_REMOTE, Offset: 64, Length: 64})
	s := newArbiterServiceWith(t, ix)
	resp := s.Decide(context.Background(), layoutShardReq(shardsTP2(), "hash-a"))
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v reason %q, want retrieve", resp.GetAction(), resp.GetReason())
	}
	entries := blockEntries(resp)
	if len(entries) != 1 {
		t.Fatalf("entries = %d, want 1（按逻辑块一条）", len(entries))
	}
	shards := entries[0].GetShards()
	if len(shards) != 2 {
		t.Fatalf("placements = %+v, want 两条分片来源", shards)
	}
	if shards[0].GetNodeId() != "node-1" || shards[0].GetLayer() != storageapi.BlockLayer_BLOCK_LAYER_LOCAL {
		t.Errorf("shard tp=0 = (%q, %v), want node-1/local", shards[0].GetNodeId(), shards[0].GetLayer())
	}
	if shards[1].GetNodeId() != "node-2" || shards[1].GetLayer() != storageapi.BlockLayer_BLOCK_LAYER_REMOTE {
		t.Errorf("shard tp=1 = (%q, %v), want node-2/remote", shards[1].GetNodeId(), shards[1].GetLayer())
	}
	if entries[0].GetNodeId() != "node-1" {
		t.Errorf("entry node = %q, want 首分片来源 node-1", entries[0].GetNodeId())
	}
	if len(resp.GetLayerBlocks()) != 1 || resp.GetLayerBlocks()[0].GetLayer() != storageapi.BlockLayer_BLOCK_LAYER_LOCAL {
		t.Errorf("layer blocks = %+v, want 一条按首分片层分组", resp.GetLayerBlocks())
	}
	if math.Abs(resp.GetRetrieveSec()-1.20096e-3) > 1e-12 {
		t.Errorf("retrieve = %v, want 1.20096e-3（两分片各按自身路径计）", resp.GetRetrieveSec())
	}
}

// TestArbiterServiceHitDepthCountsLogicalBlocks 覆盖命中深度与命中字节按逻辑块计量
// （PDM2）：两个逻辑块各两个分片全部命中时命中深度为 2 而不是 4，块列表两条、每条
// 两个分片来源；取回账按四个分片累加，重算账仍按两个单分片块计。
// 手算：取回 = 4 × 2e-4 + 4 × 64 ÷ 4e8 = 8.0064e-4；重算 = 2 × 8 token × 1e-3 ×
// 1.5 = 0.024。
func TestArbiterServiceHitDepthCountsLogicalBlocks(t *testing.T) {
	ix := index.New()
	for i, label := range []string{"hash-a", "hash-b"} {
		offset := int64(i * 128)
		ix.Insert("node-1", testKeyShard(label, 0, 0, 0), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: offset, Length: 64})
		ix.Insert("node-1", testKeyShard(label, 0, 0, 1), index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: offset + 64, Length: 64})
	}
	s := newArbiterServiceWith(t, ix)
	resp := s.Decide(context.Background(), layoutShardReq(shardsTP2(), "hash-a", "hash-b"))
	if resp.GetAction() != api.DecisionAction_DECISION_ACTION_RETRIEVE {
		t.Fatalf("action = %v reason %q, want retrieve", resp.GetAction(), resp.GetReason())
	}
	if got := resp.GetHitDepth(); got != 2 {
		t.Errorf("hit_depth = %d, want 2（按逻辑块计，不按分片计 4）", got)
	}
	entries := blockEntries(resp)
	if len(entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(entries))
	}
	for i, entry := range entries {
		if len(entry.GetShards()) != 2 {
			t.Errorf("entry %d placements = %+v, want 两条", i, entry.GetShards())
		}
	}
	if math.Abs(resp.GetRetrieveSec()-8.0064e-4) > 1e-12 {
		t.Errorf("retrieve = %v, want 8.0064e-4（四个分片累加）", resp.GetRetrieveSec())
	}
	if math.Abs(resp.GetRecomputeSec()-0.024) > 1e-12 {
		t.Errorf("recompute = %v, want 0.024（两个单分片块）", resp.GetRecomputeSec())
	}
}
