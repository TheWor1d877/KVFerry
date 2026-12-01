package server

import (
	"context"
	"testing"

	"github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	storageapi "github.com/TheWor1d877/KVFerry/storage/api"
)

// stubTables 是表值注入桩（D27）：本机 nvme-direct 与跨机 tcp-remote 两路径行给
// 固定表值，其余路径缺行；每 token 时间取大值让取回账小于重算账，仲裁输出取回。
type stubTables struct{}

func (stubTables) FetchPath(p arbitrate.Path) (float64, float64, bool) {
	switch p {
	case arbitrate.PathNVMeDirect:
		return 5e8, 2e-4, true
	case arbitrate.PathTCPRemote:
		return 1e8, 1e-3, true
	}
	return 0, 0, false
}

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

func arbReq(hashes ...string) *api.DecisionQueryRequest {
	return &api.DecisionQueryRequest{PrefixHashes: hashes}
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
	if got, _ := s.LastCosts(); got != 0 {
		t.Errorf("retrieve cost = %v, want 0", got)
	}
}

// TestArbiterServiceLocatesBlocksOutputsRetrieve 覆盖命中块定位与来源层选路：
// 本机登记选 nvme-direct 行、远端登记选 tcp-remote 行（D89、D91），动作输出取回
// 且块列表按层分组携带来源节点（D68）。
func TestArbiterServiceLocatesBlocksOutputsRetrieve(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", "hash-a", index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	ix.Insert("node-2", "hash-b", index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_REMOTE, Offset: 8, Length: 64})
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
	retrieve, recompute := s.LastCosts()
	if retrieve <= 0 || recompute <= 0 {
		t.Errorf("last costs = (%v, %v), want both positive", retrieve, recompute)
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
	if retrieve, recompute := s.LastCosts(); retrieve != 0 || recompute != 0 {
		t.Errorf("last costs = (%v, %v), want zero", retrieve, recompute)
	}
}

// TestArbiterServiceRebuildWindowOutputsRecompute 覆盖重建窗口开着时命中查询一律
// 未命中，请求按缺行口径输出重算（D49、R32、D92）。
func TestArbiterServiceRebuildWindowOutputsRecompute(t *testing.T) {
	ix := index.New()
	ix.Insert("node-1", "hash-a", index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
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
	ix.Insert("node-1", "hash-a", index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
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
	ix.Insert("node-1", "hash-a", index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_LOCAL, Offset: 0, Length: 64})
	ix.Insert("node-2", "hash-b", index.Record{Layer: storageapi.BlockLayer_BLOCK_LAYER_REMOTE, Offset: 8, Length: 64})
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
	retrieve, recompute := s.LastCosts()
	if retrieve <= 0 || recompute <= 0 {
		t.Errorf("last costs after enumerate = (%v, %v), want decide values kept", retrieve, recompute)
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
