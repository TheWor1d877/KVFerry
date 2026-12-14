package server

import (
	"context"
	"testing"

	"github.com/TheWor1d877/KVFerry/decision/api"
)

// TestStepTimeCacheObserveAndRead 覆盖步时间缓存的写读口径（D88、D75、D136）：
// p50 与平均写入后优先读到 p50 同值，零值与未写入返回 false，负值不更新。
func TestStepTimeCacheObserveAndRead(t *testing.T) {
	c := NewStepTimeCache()
	if _, ok := c.Milliseconds(); ok {
		t.Error("read on empty cache, want false")
	}
	c.Observe(30, 30)
	if ms, ok := c.Milliseconds(); !ok || ms != 30 {
		t.Errorf("read = (%v, %v), want (30, true)", ms, ok)
	}
	c.Observe(-1, 30)
	if ms, _ := c.Milliseconds(); ms != 30 {
		t.Errorf("read after negative observe = %v, want 30 unchanged", ms)
	}
	c.Observe(30, -1)
	if ms, _ := c.Milliseconds(); ms != 30 {
		t.Errorf("read after negative avg observe = %v, want 30 unchanged", ms)
	}
	c.Observe(50, 50)
	if ms, _ := c.Milliseconds(); ms != 50 {
		t.Errorf("read after update = %v, want 50", ms)
	}
}

// TestStepTimeCachePrefersP50 覆盖 p50 优先与回落口径（D136）：有 p50 样本读
// p50（毫秒小数不截断），无 p50 样本回落平均，两者皆无数据返回 false。
func TestStepTimeCachePrefersP50(t *testing.T) {
	c := NewStepTimeCache()
	if _, ok := c.Milliseconds(); ok {
		t.Error("read on empty cache, want false")
	}
	c.Observe(0, 42)
	if ms, ok := c.Milliseconds(); !ok || ms != 42 {
		t.Errorf("fallback to avg = (%v, %v), want (42, true)", ms, ok)
	}
	c.Observe(1.37, 42)
	if ms, ok := c.Milliseconds(); !ok || ms != 1.37 {
		t.Errorf("p50 preferred = (%v, %v), want (1.37, true)", ms, ok)
	}
	c.Observe(1.37, 0)
	if ms, ok := c.Milliseconds(); !ok || ms != 1.37 {
		t.Errorf("p50 without avg = (%v, %v), want (1.37, true)", ms, ok)
	}
}

// TestOverheadOfNilDependencies 覆盖适配的零值安全（D75）：表与缓存未注入时
// 三路查询均返回 false，开销判据跳过。
func TestOverheadOfNilDependencies(t *testing.T) {
	o := OverheadOf(nil, nil)
	if _, ok := o.LookupBaselineMs(); ok {
		t.Error("lookup baseline on nil tables, want false")
	}
	if _, ok := o.RPCBaselineMs(); ok {
		t.Error("rpc baseline on nil tables, want false")
	}
	if _, ok := o.DecodeStepMs(); ok {
		t.Error("decode step on nil cache, want false")
	}
}

// TestOverheadOfStepsTransparency 覆盖步时间透传（D88）：缓存有值时适配读数
// 返回同值，无数据时返回 false。
func TestOverheadOfStepsTransparency(t *testing.T) {
	steps := NewStepTimeCache()
	o := OverheadOf(nil, steps)
	if _, ok := o.DecodeStepMs(); ok {
		t.Error("decode step on empty cache, want false")
	}
	steps.Observe(25, 25)
	if ms, ok := o.DecodeStepMs(); !ok || ms != 25 {
		t.Errorf("decode step = (%v, %v), want (25, true)", ms, ok)
	}
}

// TestOverheadOfStepsPrefersP50 覆盖开销判据的 p50 优先与回落（D136）：缓存
// 只有平均读数时 DecodeStepMs 回落平均，有 p50 读数时返回 p50。
func TestOverheadOfStepsPrefersP50(t *testing.T) {
	steps := NewStepTimeCache()
	o := OverheadOf(nil, steps)
	steps.Observe(0, 30)
	if ms, ok := o.DecodeStepMs(); !ok || ms != 30 {
		t.Errorf("decode step fallback = (%v, %v), want (30, true)", ms, ok)
	}
	steps.Observe(7.5, 30)
	if ms, ok := o.DecodeStepMs(); !ok || ms != 7.5 {
		t.Errorf("decode step p50 = (%v, %v), want (7.5, true)", ms, ok)
	}
}

// TestQueryDecisionObservesStepTime 覆盖决策查询写入缓存（D88、D136）：请求只
// 携带平均步时间（无 p50 样本）时缓存回落平均口径可读到。
func TestQueryDecisionObservesStepTime(t *testing.T) {
	steps := NewStepTimeCache()
	svc := NewDecisionService(WithStepTimeCache(steps))
	req := &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}), LastAvgStepMs: 42}
	if _, err := svc.QueryDecision(context.Background(), req); err != nil {
		t.Fatalf("query: %v", err)
	}
	if ms, ok := steps.Milliseconds(); !ok || ms != 42 {
		t.Errorf("cache = (%v, %v), want (42, true)", ms, ok)
	}
}

// TestQueryDecisionObservesStepP50 覆盖决策查询写入 p50（D136）：请求携带
// last_step_p50_ms 时缓存优先返回 p50 毫秒小数。
func TestQueryDecisionObservesStepP50(t *testing.T) {
	steps := NewStepTimeCache()
	svc := NewDecisionService(WithStepTimeCache(steps))
	req := &api.DecisionQueryRequest{
		PrefixHashes: []string{"hash-a"}, BlockKeys: keysFor([]string{"hash-a"}),
		LastAvgStepMs: 42,
		LastStepP50Ms: 1.37,
	}
	if _, err := svc.QueryDecision(context.Background(), req); err != nil {
		t.Fatalf("query: %v", err)
	}
	if ms, ok := steps.Milliseconds(); !ok || ms != 1.37 {
		t.Errorf("cache = (%v, %v), want (1.37, true)", ms, ok)
	}
}
