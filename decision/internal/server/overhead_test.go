package server

import (
	"context"
	"testing"

	"github.com/TheWor1d877/KVFerry/decision/api"
)

// TestStepTimeCacheObserveAndRead 覆盖步时间缓存的写读口径（D88、D75）：写入后
// 读到同值，零值与未写入返回 false，负值不更新。
func TestStepTimeCacheObserveAndRead(t *testing.T) {
	c := NewStepTimeCache()
	if _, ok := c.Milliseconds(); ok {
		t.Error("read on empty cache, want false")
	}
	c.Observe(30)
	if ms, ok := c.Milliseconds(); !ok || ms != 30 {
		t.Errorf("read = (%v, %v), want (30, true)", ms, ok)
	}
	c.Observe(-1)
	if ms, _ := c.Milliseconds(); ms != 30 {
		t.Errorf("read after negative observe = %v, want 30 unchanged", ms)
	}
	c.Observe(50)
	if ms, _ := c.Milliseconds(); ms != 50 {
		t.Errorf("read after update = %v, want 50", ms)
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
	steps.Observe(25)
	if ms, ok := o.DecodeStepMs(); !ok || ms != 25 {
		t.Errorf("decode step = (%v, %v), want (25, true)", ms, ok)
	}
}

// TestQueryDecisionObservesStepTime 覆盖决策查询写入缓存（D88）：请求携带的
// 钩子聚合步时间在处理后可从缓存读到。
func TestQueryDecisionObservesStepTime(t *testing.T) {
	steps := NewStepTimeCache()
	svc := NewDecisionService(WithStepTimeCache(steps))
	req := &api.DecisionQueryRequest{PrefixHashes: []string{"hash-a"}, LastAvgStepMs: 42}
	if _, err := svc.QueryDecision(context.Background(), req); err != nil {
		t.Fatalf("query: %v", err)
	}
	if ms, ok := steps.Milliseconds(); !ok || ms != 42 {
		t.Errorf("cache = (%v, %v), want (42, true)", ms, ok)
	}
}
