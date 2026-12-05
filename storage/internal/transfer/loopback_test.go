package transfer

import (
	"testing"

	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
)

// TestLoopbackVerbsRegisterReleaseCycles 覆盖回环注册与释放（D121、D184）：
// 注册回递增地址与 rkey，配额放不下按注册失败返回，释放后配额回落可再注册。
func TestLoopbackVerbsRegisterReleaseCycles(t *testing.T) {
	verbs, region, err := NewLoopbackAssembler().Assemble(80)
	if err != nil {
		t.Fatalf("assemble: %v", err)
	}
	defer func() { _ = verbs.Close() }()
	if region.Bytes != 80 || region.Addr != loopbackBaseAddr {
		t.Fatalf("region = %+v, want base %d with 80 bytes", region, loopbackBaseAddr)
	}

	first, err := verbs.Register(make([]byte, 40))
	if err != nil {
		t.Fatalf("register first: %v", err)
	}
	if first.Addr == 0 || first.RKey == 0 {
		t.Fatalf("first region = %+v, want non-zero addr and rkey", first)
	}
	second, err := verbs.Register(make([]byte, 40))
	if err != nil {
		t.Fatalf("register second: %v", err)
	}
	if second.Addr == first.Addr || second.RKey <= first.RKey {
		t.Fatalf("second = %+v vs first = %+v, want distinct addr with increasing rkey", second, first)
	}
	if _, err := verbs.Register(make([]byte, 40)); err == nil {
		t.Fatal("register over quota must fail")
	}
	if err := verbs.Unregister(first); err != nil {
		t.Fatalf("unregister: %v", err)
	}
	reused, err := verbs.Register(make([]byte, 40))
	if err != nil {
		t.Fatalf("register after release: %v", err)
	}
	if reused.Addr == 0 || reused.RKey <= second.RKey {
		t.Fatalf("reused region = %+v, want non-zero addr with increasing rkey", reused)
	}
	if err := verbs.Unregister(cache.Region{Addr: 0xDEAD}); err != nil {
		t.Fatalf("unregister unknown addr: %v", err)
	}
}

// TestLoopbackAssemblerRejectsInvalidBytes 覆盖暂存字节数校验（D121）：
// 非正数按装配失败返回，不建通道。
func TestLoopbackAssemblerRejectsInvalidBytes(t *testing.T) {
	if _, _, err := NewLoopbackAssembler().Assemble(0); err == nil {
		t.Fatal("assemble with 0 bytes must fail")
	}
}
