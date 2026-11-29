package main

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/pin"
	"github.com/TheWor1d877/KVFerry/storage/internal/remote"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// fakeSegments 是段层替身：块哈希到块字节，drop 记录回收调用（D50）。
type fakeSegments struct {
	mu    sync.Mutex
	data  map[string][]byte
	drops []string
}

func newFakeSegments(data map[string][]byte) *fakeSegments {
	return &fakeSegments{data: data}
}

func (f *fakeSegments) get(blockHash string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.data[blockHash]
	return d, ok
}

func (f *fakeSegments) drop(blockHash string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.drops = append(f.drops, blockHash)
	delete(f.data, blockHash)
}

func (f *fakeSegments) dropped() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.drops...)
}

// fakeRemote 记录下沉调用并按脚本回结果（D50、D51）。
type fakeRemote struct {
	mu      sync.Mutex
	hashes  []string
	datas   [][]byte
	outcome remote.Outcome
	err     error
}

func (f *fakeRemote) sink(_ context.Context, blockHash string, data []byte) (remote.Outcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hashes = append(f.hashes, blockHash)
	f.datas = append(f.datas, data)
	return f.outcome, f.err
}

func (f *fakeRemote) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.hashes)
}

// newTestSinkRunner 按替身装配下沉编排（D50、D76）。
func newTestSinkRunner(segs *fakeSegments, rem *fakeRemote) *sinkRunner {
	return &sinkRunner{
		getBlock: segs.get,
		sink:     rem.sink,
		drop:     segs.drop,
	}
}

// TestSinkSpecifiedBlockSinksAndDrops 覆盖保留决策指定的块触发下沉（D76、D50）：
// 指定块哈希读本机字节按环推远端，下沉成功后本机段按普通驱逐流程回收（D50）。
func TestSinkSpecifiedBlockSinksAndDrops(t *testing.T) {
	segs := newFakeSegments(map[string][]byte{"b1": []byte("payload")})
	rem := &fakeRemote{outcome: remote.SinkRemote}
	s := newTestSinkRunner(segs, rem)

	s.Sink("b1")

	if rem.calls() != 1 {
		t.Fatalf("sink calls = %d, want 1", rem.calls())
	}
	if got := segs.dropped(); len(got) != 1 || got[0] != "b1" {
		t.Fatalf("dropped = %v, want [b1]", got)
	}
}

// TestSinkKeepsSegmentOnFallback 覆盖远端写失败回退落本机（D51）：回退落本机与
// 双方写失败两种结果都不回收本机段（D50）。
func TestSinkKeepsSegmentOnFallback(t *testing.T) {
	for _, tc := range []struct {
		name    string
		outcome remote.Outcome
		err     error
	}{
		{"fallback keep local", remote.KeepLocal, nil},
		{"discard on double failure", remote.Discard, context.DeadlineExceeded},
	} {
		segs := newFakeSegments(map[string][]byte{"b1": []byte("payload")})
		rem := &fakeRemote{outcome: tc.outcome, err: tc.err}
		s := newTestSinkRunner(segs, rem)

		s.Sink("b1")

		if rem.calls() != 1 {
			t.Fatalf("%s: sink calls = %d, want 1", tc.name, rem.calls())
		}
		if got := segs.dropped(); len(got) != 0 {
			t.Fatalf("%s: dropped = %v, want none", tc.name, got)
		}
	}
}

// TestSinkSkipsUnregisteredBlock 覆盖本机无该块时不下沉（D76）：指定块未登记时
// 不读远端不回收段。
func TestSinkSkipsUnregisteredBlock(t *testing.T) {
	segs := newFakeSegments(nil)
	rem := &fakeRemote{outcome: remote.SinkRemote}
	s := newTestSinkRunner(segs, rem)

	s.Sink("missing")

	if rem.calls() != 0 {
		t.Fatalf("sink calls = %d, want 0", rem.calls())
	}
	if got := segs.dropped(); len(got) != 0 {
		t.Fatalf("dropped = %v, want none", got)
	}
}

// TestSinkInactiveWithoutRemoteClient 覆盖下沉编排未接线（D50）：远端块服务未启用
// 时 sink 为 nil，Sink 指定直接返回，段层无动作。
func TestSinkInactiveWithoutRemoteClient(t *testing.T) {
	segs := newFakeSegments(map[string][]byte{"b1": []byte("payload")})
	s := &sinkRunner{
		getBlock: segs.get,
		sink:     nil,
		drop:     segs.drop,
	}

	s.Sink("b1")

	if got := segs.dropped(); len(got) != 0 {
		t.Fatalf("dropped = %v, want none", got)
	}
}

// TestPinChangeAppliesPinOnly 覆盖 pin 变更仅走 pin 语义本身（R25）：pin 变更写进
// pin 表并落盘，不再触发下沉（D76 触发源替换后的行为）。
func TestPinChangeAppliesPinOnly(t *testing.T) {
	pins := pin.New(pin.Options{
		DataDir:    t.TempDir(),
		BlockBytes: 4096,
		DefaultTTL: time.Minute,
	})
	segs := newFakeSegments(map[string][]byte{"b1": []byte("payload")})
	rem := &fakeRemote{outcome: remote.SinkRemote}
	s := newTestSinkRunner(segs, rem)
	consumer := newPinConsumer("node-1", pins, telemetry.New())

	consumer.ApplyPin(&api.PinChange{BlockHash: "b1", Pinned: true, PinTtlS: 60})
	if !pins.Pinned("b1") {
		t.Fatal("pin change must mark block pinned")
	}
	if rem.calls() != 0 || len(segs.dropped()) != 0 {
		t.Fatalf("pin change must not trigger sink: sink calls = %d, dropped = %v",
			rem.calls(), segs.dropped())
	}

	consumer.ApplyPin(&api.PinChange{BlockHash: "b1", Pinned: false})
	if pins.Pinned("b1") {
		t.Fatal("unpin change must clear pin mark")
	}
	if rem.calls() != 0 || len(segs.dropped()) != 0 {
		t.Fatalf("unpin change must not trigger sink: sink calls = %d, dropped = %v",
			rem.calls(), segs.dropped())
	}

	// 下沉只由保留决策指定的下沉块触发（D76），pin 变更路径之外显式指定才生效。
	s.Sink("b1")
	if rem.calls() != 1 {
		t.Fatalf("sink calls = %d, want 1 for decision-specified sink", rem.calls())
	}
}
// TestRunFailsFastOnRDMAPath 覆盖 rdma 空实现装配期失败（D60）：transfer_path
// 配 rdma 时 run 在启动早期（段区恢复与服务状态之前）退出，返回 1。
func TestRunFailsFastOnRDMAPath(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "cfg.yaml")
	content := "node_id: node-1\n" +
		"decision_endpoint: \"localhost:9200\"\n" +
		"data_dir: " + dir + "\n" +
		"capacity_bytes: 1073741824\n" +
		"engine_endpoint: \"localhost:9300\"\n" +
		"transfer_path: rdma\n"
	if err := os.WriteFile(cfgPath, []byte(content), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	// 路径装配先于 spec 读取，spec 文件不存在不影响本用例。
	if code := run([]string{"--config", cfgPath, "--spec-file", filepath.Join(dir, "spec.json")}); code != 1 {
		t.Fatalf("run with transfer_path=rdma exit = %d, want 1", code)
	}
}
