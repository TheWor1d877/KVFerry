package costtable

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
)

// TestReloaderDetectsDriftAndRecovers 覆盖判据翻转与恢复（D132）：运行期改表
// 文件内容使装载链拒绝（D30）后判据翻转置不健康，漂移期间版本号维持最近一次
// 成功装载值（D84）；修复回装载成功内容后重读恢复健康，版本号恢复。
func TestReloaderDetectsDriftAndRecovers(t *testing.T) {
	root, version := writeFixture(t, nil, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatalf("装载失败: %v", err)
	}
	now := time.Now()
	r := StartReloader(tb, root, version, WithReloadNow(func() time.Time { return now }))
	if !r.Healthy() {
		t.Fatal("healthy after successful load")
	}
	if r.Version() != version {
		t.Fatalf("version = %s, want %s", r.Version(), version)
	}

	// 运行期改表版本号：t2 文件 version 字段改写为其他版本，下一次判据读取点
	// 探测签名变化触发重读，装载链拒绝（D30）判漂移翻转。
	t2Path := filepath.Join(root, version, t2File)
	raw, err := os.ReadFile(t2Path)
	if err != nil {
		t.Fatalf("read t2: %v", err)
	}
	drift(t, t2Path, raw, func(payload map[string]any) {
		payload["version"] = "20991231T235959Z"
	})
	now = now.Add(2 * DefaultReloadInterval)
	if r.Healthy() {
		t.Fatal("table version drift should flip Healthy to false")
	}
	if v := r.Version(); v != version {
		t.Fatalf("version during drift = %s, want last good %s（D84）", v, version)
	}

	// 修复回装载成功内容：重读成功恢复健康。
	if err := os.WriteFile(t2Path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * DefaultReloadInterval)
	if !r.Healthy() {
		t.Fatal("repair should recover healthy")
	}
	if r.Version() != version {
		t.Fatalf("version after recover = %s, want %s", r.Version(), version)
	}
}

// TestReloaderThrottlesReload 覆盖节流口径（D132）：节流间隔内判据读取不探测，
// 维持现值；推进过间隔的下一次判据读取探测翻转。非正间隔取缺省。
func TestReloaderThrottlesReload(t *testing.T) {
	root, version := writeFixture(t, nil, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatalf("装载失败: %v", err)
	}
	now := time.Now()
	r := StartReloader(tb, root, version, WithReloadNow(func() time.Time { return now }))
	if r.interval != DefaultReloadInterval {
		t.Fatalf("default interval = %v, want %v", r.interval, DefaultReloadInterval)
	}
	r2 := StartReloader(tb, root, version,
		WithReloadInterval(5*time.Second),
		WithReloadNow(func() time.Time { return now }))
	if r2.interval != 5*time.Second {
		t.Fatalf("injected interval = %v, want 5s", r2.interval)
	}
	r3 := StartReloader(tb, root, version,
		WithReloadInterval(0),
		WithReloadNow(func() time.Time { return now }))
	if r3.interval != DefaultReloadInterval {
		t.Fatalf("non-positive interval = %v, want default %v", r3.interval, DefaultReloadInterval)
	}

	// 节流间隔内改坏表文件：判据读取不探测，维持健康现值。
	t4Path := filepath.Join(root, version, t4File)
	raw, err := os.ReadFile(t4Path)
	if err != nil {
		t.Fatalf("read t4: %v", err)
	}
	drift(t, t4Path, raw, func(payload map[string]any) {
		payload["version"] = "20991231T235959Z"
	})
	if !r.Healthy() {
		t.Fatal("probe should be throttled within interval")
	}
	// 推进过间隔：下一次判据读取探测翻转。
	now = now.Add(2 * DefaultReloadInterval)
	if r.Healthy() {
		t.Fatal("flip after throttle window")
	}
}

// TestReloaderPicksUpNewVersionDir 覆盖 unknown 声明下新版本目录接装（D132、
// D30）：运行期产出更高版本目录，重读成功恢复健康并把版本号更新为新目录版本。
func TestReloaderPicksUpNewVersionDir(t *testing.T) {
	root := t.TempDir()
	writeVersionDir(t, root, "20260101T000101Z", nil, nil)
	writeVersionDir(t, root, "20260101T000201Z", nil, nil)
	tb, err := Load(root, "unknown")
	if err != nil {
		t.Fatalf("装载失败: %v", err)
	}
	now := time.Now()
	r := StartReloader(tb, root, "unknown", WithReloadNow(func() time.Time { return now }))
	if v := r.Version(); v != "20260101T000201Z" {
		t.Fatalf("initial version = %s, want latest dir 20260101T000201Z", v)
	}
	writeVersionDir(t, root, "20260101T000301Z", nil, nil)
	now = now.Add(2 * DefaultReloadInterval)
	if !r.Healthy() {
		t.Fatal("new version dir should keep healthy")
	}
	if v := r.Version(); v != "20260101T000301Z" {
		t.Fatalf("version after pickup = %s, want 20260101T000301Z", v)
	}
}

// TestReloaderMissingVersionDir 覆盖版本目录移除判漂移（D132）：目录被移除后
// 重读装载失败置不健康，目录重建后判据恢复。
func TestReloaderMissingVersionDir(t *testing.T) {
	root, version := writeFixture(t, nil, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatalf("装载失败: %v", err)
	}
	now := time.Now()
	r := StartReloader(tb, root, version, WithReloadNow(func() time.Time { return now }))
	if err := os.RemoveAll(filepath.Join(root, version)); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * DefaultReloadInterval)
	if r.Healthy() {
		t.Fatal("missing version dir should flip unhealthy")
	}
	writeVersionDir(t, root, version, nil, nil)
	now = now.Add(2 * DefaultReloadInterval)
	if !r.Healthy() {
		t.Fatal("recreated version dir should recover")
	}
}

// TestReloaderConcurrentReaders 覆盖并发判据读取安全：并发 Healthy 与 Version
// 不加锁数据竞争（-race 下验证）。
func TestReloaderConcurrentReaders(t *testing.T) {
	root, version := writeFixture(t, nil, nil)
	tb, err := Load(root, version)
	if err != nil {
		t.Fatalf("装载失败: %v", err)
	}
	now := time.Now()
	r := StartReloader(tb, root, version, WithReloadNow(func() time.Time { return now }))
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_ = r.Healthy()
				_ = r.Version()
			}
		}()
	}
	wg.Wait()
	if !r.Healthy() {
		t.Fatal("healthy after concurrent reads")
	}
}

// drift 把表文件内容按 mutate 改写落盘：version 字段外的内容保持不变，供修复
// 用例写回原字节。
func drift(t *testing.T, path string, raw []byte, mutate func(map[string]any)) {
	t.Helper()
	payload := map[string]any{}
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("unmarshal %s: %v", path, err)
	}
	mutate(payload)
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

// swapEventCollector 收集切换事件供断言（D188）。
type swapEventCollector struct {
	mu  sync.Mutex
	got []SwapEvent
}

func (c *swapEventCollector) AppendSwap(e SwapEvent) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.got = append(c.got, e)
	return nil
}

func (c *swapEventCollector) snapshot() []SwapEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]SwapEvent(nil), c.got...)
}

// TestReloaderSwapsProviderAndEmitsSwitchEvent 覆盖重读成功换引用接线（D186、
// D188）：unknown 声明下运行期落更高版本目录（T1 行值不同），判据读取点重读
// 成功后 Provider 换引用，下一条决策经 Provider 查表按新表算，切换事件含前后
// 版本号。
func TestReloaderSwapsProviderAndEmitsSwitchEvent(t *testing.T) {
	root := t.TempDir()
	writeVersionDir(t, root, "20260101T000101Z", nil, nil)
	old, err := Load(root, "20260101T000101Z")
	if err != nil {
		t.Fatalf("load old: %v", err)
	}
	provider := NewProvider(old)
	swap := &swapEventCollector{}
	now := time.Now()
	r := StartReloader(old, root, "unknown",
		WithReloadNow(func() time.Time { return now }),
		WithSwapTarget(provider),
		WithSwapEvents(swap),
	)

	// 落更高版本目录：T1 dram 行带宽改 4 GiB/s，签名变化触发重读换引用（D186）。
	writeVersionDir(t, root, "20260101T000201Z", func(files map[string]map[string]any) {
		t1 := files[t1File]["t1"].(map[string]any)
		t1["dram"] = swappedDramFit()
	}, nil)
	now = now.Add(2 * DefaultReloadInterval)
	if !r.Healthy() {
		t.Fatal("new version dir should keep healthy")
	}
	if v := provider.Version(); v != "20260101T000201Z" {
		t.Fatalf("provider version after reload = %q, want 20260101T000201Z（D186）", v)
	}
	if bw, _, ok := provider.FetchPath(arbitrate.Path("dram")); !ok || bw != 4.0*(1<<30) {
		t.Fatalf("fetch after reload = (%v, %v), want 4 GiB/s from new table（D186 下一条决策按新表算）", bw, ok)
	}
	evs := swap.snapshot()
	if len(evs) != 1 {
		t.Fatalf("switch events = %d, want 1（D188）", len(evs))
	}
	if evs[0].FromVersion != "20260101T000101Z" || evs[0].ToVersion != "20260101T000201Z" {
		t.Fatalf("switch event = %+v, want from 20260101T000101Z to 20260101T000201Z（D188 前后版本号）", evs[0])
	}
	if evs[0].TimestampMs <= 0 {
		t.Errorf("switch event timestamp = %d, want monotonic ms", evs[0].TimestampMs)
	}
}
