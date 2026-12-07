package transfer

import (
	"errors"
	"hash/crc32"
	"sync"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
)

// stageVerbs 是暂存注册桩：记录注册与释放次数，地址与 rkey 逐次递增（D184）。
type stageVerbs struct {
	mu          sync.Mutex
	next        uint64
	registers   int
	unregisters int
	fail        bool
}

func (v *stageVerbs) Register(data []byte) (cache.Region, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.registers++
	if v.fail {
		return cache.Region{}, errors.New("register failed")
	}
	v.next++
	return cache.Region{Addr: 0x3000 * v.next, RKey: uint32(v.next)}, nil
}

func (v *stageVerbs) Unregister(cache.Region) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.unregisters++
	return nil
}

func (v *stageVerbs) Close() error { return nil }

func (v *stageVerbs) calls() (int, int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.registers, v.unregisters
}

// TestRDMAAssemblyFailureExitsWithoutTCPFallback 覆盖装配建立通道失败退出
// 不回退 TCP（D121、D185）：注入的装配器失败时返回 ErrRDMAUnavailable，
// 不产出任何通道，失败装配的部分通道被关闭。
func TestRDMAAssemblyFailureExitsWithoutTCPFallback(t *testing.T) {
	asm := &fakeAssembler{
		verbs:       &fakeVerbs{},
		assembleErr: errors.New("verbs device open failed"),
	}
	ch, err := SelectWithOptions(PathRDMA, SelectOptions{RDMA: asm, StagingBytes: 1 << 20})
	if !errors.Is(err, ErrRDMAUnavailable) {
		t.Fatalf("select rdma err = %v, want ErrRDMAUnavailable", err)
	}
	if ch != nil {
		t.Fatalf("channel = %T, want nil without TCP fallback", ch)
	}
	if !asm.verbs.closed {
		t.Fatal("failed assembly must close partially opened verbs")
	}
}

// stageAssembler 是暂存装配桩：装配成功返回注入的 verbs 与暂存区（D184、D185）。
type stageAssembler struct {
	verbs  RDMAVerbs
	region RDMARegion
}

func (a *stageAssembler) Assemble(stagingBytes int64) (RDMAVerbs, RDMARegion, error) {
	return a.verbs, a.region, nil
}

// TestRDMAAssemblyStagesViaRegistrar 覆盖装配建立通道后暂存经 Registrar 接入
// （D184、D185）：装配期注册的暂存区由读缓存复用，Stage 返回注册地址与 rkey。
func TestRDMAAssemblyStagesViaRegistrar(t *testing.T) {
	verbs := &stageVerbs{}
	asm := &stageAssembler{verbs: verbs, region: RDMARegion{Addr: 0x4000, RKey: 9, Bytes: 1 << 20}}
	ch, err := SelectWithOptions(PathRDMA, SelectOptions{RDMA: asm, StagingBytes: 1 << 20})
	if err != nil {
		t.Fatalf("select rdma: %v", err)
	}
	defer func() { _ = ch.Close() }()

	lru := cache.NewStaging(200, cache.StagingOptions{
		PinPct:     100,
		TTL:        10 * time.Second,
		BlockBytes: 40,
		Registrar:  verbs,
	})
	data := make([]byte, 40)
	region, err := lru.Stage("hash-a", data)
	if err != nil {
		t.Fatalf("stage: %v", err)
	}
	if region.Addr == 0 || region.RKey == 0 {
		t.Fatalf("stage region = %+v, want non-zero addr and rkey", region)
	}
	if got, ok := lru.Region("hash-a"); !ok || got.Addr != region.Addr || got.RKey != region.RKey {
		t.Fatalf("cached region = %+v ok=%v, want %+v", got, ok, region)
	}
}

// TestRDMAStagingRegistersBlockOnce 覆盖 MR 注册一次不重复（D185、R116）：
// 同一块两次暂存（两个请求各一次）只注册一次，第二次返回既有注册地址。
func TestRDMAStagingRegistersBlockOnce(t *testing.T) {
	verbs := &stageVerbs{}
	lru := cache.NewStaging(200, cache.StagingOptions{
		PinPct:     100,
		TTL:        10 * time.Second,
		BlockBytes: 40,
		Registrar:  verbs,
	})
	data := make([]byte, 40)
	first, err := lru.Stage("hash-a", data)
	if err != nil {
		t.Fatalf("stage first: %v", err)
	}
	second, err := lru.Stage("hash-a", data)
	if err != nil {
		t.Fatalf("stage second: %v", err)
	}
	if first != second {
		t.Fatalf("regions differ: first=%+v second=%+v, want identical", first, second)
	}
	if registers, _ := verbs.calls(); registers != 1 {
		t.Fatalf("register calls = %d, want 1", registers)
	}
}

// TestRDMAStagingReplyCarriesSourceCRC 覆盖暂存应答捎带源端 CRC（D200、R118）：
// 暂存完成时对整块算出的 CRC32C 随暂存记录保存，StagingCRC 读出的值与现算
// 一致，重复暂存不改变该值。
func TestRDMAStagingReplyCarriesSourceCRC(t *testing.T) {
	verbs := &stageVerbs{}
	lru := cache.NewStaging(200, cache.StagingOptions{
		PinPct:     100,
		TTL:        10 * time.Second,
		BlockBytes: 40,
		Registrar:  verbs,
	})
	data := make([]byte, 40)
	for i := range data {
		data[i] = byte(0x5A + i)
	}
	if _, err := lru.Stage("hash-a", data); err != nil {
		t.Fatalf("stage: %v", err)
	}
	want := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	got, ok := lru.StagingCRC("hash-a")
	if !ok || got != want {
		t.Fatalf("staging crc = %d ok=%v, want %d", got, ok, want)
	}
	if _, err := lru.Stage("hash-a", data); err != nil {
		t.Fatalf("stage second: %v", err)
	}
	if again, ok := lru.StagingCRC("hash-a"); !ok || again != want {
		t.Fatalf("staging crc after restage = %d ok=%v, want %d", again, ok, want)
	}
	// 未暂存的块不回 CRC。
	if _, ok := lru.StagingCRC("hash-b"); ok {
		t.Fatal("unstaged block must not carry a staging crc")
	}
}

// TestRDMAStagingReleasesRegionOnSweep 覆盖 rkey 超期释放（D184）：到期回收
// 暂存解 pin，块回到普通 LRU 可驱逐；暂存复用同一 LRU（R116），块注册随块
// 生命周期保留供后续读用，驱逐时释放。
func TestRDMAStagingReleasesRegionOnSweep(t *testing.T) {
	verbs := &stageVerbs{}
	now := time.Unix(1000, 0)
	lru := cache.NewStaging(200, cache.StagingOptions{
		PinPct:     100,
		TTL:        10 * time.Second,
		BlockBytes: 40,
		Registrar:  verbs,
		Clock:      func() time.Time { return now },
	})
	data := make([]byte, 40)
	if _, err := lru.Stage("hash-a", data); err != nil {
		t.Fatalf("stage: %v", err)
	}
	now = now.Add(9 * time.Second)
	if released := lru.SweepStaging(); len(released) != 0 {
		t.Fatalf("released before expiry = %v, want none", released)
	}
	now = now.Add(2 * time.Second)
	released := lru.SweepStaging()
	if len(released) != 1 || released[0] != "hash-a" {
		t.Fatalf("released = %v, want [hash-a]", released)
	}
	if _, ok := lru.StagingCRC("hash-a"); ok {
		t.Fatal("released staging entry must not carry a crc")
	}
	if rc := lru.RefCount("hash-a"); rc != 0 {
		t.Fatalf("refcount after expiry = %d, want 0", rc)
	}
	if bytes_, blocks, _ := lru.StagingStats(); bytes_ != 0 || blocks != 0 {
		t.Fatalf("staging stats after expiry = %d/%d, want 0/0", bytes_, blocks)
	}
	if registers, _ := verbs.calls(); registers != 1 {
		t.Fatalf("register calls = %d, want 1", registers)
	}
}

// TestQPParamsFrameRoundTrip 覆盖 40 字节 QP 参数帧往返（D184、D239）：六项
// 字段按定长布局大端编码后逐项还原，帧长恒为 40 字节。
func TestQPParamsFrameRoundTrip(t *testing.T) {
	p := qpParams{
		GIDIndex: 7,
		GID:      [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		QPN:      0x123456,
		PSN:      0xABCDEF,
		RKey:     0x55AA55AA,
		Addr:     0x1122334455667788,
	}
	b := encodeQPParams(p)
	if len(b) != qpParamsFrameSize {
		t.Fatalf("frame size = %d, want %d", len(b), qpParamsFrameSize)
	}
	got, err := decodeQPParams(b)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got != p {
		t.Fatalf("round trip = %+v, want %+v", got, p)
	}
}

// TestQPParamsFrameRejectsWrongLength 覆盖帧长校验：长度不是 40 字节按解码
// 失败返回，不产出参数。
func TestQPParamsFrameRejectsWrongLength(t *testing.T) {
	for _, n := range []int{0, 39, 41, 80} {
		if _, err := decodeQPParams(make([]byte, n)); err == nil {
			t.Errorf("decode %d bytes must fail", n)
		}
	}
}

// TestReadSegmentsDoubleBound 覆盖段长双重约束（D185、R140）：阈值内单段读完；
// 超阈值按 QP 数均分；均分超过单 WR 载荷上限 2 GiB 时按上限继续拆段；阈值内
// 但超过上限同样按上限拆段；余数并入末段；QP 数不足 1 按单 QP 兜底。
func TestReadSegmentsDoubleBound(t *testing.T) {
	giB := int64(1) << 30
	cases := []struct {
		name      string
		total     int64
		qpCount   int
		threshold int64
		wantLens  []int64
	}{
		{"single within threshold", 1 << 20, 4, 64 << 20, []int64{1 << 20}},
		{"striped evenly", 100 << 20, 4, 64 << 20, []int64{25 << 20, 25 << 20, 25 << 20, 25 << 20}},
		{"stripe capped by wr limit", 5 * giB, 4, 64 << 20, []int64{1280 << 20, 1280 << 20, 1280 << 20, 1280 << 20}},
		{"even split capped repeatedly", 10 * giB, 2, 64 << 20, []int64{2 * giB, 2 * giB, 2 * giB, 2 * giB, 2 * giB}},
		{"within threshold over wr limit", 3 * giB, 1, 4 * giB, []int64{2 * giB, 1 * giB}},
		{"remainder lands on last segment", 100<<20 + 7, 4, 64 << 20,
			[]int64{26214402, 26214402, 26214402, 26214401}},
		{"qp count below one falls back to single", 100 << 20, 0, 64 << 20, []int64{100 << 20}},
		{"non positive total yields no segment", 0, 4, 64 << 20, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := readSegments(tc.total, tc.qpCount, tc.threshold, maxWRPayloadBytes)
			if len(got) != len(tc.wantLens) {
				t.Fatalf("segments = %v, want %v", got, tc.wantLens)
			}
			var sum int64
			for i, n := range got {
				if i < len(tc.wantLens) && n != tc.wantLens[i] {
					t.Fatalf("segment %d = %d, want %d", i, n, tc.wantLens[i])
				}
				if n > maxWRPayloadBytes {
					t.Fatalf("segment %d = %d exceeds wr payload limit %d", i, n, maxWRPayloadBytes)
				}
				sum += n
			}
			if sum != tc.total {
				t.Fatalf("segment sum = %d, want total %d", sum, tc.total)
			}
		})
	}
}

// TestVerbsConfigWithDefaults 覆盖零值参数补缺省：数值口径与 D60 的 RDMA 配置
// 键对应，显式值优先于缺省。
func TestVerbsConfigWithDefaults(t *testing.T) {
	cfg := VerbsConfig{}.withDefaults()
	if cfg.PortNum != defaultPortNum {
		t.Fatalf("endpoint defaults = port %d, want %d", cfg.PortNum, defaultPortNum)
	}
	// GIDIndex 保留 0 语义（自动选择），缺省阶段不改写。
	if cfg.GIDIndex != 0 {
		t.Fatalf("gid index default = %d, want 0 (auto)", cfg.GIDIndex)
	}
	if cfg.QPCount != defaultQPCount || cfg.CQDepth != defaultCQDepth || cfg.PollBatch != defaultPollBatch {
		t.Fatalf("queue defaults = qp %d cq %d poll %d, want %d/%d/%d",
			cfg.QPCount, cfg.CQDepth, cfg.PollBatch, defaultQPCount, defaultCQDepth, defaultPollBatch)
	}
	if cfg.StripeThreshold != defaultStripeThresholdBytes || cfg.MaxWRPayload != maxWRPayloadBytes {
		t.Fatalf("segment defaults = threshold %d payload %d, want %d/%d",
			cfg.StripeThreshold, cfg.MaxWRPayload, defaultStripeThresholdBytes, maxWRPayloadBytes)
	}
	if cfg.ReleaseGrace != defaultReleaseGrace {
		t.Fatalf("release grace = %v, want %v", cfg.ReleaseGrace, defaultReleaseGrace)
	}

	explicit := VerbsConfig{PortNum: 2, QPCount: 3, PollBatch: 8, ReleaseGrace: time.Second}.withDefaults()
	if explicit.PortNum != 2 || explicit.QPCount != 3 || explicit.PollBatch != 8 || explicit.ReleaseGrace != time.Second {
		t.Fatalf("explicit values must win, got %+v", explicit)
	}
}
