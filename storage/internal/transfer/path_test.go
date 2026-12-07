package transfer

import (
	"errors"
	"testing"

	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

func TestParsePathDefaultsToTCP(t *testing.T) {
	p, err := ParsePath("tcp")
	if err != nil {
		t.Fatalf("parse tcp: %v", err)
	}
	if p != PathTCP {
		t.Errorf("parse tcp = %q, want %q", p, PathTCP)
	}
}

func TestParsePathRDMA(t *testing.T) {
	p, err := ParsePath("rdma")
	if err != nil {
		t.Fatalf("parse rdma: %v", err)
	}
	if p != PathRDMA {
		t.Errorf("parse rdma = %q, want %q", p, PathRDMA)
	}
}

func TestParsePathRejectsUnknown(t *testing.T) {
	// 大小写与空白不归一，避免配置笔误被悄悄接受。
	for _, s := range []string{"udp", "TCP", "RDMA", "rdma ", ""} {
		if _, err := ParsePath(s); !errors.Is(err, ErrUnknownPath) {
			t.Errorf("parse %q err = %v, want ErrUnknownPath", s, err)
		}
	}
}

func TestSelectRoutesByPath(t *testing.T) {
	tcpCh, err := Select(PathTCP, nil, nil)
	if err != nil {
		t.Fatalf("select tcp: %v", err)
	}
	if tcpCh.Path() != PathTCP {
		t.Errorf("tcp channel path = %q, want tcp", tcpCh.Path())
	}

	// 未注入装配器时 rdma 在装配期失败，不产出通道，也不退化成 TCP（D121）。
	if ch, err := Select(PathRDMA, nil, nil); !errors.Is(err, ErrRDMAUnavailable) {
		t.Errorf("select rdma err = %v, want ErrRDMAUnavailable", err)
	} else if ch != nil {
		t.Errorf("select rdma channel = %v, want nil", ch)
	}

	if _, err := Select(Path("udp"), nil, nil); !errors.Is(err, ErrUnknownPath) {
		t.Errorf("select udp err = %v, want ErrUnknownPath", err)
	}
}

func TestRDMAChannelReturnsUnavailable(t *testing.T) {
	ch := &RDMAChannel{}

	if err := ch.Send(Frame{Type: FrameRequest, BlockID: "aa"}); !errors.Is(err, ErrRDMAUnavailable) {
		t.Errorf("rdma send err = %v, want ErrRDMAUnavailable", err)
	}
	if _, err := ch.Recv(); !errors.Is(err, ErrRDMAUnavailable) {
		t.Errorf("rdma recv err = %v, want ErrRDMAUnavailable", err)
	}
	if err := ch.Close(); err != nil {
		t.Errorf("rdma close = %v, want nil", err)
	}
}

func TestSelectLogsPathField(t *testing.T) {
	var paths []string
	log := telemetry.NewWithHook(func(_, _ string, f telemetry.Fields, _ []byte) {
		paths = append(paths, f.Path)
	})

	if _, err := Select(PathTCP, nil, log); err != nil {
		t.Fatalf("select tcp: %v", err)
	}
	if len(paths) != 1 || paths[0] != "tcp" {
		t.Errorf("logged paths = %v, want [tcp]", paths)
	}
}

// TestSelectRDMAFailsAtAssembly 覆盖 rdma 未注入装配器时装配期失败（D121）：
// 返回 ErrRDMAUnavailable 且不产出通道，Warn 日志带 path=rdma 字段。
func TestSelectRDMAFailsAtAssembly(t *testing.T) {
	var paths []string
	log := telemetry.NewWithHook(func(_, _ string, f telemetry.Fields, _ []byte) {
		paths = append(paths, f.Path)
	})

	ch, err := Select(PathRDMA, nil, log)
	if !errors.Is(err, ErrRDMAUnavailable) {
		t.Fatalf("select rdma err = %v, want ErrRDMAUnavailable", err)
	}
	if ch != nil {
		t.Errorf("select rdma channel = %v, want nil", ch)
	}
	if len(paths) != 1 || paths[0] != "rdma" {
		t.Errorf("logged paths = %v, want [rdma]", paths)
	}
}

// fakeVerbs 是 verbs 通道替身：记录通道建立、暂存区注册与关闭（D121、D184）。
type fakeVerbs struct {
	opened       bool
	closed       bool
	stagingBytes int64
	region       RDMARegion
	registerErr  error
	unregister   int
}

func (v *fakeVerbs) Register(data []byte) (cache.Region, error) {
	if v.registerErr != nil {
		return cache.Region{}, v.registerErr
	}
	return cache.Region{Addr: 0x2000, RKey: 7}, nil
}

func (v *fakeVerbs) Unregister(cache.Region) error {
	v.unregister++
	return nil
}

func (v *fakeVerbs) Close() error {
	v.closed = true
	return nil
}

// fakeAssembler 模拟装配期建立通道并注册暂存区；assembleErr 注入注册失败。
type fakeAssembler struct {
	verbs       *fakeVerbs
	assembleErr error
	calls       int
	bytes       int64
}

func (a *fakeAssembler) Assemble(stagingBytes int64) (RDMAVerbs, RDMARegion, error) {
	a.calls++
	a.bytes = stagingBytes
	if a.assembleErr != nil {
		return a.verbs, RDMARegion{}, a.assembleErr
	}
	a.verbs.opened = true
	a.verbs.stagingBytes = stagingBytes
	return a.verbs, a.verbs.region, nil
}

// TestSelectRDMAEstablishesChannel 覆盖 rdma 装配建立通道并注册暂存区（D121）：
// 装配成功返回 rdma 通道，注册区字节数与装配入参一致，关闭释放通道。
func TestSelectRDMAEstablishesChannel(t *testing.T) {
	verbs := &fakeVerbs{region: RDMARegion{Addr: 0x4000, RKey: 9, Bytes: 1 << 20}}
	asm := &fakeAssembler{verbs: verbs}
	ch, err := SelectWithOptions(PathRDMA, SelectOptions{RDMA: asm, StagingBytes: 1 << 20})
	if err != nil {
		t.Fatalf("select rdma: %v", err)
	}
	if ch.Path() != PathRDMA {
		t.Fatalf("channel path = %q, want rdma", ch.Path())
	}
	rdmaCh, ok := ch.(*RDMAChannel)
	if !ok {
		t.Fatalf("channel type = %T, want *RDMAChannel", ch)
	}
	if !verbs.opened || verbs.stagingBytes != 1<<20 || asm.bytes != 1<<20 {
		t.Fatalf("assembly verbs open=%v staging=%d asm=%d, want open with %d bytes",
			verbs.opened, verbs.stagingBytes, asm.bytes, 1<<20)
	}
	if rdmaCh.Region() != verbs.region {
		t.Fatalf("channel region = %+v, want %+v", rdmaCh.Region(), verbs.region)
	}
	if rdmaCh.Registrar() == nil {
		t.Fatal("rdma channel must expose registrar for staging cache")
	}
	if err := ch.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if !verbs.closed {
		t.Fatal("channel close must close verbs")
	}
}

// TestSelectRDMARegisterFailureExits 覆盖注册失败退出（D121）：装配失败返回
// ErrRDMAUnavailable，不产出 TCP 通道，日志带 path=rdma。
func TestSelectRDMARegisterFailureExits(t *testing.T) {
	assesmbler := &fakeAssembler{
		verbs:       &fakeVerbs{},
		assembleErr: errors.New("register staging failed"),
	}
	var paths []string
	log := telemetry.NewWithHook(func(_, _ string, f telemetry.Fields, _ []byte) {
		paths = append(paths, f.Path)
	})
	ch, err := SelectWithOptions(PathRDMA, SelectOptions{RDMA: assesmbler, Log: log})
	if !errors.Is(err, ErrRDMAUnavailable) {
		t.Fatalf("select rdma err = %v, want ErrRDMAUnavailable", err)
	}
	if ch != nil {
		t.Fatalf("select rdma channel = %v, want nil (no TCP fallback)", ch)
	}
	if len(paths) != 1 || paths[0] != "rdma" {
		t.Fatalf("logged paths = %v, want [rdma]", paths)
	}
	if !assesmbler.verbs.closed {
		t.Fatal("failed assembly must close partially opened verbs")
	}
}
