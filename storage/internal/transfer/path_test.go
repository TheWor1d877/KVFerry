package transfer

import (
	"errors"
	"testing"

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

// TestSelectRDMAFailsAtAssembly 覆盖 rdma 空实现装配期失败（D60）：Select 返回
// ErrRDMAUnavailable 且不产出通道，Warn 日志带 path=rdma 字段。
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
