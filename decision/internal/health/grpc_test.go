package health

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"

	"github.com/TheWor1d877/KVFerry/decision/internal/index"
)

// startGrpcServer 在 bufconn 上起真实 gRPC 栈，探活请求走完整注册与序列化链路。
func startGrpcServer(t *testing.T, ready func() bool) grpc_health_v1.HealthClient {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	gsrv := grpc.NewServer()
	grpc_health_v1.RegisterHealthServer(gsrv, NewGrpcServer(ready))
	go func() { _ = gsrv.Serve(lis) }()
	t.Cleanup(gsrv.Stop)
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return grpc_health_v1.NewHealthClient(conn)
}

// TestGrpcServerCheckServing 覆盖就绪探活成功：ready 为真时报 SERVING。
func TestGrpcServerCheckServing(t *testing.T) {
	client := startGrpcServer(t, func() bool { return true })
	resp, err := client.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("status = %s, want SERVING", resp.GetStatus())
	}
}

// TestGrpcServerCheckNotServing 覆盖就绪探活失败：ready 为假（进程监听未完成）
// 时报 NOT_SERVING，消费方不得把未就绪决策服务当可用继续。
func TestGrpcServerCheckNotServing(t *testing.T) {
	client := startGrpcServer(t, func() bool { return false })
	resp, err := client.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("status = %s, want NOT_SERVING", resp.GetStatus())
	}
}

// TestGrpcServerCheckNilReady 覆盖无 ready 注入时的兜底：视为就绪。
func TestGrpcServerCheckNilReady(t *testing.T) {
	client := startGrpcServer(t, nil)
	resp, err := client.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("status = %s, want SERVING", resp.GetStatus())
	}
}

// TestGrpcServerCheckFlipsWithReady 覆盖调用方注入的 ready 判据翻转（D87）：
// 判据假报 NOT_SERVING，真翻转 SERVING，再翻回假报 NOT_SERVING，每次探针重新
// 求值判据。
func TestGrpcServerCheckFlipsWithReady(t *testing.T) {
	var ready atomic.Bool
	client := startGrpcServer(t, ready.Load)
	check := func(want grpc_health_v1.HealthCheckResponse_ServingStatus, when string) {
		t.Helper()
		resp, err := client.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{})
		if err != nil {
			t.Fatalf("check while %s: %v", when, err)
		}
		if resp.GetStatus() != want {
			t.Fatalf("status while %s = %s, want %s", when, resp.GetStatus(), want)
		}
	}
	check(grpc_health_v1.HealthCheckResponse_NOT_SERVING, "not ready")
	ready.Store(true)
	check(grpc_health_v1.HealthCheckResponse_SERVING, "ready")
	ready.Store(false)
	check(grpc_health_v1.HealthCheckResponse_NOT_SERVING, "not ready again")
}

// TestGrpcServerWatchFollowsReady 覆盖 Watch 流的翻转推送（D87）：进入即推当前
// 状态，判据翻转后在轮询周期内推送新状态。
func TestGrpcServerWatchFollowsReady(t *testing.T) {
	var serving atomic.Bool
	serving.Store(false)
	client := startGrpcServer(t, func() bool { return serving.Load() })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := client.Watch(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	first, err := stream.Recv()
	if err != nil {
		t.Fatalf("first recv: %v", err)
	}
	if first.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("first status = %s, want NOT_SERVING", first.GetStatus())
	}
	serving.Store(true)
	second, err := stream.Recv()
	if err != nil {
		t.Fatalf("recv after flip: %v", err)
	}
	if second.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("status after flip = %s, want SERVING", second.GetStatus())
	}
}

// TestGrpcServerCheckIndependentOfWindowAndDisconnect 覆盖就绪判据不依赖重建
// 窗口与节点失联状态（D317）：监听完成前报 NOT_SERVING，监听完成后即使重建窗口
// 仍开着、节点仍处疑似态，探针也报 SERVING。
func TestGrpcServerCheckIndependentOfWindowAndDisconnect(t *testing.T) {
	var serving atomic.Bool
	ix := index.New()
	rb := index.StartRebuild(ix, []string{"node-1"}, nil)
	_, tracker, _ := newTracker(30*time.Second, 30*time.Second)
	tracker.Disconnected("node-1")
	client := startGrpcServer(t, serving.Load)
	check := func(want grpc_health_v1.HealthCheckResponse_ServingStatus, when string) {
		t.Helper()
		resp, err := client.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{})
		if err != nil {
			t.Fatalf("check while %s: %v", when, err)
		}
		if resp.GetStatus() != want {
			t.Fatalf("status while %s = %s, want %s", when, resp.GetStatus(), want)
		}
	}
	check(grpc_health_v1.HealthCheckResponse_NOT_SERVING, "listener not ready")
	serving.Store(true)
	if !rb.Open() || !tracker.Unhealthy() {
		t.Fatalf("test setup: window open=%v unhealthy=%v, want both true", rb.Open(), tracker.Unhealthy())
	}
	check(grpc_health_v1.HealthCheckResponse_SERVING, "listener ready with open window and suspect node")
}
