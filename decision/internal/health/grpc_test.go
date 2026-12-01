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

// TestGrpcServerCheckNotServing 覆盖就绪探活失败：ready 为假（重建窗口未关）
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

// TestGrpcServerCheckFlipsWithReady 覆盖窗口开合翻转（D87）：窗口开着报不健康，
// 关闭翻转 serving，重开再翻回不健康——窗口开合两次状态翻转两次，每次探针
// 重新求值判据。
func TestGrpcServerCheckFlipsWithReady(t *testing.T) {
	var windowOpen atomic.Bool
	windowOpen.Store(true)
	client := startGrpcServer(t, func() bool { return !windowOpen.Load() })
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
	check(grpc_health_v1.HealthCheckResponse_NOT_SERVING, "window open")
	windowOpen.Store(false)
	check(grpc_health_v1.HealthCheckResponse_SERVING, "window closed")
	windowOpen.Store(true)
	check(grpc_health_v1.HealthCheckResponse_NOT_SERVING, "window reopened")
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

// TestGrpcServerCheckCombinesWindowAndDisconnect 覆盖判据并存（D87、D51）：窗口
// 开着或存在失联节点任一成立即不健康，滞回期同算失联，两者解除才报 serving。
// 判据组合形态与 main.go 装配一致。
func TestGrpcServerCheckCombinesWindowAndDisconnect(t *testing.T) {
	var windowOpen atomic.Bool
	windowOpen.Store(true)
	clock, tracker, _ := newTracker(30*time.Second, 30*time.Second)
	client := startGrpcServer(t, func() bool {
		return !windowOpen.Load() && !tracker.Unhealthy()
	})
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
	// 窗口开着、节点正常：不健康（D87）。
	check(grpc_health_v1.HealthCheckResponse_NOT_SERVING, "window open")
	// 窗口关闭、节点疑似：不健康（D51）。
	windowOpen.Store(false)
	tracker.Disconnected("node-1")
	check(grpc_health_v1.HealthCheckResponse_NOT_SERVING, "suspect node")
	// 重连进滞回：滞回期仍在调度池外，同报不健康（D51）。
	tracker.Reconnected("node-1")
	check(grpc_health_v1.HealthCheckResponse_NOT_SERVING, "hysteresis node")
	// 滞回期满回正常、窗口已关：两者解除，报 serving（D87、D51）。
	clock.Advance(31 * time.Second)
	check(grpc_health_v1.HealthCheckResponse_SERVING, "recovered and window closed")
}
