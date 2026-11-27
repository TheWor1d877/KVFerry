package health

import (
	"context"
	"net"
	"testing"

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