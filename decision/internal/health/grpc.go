package health

import (
	"context"
	"time"

	"google.golang.org/grpc"
	grpc_health_v1 "google.golang.org/grpc/health/grpc_health_v1"
)

// watchPollInterval 是 Watch 流内重查判据的周期：判据翻转后在此粒度内推送新状态。
const watchPollInterval = 100 * time.Millisecond

// grpcServer 实现决策服务进程的标准健康检查协议（grpc.health.v1）。
// 协议选型（TODO B 类条目一）：决策与存储同为 gRPC 服务，两侧统一用标准健康
// 检查协议探活，复用业务 gRPC 端口，不另开 HTTP 健康端口；与存储侧
// server.NewHealth 同口径。决策侧判据由装配方经 ready 注入，取进程装配与监听
// 完成状态，不读取重建窗口与失联四态（D87、D317）；Check 每次查询求值，Watch
// 流内按周期重查并推送变化。
type grpcServer struct {
	grpc_health_v1.UnimplementedHealthServer
	ready func() bool
}

// NewGrpcServer 返回决策服务进程的标准健康检查服务（grpc.health.v1）。
// 就绪判据由装配方经 ready 注入：进程装配与监听完成即就绪（D87、D317），
// 本包不耦合索引与失联实现；ready 为 nil 时视为恒就绪。
func NewGrpcServer(ready func() bool) grpc_health_v1.HealthServer {
	return &grpcServer{ready: ready}
}

// evaluate 求值当前就绪状态（D87、D317）：判据注入见 NewGrpcServer。
func (s *grpcServer) evaluate() grpc_health_v1.HealthCheckResponse_ServingStatus {
	if s.ready == nil || s.ready() {
		return grpc_health_v1.HealthCheckResponse_SERVING
	}
	return grpc_health_v1.HealthCheckResponse_NOT_SERVING
}

// Check 每次查询重新求值判据（D87、D317）：装配与监听状态在下次探针即生效。
func (s *grpcServer) Check(_ context.Context, _ *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	return &grpc_health_v1.HealthCheckResponse{Status: s.evaluate()}, nil
}

// Watch 进入即推当前状态，随后按 watchPollInterval 周期重查判据，判据变化即推送；
// 循环随流断开退出，不留后台任务。
func (s *grpcServer) Watch(_ *grpc_health_v1.HealthCheckRequest, stream grpc.ServerStreamingServer[grpc_health_v1.HealthCheckResponse]) error {
	sent := grpc_health_v1.HealthCheckResponse_UNKNOWN
	ticker := time.NewTicker(watchPollInterval)
	defer ticker.Stop()
	for {
		if st := s.evaluate(); st != sent {
			sent = st
			if err := stream.Send(&grpc_health_v1.HealthCheckResponse{Status: st}); err != nil {
				return err
			}
		}
		select {
		case <-stream.Context().Done():
			return nil
		case <-ticker.C:
		}
	}
}
