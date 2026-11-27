package health

import (
	stdhealth "google.golang.org/grpc/health"
	grpc_health_v1 "google.golang.org/grpc/health/grpc_health_v1"
)

// NewGrpcServer 返回决策服务进程的标准健康检查服务（grpc.health.v1）。
// 协议选型（TODO B 类条目一）：决策与存储同为 gRPC 服务，两侧统一用标准健康
// 检查协议探活，复用业务 gRPC 端口，不另开 HTTP 健康端口；grpc-go 自带协议
// 实现（Check/Watch 全量），不引新依赖。与存储侧 server.NewHealth 同口径。
// 就绪判据由装配方经 ready 注入（决策侧建议传重建窗口关闭：index.Rebuild.Open
// 为 false 即就绪），本包不耦合索引实现；注册进 gRPC server 的装配属决策服务
// 与取回组件挂载步骤，本前置只把协议实现与测试备好。
func NewGrpcServer(ready func() bool) grpc_health_v1.HealthServer {
	hs := stdhealth.NewServer()
	if ready == nil || ready() {
		hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	} else {
		hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	}
	return hs
}