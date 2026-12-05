package server

import (
	stdhealth "google.golang.org/grpc/health"
	grpc_health_v1 "google.golang.org/grpc/health/grpc_health_v1"
)

// NewHealth 返回存储节点的标准健康检查服务（grpc.health.v1）。
// 协议选型（TODO B 类条目一）：存储与决策同为 gRPC 服务，就绪判定统一走标准
// 健康检查协议，探活复用业务 gRPC 端口与连接，不另开 HTTP 健康端口；grpc-go
// 自带协议实现（Check/Watch 全量），不引新依赖。
// 就绪状态与 BlockStore 的 Ready 同源（D46）：启动装配完成即 SERVING，未就绪
// NOT_SERVING；当前 Ready 无运行期翻转路径，翻转接入摘除编排时改用
// SetServingStatus 联动。
func NewHealth(ready func() bool) grpc_health_v1.HealthServer {
	hs := stdhealth.NewServer()
	if ready == nil || ready() {
		hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	} else {
		hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	}
	return hs
}
