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
// NOT_SERVING；运行期盘故障翻转经 NewHealthWithProbe 的盘探测循环联动。
func NewHealth(ready func() bool) grpc_health_v1.HealthServer {
	return newHealthServer(ready)
}

// NewHealthWithProbe 返回健康检查服务并接入盘探测联动（D190）：初始化口径与
// NewHealth 一致，probe 的探测循环经 SetServingStatus 联动翻转服务状态；probe
// 取 nil 时行为与 NewHealth 一致。返回具体类型，main 注册 gRPC 服务与探测联动
// 共用同一实例。
func NewHealthWithProbe(ready func() bool, probe *DiskProbe) *stdhealth.Server {
	hs := newHealthServer(ready)
	probe.attach(hs)
	return hs
}

// newHealthServer 建立健康服务并按 Ready 注入口径设置初始状态（D46）。
func newHealthServer(ready func() bool) *stdhealth.Server {
	hs := stdhealth.NewServer()
	if ready == nil || ready() {
		hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	} else {
		hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	}
	return hs
}
