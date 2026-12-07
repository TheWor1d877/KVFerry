//go:build !linux || !cgo

package transfer

// NewPlatformAssembler 是装配器工厂（R139、D121）：非 Linux 或 CGO_ENABLED=0
// 构建下返回回环装配器，verbs 绑定被 build tag 隔离在 linux && cgo 文件内，
// 其余形态维持回环装配器，rdma 路径行为与既有回环形态一致（D121）。cfg 为
// 真实装配器的参数口径（D60），回环形态不消费。
func NewPlatformAssembler(cfg VerbsConfig) RDMAAssembler {
	return NewLoopbackAssembler()
}
