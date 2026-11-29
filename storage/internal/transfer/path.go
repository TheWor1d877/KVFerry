package transfer

import (
	"errors"
	"fmt"

	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// Path 是数据通道路径，取值与配置键 transfer_path 一致（D60）。
type Path string

const (
	// PathTCP 走既有 TCP 数据通道，行为不随路径开关改变。
	PathTCP Path = "tcp"
	// PathRDMA 预留给后续章节的 RDMA 通道，M9 只落空实现。
	PathRDMA Path = "rdma"
)

// 路径相关的哨兵错误。调用方用 errors.Is 判定，日志只记一条原因。
var (
	// ErrUnknownPath 表示配置值不是 tcp 或 rdma。
	ErrUnknownPath = errors.New("unknown transfer path")
	// ErrRDMAUnavailable 表示 RDMA 通道尚未实现。切到 rdma 的装配尽早失败，
	// 不静默退化成 TCP，避免配置与实际路径不一致。
	ErrRDMAUnavailable = errors.New("rdma path not implemented")
)

// ParsePath 把配置字符串解析为 Path，只接受 tcp 与 rdma。
func ParsePath(s string) (Path, error) {
	switch p := Path(s); p {
	case PathTCP, PathRDMA:
		return p, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrUnknownPath, s)
	}
}

// Channel 是路径无关的数据通道最小契约。M9 只需要路径标识与关闭；收发方法由
// 各路径自己的实现提供，具体接线在 M3 与 M4 完成。
type Channel interface {
	Path() Path
	Close() error
}

// TCPChannel 是 tcp 路径的通道句柄，复用已装配的发送端 Server。
type TCPChannel struct {
	srv *Server
}

// Path 返回 tcp。
func (c *TCPChannel) Path() Path { return PathTCP }

// Server 返回底层发送端，供装配方接入发送逻辑。
func (c *TCPChannel) Server() *Server { return c.srv }

// Close 关闭底层发送端；srv 为 nil 时是空操作，便于只做路径选择的场景。
func (c *TCPChannel) Close() error {
	if c.srv == nil {
		return nil
	}
	return c.srv.Close()
}

// RDMAChannel 是 RDMA 数据通道的占位实现，真实收发留待后续章节。Select 在装配期
// 就拒绝 rdma（ErrRDMAUnavailable），本类型不再经 Select 产出；Send/Recv 的运行期
// 报错保留作防线，防止绕过装配直接使用。
type RDMAChannel struct{}

// Path 返回 rdma。
func (c *RDMAChannel) Path() Path { return PathRDMA }

// Send 是空实现，固定返回 ErrRDMAUnavailable。
func (c *RDMAChannel) Send(Frame) error {
	return fmt.Errorf("%w: send", ErrRDMAUnavailable)
}

// Recv 是空实现，固定返回 ErrRDMAUnavailable。
func (c *RDMAChannel) Recv() (Frame, error) {
	return Frame{}, fmt.Errorf("%w: recv", ErrRDMAUnavailable)
}

// Close 无资源可释放。
func (c *RDMAChannel) Close() error { return nil }

// Select 按路径返回数据通道：tcp 复用传入的发送端；rdma 当前是空实现，装配期
// 直接返回 ErrRDMAUnavailable，不静默退化成 TCP，避免配置与实际路径不一致。
// log 非 nil 时打一条带 path 字段的选择日志，切换路径后日志字段随之变化；
// 传入 nil 表示调用方自行记录。
func Select(p Path, srv *Server, log *telemetry.Logger) (Channel, error) {
	var ch Channel
	switch p {
	case PathTCP:
		ch = &TCPChannel{srv: srv}
	case PathRDMA:
		if log != nil {
			log.Warn("transfer path unavailable", telemetry.Fields{
				Path:   string(p),
				Result: "rdma_unavailable",
				Reason: ErrRDMAUnavailable.Error(),
			})
		}
		return nil, fmt.Errorf("%w: %q is a stub, refusing assembly", ErrRDMAUnavailable, p)
	default:
		if log != nil {
			log.Warn("transfer path invalid", telemetry.Fields{
				Path:   string(p),
				Result: "invalid",
				Reason: ErrUnknownPath.Error(),
			})
		}
		return nil, fmt.Errorf("%w: %q", ErrUnknownPath, p)
	}

	// 路径只在此处选一次，后续连接、期限与额度行为不因开关改变（D56）。
	if log != nil {
		log.Info("transfer path selected", telemetry.Fields{
			Path:   string(ch.Path()),
			Result: "ok",
		})
	}
	return ch, nil
}
