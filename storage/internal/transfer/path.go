package transfer

import (
	"errors"
	"fmt"
	"net"

	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// Path 是数据通道路径，取值与配置键 transfer_path 一致（D60）。
type Path string

const (
	// PathTCP 走既有 TCP 数据通道，行为不随路径开关改变。
	PathTCP Path = "tcp"
	// PathRDMA 走 RDMA 数据通道；装配期建立 verbs 通道并注册暂存内存区（D184）。
	PathRDMA Path = "rdma"
)

// 路径相关的哨兵错误。调用方用 errors.Is 判定，日志只记一条原因。
var (
	// ErrUnknownPath 表示配置值不是 tcp 或 rdma。
	ErrUnknownPath = errors.New("unknown transfer path")
	// ErrRDMAUnavailable 表示 RDMA 通道装配失败：verbs 不可用、注册失败或装配器缺失。
	// 装配期直接失败，不静默退化成 TCP，避免配置与实际路径不一致（D121）。
	ErrRDMAUnavailable = errors.New("rdma path assembly failed")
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

// Channel 是路径无关的数据通道最小契约。当前只需要路径标识与关闭；收发方法由
// 各路径自己的实现提供，具体接线在发送端与接收端完成。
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

// RDMARegion 是装配期注册的暂存内存区：基址、rkey 与字节数（D184）。
type RDMARegion struct {
	Addr  uint64
	RKey  uint32
	Bytes int64
}

// RDMAVerbs 是 verbs 通道与注册内存的最小抽象（D184）。
// 装配期由 RDMAAssembler 建立通道并注册暂存区；运行期 Registry 为读缓存注册单块缓冲。
// 真实 verbs 通道由装配方经该接口注入（D185）。
type RDMAVerbs interface {
	Register(data []byte) (cache.Region, error)
	Unregister(region cache.Region) error
	Close() error
}

// RDMAAssembler 在装配期建立 verbs 通道并注册暂存内存区（D121）。
// 任一步失败返回错误，调用方按装配失败退出，不退化 TCP。
type RDMAAssembler interface {
	Assemble(stagingBytes int64) (RDMAVerbs, RDMARegion, error)
}

// RDMAChannel 是 rdma 路径的通道句柄：持有 verbs 通道与注册的暂存区。
type RDMAChannel struct {
	verbs  RDMAVerbs
	region RDMARegion
}

// Path 返回 rdma。
func (c *RDMAChannel) Path() Path { return PathRDMA }

// Region 返回装配期注册的暂存内存区。
func (c *RDMAChannel) Region() RDMARegion { return c.region }

// Registrar 返回读缓存可用的注册抽象；verbs 未装配时返回 nil。
func (c *RDMAChannel) Registrar() cache.Registrar {
	if c.verbs == nil {
		return nil
	}
	return c.verbs
}

// Close 关闭 verbs 通道并释放注册。
func (c *RDMAChannel) Close() error {
	if c.verbs == nil {
		return nil
	}
	return c.verbs.Close()
}

// ExchangeServer 是 RDMA 通道的被动方地址交换入口（D184）：真实 verbs 暂存
// 通道实现该方法，数据通道在 peek 命中交换魔数时把连接转交过来。
type ExchangeServer interface {
	ServeExchange(net.Conn) error
}

// ServeExchange 把连接转交底层 verbs 暂存通道执行地址交换（D184）：底层未
// 实现交换入口时按装配失败返回，不退化成 TCP。
func (c *RDMAChannel) ServeExchange(conn net.Conn) error {
	if c.verbs == nil {
		return fmt.Errorf("%w: exchange", ErrRDMAUnavailable)
	}
	server, ok := c.verbs.(ExchangeServer)
	if !ok {
		return fmt.Errorf("%w: exchange unsupported", ErrRDMAUnavailable)
	}
	return server.ServeExchange(conn)
}

// Send 固定返回 ErrRDMAUnavailable：RDMA 数据面用 RDMA READ 直读远端注册内存，
// 不经 TCP 帧收发（D185）。
func (c *RDMAChannel) Send(Frame) error {
	return fmt.Errorf("%w: send", ErrRDMAUnavailable)
}

// Recv 固定返回 ErrRDMAUnavailable：RDMA 数据面用 RDMA READ 直读远端注册内存，
// 不经 TCP 帧收发（D185）。
func (c *RDMAChannel) Recv() (Frame, error) {
	return Frame{}, fmt.Errorf("%w: recv", ErrRDMAUnavailable)
}

// SelectOptions 是路径装配选项：tcp 复用发送端，rdma 注入装配器与暂存区字节数。
type SelectOptions struct {
	Server       *Server
	Log          *telemetry.Logger
	RDMA         RDMAAssembler
	StagingBytes int64
}

// Select 按路径返回数据通道，是 SelectWithOptions 的兼容入口。
// tcp 复用传入的发送端；rdma 未注入装配器时按装配失败返回，不静默退化成 TCP（D121）。
func Select(p Path, srv *Server, log *telemetry.Logger) (Channel, error) {
	return SelectWithOptions(p, SelectOptions{Server: srv, Log: log})
}

// SelectWithOptions 按路径返回数据通道并在 rdma 下完成装配（D120、D121）。
// 路径只在此处选一次，后续连接、期限与额度行为不因开关改变（D56）。
func SelectWithOptions(p Path, opts SelectOptions) (Channel, error) {
	switch p {
	case PathTCP:
		ch := &TCPChannel{srv: opts.Server}
		logSelected(opts.Log, ch)
		return ch, nil
	case PathRDMA:
		if opts.RDMA == nil {
			logRDMAFailed(opts.Log, "rdma_assembler_missing", errors.New("rdma assembler not injected"))
			return nil, fmt.Errorf("%w: rdma assembler not injected", ErrRDMAUnavailable)
		}
		verbs, region, err := opts.RDMA.Assemble(opts.StagingBytes)
		if err != nil {
			if verbs != nil {
				_ = verbs.Close()
			}
			logRDMAFailed(opts.Log, "rdma_assembly_failed", err)
			return nil, fmt.Errorf("%w: %v", ErrRDMAUnavailable, err)
		}
		ch := &RDMAChannel{verbs: verbs, region: region}
		if opts.Log != nil {
			opts.Log.Info("transfer path selected", telemetry.Fields{
				Path:   string(ch.Path()),
				Result: "ok",
				Bytes:  region.Bytes,
			})
		}
		return ch, nil
	default:
		if opts.Log != nil {
			opts.Log.Warn("transfer path invalid", telemetry.Fields{
				Path:   string(p),
				Result: "invalid",
				Reason: ErrUnknownPath.Error(),
			})
		}
		return nil, fmt.Errorf("%w: %q", ErrUnknownPath, p)
	}
}

func logSelected(log *telemetry.Logger, ch Channel) {
	if log == nil {
		return
	}
	log.Info("transfer path selected", telemetry.Fields{
		Path:   string(ch.Path()),
		Result: "ok",
	})
}

func logRDMAFailed(log *telemetry.Logger, result string, err error) {
	if log == nil {
		return
	}
	log.Warn("transfer path unavailable", telemetry.Fields{
		Path:   string(PathRDMA),
		Result: result,
		Reason: err.Error(),
	})
}
