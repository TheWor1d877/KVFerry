package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// 存储角色取值（D281）：local 为引擎同机入口节点，remote 为远端存储成员。
const (
	RoleLocal  = "local"
	RoleRemote = "remote"
)

// DefaultEventBufferCapacity 是事件环形缓冲容量的缺省值（D171）：与
// event.DefaultCapacity 同值，取值口径为正式跑最大单轮事件量乘安全系数。
const DefaultEventBufferCapacity = 65536

// DefaultRDMAStagingPinPct 是 RDMA 暂存占读缓存比例的缺省上限（D182）。
const DefaultRDMAStagingPinPct = 50

// RDMA 数据通道配置键的缺省值（D60）：QP 数与显存池容量缺省取标定值，标定值
// 未回填前 QP 数取 1、显存池容量 0 表示未配置；轮询批与条带化阈值取文档缺省。
const (
	DefaultRDMAQPCount            = 1
	DefaultRDMACQPollBatch        = 32
	DefaultRDMAStripeThresholdMIB = 64
	DefaultRDMAHBMPoolMIB         = 0
)

// RDMA 设备定位键的缺省值（D310）：端口缺省 1，GID 索引 0 表示自动选择。
const (
	DefaultRDMAPortNum  uint8 = 1
	DefaultRDMAGIDIndex       = 0
)

// DefaultProbeMode 是盘探测方式的缺省取值（D190）：read 在可达性检查之上加
// 探测文件写读回读，覆盖面最全。
const DefaultProbeMode = "read"

// DefaultPinGracePeriod 是段 pin 超期宽限的缺省值（D254）。
const DefaultPinGracePeriod = 30 * time.Second

// 盘探测周期与两个阈值的缺省值（D190）：当前为部署演练回填前的临时保守值，
// 演练实测后回填正式缺省值。
const (
	DefaultProbeIntervalS        = 30
	DefaultProbeFailThreshold    = 3
	DefaultProbeSuccessThreshold = 3
)

// Config 是存储节点运行配置，字段口径见 D42。
type Config struct {
	NodeID             string
	DecisionEndpoint   string
	DataDir            string
	CapacityBytes      int64
	EngineEndpoint     string
	Listen             string
	ReadCacheBytes     int64
	NVMEWatermarkPct   int
	HeartbeatIntervalS int

	SaveRateRatio float64
	PinQuotaBytes int64
	PinTTLS       int64
	// BlockTTLS 是块写入后的存活时长（D278），秒；0 关闭 TTL 释放，负数拒绝。
	BlockTTLS           int64
	ManifestShardBlocks int
	// Role 是存储角色（D281），取 local 或 remote。
	Role string
	// RemoteEntry 是本地角色下沉与回源使用的入口地址列表（D281），1 到 2 项。
	RemoteEntry []string
	// Members 是远端角色建环的成员地址列表（D281、D282），含本机地址。
	Members []string
	// ReplicationFactor 是远端副本数（D281），缺省 1。
	ReplicationFactor int
	// MinAck 是入口写判定成功所需的最少确认副本数（D281），缺省 1。
	MinAck int
	// RemoteToken 是节点互调携带的 Bearer token（D283），空串不附 metadata。
	// RemoteTokenFile 是 Secret 挂载的 token 文件路径（D316）；配置文件只写路径，
	// token 原文不进 ConfigMap。
	RemoteToken     string
	RemoteTokenFile string
	RPCMaxMessageMB int
	AuditIntervalS  int
	AuditSamplePct  int
	AuditMaxMbps    int
	// EventBufferCapacity 是事件环形缓冲容量（D171），条数口径；取值按正式跑
	// 最大单轮事件量乘安全系数，缺省 DefaultEventBufferCapacity。
	EventBufferCapacity int
	// TransferPath 是数据通道路径，取 tcp 或 rdma（D60）。
	TransferPath string
	// TransferListen 是数据通道监听地址，与 gRPC 监听分开（D57、D58）。双实例
	// 演练时两个进程各取不同端口，gRPC 与数据通道也各取不同端口。
	TransferListen string
	// RateLimitMbps 是数据帧令牌桶限速（D60），0 表示关闭；只作用于数据通道，
	// 控制面批量查询与完成事件不经过令牌桶。
	RateLimitMbps int
	// RDMAStagingPinPct 是 RDMA 暂存占读缓存容量的比例上限（D182），缺省 50。
	// 到达上限时 LookupBlocks 延迟回地址。
	RDMAStagingPinPct int
	// RDMAQPCount 是单请求条带化 QP 数（D60 rdma_qp_count），缺省 1；装配期
	// 每条交换连接建立一组该数量的 RC QP（D185），组数随对端 exchange 地址增加，
	// 而非每个来源节点各固定一组；标定回填前的保守值。
	RDMAQPCount int
	// RDMACQPollBatch 是 CQ 轮询单批完成事件数（D60 rdma_cq_poll_batch），缺省 32。
	RDMACQPollBatch int
	// RDMAStripeThresholdMIB 是条带化阈值（D60 rdma_stripe_threshold_mib），MiB
	// 口径，缺省 64；块字节不超过该阈值时单段读完，超过才按 QP 数拆段（D185、R140）。
	RDMAStripeThresholdMIB int
	// RDMAHBMPoolMIB 是直落显存中转池容量（D60 rdma_hbm_pool_mib），MiB 口径；
	// 消费方为取回组件的接收落点（R119），存储节点只解析与校验不消费该值；
	// 0 表示未配置，标定值回填后替代该哨兵。
	RDMAHBMPoolMIB int
	// RDMADevice 是 verbs 设备名（D310 rdma_device），空表示取第一台设备。
	RDMADevice string
	// RDMAPortNum 是 verbs 端口号（D310 rdma_port_num），取值 1..255，缺省 1。
	RDMAPortNum uint8
	// RDMAGIDIndex 是本端 GID 表索引（D310 rdma_gid_index），取非负整数；0 表示
	// 自动选择首个 IPv4-mapped 项，非零时直接用该索引。
	RDMAGIDIndex int
	// ProbeMode 是盘探测方式（D190），取 stat 或 read：stat 只检查数据目录与
	// 探测文件可达，read 在 stat 之上加探测文件写读回读。
	ProbeMode string
	// ProbeIntervalS 是盘探测周期（D190），秒。
	ProbeIntervalS int
	// ProbeFailThreshold 是连续失败翻转 NOT_SERVING 的次数（D190）。
	ProbeFailThreshold int
	// ProbeSuccessThreshold 是连续成功恢复 SERVING 的次数（D190）。
	ProbeSuccessThreshold int
	// DirectRead 是直读定档开关（D252），键 direct_read_enabled 缺省 false；开启时
	// 直读命中项携段路径与现算 CRC 并对段加读 pin。
	DirectRead bool
	// PinGracePeriod 是段 pin 超期宽限（D254），缺省 DefaultPinGracePeriod，取零或
	// 负装配报错；直读命中的段 pin 以该宽限为 TTL。
	PinGracePeriod time.Duration
	// T1TablePath 是 T1 产物表文件路径（D253），键 t1_table_path；空表示未配置，
	// 写入限速关闭。
	T1TablePath string
	// TLSCertFile、TLSKeyFile、TLSCAFile 是服务端 mTLS 证书、私钥与 CA（D283），
	// 三项同配或全空；部分配置在 Load 阶段报错。
	TLSCertFile string
	TLSKeyFile  string
	TLSCAFile   string
	// TLSClientCertFile、TLSClientKeyFile 是远端客户端独立证书与私钥（D283），
	// 两项同配或全空；全空时回退到服务端证书，需其含 ClientAuth EKU。
	TLSClientCertFile string
	TLSClientKeyFile  string
	// AuthRequired 为 true 时 gRPC 与数据通道校验 Bearer token（D283、D316），
	// 缺省 true；管理面不随本开关，始终校验。
	AuthRequired bool
	// AuthTokens 是静态 Bearer token 白名单（D283），内联列表与文件合并后的结果。
	AuthTokens []string
	// AuthTokensFile 是 token 列表文件路径（D283），可选。
	AuthTokensFile string
}

type fileConfig struct {
	NodeID             string `yaml:"node_id"`
	DecisionEndpoint   string `yaml:"decision_endpoint"`
	DataDir            string `yaml:"data_dir"`
	CapacityBytes      *int64 `yaml:"capacity_bytes"`
	EngineEndpoint     string `yaml:"engine_endpoint"`
	Listen             string `yaml:"listen"`
	ReadCacheBytes     *int64 `yaml:"read_cache_bytes"`
	NVMEWatermarkPct   *int   `yaml:"nvme_watermark_pct"`
	HeartbeatIntervalS *int   `yaml:"heartbeat_interval_s"`

	SaveRateRatio       *float64 `yaml:"save_rate_ratio"`
	PinQuotaBytes       *int64   `yaml:"pin_quota_bytes"`
	PinTTLS             *int64   `yaml:"pin_ttl_s"`
	BlockTTLS           *int64   `yaml:"block_ttl_s"`
	ManifestShardBlocks *int     `yaml:"manifest_shard_blocks"`
	// 存储角色（D281），取 local 或 remote。
	Role string `yaml:"role"`
	// 本地角色的入口地址列表（D281），1 到 2 项。
	RemoteEntry []string `yaml:"remote_entry"`
	// 远端角色的环成员（D281、D282），含本机地址。
	Members []string `yaml:"members"`
	// 空值表示未配置，缺省值由 defaults 补 1；远端副本数（D281）。
	ReplicationFactor *int `yaml:"replication_factor"`
	// 空值表示未配置，缺省值由 defaults 补 1；入口写最少确认数（D281）。
	MinAck *int `yaml:"min_ack"`
	// 空串表示未配置；节点互调 token（D283）。生产部署走 remote_token_file，
	// 两项同配按配置错误拒绝（D316）。
	RemoteToken string `yaml:"remote_token"`
	// 空串表示未配置；Secret 挂载的节点互调 token 文件路径（D316）。
	RemoteTokenFile     string `yaml:"remote_token_file"`
	RPCMaxMessageMB     *int   `yaml:"rpc_max_message_mb"`
	AuditIntervalS      *int   `yaml:"audit_interval_s"`
	AuditSamplePct      *int   `yaml:"audit_sample_pct"`
	AuditMaxMbps        *int   `yaml:"audit_max_mbps"`
	EventBufferCapacity *int   `yaml:"event_buffer_capacity"`
	// 空串表示未配置，缺省值由 defaults 补 tcp；与其余字符串键的用法一致。
	TransferPath string `yaml:"transfer_path"`
	// 空串表示未配置，缺省值由 defaults 补 :9101；数据通道监听与 gRPC 分开。
	TransferListen string `yaml:"transfer_listen"`
	RateLimitMbps  *int   `yaml:"rate_limit_mbps"`
	// 空值表示未配置，缺省值由 defaults 补 50；RDMA 暂存占读缓存比例上限（D182）。
	RDMAStagingPinPct *int `yaml:"rdma_staging_pin_pct"`
	// 空值表示未配置，缺省值由 defaults 补 1；单请求条带化 QP 数（D60）。
	RDMAQPCount *int `yaml:"rdma_qp_count"`
	// 空值表示未配置，缺省值由 defaults 补 32；CQ 轮询单批完成事件数（D60）。
	RDMACQPollBatch *int `yaml:"rdma_cq_poll_batch"`
	// 空值表示未配置，缺省值由 defaults 补 64；条带化阈值，MiB 口径（D60）。
	RDMAStripeThresholdMIB *int `yaml:"rdma_stripe_threshold_mib"`
	// 空值表示未配置，缺省 0 表示未配置；直落显存中转池容量（D60），消费方
	// 为取回组件（R119）。
	RDMAHBMPoolMIB *int `yaml:"rdma_hbm_pool_mib"`
	// 字符串键，空表示未配置，缺省取第一台 verbs 设备（D310）。
	RDMADevice any `yaml:"rdma_device"`
	// 空值表示未配置，缺省值由 defaults 补 1；verbs 端口号取 1..255（D310）。
	RDMAPortNum *int `yaml:"rdma_port_num"`
	// 空值表示未配置，缺省 0 表示自动选择；本端 GID 表索引，非负（D310）。
	RDMAGIDIndex *int `yaml:"rdma_gid_index"`
	// 空串表示未配置，缺省值由 defaults 补 read；盘探测方式（D190）。
	ProbeMode string `yaml:"probe_mode"`
	// 空值表示未配置，缺省值由 defaults 补 30；盘探测周期（D190）。
	ProbeIntervalS *int `yaml:"probe_interval_s"`
	// 空值表示未配置，缺省值由 defaults 补 3；连续失败翻转次数（D190）。
	ProbeFailThreshold *int `yaml:"probe_fail_threshold"`
	// 空值表示未配置，缺省值由 defaults 补 3；连续成功恢复次数（D190）。
	ProbeSuccessThreshold *int `yaml:"probe_success_threshold"`
	// 未配置取 false；直读定档开关（D252），部署按同主机探测定档结果配置。
	DirectRead *bool `yaml:"direct_read_enabled"`
	// 空串表示未配置，缺省值由 defaults 补 30s；段 pin 超期宽限，时长形如 30s、1m（D254）。
	PinGracePeriod string `yaml:"pin_grace_period"`
	// 空串表示未配置，限速关闭；T1 产物表文件路径（D253）。
	T1TablePath string `yaml:"t1_table_path"`
	// 三项同配或全空；服务端 mTLS 证书、私钥与 CA（D283）。
	TLSCertFile string `yaml:"tls_cert_file"`
	TLSKeyFile  string `yaml:"tls_key_file"`
	TLSCAFile   string `yaml:"tls_ca_file"`
	// 两项同配或全空；全空回退服务端证书做客户端证书（D283）。
	TLSClientCertFile string `yaml:"tls_client_cert_file"`
	TLSClientKeyFile  string `yaml:"tls_client_key_file"`
	// 未配置取 false；开启后缺 token 或 token 不在白名单一律 Unauthenticated（D283）。
	AuthRequired *bool `yaml:"auth_required"`
	// 静态 token 列表，空列表合法但 auth_required 为 true 时拒绝装载（D283）。
	AuthTokens []string `yaml:"auth_tokens"`
	// 可选；YAML 列表文件，与内联 auth_tokens 合并，重复 token 报错（D283）。
	AuthTokensFile string `yaml:"auth_tokens_file"`
}

func defaults() Config {
	return Config{
		Listen:             ":9100",
		ReadCacheBytes:     64 << 30,
		NVMEWatermarkPct:   90,
		HeartbeatIntervalS: 30,

		// save_rate_ratio 未配置时限速关闭（D253），取 0 表示关闭；ratio 配置正值
		// 且 t1_table_path 未配置时限速关闭继续启动（装配打点 reason 记
		// t1_table_path missing），写速率上限按 T1 产物写方向 p25 带宽乘比例折算。
		SaveRateRatio:       0,
		PinQuotaBytes:       0,
		PinTTLS:             86400,
		BlockTTLS:           0,
		ManifestShardBlocks: 4096,
		Role:                "",
		RemoteEntry:         []string{},
		Members:             []string{},
		ReplicationFactor:   1,
		MinAck:              1,
		RPCMaxMessageMB:     10,
		AuditIntervalS:      3600,
		AuditSamplePct:      1,
		AuditMaxMbps:        128,
		EventBufferCapacity: DefaultEventBufferCapacity,
		// 段 pin 超期宽限缺省 30s（D254），零与负值在校验处拒绝。
		PinGracePeriod: DefaultPinGracePeriod,
		TransferPath:   "tcp",
		// 数据通道监听缺省留空，按 gRPC 监听端口加一推导（D60）：连接器按
		// storage_addr 的端口加一推数据面地址，两者必须相邻。显式配置优先。
		TransferListen: "",
		RateLimitMbps:  0,
		// RDMA 暂存缺省占读缓存一半，到达上限时延迟回地址（D182）。
		RDMAStagingPinPct: DefaultRDMAStagingPinPct,
		// RDMA 数据通道四项缺省（D60）：轮询批与条带化阈值取文档缺省，QP 数
		// 与显存池容量缺省取标定值，标定值未回填前 QP 数取 1、显存池 0 表示
		// 未配置。
		RDMAQPCount:            DefaultRDMAQPCount,
		RDMACQPollBatch:        DefaultRDMACQPollBatch,
		RDMAStripeThresholdMIB: DefaultRDMAStripeThresholdMIB,
		RDMAHBMPoolMIB:         DefaultRDMAHBMPoolMIB,
		// 设备名缺省空表示取第一台，端口 1，GID 0 表示自动选择（D310）。
		RDMADevice:   "",
		RDMAPortNum:  DefaultRDMAPortNum,
		RDMAGIDIndex: DefaultRDMAGIDIndex,
		// 盘探测四项缺省（D190）：read 方式、30 秒周期、3 次翻转与 3 次恢复，
		// 数值为演练回填前的临时保守值。
		ProbeMode:             DefaultProbeMode,
		ProbeIntervalS:        DefaultProbeIntervalS,
		ProbeFailThreshold:    DefaultProbeFailThreshold,
		ProbeSuccessThreshold: DefaultProbeSuccessThreshold,
		// 鉴权默认收紧（D316）：未显式关闭时 gRPC 与数据通道都要求 Bearer token。
		AuthRequired: true,
		AuthTokens:   []string{},
	}
}

// Load 解析 YAML 配置文件并按序套用 overrides 覆盖，返回生效配置与每个键的
// 来源条目，五项必填缺失时返回列出全部缺失键名的错误（D42）。覆盖串形如
// key=value，键名与 YAML 键一致，套用在文件值落位之后，同键后者胜；未知键、
// 缺等号与类型不合法在套用处报错拒绝启动。
func Load(path string, overrides []string) (Config, []Entry, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, nil, fmt.Errorf("read config: %w", err)
	}

	var fc fileConfig
	if err := yaml.Unmarshal(raw, &fc); err != nil {
		return Config{}, nil, fmt.Errorf("parse config: %w", err)
	}
	// 键出现集合用于区分「未配置」与「显式配置空值/缺省值」：本地角色禁止出现的
	// members、replication_factor、min_ack 即便写成本身缺省值也按违规拒绝（D281）。
	var presentKeys map[string]any
	_ = yaml.Unmarshal(raw, &presentKeys)
	present := func(key string) bool {
		_, ok := presentKeys[key]
		return ok
	}

	cfg := defaults()

	if fc.NodeID != "" {
		cfg.NodeID = fc.NodeID
	}
	if fc.DecisionEndpoint != "" {
		cfg.DecisionEndpoint = fc.DecisionEndpoint
	}
	if fc.DataDir != "" {
		cfg.DataDir = fc.DataDir
	}
	if fc.CapacityBytes != nil {
		cfg.CapacityBytes = *fc.CapacityBytes
	}
	if fc.EngineEndpoint != "" {
		cfg.EngineEndpoint = fc.EngineEndpoint
	}
	if fc.Listen != "" {
		cfg.Listen = fc.Listen
	}
	if fc.ReadCacheBytes != nil {
		cfg.ReadCacheBytes = *fc.ReadCacheBytes
	}
	if fc.NVMEWatermarkPct != nil {
		cfg.NVMEWatermarkPct = *fc.NVMEWatermarkPct
	}
	if fc.HeartbeatIntervalS != nil {
		cfg.HeartbeatIntervalS = *fc.HeartbeatIntervalS
	}

	if fc.SaveRateRatio != nil {
		cfg.SaveRateRatio = *fc.SaveRateRatio
	}
	if fc.PinQuotaBytes != nil {
		cfg.PinQuotaBytes = *fc.PinQuotaBytes
	}
	if fc.PinTTLS != nil {
		cfg.PinTTLS = *fc.PinTTLS
	}
	if fc.BlockTTLS != nil {
		cfg.BlockTTLS = *fc.BlockTTLS
	}
	if fc.ManifestShardBlocks != nil {
		cfg.ManifestShardBlocks = *fc.ManifestShardBlocks
	}
	cfg.Role = fc.Role
	if len(fc.RemoteEntry) > 0 {
		cfg.RemoteEntry = append([]string(nil), fc.RemoteEntry...)
	}
	if len(fc.Members) > 0 {
		cfg.Members = append([]string(nil), fc.Members...)
	}
	if fc.ReplicationFactor != nil {
		cfg.ReplicationFactor = *fc.ReplicationFactor
	}
	if fc.MinAck != nil {
		cfg.MinAck = *fc.MinAck
	}
	if fc.RemoteToken != "" {
		cfg.RemoteToken = fc.RemoteToken
	}
	cfg.RemoteTokenFile = fc.RemoteTokenFile
	if cfg.RemoteTokenFile != "" {
		if cfg.RemoteToken != "" {
			return Config{}, nil, fmt.Errorf("remote_token and remote_token_file must not both be set")
		}
		token, err := loadSecretToken(cfg.RemoteTokenFile)
		if err != nil {
			return Config{}, nil, err
		}
		cfg.RemoteToken = token
	}
	if fc.RPCMaxMessageMB != nil {
		cfg.RPCMaxMessageMB = *fc.RPCMaxMessageMB
	}
	if fc.AuditIntervalS != nil {
		cfg.AuditIntervalS = *fc.AuditIntervalS
	}
	if fc.AuditSamplePct != nil {
		cfg.AuditSamplePct = *fc.AuditSamplePct
	}
	if fc.AuditMaxMbps != nil {
		cfg.AuditMaxMbps = *fc.AuditMaxMbps
	}
	if fc.EventBufferCapacity != nil {
		cfg.EventBufferCapacity = *fc.EventBufferCapacity
	}
	if fc.TransferPath != "" {
		cfg.TransferPath = fc.TransferPath
	}
	if fc.TransferListen != "" {
		cfg.TransferListen = fc.TransferListen
	}
	if fc.RateLimitMbps != nil {
		cfg.RateLimitMbps = *fc.RateLimitMbps
	}
	if fc.RDMAStagingPinPct != nil {
		cfg.RDMAStagingPinPct = *fc.RDMAStagingPinPct
	}
	if fc.RDMAQPCount != nil {
		cfg.RDMAQPCount = *fc.RDMAQPCount
	}
	if fc.RDMACQPollBatch != nil {
		cfg.RDMACQPollBatch = *fc.RDMACQPollBatch
	}
	if fc.RDMAStripeThresholdMIB != nil {
		cfg.RDMAStripeThresholdMIB = *fc.RDMAStripeThresholdMIB
	}
	if fc.RDMAHBMPoolMIB != nil {
		cfg.RDMAHBMPoolMIB = *fc.RDMAHBMPoolMIB
	}
	if fc.RDMADevice != nil {
		name, ok := fc.RDMADevice.(string)
		if !ok {
			return Config{}, nil, fmt.Errorf("rdma_device must be a string, got %T", fc.RDMADevice)
		}
		cfg.RDMADevice = name
	}
	if fc.RDMAPortNum != nil {
		n := *fc.RDMAPortNum
		if n < 1 || n > 255 {
			return Config{}, nil, fmt.Errorf("rdma_port_num must be in [1, 255], got %d", n)
		}
		cfg.RDMAPortNum = uint8(n)
	}
	if fc.RDMAGIDIndex != nil {
		cfg.RDMAGIDIndex = *fc.RDMAGIDIndex
	}
	if fc.ProbeMode != "" {
		cfg.ProbeMode = fc.ProbeMode
	}
	if fc.ProbeIntervalS != nil {
		cfg.ProbeIntervalS = *fc.ProbeIntervalS
	}
	if fc.ProbeFailThreshold != nil {
		cfg.ProbeFailThreshold = *fc.ProbeFailThreshold
	}
	if fc.ProbeSuccessThreshold != nil {
		cfg.ProbeSuccessThreshold = *fc.ProbeSuccessThreshold
	}
	if fc.DirectRead != nil {
		cfg.DirectRead = *fc.DirectRead
	}
	if fc.PinGracePeriod != "" {
		d, err := time.ParseDuration(fc.PinGracePeriod)
		if err != nil {
			return Config{}, nil, fmt.Errorf("pin_grace_period invalid duration %q: %w", fc.PinGracePeriod, err)
		}
		cfg.PinGracePeriod = d
	}
	if fc.T1TablePath != "" {
		cfg.T1TablePath = fc.T1TablePath
	}
	cfg.TLSCertFile = fc.TLSCertFile
	cfg.TLSKeyFile = fc.TLSKeyFile
	cfg.TLSCAFile = fc.TLSCAFile
	cfg.TLSClientCertFile = fc.TLSClientCertFile
	cfg.TLSClientKeyFile = fc.TLSClientKeyFile
	if fc.AuthRequired != nil {
		cfg.AuthRequired = *fc.AuthRequired
	}
	for _, token := range fc.AuthTokens {
		if token == "" {
			return Config{}, nil, fmt.Errorf("auth_tokens token must not be empty")
		}
		cfg.AuthTokens = append(cfg.AuthTokens, token)
	}
	cfg.AuthTokensFile = fc.AuthTokensFile
	if cfg.AuthTokensFile != "" {
		fileTokens, err := loadTokenFile(cfg.AuthTokensFile)
		if err != nil {
			// 部署清单把 Secret 挂到固定路径（D283、D316）：显式关闭
			// auth_required 时允许文件缺失按空白名单继续启动，缺省开启校验
			// 时缺失即报错。
			if errors.Is(err, os.ErrNotExist) && !cfg.AuthRequired {
				fileTokens = nil
			} else {
				return Config{}, nil, err
			}
		}
		for _, token := range fileTokens {
			if slices.Contains(cfg.AuthTokens, token) {
				return Config{}, nil, fmt.Errorf("auth token configured both inline and in %s", cfg.AuthTokensFile)
			}
			cfg.AuthTokens = append(cfg.AuthTokens, token)
		}
	}

	// 命中的键写入出现集合：角色专属键的禁止校验对覆盖值同样生效（D281），
	// 与把该键写进 YAML 的口径一致；命中键同时记入覆盖集合，供来源条目标 L3。
	overrideHit := map[string]bool{}
	for _, ov := range overrides {
		if err := applyOverride(&cfg, ov); err != nil {
			return Config{}, nil, err
		}
		if key, _, ok := strings.Cut(ov, "="); ok {
			presentKeys[strings.TrimSpace(key)] = struct{}{}
			overrideHit[strings.TrimSpace(key)] = true
		}
	}

	var missing []string
	if cfg.NodeID == "" {
		missing = append(missing, "node_id")
	}
	if cfg.DecisionEndpoint == "" {
		missing = append(missing, "decision_endpoint")
	}
	if cfg.DataDir == "" {
		missing = append(missing, "data_dir")
	}
	if cfg.CapacityBytes <= 0 {
		missing = append(missing, "capacity_bytes")
	}
	if cfg.EngineEndpoint == "" {
		missing = append(missing, "engine_endpoint")
	}
	if len(missing) > 0 {
		return Config{}, nil, fmt.Errorf("missing required config keys: %s", strings.Join(missing, ", "))
	}

	// 角色与角色专属键一次校验：违规项全部收集后合并报错，避免逐条试错（D281）。
	if err := validateRole(cfg, present); err != nil {
		return Config{}, nil, err
	}

	if cfg.SaveRateRatio < 0 || cfg.SaveRateRatio > 1 {
		return Config{}, nil, fmt.Errorf("save_rate_ratio must be in [0, 1], got %v", cfg.SaveRateRatio)
	}

	// 段 pin 超期宽限必须为正时长（D254）：零与负值无意义，显式配置非法值拒绝，
	// 不静默兜底。
	if cfg.PinGracePeriod <= 0 {
		return Config{}, nil, fmt.Errorf("pin_grace_period must be positive, got %s", cfg.PinGracePeriod)
	}

	// 块存活期取非负整数秒（D278）：0 表示关闭 TTL 释放，负值无意义，拒绝而不是按 0 处理。
	if cfg.BlockTTLS < 0 {
		return Config{}, nil, fmt.Errorf("block_ttl_s must be non-negative, got %d", cfg.BlockTTLS)
	}

	// 取值只允许 tcp 或 rdma，不做大小写归一，避免配置里的笔误被悄悄接受（D60）。
	if cfg.TransferPath != "tcp" && cfg.TransferPath != "rdma" {
		return Config{}, nil, fmt.Errorf("transfer_path must be tcp or rdma, got %q", cfg.TransferPath)
	}

	// 限速取非负整数，0 表示关闭；负值无意义，拒绝而不是按 0 处理（D60）。
	if cfg.RateLimitMbps < 0 {
		return Config{}, nil, fmt.Errorf("rate_limit_mbps must be non-negative, got %d", cfg.RateLimitMbps)
	}

	// 事件环形缓冲容量必须为正整数（D171）：0 与负值无意义，显式配置非法值
	// 拒绝，不静默兜底。
	if cfg.EventBufferCapacity <= 0 {
		return Config{}, nil, fmt.Errorf("event_buffer_capacity must be positive, got %d", cfg.EventBufferCapacity)
	}

	// 暂存比例取 [0, 100] 的百分数（D182）：越界拒绝，0 表示不允许暂存。
	if cfg.RDMAStagingPinPct < 0 || cfg.RDMAStagingPinPct > 100 {
		return Config{}, nil, fmt.Errorf("rdma_staging_pin_pct must be in [0, 100], got %d", cfg.RDMAStagingPinPct)
	}

	// RDMA 数据通道三个数值键必须为正整数（D60）：0 与负值无意义，非法值拒绝
	// 而不是静默兜底。
	if cfg.RDMAQPCount <= 0 {
		return Config{}, nil, fmt.Errorf("rdma_qp_count must be positive, got %d", cfg.RDMAQPCount)
	}
	if cfg.RDMACQPollBatch <= 0 {
		return Config{}, nil, fmt.Errorf("rdma_cq_poll_batch must be positive, got %d", cfg.RDMACQPollBatch)
	}
	if cfg.RDMAStripeThresholdMIB <= 0 {
		return Config{}, nil, fmt.Errorf("rdma_stripe_threshold_mib must be positive, got %d", cfg.RDMAStripeThresholdMIB)
	}

	// 直落显存中转池容量取非负整数（D60）：0 表示未配置，消费方为取回组件
	// （R119）；负值无意义，拒绝。
	if cfg.RDMAHBMPoolMIB < 0 {
		return Config{}, nil, fmt.Errorf("rdma_hbm_pool_mib must be non-negative, got %d", cfg.RDMAHBMPoolMIB)
	}

	// verbs 端口号取 1..255（D310）：0 无意义，超出 uint8 的取值在套用处已拒绝，
	// 这里兜住未配置与非法缺省。
	if cfg.RDMAPortNum == 0 {
		return Config{}, nil, fmt.Errorf("rdma_port_num must be in [1, 255], got %d", cfg.RDMAPortNum)
	}

	// GID 索引取非负整数（D310）：0 表示自动选择，负值无意义，拒绝。
	if cfg.RDMAGIDIndex < 0 {
		return Config{}, nil, fmt.Errorf("rdma_gid_index must be non-negative, got %d", cfg.RDMAGIDIndex)
	}

	// 盘探测方式只允许 stat 或 read（D190），与 transfer_path 同口径不做大小写归一。
	if cfg.ProbeMode != "stat" && cfg.ProbeMode != "read" {
		return Config{}, nil, fmt.Errorf("probe_mode must be stat or read, got %q", cfg.ProbeMode)
	}

	// 盘探测周期与两个阈值必须为正整数（D190）：0 与负值无意义，非法值拒绝
	// 而不是静默兜底。
	if cfg.ProbeIntervalS <= 0 {
		return Config{}, nil, fmt.Errorf("probe_interval_s must be positive, got %d", cfg.ProbeIntervalS)
	}
	if cfg.ProbeFailThreshold <= 0 {
		return Config{}, nil, fmt.Errorf("probe_fail_threshold must be positive, got %d", cfg.ProbeFailThreshold)
	}
	if cfg.ProbeSuccessThreshold <= 0 {
		return Config{}, nil, fmt.Errorf("probe_success_threshold must be positive, got %d", cfg.ProbeSuccessThreshold)
	}

	// TLS 三项同配或全空（D283）：部分配置无法建立 mTLS，报错列出缺项。
	tlsSet := 0
	var tlsMissing []string
	if cfg.TLSCertFile != "" {
		tlsSet++
	} else {
		tlsMissing = append(tlsMissing, "tls_cert_file")
	}
	if cfg.TLSKeyFile != "" {
		tlsSet++
	} else {
		tlsMissing = append(tlsMissing, "tls_key_file")
	}
	if cfg.TLSCAFile != "" {
		tlsSet++
	} else {
		tlsMissing = append(tlsMissing, "tls_ca_file")
	}
	if tlsSet > 0 && tlsSet < 3 {
		return Config{}, nil, fmt.Errorf("tls_cert_file, tls_key_file and tls_ca_file must be configured together; missing: %s", strings.Join(tlsMissing, ", "))
	}

	// 客户端证书两项同配或全空（D283）：单配无法建立 mTLS，且独立客户端证书
	// 必须与 tls_ca_file 同配用于校验服务端。
	if (cfg.TLSClientCertFile == "") != (cfg.TLSClientKeyFile == "") {
		return Config{}, nil, fmt.Errorf("tls_client_cert_file and tls_client_key_file must be configured together")
	}
	if cfg.TLSClientCertFile != "" && cfg.TLSCAFile == "" {
		return Config{}, nil, fmt.Errorf("tls_client_cert_file requires tls_ca_file")
	}

	// auth_required 为 true 时白名单不能为空（D283）：空白名单会把全部请求
	// 判为未认证，按启动错误处理。
	if cfg.AuthRequired && len(cfg.AuthTokens) == 0 {
		return Config{}, nil, fmt.Errorf("auth_required requires at least one entry in auth_tokens or auth_tokens_file")
	}

	// 数据通道监听未显式配置时按 gRPC 监听端口加一推导（D60）：连接器不读本
	// 配置，按 storage_addr 端口加一推数据面地址，写死缺省端口在换端口时必然
	// 对不上，表现为取回连接被拒。
	if cfg.TransferListen == "" {
		derived, err := deriveTransferListen(cfg.Listen)
		if err != nil {
			return Config{}, nil, err
		}
		cfg.TransferListen = derived
	}

	return cfg, resolvedEntries(cfg, path, present, overrideHit), nil
}

// deriveTransferListen 按 gRPC 监听地址推出数据通道监听：同主机、端口加一。
// 端口越界或地址不含端口时报错，不做猜测。
func deriveTransferListen(listen string) (string, error) {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return "", fmt.Errorf("listen %q cannot derive transfer_listen, set transfer_listen explicitly: %w", listen, err)
	}
	n, err := strconv.Atoi(port)
	if err != nil || n <= 0 || n >= 65535 {
		return "", fmt.Errorf("listen port %q cannot derive transfer_listen, set transfer_listen explicitly", port)
	}
	return net.JoinHostPort(host, strconv.Itoa(n+1)), nil
}

// overrideKeys 是 --set 覆盖白名单的全集，键名与 YAML 键一致，按字母序排列；
// auth_tokens、auth_tokens_file 与 remote_token 经配置文件与 Secret 管理，
// remote_token_file 不在覆盖范围。未知键报错按本清单列出全部可用键。
var overrideKeys = []string{
	"audit_interval_s", "audit_max_mbps", "audit_sample_pct", "auth_required",
	"block_ttl_s", "capacity_bytes", "decision_endpoint", "direct_read_enabled",
	"engine_endpoint", "event_buffer_capacity", "heartbeat_interval_s",
	"listen", "manifest_shard_blocks", "members", "min_ack", "node_id",
	"nvme_watermark_pct", "pin_grace_period", "pin_quota_bytes", "pin_ttl_s",
	"probe_fail_threshold", "probe_interval_s", "probe_mode", "probe_success_threshold",
	"rate_limit_mbps", "read_cache_bytes", "remote_entry", "replication_factor",
	"rdma_cq_poll_batch", "rdma_device", "rdma_gid_index", "rdma_hbm_pool_mib",
	"rdma_port_num", "rdma_qp_count", "rdma_staging_pin_pct",
	"rdma_stripe_threshold_mib", "role", "rpc_max_message_mb", "save_rate_ratio",
	"t1_table_path", "tls_ca_file", "tls_cert_file", "tls_client_cert_file",
	"tls_client_key_file", "tls_key_file", "transfer_listen", "transfer_path",
}

// applyOverride 把一条 key=value 覆盖套到配置上：键名与 YAML 键一致，只收白名单
// 内的键；值按键的类型解析，解析失败与未知键都报错拒绝启动。
func applyOverride(cfg *Config, raw string) error {
	key, value, ok := strings.Cut(raw, "=")
	if !ok {
		return fmt.Errorf("invalid override %q: want key=value", raw)
	}
	key = strings.TrimSpace(key)
	value = strings.TrimSpace(value)

	switch key {
	case "node_id":
		cfg.NodeID = value
	case "decision_endpoint":
		cfg.DecisionEndpoint = value
	case "data_dir":
		cfg.DataDir = value
	case "capacity_bytes":
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("parse capacity_bytes: %w", err)
		}
		cfg.CapacityBytes = n
	case "engine_endpoint":
		cfg.EngineEndpoint = value
	case "listen":
		cfg.Listen = value
	case "read_cache_bytes":
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("parse read_cache_bytes: %w", err)
		}
		cfg.ReadCacheBytes = n
	case "nvme_watermark_pct":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse nvme_watermark_pct: %w", err)
		}
		cfg.NVMEWatermarkPct = n
	case "heartbeat_interval_s":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse heartbeat_interval_s: %w", err)
		}
		cfg.HeartbeatIntervalS = n

	case "save_rate_ratio":
		f, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return fmt.Errorf("parse save_rate_ratio: %w", err)
		}
		cfg.SaveRateRatio = f
	case "pin_quota_bytes":
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("parse pin_quota_bytes: %w", err)
		}
		cfg.PinQuotaBytes = n
	case "pin_ttl_s":
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("parse pin_ttl_s: %w", err)
		}
		cfg.PinTTLS = n
	case "block_ttl_s":
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("parse block_ttl_s: %w", err)
		}
		cfg.BlockTTLS = n
	case "manifest_shard_blocks":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse manifest_shard_blocks: %w", err)
		}
		cfg.ManifestShardBlocks = n
	case "role":
		cfg.Role = value
	case "remote_entry":
		cfg.RemoteEntry = splitList(value)
	case "members":
		cfg.Members = splitList(value)
	case "replication_factor":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse replication_factor: %w", err)
		}
		cfg.ReplicationFactor = n
	case "min_ack":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse min_ack: %w", err)
		}
		cfg.MinAck = n
	case "rpc_max_message_mb":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse rpc_max_message_mb: %w", err)
		}
		cfg.RPCMaxMessageMB = n
	case "audit_interval_s":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse audit_interval_s: %w", err)
		}
		cfg.AuditIntervalS = n
	case "audit_sample_pct":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse audit_sample_pct: %w", err)
		}
		cfg.AuditSamplePct = n
	case "audit_max_mbps":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse audit_max_mbps: %w", err)
		}
		cfg.AuditMaxMbps = n
	case "event_buffer_capacity":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse event_buffer_capacity: %w", err)
		}
		cfg.EventBufferCapacity = n
	case "transfer_path":
		cfg.TransferPath = value
	case "transfer_listen":
		cfg.TransferListen = value
	case "rate_limit_mbps":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse rate_limit_mbps: %w", err)
		}
		cfg.RateLimitMbps = n
	case "rdma_staging_pin_pct":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse rdma_staging_pin_pct: %w", err)
		}
		cfg.RDMAStagingPinPct = n
	case "rdma_qp_count":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse rdma_qp_count: %w", err)
		}
		cfg.RDMAQPCount = n
	case "rdma_cq_poll_batch":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse rdma_cq_poll_batch: %w", err)
		}
		cfg.RDMACQPollBatch = n
	case "rdma_stripe_threshold_mib":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse rdma_stripe_threshold_mib: %w", err)
		}
		cfg.RDMAStripeThresholdMIB = n
	case "rdma_hbm_pool_mib":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse rdma_hbm_pool_mib: %w", err)
		}
		cfg.RDMAHBMPoolMIB = n
	case "rdma_device":
		cfg.RDMADevice = value
	case "rdma_port_num":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse rdma_port_num: %w", err)
		}
		if n < 1 || n > 255 {
			return fmt.Errorf("rdma_port_num must be in [1, 255], got %d", n)
		}
		cfg.RDMAPortNum = uint8(n)
	case "rdma_gid_index":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse rdma_gid_index: %w", err)
		}
		cfg.RDMAGIDIndex = n
	case "probe_mode":
		cfg.ProbeMode = value
	case "probe_interval_s":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse probe_interval_s: %w", err)
		}
		cfg.ProbeIntervalS = n
	case "probe_fail_threshold":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse probe_fail_threshold: %w", err)
		}
		cfg.ProbeFailThreshold = n
	case "probe_success_threshold":
		n, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("parse probe_success_threshold: %w", err)
		}
		cfg.ProbeSuccessThreshold = n
	case "direct_read_enabled":
		b, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("parse direct_read_enabled: %w", err)
		}
		cfg.DirectRead = b
	case "pin_grace_period":
		d, err := time.ParseDuration(value)
		if err != nil {
			return fmt.Errorf("parse pin_grace_period: %w", err)
		}
		cfg.PinGracePeriod = d
	case "t1_table_path":
		cfg.T1TablePath = value
	case "tls_cert_file":
		cfg.TLSCertFile = value
	case "tls_key_file":
		cfg.TLSKeyFile = value
	case "tls_ca_file":
		cfg.TLSCAFile = value
	case "tls_client_cert_file":
		cfg.TLSClientCertFile = value
	case "tls_client_key_file":
		cfg.TLSClientKeyFile = value
	case "auth_required":
		b, err := strconv.ParseBool(value)
		if err != nil {
			return fmt.Errorf("parse auth_required: %w", err)
		}
		cfg.AuthRequired = b
	default:
		return fmt.Errorf("unknown override key %q; available keys: %s", key, strings.Join(overrideKeys, ", "))
	}

	return nil
}

// splitList 把逗号分隔的覆盖值拆成地址列表：逐项去空白，空项丢弃。
func splitList(value string) []string {
	parts := strings.Split(value, ",")
	nodes := make([]string, 0, len(parts))
	for _, part := range parts {
		if part = strings.TrimSpace(part); part != "" {
			nodes = append(nodes, part)
		}
	}
	return nodes
}

// validateRole 校验存储角色与角色专属键（D281）：违规项全部收集后合并返回。
// 本地角色用 remote_entry 指向入口，禁止 members 与副本相关键；远端角色用
// members 建环，禁止 remote_entry，副本数与最少确认数须落在成员数量范围内。
func validateRole(cfg Config, present func(string) bool) error {
	var violations []string
	switch cfg.Role {
	case RoleLocal:
		if present("members") {
			violations = append(violations, "members is not allowed for local role")
		}
		if present("replication_factor") {
			violations = append(violations, "replication_factor is not allowed for local role")
		}
		if present("min_ack") {
			violations = append(violations, "min_ack is not allowed for local role")
		}
		if len(cfg.RemoteEntry) < 1 || len(cfg.RemoteEntry) > 2 {
			violations = append(violations, fmt.Sprintf("remote_entry must list 1 to 2 entries for local role, got %d", len(cfg.RemoteEntry)))
		}
	case RoleRemote:
		if present("remote_entry") {
			violations = append(violations, "remote_entry is not allowed for remote role")
		}
		if len(cfg.Members) == 0 {
			violations = append(violations, "members must not be empty for remote role")
		}
		seen := make(map[string]struct{}, len(cfg.Members))
		hasSelf := false
		for _, member := range cfg.Members {
			if _, ok := seen[member]; ok {
				violations = append(violations, fmt.Sprintf("members contains duplicate entry %q", member))
			}
			seen[member] = struct{}{}
			if memberIsSelf(cfg, member) {
				hasSelf = true
			}
		}
		if len(cfg.Members) > 0 && !hasSelf {
			violations = append(violations, "members must contain this node's host:port")
		}
		if cfg.ReplicationFactor < 1 || cfg.ReplicationFactor > len(cfg.Members) {
			violations = append(violations, fmt.Sprintf("replication_factor must be in [1, %d], got %d", len(cfg.Members), cfg.ReplicationFactor))
		}
		if cfg.MinAck < 1 || cfg.MinAck > cfg.ReplicationFactor {
			violations = append(violations, fmt.Sprintf("min_ack must be in [1, %d], got %d", cfg.ReplicationFactor, cfg.MinAck))
		}
	default:
		violations = append(violations, fmt.Sprintf("role must be %q or %q, got %q", RoleLocal, RoleRemote, cfg.Role))
	}
	if len(violations) > 0 {
		return fmt.Errorf("invalid role config: %s", strings.Join(violations, "; "))
	}
	return nil
}

// memberIsSelf 按现有地址口径判断成员是否指向本机（D281）：成员可直接写
// node_id，也可写 host:port，host 与 node_id 或 listen 地址的 host 对齐。
func memberIsSelf(cfg Config, member string) bool {
	if member == cfg.NodeID || member == cfg.Listen {
		return true
	}
	host, _, err := net.SplitHostPort(member)
	if err != nil {
		return false
	}
	if host == cfg.NodeID {
		return true
	}
	listenHost, _, err := net.SplitHostPort(cfg.Listen)
	return err == nil && listenHost != "" && host == listenHost
}

// loadSecretToken 读取单 token 文件（D316），去掉首尾空白，空内容报错。
func loadSecretToken(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read remote_token_file: %w", err)
	}
	token := strings.TrimSpace(string(raw))
	if token == "" {
		return "", fmt.Errorf("remote_token_file is empty: %s", path)
	}
	return token, nil
}

// loadTokenFile 读取 token 列表文件（D283），空 token 报错。
func loadTokenFile(path string) ([]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read auth_tokens_file: %w", err)
	}
	var tokens []string
	if err := yaml.Unmarshal(raw, &tokens); err != nil {
		return nil, fmt.Errorf("parse auth_tokens_file: %w", err)
	}
	seen := make(map[string]bool, len(tokens))
	for _, token := range tokens {
		if token == "" {
			return nil, fmt.Errorf("auth_tokens_file %s has an empty token", path)
		}
		if seen[token] {
			return nil, fmt.Errorf("auth_tokens_file %s has a duplicate token", path)
		}
		seen[token] = true
	}
	return tokens, nil
}

// LoadT1WriteBandwidth 读 T1 产物表文件取写方向 p25 带宽（D253、D39）：t1_write
// 列组 nvme-write 行的 bandwidth_gib_s_p25，单位 GiB/s。表文件缺失、t1_write 缺失
// 或 nvme-write 行缺失按错误返回，调用方（装配）装载失败报错退出（D253）。
func LoadT1WriteBandwidth(path string) (float64, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, fmt.Errorf("read t1 table: %w", err)
	}
	var head struct {
		T1Write map[string]struct {
			BandwidthGiBSP25 float64 `json:"bandwidth_gib_s_p25"`
		} `json:"t1_write"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return 0, fmt.Errorf("parse t1 table: %w", err)
	}
	fit, ok := head.T1Write["nvme-write"]
	if !ok {
		return 0, fmt.Errorf("t1 table has no t1_write nvme-write row: %s", path)
	}
	return fit.BandwidthGiBSP25, nil
}

// SaveRateMbps 把写方向 p25 带宽与 save_rate_ratio 折算限速器速率（D253）：
// GiB/s 按二进制换算 Mbps（1 GiB/s = 1024^3 B/s ≈ 8589.93 Mbps）后乘比例，
// 四舍五入取整；乘积不足 0.5 Mbps 时折算为 0，限速按关闭生效。
func SaveRateMbps(writeP25GibS, ratio float64) int {
	return int(math.Round(writeP25GibS * ratio * 8 * 1024 * 1024 * 1024 / 1e6))
}
