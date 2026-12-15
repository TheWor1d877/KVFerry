package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	grpc_health_v1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	decisionapi "github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
	"github.com/TheWor1d877/KVFerry/decision/internal/costtable"
	"github.com/TheWor1d877/KVFerry/decision/internal/fallback"
	"github.com/TheWor1d877/KVFerry/decision/internal/health"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/decision/internal/passive"
	"github.com/TheWor1d877/KVFerry/decision/internal/promise"
	"github.com/TheWor1d877/KVFerry/decision/internal/record"
	"github.com/TheWor1d877/KVFerry/decision/internal/retention"
	"github.com/TheWor1d877/KVFerry/decision/internal/server"
	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
	"github.com/TheWor1d877/KVFerry/decision/internal/warmup"
	"github.com/TheWor1d877/KVFerry/storage/api"
)

// 升温组配置与判定口径键（D80、D82、D104）：键值经环境变量注入，与决策记录
// 写入路径键 KVFERRY_DECISION_RECORD_PATH（D93）同风格。形态配置键（D122）
// 供决策侧形态索引在启动时重建，块字节与每 token 字节数必填。
const (
	envWarmupEnabled       = "KVFERRY_DECISION_WARMUP_ENABLED"        // warmup_enabled（D80），false 关闭，缺省 true
	envWarmupBandwidthMbps = "KVFERRY_DECISION_WARMUP_BANDWIDTH_MBPS" // warmup_bandwidth_mbps（D82），未设置按路径上限 10%
	envWarmupPathLimitMbps = "KVFERRY_DECISION_PATH_LIMIT_MBPS"       // 当前路径上限 Mbps（D82 折算基准），不可得时不升温（D104）
	envWarmupBlockBytes    = "KVFERRY_DECISION_WARMUP_BLOCK_BYTES"    // 单块字节（D44 装置口径），非正时整批字节为零

	envDecisionRecordPath         = "KVFERRY_DECISION_RECORD_PATH"               // 决策记录落盘路径（D93），必填
	envDecisionFallbackEventPath  = "KVFERRY_DECISION_FALLBACK_EVENT_PATH"       // 退回事件表落盘路径（D124），可选
	envDecisionRetentionEventPath = "KVFERRY_DECISION_RETENTION_EVENT_PATH"      // 驱逐事件表落盘路径（D129、D86），可选
	envDecisionPromiseEventPath   = "KVFERRY_DECISION_PROMISE_EVENT_PATH"        // 违约事件清单落盘路径（D126、D206），可选
	envFormKVShape                = "KVFERRY_DECISION_FORM_KV_SHAPE"             // KV 形态（D122），可空
	envFormBlockBytes             = "KVFERRY_DECISION_FORM_BLOCK_BYTES"          // 块字节（D122），正数必填
	envFormBytesPerToken          = "KVFERRY_DECISION_FORM_BYTES_PER_TOKEN"      // 每 token 字节数（D122），正数必填
	envFormChunked                = "KVFERRY_DECISION_FORM_CHUNKED"              // 能否分块取回（D122），1 或 true 为支持
	envFormKVPrecision            = "KVFERRY_DECISION_FORM_KV_PRECISION"         // KV 精度（D122），可空
	envFormMigrationUnit          = "KVFERRY_DECISION_FORM_MIGRATION_UNIT_BYTES" // 搬迁单位字节（D122），可空
	envFormAlignmentPad           = "KVFERRY_DECISION_FORM_ALIGNMENT_PAD"        // 对齐修正字节（D122），可空

	envDecisionPassiveEnabled = "KVFERRY_DECISION_PASSIVE_ENABLED" // 被动聚合样本登记开关（D167），1 或 true 开启，缺省关闭

	envDecisionTransferPath  = "KVFERRY_DECISION_TRANSFER_PATH"  // 装配期路径（D183），tcp 或 rdma，缺省 tcp
	envDecisionRequiredPaths = "KVFERRY_DECISION_REQUIRED_PATHS" // 验证方声明的必需 T1 路径行（D92），逗号分隔，缺省不校验路径行
	envDecisionRDMATopology  = "KVFERRY_DECISION_RDMA_TOPOLOGY"  // 装配期拓扑（D183），hbm 或 pinned，缺省 pinned
	envDecisionDirectMode    = "KVFERRY_DECISION_DIRECT_MODE"    // 装配期直连定档（D248），gds、compat 或 disabled，缺省 disabled

	envDecisionAdminToken   = "KVFERRY_DECISION_ADMIN_TOKEN"   // 管理端点 Bearer token（D286、D315）
	envDecisionRPCToken     = "KVFERRY_DECISION_RPC_TOKEN"     // 决策 gRPC Bearer token（D315），必填
	envDecisionStorageToken = "KVFERRY_DECISION_STORAGE_TOKEN" // 存储下发 Bearer token（D315），配置 sink-addr 时必填

	// 期限算式口径（D71）：带宽下界与期限上下限随机器与部署形态变，装配期经
	// 环境变量注入；未设置时用包内缺省。
	envDecisionFetchFloorBytesPerSec = "KVFERRY_DECISION_FETCH_FLOOR_BYTES_PER_SEC" // 取回带宽下界（字节/秒），正数
	envDecisionDeadlineFloorMs       = "KVFERRY_DECISION_DEADLINE_FLOOR_MS"         // 期限偏移下限毫秒，正数
	envDecisionDeadlineCapMs         = "KVFERRY_DECISION_DEADLINE_CAP_MS"           // 期限偏移上限毫秒，正数

	// 决策 gRPC 服务端 keepalive 缺省参数（D227）：ping 间隔与 ack 等待合计不超
	// 过 30 秒，静默失联的连接在此窗口内被探测断开并进入失联判定（D51）。
	keepaliveDefaultTimeS    = 15 // grpc_keepalive_time_s 缺省值
	keepaliveDefaultTimeoutS = 10 // grpc_keepalive_timeout_s 缺省值
)

// 编译期断言（D132）：运行期重读判据源满足退回判据的表可用性信号源接口（D74）。
var _ fallback.TableStatusSource = (*costtable.Reloader)(nil)

// 编译期断言（D186）：表持有 Provider 满足决策侧表快照源，仲裁、升温 Costs 与
// 开销基准三处装配自同一 Provider。
var _ server.CostSnapshotSource = (*costtable.Provider)(nil)

// version 由构建期 -ldflags "-X main.version=<tag>" 注入（docs/RELEASE.md），缺省 dev。
var version = "dev"

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	fs := flag.NewFlagSet("kvferry-decision", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	listen := fs.String("listen", ":9200", "gRPC 监听地址")
	adminListen := fs.String("admin-listen", "", "HTTP 健康端点监听地址（/healthz 按 D87、D317 判据），空为不监听")
	adminToken := fs.String("admin-token", "", "管理端点 Bearer token，空则读 KVFERRY_DECISION_ADMIN_TOKEN；配置 -admin-listen 时必填（D286、D315）")
	rpcToken := fs.String("rpc-token", "", "决策 gRPC Bearer token，空则读 KVFERRY_DECISION_RPC_TOKEN，必填（D315）")
	storageToken := fs.String("storage-token", "", "存储下发 Bearer token，空则读 KVFERRY_DECISION_STORAGE_TOKEN，配置 -sink-addr 时必填（D315）")
	nodes := fs.String("nodes", "", "存储节点编号名单，逗号分隔，作为重建窗口的登记节点集合（D49）")
	sinkAddr := fs.String("sink-addr", "", "存储节点 SinkBlock 下发地址，逗号分隔多节点（D76），空为不下发")
	queryTimeout := fs.Int64("decision_rpc_timeout_ms", server.DefaultTimeoutMs, "决策查询处理时限毫秒数（D69）")
	keepaliveTimeS := fs.Int64("grpc_keepalive_time_s", keepaliveDefaultTimeS, "服务端 keepalive ping 间隔秒数（D227）")
	keepaliveTimeoutS := fs.Int64("grpc_keepalive_timeout_s", keepaliveDefaultTimeoutS, "服务端 keepalive ping ack 等待秒数（D227）")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *queryTimeout < 0 {
		fmt.Fprintln(os.Stderr, "decision_rpc_timeout_ms must not be negative")
		return 2
	}
	if *keepaliveTimeS <= 0 || *keepaliveTimeoutS <= 0 {
		fmt.Fprintln(os.Stderr, "grpc_keepalive_time_s and grpc_keepalive_timeout_s must be positive")
		return 2
	}
	// 鉴权 token 解析（D315）：flag 优先，其次环境变量。gRPC 监听始终存在，
	// rpc token 必填；配置管理监听时 admin token 必填，缺失直接按配置错误退出，
	// 不存在告警后放行的形态。健康探针始终放行，其余管理端点一律要求 Bearer。
	adminAuthToken := *adminToken
	if adminAuthToken == "" {
		adminAuthToken = os.Getenv(envDecisionAdminToken)
	}
	rpcAuthToken := *rpcToken
	if rpcAuthToken == "" {
		rpcAuthToken = os.Getenv(envDecisionRPCToken)
	}
	storageAuthToken := *storageToken
	if storageAuthToken == "" {
		storageAuthToken = os.Getenv(envDecisionStorageToken)
	}
	if rpcAuthToken == "" {
		fmt.Fprintln(os.Stderr, "rpc token is required: set -rpc-token or "+envDecisionRPCToken)
		return 1
	}
	if *adminListen != "" && adminAuthToken == "" {
		fmt.Fprintln(os.Stderr, "admin token is required when -admin-listen is set: set -admin-token or "+envDecisionAdminToken)
		return 1
	}
	if len(parseNodes(*sinkAddr)) > 0 && storageAuthToken == "" {
		fmt.Fprintln(os.Stderr, "storage token is required when -sink-addr is set: set -storage-token or "+envDecisionStorageToken)
		return 1
	}

	// 配置来源条目收集（/admin/config 与启动打点共用）：flag 显式传值记 L1，
	// 环境变量设置记 L3，未配置记 L0 代码缺省；admin token 类值脱敏。
	visitedFlags := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { visitedFlags[f.Name] = true })
	entries := buildConfigEntries(visitedFlags, decisionFlagValues{
		listen:            *listen,
		adminListen:       *adminListen,
		adminToken:        *adminToken,
		rpcToken:          *rpcToken,
		storageToken:      *storageToken,
		nodes:             *nodes,
		sinkAddr:          *sinkAddr,
		queryTimeoutMs:    *queryTimeout,
		keepaliveTimeS:    *keepaliveTimeS,
		keepaliveTimeoutS: *keepaliveTimeoutS,
	}, adminAuthToken, rpcAuthToken, storageAuthToken, os.Getenv)

	log := telemetry.New()
	ix := index.New()

	// 事件应用器（D47）：事件按节点按 seq 单调推进，跳号置 resync 等该节点全量重报。
	applier := index.NewApplier(ix, log)

	// 决策进程重启后登记全部作废，开重建窗口等各节点逐片重报，窗口关闭前命中一律未命中
	// （D49、R32）。名单即登记节点集合；名单外节点经心跳 resync 分支 Enqueue 纳入接收集合（D47）。
	rb := index.StartRebuild(ix, parseNodes(*nodes), log)

	// 失联四态状态机（D51）：判死时长与滞回周期在决策进程内固定 30 秒（D305），
	// 判定来源是 StorageReporter 服务端对流断开的观测。
	tracker := health.NewTracker(30*time.Second, 30*time.Second, log)

	// costtable 装载（D30、D36）：表库根与声明版本经 KVFERRY_COST_TABLE_* 注入。
	// 仲裁接线后装载为必填（D123）：装载失败报错退出，缺表无账可算。
	tables, tableCfg := loadTables(log)
	if tables == nil {
		fmt.Fprintln(os.Stderr, "cost table load failed, decision cannot arbitrate without tables")
		return 1
	}

	// 表持有 Provider（D186）：以启动装载结果为初始状态，仲裁、升温 Costs 与
	// 开销基准三处装配自同一 Provider，换引用由重读执行体单点写入（D186）。
	provider := costtable.NewProvider(tables)

	// 形态索引装配（D53、D122）：经 KVFERRY_DECISION_FORM_* 环境变量在启动时
	// 重建，块字节与每 token 字节数必填，缺项或非法报错退出（D122）。
	formCfg, err := loadForm(os.Getenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	form := index.BuildForm(formCfg)

	// 装配期路径与拓扑（D183）：跨机登记块的取回表行按它选 rdma-hbm、rdma-pinned
	// 或 tcp-remote，同主机登记块按装配期直连定档映射（D249）；映射随装配期确定，
	// 决策查询期间不重读配置（D183）。非法取值报错退出。
	tp, topo, err := loadTransferPath(os.Getenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	// 装配期直连定档（D248）：gds 与 compat 时同主机登记块映射 nvme-direct 行，
	// disabled 映射 tcp-loopback 行（D249）；非法取值报错退出。定档装配期定死，
	// 运行期不重探不换行（R144）。
	dm, err := loadDirectMode(os.Getenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	log.Info("direct mode assembled", telemetry.Fields{
		NodeID: "decision",
		Result: string(dm),
	})

	// 表覆盖自检（D92）：取回选路缺行时命中会一律退回重算，启动期把缺口打出来，
	// 免得等到上卡看命中日志才发现账目恒重算。必需路径行由验证方声明，装配不按
	// transfer_path 猜装置形态：单机装置下 tcp-remote 行按 D91 不产出，猜出来的
	// 必需项会把正常装置挡在启动之外。KVFERRY_DECISION_STRICT_COST_TABLE=1 时
	// 缺口直接退出。
	gaps := tables.Coverage(requiredPaths(os.Getenv)...)
	for _, gap := range gaps {
		log.Warn("cost table coverage gap", telemetry.Fields{Reason: gap, Result: "gap"})
	}
	if len(gaps) > 0 && os.Getenv("KVFERRY_DECISION_STRICT_COST_TABLE") == "1" {
		fmt.Fprintln(os.Stderr, "cost table coverage incomplete:", gaps)
		return 1
	}

	// 决策记录写入器（D93）：落盘路径必填，缺失报错退出；记录与三张事件表分开
	// 写入（D86）。
	recPath := os.Getenv(envDecisionRecordPath)
	if recPath == "" {
		fmt.Fprintln(os.Stderr, "KVFERRY_DECISION_RECORD_PATH is required")
		return 1
	}
	rec, err := record.Open(recPath, record.WithLog(log))
	if err != nil {
		fmt.Fprintln(os.Stderr, fmt.Errorf("open decision record: %w", err))
		return 1
	}

	// 命中查询（D53、R32）：重建窗口开着一律未命中，失联四态节点跳过（D51）。
	querier := index.NewQuerier(ix, form, rb.Open, tracker, log)

	// 升温判定装配（R59、D104）：间隔统计经 retention Tracker 注入（D77、D78），
	// 取回耗时查询经 WarmupCosts 适配代价表路径行（D81、D89、D92）：收益里的远
	// 层取回耗时按装配期 transfer_path 行取值，搬运耗时按升温所走 TCP 路径行取
	// 值，两处取值分离（R117）。
	// 组级配置当前装配单组缺省形态（D104）：warmup_enabled 缺省 true，取 false
	// 整组关闭（D80）；warmup_bandwidth_mbps 显式配置优先（D82），未配置按路径
	// 上限的 10% 折算，路径上限不可得时不升温（D104）。单块字节按装置口径注入
	// （D44），非正时整批字节为零不升温。升温事件写入方待装置注入（D86 升温
	// 事件表、4.1 D13 当轮 warmup.jsonl），未注入时事件只打日志不外发。
	warmupEnabled := os.Getenv(envWarmupEnabled) != "false"
	warmupBandwidth := getenvInt64(os.Getenv(envWarmupBandwidthMbps))
	pathLimit := getenvInt64(os.Getenv(envWarmupPathLimitMbps))
	blockBytes := getenvInt64(os.Getenv(envWarmupBlockBytes))
	intervals := retention.NewTracker(time.Now)
	decider := warmup.NewDecider(warmup.Options{
		GroupConfigOf: func(string) warmup.GroupConfig {
			return warmup.GroupConfig{Enabled: warmupEnabled, BandwidthMbps: warmupBandwidth}
		},
		StatsOf:       intervals.Stats,
		Costs:         server.WarmupCosts(provider, tp, topo),
		PathLimitMbps: func() int64 { return pathLimit },
		BlockBytes:    blockBytes,
		Log:           log,
	})

	// 档位读数槽组（D117）：装配持有槽组，ReportGear 写入与仲裁读取共用同一组
	// 槽，槽组作为读数源注入仲裁（D116）。步时间缓存（D88）由装配持有，决策
	// 查询处理写入，开销判据读出（D75、D90）。探针偏差读数槽组（D131）由装配
	// 持有，ReportProbeDrift 写入与退回判据读取共用同一组槽。
	gears := server.NewGearSlots()
	steps := server.NewStepTimeCache()
	probes := server.NewProbeSlots()

	// 动作裁决装配（D70、D72）：真实仲裁按表值算两笔耗时，表值经表持有 Provider
	// 注入（D186），换引用后下一条决策按新表算；档位读数源注入后按请求副本标识
	// 取槽折扣有效带宽（D116、R78）；请求到仲裁输入的定位与层位映射由
	// ArbiterService 承载（D67、D89、D91），装配期路径与拓扑经 Option 注入
	// （D183），装配期直连定档经 Option 注入（D248）。
	// 期限算式口径（D71）：带宽下界与上下限随机器与部署形态变，装配期从环境
	// 变量读；非法取值报错退出。
	deadlineParams, err := loadDeadlineParams(os.Getenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	arb := arbitrate.New(provider,
		arbitrate.WithGearSource(gears),
		arbitrate.WithDeadlineParams(deadlineParams),
	)
	arbSvc := server.NewArbiterService(querier, formCfg, arb, server.WithTransferPath(tp, topo), server.WithDirectMode(dm))

	// 指标注册器（D160）：决策查询计数、耗时分布与在飞裁决 gauge 经服务侧
	// WithMetrics 登记（D162、D163、D164），退回进入计数与状态 gauge 经退回
	// 状态机侧登记（D165、D166），表版本切换计数经重读执行体侧登记（D205），
	// /metrics 端点输出注册器读数（D161）。
	metrics := telemetry.NewMetrics()

	// 退回状态机装配（D74、D123、D132）：开销判据经 T4 lookup_s 与 rpc_s 基准
	// （D28、D90）与步时间缓存（D88）注入，基准值经表持有 Provider 取当前快照表
	// （D186）；探针偏差判据的信号源经探针偏差读数槽组注入（D130、D131），未收
	// 到路径上报时聚合按无偏差处理，判据自然跳过。事件表路径可选注入（D124），
	// 未设置时事件只打点不落盘；表版本切换事件落同一退回与降级事件表（D188），
	// 与退回事件共用同一文件写入器与落盘路径。
	fbOpts := []fallback.Option{
		fallback.WithOverhead(server.OverheadOf(provider, steps)),
		fallback.WithProbes(probes),
		fallback.WithLog(log),
	}
	var swapEvents costtable.SwapEventWriter
	if eventPath := os.Getenv(envDecisionFallbackEventPath); eventPath != "" {
		w := fallback.NewFileWriter(eventPath)
		fbOpts = append(fbOpts, fallback.WithEvents(w))
		swapEvents = swapEventWriter{w: w}
	}
	// 开销闸门绝对下限（D75）：整毫秒上报粒度的补偿，经 KVFERRY_OVERHEAD_FLOOR_MS
	// 覆盖；未设置时零值由 New 落缺省 2.0ms。
	fbCfg := fallback.Config{}
	if v, set, err := fallback.LoadOverheadFloorMs(os.Getenv); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	} else if set {
		fbCfg.OverheadFloorMs = v
	}

	// 表版本运行期重读判据源（D132）：以启动装载结果为初始状态，判据读取点经
	// 表库签名变化触发重读，装载失败判表版本漂移退回、装载成功恢复；装载成功
	// 经表持有 Provider 原子换引用（D186），下一条决策按新表算，决策记录行表版
	// 本取决策请求进入时快照版本（D187），换引用成功记表版本切换事件（D188），
	// 切换事件落退回与降级事件表（D124 路径注入），切换计数经同一注册器登记
	// （D205）。
	reloader := costtable.StartReloader(tables, tableCfg.Root, tableCfg.DeclaredVersion,
		costtable.WithReloadLog(log),
		costtable.WithSwapTarget(provider),
		costtable.WithSwapEvents(swapEvents),
		costtable.WithReloadMetrics(metrics),
	)
	fbOpts = append(fbOpts, fallback.WithTables(reloader), fallback.WithMetrics(metrics))
	fb := fallback.New(fbCfg, fbOpts...)
	// 退回状态 gauge（D165）：采集器每次抓取读状态机 State()，0 正常 1 退回，
	// 采集只读不写业务状态。
	metrics.NewGaugeFunc("fallback_state",
		"退回状态机当前状态（D74）：0 正常 1 退回", func() float64 {
			if fb.State() == fallback.StateFallback {
				return 1
			}
			return 0
		})

	// 被动聚合样本登记装配（D34、D167）：聚合器嵌决策进程，经环境变量开关按
	// 配置装载，开启时构造内置窗口聚合器（窗口纪律参数取 D32 六键中的窗口三
	// 项，与表库配置同源）；缺省关闭不装载，决策查询处理不登记样本，现有行为
	// 不变。T2 漂移判定与重标定链路归装置侧聚合器（装置侧待接），装置侧实现
	// 经 WithPassive 注入替换。
	var passiveAgg passive.Aggregator
	if passiveEnabled(os.Getenv(envDecisionPassiveEnabled)) {
		passiveAgg = passive.NewWindowAggregator(passive.WindowConfig{
			SampleMin:    tableCfg.DriftSampleMin,
			WindowMinSec: tableCfg.DriftWindowMinSec,
			WindowMaxSec: tableCfg.DriftWindowMaxSec,
		}, log)
	}

	// 保留决策装配（D129、D76）：间隔统计复用升温侧同一 Tracker（D77），决策
	// 查询处理对请求会话累计样本（D76 请求到达即再活跃信号），保留查询按同一组
	// 样本取分布读数；近层占用由保留查询请求携带（D129）。驱逐事件表路径可选
	// 注入（D86、D13 当轮 evict.jsonl），未设置时事件只打点不落盘。
	retDecider := retention.NewDecider(retention.Options{Tracker: intervals})
	var retEvents retention.Writer
	if eventPath := os.Getenv(envDecisionRetentionEventPath); eventPath != "" {
		retEvents = retention.NewFileWriter(eventPath)
	}

	// 违约事件清单装配（D126、D206）：清单路径经 KVFERRY_DECISION_PROMISE_EVENT_PATH
	// 可选注入，值为当轮 promise.jsonl 完整文件路径；设置时装载违约事件清单写入器
	// 与拉取口，两者读同一文件，写入器注入后违约事件落盘留存（D126），拉取口按文
	// 件字节偏移游标只读增量采集（D189）。键未设置时两者都不装配，事件只打点不落
	// 盘（D126），拉取端点不挂载（D206）。
	promiseWriter, promiseFetch := assemblePromise(os.Getenv(envDecisionPromiseEventPath), log, metrics)

	// sink_remote 下发装配（D76、D129）：保留查询对沉远层指令经下发模块把块
	// 哈希发到存储节点 SinkBlock 端点（D50 受理即执行下沉），地址经 -sink-addr
	// 注入，逗号分隔多节点，地址串作目标标识；未配置时返回 nil 不注入，服务侧
	// 未注入即不下发（D76）。连接随进程退出关闭。
	sinkDisp, sinkConns, err := buildSinkDispatcher("decision", *sinkAddr, storageAuthToken, log)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() {
		for _, conn := range sinkConns {
			_ = conn.Close()
		}
	}()

	// pin 变更账本装配（D255）：决策算账产出会话 pin 状态变更时经它登记，变更随
	// 下一次心跳响应下发（R25）；同一实例注入上报服务与决策查询服务两侧。
	pins := server.NewPinLedger()
	rep := server.NewReporter(rb,
		server.WithIndex(ix),
		server.WithApplier(applier),
		server.WithPins(pins),
		server.WithHealth(tracker),
		server.WithLog(log),
	)

	// 决策 gRPC 服务端（D227）：携带 keepalive 参数，ping 走决策到存储方向，
	// 存储侧 ack 不到使服务端按 ack 等待断开静默失联的连接，断开经 StorageReporter
	// 流的 Recv 报错进入失联判定（D51）。
	gsrv := newDecisionGRPCServer(time.Duration(*keepaliveTimeS)*time.Second, time.Duration(*keepaliveTimeoutS)*time.Second, rpcAuthToken, log)
	api.RegisterStorageReporterServer(gsrv, rep)

	// 决策查询与取回完成回填和存储节点上报同进程同监听并存（D73）。升温判定经
	// WithWarmup 注入（R59）：动作是取回时判升温，指令随决策响应下发（D68、D103）。
	// 档位读数槽组经 WithGearSlots 注入（D117），探针偏差读数槽组经 WithProbeSlots
	// 注入（D131），决策记录经 WithRecorder 注入（D84、D93），退回状态机经
	// WithFallback 注入（D74），步时间缓存经 WithStepTimeCache 注入（D88）。表
	// 版本来源经 WithTableStatus 注入运行期重读判据源（D84、D132），表快照源经
	// WithCostTable 注入表持有 Provider（D186），决策记录行表版本取进入时快照
	// 版本（D187）。保留
	// 决策入口经 WithRetention 注入、间隔统计经 WithRetentionTracker 注入供决策
	// 查询处理累计样本（D129、D77），驱逐事件表写入器经 WithRetentionEvents 注入
	// （D86）。sink_remote 指令下发模块经 WithSinkDispatcher 注入（D76），未配置
	// 下发地址时注入 nil，服务侧未注入即不下发。指标注册器经 WithMetrics 注入
	// （D160、D162、D163、D164），被动聚合样本登记入口经 WithPassive 注入
	// （D167），配置关闭时注入 nil，服务侧未注入即不登记样本。pin 变更账本经
	// WithPinLedger 注入（D255），未注入时决策侧不登记 pin 变更。
	svc := server.NewDecisionService(
		server.WithTimeout(time.Duration(*queryTimeout)*time.Millisecond),
		server.WithGearSlots(gears),
		server.WithProbeSlots(probes),
		server.WithArbiter(arbSvc),
		server.WithFallback(fb),
		server.WithRecorder(rec),
		server.WithTableStatus(reloader),
		server.WithCostTable(provider),
		server.WithStepTimeCache(steps),
		server.WithWarmup(decider),
		server.WithRetention(retDecider),
		server.WithRetentionTracker(intervals),
		server.WithRetentionEvents(retEvents),
		server.WithPromiseEvents(promiseWriter),
		server.WithSinkDispatcher(sinkDisp),
		server.WithDecisionLog(log),
		server.WithMetrics(metrics),
		server.WithPassive(passiveAgg),
		server.WithPinLedger(pins),
	)
	decisionapi.RegisterDecisionQueryServer(gsrv, svc)

	// 健康端点（D87、D317）：就绪判据是进程装配与监听完成、可以承接决策查询；
	// 索引重建窗口与节点失联状态只影响查询结果与调度池，不参与就绪判定。单副本
	// 滚动发布时新副本无需等待存储节点重新连入即可就绪（R173）。gRPC health 与
	// HTTP /healthz 共用同一判据闭包。
	markReady, ready := newReadinessCriterion()
	hs := health.NewGrpcServer(ready)
	grpc_health_v1.RegisterHealthServer(gsrv, hs)

	if *adminListen != "" {
		adminLis, err := net.Listen("tcp", *adminListen)
		if err != nil {
			fmt.Fprintln(os.Stderr, fmt.Errorf("listen admin %s: %w", *adminListen, err))
			return 1
		}
		// 管理端点（D161、D189、D286、D315）：-admin-listen 的 HTTP 服务挂
		// ServeMux，/healthz 按 D87、D317 判据且始终放行；/metrics、/promise-events
		// 与 /admin/index、/admin/config 一律要求 Authorization: Bearer。admin
		// token 缺失已在装配前按配置错误退出。-admin-listen 为空时全部不暴露。
		adminSrv := &http.Server{
			Handler:           buildAdminMux(ready, metrics, promiseFetch, ix, adminAuthToken, entries, log),
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() { _ = adminSrv.Serve(adminLis) }()
		defer adminSrv.Close()
	}

	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		fmt.Fprintln(os.Stderr, fmt.Errorf("listen %s: %w", *listen, err))
		return 1
	}
	// 监听已建立即进入可服务状态：非阻塞的 gRPC Serve 紧接着开始收连接（D317）。
	markReady()
	log.Info("decision serving", telemetry.Fields{
		NodeID:  "decision",
		Result:  *listen,
		Version: version,
		Config:  compactConfigEntries(entries),
	})
	if err := gsrv.Serve(lis); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

// newReadinessCriterion 返回进程级就绪判据闭包（D317）：装配与监听完成后由
// markReady 置为就绪，判据不读取索引重建窗口与节点失联状态。
func newReadinessCriterion() (markReady func(), ready func() bool) {
	var serving atomic.Bool
	return func() { serving.Store(true) }, serving.Load
}

// serverKeepaliveParams 返回决策 gRPC 服务端 keepalive 参数（D227）：ping 间隔
// 与 ack 等待经 flag 注入，服务端对空闲连接即发 ping 探测。
func serverKeepaliveParams(kaTime, kaTimeout time.Duration) keepalive.ServerParameters {
	return keepalive.ServerParameters{
		Time:    kaTime,
		Timeout: kaTimeout,
	}
}

// newDecisionGRPCServer 组装决策 gRPC 服务端（D227、D315）：服务端携带 keepalive
// 参数与 Bearer token 一元、流式拦截器，全部服务方法共用同一 server 同一监听
// （D73）；健康检查 Watch 流只暴露就绪状态，按 full method 豁免。
func newDecisionGRPCServer(kaTime, kaTimeout time.Duration, token string, log *telemetry.Logger) *grpc.Server {
	return grpc.NewServer(
		grpc.KeepaliveParams(serverKeepaliveParams(kaTime, kaTimeout)),
		grpc.UnaryInterceptor(requireRPCToken(token, log)),
		grpc.StreamInterceptor(requireRPCStreamToken(token, log)),
	)
}

// requireRPCToken 校验 gRPC metadata 的 authorization: Bearer <token>（D315），
// 缺失或不符回 Unauthenticated。
func requireRPCToken(token string, log *telemetry.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := verifyRPCToken(ctx, token, log); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// healthWatchMethod 是 gRPC 健康检查的 Watch 流（D315）：只回服务就绪状态，
// 不承载业务数据，按 full method 豁免 Bearer 校验；其余流式 RPC 一律鉴权。
const healthWatchMethod = "/grpc.health.v1.Health/Watch"

// requireRPCStreamToken 校验流式 RPC 的 Bearer token（D315）：health Watch 豁免，
// 其余流（含 StreamEvents）与一元方法同一口径。
func requireRPCStreamToken(token string, log *telemetry.Logger) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if info.FullMethod == healthWatchMethod {
			return handler(srv, ss)
		}
		if err := verifyRPCToken(ss.Context(), token, log); err != nil {
			return err
		}
		return handler(srv, ss)
	}
}

// verifyRPCToken 是 unary 与 stream 共用的鉴权判定（D315）：日志记拒绝原因与
// 被拒 token 的摘要前缀，不输出 token 原文。
func verifyRPCToken(ctx context.Context, token string, log *telemetry.Logger) error {
	presented := ""
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if values := md.Get("authorization"); len(values) > 0 {
			presented = parseBearerToken(values[0])
		}
	}
	if token == "" || subtle.ConstantTimeCompare([]byte(presented), []byte(token)) != 1 {
		reason := "unknown_token"
		digest := tokenDigest(presented)
		if presented == "" {
			reason = "missing_token"
			digest = ""
		}
		log.Warn("auth rejected", telemetry.Fields{
			NodeID:      "decision",
			Result:      "unauthenticated",
			Reason:      reason,
			TokenDigest: digest,
		})
		return status.Error(codes.Unauthenticated, "unauthenticated")
	}
	return nil
}

// parseBearerToken 取 Authorization 头 Bearer 之后的 token，格式不符返回空串。
func parseBearerToken(header string) string {
	const prefix = "Bearer "
	if !strings.HasPrefix(header, prefix) {
		return ""
	}
	return strings.TrimSpace(strings.TrimPrefix(header, prefix))
}

// tokenDigest 返回 token 的 SHA-256 十六进制摘要前 16 位，供日志关联而不泄露原文。
func tokenDigest(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:8])
}

// healthzHandler 把 D87、D317 就绪判据接到 HTTP 探针：就绪 200，未就绪 503。
// 判据只取进程装配与 gRPC 监听完成，不读取重建窗口与节点失联状态；装置侧
// （bench）经本探针确认进程可服务，重建窗口关闭另看重建完成日志。
func healthzHandler(ready func() bool) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if ready() {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("serving\n"))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("not_serving\n"))
	}
}

// buildAdminMux 组装 admin HTTP 管理端点（D161、D189、D280、D286）：/healthz
// 按 D87 判据且始终放行、/metrics 输出指标注册器读数（D160），违约事件拉取
// 端点 /promise-events 复用同一 admin 开关（D189），索引导出端点 /admin/index
// 导出节点登记哈希（D280），配置查询端点 /admin/config 输出配置键生效值与来源；
// token 非空时后四者要求 Bearer 鉴权。违约事件清单路径未注入（fetcher 为 nil）
// 时拉取端点不挂载（D206）。
func buildAdminMux(ready func() bool, metrics *telemetry.Metrics, promiseFetch *promise.Fetcher, ix *index.Index, token string, entries []configEntry, log *telemetry.Logger) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/healthz", healthzHandler(ready))
	protected := func(next http.Handler) http.Handler { return requireBearerToken(next, token, log) }
	mux.Handle("/metrics", protected(promhttp.HandlerFor(metrics.Registry(), promhttp.HandlerOpts{})))
	if promiseFetch != nil {
		mux.Handle("/promise-events", protected(promiseFetch))
	}
	mux.Handle("/admin/index", protected(server.IndexAdminHandler(ix)))
	mux.Handle("/admin/config", protected(configEntriesHandler(entries)))
	return mux
}

// requireBearerToken 要求 Authorization: Bearer <token>（D286、D315），未认证
// 请求回 401 JSON 并带 WWW-Authenticate；空 token 一律拒绝，启动期已保证管理
// 监听配置了 token。
func requireBearerToken(next http.Handler, token string, log *telemetry.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := parseBearerToken(r.Header.Get("Authorization"))
		if token == "" || subtle.ConstantTimeCompare([]byte(got), []byte(token)) != 1 {
			if log != nil {
				reason := "unknown_token"
				digest := tokenDigest(got)
				if got == "" {
					reason = "missing_token"
					digest = ""
				}
				log.Warn("auth rejected", telemetry.Fields{
					NodeID:      "decision",
					Result:      "unauthenticated",
					Reason:      reason,
					TokenDigest: digest,
				})
			}
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthenticated"}`))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// configEntry 是 /admin/config 的单条输出：配置键生效值、来源层与来源入口。
// 来源层口径与 docs/OPERATIONS.md 配置分层一致：flag 显式传值属部署清单 args
// （L1），环境变量属运行期覆盖（L3），未配置取代码缺省（L0）。
type configEntry struct {
	Key    string `json:"key"`
	Value  string `json:"value"`
	Layer  string `json:"layer"`
	Source string `json:"source"`
}

// 来源层与来源取值：flag 显式传值记 L1，环境变量记 L3，未配置记 L0 代码缺省。
const (
	layerDecisionDefault = "L0"
	layerDecisionFlag    = "L1"
	layerDecisionEnv     = "L3"

	sourceDecisionDefault = "代码缺省"
	sourceDecisionFlag    = "命令行 flag"
)

// decisionFlagValues 收集 /admin/config 输出用的 flag 生效值，由 run 在解析后
// 填写。
type decisionFlagValues struct {
	listen            string
	adminListen       string
	adminToken        string
	rpcToken          string
	storageToken      string
	nodes             string
	sinkAddr          string
	queryTimeoutMs    int64
	keepaliveTimeS    int64
	keepaliveTimeoutS int64
}

// configEnvKeys 是 /admin/config 输出的环境变量键全集：main 装配直接读取的
// KVFERRY_DECISION_* 键、代价表九键与开销闸门键，按读取顺序排列。
var configEnvKeys = []string{
	envWarmupEnabled, envWarmupBandwidthMbps, envWarmupPathLimitMbps, envWarmupBlockBytes,
	envDecisionRecordPath, envDecisionFallbackEventPath, envDecisionRetentionEventPath,
	envDecisionPromiseEventPath, envFormKVShape, envFormBlockBytes, envFormBytesPerToken,
	envFormChunked, envFormKVPrecision, envFormMigrationUnit, envFormAlignmentPad,
	envDecisionPassiveEnabled, envDecisionTransferPath, envDecisionRDMATopology, envDecisionDirectMode,
	envDecisionFetchFloorBytesPerSec, envDecisionDeadlineFloorMs, envDecisionDeadlineCapMs,
	costtable.EnvCostTableRoot, costtable.EnvCostTableVersion,
	costtable.EnvProbeIntervalS, costtable.EnvProbeBlockMib, costtable.EnvDriftThresholdPct,
	costtable.EnvDriftTriggerConsecutive, costtable.EnvDriftSampleMin, costtable.EnvDriftWindowMinS,
	costtable.EnvDriftWindowMaxS, costtable.EnvOverheadAnomalyConsecutive, costtable.EnvOverheadAnomalyRatio,
	fallback.EnvOverheadFloorMs,
}

// buildConfigEntries 构造 flag 与环境变量两类配置键的来源条目：flag 显式传值
// 记 L1 来源「命令行 flag」，环境变量设置记 L3 来源为键名，其余记 L0 代码缺省；
// admin token 与 KVFERRY_DECISION_ADMIN_TOKEN 的值脱敏为 ***，token 原文不落
// 端点输出与启动打点。
func buildConfigEntries(visited map[string]bool, values decisionFlagValues, adminAuthToken, rpcAuthToken, storageAuthToken string, getenv func(string) string) []configEntry {
	entries := make([]configEntry, 0, len(configEnvKeys)+12)
	flagEntry := func(name, value string) {
		e := configEntry{Key: name, Value: value, Layer: layerDecisionDefault, Source: sourceDecisionDefault}
		if visited[name] {
			e.Layer, e.Source = layerDecisionFlag, sourceDecisionFlag
		}
		entries = append(entries, e)
	}
	flagEntry("listen", values.listen)
	flagEntry("admin-listen", values.adminListen)
	flagEntry("admin-token", maskSecret(values.adminToken))
	flagEntry("rpc-token", maskSecret(values.rpcToken))
	flagEntry("storage-token", maskSecret(values.storageToken))
	flagEntry("nodes", values.nodes)
	flagEntry("sink-addr", values.sinkAddr)
	flagEntry("decision_rpc_timeout_ms", strconv.FormatInt(values.queryTimeoutMs, 10))
	flagEntry("grpc_keepalive_time_s", strconv.FormatInt(values.keepaliveTimeS, 10))
	flagEntry("grpc_keepalive_timeout_s", strconv.FormatInt(values.keepaliveTimeoutS, 10))

	// admin token 条目：flag 显式传值记 L1，flag 未传而环境变量配置记 L3，两者
	// 都空记 L0；值一律脱敏。
	switch {
	case visited["admin-token"]:
	case adminAuthToken != "":
		entries = append(entries, configEntry{
			Key: envDecisionAdminToken, Value: maskSecret(adminAuthToken),
			Layer: layerDecisionEnv, Source: envDecisionAdminToken,
		})
	}
	for _, e := range []struct {
		flag  string
		key   string
		value string
	}{
		{"rpc-token", envDecisionRPCToken, rpcAuthToken},
		{"storage-token", envDecisionStorageToken, storageAuthToken},
	} {
		if visited[e.flag] || e.value == "" {
			continue
		}
		entries = append(entries, configEntry{
			Key: e.key, Value: maskSecret(e.value),
			Layer: layerDecisionEnv, Source: e.key,
		})
	}

	for _, key := range configEnvKeys {
		v := getenv(key)
		e := configEntry{Key: key, Value: v, Layer: layerDecisionDefault, Source: sourceDecisionDefault}
		if v != "" {
			e.Layer, e.Source = layerDecisionEnv, key
		}
		entries = append(entries, e)
	}
	return entries
}

// configEntriesHandler 服务 GET /admin/config：返回配置键生效值与来源条目，
// 鉴权经 buildAdminMux 的 requireBearerToken（D286）。
func configEntriesHandler(entries []configEntry) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"entries": entries})
	})
}

// maskSecret 把 Secret 类值脱敏为 ***，空值保持空串。
func maskSecret(v string) string {
	if v == "" {
		return ""
	}
	return "***"
}

// compactConfigEntries 把来源条目压成 key=value 空格连接的紧凑串，启动打点
// 输出使用；Secret 类值已在条目构造处脱敏。
func compactConfigEntries(entries []configEntry) string {
	parts := make([]string, 0, len(entries))
	for _, e := range entries {
		parts = append(parts, e.Key+"="+e.Value)
	}
	return strings.Join(parts, " ")
}

// assemblePromise 按清单路径装配违约事件清单写入器与拉取口（D126、D206）：路
// 径非空时两者读同一文件（D189），路径为空返回双 nil，事件只打点不落盘（D126），
// 拉取端点不挂载（D206）。
func assemblePromise(path string, log *telemetry.Logger, metrics *telemetry.Metrics) (promise.Writer, *promise.Fetcher) {
	if path == "" {
		return nil, nil
	}
	w := promise.NewFileWriter(path)
	return w, promise.NewFetcher(path, promise.WithFetchLog(log), promise.WithFetchMetrics(metrics))
}

// swapEventWriter 把表版本切换事件写进退回与降级事件表（D188）：切换事件复用
// 退回事件表的文件写入器与落盘路径（D124），行 kind 取表版本切换（D188），携
// 切换前后版本号与切换时刻。
type swapEventWriter struct {
	w *fallback.FileWriter
}

// AppendSwap 把切换事件转成退回与降级事件表切换行追加写（D188），写失败返回
// 错误由重读执行体打点不回错。
func (s swapEventWriter) AppendSwap(e costtable.SwapEvent) error {
	return s.w.Append(fallback.Event{
		TimestampMs: e.TimestampMs,
		Kind:        costtable.EventTableSwitch,
		FromVersion: e.FromVersion,
		ToVersion:   e.ToVersion,
	})
}

// parseNodes 把逗号分隔的节点名单拆成集合入参，空白段忽略。
func parseNodes(s string) []string {
	if s == "" {
		return nil
	}
	var out []string
	for _, n := range strings.Split(s, ",") {
		if n = strings.TrimSpace(n); n != "" {
			out = append(out, n)
		}
	}
	return out
}

// buildSinkDispatcher 从逗号分隔地址名单构造 sink_remote 下发模块（D76、D129）：
// 名单按 parseNodes 同口径拆分，地址串作目标标识建 SinkBlock 客户端注册表，
// nodeID 取决策服务自身标识随下发请求携带供链路排查（storage.proto
// SinkBlockRequest 口径）；名单为空返回 nil 与 nil 连接，服务侧未注入即不下发
// （D76）。连接为惰性建连，进程退出时由调用方关闭。
func buildSinkDispatcher(nodeID, addrs, token string, log *telemetry.Logger) (*server.SinkDispatcher, []*grpc.ClientConn, error) {
	list := parseNodes(addrs)
	if len(list) == 0 {
		return nil, nil, nil
	}
	clients := make(map[string]server.SinkClient, len(list))
	var conns []*grpc.ClientConn
	for _, addr := range list {
		conn, err := grpc.NewClient(addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithUnaryInterceptor(bearerClientInterceptor(token)),
		)
		if err != nil {
			return nil, nil, fmt.Errorf("sink addr %s: %w", addr, err)
		}
		conns = append(conns, conn)
		clients[addr] = api.NewBlockStoreClient(conn)
	}
	return server.NewSinkDispatcher(nodeID, clients, server.WithSinkLog(log)), conns, nil
}

// bearerClientInterceptor 给发往存储的 gRPC 请求附加 authorization metadata
// （D315），token 为空时不做处理。
func bearerClientInterceptor(token string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if token != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
		}
		return invoker(ctx, method, req, reply, conn, opts...)
	}
}

// loadTables 装载代价表（D30、D36）：表库定位与 D32 九键经环境变量读入，装载
// 失败打点返回 nil，调用方按必填口径报错退出（D123）。表库定位与声明版本随结
// 果返回，供运行期重读判据源使用（D132）。
func loadTables(log *telemetry.Logger) (*costtable.Tables, costtable.Config) {
	cfg, err := costtable.LoadConfig(os.Getenv)
	if err != nil {
		log.Warn("costtable config unavailable", telemetry.Fields{
			Reason: err.Error(),
			Result: "skip",
		})
		return nil, costtable.Config{}
	}
	tables, err := costtable.Load(cfg.Root, cfg.DeclaredVersion)
	if err != nil {
		log.Warn("costtable load failed", telemetry.Fields{
			Reason: err.Error(),
			Result: "error",
		})
		return nil, cfg
	}
	return tables, cfg
}

// getenvInt64 读整型环境变量：未设置或取值非法返回 0，按未配置口径处理。
func getenvInt64(v string) int64 {
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// requiredPaths 解析验证方声明的必需 T1 路径行（D92）：逗号分隔，空串表示不校验
// 路径行，只校验与路径无关的 T2/T3/T4 覆盖。取值不做拼写校验——路径名写错在
// Coverage 里落成缺行，启动期即暴露。
func requiredPaths(getenv func(string) string) []arbitrate.Path {
	raw := strings.TrimSpace(getenv(envDecisionRequiredPaths))
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]arbitrate.Path, 0, len(parts))
	for _, part := range parts {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, arbitrate.Path(p))
		}
	}
	return out
}

// loadTransferPath 读装配期路径与拓扑（D183）：路径取 tcp 或 rdma，缺省 tcp；
// 拓扑取 hbm 或 pinned，缺省 pinned（主机中转口径保守，直落显存需显式声明），
// tcp 路径下拓扑不消费但非法取值仍报错——写错即错，不静默吞配置。映射随装配
// 期确定，决策查询期间不重读配置（D183）。
func loadTransferPath(getenv func(string) string) (arbitrate.TransferPath, arbitrate.Topology, error) {
	tp := arbitrate.TransferTCP
	switch v := strings.ToLower(strings.TrimSpace(getenv(envDecisionTransferPath))); v {
	case "", "tcp":
		tp = arbitrate.TransferTCP
	case "rdma":
		tp = arbitrate.TransferRDMA
	default:
		return "", "", fmt.Errorf("%s must be tcp or rdma, got %q", envDecisionTransferPath, v)
	}
	topo := arbitrate.TopologyPinned
	switch v := strings.ToLower(strings.TrimSpace(getenv(envDecisionRDMATopology))); v {
	case "", "pinned":
		topo = arbitrate.TopologyPinned
	case "hbm":
		topo = arbitrate.TopologyHBM
	default:
		return "", "", fmt.Errorf("%s must be hbm or pinned, got %q", envDecisionRDMATopology, v)
	}
	return tp, topo, nil
}

// loadDirectMode 读装配期直连定档（D248）：取 gds、compat 或 disabled，缺省
// disabled；非法取值返回错误由启动方报错退出。定档是决策侧账目映射声明（D306），
// 引擎侧直连装配开关独立经 kv-transfer-config 下发，两侧取值部署期对齐，运行期
// 不联动校验，账目以声明值为准（R144）；映射随装配期确定，决策查询期间不重读
// 配置（D249）。
func loadDirectMode(getenv func(string) string) (arbitrate.DirectMode, error) {
	switch v := strings.ToLower(strings.TrimSpace(getenv(envDecisionDirectMode))); v {
	case "", "disabled":
		return arbitrate.DirectDisabled, nil
	case "gds":
		return arbitrate.DirectGDS, nil
	case "compat":
		return arbitrate.DirectCompat, nil
	default:
		return "", fmt.Errorf("%s must be gds, compat or disabled, got %q", envDecisionDirectMode, v)
	}
}

// loadDeadlineParams 读期限算式口径（D71）：带宽下界与上下限三项均为可选，未
// 设置或为空取包内缺省；设置后必须是正数，取值非法报错退出，不静默吞配置。
func loadDeadlineParams(getenv func(string) string) (arbitrate.DeadlineParams, error) {
	params := arbitrate.DefaultDeadlineParams()
	floorBytes, err := positiveEnvFloat(getenv, envDecisionFetchFloorBytesPerSec)
	if err != nil {
		return params, err
	}
	floorMs, err := positiveEnvInt(getenv, envDecisionDeadlineFloorMs)
	if err != nil {
		return params, err
	}
	capMs, err := positiveEnvInt(getenv, envDecisionDeadlineCapMs)
	if err != nil {
		return params, err
	}
	if floorBytes > 0 {
		params.FetchFloorBytesPerSec = floorBytes
	}
	if floorMs > 0 {
		params.FloorMs = floorMs
	}
	if capMs > 0 {
		params.CapMs = capMs
	}
	if params.FloorMs > params.CapMs {
		return params, fmt.Errorf("%s %d exceeds %s %d", envDecisionDeadlineFloorMs, params.FloorMs, envDecisionDeadlineCapMs, params.CapMs)
	}
	return params, nil
}

// positiveEnvFloat 读正浮点环境变量：未设置返回零值按未配置处理，非法或非正报错。
func positiveEnvFloat(getenv func(string) string, name string) (float64, error) {
	raw := strings.TrimSpace(getenv(name))
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("%s must be a positive number, got %q", name, raw)
	}
	return v, nil
}

// positiveEnvInt 读正整型环境变量：未设置返回零值按未配置处理，非法或非正报错。
func positiveEnvInt(getenv func(string) string, name string) (int64, error) {
	raw := strings.TrimSpace(getenv(name))
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", name, raw)
	}
	return v, nil
}

// passiveEnabled 读被动聚合样本登记开关（D167）：取 1 或 true 开启，其余取值
// 缺省关闭，关闭时聚合器不装载、决策查询处理不登记样本。
func passiveEnabled(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true":
		return true
	default:
		return false
	}
}

// loadForm 从环境变量重建形态配置（D53、D122）：块字节与每 token 字节数为正数
// 必填，缺项或取值非法返回错误由启动方报错退出；能否分块取回取 1 或 true 为
// 支持，其余项缺省取空串或零值。
func loadForm(getenv func(string) string) (index.FormConfig, error) {
	blockBytes := getenvInt64(getenv(envFormBlockBytes))
	if blockBytes <= 0 {
		return index.FormConfig{}, fmt.Errorf("%s must be a positive integer", envFormBlockBytes)
	}
	bytesPerToken := getenvInt64(getenv(envFormBytesPerToken))
	if bytesPerToken <= 0 {
		return index.FormConfig{}, fmt.Errorf("%s must be a positive integer", envFormBytesPerToken)
	}
	chunked := false
	switch strings.ToLower(strings.TrimSpace(getenv(envFormChunked))) {
	case "1", "true":
		chunked = true
	case "", "0", "false":
		chunked = false
	default:
		return index.FormConfig{}, fmt.Errorf("%s must be 1 or true", envFormChunked)
	}
	return index.FormConfig{
		KVShape:          getenv(envFormKVShape),
		BytesPerToken:    bytesPerToken,
		ChunkedRetrieval: chunked,
		MigrationUnit:    getenvInt64(getenv(envFormMigrationUnit)),
		Spec: index.Spec{
			BlockBytes:    blockBytes,
			KVPrecision:   getenv(envFormKVPrecision),
			BytesPerToken: bytesPerToken,
			AlignmentPad:  getenvInt64(getenv(envFormAlignmentPad)),
		},
	}, nil
}
