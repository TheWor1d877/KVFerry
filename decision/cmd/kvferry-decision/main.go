package main

import (
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	grpc_health_v1 "google.golang.org/grpc/health/grpc_health_v1"

	decisionapi "github.com/TheWor1d877/KVFerry/decision/api"
	"github.com/TheWor1d877/KVFerry/decision/internal/costtable"
	"github.com/TheWor1d877/KVFerry/decision/internal/health"
	"github.com/TheWor1d877/KVFerry/decision/internal/index"
	"github.com/TheWor1d877/KVFerry/decision/internal/retention"
	"github.com/TheWor1d877/KVFerry/decision/internal/server"
	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
	"github.com/TheWor1d877/KVFerry/decision/internal/warmup"
	"github.com/TheWor1d877/KVFerry/storage/api"
)

// 升温组配置与判定口径键（D80、D82、D104）：键值经环境变量注入，与决策记录
// 写入路径键 KVFERRY_DECISION_RECORD_PATH（D93）同风格。
const (
	envWarmupEnabled       = "KVFERRY_DECISION_WARMUP_ENABLED"        // warmup_enabled（D80），false 关闭，缺省 true
	envWarmupBandwidthMbps = "KVFERRY_DECISION_WARMUP_BANDWIDTH_MBPS" // warmup_bandwidth_mbps（D82），未设置按路径上限 10%
	envWarmupPathLimitMbps = "KVFERRY_DECISION_PATH_LIMIT_MBPS"       // 当前路径上限 Mbps（D82 折算基准），不可得时不升温（D104）
	envWarmupBlockBytes    = "KVFERRY_DECISION_WARMUP_BLOCK_BYTES"    // 单块字节（D44 装置口径），非正时整批字节为零
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	fs := flag.NewFlagSet("kvferry-decision", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	listen := fs.String("listen", ":9200", "gRPC 监听地址")
	nodes := fs.String("nodes", "", "存储节点编号名单，逗号分隔，作为重建窗口的登记节点集合（D49）")
	queryTimeout := fs.Int64("decision_rpc_timeout_ms", server.DefaultTimeoutMs, "决策查询处理时限毫秒数（D69）")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *queryTimeout < 0 {
		fmt.Fprintln(os.Stderr, "decision_rpc_timeout_ms must not be negative")
		return 2
	}

	log := telemetry.New()
	ix := index.New()

	// 事件应用器（D47）：事件按节点按 seq 单调推进，跳号置 resync 等该节点全量重报。
	applier := index.NewApplier(ix, log)

	// 决策进程重启后登记全部作废，开重建窗口等各节点逐片重报，窗口关闭前命中一律未命中
	// （D49、R32）。名单即登记节点集合；名单外节点经心跳 resync 分支 Enqueue 纳入接收集合（D47）。
	rb := index.StartRebuild(ix, parseNodes(*nodes), log)

	// 失联四态状态机（D51）：判死时长与滞回周期取部署缺省 30 秒（D42 的 down_after_s
	// 与 heartbeat_interval_s 缺省值），判定来源是 StorageReporter 服务端对流断开的观测。
	tracker := health.NewTracker(30*time.Second, 30*time.Second, log)

	// costtable 装载（D30、D36）：表库根与声明版本经 KVFERRY_COST_TABLE_* 注入。
	// 装载失败打点不退出：动作裁决还是占位（D70），查表未接线；缺表时升温收益
	// 查询两路缺行不升温（D92），仲裁装配接线后再收紧为必填。
	tables := loadTables(log)

	// 升温判定装配（R59、D104）：间隔统计经 retention Tracker 注入（D77、D78），
	// 取回耗时查询经 WarmupCosts 适配代价表远端与本机路径行（D81、D89、D92）。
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
		Costs:         server.WarmupCosts(tables),
		PathLimitMbps: func() int64 { return pathLimit },
		BlockBytes:    blockBytes,
		Log:           log,
	})

	rep := server.NewReporter(rb,
		server.WithIndex(ix),
		server.WithApplier(applier),
		server.WithHealth(tracker),
		server.WithLog(log),
	)

	gsrv := grpc.NewServer()
	api.RegisterStorageReporterServer(gsrv, rep)

	// 决策查询与取回完成回填和存储节点上报同进程同监听并存（D73）。升温判定经
	// WithWarmup 注入（R59）：动作是取回时判升温，指令随决策响应下发（D68、D103）。
	svc := server.NewDecisionService(
		server.WithTimeout(time.Duration(*queryTimeout) * time.Millisecond),
		server.WithWarmup(decider),
	)
	decisionapi.RegisterDecisionQueryServer(gsrv, svc)

	// 健康端点（D87）：就绪判据挂重建窗口关闭，窗口开着对外报不健康；失联四态
	// 并存（D51），存在失联节点同样不健康。复用既有 gRPC server 同监听（D73）。
	hs := health.NewGrpcServer(func() bool {
		return !rb.Open() && !tracker.Unhealthy()
	})
	grpc_health_v1.RegisterHealthServer(gsrv, hs)

	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		fmt.Fprintln(os.Stderr, fmt.Errorf("listen %s: %w", *listen, err))
		return 1
	}
	log.Info("decision serving", telemetry.Fields{
		NodeID: "decision",
		Result: *listen,
	})
	if err := gsrv.Serve(lis); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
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
// loadTables 装载代价表（D30、D36）：表库定位与 D32 九键经环境变量读入，装载
// 失败打点返回 nil，调用方按缺表继续（D92 缺行不升温）。
func loadTables(log *telemetry.Logger) *costtable.Tables {
	cfg, err := costtable.LoadConfig(os.Getenv)
	if err != nil {
		log.Warn("costtable config unavailable", telemetry.Fields{
			Reason: err.Error(),
			Result: "skip",
		})
		return nil
	}
	tables, err := costtable.Load(cfg.Root, cfg.DeclaredVersion)
	if err != nil {
		log.Warn("costtable load failed", telemetry.Fields{
			Reason: err.Error(),
			Result: "error",
		})
		return nil
	}
	return tables
}

// getenvInt64 读整型环境变量：未设置或取值非法返回 0，按未配置口径处理。
func getenvInt64(v string) int64 {
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0
	}
	return n
}
