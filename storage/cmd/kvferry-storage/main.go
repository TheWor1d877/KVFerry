package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	grpc_health_v1 "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/audit"
	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/config"
	"github.com/TheWor1d877/KVFerry/storage/internal/event"
	"github.com/TheWor1d877/KVFerry/storage/internal/manifest"
	"github.com/TheWor1d877/KVFerry/storage/internal/pin"
	"github.com/TheWor1d877/KVFerry/storage/internal/remote"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/server"
	"github.com/TheWor1d877/KVFerry/storage/internal/spec"
	"github.com/TheWor1d877/KVFerry/storage/internal/startup"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
	"github.com/TheWor1d877/KVFerry/storage/internal/transfer"
)

// reasonSinkDemoted 是下沉成功后同主机段回收的原因取值（D50）。
const reasonSinkDemoted = "sink_demoted"

// version 由构建期 -ldflags "-X main.version=<tag>" 注入（docs/RELEASE.md），缺省 dev。
var version = "dev"

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	fs := flag.NewFlagSet("kvferry-storage", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var configPath, specPath, adminListen, metricsListen string
	fs.StringVar(&configPath, "config", "", "YAML 配置文件路径")
	fs.StringVar(&specPath, "spec-file", "", "引擎 KVCacheSpec JSON 文件路径")
	fs.StringVar(&adminListen, "admin-listen", "", "管理端点监听地址（空 = 不启用；bench 装置的存储层复位经此端点）")
	fs.StringVar(&metricsListen, "metrics-listen", "", "指标端点监听地址（空 = 不启用；Prometheus 抓取 /metrics）")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if configPath == "" {
		fmt.Fprintln(os.Stderr, "--config is required")
		return 1
	}
	if specPath == "" {
		fmt.Fprintln(os.Stderr, "--spec-file is required")
		return 1
	}

	cfg, err := config.Load(configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	log := telemetry.New()

	// 数据通道路径装配（D60、D121）：启动最早期调用路径选择；rdma 在此建立 verbs
	// 通道并注册暂存内存区，装配器缺失、verbs 不可用或注册失败都报错退出，
	// 不进段区恢复与服务状态，不静默退化 TCP。
	path, err := transfer.ParsePath(cfg.TransferPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, fmt.Errorf("select transfer path: %w", err))
		return 1
	}
	// rdma 装配参数从 rdma_* 配置键构造（D60）：QP 数、轮询批与条带化阈值；
	// 装配器工厂注入（D121、R139）：cgo 构建且 ib_uverbs 设备可用时注入真实
	// verbs 装配器，其余形态维持回环装配器，装配失败退出不退化 TCP。
	rdmaCfg := transfer.VerbsConfig{
		QPCount:         cfg.RDMAQPCount,
		PollBatch:       cfg.RDMACQPollBatch,
		StripeThreshold: int64(cfg.RDMAStripeThresholdMIB) << 20,
	}
	channel, err := transfer.SelectWithOptions(path, transfer.SelectOptions{
		Log:          log,
		RDMA:         transfer.NewPlatformAssembler(rdmaCfg),
		StagingBytes: cfg.ReadCacheBytes,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, fmt.Errorf("select transfer path: %w", err))
		return 1
	}
	defer channel.Close()

	// 事件环形缓冲（D47、D171）：五类事件共用一套节点内 seq，emit 回调接入缓冲，
	// seq 高水位随段清单快照同频落盘；容量经 event_buffer_capacity 配置注入（D42）。
	buf := event.NewBuffer(cfg.NodeID, cfg.EventBufferCapacity, cfg.DataDir, log)
	defer buf.Close()
	emit := segment.EmitFunc(buf.Consume)

	// Prometheus 指标（D153）：counter 在业务打点分支递增，两个 gauge 的读数来源
	// 在段层与缓冲装配后注入，端点经 -metrics-listen 启用（D154）。
	metrics := telemetry.NewStorageMetrics(cfg.NodeID)
	metrics.SetEventLagSource(buf)

	// KVCacheSpec 读取失败时进程不得进入服务状态，不启动 gRPC（D44）。
	nodeSpec, err := readEngineSpec(specPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	// pin 表构造与清单恢复（R34）：pin 清单恢复先于段头扫描，pin 的段在重建完成后
	// 直接进入不可驱逐集合；配额回收解除标记后释放对应段（R34）。
	var store *segment.Store
	pins := pin.New(pin.Options{
		DataDir:    cfg.DataDir,
		BlockBytes: nodeSpec.BlockBytes,
		QuotaBytes: cfg.PinQuotaBytes,
		DefaultTTL: time.Duration(cfg.PinTTLS) * time.Second,
		Log:        log,
		OnReclaim: func(blockHash string) {
			store.DropBlock(blockHash, segment.ReasonPinQuota)
		},
	})
	if err := pins.Load(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	// 段 pin 超期清扫（D254）：固定周期执行 pin 表 Sweep，超期未释放的段 pin（含
	// 到期的保留 pin）解除并落盘，块回普通驱逐候选；间隔取 pin.SweepInterval 常量。
	sweepCtx, cancelSweep := context.WithCancel(context.Background())
	defer cancelSweep()
	go runPinSweeper(sweepCtx, cfg.NodeID, pins, log)

	// 决策连接懒建立，决策不可达不阻塞启动口径编排与节点服务（D51）。
	// 重连退避显式压小：决策服务按轮重启（D93 装置接线），gRPC 默认退避会
	// 累积到数十秒，重建窗口（D49）随节点接入关闭，接入迟会拖长每轮就绪等待，
	// 装置轮转期间窗口迟迟不关会让当轮查询全部落空索引。
	decisionConn, err := grpc.NewClient(
		cfg.DecisionEndpoint,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{
				BaseDelay:  500 * time.Millisecond,
				Multiplier: 1.5,
				Jitter:     0.2,
				MaxDelay:   2 * time.Second,
			},
			MinConnectTimeout: 2 * time.Second,
		}),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, fmt.Errorf("dial decision endpoint %s: %w", cfg.DecisionEndpoint, err))
		return 1
	}
	defer decisionConn.Close()
	reporterClient := api.NewStorageReporterClient(decisionConn)
	reporter := manifest.NewReporter(cfg.NodeID, cfg.ManifestShardBlocks, reporterClient)

	// 启动口径校验与清空重建编排（D55）：口径不一致时清空数据大文件按新口径重建段区与位图；
	// 校验结论经 startup.Open 内的四处打点记录，重建后的启动清单上报即全量重报（D55）。
	store, _, err = startup.Open(cfg.DataDir, cfg.NodeID, nodeSpec, cfg.CapacityBytes, startup.Options{
		Emit:         emit,
		Log:          log,
		Pins:         pins,
		WatermarkPct: cfg.NVMEWatermarkPct,
		Metrics:      metrics,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer store.Close()
	metrics.SetSegmentsSource(store)

	// 清单条目与容量水位从段头与段总数取，供清单上报与心跳共用（D48）。
	scanEntries := func() ([]manifest.Entry, float64, error) {
		occupied, hashes, err := manifest.ScanSegmentHeads(cfg.DataDir, store.SegmentSize(), store.TotalSegments())
		if err != nil {
			return nil, 0, err
		}
		return manifest.BuildEntries(hashes, store.SegmentSize(), nodeSpec.BlockBytes),
			float64(len(occupied)) / float64(store.TotalSegments()), nil
	}
	rereport := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = startup.RereportRebuilt(ctx, cfg.DataDir, store, nodeSpec, cfg.NodeID, startup.RereporterFunc(reporter.Report), log)
	}

	// 启动即逐片上报一次全量清单；口径重建后的这次上报就是重建清单（D55）。
	go rereport()

	// 段清单快照按心跳同频周期落盘（D49）；数据源扫段头取占用、从位图取高水位。
	snapshotSrc := manifest.SourceFunc(func() ([]int64, int64, error) {
		occupied, _, err := manifest.ScanSegmentHeads(cfg.DataDir, store.SegmentSize(), store.TotalSegments())
		if err != nil {
			return nil, 0, err
		}
		return occupied, store.HighWater(), nil
	})
	snapshotter := manifest.NewSnapshotter(cfg.DataDir, time.Duration(cfg.HeartbeatIntervalS)*time.Second, snapshotSrc, log)
	snapshotCtx, cancelSnapshot := context.WithCancel(context.Background())
	defer cancelSnapshot()
	go snapshotter.Run(snapshotCtx)

	// 事件 seq 高水位与段清单快照同频落盘（D47）。
	watermarkCtx, cancelWatermark := context.WithCancel(context.Background())
	defer cancelWatermark()
	go buf.Run(watermarkCtx, time.Duration(cfg.HeartbeatIntervalS)*time.Second)

	// 周期对账与数据抽读（D54）：audit_max_mbps 兆比特每秒换算字节每秒限速预算。
	aud := audit.New(audit.Options{
		NodeID:       cfg.NodeID,
		Store:        store,
		Emit:         emit,
		Log:          log,
		IntervalS:    cfg.AuditIntervalS,
		SamplePct:    cfg.AuditSamplePct,
		MaxBytesPerS: int64(cfg.AuditMaxMbps) * 1000 * 1000 / 8,
		Metrics:      metrics,
	})
	auditCtx, cancelAudit := context.WithCancel(context.Background())
	defer cancelAudit()
	go aud.Run(auditCtx)

	// 远端块服务客户端（D50、D51）：remote_nodes 为空时不启用，行为与单机一致（D42）。
	var remoteClient *remote.Client
	if len(cfg.RemoteNodes) > 0 {
		remoteClient = remote.New(remote.Options{
			NodeID:   cfg.NodeID,
			Nodes:    cfg.RemoteNodes,
			NodeSpec: nodeSpec,
			Emit:     emit,
			LocalPut: func(blockHash string, data []byte) error {
				_, _, err := store.Put(blockHash, data)
				return err
			},
			Log: log,
		})
		defer remoteClient.Close()
	}

	// 下沉触发编排（D50、D76）：触发源为保留决策指定的下沉块。决策侧保留决策输出
	// 沉远层时，块哈希经 BlockStore 下沉端点到达本编排：读同主机块字节按环推远端，
	// 下沉成功后同主机段按普通驱逐流程回收（D50）。pin 变更仅走 pin 语义（R25），
	// 不触发下沉。
	sink := &sinkRunner{
		getBlock: func(blockHash string) ([]byte, bool) {
			data, _, err := store.Get(blockHash)
			return data, err == nil
		},
		sink: func(ctx context.Context, blockHash string, data []byte) (remote.Outcome, error) {
			if remoteClient == nil {
				return 0, remote.ErrNoRing
			}
			return remoteClient.Sink(ctx, blockHash, data)
		},
		drop: func(blockHash string) {
			store.DropBlock(blockHash, reasonSinkDemoted)
		},
	}

	// 事件流客户端（D41、D47）：断线续传与重连补传，决策不可达时循环重试不阻塞服务（D51）。
	stream := event.NewStream(cfg.NodeID, buf, reporterClient, log, event.StreamOptions{})
	streamCtx, cancelStream := context.WithCancel(context.Background())
	defer cancelStream()
	go stream.Run(streamCtx)

	// 心跳循环（D41、D48）：响应 pin 变更写进 pin 表并落盘（R25、R34），
	// 全量重报请求触发重报且重报不动事件 seq（D47、D49）；
	// 事件流首次补传完成前跳过清单上报，保证重连后先补传事件再上报清单（D47）。
	hb := server.NewHeartbeat(server.HeartbeatDeps{
		NodeID:      cfg.NodeID,
		Interval:    time.Duration(cfg.HeartbeatIntervalS) * time.Second,
		Client:      reporterClient,
		ShardBlocks: cfg.ManifestShardBlocks,
		Synced:      stream.Synced,
		Source: func() ([]manifest.Entry, float64, error) {
			return scanEntries()
		},
		Pins: newPinConsumer(cfg.NodeID, pins, log),
		OnFullRereport: func() {
			rereport()
			buf.ClearResync()
		},
		Log: log,
	})
	hbCtx, cancelHeartbeat := context.WithCancel(context.Background())
	defer cancelHeartbeat()
	go hb.Run(hbCtx)

	lru := cache.New(cfg.ReadCacheBytes)
	if path == transfer.PathRDMA {
		// RDMA 暂存区复用读缓存与既有 pin 机制（D182、R116）：装配期注册器来自 verbs
		// 通道，暂存块 pin 住不驱逐不覆写；未就绪的地址按暂存失败处理。
		rdmaCh, ok := channel.(*transfer.RDMAChannel)
		if !ok {
			fmt.Fprintln(os.Stderr, "rdma path selected without rdma channel")
			return 1
		}
		lru = cache.NewStaging(cfg.ReadCacheBytes, cache.StagingOptions{
			PinPct:     cfg.RDMAStagingPinPct,
			TTL:        cache.DefaultStagingTTL,
			BlockBytes: nodeSpec.BlockBytes,
			Registrar:  rdmaCh.Registrar(),
		})
		stagingCtx, cancelStaging := context.WithCancel(context.Background())
		defer cancelStaging()
		go runStagingSweeper(stagingCtx, lru, log)
	}

	// 数据通道发送端装配（最小接线）：与 gRPC 服务同进程（R36），段文件
	// 句柄与 DRAM LRU 都在本进程内。限速按 rate_limit_mbps 注入，0 关闭（D60）；
	// 路径选择在启动早期完成，rdma 装配失败已在入口退出。
	transferMaxBytes := uint32(nodeSpec.BlockBytes)
	if nodeSpec.BlockBytes <= 0 || int64(transferMaxBytes) != nodeSpec.BlockBytes {
		fmt.Fprintln(os.Stderr, fmt.Errorf("block_bytes %d out of transfer range", nodeSpec.BlockBytes))
		return 1
	}
	sender := transfer.NewSender(store, lru, transferMaxBytes, log)
	sender.SetNodeID(cfg.NodeID)
	if cfg.RateLimitMbps > 0 {
		sender.SetLimiter(transfer.NewLimiter(cfg.RateLimitMbps, 0))
	}
	chanSrv := transfer.New(transferMaxBytes, sender, log)
	defer chanSrv.Close()
	transferLis, err := net.Listen("tcp", cfg.TransferListen)
	if err != nil {
		fmt.Fprintln(os.Stderr, fmt.Errorf("listen transfer %s: %w", cfg.TransferListen, err))
		return 1
	}
	go func() {
		if err := chanSrv.Serve(transferLis); err != nil {
			log.Warn("transfer serve stopped", telemetry.Fields{
				Result: "failed",
				Reason: err.Error(),
			})
		}
	}()
	log.Info("transfer channel serving", telemetry.Fields{
		Result: cfg.TransferListen,
		Path:   string(channel.Path()),
	})

	// 管理端点装配（bench 装置清态编排）：-admin-listen 非空时起 HTTP 服务，
	// POST /admin/reset 把段存储清回空态；缺省不启用，不改变既有部署面。
	if adminListen != "" {
		adminLis, err := net.Listen("tcp", adminListen)
		if err != nil {
			fmt.Fprintln(os.Stderr, fmt.Errorf("listen admin %s: %w", adminListen, err))
			return 1
		}
		go func() {
			if err := http.Serve(adminLis, adminResetHandler(store, cfg.NodeID, log)); err != nil {
				log.Warn("admin serve stopped", telemetry.Fields{
					Result: "failed",
					Reason: err.Error(),
				})
			}
		}()
		log.Info("admin endpoint serving", telemetry.Fields{
			NodeID: cfg.NodeID,
			Result: adminListen,
		})
	}

	// 指标端点装配（D154）：-metrics-listen 非空时起独立 HTTP 服务挂 /metrics，
	// 缺省不启用；不复用 -admin-listen，管理端点定位是 bench 装置清态编排。
	if metricsListen != "" {
		metricsLis, err := net.Listen("tcp", metricsListen)
		if err != nil {
			fmt.Fprintln(os.Stderr, fmt.Errorf("listen metrics %s: %w", metricsListen, err))
			return 1
		}
		go func() {
			if err := http.Serve(metricsLis, metrics.Handler()); err != nil {
				log.Warn("metrics serve stopped", telemetry.Fields{
					Result: "failed",
					Reason: err.Error(),
				})
			}
		}()
		log.Info("metrics endpoint serving", telemetry.Fields{
			NodeID: cfg.NodeID,
			Result: metricsListen,
		})
	}

	// save 写入限速装配（D253）：写速率上限 = T1 产物写方向 p25 带宽 × save_rate_ratio；
	// save_rate_ratio 未配置（关闭）或 t1_table_path 未配置时构造跳过，写入按盘能力
	// 执行；T1 路径配置了但装载失败时报错退出，不静默退化无限速。
	var saveLimiter *transfer.Limiter
	var writeP25 float64
	limiterOff := ""
	if cfg.SaveRateRatio > 0 && cfg.T1TablePath != "" {
		p25, err := config.LoadT1WriteBandwidth(cfg.T1TablePath)
		if err != nil {
			fmt.Fprintln(os.Stderr, fmt.Errorf("load t1 write bandwidth: %w", err))
			return 1
		}
		writeP25 = p25
		saveLimiter = transfer.NewLimiter(config.SaveRateMbps(p25, cfg.SaveRateRatio), 0)
	} else if cfg.SaveRateRatio <= 0 {
		limiterOff = "save_rate_ratio closed"
	} else {
		limiterOff = "t1_table_path missing"
	}
	// 装配配置打点（D252、D253、D254）：逐键记生效值与限速装载结果，装载失败已
	// 报错退出，不进服务状态。
	log.Info("storage config loaded", telemetry.Fields{
		NodeID: cfg.NodeID,
		Config: fmt.Sprintf("direct_read_enabled=%t save_rate_ratio=%g pin_grace_period=%s t1_table_path=%q write_p25_gib_s=%g",
			cfg.DirectRead, cfg.SaveRateRatio, cfg.PinGracePeriod, cfg.T1TablePath, writeP25),
		Result: "loaded",
		Reason: limiterOff,
	})

	var ready atomic.Bool
	ready.Store(true)

	// 盘探测循环（D190）：四项参数经 D42 配置键注入，周期探测数据目录可读写，
	// 连续失败翻转 NOT_SERVING，连续成功恢复 SERVING，翻转联动标准健康检查。
	probe := server.NewDiskProbe(cfg.NodeID, cfg.DataDir, server.DiskProbeConfig{
		Mode:             cfg.ProbeMode,
		Interval:         time.Duration(cfg.ProbeIntervalS) * time.Second,
		FailThreshold:    cfg.ProbeFailThreshold,
		SuccessThreshold: cfg.ProbeSuccessThreshold,
	}, nil, metrics, log)
	probeCtx, cancelProbe := context.WithCancel(context.Background())
	defer cancelProbe()
	go probe.Run(probeCtx)

	gsrv := grpc.NewServer(grpc.MaxRecvMsgSize(server.MaxRecvMsgSize(int64(cfg.RPCMaxMessageMB))))
	api.RegisterBlockStoreServer(gsrv, server.New(server.Deps{
		NodeID:          cfg.NodeID,
		Store:           store,
		Cache:           lru,
		NodeSpec:        nodeSpec,
		MaxMessageBytes: int64(cfg.RPCMaxMessageMB) << 20,
		Ready:           ready.Load,
		Emit:            emit,
		Pins:            pins,
		Remote:          remoteClient,
		Sink:            sink.Sink,
		SaveLimiter:     saveLimiter,
		Direct:          cfg.DirectRead,
		PinGrace:        cfg.PinGracePeriod,
		Staging:         path == transfer.PathRDMA,
		Metrics:         metrics,
		Log:             log,
	}))
	// 标准健康检查（grpc.health.v1，TODO B 类条目一）：与业务 gRPC 同端口，
	// 消费方连接前探活复用此端点；就绪状态与 BlockStore 的 Ready 同源（D46），
	// 运行期盘故障翻转由盘探测循环联动（D190），协议选型理由见 server.NewHealth。
	grpc_health_v1.RegisterHealthServer(gsrv, server.NewHealthWithProbe(ready.Load, probe))

	lis, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		fmt.Fprintln(os.Stderr, fmt.Errorf("listen %s: %w", cfg.Listen, err))
		return 1
	}
	log.Info("storage node serving", telemetry.Fields{
		NodeID:  cfg.NodeID,
		Result:  cfg.Listen,
		Version: version,
	})
	if err := gsrv.Serve(lis); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

// adminResetHandler 是存储复位管理端点（bench 装置每轮清态编排用）：POST
// /admin/reset 把段存储清回空态（段头清零、索引与位图回初始），其余路径与
// 方法按 404/405 拒绝。复位要求无在飞写——调用方（bench 编排）在引擎重启
// 后、下一轮请求前调用；存储层内部对在途读等归零（segment.Reset）。
func adminResetHandler(store *segment.Store, nodeID string, log *telemetry.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/admin/reset" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if err := store.Reset(); err != nil {
			log.Warn("storage reset failed", telemetry.Fields{
				NodeID: nodeID,
				Result: "failed",
				Reason: err.Error(),
			})
			http.Error(w, "storage reset failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{\"reset\":\"ok\"}\n"))
	})
}

// sinkRunner 是下沉触发编排（D50、D76）：触发源为保留决策指定的下沉块。读同主机块
// 字节按环推远端，下沉成功后同主机段按普通驱逐流程回收（D50）；远端写失败回退落同主机
// 由远端客户端处理（D51），该结果不回收同主机段。pin 变更仅走 pin 语义（R25），
// 不进本编排。
type sinkRunner struct {
	getBlock func(blockHash string) ([]byte, bool)
	sink     func(ctx context.Context, blockHash string, data []byte) (remote.Outcome, error)
	drop     func(blockHash string)
}

// Sink 处理一次保留决策指定的下沉（D76）：sink 未接线（未启用远端块服务）或本地
// 无该块时直接返回。
func (r *sinkRunner) Sink(blockHash string) {
	if r.sink == nil {
		return
	}
	data, ok := r.getBlock(blockHash)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	outcome, err := r.sink(ctx, blockHash, data)
	if err != nil {
		return
	}
	if outcome == remote.SinkRemote {
		r.drop(blockHash)
	}
}

// newPinConsumer 建立心跳响应 pin 变更消费者（R25、R34）：pin 变更仅走 pin 语义
// 本身——写进 pin 表并落盘，不触发下沉。
func newPinConsumer(nodeID string, pins *pin.Table, log *telemetry.Logger) server.PinConsumer {
	return server.PinConsumerFunc(func(change *api.PinChange) {
		log.Info("pin change received", telemetry.Fields{
			NodeID:    nodeID,
			BlockHash: change.GetBlockHash(),
			Result:    "pin_received",
		})
		var err error
		if change.GetPinned() {
			err = pins.Add(change.GetBlockHash(), time.Duration(change.GetPinTtlS())*time.Second)
		} else {
			err = pins.Remove(change.GetBlockHash())
		}
		if err != nil {
			log.Warn("pin change apply failed", telemetry.Fields{
				NodeID:    nodeID,
				BlockHash: change.GetBlockHash(),
				Result:    "pin_apply_failed",
				Reason:    err.Error(),
			})
		}
	})
}

// runPinSweeper 周期执行 pin 表超期清扫（D254）：超期未释放的段 pin 在清扫时解除
// 并落盘，块回普通驱逐候选；无释放不打点，有释放按段 pin 释放打点输出。
func runPinSweeper(ctx context.Context, nodeID string, pins *pin.Table, log *telemetry.Logger) {
	ticker := time.NewTicker(pin.SweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			released := pins.Sweep()
			if len(released) == 0 {
				continue
			}
			log.Info("segment pin released", telemetry.Fields{
				NodeID: nodeID,
				Blocks: int64(len(released)),
				Reason: "pin_expired",
				Result: "segment_pin_released",
			})
		}
	}
}

// runStagingSweeper 周期释放 rkey 到期的 RDMA 暂存（D184）：无回执且无撤读时
// 按 rkey 有效期回收，是暂存三源释放的最后一源。
func runStagingSweeper(ctx context.Context, lru *cache.LRU, log *telemetry.Logger) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			released := lru.SweepStaging()
			if len(released) == 0 {
				continue
			}
			bytes, _, pct := lru.StagingStats()
			log.Info("rdma staging expired", telemetry.Fields{
				Result:       "staging_expired",
				Blocks:       int64(len(released)),
				StagingBytes: bytes,
				StagingPct:   pct,
			})
		}
	}
}

func readEngineSpec(path string) (spec.KVCacheSpec, error) {
	return spec.FileReader{Path: path}.ReadKVCacheSpec()
}
