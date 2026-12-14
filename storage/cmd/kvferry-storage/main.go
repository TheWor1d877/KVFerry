package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	grpc_health_v1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"

	"github.com/TheWor1d877/KVFerry/storage/api"
	"github.com/TheWor1d877/KVFerry/storage/internal/audit"
	"github.com/TheWor1d877/KVFerry/storage/internal/block"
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

// envStorageDecisionToken 是存储上报决策服务的 Bearer token 环境变量（D316），
// 由 Secret 注入，不进 ConfigMap。
const envStorageDecisionToken = "KVFERRY_STORAGE_DECISION_TOKEN"

// defaultAdminListen 是管理端点缺省监听地址（D316）：只绑回环，端口 9102。
const defaultAdminListen = "127.0.0.1:9102"

// version 由构建期 -ldflags "-X main.version=<tag>" 注入（docs/RELEASE.md），缺省 dev。
var version = "dev"

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	fs := flag.NewFlagSet("kvferry-storage", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var configPath, specPath, adminListen, metricsListen string
	var overrides []string
	fs.StringVar(&configPath, "config", "", "YAML 配置文件路径")
	fs.StringVar(&specPath, "spec-file", "", "引擎 KVCacheSpec JSON 文件路径")
	fs.Func("set", "覆盖单项配置，形如 key=value，可重复", func(value string) error {
		overrides = append(overrides, value)
		return nil
	})
	fs.StringVar(&adminListen, "admin-listen", defaultAdminListen, "管理端点监听地址，主机部分必须是回环地址（缺省 127.0.0.1:9102；空 = 不启用）")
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
	if adminListen != "" {
		if err := validateAdminListen(adminListen); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}

	cfg, entries, err := config.Load(configPath, overrides)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	log := telemetry.New()

	verifier := server.NewTokenVerifier(cfg.AuthTokens)
	decisionToken := strings.TrimSpace(os.Getenv(envStorageDecisionToken))
	if decisionToken == "" {
		fmt.Fprintln(os.Stderr, envStorageDecisionToken+" is required")
		return 1
	}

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
		DeviceName:      cfg.RDMADevice,
		PortNum:         cfg.RDMAPortNum,
		GIDIndex:        cfg.RDMAGIDIndex,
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
	// spec 四项来源条目：KVCacheSpec 经 --spec-file 注入，与配置键条目同形态
	// 进 /admin/config 与启动打点，来源层记文件层。
	entries = append(entries,
		config.Entry{Key: "spec.block_bytes", Value: nodeSpec.BlockBytes, Layer: config.LayerFile, Source: specPath},
		config.Entry{Key: "spec.kv_precision", Value: nodeSpec.KVPrecision, Layer: config.LayerFile, Source: specPath},
		config.Entry{Key: "spec.bytes_per_token", Value: nodeSpec.BytesPerToken, Layer: config.LayerFile, Source: specPath},
		config.Entry{Key: "spec.alignment_pad", Value: nodeSpec.AlignmentPad, Layer: config.LayerFile, Source: specPath},
	)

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
		grpc.WithUnaryInterceptor(bearerClientInterceptor(decisionToken)),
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
	blockTTL := time.Duration(cfg.BlockTTLS) * time.Second
	ttlInterval := blockTTLSweepInterval(blockTTL)
	store, _, err = startup.Open(cfg.DataDir, cfg.NodeID, nodeSpec, cfg.CapacityBytes, startup.Options{
		Emit:         emit,
		Log:          log,
		Pins:         pins,
		WatermarkPct: cfg.NVMEWatermarkPct,
		Metrics:      metrics,
		BlockTTL:     blockTTL,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer store.Close()

	// 块 TTL 扫描（D278）：block_ttl_s 大于 0 时起周期执行体，周期取 ttl/4 与 60s
	// 较小值且不小于 1s；ctx 取消退出，ttl 为 0 不起执行体。
	if ttlInterval > 0 {
		ttlCtx, cancelTTL := context.WithCancel(context.Background())
		defer cancelTTL()
		go runBlockTTLSweeper(ttlCtx, store, log, ttlInterval)
	}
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

	// 远端块服务客户端（D281）：本地角色用 remote_entry，远端角色用 members 建环；
	// 两者均为空时不启用，行为与单机一致（D42）。
	// mTLS 优先用 tls_client_cert_file/tls_client_key_file 的独立客户端证书；
	// 未配置时回退服务端证书，装配期校验 ClientAuth EKU（D283），证书用途不符
	// 直接退出，不留到握手期才发现。没有远端节点且未配独立客户端证书时不装载
	// 客户端 TLS，避免只做入站 mTLS 的部署被客户端 EKU 校验拦住。
	var clientTLS *tls.Config
	if len(cfg.RemoteEntry) > 0 || len(cfg.Members) > 0 || cfg.TLSClientCertFile != "" {
		clientCertFile, clientKeyFile := cfg.TLSClientCertFile, cfg.TLSClientKeyFile
		if clientCertFile == "" {
			clientCertFile, clientKeyFile = cfg.TLSCertFile, cfg.TLSKeyFile
		}
		clientTLS, err = server.ClientTLSConfig(clientCertFile, clientKeyFile, cfg.TLSCAFile)
		if err != nil {
			fmt.Fprintln(os.Stderr, fmt.Errorf("load storage client tls: %w", err))
			return 1
		}
	}
	// 远端块服务客户端按角色装配（D281）：本地角色只建入口客户端，不建环；
	// 远端角色用 members 建环并保留副本数与最少确认数。
	var remoteClient *remote.Client
	switch cfg.Role {
	case config.RoleLocal:
		remoteClient = remote.New(remote.Options{
			NodeID:          cfg.NodeID,
			Entries:         cfg.RemoteEntry,
			NodeSpec:        nodeSpec,
			Emit:            emit,
			DataDir:         cfg.DataDir,
			TLS:             clientTLS,
			Token:           cfg.RemoteToken,
			Log:             log,
			MaxMessageBytes: server.MaxRecvMsgSize(int64(cfg.RPCMaxMessageMB)),
		})
	case config.RoleRemote:
		remoteClient = remote.New(remote.Options{
			NodeID:            cfg.NodeID,
			Members:           cfg.Members,
			NodeSpec:          nodeSpec,
			Emit:              emit,
			ReplicationFactor: cfg.ReplicationFactor,
			MinAck:            cfg.MinAck,
			DataDir:           cfg.DataDir,
			TLS:               clientTLS,
			Token:             cfg.RemoteToken,
			Log:               log,
			MaxMessageBytes:   server.MaxRecvMsgSize(int64(cfg.RPCMaxMessageMB)),
		})
	}
	if remoteClient != nil {
		defer remoteClient.Close()
	}
	roleFields := telemetry.Fields{NodeID: cfg.NodeID, Role: cfg.Role, Result: "ready"}
	if cfg.Role == config.RoleLocal {
		roleFields.EntryCount = len(cfg.RemoteEntry)
	} else {
		roleFields.NodesCount = len(cfg.Members)
		roleFields.ReplicationFactor = cfg.ReplicationFactor
		roleFields.MinAck = cfg.MinAck
	}
	log.Info("storage role configured", roleFields)

	// 环成员快照与异步迁移（D282）：仅远端角色读 data_dir/remote-ring.json，
	// 与当前成员和复制因子比对。无快照写入当前快照并视为无变化；有变化时起 goroutine
	// 按旧环与新环迁移本地块，全部块落定（无 retained 与 failed）后才落新快照，
	// 中断或部分失败时保留旧快照，下次启动重新比对并重试迁移。本地角色不建环不迁移。
	var migrationStats *migrationTracker
	if cfg.Role == config.RoleRemote && remoteClient != nil {
		snapshotPath := remote.MembershipPath(cfg.DataDir)
		prev, prevOK := remote.LoadMembership(snapshotPath, log)
		current := remote.Membership{
			Members:           append([]string(nil), cfg.Members...),
			ReplicationFactor: cfg.ReplicationFactor,
		}
		switch {
		case !prevOK:
			if err := remote.SaveMembership(snapshotPath, current, log); err != nil {
				log.Warn("remote membership snapshot failed", telemetry.Fields{
					Result: "failed",
					Reason: err.Error(),
				})
			}
		case remote.Changed(prev, prevOK, current):
			log.Info("remote membership changed", telemetry.Fields{
				NodeID:            cfg.NodeID,
				OldMembers:        strings.Join(prev.Members, ","),
				Members:           strings.Join(current.Members, ","),
				ReplicationFactor: current.ReplicationFactor,
				Result:            "changed",
			})
			migrationStats = &migrationTracker{}
			migrateCtx, cancelMigrate := context.WithCancel(context.Background())
			defer cancelMigrate()
			prevRing := remote.NewRing(prev.Members, log)
			newRing := remote.NewRing(current.Members, log)
			go func() {
				stats := remote.Migrate(migrateCtx, remote.MigrateOptions{
					NodeID:                cfg.NodeID,
					PrevRing:              prevRing,
					NewRing:               newRing,
					ReplicationFactor:     current.ReplicationFactor,
					PrevReplicationFactor: prev.ReplicationFactor,
					Blocks:                store.RegisteredHashes,
					GetLocal: func(blockHash string) ([]byte, bool) {
						data, _, err := store.Get(blockHash)
						return data, err == nil
					},
					Drop: func(blockHash string) {
						store.DropBlock(blockHash, segment.ReasonRebalance)
					},
					Put: remoteClient.PutBlock,
					Log: log,
				})
				migrationStats.set(stats)
				metrics.AddMigration("pushed", stats.Pushed)
				metrics.AddMigration("retained", stats.Retained)
				metrics.AddMigration("failed", stats.Failed)
				metrics.AddMigration("skipped", stats.Skipped)
				// 有块保留或本地读失败时不落新快照，下次启动按旧快照重新比对重试（D282）。
				if stats.Retained > 0 || stats.Failed > 0 {
					log.Warn("remote membership snapshot deferred", telemetry.Fields{
						Result: "deferred",
						Count:  stats.Retained + stats.Failed,
						Reason: "migration incomplete",
					})
					return
				}
				if err := remote.SaveMembership(snapshotPath, current, log); err != nil {
					log.Warn("remote membership snapshot failed", telemetry.Fields{
						Result: "failed",
						Reason: err.Error(),
					})
				}
			}()
		}
	}

	// 事件流客户端（D41、D47、D315）：断线续传与重连补传，决策不可达时循环
	// 重试不阻塞服务（D51）；流式调用与一元调用同源携带决策 RPC token。
	stream := event.NewStream(cfg.NodeID, buf, reporterClient, log, event.StreamOptions{Token: decisionToken})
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

	// 下沉触发编排（D50、D76）：触发源为保留决策指定的下沉块。决策侧保留决策输出
	// 沉远层时，块哈希经 BlockStore 下沉端点到达本编排：读同主机块字节按环推远端，
	// 下沉成功后同主机段按普通驱逐流程回收（D50），并同步清读缓存（D293）。
	// pin 变更仅走 pin 语义（R25），不触发下沉。
	sink := &sinkRunner{
		getBlock: func(blockHash string) ([]byte, bool) {
			data, _, err := store.Get(blockHash)
			return data, err == nil
		},
		sink: storageSink(cfg.Role, remoteClient),
		drop: func(blockHash string) {
			store.DropBlock(blockHash, reasonSinkDemoted)
			lru.Remove(blockHash)
		},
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
	// 数据通道鉴权（D316）：auth_required 开启时连接首个帧必须是鉴权帧。
	chanSrv.SetAuth(cfg.AuthRequired, verifier)
	defer chanSrv.Close()
	// rdma 路径把被动方地址交换入口注入数据通道（D184）：连接首 4 字节命中
	// 交换魔数时由 ServeExchange 接替 88 字节帧读取。
	if path == transfer.PathRDMA {
		if rdmaCh, ok := channel.(*transfer.RDMAChannel); ok {
			chanSrv.SetExchange(rdmaCh.ServeExchange)
		}
	}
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

	// 管理端点装配（D276、D316）：-admin-listen 缺省 127.0.0.1:9102，起 HTTP
	// 服务提供块列表、单块释放、统计、逐块校验与复位；端点始终要求 Bearer
	// token，且监听地址按回环校验。
	if adminListen != "" {
		adminLis, err := net.Listen("tcp", adminListen)
		if err != nil {
			fmt.Fprintln(os.Stderr, fmt.Errorf("listen admin %s: %w", adminListen, err))
			return 1
		}
		go func() {
			migration := adminOptions{
				verifier:          verifier,
				configEntries:     entries,
				role:              cfg.Role,
				members:           cfg.Members,
				replicationFactor: cfg.ReplicationFactor,
				minAck:            cfg.MinAck,
				remoteEntryCount:  len(cfg.RemoteEntry),
				sink:              sink.Sink,
				cache:             lru,
			}
			if migrationStats != nil {
				migration.migration = migrationStats.snapshot
			}
			handler := adminMuxWithOptions(store, cfg.NodeID, log, migration)
			var serveErr error
			if cfg.TLSCertFile != "" {
				serveErr = http.ServeTLS(adminLis, handler, cfg.TLSCertFile, cfg.TLSKeyFile)
			} else {
				serveErr = http.Serve(adminLis, handler)
			}
			if serveErr != nil {
				log.Warn("admin serve stopped", telemetry.Fields{
					Result: "failed",
					Reason: serveErr.Error(),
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
	// 装配配置打点（D252、D253、D254）：config 记全部配置键 resolved 值紧凑描述
	// （含 spec-file 四项与写方向 p25 装载读数 write_p25_gib_s、派生扫描周期
	// ttl_s 与 interval_s），Secret 类值已在条目构造处脱敏，装载失败已报错退出，
	// 不进服务状态。
	configDesc := config.Compact(entries) + fmt.Sprintf(" write_p25_gib_s=%g ttl_s=%d interval_s=%d",
		writeP25, cfg.BlockTTLS, int64(ttlInterval/time.Second))
	log.Info("storage config loaded", telemetry.Fields{
		NodeID: cfg.NodeID,
		Config: configDesc,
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

	// gRPC 服务端（D283）：配置证书时用 mTLS 并要求客户端证书，三项全空保持明文；
	// auth_required=true 时拦截器校验 Bearer token。
	tlsOption, err := server.ServerTLSOption(cfg.TLSCertFile, cfg.TLSKeyFile, cfg.TLSCAFile)
	if err != nil {
		fmt.Fprintln(os.Stderr, fmt.Errorf("load storage server tls: %w", err))
		return 1
	}
	gsrv := grpc.NewServer(
		grpc.MaxRecvMsgSize(server.MaxRecvMsgSize(int64(cfg.RPCMaxMessageMB))),
		grpc.UnaryInterceptor(server.UnaryAuthInterceptorWithLog(cfg.AuthRequired, verifier, cfg.NodeID, log)),
		grpc.StreamInterceptor(server.StreamAuthInterceptorWithLog(cfg.AuthRequired, verifier, cfg.NodeID, log)),
		tlsOption,
	)
	var localRemote, entryRemote *remote.Client
	if cfg.Role == config.RoleLocal {
		localRemote = remoteClient
	} else {
		entryRemote = remoteClient
	}
	api.RegisterBlockStoreServer(gsrv, server.New(server.Deps{
		NodeID:          cfg.NodeID,
		Store:           store,
		Cache:           lru,
		NodeSpec:        nodeSpec,
		MaxMessageBytes: int64(cfg.RPCMaxMessageMB) << 20,
		Ready:           ready.Load,
		Emit:            emit,
		Pins:            pins,
		Remote:          localRemote,
		Entry:           entryRemote,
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

// validateAdminListen 校验管理端点只绑回环地址（D316）：主机部分必须显式写出
// 且为 loopback，不接受空主机（会绑全部网卡）或非回环地址。
func validateAdminListen(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("admin-listen %q: %w", addr, err)
	}
	if host == "localhost" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("admin-listen %q must bind a loopback address", addr)
	}
	return nil
}

// bearerClientInterceptor 给发往决策服务的 gRPC 请求附加 authorization metadata
// （D316）。
func bearerClientInterceptor(token string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
		return invoker(ctx, method, req, reply, conn, opts...)
	}
}

// blockTTLSweepInterval 返回块 TTL 扫描周期（D278）：取 ttl/4 与 60s 的较小值，
// 且不小于 1s；ttl 非正时返回 0，表示不起扫描执行体。
func blockTTLSweepInterval(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		return 0
	}
	interval := ttl / 4
	if interval > 60*time.Second {
		interval = 60 * time.Second
	}
	if interval < time.Second {
		interval = time.Second
	}
	return interval
}

// runBlockTTLSweeper 周期调用段层 TTL 扫描（D278）：ctx 取消即退出，
// 到期块由段层逐个按 ttl_expired 释放。
func runBlockTTLSweeper(ctx context.Context, store *segment.Store, log *telemetry.Logger, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			store.SweepExpired(time.Now())
		}
	}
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

// migrationTracker 保存最近一次环成员变化迁移的统计快照（D282），供 /admin/stats
// 的 migration 分组读取。
type migrationTracker struct {
	mu   sync.Mutex
	stat remote.MigrationStats
}

func (t *migrationTracker) set(s remote.MigrationStats) {
	t.mu.Lock()
	t.stat = s
	t.mu.Unlock()
}

func (t *migrationTracker) snapshot() adminMigrationCounters {
	t.mu.Lock()
	defer t.mu.Unlock()
	return adminMigrationCounters{
		Pushed:   t.stat.Pushed,
		Retained: t.stat.Retained,
		Failed:   t.stat.Failed,
		Skipped:  t.stat.Skipped,
	}
}

// sinkRunner 是下沉触发编排（D50、D76）：触发源为保留决策指定的下沉块。读同主机块
// 字节按环推远端，下沉成功后同主机段按普通驱逐流程回收（D50）；远端写失败回退落同主机
// 由远端客户端处理（D51），该结果不回收同主机段。pin 变更仅走 pin 语义（R25），
// 不进本编排。
type sinkRunner struct {
	getBlock func(blockHash string) ([]byte, bool)
	sink     func(ctx context.Context, blockHash string, data []byte) (int, error)
	drop     func(blockHash string)
}

// storageSink 按角色给出下沉入口（D281）：只有本地角色经入口 StoreBlock 下沉，
// 远端角色不接线，避免远端驱逐或水位路径回调入口。
func storageSink(role string, c *remote.Client) func(context.Context, string, []byte) (int, error) {
	if role != config.RoleLocal || c == nil {
		return nil
	}
	return c.StoreEntry
}

// Sink 处理一次保留决策指定的下沉（D76）：sink 未接线（非本地角色或未配置入口）
// 或本地无该块时直接返回；入口回成功后才回收同主机段。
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
	if _, err := r.sink(ctx, blockHash, data); err != nil {
		return
	}
	r.drop(blockHash)
}

// newPinConsumer 建立心跳响应 pin 变更消费者（R25、R34）：pin 变更只认三段键（D312），
// 键缺失或格式非法按无效变更记日志跳过，不以裸哈希兜底；变更仅走 pin 语义本身——
// 写进 pin 表并落盘，不触发下沉。
func newPinConsumer(nodeID string, pins *pin.Table, log *telemetry.Logger) server.PinConsumer {
	return server.PinConsumerFunc(func(change *api.PinChange) {
		key, err := block.KeyFromProto(change.GetBlockKey())
		if err != nil {
			log.Warn("pin change rejected", telemetry.Fields{
				NodeID: nodeID,
				Result: "pin_key_invalid",
				Reason: err.Error(),
			})
			return
		}
		canonical := key.Canonical()
		log.Info("pin change received", telemetry.Fields{
			NodeID:    nodeID,
			BlockHash: canonical,
			PinnedSet: true,
			Pinned:    change.GetPinned(),
			Result:    "pin_received",
		})
		if change.GetPinned() {
			err = pins.Add(canonical, time.Duration(change.GetPinTtlS())*time.Second)
		} else {
			err = pins.Remove(canonical)
		}
		if err != nil {
			log.Warn("pin change apply failed", telemetry.Fields{
				NodeID:    nodeID,
				BlockHash: canonical,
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
