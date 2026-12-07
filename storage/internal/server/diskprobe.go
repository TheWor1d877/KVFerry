package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	grpc_health_v1 "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// 盘探测方式取值（D190）：stat 只检查数据目录与探测文件可达，read 在 stat 之上
// 加探测文件写读回读。
const (
	ProbeModeStat = "stat"
	ProbeModeRead = "read"
)

// probeFileName 是数据目录内的探测文件名，与段数据大文件、清单快照、pin 清单与
// seq 高水位文件不重名；读写探测只动该文件，不触碰业务数据文件。
const probeFileName = ".diskprobe"

// probePayload 是读写探测写入探测文件的定长内容，读回一致才算探测成功。
var probePayload = [8]byte{'k', 'v', 'f', 'e', 'r', 'r', 'y', '1'}

// servingSetter 是健康状态联动入口（D190），由 grpc.health.v1 健康服务实现。
type servingSetter interface {
	SetServingStatus(service string, status grpc_health_v1.HealthCheckResponse_ServingStatus)
}

// DiskProbeConfig 是盘探测四项参数（D190），由 main 从 D42 配置键映射注入。
type DiskProbeConfig struct {
	// Mode 是探测方式，取 stat 或 read（D190）。
	Mode string
	// Interval 是探测周期。
	Interval time.Duration
	// FailThreshold 是连续失败翻转 NOT_SERVING 的次数（D190）。
	FailThreshold int
	// SuccessThreshold 是连续成功恢复 SERVING 的次数（D190）。
	SuccessThreshold int
}

// DiskProbe 周期探测数据目录可读写并联动健康状态翻转（D190）：连续失败达
// FailThreshold 时翻转 NOT_SERVING，连续成功达 SuccessThreshold 时恢复 SERVING。
// 状态初值与装配口径一致：装配完成即 SERVING（D46）。
// nil 接收面的 metrics 与 setter 免判空：未装配指标时计数跳过，未联动时翻转
// 只记日志。
type DiskProbe struct {
	nodeID  string
	dataDir string
	cfg     DiskProbeConfig
	setter  servingSetter
	metrics *telemetry.StorageMetrics
	log     *telemetry.Logger
	// probe 是单次探测动作，缺省 probeOnce；测试注入替代探测动作。
	probe   func() error
	serving atomic.Bool
	failCnt int
	okCnt   int
}

// NewDiskProbe 建立盘探测循环（D190）：初始状态 SERVING，与健康服务装配初值
// 一致；setter 未注入时状态翻转只记日志不联动。
func NewDiskProbe(nodeID, dataDir string, cfg DiskProbeConfig, setter servingSetter, metrics *telemetry.StorageMetrics, log *telemetry.Logger) *DiskProbe {
	if log == nil {
		log = telemetry.New()
	}
	p := &DiskProbe{
		nodeID:  nodeID,
		dataDir: dataDir,
		cfg:     cfg,
		setter:  setter,
		metrics: metrics,
		log:     log,
	}
	p.probe = p.probeOnce
	p.serving.Store(true)
	return p
}

// attach 把健康状态联动入口接到健康服务实例（D190）。
func (p *DiskProbe) attach(s servingSetter) {
	if p != nil {
		p.setter = s
	}
}

// Serving 返回探测循环持有的当前健康判定。
func (p *DiskProbe) Serving() bool {
	if p == nil {
		return true
	}
	return p.serving.Load()
}

// Run 周期执行盘探测（D190）：按 Interval 周期探测一次并推进状态翻转，ctx 取消
// 即退出。
func (p *DiskProbe) Run(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.probeStep(p.probe())
		}
	}
}

// probeStep 执行一次探测结论推进并按结果更新连续计数与状态（D190）：失败累计
// 连续失败数并清零连续成功数，达 FailThreshold 且当前 SERVING 时翻转 NOT_SERVING；
// 成功累计连续成功数并清零连续失败数，达 SuccessThreshold 且当前 NOT_SERVING 时
// 恢复 SERVING。翻转与恢复只在状态变化时打点，联动 SetServingStatus。
func (p *DiskProbe) probeStep(err error) {
	if err != nil {
		p.failCnt++
		p.okCnt = 0
		p.metrics.IncProbe("failed")
		if p.serving.Load() && p.failCnt >= p.cfg.FailThreshold {
			p.serving.Store(false)
			if p.setter != nil {
				p.setter.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
			}
			p.log.Warn("disk probe serving flipped", telemetry.Fields{
				NodeID:    p.nodeID,
				StateFrom: "serving",
				StateTo:   "not_serving",
				Reason:    err.Error(),
				Result:    "flip_not_serving",
			})
		}
		return
	}
	p.okCnt++
	p.failCnt = 0
	p.metrics.IncProbe("ok")
	if !p.serving.Load() && p.okCnt >= p.cfg.SuccessThreshold {
		p.serving.Store(true)
		if p.setter != nil {
			p.setter.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
		}
		p.log.Info("disk probe serving restored", telemetry.Fields{
			NodeID:    p.nodeID,
			StateFrom: "not_serving",
			StateTo:   "serving",
			Result:    "restored_serving",
		})
	}
}

// probeOnce 执行一次数据目录探测（D190）：stat 方式检查数据目录与探测文件可达；
// read 方式在可达检查之上打开探测文件写入定长内容并读回校验，读写任一失败即
// 探测失败。探测文件缺失时创建，不算失败。
func (p *DiskProbe) probeOnce() error {
	if _, err := os.Stat(p.dataDir); err != nil {
		return fmt.Errorf("stat data dir: %w", err)
	}
	path := filepath.Join(p.dataDir, probeFileName)
	if p.cfg.Mode == ProbeModeStat {
		if _, err := os.Stat(path); err != nil {
			return fmt.Errorf("stat probe file: %w", err)
		}
		return nil
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return fmt.Errorf("open probe file: %w", err)
	}
	defer f.Close()
	if _, err = f.WriteAt(probePayload[:], 0); err != nil {
		return fmt.Errorf("write probe file: %w", err)
	}
	buf := make([]byte, len(probePayload))
	if _, err = f.ReadAt(buf, 0); err != nil {
		return fmt.Errorf("read probe file: %w", err)
	}
	if !bytes.Equal(buf, probePayload[:]) {
		return errors.New("probe file content mismatch")
	}
	return nil
}
