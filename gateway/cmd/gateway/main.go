package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"

	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/TheWor1d877/KVFerry/internal/auth"
	"github.com/TheWor1d877/KVFerry/internal/config"
	"github.com/TheWor1d877/KVFerry/internal/drill"
	"github.com/TheWor1d877/KVFerry/internal/health"
	"github.com/TheWor1d877/KVFerry/internal/probe"
	"github.com/TheWor1d877/KVFerry/internal/proxy"
	"github.com/TheWor1d877/KVFerry/internal/telemetry"
)

// version 由构建期 -ldflags "-X main.version=<tag>" 注入（docs/RELEASE.md），缺省 dev。
var version = "dev"

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	cfg, entries, err := loadConfig(args)
	if err != nil {
		if errors.Is(err, errFlagParse) {
			return 2
		}
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	// 入口 token 与引擎 key 从 Secret 挂载文件读取，缺失或为空按配置错误在
	// 监听之前退出（D314）。
	token, err := auth.LoadTokenFile(cfg.AuthTokenFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "auth.token_file: %v\n", err)
		return 1
	}
	engineAPIKey, err := auth.LoadTokenFile(cfg.EngineAPIKeyFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "engine.api_key_file: %v\n", err)
		return 1
	}

	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	// 监听地址单一来源在 config.Load 的代码缺省（:9000），文件与 --set 可覆盖；
	// 此处不再兜底二次缺省。
	addr := cfg.Listen

	slog.Info("gateway started",
		"component", "gateway",
		"listen", addr,
		"upstreams", cfg.Upstreams,
		"config", config.Compact(entries),
		"version", version,
	)

	events := drill.NewBuffer(1024)

	// 落盘写入器挂到 drill 事件出口，事件同步追加写文件，重启后历史事件保留（D16、R12）。
	sink, err := drill.OpenSink(cfg.DrillEventsPath)
	if err != nil {
		slog.Error("gateway stopped",
			"component", "gateway",
			"error", err.Error(),
		)
		return 1
	}
	defer func() { _ = sink.Close() }()
	events.Attach(sink)

	metrics := telemetry.NewMetrics(len(cfg.Upstreams))
	probes := probe.NewManager(cfg, probeCallbacks(metrics, events))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go probes.Start(ctx)

	srv := &http.Server{Addr: addr, Handler: newMux(token, engineAPIKey, cfg, entries, probes, events, metrics)}
	if err := srv.ListenAndServe(); err != nil {
		slog.Error("gateway stopped",
			"component", "gateway",
			"error", err.Error(),
		)
		return 1
	}
	return 0
}

var (
	// errFlagParse 标识 flag 解析失败；FlagSet 已把错误与 usage 输出到 stderr，run 据此返回 2。
	errFlagParse = errors.New("flag parse failed")
	// errMissingConfig 是缺 --config 的固定文案，run 输出后返回 1。
	errMissingConfig = errors.New("--config is required")
)

// loadConfig 解析命令行参数并加载 YAML 配置，返回生效配置与来源条目，是 run
// 在监听之前唯一执行的阶段（D16）。
func loadConfig(args []string) (config.Config, []config.Entry, error) {
	configPath, overrides, err := parseArgs(args)
	if err != nil {
		return config.Config{}, nil, err
	}
	return config.Load(configPath, overrides)
}

// probeCallbacks 把探针摘除与恢复同时记进演练事件与指标（D20、D21）。
func probeCallbacks(metrics *telemetry.Metrics, events *drill.Buffer) probe.Callbacks {
	return probe.Callbacks{
		OnRemove: func(node string) {
			metrics.Remove(node)
			events.Record(drill.Event{TsMs: time.Now().UnixMilli(), Node: node, Action: drill.ActionRemove})
		},
		OnRecover: func(node string) {
			metrics.Recover(node)
			events.Record(drill.Event{TsMs: time.Now().UnixMilli(), Node: node, Action: drill.ActionRecover})
		},
	}
}

// newMux 装配网关路由：/health 与 /metrics 豁免鉴权，/drill-events、
// /admin/config 与代理入口统一校验入口 Bearer token（D314）。
func newMux(token, engineAPIKey string, cfg config.Config, entries []config.Entry, probes *probe.Manager, events *drill.Buffer, metrics *telemetry.Metrics) http.Handler {
	protect := func(next http.Handler) http.Handler { return auth.Bearer(token, next) }
	mux := http.NewServeMux()
	mux.Handle("/health", health.Handler())
	mux.Handle("/metrics", metrics.Handler())
	mux.Handle("/drill-events", protect(drill.Handler(events)))
	mux.Handle("/admin/config", protect(configEntriesHandler(entries)))
	mux.Handle("/", protect(proxy.New(cfg, engineAPIKey, probes, events, metrics)))
	return mux
}

// configEntriesHandler 服务 GET /admin/config：返回每个配置键的生效值、来源层
// 与来源文件。入口鉴权由 main 的 Bearer 中间件统一完成（D314）。
func configEntriesHandler(entries []config.Entry) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"entries": entries})
	})
}

// parseArgs 解析 --config 与可重复的 --set；flag 错误交回调用方区分退出码（D16）。
func parseArgs(args []string) (string, []string, error) {
	var configPath string
	var overrides []string

	fs := flag.NewFlagSet("gateway", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.StringVar(&configPath, "config", "", "YAML 配置文件路径")
	fs.Func("set", "覆盖单项配置，形如 key=value，可重复", func(value string) error {
		overrides = append(overrides, value)
		return nil
	})
	if err := fs.Parse(args); err != nil {
		return "", nil, fmt.Errorf("%w: %w", errFlagParse, err)
	}
	if configPath == "" {
		return "", nil, errMissingConfig
	}
	return configPath, overrides, nil
}
