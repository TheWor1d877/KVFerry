// mock 副本进程：引擎副本的拓扑替身，进程内两个 HTTP handler 分别承担健康
// 端点（D195）与上游应答面（D196）。进程不挂 connector，不解析请求体、不
// 发起决策查询、不读写块（D196）；副本配置只校验 YAML 可解析，KV 池容量与
// 路径开关不进 mock 运行行为（D198）。
package main

import (
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// listenAddr 是健康端点与应答面的统一监听地址（D195）。
const listenAddr = ":8080"

func main() {
	os.Exit(run(os.Args[1:]))
}

var (
	// errFlagParse 标识 flag 解析失败；FlagSet 已把错误与 usage 输出到 stderr，run 据此返回 2。
	errFlagParse = errors.New("flag parse failed")
	// errMissingConfig 是缺 --config 的固定文案，run 输出后返回 1。
	errMissingConfig = errors.New("--config is required")
)

func run(args []string) int {
	configPath, err := parseArgs(args)
	if err != nil {
		if errors.Is(err, errFlagParse) {
			return 2
		}
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := loadReplicaConfig(configPath); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	srv := &http.Server{
		Addr:              listenAddr,
		Handler:           newServeMux(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

// parseArgs 解析 --config；flag 错误交回调用方区分退出码。
func parseArgs(args []string) (string, error) {
	fs := flag.NewFlagSet("kvferry-mock-replica", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	configPath := fs.String("config", "", "副本配置文件路径")
	if err := fs.Parse(args); err != nil {
		return "", fmt.Errorf("%w: %w", errFlagParse, err)
	}
	if *configPath == "" {
		return "", errMissingConfig
	}
	return *configPath, nil
}

// loadReplicaConfig 读副本配置文件，只校验 YAML 可解析（D198），不解释配置
// 项语义；真副本替换 mock 副本时配置文件形态平移。
func loadReplicaConfig(path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read config: %w", err)
	}
	var parsed map[string]any
	if err := yaml.Unmarshal(raw, &parsed); err != nil {
		return fmt.Errorf("parse config: %w", err)
	}
	return nil
}

// newServeMux 装配两个 handler：GET /health 走健康端点（D195），其余路径与
// 方法（含非 GET 的 /health）走上游应答面（D196）。
func newServeMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", healthHandler)
	mux.HandleFunc("/", answerHandler)
	return mux
}

// healthHandler 承担健康端点（D195）：GET /health 返回 200，网关探针按
// probe.path 对该端点探测。
func healthHandler(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

// answerHandler 承担上游应答面（D196）：任意路径与方法返回 200，响应体为
// 固定 JSON 对象；请求携带 X-Request-Id 时响应头回显同值，未携带时不加。
func answerHandler(w http.ResponseWriter, r *http.Request) {
	if rid := r.Header.Get("X-Request-Id"); rid != "" {
		w.Header().Set("X-Request-Id", rid)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"mock": true}`))
}
