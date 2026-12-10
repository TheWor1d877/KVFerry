// kvferry-storagectl 是存储节点管理面的命令行（D276）：一次调用完成块列表、
// 单块释放、统计与逐块校验，结果以 JSON 输出到标准输出。
package main

import (
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const usageText = `用法: kvferry-storagectl <list|delete|stats|verify> [选项]
  list    --addr <地址> [--token <令牌>] [--ca <证书>] [--prefix <前缀>] [--after <游标>] [--limit <条数>]
  delete  --addr <地址> [--token <令牌>] [--ca <证书>] --block <块哈希>
  stats   --addr <地址> [--token <令牌>] [--ca <证书>]
  verify  --addr <地址> [--token <令牌>] [--ca <证书>] --block <块哈希>
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run 执行一个子命令，退出码 0 成功、1 远端或 HTTP 错误、2 参数错误（D276）。
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usageText)
		return 2
	}
	cmd := args[0]
	switch cmd {
	case "list":
		return runList(args[1:], stdout, stderr)
	case "delete":
		return runDelete(args[1:], stdout, stderr)
	case "stats":
		return runStats(args[1:], stdout, stderr)
	case "verify":
		return runVerify(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown subcommand %q\n", cmd)
		fmt.Fprint(stderr, usageText)
		return 2
	}
}

// commonFlags 建立每个子命令共用的 --addr、--token 与 --ca 参数。
func commonFlags(name string, stderr io.Writer) (*flag.FlagSet, *string, *string, *string) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "", "管理端点地址，形如 127.0.0.1:9102")
	token := fs.String("token", "", "Bearer 令牌，非空时附 Authorization 头")
	ca := fs.String("ca", "", "CA 证书文件，非空时用 HTTPS 并校验服务端证书")
	return fs, addr, token, ca
}

// runList 调 GET /admin/blocks（D276）。
func runList(args []string, stdout, stderr io.Writer) int {
	fs, addr, token, ca := commonFlags("list", stderr)
	prefix := fs.String("prefix", "", "块哈希前缀，按小写十六进制过滤")
	after := fs.String("after", "", "排他游标，从该哈希之后开始")
	limit := fs.Int("limit", 0, "返回条数，缺省 1000，上限 10000")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *addr == "" {
		fmt.Fprintln(stderr, "--addr is required")
		return 2
	}
	q := url.Values{}
	q.Set("prefix", *prefix)
	q.Set("after", *after)
	set := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "limit" {
			set = true
		}
	})
	if set {
		q.Set("limit", strconv.Itoa(*limit))
	}
	return request(http.MethodGet, *addr, *token, *ca, "/admin/blocks?"+q.Encode(), stdout, stderr)
}

// runDelete 调 DELETE /admin/blocks/{hash}（D276）。
func runDelete(args []string, stdout, stderr io.Writer) int {
	fs, addr, token, ca := commonFlags("delete", stderr)
	block := fs.String("block", "", "要释放的块哈希")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *addr == "" {
		fmt.Fprintln(stderr, "--addr is required")
		return 2
	}
	if *block == "" {
		fmt.Fprintln(stderr, "--block is required")
		return 2
	}
	return request(http.MethodDelete, *addr, *token, *ca, "/admin/blocks/"+url.PathEscape(*block), stdout, stderr)
}

// runStats 调 GET /admin/stats（D276）。
func runStats(args []string, stdout, stderr io.Writer) int {
	fs, addr, token, ca := commonFlags("stats", stderr)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *addr == "" {
		fmt.Fprintln(stderr, "--addr is required")
		return 2
	}
	return request(http.MethodGet, *addr, *token, *ca, "/admin/stats", stdout, stderr)
}

// runVerify 调 GET /admin/verify（D276）。
func runVerify(args []string, stdout, stderr io.Writer) int {
	fs, addr, token, ca := commonFlags("verify", stderr)
	block := fs.String("block", "", "要校验的块哈希")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *addr == "" {
		fmt.Fprintln(stderr, "--addr is required")
		return 2
	}
	if *block == "" {
		fmt.Fprintln(stderr, "--block is required")
		return 2
	}
	q := url.Values{}
	q.Set("block_hash", *block)
	return request(http.MethodGet, *addr, *token, *ca, "/admin/verify?"+q.Encode(), stdout, stderr)
}

// request 发出管理请求并把成功响应体写到 stdout（D276）；非 2xx 与传输错误返回 1。
// caFile 非空时用 HTTPS 并校验服务端证书（D283）。
func request(method, addr, token, caFile, path string, stdout, stderr io.Writer) int {
	client, scheme, err := adminClient(caFile)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	req, err := http.NewRequest(method, scheme+addr+path, nil)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		fmt.Fprintf(stderr, "http %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		fmt.Fprintln(stderr)
		return 1
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if _, err := stdout.Write(body); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if len(body) == 0 || body[len(body)-1] != '\n' {
		fmt.Fprintln(stdout)
	}
	return 0
}

// adminClient 按 --ca 构造管理面 HTTP 客户端（D283）：未配置时走明文，配置后
// 用 CA 校验服务端证书并切到 HTTPS。
func adminClient(caFile string) (*http.Client, string, error) {
	if caFile == "" {
		return &http.Client{Timeout: 10 * time.Second}, "http://", nil
	}
	raw, err := os.ReadFile(caFile)
	if err != nil {
		return nil, "", fmt.Errorf("read ca file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(raw) {
		return nil, "", fmt.Errorf("ca file contains no certificates: %s", caFile)
	}
	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
		},
	}
	return client, "https://", nil
}
