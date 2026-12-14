// kvferry-storagectl 是存储节点管理面的命令行（D276）：一次调用完成块列表、
// 单块释放、统计与逐块校验，结果以 JSON 输出到标准输出。
package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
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

const usageText = `用法: kvferry-storagectl <list|get|put|copy|delete|sink|where|stats|verify|ring> [选项]
  块标识一律用三段键规范形态 layout-pp.dcp.tp-hash，例如 0123456789abcdef-0.0.0-<64 位哈希>。
  list    --addr <地址> [--token <令牌>] [--ca <证书>] [--prefix <三段键前缀>] [--after <三段键游标>] [--limit <条数>] [--layout-id <布局>] [--pp-rank <号>] [--dcp-rank <号>] [--tp-rank <号>]
  get     --addr <地址> [--token <令牌>] [--ca <证书>] --hash <三段键> --out <文件>
  put     --addr <地址> [--token <令牌>] [--ca <证书>] --hash <三段键> --file <文件>
  copy    --hash <三段键> --from <源地址> --to <目标地址> [--token <令牌>] [--ca <证书>]
  delete  --addr <地址> [--token <令牌>] [--ca <证书>] (--hash <三段键> ... | --block <三段键> ... | --hash-file <文件> | <三段键> ...)
  sink    --addr <地址> [--token <令牌>] [--ca <证书>] --hash <三段键> [--hash <三段键> ...]
  where   --hash <三段键> --addr <地址> [--addr <地址> ...] [--token <令牌>] [--ca <证书>]
  stats   --addr <地址> [--token <令牌>] [--ca <证书>]
  verify  --addr <地址> [--token <令牌>] [--ca <证书>] --block <三段键>
  ring    --addr <地址> [--token <令牌>] [--ca <证书>]
`

// stringList 是可重复参数，收集每次 --hash 或 --addr 的取值（M4）。
type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(v string) error {
	*s = append(*s, v)
	return nil
}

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
	case "get":
		return runGet(args[1:], stdout, stderr)
	case "put":
		return runPut(args[1:], stdout, stderr)
	case "copy":
		return runCopy(args[1:], stdout, stderr)
	case "delete":
		return runDelete(args[1:], stdout, stderr)
	case "sink":
		return runSink(args[1:], stdout, stderr)
	case "where":
		return runWhere(args[1:], stdout, stderr)
	case "stats":
		return runStats(args[1:], stdout, stderr)
	case "verify":
		return runVerify(args[1:], stdout, stderr)
	case "ring":
		return runRing(args[1:], stdout, stderr)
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

// runList 调 GET /admin/blocks（D276）；layout_id 与分片号非零才写入查询参数（D312）。
func runList(args []string, stdout, stderr io.Writer) int {
	fs, addr, token, ca := commonFlags("list", stderr)
	prefix := fs.String("prefix", "", "三段键前缀，按规范形态逐字符过滤")
	after := fs.String("after", "", "排他游标，从该三段键之后开始")
	limit := fs.Int("limit", 0, "返回条数，缺省 1000，上限 10000")
	layoutID := fs.String("layout-id", "", "布局标识，非空时按布局过滤")
	ppRank := fs.Uint("pp-rank", 0, "PP 分片号，非零时按该分片过滤")
	dcpRank := fs.Uint("dcp-rank", 0, "DCP 分片号，非零时按该分片过滤")
	tpRank := fs.Uint("tp-rank", 0, "TP 分片号，非零时按该分片过滤")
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
	if *layoutID != "" {
		q.Set("layout_id", *layoutID)
	}
	if *ppRank != 0 {
		q.Set("pp_rank", strconv.FormatUint(uint64(*ppRank), 10))
	}
	if *dcpRank != 0 {
		q.Set("dcp_rank", strconv.FormatUint(uint64(*dcpRank), 10))
	}
	if *tpRank != 0 {
		q.Set("tp_rank", strconv.FormatUint(uint64(*tpRank), 10))
	}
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

// runGet 调 GET /admin/blocks/{hash}/bytes 并把原始字节写到文件（M4）。
func runGet(args []string, stdout, stderr io.Writer) int {
	fs, addr, token, ca := commonFlags("get", stderr)
	hash := fs.String("hash", "", "要导出的块三段键规范形态 layout-pp.dcp.tp-hash")
	out := fs.String("out", "", "输出文件路径")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *addr == "" {
		fmt.Fprintln(stderr, "--addr is required")
		return 2
	}
	if *hash == "" {
		fmt.Fprintln(stderr, "--hash is required")
		return 2
	}
	if *out == "" {
		fmt.Fprintln(stderr, "--out is required")
		return 2
	}
	code, body, err := doRaw(http.MethodGet, *addr, *token, *ca, "/admin/blocks/"+url.PathEscape(*hash)+"/bytes", nil, "")
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if code < 200 || code >= 300 {
		fmt.Fprintf(stderr, "http %d: %s\n", code, strings.TrimSpace(string(body)))
		return 1
	}
	if err := os.WriteFile(*out, body, 0o644); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return writeJSONLine(stdout, stderr, map[string]any{"block_key": *hash, "bytes": len(body), "out": *out})
}

// runPut 读文件后调 PUT /admin/blocks/{hash}，请求体为原始块字节（M4）。
func runPut(args []string, stdout, stderr io.Writer) int {
	fs, addr, token, ca := commonFlags("put", stderr)
	hash := fs.String("hash", "", "要导入的块三段键规范形态 layout-pp.dcp.tp-hash")
	file := fs.String("file", "", "块字节文件路径")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *addr == "" {
		fmt.Fprintln(stderr, "--addr is required")
		return 2
	}
	if *hash == "" {
		fmt.Fprintln(stderr, "--hash is required")
		return 2
	}
	if *file == "" {
		fmt.Fprintln(stderr, "--file is required")
		return 2
	}
	data, err := os.ReadFile(*file)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return requestBody(http.MethodPut, *addr, *token, *ca, "/admin/blocks/"+url.PathEscape(*hash), data, "application/octet-stream", stdout, stderr)
}

// runCopy 从源管理面读取块字节后写到目标管理面（M4），等价 get 后 put。
func runCopy(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("copy", flag.ContinueOnError)
	fs.SetOutput(stderr)
	hash := fs.String("hash", "", "要复制的块三段键规范形态 layout-pp.dcp.tp-hash")
	from := fs.String("from", "", "源管理端点地址")
	to := fs.String("to", "", "目标管理端点地址")
	token := fs.String("token", "", "Bearer 令牌，非空时附 Authorization 头")
	ca := fs.String("ca", "", "CA 证书文件，非空时用 HTTPS 并校验服务端证书")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *hash == "" {
		fmt.Fprintln(stderr, "--hash is required")
		return 2
	}
	if *from == "" {
		fmt.Fprintln(stderr, "--from is required")
		return 2
	}
	if *to == "" {
		fmt.Fprintln(stderr, "--to is required")
		return 2
	}
	code, data, err := doRaw(http.MethodGet, *from, *token, *ca, "/admin/blocks/"+url.PathEscape(*hash)+"/bytes", nil, "")
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if code < 200 || code >= 300 {
		fmt.Fprintf(stderr, "http %d: %s\n", code, strings.TrimSpace(string(data)))
		return 1
	}
	return requestBody(http.MethodPut, *to, *token, *ca, "/admin/blocks/"+url.PathEscape(*hash), data, "application/octet-stream", stdout, stderr)
}

// runSink 对每个块调 POST /admin/sink?block_key=（M4）：服务端只读三段键参数（D312）。
func runSink(args []string, stdout, stderr io.Writer) int {
	fs, addr, token, ca := commonFlags("sink", stderr)
	var hashes stringList
	fs.Var(&hashes, "hash", "要下沉的块三段键规范形态 layout-pp.dcp.tp-hash，可重复")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *addr == "" {
		fmt.Fprintln(stderr, "--addr is required")
		return 2
	}
	if len(hashes) == 0 {
		fmt.Fprintln(stderr, "--hash is required")
		return 2
	}
	code := 0
	for _, hash := range hashes {
		q := url.Values{}
		q.Set("block_key", hash)
		if rc := request(http.MethodPost, *addr, *token, *ca, "/admin/sink?"+q.Encode(), stdout, stderr); rc != 0 {
			code = 1
		}
	}
	return code
}

// whereItem 是 where 子命令的单节点输出（M4、D312）：块标识只给三段键规范形态。
type whereItem struct {
	Addr     string `json:"addr"`
	Layer    string `json:"layer"`
	BlockKey string `json:"block_key"`
	Present  bool   `json:"present"`
	Status   string `json:"status"`
	Error    string `json:"error,omitempty"`
}

// runWhere 逐个查询管理面的角色与块校验状态，打印每层每节点是否存在（M4）。
func runWhere(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("where", flag.ContinueOnError)
	fs.SetOutput(stderr)
	hash := fs.String("hash", "", "要查询的块三段键规范形态 layout-pp.dcp.tp-hash")
	var addrs stringList
	fs.Var(&addrs, "addr", "管理端点地址，可重复")
	token := fs.String("token", "", "Bearer 令牌，非空时附 Authorization 头")
	ca := fs.String("ca", "", "CA 证书文件，非空时用 HTTPS 并校验服务端证书")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *hash == "" {
		fmt.Fprintln(stderr, "--hash is required")
		return 2
	}
	if len(addrs) == 0 {
		fmt.Fprintln(stderr, "--addr is required")
		return 2
	}
	code := 0
	for _, addr := range addrs {
		item := whereItem{Addr: addr, Layer: "unknown", BlockKey: *hash}
		status, body, err := doRaw(http.MethodGet, addr, *token, *ca, "/admin/ring", nil, "")
		if err != nil {
			item.Error = err.Error()
			code = 1
		} else if status < 200 || status >= 300 {
			item.Error = fmt.Sprintf("http %d: %s", status, strings.TrimSpace(string(body)))
			code = 1
		} else {
			var ring struct {
				Role string `json:"role"`
			}
			if err := json.Unmarshal(body, &ring); err != nil {
				item.Error = err.Error()
				code = 1
			} else if ring.Role != "" {
				item.Layer = ring.Role
			}
		}
		if item.Error == "" {
			q := url.Values{}
			q.Set("block_key", *hash)
			status, body, err = doRaw(http.MethodGet, addr, *token, *ca, "/admin/verify?"+q.Encode(), nil, "")
			if err != nil {
				item.Error = err.Error()
				code = 1
			} else if status < 200 || status >= 300 {
				item.Error = fmt.Sprintf("http %d: %s", status, strings.TrimSpace(string(body)))
				code = 1
			} else {
				var verify struct {
					Status string `json:"status"`
				}
				if err := json.Unmarshal(body, &verify); err != nil {
					item.Error = err.Error()
					code = 1
				} else {
					item.Status = verify.Status
					item.Present = verify.Status == "ok"
				}
			}
		}
		if err := json.NewEncoder(stdout).Encode(item); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
	}
	return code
}

// runRing 调 GET /admin/ring，输出角色与环参数（M4）。
func runRing(args []string, stdout, stderr io.Writer) int {
	fs, addr, token, ca := commonFlags("ring", stderr)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *addr == "" {
		fmt.Fprintln(stderr, "--addr is required")
		return 2
	}
	return request(http.MethodGet, *addr, *token, *ca, "/admin/ring", stdout, stderr)
}

// runDelete 调 DELETE /admin/blocks/{hash}（D276），支持多个哈希与哈希文件（M4）。
func runDelete(args []string, stdout, stderr io.Writer) int {
	fs, addr, token, ca := commonFlags("delete", stderr)
	var hashes, blocks stringList
	fs.Var(&hashes, "hash", "要释放的块三段键规范形态 layout-pp.dcp.tp-hash，可重复")
	fs.Var(&blocks, "block", "要释放的块三段键规范形态，兼容旧参数名，可重复")
	hashFile := fs.String("hash-file", "", "每行一个三段键规范形态的文件")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *addr == "" {
		fmt.Fprintln(stderr, "--addr is required")
		return 2
	}
	all := append(append([]string(nil), hashes...), blocks...)
	all = append(all, fs.Args()...)
	if *hashFile != "" {
		raw, err := os.ReadFile(*hashFile)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		for _, line := range strings.Split(string(raw), "\n") {
			if hash := strings.TrimSpace(line); hash != "" {
				all = append(all, hash)
			}
		}
	}
	if len(all) == 0 {
		fmt.Fprintln(stderr, "--hash is required")
		return 2
	}
	code := 0
	for _, hash := range all {
		if rc := request(http.MethodDelete, *addr, *token, *ca, "/admin/blocks/"+url.PathEscape(hash), stdout, stderr); rc != 0 {
			code = 1
		}
	}
	return code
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
	block := fs.String("block", "", "要校验的块三段键规范形态 layout-pp.dcp.tp-hash")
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
	q.Set("block_key", *block)
	return request(http.MethodGet, *addr, *token, *ca, "/admin/verify?"+q.Encode(), stdout, stderr)
}

// request 发出管理请求并把成功响应体写到 stdout（D276）；非 2xx 与传输错误返回 1。
// caFile 非空时用 HTTPS 并校验服务端证书（D283）。
func request(method, addr, token, caFile, path string, stdout, stderr io.Writer) int {
	return requestBody(method, addr, token, caFile, path, nil, "", stdout, stderr)
}

// requestBody 发出带可选请求体的管理请求并把成功响应体写到 stdout（M4）。
func requestBody(method, addr, token, caFile, path string, body []byte, contentType string, stdout, stderr io.Writer) int {
	code, respBody, err := doRaw(method, addr, token, caFile, path, body, contentType)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if code < 200 || code >= 300 {
		fmt.Fprintf(stderr, "http %d: %s", code, strings.TrimSpace(string(respBody)))
		fmt.Fprintln(stderr)
		return 1
	}
	if _, err := stdout.Write(respBody); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if len(respBody) == 0 || respBody[len(respBody)-1] != '\n' {
		fmt.Fprintln(stdout)
	}
	return 0
}

// doRaw 发出管理请求并返回状态码与响应体（M4）；传输错误原样返回。
func doRaw(method, addr, token, caFile, path string, body []byte, contentType string) (int, []byte, error) {
	client, scheme, err := adminClient(caFile)
	if err != nil {
		return 0, nil, err
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, scheme+addr+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, respBody, nil
}

// writeJSONLine 把单条结果按 JSON 行写到 stdout（M4）。
func writeJSONLine(stdout, stderr io.Writer, v any) int {
	if err := json.NewEncoder(stdout).Encode(v); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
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
