// 演练负载工具：三类故障演练的命中率负载与探测。四种模式按观测面划分：
//
//	decision  决策查询命中率口径：周期发 DecisionQuery，cached_tokens 取响应
//	          hit_depth，n_input 取前缀块数；断链路后决策侧失联跳过命中查询，
//	          hit_depth 回零，恢复后回升（杀存储节点与 --heartbeat 断心跳演练用）。
//	lookup    直连存储命中率口径：周期对目标存储节点 LookupBlocks，cached_tokens
//	          取 found 块数；目标 Pod 不可达或未就绪记零（杀存储节点演练用，
//	          影响范围限定单节点）。
//	fetch     数据面取回口径：周期对目标存储节点 TCP 连通探测，探测结果映射
//	          cached_tokens，并经 must_fetch 决策查询与取回完成回填把传输失败
//	          记进决策侧违约事件清单（断数据面演练用，须在副本所在 kind 节点
//	          容器内执行，探测流量才经过被断的 FORWARD 链）。
//	gateway   网关负载口径：周期打网关 HTTP，200 记满命中；改路请求由演练
//	          编排按 /drill-events 的 reroute 事件 request_id 事后修正为零
//	          （杀副本演练用）。
//	healthz   决策就绪翻转口径：周期 GET 决策 /healthz（D87 判据含失联节点），
//	          200 记满命中、非 200 记零；失联四态与命中查询的调度池摘除同源
//	          （D51 的 Skip 与 Unhealthy 同一评估），供断心跳演练观测失联
//	          窗口的命中率回落与恢复。
//
// 输出为 JSON 行逐请求读数，供演练编排做恢复窗口判定（D192）与事件对账。
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	dapi "github.com/TheWor1d877/KVFerry/decision/api"
	sapi "github.com/TheWor1d877/KVFerry/storage/api"
)

// hitLine 是逐请求命中读数行：n_input 与 cached_tokens 供恢复窗口判定按 token
// 加权算窗口命中率（D192），其余字段供事件对账与排查。
type hitLine struct {
	TsMs         int64  `json:"ts_ms"`
	RequestID    string `json:"request_id"`
	NInput       int    `json:"n_input"`
	CachedTokens int    `json:"cached_tokens"`
	OK           bool   `json:"ok"`
	Action       string `json:"action,omitempty"`
	HitDepth     int64  `json:"hit_depth,omitempty"`
	Detail       string `json:"detail,omitempty"`
}

// specOf 返回演练写入块的口径四项：与部署 spec.json 一致（D42、D198）。
func specOf() *sapi.KVSpec {
	return &sapi.KVSpec{
		BlockBytes:    1048576,
		KvPrecision:   "fp16",
		BytesPerToken: 16384,
		AlignmentPad:  0,
	}
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "用法: drillload seed|load [参数]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "seed":
		err = cmdSeed(os.Args[2:])
	case "load":
		err = cmdLoad(os.Args[2:])
	default:
		err = fmt.Errorf("未知子命令 %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "drillload: "+err.Error())
		os.Exit(1)
	}
}

// cmdSeed 向目标存储节点写演练块：块哈希 drill-<随机十六进制>，块字节与口径
// 四项同部署 spec.json；写完把哈希逗号串打印到 stdout 供编排传给 load。
func cmdSeed(args []string) error {
	fs := flag.NewFlagSet("seed", flag.ContinueOnError)
	target := fs.String("target", "", "目标存储节点地址 ip:9100")
	n := fs.Int("n", 8, "写入块数")
	nodeID := fs.String("node-id", "", "PutBlock 请求携带的节点标识（必填，取目标节点 nodeName，D210）")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *target == "" {
		return fmt.Errorf("seed 需要 -target")
	}
	if *nodeID == "" {
		return fmt.Errorf("seed 需要 -node-id（目标节点 nodeName，D210）")
	}
	conn, err := grpc.NewClient(*target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("连接 %s: %w", *target, err)
	}
	defer conn.Close()
	client := sapi.NewBlockStoreClient(conn)
	hashes := make([]string, 0, *n)
	data := make([]byte, 1048576)
	for i := 0; i < *n; i++ {
		suffix := make([]byte, 6)
		if _, err := rand.Read(suffix); err != nil {
			return err
		}
		hash := fmt.Sprintf("drill-%s", hex.EncodeToString(suffix))
		for j := range data {
			data[j] = byte(i)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := client.PutBlock(ctx, &sapi.PutBlockRequest{
			NodeId:    *nodeID,
			BlockHash: hash,
			Spec:      specOf(),
			BlockData: data,
		})
		cancel()
		if err != nil {
			return fmt.Errorf("写块 %s: %w", hash, err)
		}
		hashes = append(hashes, hash)
	}
	fmt.Println(strings.Join(hashes, ","))
	return nil
}

// readHashes 读块哈希清单：优先 -hash 逗号串，其次 -hash-file 文件（一行或逗号串）。
func readHashes(hashList, hashFile string) ([]string, error) {
	if hashList != "" {
		return strings.Split(hashList, ","), nil
	}
	if hashFile == "" {
		return nil, fmt.Errorf("load 需要 -hash 或 -hash-file")
	}
	raw, err := os.ReadFile(hashFile)
	if err != nil {
		return nil, err
	}
	text := strings.TrimSpace(string(raw))
	text = strings.ReplaceAll(text, "\n", ",")
	return strings.Split(text, ","), nil
}

// cmdLoad 按模式跑负载循环：每 interval 发一次请求，逐行写 JSONL 并即时落盘，
// duration 结束退出；模式见包注释。
func cmdLoad(args []string) error {
	fs := flag.NewFlagSet("load", flag.ContinueOnError)
	mode := fs.String("mode", "decision", "decision / lookup / fetch / gateway")
	target := fs.String("target", "", "decision: 决策地址；lookup: 存储地址；fetch: 决策地址；gateway: 网关 URL")
	probeTarget := fs.String("probe-target", "", "fetch 模式的数据面探测地址 ip:9100")
	hashList := fs.String("hash", "", "块哈希逗号串")
	hashFile := fs.String("hash-file", "", "块哈希清单文件")
	intervalMs := fs.Int("interval-ms", 200, "请求间隔毫秒")
	durationS := fs.Int("duration-s", 240, "负载时长秒")
	out := fs.String("out", "", "读数 JSONL 输出路径（追加写，分段负载共用同一文件）")
	session := fs.String("session", "drill", "gateway 模式的 X-Session-ID")
	dialTimeoutMs := fs.Int("dial-timeout-ms", 2000, "fetch 模式的数据面探测超时毫秒")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var hashes []string
	if *mode == "decision" || *mode == "lookup" || *mode == "fetch" {
		list, err := readHashes(*hashList, *hashFile)
		if err != nil {
			return err
		}
		hashes = list
	}
	if *out == "" {
		return fmt.Errorf("load 需要 -out")
	}
	file, err := os.OpenFile(*out, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer file.Close()
	enc := json.NewEncoder(file)

	stop := time.Now().Add(time.Duration(*durationS) * time.Second)
	interval := time.Duration(*intervalMs) * time.Millisecond
	switch *mode {
	case "decision":
		err = loadDecision(*target, hashes, stop, interval, enc, file)
	case "lookup":
		err = loadLookup(*target, hashes, stop, interval, enc, file)
	case "fetch":
		err = loadFetch(*target, *probeTarget, time.Duration(*dialTimeoutMs)*time.Millisecond, hashes, stop, interval, enc, file)
	case "gateway":
		err = loadGateway(*target, *session, stop, interval, enc, file)
	case "healthz":
		err = loadHealthz(*target, stop, interval, enc, file)
	default:
		err = fmt.Errorf("未知模式 %q", *mode)
	}
	if flushErr := file.Sync(); err == nil && flushErr != nil {
		err = flushErr
	}
	return err
}

func emit(enc *json.Encoder, line hitLine) {
	if err := enc.Encode(line); err != nil {
		fmt.Fprintln(os.Stderr, "drillload: 写读数行失败: "+err.Error())
	}
}

func actionName(a dapi.DecisionAction) string {
	switch a {
	case dapi.DecisionAction_DECISION_ACTION_RETRIEVE:
		return "retrieve"
	case dapi.DecisionAction_DECISION_ACTION_RECOMPUTE:
		return "recompute"
	case dapi.DecisionAction_DECISION_ACTION_NOT_RETRIEVABLE:
		return "not_retrievable"
	default:
		return "unspecified"
	}
}

// loadDecision 决策查询命中率：hit_depth 为 cached_tokens，请求失败或超时记零。
func loadDecision(addr string, hashes []string, stop time.Time, interval time.Duration, enc *json.Encoder, file io.Writer) error {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("连接决策 %s: %w", addr, err)
	}
	defer conn.Close()
	client := dapi.NewDecisionQueryClient(conn)
	for seq := 0; time.Now().Before(stop); seq++ {
		req := &dapi.DecisionQueryRequest{
			RequestId:    fmt.Sprintf("drill-%d", seq),
			PrefixHashes: hashes,
		}
		line := hitLine{TsMs: time.Now().UnixMilli(), RequestID: req.RequestId, NInput: len(hashes)}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		resp, err := client.QueryDecision(ctx, req)
		cancel()
		if err != nil {
			line.Detail = err.Error()
		} else {
			line.OK = true
			line.Action = actionName(resp.GetAction())
			line.HitDepth = resp.GetHitDepth()
			line.CachedTokens = int(resp.GetHitDepth())
		}
		emit(enc, line)
		time.Sleep(interval)
	}
	return nil
}

// loadLookup 直连存储命中率：found 块数为 cached_tokens，调用失败记零；单节点
// 观测口径，不依赖决策侧连接状态。
func loadLookup(addr string, hashes []string, stop time.Time, interval time.Duration, enc *json.Encoder, file io.Writer) error {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("连接存储 %s: %w", addr, err)
	}
	defer conn.Close()
	client := sapi.NewBlockStoreClient(conn)
	for seq := 0; time.Now().Before(stop); seq++ {
		line := hitLine{TsMs: time.Now().UnixMilli(), RequestID: fmt.Sprintf("drill-%d", seq), NInput: len(hashes)}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		resp, err := client.LookupBlocks(ctx, &sapi.LookupBlocksRequest{BlockHashes: hashes})
		cancel()
		if err != nil {
			line.Detail = err.Error()
		} else {
			found := 0
			for _, entry := range resp.GetEntries() {
				if entry.GetFound() {
					found++
				}
			}
			line.OK = true
			line.HitDepth = int64(found)
			line.CachedTokens = found
		}
		emit(enc, line)
		time.Sleep(interval)
	}
	return nil
}

// loadFetch 数据面取回口径：TCP 探测判定数据面可达性，可达时经 must_fetch 决策
// 查询后回填取回成功，不可达时回填取回失败（传输失败触发违约事件），命中读数
// 取探测结果映射。
func loadFetch(decisionAddr, probeTarget string, dialTimeout time.Duration, hashes []string, stop time.Time, interval time.Duration, enc *json.Encoder, file io.Writer) error {
	if probeTarget == "" {
		return fmt.Errorf("fetch 模式需要 -probe-target")
	}
	conn, err := grpc.NewClient(decisionAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("连接决策 %s: %w", decisionAddr, err)
	}
	defer conn.Close()
	client := dapi.NewDecisionQueryClient(conn)
	for seq := 0; time.Now().Before(stop); seq++ {
		requestID := fmt.Sprintf("drill-%d", seq)
		line := hitLine{TsMs: time.Now().UnixMilli(), RequestID: requestID, NInput: len(hashes)}
		probeStart := time.Now()
		tcpConn, probeErr := net.DialTimeout("tcp", probeTarget, dialTimeout)
		probeOk := probeErr == nil
		if tcpConn != nil {
			_ = tcpConn.Close()
		}
		req := &dapi.DecisionQueryRequest{
			RequestId:    requestID,
			PrefixHashes: hashes,
			MustFetch:    true,
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		resp, err := client.QueryDecision(ctx, req)
		cancel()
		if err != nil {
			line.Detail = "query: " + err.Error()
		} else {
			line.OK = true
			line.Action = actionName(resp.GetAction())
			line.HitDepth = resp.GetHitDepth()
		}
		if probeOk && resp != nil && resp.GetAction() == dapi.DecisionAction_DECISION_ACTION_RETRIEVE {
			rctx, rcancel := context.WithTimeout(context.Background(), 3*time.Second)
			_, rerr := client.ReportCompletion(rctx, &dapi.ReportCompletionRequest{
				RequestId:   requestID,
				CompletedMs: time.Now().UnixMilli(),
				TtftMs:      time.Since(probeStart).Milliseconds(),
				FetchOk:     true,
				FetchStatus: dapi.FetchStatus_FETCH_STATUS_SUCCESS,
			})
			rcancel()
			if rerr != nil {
				line.Detail = "report: " + rerr.Error()
			}
		}
		if !probeOk {
			rctx, rcancel := context.WithTimeout(context.Background(), 3*time.Second)
			_, rerr := client.ReportCompletion(rctx, &dapi.ReportCompletionRequest{
				RequestId:        requestID,
				CompletedMs:      time.Now().UnixMilli(),
				FetchOk:          false,
				FetchStatus:      dapi.FetchStatus_FETCH_STATUS_FAILED,
				FetchFailureKind: dapi.FetchFailureKind_FETCH_FAILURE_KIND_OTHER,
			})
			rcancel()
			if rerr != nil {
				line.Detail = "report-failed: " + rerr.Error()
			}
			line.Detail = strings.TrimSpace(line.Detail + " probe: " + probeErr.Error())
		}
		if probeOk {
			line.CachedTokens = len(hashes)
		}
		emit(enc, line)
		time.Sleep(interval)
	}
	return nil
}

// loadHealthz 决策就绪翻转口径：GET /healthz 200 记满命中、其余记零；读数与
// 失联四态的调度池摘除同源（D51、D87），断心跳演练用。
func loadHealthz(url string, stop time.Time, interval time.Duration, enc *json.Encoder, file io.Writer) error {
	client := &http.Client{Timeout: 5 * time.Second}
	for seq := 0; time.Now().Before(stop); seq++ {
		requestID := fmt.Sprintf("drill-%d", seq)
		line := hitLine{TsMs: time.Now().UnixMilli(), RequestID: requestID, NInput: 8, CachedTokens: 8}
		resp, err := client.Get(url)
		if err != nil {
			line.Detail = err.Error()
			line.CachedTokens = 0
		} else {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			line.OK = resp.StatusCode == http.StatusOK
			line.Action = fmt.Sprintf("http_%d", resp.StatusCode)
			if resp.StatusCode != http.StatusOK {
				line.CachedTokens = 0
			}
		}
		emit(enc, line)
		time.Sleep(interval)
	}
	return nil
}

// loadGateway 网关负载：HTTP GET 记状态码，200 记满命中；请求带 X-Session-ID
// 与 X-Request-Id，改路事件按 X-Request-Id 与 reroute 事件 request_id 对账。
func loadGateway(url, session string, stop time.Time, interval time.Duration, enc *json.Encoder, file io.Writer) error {
	client := &http.Client{Timeout: 5 * time.Second}
	for seq := 0; time.Now().Before(stop); seq++ {
		requestID := fmt.Sprintf("drill-%d", seq)
		line := hitLine{TsMs: time.Now().UnixMilli(), RequestID: requestID, NInput: 8, CachedTokens: 8}
		req, err := http.NewRequest(http.MethodGet, url, nil)
		if err != nil {
			line.Detail = err.Error()
		} else {
			req.Header.Set("X-Session-ID", session)
			req.Header.Set("X-Request-Id", requestID)
			resp, err := client.Do(req)
			if err != nil {
				line.Detail = err.Error()
				line.CachedTokens = 0
			} else {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				line.OK = resp.StatusCode == http.StatusOK
				line.Action = fmt.Sprintf("http_%d", resp.StatusCode)
				if resp.StatusCode != http.StatusOK {
					line.CachedTokens = 0
				}
			}
		}
		emit(enc, line)
		time.Sleep(interval)
	}
	return nil
}