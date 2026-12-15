// 演练负载工具：三类故障演练的命中率负载与探测。四种模式按观测面划分：
//
//	decision  决策查询命中率口径：周期发 DecisionQuery，cached_tokens 取响应
//	          hit_depth，n_input 取前缀块数；断链路后节点失联被摘出调度池，
//	          块命中查询回零，恢复后回升（杀存储节点与 --heartbeat 断心跳
//	          演练用，目标节点先写演练块并把哈希传给负载）。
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
//
// 子命令 verify-read 为已知答案探针：按 seed 写块顺序的哈希清单抽样经
// GetBlock 读回，与期望字节逐字节比对（第 i 块整块字节为 i），供演练编排
// --verify 通路调用。
//
// 输出为 JSON 行逐请求读数，供演练编排做恢复窗口判定（D192）与事件对账。
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	mrand "math/rand"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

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

// 演练写入块口径四项的环境变量名：与部署 save-env ConfigMap、bench 写块
// 通路七键同名同源。
const (
	blockBytesEnv    = "KVFERRY_KV_SPEC_BLOCK_BYTES"
	bytesPerTokenEnv = "KVFERRY_KV_SPEC_BYTES_PER_TOKEN"
	precisionEnv     = "KVFERRY_KV_SPEC_PRECISION"
	alignmentPadEnv  = "KVFERRY_KV_SPEC_ALIGNMENT_PAD"

	// 演练消息上限：S 档 block_bytes 7.3MB 超 gRPC 默认 4MB，PutBlock 与
	// GetBlock 的单条消息收发都放开到 64MB。
	drillMsgLimit = 64 << 20

	// 演练侧鉴权 token 环境变量（D314、D315、D316）：与部署 Secret 注入的
	// 环境变量同名；命令行 flag 优先于环境变量。
	decisionTokenEnv = "KVFERRY_DECISION_RPC_TOKEN"
	storageTokenEnv  = "KVFERRY_STORAGE_TOKEN"
	gatewayTokenEnv  = "KVFERRY_GATEWAY_TOKEN"
)

// tokenDefault 取 token flag 的环境变量缺省值。
func tokenDefault(name string) string {
	return strings.TrimSpace(os.Getenv(name))
}

// dialOpts 汇总演练侧 gRPC 拨号选项：不加密连接加消息上下限，token 非空时
// 给全部一元调用附加 authorization: Bearer metadata；全部连接点共用，避免
// 单点漏配消息上限或鉴权。演练侧没有流式 RPC。
func dialOpts(token string) []grpc.DialOption {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(drillMsgLimit),
			grpc.MaxCallSendMsgSize(drillMsgLimit),
		),
	}
	if token != "" {
		opts = append(opts, grpc.WithUnaryInterceptor(bearerUnaryInterceptor(token)))
	}
	return opts
}

// bearerUnaryInterceptor 给演练侧 gRPC 一元调用附加 Bearer metadata（D315、
// D316）。
func bearerUnaryInterceptor(token string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoker grpc.UnaryInvoker, callOpts ...grpc.CallOption) error {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
		return invoker(ctx, method, req, reply, conn, callOpts...)
	}
}

// 口径精度的合法取值，与 gen_model_spec 的 DTYPE_BYTES 集合一致。
var validPrecisions = []string{"fp16", "bf16", "fp32", "fp8"}

// positiveIntEnv 读正整数环境变量：未设置（含空白）与非正值分别报错。
func positiveIntEnv(name string) (int64, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return 0, fmt.Errorf("未设置 %s；演练写入块口径四项必须显式注入（与部署 spec 口径一致），不回落缺省", name)
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || value <= 0 {
		return 0, fmt.Errorf("%s 必须为正整数，got %q", name, raw)
	}
	return value, nil
}

// specOf 返回演练写入块的口径四项：四个环境变量与部署 save-env ConfigMap
// 同名同源，未设置或取值非法一律报错退出（fail fast，不回落缺省值），口径
// 与存储节点 spec 一致（D42、D198）。
func specOf() (*sapi.KVSpec, error) {
	blockBytes, err := positiveIntEnv(blockBytesEnv)
	if err != nil {
		return nil, err
	}
	bytesPerToken, err := positiveIntEnv(bytesPerTokenEnv)
	if err != nil {
		return nil, err
	}
	precision := strings.TrimSpace(os.Getenv(precisionEnv))
	if precision == "" {
		return nil, fmt.Errorf("未设置 %s；演练写入块口径四项必须显式注入（与部署 spec 口径一致），不回落缺省", precisionEnv)
	}
	if !validPrecision(precision) {
		return nil, fmt.Errorf(
			"%s 取 %s 之一，got %q", precisionEnv, strings.Join(validPrecisions, "/"), precision,
		)
	}
	padRaw := strings.TrimSpace(os.Getenv(alignmentPadEnv))
	if padRaw == "" {
		return nil, fmt.Errorf("未设置 %s；演练写入块口径四项必须显式注入（与部署 spec 口径一致），不回落缺省", alignmentPadEnv)
	}
	alignmentPad, err := strconv.ParseInt(padRaw, 10, 64)
	if err != nil || alignmentPad < 0 {
		return nil, fmt.Errorf("%s 必须为非负整数，got %q", alignmentPadEnv, padRaw)
	}
	return &sapi.KVSpec{
		BlockBytes:    blockBytes,
		KvPrecision:   precision,
		BytesPerToken: bytesPerToken,
		AlignmentPad:  alignmentPad,
	}, nil
}

func validPrecision(value string) bool {
	for _, item := range validPrecisions {
		if item == value {
			return true
		}
	}
	return false
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "用法: drillload seed|load|verify-read [参数]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "seed":
		err = cmdSeed(os.Args[2:])
	case "load":
		err = cmdLoad(os.Args[2:])
	case "verify-read":
		err = cmdVerifyRead(os.Args[2:])
	default:
		err = fmt.Errorf("未知子命令 %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "drillload: "+err.Error())
		os.Exit(1)
	}
}

// keyFlags 是演练块的三段键参数（D312）：布局指纹与三档分片号由命令行给，
// 缺省取 16 位固定布局与 (0,0,0)，块哈希由 drill 块标识的 SHA-256 换算。
type keyFlags struct {
	layoutID *string
	pp       *int
	dcp      *int
	tp       *int
}

// bindKeyFlags 把三段键参数注册到子命令的参数集上（D312）。
func bindKeyFlags(fs *flag.FlagSet) *keyFlags {
	return &keyFlags{
		layoutID: fs.String("layout-id", "0123456789abcdef", "三段键布局指纹，16 位小写十六进制（D312）"),
		pp:       fs.Int("pp-rank", 0, "三段键流水并行分片号"),
		dcp:      fs.Int("dcp-rank", 0, "三段键数据并行分片号"),
		tp:       fs.Int("tp-rank", 0, "三段键张量并行分片号"),
	}
}

// blockKey 由 drill 块标识构造三段键（D312）：块哈希取标识的 SHA-256 十六进制，
// 布局指纹非法时回错误，避免带着必然被存储节点拒绝的键发请求。
func (k *keyFlags) blockKey(id string) (*sapi.BlockKey, error) {
	layout := *k.layoutID
	if len(layout) != 16 {
		return nil, fmt.Errorf("layout-id 需 16 位小写十六进制，收到 %q", layout)
	}
	if _, err := hex.DecodeString(layout); err != nil {
		return nil, fmt.Errorf("layout-id 需 16 位小写十六进制，收到 %q", layout)
	}
	if strings.ToLower(layout) != layout {
		return nil, fmt.Errorf("layout-id 需小写十六进制，收到 %q", layout)
	}
	sum := sha256.Sum256([]byte(id))
	hash := hex.EncodeToString(sum[:])
	return &sapi.BlockKey{
		LayoutId: &layout,
		ShardId: &sapi.ShardId{
			PpRank:  uint32(*k.pp),
			DcpRank: uint32(*k.dcp),
			TpRank:  uint32(*k.tp),
		},
		BlockHash: &hash,
	}, nil
}

// blockKeys 按写块顺序把 drill 块标识清单展开成三段键链（D312）。
func (k *keyFlags) blockKeys(ids []string) ([]*sapi.BlockKey, error) {
	keys := make([]*sapi.BlockKey, 0, len(ids))
	for _, id := range ids {
		key, err := k.blockKey(id)
		if err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// cmdSeed 向目标存储节点写演练块：块标识 drill-<随机十六进制>，请求按三段键
// 携带（D312），块字节读 KVFERRY_KV_SPEC_BLOCK_BYTES，口径四项与部署 spec.json
// 一致；写完把块标识逗号串打印到 stdout 供编排传给 load。
func cmdSeed(args []string) error {
	fs := flag.NewFlagSet("seed", flag.ContinueOnError)
	target := fs.String("target", "", "目标存储节点地址 ip:9100")
	n := fs.Int("n", 8, "写入块数")
	nodeID := fs.String("node-id", "", "PutBlock 请求携带的节点标识（必填，取目标节点 nodeName，D210）")
	storageToken := fs.String("storage-token", tokenDefault(storageTokenEnv), "存储 gRPC Bearer token（缺省取 "+storageTokenEnv+"）")
	keys := bindKeyFlags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *target == "" {
		return fmt.Errorf("seed 需要 -target")
	}
	if *nodeID == "" {
		return fmt.Errorf("seed 需要 -node-id（目标节点 nodeName，D210）")
	}
	spec, err := specOf()
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(*target, dialOpts(*storageToken)...)
	if err != nil {
		return fmt.Errorf("连接 %s: %w", *target, err)
	}
	defer conn.Close()
	client := sapi.NewBlockStoreClient(conn)
	hashes := make([]string, 0, *n)
	data := make([]byte, spec.GetBlockBytes())
	for i := 0; i < *n; i++ {
		suffix := make([]byte, 6)
		if _, err := rand.Read(suffix); err != nil {
			return err
		}
		hash := fmt.Sprintf("drill-%s", hex.EncodeToString(suffix))
		key, err := keys.blockKey(hash)
		if err != nil {
			return err
		}
		for j := range data {
			data[j] = byte(i)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err = client.PutBlock(ctx, &sapi.PutBlockRequest{
			NodeId:    *nodeID,
			BlockKey:  key,
			Spec:      spec,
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
func readHashes(hashList, hashFile, context string) ([]string, error) {
	if hashList != "" {
		return strings.Split(hashList, ","), nil
	}
	if hashFile == "" {
		return nil, fmt.Errorf("%s 需要 -hash 或 -hash-file", context)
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
	decisionToken := fs.String("decision-token", tokenDefault(decisionTokenEnv), "决策 gRPC Bearer token（缺省取 "+decisionTokenEnv+"）")
	storageToken := fs.String("storage-token", tokenDefault(storageTokenEnv), "存储 gRPC Bearer token（缺省取 "+storageTokenEnv+"）")
	gatewayToken := fs.String("gateway-token", tokenDefault(gatewayTokenEnv), "网关 HTTP Bearer token（缺省取 "+gatewayTokenEnv+"）")
	keyOpt := bindKeyFlags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}

	var keys []*sapi.BlockKey
	if *mode == "decision" || *mode == "lookup" || *mode == "fetch" {
		list, err := readHashes(*hashList, *hashFile, "load")
		if err != nil {
			return err
		}
		keys, err = keyOpt.blockKeys(list)
		if err != nil {
			return err
		}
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
		err = loadDecision(*target, *decisionToken, keys, stop, interval, enc, file)
	case "lookup":
		err = loadLookup(*target, *storageToken, keys, stop, interval, enc, file)
	case "fetch":
		err = loadFetch(*target, *probeTarget, time.Duration(*dialTimeoutMs)*time.Millisecond, *decisionToken, keys, stop, interval, enc, file)
	case "gateway":
		err = loadGateway(*target, *session, *gatewayToken, stop, interval, enc, file)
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
func loadDecision(addr, token string, keys []*sapi.BlockKey, stop time.Time, interval time.Duration, enc *json.Encoder, file io.Writer) error {
	conn, err := grpc.NewClient(addr, dialOpts(token)...)
	if err != nil {
		return fmt.Errorf("连接决策 %s: %w", addr, err)
	}
	defer conn.Close()
	client := dapi.NewDecisionQueryClient(conn)
	for seq := 0; time.Now().Before(stop); seq++ {
		req := &dapi.DecisionQueryRequest{
			RequestId: fmt.Sprintf("drill-%d", seq),
			BlockKeys: keys,
		}
		line := hitLine{TsMs: time.Now().UnixMilli(), RequestID: req.RequestId, NInput: len(keys)}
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
func loadLookup(addr, token string, keys []*sapi.BlockKey, stop time.Time, interval time.Duration, enc *json.Encoder, file io.Writer) error {
	conn, err := grpc.NewClient(addr, dialOpts(token)...)
	if err != nil {
		return fmt.Errorf("连接存储 %s: %w", addr, err)
	}
	defer conn.Close()
	client := sapi.NewBlockStoreClient(conn)
	for seq := 0; time.Now().Before(stop); seq++ {
		line := hitLine{TsMs: time.Now().UnixMilli(), RequestID: fmt.Sprintf("drill-%d", seq), NInput: len(keys)}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		resp, err := client.LookupBlocks(ctx, &sapi.LookupBlocksRequest{BlockKeys: keys})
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
func loadFetch(decisionAddr, probeTarget string, dialTimeout time.Duration, token string, keys []*sapi.BlockKey, stop time.Time, interval time.Duration, enc *json.Encoder, file io.Writer) error {
	if probeTarget == "" {
		return fmt.Errorf("fetch 模式需要 -probe-target")
	}
	conn, err := grpc.NewClient(decisionAddr, dialOpts(token)...)
	if err != nil {
		return fmt.Errorf("连接决策 %s: %w", decisionAddr, err)
	}
	defer conn.Close()
	client := dapi.NewDecisionQueryClient(conn)
	for seq := 0; time.Now().Before(stop); seq++ {
		requestID := fmt.Sprintf("drill-%d", seq)
		line := hitLine{TsMs: time.Now().UnixMilli(), RequestID: requestID, NInput: len(keys)}
		probeStart := time.Now()
		tcpConn, probeErr := net.DialTimeout("tcp", probeTarget, dialTimeout)
		probeOk := probeErr == nil
		if tcpConn != nil {
			_ = tcpConn.Close()
		}
		req := &dapi.DecisionQueryRequest{
			RequestId: requestID,
			BlockKeys: keys,
			MustFetch: true,
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		resp, err := client.QueryDecision(ctx, req)
		cancel()
		if err != nil {
			line.Detail = "query: " + err.Error()
		} else {
			// 命中读数取探测结果映射（注释口径）：探测失败即取回失败，
			// 决策查询成功不能把探测失败行记成命中。
			line.OK = probeOk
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
			line.CachedTokens = len(keys)
		}
		emit(enc, line)
		time.Sleep(interval)
	}
	return nil
}

// loadGateway 网关负载：HTTP GET 记状态码，200 记满命中；请求带 X-Session-ID
// 与 X-Request-Id，改路事件按 X-Request-Id 与 reroute 事件 request_id 对账。
func loadGateway(url, session, token string, stop time.Time, interval time.Duration, enc *json.Encoder, file io.Writer) error {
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
			if token != "" {
				req.Header.Set("Authorization", "Bearer "+token)
			}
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

// blockDiff 首个字节差异：差异偏移与两侧字节值，读回缺失一侧字节记 -1。
type blockDiff struct {
	Offset   int64
	WantByte int
	GotByte  int
}

// probeResult 单块探针读回比对结果：逐块 JSON 行输出，diff 三字段仅在
// 不一致块有意义（读回缺失一侧字节记 -1）。
type probeResult struct {
	Hash       string `json:"hash"`
	Index      int    `json:"index"`
	OK         bool   `json:"ok"`
	DiffOffset int64  `json:"diff_offset"`
	WantByte   int    `json:"want_byte"`
	GotByte    int    `json:"got_byte"`
	Detail     string `json:"detail,omitempty"`
}

// expectedBlockByte 第 i 块的期望整块字节：cmdSeed 写块口径 data[j]=byte(i)，
// 块序号按字节截断（第 256 块起回绕）。
func expectedBlockByte(index int) byte {
	return byte(index)
}

// compareBlockData 比对读回块与期望块字节：期望第 i 块整块字节为
// expectedBlockByte(i)；不一致返回首个差异——长度差异取最短长度为偏移，
// 读回缺失一侧字节记 -1，读回超长侧多出字节同样记 -1 期望值；一致返回 nil。
func compareBlockData(index int, blockBytes int64, got []byte) *blockDiff {
	want := expectedBlockByte(index)
	limit := int64(len(got))
	if blockBytes < limit {
		limit = blockBytes
	}
	for offset := int64(0); offset < limit; offset++ {
		if got[offset] != want {
			return &blockDiff{Offset: offset, WantByte: int(want), GotByte: int(got[offset])}
		}
	}
	switch {
	case int64(len(got)) < blockBytes:
		return &blockDiff{Offset: limit, WantByte: int(want), GotByte: -1}
	case int64(len(got)) > blockBytes:
		return &blockDiff{Offset: blockBytes, WantByte: -1, GotByte: int(got[blockBytes])}
	}
	return nil
}

// sampleIndices 从 n 块中抽样（探针）：sample 取 0 或不小于 n 时返回全部
// 块序号；否则返回首块 0、末块 n-1 与中间序号抽样（shuffle 打乱中间序号后取
// 前 sample-2 个，sample 不足 2 时中间取 0 个、首末照取），结果按序号升序。
func sampleIndices(n, sample int, shuffle func(items []int)) []int {
	all := make([]int, n)
	for i := range all {
		all[i] = i
	}
	if sample <= 0 || sample >= n {
		return all
	}
	middle := all[1 : n-1]
	shuffle(middle)
	end := sample - 2
	if end < 0 {
		end = 0
	}
	if end > len(middle) {
		end = len(middle)
	}
	picked := append([]int{0}, middle[:end]...)
	picked = append(picked, n-1)
	sort.Ints(picked)
	return picked
}

// verifyOneBlock 读回单块并比对：GetBlock 读回失败与字节不一致都判
// 不一致；字节不一致记录首个差异偏移与两侧字节值。
func verifyOneBlock(
	client sapi.BlockStoreClient, spec *sapi.KVSpec, hashes []string, keys []*sapi.BlockKey, index int,
) probeResult {
	result := probeResult{Hash: hashes[index], Index: index}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	resp, err := client.GetBlock(ctx, &sapi.GetBlockRequest{
		BlockKey: keys[index],
		Spec:     spec,
	})
	cancel()
	if err != nil {
		result.Detail = "读回失败: " + err.Error()
		return result
	}
	if diff := compareBlockData(index, spec.GetBlockBytes(), resp.GetBlockData()); diff != nil {
		result.DiffOffset = diff.Offset
		result.WantByte = diff.WantByte
		result.GotByte = diff.GotByte
		result.Detail = fmt.Sprintf(
			"首个差异偏移 %d: 期望字节 %d，读回字节 %d", diff.Offset, diff.WantByte, diff.GotByte,
		)
		return result
	}
	result.OK = true
	return result
}

// cmdVerifyRead 已知答案探针读回比对：按 seed 写块顺序的哈希清单抽样
// 经 GetBlock 读回，与期望字节逐字节比对（第 i 块整块字节为 i，与 cmdSeed
// 写块口径一致）；逐块结果 JSON 行输出到 stdout，末行汇总，存在不一致块时
// 退出码非零。
func cmdVerifyRead(args []string) error {
	fs := flag.NewFlagSet("verify-read", flag.ContinueOnError)
	target := fs.String("target", "", "目标存储节点地址 ip:9100")
	hashList := fs.String("hash", "", "块哈希逗号串（seed 写块顺序）")
	hashFile := fs.String("hash-file", "", "块哈希清单文件（seed 写块顺序）")
	sample := fs.Int("sample", 0, "抽样块数：首块、末块与其余随机；0 或超出块数取全部")
	storageToken := fs.String("storage-token", tokenDefault(storageTokenEnv), "存储 gRPC Bearer token（缺省取 "+storageTokenEnv+"）")
	keyOpt := bindKeyFlags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *target == "" {
		return fmt.Errorf("verify-read 需要 -target")
	}
	hashes, err := readHashes(*hashList, *hashFile, "verify-read")
	if err != nil {
		return err
	}
	keys, err := keyOpt.blockKeys(hashes)
	if err != nil {
		return err
	}
	spec, err := specOf()
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient(*target, dialOpts(*storageToken)...)
	if err != nil {
		return fmt.Errorf("连接 %s: %w", *target, err)
	}
	defer conn.Close()
	client := sapi.NewBlockStoreClient(conn)
	indices := sampleIndices(len(hashes), *sample, func(items []int) {
		mrand.Shuffle(len(items), func(i, j int) { items[i], items[j] = items[j], items[i] })
	})
	enc := json.NewEncoder(os.Stdout)
	mismatched := 0
	for _, index := range indices {
		result := verifyOneBlock(client, spec, hashes, keys, index)
		if !result.OK {
			mismatched++
		}
		if err := enc.Encode(result); err != nil {
			return fmt.Errorf("写探针结果行: %w", err)
		}
	}
	fmt.Printf("verify-read: 块数 %d，不一致 %d\n", len(indices), mismatched)
	if mismatched > 0 {
		return fmt.Errorf("探针读回比对失败: %d 块不一致", mismatched)
	}
	return nil
}
