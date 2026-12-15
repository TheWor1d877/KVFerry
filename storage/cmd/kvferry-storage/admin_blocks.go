package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/TheWor1d877/KVFerry/storage/internal/block"
	"github.com/TheWor1d877/KVFerry/storage/internal/cache"
	"github.com/TheWor1d877/KVFerry/storage/internal/config"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/server"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// adminBlockItem 是管理面块列表的单条记录（D276、D312）：逐块只给三段键规范形态，
// 并把布局指纹与分片号各自成列，便于按布局与分片核对。
type adminBlockItem struct {
	BlockKey   string `json:"block_key"`
	LayoutID   string `json:"layout_id"`
	PPRank     uint32 `json:"pp_rank"`
	DCPRank    uint32 `json:"dcp_rank"`
	TPRank     uint32 `json:"tp_rank"`
	SegmentSeq int64  `json:"segment_seq"`
	BlockBytes int64  `json:"block_bytes"`
}

// adminBlockList 是 GET /admin/blocks 的响应体（D276）。
type adminBlockList struct {
	Blocks []adminBlockItem `json:"blocks"`
	Count  int              `json:"count"`
}

// adminDeleteResult 是 DELETE /admin/blocks/{hash} 的响应体（D276）。
type adminDeleteResult struct {
	Deleted    bool  `json:"deleted"`
	SegmentSeq int64 `json:"segment_seq"`
}

// adminCounters 是 GET /admin/stats 的进程内计数分组（D279）。
type adminCounters struct {
	Put         adminPutCounters    `json:"put"`
	Hit         int64               `json:"hit"`
	Miss        int64               `json:"miss"`
	Verify      adminVerifyCounters `json:"verify"`
	TTLReleased int64               `json:"ttl_released"`
}

type adminPutCounters struct {
	Saved    int64 `json:"saved"`
	Existing int64 `json:"existing"`
}

type adminVerifyCounters struct {
	OK   int64 `json:"ok"`
	Fail int64 `json:"fail"`
}

// adminMigrationCounters 是 GET /admin/stats 的迁移分组（D282）。
type adminMigrationCounters struct {
	Pushed   int64 `json:"pushed"`
	Retained int64 `json:"retained"`
	Failed   int64 `json:"failed"`
	Skipped  int64 `json:"skipped"`
}

// migrationProvider 返回当前迁移统计快照（D282），由装配方注入。
type migrationProvider func() adminMigrationCounters

// adminOptions 是管理端点路由的可选装配项。
type adminOptions struct {
	migration migrationProvider
	verifier  *server.TokenVerifier
	// configEntries 是 GET /admin/config 输出的配置来源条目，装配方在启动期
	// 构造，Secret 类值已在构造处脱敏。
	configEntries []config.Entry
	// role 与环参数供 GET /admin/ring 输出。
	role              string
	members           []string
	replicationFactor int
	minAck            int
	remoteEntryCount  int
	// sink 是本地角色的下沉入口：nil 表示当前角色不允许下沉。
	sink func(blockHash string)
	// cache 是读缓存（D293）：显式释放后同步清缓存，避免删除后仍命中旧数据。
	cache *cache.LRU
}

// adminStats 是 GET /admin/stats 的响应体（D276、D279）。
type adminStats struct {
	CapacityBytes    int64                  `json:"capacity_bytes"`
	UsedSegments     int                    `json:"used_segments"`
	TotalSegments    int64                  `json:"total_segments"`
	RegisteredBlocks int                    `json:"registered_blocks"`
	HighWater        int64                  `json:"high_water"`
	Counters         adminCounters          `json:"counters"`
	EvictByReason    map[string]int64       `json:"evict_by_reason"`
	Migration        adminMigrationCounters `json:"migration"`
}

// adminVerify 是 GET /admin/verify 的响应体（D276）。
type adminVerify struct {
	BlockKey string `json:"block_key"`
	Status   string `json:"status"`
}

// adminPutResult 是 PUT /admin/blocks/{block_key} 的响应体（M4、D312）。
type adminPutResult struct {
	BlockKey   string `json:"block_key"`
	SegmentSeq int64  `json:"segment_seq"`
	BlockBytes int64  `json:"block_bytes"`
}

// adminSinkResult 是 POST /admin/sink 的响应体（M4、D312）。
type adminSinkResult struct {
	BlockKey string `json:"block_key"`
	Result   string `json:"result"`
}

// adminRing 是 GET /admin/ring 的响应体。
type adminRing struct {
	Role              string   `json:"role"`
	Members           []string `json:"members"`
	ReplicationFactor int      `json:"replication_factor"`
	MinAck            int      `json:"min_ack"`
	RemoteEntryCount  int      `json:"remote_entry_count"`
}

// adminMux 装配管理端点路由（D276）：块列表、单块释放、统计、逐块校验与复位。
func adminMux(store *segment.Store, nodeID string, log *telemetry.Logger) http.Handler {
	return adminMuxWithMigration(store, nodeID, log, nil)
}

// adminMuxWithMigration 在管理端点路由上注入迁移统计来源（D282）：nil 时迁移
// 分组输出零值。
func adminMuxWithMigration(store *segment.Store, nodeID string, log *telemetry.Logger, migration migrationProvider) http.Handler {
	return adminMuxWithOptions(store, nodeID, log, adminOptions{migration: migration})
}

// adminMuxWithOptions 装配管理端点路由（D276）：全部端点校验 Bearer token
// （D283、D316），管理鉴权不随 auth_required 开关关闭。
func adminMuxWithOptions(store *segment.Store, nodeID string, log *telemetry.Logger, opts adminOptions) http.Handler {
	reset := adminResetHandler(store, nodeID, log)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/admin/reset":
			reset.ServeHTTP(w, r)
		case r.URL.Path == "/admin/blocks":
			if !allowMethod(w, r, http.MethodGet) {
				return
			}
			handleAdminBlocks(w, r, store)
		case strings.HasPrefix(r.URL.Path, "/admin/blocks/"):
			handleAdminBlockRoute(w, r, store, log, opts.cache)
		case r.URL.Path == "/admin/sink":
			if !allowMethod(w, r, http.MethodPost) {
				return
			}
			handleAdminSink(w, r, opts)
		case r.URL.Path == "/admin/ring":
			if !allowMethod(w, r, http.MethodGet) {
				return
			}
			handleAdminRing(w, opts)
		case r.URL.Path == "/admin/stats":
			if !allowMethod(w, r, http.MethodGet) {
				return
			}
			handleAdminStats(w, store, opts.migration)
		case r.URL.Path == "/admin/config":
			if !allowMethod(w, r, http.MethodGet) {
				return
			}
			handleAdminConfig(w, opts.configEntries)
		case r.URL.Path == "/admin/verify":
			if !allowMethod(w, r, http.MethodGet) {
				return
			}
			handleAdminVerify(w, r, store)
		default:
			http.NotFound(w, r)
		}
	})
	verifier := opts.verifier
	if verifier == nil {
		verifier = server.NewTokenVerifier(nil)
	}
	return adminAuthMiddleware(handler, verifier, nodeID, log)
}

// adminAuthMiddleware 校验 Authorization 头（D283、D316）：token 缺失或不在
// 白名单时返回 401 JSON 并带 WWW-Authenticate；拒绝打点记原因与 token 摘要
// 前缀，不输出 token 原文。
func adminAuthMiddleware(next http.Handler, verifier *server.TokenVerifier, nodeID string, log *telemetry.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := server.ParseBearerToken(r.Header.Get("Authorization"))
		if verifier.Verify(token) {
			next.ServeHTTP(w, r)
			return
		}
		reason := "unknown_token"
		digest := ""
		if token == "" {
			reason = "missing_token"
		} else {
			summary := server.TokenHex(token)
			digest = summary[:16]
		}
		log.Warn("admin auth rejected", telemetry.Fields{
			NodeID:      nodeID,
			Result:      "unauthenticated",
			Reason:      reason,
			TokenDigest: digest,
		})
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
	})
}

// allowMethod 校验请求方法，不符时按 405 返回并带 Allow 头（D276）。
func allowMethod(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Method == method {
		return true
	}
	w.Header().Set("Allow", method)
	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	return false
}

// handleAdminBlocks 按布局、分片、前缀、游标与条数返回块列表（D276、D312）。
// layout_id 非空时只列该布局的块；pp/dcp/tp 三个分片号任一带上即按该分片过滤。
func handleAdminBlocks(w http.ResponseWriter, r *http.Request, store *segment.Store) {
	q := r.URL.Query()
	limit := 0
	if raw := q.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			http.Error(w, "limit must be an integer", http.StatusBadRequest)
			return
		}
		limit = n
	}
	layoutID := q.Get("layout_id")
	if layoutID != "" {
		if err := (block.Key{LayoutID: layoutID, Hash: strings.Repeat("0", block.HashHexLen)}).Valid(); err != nil {
			http.Error(w, "layout_id must be 16 lowercase hex chars", http.StatusBadRequest)
			return
		}
	}
	var shard *block.Shard
	if hasShardFilter(q) {
		s, err := shardFilter(q)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		shard = &s
	}
	blocks, err := store.ListByPrefix(layoutID, shard, q.Get("prefix"), q.Get("after"), limit)
	if err != nil {
		http.Error(w, "list blocks failed", http.StatusInternalServerError)
		return
	}
	items := make([]adminBlockItem, 0, len(blocks))
	for _, b := range blocks {
		items = append(items, adminBlockItem{
			BlockKey:   b.Key,
			LayoutID:   b.LayoutID,
			PPRank:     b.PPRank,
			DCPRank:    b.DCPRank,
			TPRank:     b.TPRank,
			SegmentSeq: b.SegmentSeq,
			BlockBytes: b.BlockBytes,
		})
	}
	writeJSON(w, http.StatusOK, adminBlockList{Blocks: items, Count: len(items)})
}

// hasShardFilter 判定查询串是否带任一分片号过滤参数（D312）。
func hasShardFilter(q url.Values) bool {
	for _, name := range []string{"pp_rank", "dcp_rank", "tp_rank"} {
		if q.Get(name) != "" {
			return true
		}
	}
	return false
}

// shardFilter 解析 pp/dcp/tp 三个分片号，缺项按零处理（D312）。
func shardFilter(q url.Values) (block.Shard, error) {
	var shard block.Shard
	targets := []struct {
		name string
		dst  *uint32
	}{
		{"pp_rank", &shard.PPRank},
		{"dcp_rank", &shard.DCPRank},
		{"tp_rank", &shard.TPRank},
	}
	for _, t := range targets {
		raw := q.Get(t.name)
		if raw == "" {
			continue
		}
		v, err := strconv.ParseUint(raw, 10, 32)
		if err != nil {
			return block.Shard{}, fmt.Errorf("%s must be a non-negative integer", t.name)
		}
		*t.dst = uint32(v)
	}
	return shard, nil
}

// handleAdminBlockRoute 按路径与请求方法分派单块端点（M4、D312）：`/bytes` 只读原始
// 字节，三段键规范形态支持 PUT 导入与 DELETE 释放；路径里不再接受裸块哈希。
func handleAdminBlockRoute(w http.ResponseWriter, r *http.Request, store *segment.Store, log *telemetry.Logger, readCache *cache.LRU) {
	if strings.HasSuffix(r.URL.Path, "/bytes") {
		if !allowMethod(w, r, http.MethodGet) {
			return
		}
		handleAdminBlockBytes(w, r, store)
		return
	}
	switch r.Method {
	case http.MethodPut:
		handleAdminPutBlock(w, r, store, log)
	case http.MethodDelete:
		handleAdminDelete(w, r, store, readCache)
	default:
		w.Header().Set("Allow", http.MethodPut+", "+http.MethodDelete)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleAdminBlockBytes 返回原始块字节（M4、D312）：Content-Type 为
// application/octet-stream，块不存在回 404，键不成三段回 400。
func handleAdminBlockBytes(w http.ResponseWriter, r *http.Request, store *segment.Store) {
	key, err := blockKeyFromPath(r.URL.Path, "/bytes")
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	data, _, err := store.Get(key)
	if err != nil {
		if errors.Is(err, segment.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "get block failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

// handleAdminPutBlock 把请求体按原始块字节落盘（M4、D312）：三段键由调用方给出，
// 引擎侧是块序哈希，不按块字节内容重算；该端点只供实验夹具复制块，日志标 debug。
func handleAdminPutBlock(w http.ResponseWriter, r *http.Request, store *segment.Store, log *telemetry.Logger) {
	key, err := blockKeyFromPath(r.URL.Path, "")
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	data, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read block body failed", http.StatusBadRequest)
		return
	}
	seq, _, err := store.Put(key, data)
	if err != nil {
		if errors.Is(err, segment.ErrBadPutLength) || errors.Is(err, segment.ErrBadKey) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		http.Error(w, "put block failed", http.StatusInternalServerError)
		return
	}
	log.Info("admin block put debug=true", telemetry.Fields{
		SegmentSeq: seq,
		Bytes:      int64(len(data)),
		Result:     "debug_put",
		Layer:      "local",
	})
	writeJSON(w, http.StatusOK, adminPutResult{BlockKey: key, SegmentSeq: seq, BlockBytes: int64(len(data))})
}

// handleAdminSink 触发本地角色的下沉入口（M4、D312）：block_key 取三段键规范形态，
// sink 未接线（远端角色或未配置入口）时回 409 并说明角色不允许。
func handleAdminSink(w http.ResponseWriter, r *http.Request, opts adminOptions) {
	raw := r.URL.Query().Get("block_key")
	if _, err := block.ParseKey(raw); err != nil {
		http.Error(w, "block_key must be a canonical block key: "+err.Error(), http.StatusBadRequest)
		return
	}
	key := raw
	if opts.sink == nil {
		role := opts.role
		if role == "" {
			role = "local"
		}
		http.Error(w, "sink not allowed for role "+role, http.StatusConflict)
		return
	}
	opts.sink(key)
	writeJSON(w, http.StatusAccepted, adminSinkResult{BlockKey: key, Result: "accepted"})
}

// handleAdminRing 返回角色与环参数：本地角色 members 为空、rf 与 min_ack 为 0。
func handleAdminRing(w http.ResponseWriter, opts adminOptions) {
	role := opts.role
	if role == "" {
		role = "local"
	}
	members := opts.members
	if members == nil {
		members = []string{}
	}
	writeJSON(w, http.StatusOK, adminRing{
		Role:              role,
		Members:           members,
		ReplicationFactor: opts.replicationFactor,
		MinAck:            opts.minAck,
		RemoteEntryCount:  opts.remoteEntryCount,
	})
}

// blockKeyFromPath 取 `/admin/blocks/` 与可选后缀之间的三段键规范形态（M4、D312），
// 路径里的键已由 net/http 解码，解不出三段时回错误由调用方按 400 拒绝。
func blockKeyFromPath(path, suffix string) (string, error) {
	key := strings.TrimPrefix(path, "/admin/blocks/")
	if suffix != "" {
		key = strings.TrimSuffix(key, suffix)
	}
	if key == "" {
		return "", errors.New("block key is required")
	}
	if _, err := block.ParseKey(key); err != nil {
		return "", err
	}
	return key, nil
}

// handleAdminDelete 按三段键显式释放（D276、D277、D312），重复删除返回 deleted=false；
// 释放成功后同步清读缓存（D293），后续读不再命中旧数据。
func handleAdminDelete(w http.ResponseWriter, r *http.Request, store *segment.Store, readCache *cache.LRU) {
	key, err := blockKeyFromPath(r.URL.Path, "")
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	seq, deleted := store.DropBlock(key, segment.ReasonExplicitRelease)
	// 显式释放后同一键不再服务：段文件没有该块、缓存可能持有回源读回的字节，
	// 两种情况都从读缓存移除（D293）。
	if readCache != nil {
		readCache.Remove(key)
	}
	writeJSON(w, http.StatusOK, adminDeleteResult{Deleted: deleted, SegmentSeq: seq})
}

// handleAdminStats 返回容量、登记统计与进程内计数（D276、D279），并带迁移分组
// （D282）。
func handleAdminStats(w http.ResponseWriter, store *segment.Store, migration migrationProvider) {
	s := store.Stats()
	c := store.Snapshot()
	var mig adminMigrationCounters
	if migration != nil {
		mig = migration()
	}
	writeJSON(w, http.StatusOK, adminStats{
		CapacityBytes:    s.CapacityBytes,
		UsedSegments:     s.UsedSegments,
		TotalSegments:    s.TotalSegments,
		RegisteredBlocks: s.RegisteredBlocks,
		HighWater:        s.HighWater,
		Counters: adminCounters{
			Put:         adminPutCounters{Saved: c.PutSaved, Existing: c.PutExisting},
			Hit:         c.Hits,
			Miss:        c.Misses,
			Verify:      adminVerifyCounters{OK: c.VerifyOK, Fail: c.VerifyFail},
			TTLReleased: c.TTLReleased,
		},
		EvictByReason: c.EvictByReason,
		Migration:     mig,
	})
}

// handleAdminVerify 逐块校验并返回状态（D276、D312）：block_key 取三段键规范形态。
func handleAdminVerify(w http.ResponseWriter, r *http.Request, store *segment.Store) {
	key := r.URL.Query().Get("block_key")
	if _, err := block.ParseKey(key); err != nil {
		http.Error(w, "block_key must be a canonical block key: "+err.Error(), http.StatusBadRequest)
		return
	}
	res := store.VerifyBlock(key)
	writeJSON(w, http.StatusOK, adminVerify{BlockKey: res.BlockHash, Status: res.Status})
}

// handleAdminConfig 返回配置键生效值与来源条目：entries 由装配方在启动期构造
// （配置文件、--set 覆盖与 spec-file 三类来源），Secret 类值已在构造处脱敏。
func handleAdminConfig(w http.ResponseWriter, entries []config.Entry) {
	if entries == nil {
		entries = []config.Entry{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": entries})
}

// writeJSON 写 JSON 响应体（D276）。
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
