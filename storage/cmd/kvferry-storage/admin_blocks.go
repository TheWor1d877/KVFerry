package main

import (
	"encoding/json"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/TheWor1d877/KVFerry/storage/internal/quota"
	"github.com/TheWor1d877/KVFerry/storage/internal/segment"
	"github.com/TheWor1d877/KVFerry/storage/internal/server"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// adminBlockItem 是管理面块列表的单条记录（D276）。
type adminBlockItem struct {
	BlockHash  string `json:"block_hash"`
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

// adminTenantUsage 是 GET /admin/stats 的租户配额行（D285）。
type adminTenantUsage struct {
	Tenant     string `json:"tenant"`
	UsedBytes  int64  `json:"used_bytes"`
	LimitBytes int64  `json:"limit_bytes"`
}

// tenantUsageProvider 返回按租户升序的配额行（D285）。
type tenantUsageProvider func() []adminTenantUsage

// adminOptions 是管理端点路由的可选装配项。
type adminOptions struct {
	migration    migrationProvider
	authRequired bool
	verifier     *server.TokenVerifier
	tenants      tenantUsageProvider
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
	Tenants          []adminTenantUsage     `json:"tenants"`
}

// adminVerify 是 GET /admin/verify 的响应体（D276）。
type adminVerify struct {
	BlockHash string `json:"block_hash"`
	Status    string `json:"status"`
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

// adminMuxWithOptions 装配管理端点路由（D276）：authRequired 为 true 时校验
// Bearer token（D283），tenants 提供 /admin/stats 的租户配额行（D285）。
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
			if !allowMethod(w, r, http.MethodDelete) {
				return
			}
			handleAdminDelete(w, r, store)
		case r.URL.Path == "/admin/stats":
			if !allowMethod(w, r, http.MethodGet) {
				return
			}
			handleAdminStats(w, store, opts.migration, opts.tenants)
		case r.URL.Path == "/admin/verify":
			if !allowMethod(w, r, http.MethodGet) {
				return
			}
			handleAdminVerify(w, r, store)
		default:
			http.NotFound(w, r)
		}
	})
	if !opts.authRequired {
		return handler
	}
	return adminAuthMiddleware(handler, opts.verifier)
}

// adminAuthMiddleware 校验 Authorization 头（D283）：token 缺失或不在白名单时
// 返回 401 JSON。
func adminAuthMiddleware(next http.Handler, verifier *server.TokenVerifier) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := server.ParseBearerToken(r.Header.Get("Authorization"))
		if _, ok := verifier.Verify(token); !ok {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthenticated"})
			return
		}
		next.ServeHTTP(w, r)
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

// handleAdminBlocks 按前缀、游标与条数返回块列表（D276）。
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
	blocks, err := store.ListByPrefix(q.Get("prefix"), q.Get("after"), limit)
	if err != nil {
		http.Error(w, "list blocks failed", http.StatusInternalServerError)
		return
	}
	items := make([]adminBlockItem, 0, len(blocks))
	for _, b := range blocks {
		items = append(items, adminBlockItem{
			BlockHash:  b.BlockHash,
			SegmentSeq: b.SegmentSeq,
			BlockBytes: b.BlockBytes,
		})
	}
	writeJSON(w, http.StatusOK, adminBlockList{Blocks: items, Count: len(items)})
}

// handleAdminDelete 按块哈希显式释放，重复删除返回 deleted=false（D276、D277）。
func handleAdminDelete(w http.ResponseWriter, r *http.Request, store *segment.Store) {
	hash := strings.TrimPrefix(r.URL.Path, "/admin/blocks/")
	if hash == "" {
		http.Error(w, "block hash is required", http.StatusBadRequest)
		return
	}
	seq, deleted := store.DropBlock(hash, segment.ReasonExplicitRelease)
	writeJSON(w, http.StatusOK, adminDeleteResult{Deleted: deleted, SegmentSeq: seq})
}

// handleAdminStats 返回容量、登记统计与进程内计数（D276、D279），并带迁移分组
// （D282）与租户配额行（D285）。
func handleAdminStats(w http.ResponseWriter, store *segment.Store, migration migrationProvider, tenants tenantUsageProvider) {
	s := store.Stats()
	c := store.Snapshot()
	var mig adminMigrationCounters
	if migration != nil {
		mig = migration()
	}
	var rows []adminTenantUsage
	if tenants != nil {
		rows = tenants()
	}
	if rows == nil {
		rows = []adminTenantUsage{}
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
		Tenants:       rows,
	})
}

// quotaTenantProvider 合并账本用量与配置上限，按租户升序输出（D285）。
func quotaTenantProvider(table *quota.Table, limits map[string]int64) tenantUsageProvider {
	return func() []adminTenantUsage {
		used := map[string]int64{}
		if table != nil {
			for _, entry := range table.Snapshot().Tenants {
				used[entry.Tenant] = entry.UsedBytes
			}
		}
		names := make([]string, 0, len(used)+len(limits))
		seen := map[string]bool{}
		for tenant := range used {
			names = append(names, tenant)
			seen[tenant] = true
		}
		for tenant := range limits {
			if !seen[tenant] {
				names = append(names, tenant)
			}
		}
		sort.Strings(names)
		rows := make([]adminTenantUsage, 0, len(names))
		for _, tenant := range names {
			rows = append(rows, adminTenantUsage{Tenant: tenant, UsedBytes: used[tenant], LimitBytes: limits[tenant]})
		}
		return rows
	}
}

// handleAdminVerify 逐块校验并返回状态（D276）。
func handleAdminVerify(w http.ResponseWriter, r *http.Request, store *segment.Store) {
	hash := r.URL.Query().Get("block_hash")
	if hash == "" {
		http.Error(w, "block_hash is required", http.StatusBadRequest)
		return
	}
	res := store.VerifyBlock(hash)
	writeJSON(w, http.StatusOK, adminVerify{BlockHash: res.BlockHash, Status: res.Status})
}

// writeJSON 写 JSON 响应体（D276）。
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
