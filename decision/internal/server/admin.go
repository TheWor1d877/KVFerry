package server

import (
	"encoding/json"
	"net/http"
	"sort"
	"strings"

	"github.com/TheWor1d877/KVFerry/decision/internal/index"
)

// indexAdminPath 是决策侧索引导出端点路径（D280）。
const indexAdminPath = "/admin/index"

// indexAdminResponse 是 GET /admin/index 的响应体（D280）：node 回显请求节点，
// hashes 为按前缀过滤后的块哈希升序，count 为返回条数。
type indexAdminResponse struct {
	Node   string   `json:"node"`
	Hashes []string `json:"hashes"`
	Count  int      `json:"count"`
}

// indexAdminHandler 导出节点登记索引（D280、D312）：GET /admin/index?node=&prefix=，
// node 必填为空回 400，prefix 按小写十六进制前缀过滤块哈希，hashes 升序；非 GET 回
// 405 并带 Allow 头，路径不符回 404。登记键为三段键，导出按块哈希取末段。
func indexAdminHandler(ix *index.Index) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != indexAdminPath {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		node := strings.TrimSpace(r.URL.Query().Get("node"))
		if node == "" {
			http.Error(w, "node is required", http.StatusBadRequest)
			return
		}
		prefix := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("prefix")))
		hashes := make([]string, 0)
		for _, key := range ix.Keys(node) {
			if prefix == "" || strings.HasPrefix(key.BlockHash, prefix) {
				hashes = append(hashes, key.BlockHash)
			}
		}
		sort.Strings(hashes)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(indexAdminResponse{
			Node:   node,
			Hashes: hashes,
			Count:  len(hashes),
		})
	})
}

// IndexAdminHandler 供 main 包装配索引导出端点（D280）。
func IndexAdminHandler(ix *index.Index) http.Handler {
	return indexAdminHandler(ix)
}
