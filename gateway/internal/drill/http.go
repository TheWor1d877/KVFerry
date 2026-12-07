package drill

import (
	"encoding/json"
	"net/http"
	"strconv"
)

// Handler 服务 GET /drill-events：按查询参数 cursor（缺省 0，落盘文件字节偏移）返回
// 增量事件并经响应头 X-Drill-Cursor 附新游标，不清空不消费（D22）。
// cursor 负数或非整数回 400，落盘文件读取失败回 500，非 GET 回 405。
func Handler(b *Buffer) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		cursor := int64(0)
		if raw := r.URL.Query().Get("cursor"); raw != "" {
			parsed, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || parsed < 0 {
				http.Error(w, "invalid cursor", http.StatusBadRequest)
				return
			}
			cursor = parsed
		}

		events, next, err := b.SnapshotFrom(cursor)
		if err != nil {
			http.Error(w, "read drill events", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Drill-Cursor", strconv.FormatInt(next, 10))
		_ = json.NewEncoder(w).Encode(events)
	})
}
