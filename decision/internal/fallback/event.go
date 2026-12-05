package fallback

import (
	"encoding/json"
	"os"
	"sync"
)

// Event 是退回与降级事件表的一行（D86、D90）：退回进入与恢复各一条，判测量
// 异常记一条测量异常事件，表版本切换记一条切换事件（D188）。from_state、to_state
// 与 reason 取值对齐 9.1 打点表口径；consecutive 与 ratio 是测量异常的连续次数
// 与偏离倍数读数，其余事件为零；from_version 与 to_version 是切换行的切换前后
// 版本号（D188），其余事件为零值。
type Event struct {
	TimestampMs int64   `json:"timestamp_ms"` // 事件时刻，单调毫秒（R54）
	Kind        string  `json:"kind"`         // enter、recover、measurement_anomaly、table_switch（D86、D188）
	Reason      string  `json:"reason"`       // 退回三类取值与测量异常（D74、D75、D90）
	FromState   string  `json:"from_state"`   // 状态前后值（9.1 打点表）
	ToState     string  `json:"to_state"`
	DurationMs  int64   `json:"duration_ms"`  // 退回窗口时长，恢复事件填，其余为零
	Consecutive int     `json:"consecutive"`  // 测量异常连续次数读数（D90），其余为零
	Ratio       float64 `json:"ratio"`        // 测量异常偏离倍数读数（D90），其余为零
	FromVersion string  `json:"from_version"` // 表版本切换前版本号（D188），切换行携，其余为零值
	ToVersion   string  `json:"to_version"`   // 表版本切换后版本号（D188），切换行携，其余为零值
}

// EventWriter 是退回与降级事件表写入器（D86）：落盘文件为当轮目录的
// fallback.jsonl，路径由装置注入（D13）；未注入（nil）时事件只打点不落盘。
type EventWriter interface {
	Append(e Event) error
}

// FileWriter 是事件表的文件写入实现（D86）：path 为当轮 fallback.jsonl 的完整
// 文件路径，装置按轮目录注入；追加写 JSON 行，经互斥串行支持并发写入。
type FileWriter struct {
	mu   sync.Mutex
	path string
}

// NewFileWriter 建立事件表文件写入器（D86），path 为 fallback.jsonl 完整路径。
func NewFileWriter(path string) *FileWriter {
	return &FileWriter{path: path}
}

// Append 追加一行事件（D86）：写失败返回错误，由调用方打点不回错。
func (w *FileWriter) Append(e Event) error {
	line, err := json.Marshal(e)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	f, err := os.OpenFile(w.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.Write(append(line, '\n'))
	return err
}
