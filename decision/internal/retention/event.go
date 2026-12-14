// 驱逐事件表记账（D86、D129）：逐出的保留动作、层级与置信档记入驱逐事件表，
// 写入方为记录链路。事件落当轮目录 evict.jsonl，与决策记录及退回、违约、升温
// 三张清单分开写入（D86）；写入器未注入时事件只打点不落盘。
package retention

import (
	"encoding/json"
	"os"
	"sync"

	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
)

// KindRetention 是驱逐事件表保留决策行的类型取值（D129）。
const KindRetention = "retention"

// Event 是驱逐事件表的一行（D86、D129）：逐出的保留动作、层级与置信档，另携
// 会话编号与块三段键（布局、分片三元组、块哈希）定位行，动作与置信档取决策
// 输出的日志口径；timestamp_ms 是清单行通用时刻列（D86 各表同口径），丢弃输出
// 不落层级（D76）。三段键进事件表供跨布局、跨分片对账，裸哈希不再单独成列。
type Event struct {
	TimestampMs int64  `json:"timestamp_ms"`
	Kind        string `json:"kind"` // retention（D129）
	SessionID   string `json:"session_id"`
	LayoutID    string `json:"layout_id"`
	PPRank      uint32 `json:"pp_rank"`
	DCPRank     uint32 `json:"dcp_rank"`
	TPRank      uint32 `json:"tp_rank"`
	BlockHash   string `json:"block_hash"`
	Action      string `json:"action"`
	Layer       string `json:"layer"`
	Confidence  string `json:"confidence"`
}

// Writer 是驱逐事件表写入器注入口（D86）：未注入（nil）时事件只打点不落盘。
type Writer interface {
	Append(e Event) error
}

// FileWriter 是驱逐事件表的文件写入实现（D86）：path 为当轮 evict.jsonl 的
// 完整文件路径，装置按轮目录注入；追加写 JSON 行，经互斥串行支持并发写入。
type FileWriter struct {
	mu   sync.Mutex
	path string
}

// NewFileWriter 建立驱逐事件表文件写入器（D86），path 为 evict.jsonl 完整路径。
func NewFileWriter(path string) *FileWriter {
	return &FileWriter{path: path}
}

// Append 追加一行驱逐事件（D86）：写失败返回错误，由调用方打点不回错。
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

// Log 驱逐事件打点（D86）：清单写入器未注入时事件只打点不落盘，写入失败同样
// 打点；保留决策是常规动作，打点取 Info 级。
func Log(l *telemetry.Logger, e Event, err error) {
	fields := telemetry.Fields{
		Session: e.SessionID,
		Reason:  e.Action,
		Result:  "ok",
	}
	if err != nil {
		fields.Result = "error"
	}
	l.Info("retention decision", fields)
}
