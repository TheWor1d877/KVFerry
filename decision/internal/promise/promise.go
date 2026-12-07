// Package promise 实现承诺违约事件与违约事件清单（D126、D189）：用户请求带
// must_fetch 策略时，取回失败退回重算构成承诺违约。事件落违约事件清单
// promise.jsonl，与决策记录及退回、驱逐、升温三张事件表分开写入（D86），写入
// 器未注入时事件只打点不落盘。事件留存文件供拉取口只读增量采集（D189）：拉取
// 口按文件字节偏移游标返回增量事件，只读不改事件文件，无消费者拉取时事件留存
// 文件不丢；采集侧按游标断点续读（R121）。
package promise

import (
	"encoding/json"
	"os"
	"sync"

	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
)

// 事件类型与承诺类型取值（D126）。
const (
	KindMissed       = "promise_missed"
	PromiseMustFetch = "must_fetch"
)

// 违约原因枚举取值（D126）：期限错过与存储不可达由回填侧细分，本次决策侧
// 可判定的是表缺失退回、形态不可取回与 bypass 注入三类。
const (
	ReasonDeadlineMissed     = "deadline_missed"      // 期限错过
	ReasonStorageUnreachable = "storage_unreachable"  // 存储不可达
	ReasonTableMissing       = "table_missing"        // 表缺失退回
	ReasonFormNotRetrievable = "form_not_retrievable" // 形态不可取回
	ReasonBypassInject       = "bypass_inject"        // bypass 注入
)

// Event 是承诺违约事件的一行（D126）：事件类型 promise_missed，携 session_id
// 与 request_id、承诺类型、违约原因、重算代价、表版本与档位。重算代价记重算
// token 数，按命中段块数乘单块 token 数折算；档位记当次决策档位读数，回填侧
// 触发时无副本标识记零。timestamp_ms 是清单行通用时刻列（D86 各表同口径）。
type Event struct {
	TimestampMs     int64  `json:"timestamp_ms"`
	Kind            string `json:"kind"` // promise_missed（D126）
	SessionID       string `json:"session_id"`
	RequestID       string `json:"request_id"`
	Promise         string `json:"promise"` // 承诺类型，must_fetch（D126）
	Reason          string `json:"reason"`  // 违约原因枚举（D126）
	RecomputeTokens int64  `json:"recompute_tokens"`
	TableVersion    string `json:"table_version"`
	GearBlocks      int64  `json:"gear_blocks"`
	FullBlocks      int64  `json:"full_blocks"`
}

// Writer 是违约事件清单写入器注入口（D126）：未注入（nil）时事件只打点不落盘。
type Writer interface {
	Append(e Event) error
}

// FileWriter 是违约事件清单的文件写入实现（D126）：path 为当轮 promise.jsonl
// 的完整文件路径，装置按轮目录注入；追加写 JSON 行，经互斥串行支持并发写入。
// 拉取口（Fetcher）读同一文件（D189），写入与拉取只经文件衔接。
type FileWriter struct {
	mu   sync.Mutex
	path string
}

// NewFileWriter 建立违约事件清单文件写入器（D126），path 为 promise.jsonl 完整路径。
func NewFileWriter(path string) *FileWriter {
	return &FileWriter{path: path}
}

// Append 追加一行违约事件（D126）：写失败返回错误，由调用方打点不回错。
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

// Log 违约事件打点（D126）：清单写入器未注入时事件只打点不落盘，写入失败同样打点。
func Log(l *telemetry.Logger, e Event, err error) {
	fields := telemetry.Fields{
		Session:   e.SessionID,
		RequestID: e.RequestID,
		Reason:    e.Reason,
		Result:    "ok",
	}
	if err != nil {
		fields.Result = "error"
	}
	l.Warn("promise missed", fields)
}
