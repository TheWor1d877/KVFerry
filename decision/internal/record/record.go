// Package record 实现决策记录的写入与回填（D84、D93）。
package record

import (
	"encoding/json"
	"os"
	"strings"
	"sync"

	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
)

// 决策动作的记录取值，与决策查询响应的动作枚举一一对应（D68）。
const (
	ActionRetrieve       = "retrieve"
	ActionRecompute      = "recompute"
	ActionNotRetrievable = "not_retrievable"
)

// 动作来源的记录取值（D125）：正常决策记 arbiter，force_action 旁路记 bypass。
const (
	SourceArbiter = "arbiter"
	SourceBypass  = "bypass"
)

// 取回结果成败的记录取值（D85）：回填时随成败字段写入，空值表示未回填。
const (
	FetchStatusSuccess = "success"
	FetchStatusFailed  = "failed"
)

// Record 是决策记录的字段全集（D84）：决策时写完整一行，实际取回完成时刻、
// TTFT 与取回产出标记三字段为空值（D93），回填后填值重写（D85、D107）。触发
// 时点与完成时刻同取单调毫秒（R54）。动作来源随决策写入（D125），must_fetch
// 策略标记随决策写入（D126），取回结果成败回填时写入（D85）。
type Record struct {
	Session      string  `json:"session"`
	RequestID    string  `json:"request_id"`
	HitDepth     int64   `json:"hit_depth"`
	Layer        string  `json:"layer"`
	PathRow      string  `json:"path_row"` // 行来源（D84、D183）：首组来源层对应的表行路径键，无块列表留空
	Action       string  `json:"action"`
	Reason       string  `json:"reason"`
	RetrieveSec  float64 `json:"retrieve_sec"`
	RecomputeSec float64 `json:"recompute_sec"`
	TriggerMs    int64   `json:"trigger_ms"`
	Confidence   string  `json:"confidence"`
	TableVersion string  `json:"table_version"`
	Source       string  `json:"source"`     // 动作来源（D125）：arbiter 或 bypass
	MustFetch    bool    `json:"must_fetch"` // must_fetch 策略标记（D126）
	CompletedMs  *int64  `json:"completed_ms"`
	TTFTMs       *int64  `json:"ttft_ms"`
	FetchOk      *bool   `json:"fetch_ok"`
	FetchStatus  *string `json:"fetch_status"` // 取回结果成败（D85），空值未回填
}

// Option 注入 Writer 依赖。
type Option func(*Writer)

// WithLog 注入日志器，回填未命中请求 id 时打点用（D85、R55）。
func WithLog(l *telemetry.Logger) Option {
	return func(w *Writer) { w.log = l }
}

// Writer 是决策记录的单一写入方（R55）：路径来自 KVFERRY_DECISION_RECORD_PATH
// （D93），文件读写经互斥串行，支持多请求并发回填。
type Writer struct {
	mu   sync.Mutex
	path string
	log  *telemetry.Logger
}

// Open 建立决策记录写入器（D93）：path 为当轮 decision.jsonl 的完整文件路径。
// 打开时以 O_TRUNC 截断一次，清掉同一轮目录复用时残留的旧轮记录（P11）；
// 之后的 Add 仍按 O_APPEND 追加，Update 的整文件重写语义不变。
func Open(path string, opts ...Option) (*Writer, error) {
	w := &Writer{path: path, log: telemetry.New()}
	for _, opt := range opts {
		opt(w)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	return w, nil
}

// Add 在决策时追加完整一行（D93）：实际取回完成时刻、TTFT、取回产出标记与
// 取回结果成败写空值，调用方传入的同类取值不落盘。
func (w *Writer) Add(rec Record) error {
	rec.CompletedMs, rec.TTFTMs, rec.FetchOk, rec.FetchStatus = nil, nil, nil, nil
	line, err := json.Marshal(rec)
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

// Update 按请求 id 定位重写该行（D85、D93）：填实际取回完成时刻、TTFT、取回
// 产出标记与取回结果成败四字段（D107、D85），其余字段保持原值，保持每请求一条
// （D8）。成败取值为空串时该字段写空值（调用方未携带按旧口径，D85）。未找到
// 请求 id 时打点不报错（D85、R55）。
func (w *Writer) Update(requestID string, completedMs, ttftMs int64, fetchOk bool, fetchStatus string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	data, err := os.ReadFile(w.path)
	if err != nil {
		if os.IsNotExist(err) {
			w.miss(requestID)
			return nil
		}
		return err
	}
	rewritten := make([]string, 0, 16)
	found := false
	for _, line := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec Record
		if json.Unmarshal([]byte(line), &rec) != nil || rec.RequestID != requestID {
			rewritten = append(rewritten, line)
			continue
		}
		rec.CompletedMs, rec.TTFTMs, rec.FetchOk = &completedMs, &ttftMs, &fetchOk
		if fetchStatus != "" {
			rec.FetchStatus = &fetchStatus
		}
		b, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		rewritten = append(rewritten, string(b))
		found = true
	}
	if !found {
		w.miss(requestID)
		return nil
	}
	return rewrite(w.path, rewritten)
}

// Lookup 按请求 id 读回记录行（D126）：承诺违约回填触发经它取该请求的会话、
// must_fetch 标记与表版本；未找到返回 false，读失败同 false。
func (w *Writer) Lookup(requestID string) (Record, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	data, err := os.ReadFile(w.path)
	if err != nil {
		return Record{}, false
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var rec Record
		if json.Unmarshal([]byte(line), &rec) != nil {
			continue
		}
		if rec.RequestID == requestID {
			return rec, true
		}
	}
	return Record{}, false
}

func (w *Writer) miss(requestID string) {
	w.log.Warn("decision record update miss", telemetry.Fields{
		RequestID: requestID,
		Result:    "miss",
	})
}

// rewrite 经临时文件整体替换落盘，避免写一半损坏记录文件。
func rewrite(path string, lines []string) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	for _, line := range lines {
		if _, err := f.WriteString(line + "\n"); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
