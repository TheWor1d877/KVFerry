package promise

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/TheWor1d877/KVFerry/decision/internal/telemetry"
)

// 拉取计数指标短名（D207）：构造时补 kferry_decision_ 前缀。
const fetchCounterName = "promise_fetch_total"

// Fetcher 是违约事件拉取口（D189）：按事件文件字节偏移游标返回 promise.jsonl
// 增量事件，只读不改事件文件，无消费者拉取时事件留存文件不丢。游标口径（D206）：
// 请求游标到文件末尾最后一个完整行之间为增量，新游标取最后一个完整事件行的结束
// 字节偏移，不完整尾行不返回也不越过，无增量时游标保持请求值；重复 GET 幂等返回
// 同一增量，服务端不保存游标。Fetcher 实现 http.Handler，挂 admin ServeMux
// /promise-events（D189、D206）。
type Fetcher struct {
	path    string
	log     *telemetry.Logger
	fetches *prometheus.CounterVec
}

// FetcherOption 是拉取口装配选项。
type FetcherOption func(*Fetcher)

// WithFetchLog 注入日志器：每次拉取请求收尾打拉取口访问打点。
func WithFetchLog(l *telemetry.Logger) FetcherOption {
	return func(f *Fetcher) { f.log = l }
}

// WithFetchMetrics 注入指标注册器（D207）：拉取计数经它登记，未注入不登记、
// 不计数，业务行为不变。
func WithFetchMetrics(m *telemetry.Metrics) FetcherOption {
	return func(f *Fetcher) {
		f.fetches = m.NewCounter(fetchCounterName,
			"违约事件拉取口访问计数（D207），result 标签取 ok、invalid、error", "result")
	}
}

// NewFetcher 建立违约事件拉取口（D189），path 为事件清单 promise.jsonl 完整
// 路径，与违约事件清单写入器同路径（D206）。
func NewFetcher(path string, opts ...FetcherOption) *Fetcher {
	f := &Fetcher{path: path}
	for _, opt := range opts {
		opt(f)
	}
	return f
}

// ReadFrom 从字节偏移 cursor 起读完整事件行，返回增量事件与新游标；文件只读取
// 不改动（D189）。新游标取本次返回的最后一个完整事件行的结束偏移；无完整行时
// 返回空切片并保持 cursor 不变；不完整尾行不返回也不越过，留待该行补全后读取。
// 事件文件不存在按空增量返回（D206），其余打开或读取失败返回错误。
func (f *Fetcher) ReadFrom(cursor int64) ([]Event, int64, error) {
	file, err := os.Open(f.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []Event{}, cursor, nil
		}
		return nil, cursor, fmt.Errorf("open promise events %s: %w", f.path, err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, cursor, fmt.Errorf("stat promise events %s: %w", f.path, err)
	}
	size := info.Size()
	if cursor >= size {
		return []Event{}, cursor, nil
	}
	raw := make([]byte, size-cursor)
	n, err := file.ReadAt(raw, cursor)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, cursor, fmt.Errorf("read promise events %s: %w", f.path, err)
	}
	raw = raw[:n]

	// 游标只落在完整行边界（D206）：增量截止到最后一个换行符，其后的不完整
	// 尾行留给下一次拉取。
	end := bytes.LastIndexByte(raw, '\n')
	if end < 0 {
		return []Event{}, cursor, nil
	}
	region := raw[:end+1]
	events := []Event{}
	next := cursor
	rest := region
	for len(rest) > 0 {
		idx := bytes.IndexByte(rest, '\n')
		if idx < 0 {
			break
		}
		line := bytes.TrimSpace(rest[:idx])
		rest = rest[idx+1:]
		next = cursor + int64(len(region)-len(rest))
		if len(line) == 0 {
			continue
		}
		var e Event
		if err := json.Unmarshal(line, &e); err != nil {
			return nil, cursor, fmt.Errorf("parse promise event line ending at %d: %w", next, err)
		}
		events = append(events, e)
	}
	return events, next, nil
}

// ServeHTTP 处理拉取请求（D206）：GET 按查询参数 cursor 返回增量事件行 JSON
// 数组并经响应头 X-Promise-Cursor 附新游标；cursor 负数或非整数回 400，事件文件
// 读取失败回 500，非 GET 回 405。每次请求收尾打拉取口访问打点并计拉取计数
// （D207）。
func (f *Fetcher) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	observe := func(result, reason string, entries int) {
		if f.fetches != nil {
			f.fetches.WithLabelValues(result).Inc()
		}
		if f.log != nil {
			f.log.Info("promise fetch", telemetry.Fields{
				Entries:    int64(entries),
				DurationMs: time.Since(start).Milliseconds(),
				Result:     result,
				Reason:     reason,
			})
		}
	}
	if r.Method != http.MethodGet {
		observe("invalid", "method not allowed", 0)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	cursor := int64(0)
	if raw := r.URL.Query().Get("cursor"); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || parsed < 0 {
			observe("invalid", "invalid cursor", 0)
			http.Error(w, "invalid cursor", http.StatusBadRequest)
			return
		}
		cursor = parsed
	}
	events, next, err := f.ReadFrom(cursor)
	if err != nil {
		observe("error", err.Error(), 0)
		http.Error(w, "read promise events", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Promise-Cursor", strconv.FormatInt(next, 10))
	_ = json.NewEncoder(w).Encode(events)
	observe("ok", "", len(events))
}
