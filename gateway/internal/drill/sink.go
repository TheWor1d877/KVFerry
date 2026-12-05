package drill

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
)

// Sink 是演练事件落盘写入器：事件同步追加写 JSONL 文件并 Sync，文件是事件权威记录，
// /drill-events 的游标增量由该文件承担（R12、D22）。
type Sink struct {
	mu   sync.Mutex
	file *os.File
	path string
}

// OpenSink 打开演练事件落盘文件：父目录不存在时创建，文件不存在则创建，
// 已有内容原样保留，追加写不截断，事件文件随容器进程重启保留，Pod 重建即丢（R12、D16）。
func OpenSink(path string) (*Sink, error) {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create drill sink dir %s: %w", dir, err)
		}
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open drill sink %s: %w", path, err)
	}
	return &Sink{file: f, path: path}, nil
}

// Path 返回落盘文件路径（D16）。
func (s *Sink) Path() string {
	return s.path
}

// Append 把单条事件序列化为 JSON 行同步追加写文件并 Sync；
// 写失败或 Sync 失败打落盘失败 warn 并返回错误，调用方不重试（D22）。
func (s *Sink) Append(e Event) error {
	line, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("marshal drill event: %w", err)
	}
	line = append(line, '\n')

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.appendLine(line); err != nil {
		slog.Warn("drill event persist failed",
			"component", "gateway",
			"path", s.path,
			"error", err.Error(),
		)
		return err
	}
	return nil
}

// appendLine 在锁内执行单次整行追加与 Sync，O_APPEND 保证行边界完整（D22）。
func (s *Sink) appendLine(line []byte) error {
	if _, err := s.file.Write(line); err != nil {
		return fmt.Errorf("append drill event: %w", err)
	}
	if err := s.file.Sync(); err != nil {
		return fmt.Errorf("sync drill event file: %w", err)
	}
	return nil
}

// ReadFrom 从字节偏移 cursor 起读完整事件行，返回增量事件与新游标；文件只读取不改动（D22）。
// 新游标取本次返回的最后一个完整事件行的结束偏移；无完整行时返回空切片并保持 cursor 不变；
// 不完整尾行不返回也不越过，留待该行补全后读取。
func (s *Sink) ReadFrom(cursor int64) ([]Event, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	info, err := s.file.Stat()
	if err != nil {
		return nil, cursor, fmt.Errorf("stat drill event file: %w", err)
	}
	size := info.Size()
	if cursor >= size {
		return []Event{}, cursor, nil
	}

	raw := make([]byte, size-cursor)
	n, err := s.file.ReadAt(raw, cursor)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, cursor, fmt.Errorf("read drill event file: %w", err)
	}
	raw = raw[:n]

	events := []Event{}
	next := cursor
	for len(raw) > 0 {
		idx := bytes.IndexByte(raw, '\n')
		if idx < 0 {
			break
		}
		line := bytes.TrimSpace(raw[:idx])
		raw = raw[idx+1:]
		next = size - int64(len(raw))
		if len(line) == 0 {
			continue
		}
		var e Event
		if err := json.Unmarshal(line, &e); err != nil {
			return nil, cursor, fmt.Errorf("parse drill event line ending at %d: %w", next, err)
		}
		events = append(events, e)
	}
	return events, next, nil
}

// Close 关闭落盘文件句柄（D22）。
func (s *Sink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.file.Close(); err != nil {
		return fmt.Errorf("close drill sink %s: %w", s.path, err)
	}
	return nil
}
