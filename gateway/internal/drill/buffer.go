package drill

import "sync"

// Buffer 是演练事件出口：Record 把事件同步追加落盘并放进内存转发窗口，
// 保留窗口由落盘文件承担，游标增量从落盘文件读取（D22、R12）。
type Buffer struct {
	mu       sync.Mutex
	capacity int
	events   []Event
	sink     *Sink
}

func NewBuffer(capacity int) *Buffer {
	if capacity < 0 {
		capacity = 0
	}
	return &Buffer{capacity: capacity}
}

// Attach 挂载落盘写入器，挂载后每条事件在进内存转发窗口的同时同步追加落盘（R12）。
func (b *Buffer) Attach(sink *Sink) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sink = sink
}

// Record 非阻塞追加：事件先同步追加落盘，落盘失败由写入器打 warn 不阻断记录，
// 再进内存转发窗口，窗口满时丢弃最旧一条，容量为 0 时只落盘不占窗口（D22）。
func (b *Buffer) Record(e Event) {
	b.mu.Lock()
	sink := b.sink
	b.mu.Unlock()

	if sink != nil {
		_ = sink.Append(e)
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.capacity == 0 {
		return
	}
	if len(b.events) < b.capacity {
		b.events = append(b.events, e)
		return
	}
	copy(b.events, b.events[1:])
	b.events[len(b.events)-1] = e
}

// Snapshot 返回内存转发窗口全部事件的拷贝并清空，空窗口返回非 nil 空切片（D22）。
func (b *Buffer) Snapshot() []Event {
	b.mu.Lock()
	defer b.mu.Unlock()

	out := make([]Event, len(b.events))
	copy(out, b.events)
	b.events = b.events[:0]
	return out
}

// SnapshotFrom 按消费方持有的字节偏移游标从落盘文件返回增量事件与新游标，
// 不清空不消费，无增量返回非 nil 空切片；游标语义见 Sink.ReadFrom（D22）。
func (b *Buffer) SnapshotFrom(cursor int64) ([]Event, int64, error) {
	b.mu.Lock()
	sink := b.sink
	b.mu.Unlock()

	if sink == nil {
		return []Event{}, cursor, nil
	}
	return sink.ReadFrom(cursor)
}
