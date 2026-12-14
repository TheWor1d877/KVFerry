package segment

import (
	"bytes"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/internal/pin"
	"github.com/TheWor1d877/KVFerry/storage/internal/spec"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

func testSpec() spec.KVCacheSpec {
	return spec.KVCacheSpec{BlockBytes: 64, KVPrecision: "fp16", BytesPerToken: 8, AlignmentPad: 128}
}

type recorder struct {
	events []string
}

func (r *recorder) record(name string) {
	r.events = append(r.events, name)
}

func openTestStore(t *testing.T, dir string, capacity int64, rec *recorder) *Store {
	t.Helper()
	opts := Options{
		Log: telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {}),
	}
	if rec != nil {
		opts.Emit = func(e Event) { rec.record(e.Kind) }
		opts.AfterSync = func() { rec.record("sync") }
	}
	s, err := Open(dir, "node-1", testSpec(), capacity, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestFileHeaderSpecAndSegmentOffset(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 256*4, nil)
	if got := s.SegmentSize(); got != 256 {
		t.Errorf("segment size = %d, want 256 (alignUp(71+92+64, 128))", got)
	}
	if got := s.TotalSegments(); got != 4 {
		t.Errorf("total segments = %d, want 4", got)
	}

	// 文件头落盘：重开时口径与段数逐项一致才成功。
	s.Close()
	s2, err := Open(dir, "node-1", testSpec(), 256*4, Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()

	// 口径不一致按错误拒绝（清空重建不在本层）。
	other := testSpec()
	other.BlockBytes = 128
	if _, err := Open(dir, "node-1", other, 256*4, Options{}); !errors.Is(err, ErrFileHeaderMismatch) {
		t.Errorf("spec mismatch should be rejected, got %v", err)
	}
}

func TestPutGetByOffset(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 256*4, nil)

	data := make([]byte, 64)
	for i := range data {
		data[i] = byte(i)
	}
	seq, isNew, err := s.Put(testKeyStr("hash-a"), data)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if seq != 0 || !isNew {
		t.Errorf("put = seq %d isNew %v, want 0 true", seq, isNew)
	}

	wantOffset := FileHeaderSize + seq*s.SegmentSize()
	if wantOffset != FileHeaderSize {
		t.Errorf("first segment offset = %d, want %d", wantOffset, FileHeaderSize)
	}

	got, gseq, err := s.Get(testKeyStr("hash-a"))
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if gseq != seq {
		t.Errorf("get seq = %d, want %d", gseq, seq)
	}
	if !bytes.Equal(got, data) {
		t.Error("read back bytes differ")
	}

	// 同键覆写复用原段号，位图不变。
	seq2, isNew2, err := s.Put(testKeyStr("hash-a"), data)
	if err != nil || seq2 != seq || isNew2 {
		t.Errorf("overwrite = seq %d isNew %v err %v, want same seq false nil", seq2, isNew2, err)
	}

	// 段号定位数据区按偏移读写：段偏移公式与文件布局一致。
	off := FileHeaderSize + seq*s.SegmentSize()
	if _, err := s.f.Seek(0, 0); err != nil {
		t.Fatalf("seek: %v", err)
	}
	hbuf := make([]byte, HeaderSize)
	if _, err := s.f.ReadAt(hbuf, off); err != nil {
		t.Fatalf("read header: %v", err)
	}
	h, err := Decode(hbuf)
	if err != nil || h.State != StateWritten || h.Key.Canonical() != testKeyStr("hash-a") {
		t.Errorf("header at offset = %+v err %v", h, err)
	}
}

func TestPutGetRejectsTamperedData(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 256*4, nil)
	data := make([]byte, 64)
	if _, _, err := s.Put(testKeyStr("hash-a"), data); err != nil {
		t.Fatalf("put: %v", err)
	}
	off := int64(FileHeaderSize + HeaderSize)
	if err := os.WriteFile(dir+"/probe", nil, 0o600); err != nil {
		t.Fatalf("probe: %v", err)
	}
	f, err := os.OpenFile(dir+"/blocks.dat", os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("open file: %v", err)
	}
	defer f.Close()
	if _, err := f.WriteAt([]byte{0xFF}, off); err != nil {
		t.Fatalf("tamper: %v", err)
	}
	_, _, err = s.Get(testKeyStr("hash-a"))
	if !errors.Is(err, ErrCRCMismatch) {
		t.Errorf("tampered read = %v, want DataLoss", err)
	}
}

func TestFsyncBeforeEvent(t *testing.T) {
	dir := t.TempDir()
	rec := &recorder{}
	s := openTestStore(t, dir, 256*4, rec)
	data := make([]byte, 64)
	if _, _, err := s.Put(testKeyStr("hash-a"), data); err != nil {
		t.Fatalf("put: %v", err)
	}
	if len(rec.events) != 2 {
		t.Fatalf("recorded events = %v, want [sync register]", rec.events)
	}
	if rec.events[0] != "sync" || rec.events[1] != "register" {
		t.Errorf("order = %v, want fsync before emit", rec.events)
	}
}

func TestTornWriteRecovery(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 256*4, nil)
	data := make([]byte, 64)
	if _, _, err := s.Put(testKeyStr("hash-a"), data); err != nil {
		t.Fatalf("put: %v", err)
	}
	s.Close()

	// 模拟掉电：段头状态停在写入中、CRC 未写全。
	f, err := os.OpenFile(dir+"/blocks.dat", os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	torn := Header{Key: testKey("hash-a"), SegmentSeq: 0, BlockBytes: 64, State: StateWriting, DataCRC: 0}
	buf := make([]byte, HeaderSize)
	if err := torn.Encode(buf); err != nil {
		t.Fatalf("encode: %v", err)
	}
	if _, err := f.WriteAt(buf, FileHeaderSize); err != nil {
		t.Fatalf("write torn header: %v", err)
	}
	f.Close()

	s2, err := Open(dir, "node-1", testSpec(), 256*4, Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()
	if _, _, err := s2.Get(testKeyStr("hash-a")); !errors.Is(err, ErrNotFound) {
		t.Errorf("torn block should be absent from index, got %v", err)
	}
	seq, ok := s2.bm.Allocate()
	if !ok || seq != 0 {
		t.Errorf("torn segment should return to bitmap, allocate = %d ok=%v", seq, ok)
	}
}

func TestReconcileBitmapHeaderAuthority(t *testing.T) {
	bm := NewBitmap(4)
	bm.Mark(1)
	heads := []Header{
		{Key: testKey("hash-a"), State: StateWritten},
		{Key: testKey("hash-b"), State: StateEmpty},
		{Key: testKey("hash-c"), State: StateWritten},
		{Key: testKey(""), State: StateEmpty},
	}
	bad := []bool{false, false, true, false}
	index := ReconcileBitmap(bm, heads, bad)
	if bm.IsOccupied(1) {
		t.Error("occupied bitmap bit with empty segment header should be released")
	}
	if !bm.IsOccupied(0) {
		t.Error("written segment with unmarked bitmap bit should be marked")
	}
	if bm.IsOccupied(2) {
		t.Error("bad segment should be released")
	}
	if _, ok := index[testKeyStr("hash-a")]; !ok {
		t.Error("written segment should be indexed")
	}
	if _, ok := index[testKeyStr("hash-b")]; ok {
		t.Error("empty segment should not be indexed")
	}
	if len(index) != 1 {
		t.Errorf("index size = %d, want 1", len(index))
	}

	// 撕裂写状态按损坏处理。
	bm2 := NewBitmap(2)
	bm2.Mark(0)
	heads2 := []Header{{Key: testKey("hash-t"), State: StateWriting}, {}}
	bad2 := []bool{false, false}
	ReconcileBitmap(bm2, heads2, bad2)
	if bm2.IsOccupied(0) {
		t.Error("torn segment should be treated as corrupt and released")
	}
}

func TestReopenRebuildsIndex(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 256*4, nil)
	a := make([]byte, 64)
	b := make([]byte, 64)
	b[0] = 1
	if _, _, err := s.Put(testKeyStr("hash-a"), a); err != nil {
		t.Fatalf("put a: %v", err)
	}
	if _, _, err := s.Put(testKeyStr("hash-b"), b); err != nil {
		t.Fatalf("put b: %v", err)
	}
	s.Close()

	s2, err := Open(dir, "node-1", testSpec(), 256*4, Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()
	gotA, _, err := s2.Get(testKeyStr("hash-a"))
	if err != nil || !bytes.Equal(gotA, a) {
		t.Errorf("get a after reopen = %v err %v", gotA, err)
	}
	gotB, _, err := s2.Get(testKeyStr("hash-b"))
	if err != nil || !bytes.Equal(gotB, b) {
		t.Errorf("get b after reopen = %v err %v", gotB, err)
	}
	if s2.HighWater() != 2 {
		t.Errorf("high water = %d, want 2", s2.HighWater())
	}
}

func TestNoFreeSegment(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 256, nil)
	data := make([]byte, 64)
	if _, _, err := s.Put(testKeyStr("hash-a"), data); err != nil {
		t.Fatalf("put: %v", err)
	}
	_, _, err := s.Put(testKeyStr("hash-b"), data)
	if !errors.Is(err, ErrNoFreeSegment) {
		t.Errorf("put on full store = %v, want ErrNoFreeSegment", err)
	}
	// 被拒的块不占段：原块仍可读。
	if _, _, err := s.Get(testKeyStr("hash-a")); err != nil {
		t.Errorf("existing block should survive, err %v", err)
	}
}

func TestPutLengthGuard(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 256*4, nil)
	if _, _, err := s.Put(testKeyStr("hash-a"), make([]byte, 32)); !errors.Is(err, ErrBadPutLength) {
		t.Errorf("half block put = %v, want ErrBadPutLength", err)
	}
	if _, _, err := s.Put("", make([]byte, 64)); !errors.Is(err, ErrBadPutLength) {
		t.Errorf("empty hash put = %v, want ErrBadPutLength", err)
	}
}

// ---------- 水位驱逐与 pin 接入 ----------

type staticPins map[string]bool

func (p staticPins) Pinned(h string) bool { return p[h] }

type evRec struct {
	mu      sync.Mutex
	events  []Event
	onEvict func(Event)
}

func (r *evRec) emit(e Event) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
	if e.Kind == "evict" && r.onEvict != nil {
		r.onEvict(e)
	}
}

func (r *evRec) snapshot() []Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Event(nil), r.events...)
}

func (r *evRec) count(kind string) int {
	n := 0
	for _, e := range r.snapshot() {
		if e.Kind == kind {
			n++
		}
	}
	return n
}

type logRec struct {
	mu     sync.Mutex
	msgs   []string
	fields []telemetry.Fields
}

func (c *logRec) record(level, msg string, f telemetry.Fields, line []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.msgs = append(c.msgs, msg)
	c.fields = append(c.fields, f)
}

func (c *logRec) count(msg string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, m := range c.msgs {
		if m == msg {
			n++
		}
	}
	return n
}

func openStoreFull(t *testing.T, dir string, capacity int64, watermark int, pins PinView, rec *evRec, logs *logRec) *Store {
	t.Helper()
	opts := Options{
		Log:          telemetry.NewWithHook(logs.record),
		Pins:         pins,
		WatermarkPct: watermark,
	}
	if rec != nil {
		opts.Emit = rec.emit
	}
	s, err := Open(dir, "node-1", testSpec(), capacity, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

type fakePinClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakePinClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakePinClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestWatermarkEvictionFillsAndDrains(t *testing.T) {
	dir := t.TempDir()
	rec := &evRec{}
	logs := &logRec{}
	s := openStoreFull(t, dir, 256*4, 50, nil, rec, logs)

	// 驱逐顺序断言：evict 事件发射时刻该键已摘除而段号尚未回位图（D43）。
	rec.onEvict = func(e Event) {
		if !s.bm.IsOccupied(e.SegmentSeq) {
			t.Errorf("evict event for %s fired after segment %d returned to bitmap", e.BlockHash, e.SegmentSeq)
		}
		if _, still := s.index[e.BlockHash]; still {
			t.Errorf("evict event for %s fired before key removal from index", e.BlockHash)
		}
	}

	data := make([]byte, 64)
	for _, h := range []string{testKeyStr("hash-a"), testKeyStr("hash-b"), testKeyStr("hash-c"), testKeyStr("hash-d")} {
		if _, _, err := s.Put(h, data); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}
	// Put c 触发驱逐 a（75% 超水位，驱后 50%），Put d 触发驱逐 b。
	if got := s.UsedSegments(); got != 2 {
		t.Errorf("used segments = %d, want 2 after eviction to watermark", got)
	}
	for _, h := range []string{testKeyStr("hash-a"), testKeyStr("hash-b")} {
		if _, _, err := s.Get(h); !errors.Is(err, ErrNotFound) {
			t.Errorf("evicted %s = %v, want NotFound", h, err)
		}
	}
	for _, h := range []string{testKeyStr("hash-c"), testKeyStr("hash-d")} {
		if _, _, err := s.Get(h); err != nil {
			t.Errorf("kept %s = %v, want readable", h, err)
		}
	}
	if got := rec.count("evict"); got != 2 {
		t.Errorf("evict events = %d, want 2", got)
	}
	for _, e := range rec.snapshot() {
		if e.Kind == "evict" && e.Reason != ReasonWatermark {
			t.Errorf("evict reason = %q, want %q", e.Reason, ReasonWatermark)
		}
	}
	if got := logs.count("block evicted"); got != 2 {
		t.Errorf("eviction logs = %d, want 2", got)
	}
}

func TestWatermarkEvictionSkipsPinned(t *testing.T) {
	dir := t.TempDir()
	rec := &evRec{}
	logs := &logRec{}
	s := openStoreFull(t, dir, 256*4, 50, staticPins{testKeyStr("hash-a"): true}, rec, logs)

	data := make([]byte, 64)
	for _, h := range []string{testKeyStr("hash-a"), testKeyStr("hash-b"), testKeyStr("hash-c"), testKeyStr("hash-d")} {
		if _, _, err := s.Put(h, data); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}
	// pin 的段在不可驱逐集合：两次驱逐都跳过 hash-a，取次旧的 b 与 c。
	if got := s.UsedSegments(); got != 2 {
		t.Errorf("used segments = %d, want 2", got)
	}
	if _, _, err := s.Get(testKeyStr("hash-a")); err != nil {
		t.Errorf("pinned %s = %v, want readable", testKeyStr("hash-a"), err)
	}
	for _, h := range []string{testKeyStr("hash-b"), testKeyStr("hash-c")} {
		if _, _, err := s.Get(h); !errors.Is(err, ErrNotFound) {
			t.Errorf("evicted %s = %v, want NotFound", h, err)
		}
	}
	if _, _, err := s.Get(testKeyStr("hash-d")); err != nil {
		t.Errorf("kept %s = %v, want readable", testKeyStr("hash-d"), err)
	}
	for _, e := range rec.snapshot() {
		if e.Kind == "evict" && e.BlockHash == testKeyStr("hash-a") {
			t.Error("pinned block must never be evicted")
		}
	}
}

func TestDropBlockPinReclaimed(t *testing.T) {
	dir := t.TempDir()
	rec := &evRec{}
	logs := &logRec{}
	s := openStoreFull(t, dir, 256*4, 0, nil, rec, logs)
	data := make([]byte, 64)
	if _, _, err := s.Put(testKeyStr("hash-a"), data); err != nil {
		t.Fatalf("put: %v", err)
	}

	seq, ok := s.DropBlock(testKeyStr("hash-a"), ReasonPinQuota)
	if !ok || seq != 0 {
		t.Fatalf("drop = seq %d ok %v, want 0 true", seq, ok)
	}
	if _, _, err := s.Get(testKeyStr("hash-a")); !errors.Is(err, ErrNotFound) {
		t.Errorf("dropped read = %v, want NotFound", err)
	}
	if got := s.UsedSegments(); got != 0 {
		t.Errorf("used segments = %d, want 0", got)
	}
	if got, ok := s.bm.Allocate(); !ok || got != 0 {
		t.Errorf("reallocate = %d ok %v, want 0 true", got, ok)
	}
	if got := rec.count("evict"); got != 1 {
		t.Errorf("evict events = %d, want 1", got)
	}
	for _, e := range rec.snapshot() {
		if e.Kind == "evict" && e.Reason != ReasonPinQuota {
			t.Errorf("evict reason = %q, want %q", e.Reason, ReasonPinQuota)
		}
	}
	if got := logs.count("pin reclaimed"); got != 1 {
		t.Errorf("pin reclaim logs = %d, want 1", got)
	}
	if _, ok := s.DropBlock(testKeyStr("hash-missing"), ReasonPinQuota); ok {
		t.Error("drop of unknown key must report false")
	}
}

func TestReopenPinRecoveredGuardsEviction(t *testing.T) {
	dir := t.TempDir()
	clk := &fakePinClock{now: time.Unix(0, 0)}
	tab := pin.New(pin.Options{DataDir: dir, BlockBytes: 64, Clock: clk})
	logs := &logRec{}
	s1 := openStoreFull(t, dir, 256*4, 0, nil, nil, logs)
	data := make([]byte, 64)
	if _, _, err := s1.Put(testKeyStr("hash-a"), data); err != nil {
		t.Fatalf("put a: %v", err)
	}
	if _, _, err := s1.Put(testKeyStr("hash-b"), data); err != nil {
		t.Fatalf("put b: %v", err)
	}
	if err := tab.Add(testKeyStr("hash-a"), time.Hour); err != nil {
		t.Fatalf("pin a: %v", err)
	}
	s1.Close()

	// 重启先恢复 pin（pin 清单加载先于段头扫描重建），pin 的段重建后直接进不可驱逐集合（R34）。
	tab2 := pin.New(pin.Options{DataDir: dir, BlockBytes: 64, Clock: clk})
	if err := tab2.Load(); err != nil {
		t.Fatalf("load pin manifest: %v", err)
	}
	if !tab2.Pinned(testKeyStr("hash-a")) {
		t.Fatal("pin must be restored before segment scan rebuild")
	}
	rec := &evRec{}
	logs2 := &logRec{}
	s2 := openStoreFull(t, dir, 256*4, 50, tab2, rec, logs2)
	if _, _, err := s2.Put(testKeyStr("hash-c"), data); err != nil {
		t.Fatalf("put c: %v", err)
	}
	// 水位驱逐跳过 pin 的 hash-a，驱最旧未 pin 的 hash-b。
	if _, _, err := s2.Get(testKeyStr("hash-a")); err != nil {
		t.Errorf("pinned block after reopen = %v, want readable", err)
	}
	if _, _, err := s2.Get(testKeyStr("hash-b")); !errors.Is(err, ErrNotFound) {
		t.Errorf("unpinned oldest = %v, want evicted", err)
	}
	if _, _, err := s2.Get(testKeyStr("hash-c")); err != nil {
		t.Errorf("newest block = %v, want readable", err)
	}
	for _, e := range rec.snapshot() {
		if e.Kind == "evict" && e.BlockHash == testKeyStr("hash-a") {
			t.Error("restored pin must guard its segment from eviction")
		}
	}
}

func TestExpiredPinReleasedThenNotFound(t *testing.T) {
	dir := t.TempDir()
	clk := &fakePinClock{now: time.Unix(0, 0)}
	tab := pin.New(pin.Options{DataDir: dir, BlockBytes: 64, Clock: clk})
	logs := &logRec{}
	s1 := openStoreFull(t, dir, 256*2, 0, nil, nil, logs)
	data := make([]byte, 64)
	if _, _, err := s1.Put(testKeyStr("hash-a"), data); err != nil {
		t.Fatalf("put a: %v", err)
	}
	if err := tab.Add(testKeyStr("hash-a"), 1*time.Second); err != nil {
		t.Fatalf("pin a: %v", err)
	}
	s1.Close()
	clk.advance(2 * time.Second)

	// 重启恢复时过期条目不恢复：标记释放回普通候选，随后驱逐轮转回收，读回 NotFound（R34）。
	tab2 := pin.New(pin.Options{DataDir: dir, BlockBytes: 64, Clock: clk})
	if err := tab2.Load(); err != nil {
		t.Fatalf("load pin manifest: %v", err)
	}
	if got := tab2.Hashes(); len(got) != 0 {
		t.Errorf("restored hashes = %v, want empty for expired pin", got)
	}
	rec := &evRec{}
	logs2 := &logRec{}
	s2 := openStoreFull(t, dir, 256*2, 50, tab2, rec, logs2)
	if _, _, err := s2.Put(testKeyStr("hash-b"), data); err != nil {
		t.Fatalf("put b: %v", err)
	}
	if _, _, err := s2.Get(testKeyStr("hash-a")); !errors.Is(err, ErrNotFound) {
		t.Errorf("expired block read = %v, want NotFound", err)
	}
	if _, _, err := s2.Get(testKeyStr("hash-b")); err != nil {
		t.Errorf("new block read = %v, want readable", err)
	}
	found := false
	for _, e := range rec.snapshot() {
		if e.Kind == "evict" && e.BlockHash == testKeyStr("hash-a") {
			found = true
		}
	}
	if !found {
		t.Error("released expired block should be evicted as normal candidate")
	}
}

// TestSegmentBlockHash 校验发送端归属校验的取数口径：已写段返回段头哈希，
// 未写段与越界段号返回 ok=false；释放清段头（D294）后该段号返回 ok=false，
// 发送端据此拒绝直发已释放的段。
func TestSegmentBlockHash(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 256*4, nil)
	data := make([]byte, 64)
	if _, _, err := s.Put(testKeyStr("hash-a"), data); err != nil {
		t.Fatalf("put: %v", err)
	}
	seq, _, _, ok := s.Lookup(testKeyStr("hash-a"))
	if !ok {
		t.Fatalf("lookup after put")
	}
	if h, ok := s.SegmentBlockHash(seq); !ok || h != testKeyStr("hash-a") {
		t.Fatalf("SegmentBlockHash(%d) = %q, %v, want hash-a, true", seq, h, ok)
	}

	if h, ok := s.SegmentBlockHash(seq + 1); ok {
		t.Fatalf("SegmentBlockHash on unwritten segment = %q, %v, want ok=false", h, ok)
	}
	if _, ok := s.SegmentBlockHash(-1); ok {
		t.Fatal("SegmentBlockHash(-1) should be false")
	}
	if _, ok := s.SegmentBlockHash(s.TotalSegments()); ok {
		t.Fatal("SegmentBlockHash(total) should be false")
	}

	if _, ok := s.DropBlock(testKeyStr("hash-a"), "test"); !ok {
		t.Fatal("drop block")
	}
	if h, ok := s.SegmentBlockHash(seq); ok {
		t.Fatalf("SegmentBlockHash after drop = %q, %v, want cleared header", h, ok)
	}
}

// TestResetClearsIndexBitmapAndDisk 校验复位语义：Lookup 全 miss、容量回初始、
// 高水位归零；复位后写入从最低段号重新分配。
func TestResetClearsIndexBitmapAndDisk(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 256*4, nil)
	data := make([]byte, 64)
	for i := range data {
		data[i] = byte(i)
	}
	for _, h := range []string{testKeyStr("hash-a"), testKeyStr("hash-b"), testKeyStr("hash-c")} {
		if _, _, err := s.Put(h, data); err != nil {
			t.Fatalf("put %s: %v", h, err)
		}
	}
	if got := s.UsedSegments(); got != 3 {
		t.Fatalf("used before reset = %d, want 3", got)
	}

	if err := s.Reset(); err != nil {
		t.Fatalf("reset: %v", err)
	}
	for _, h := range []string{testKeyStr("hash-a"), testKeyStr("hash-b"), testKeyStr("hash-c")} {
		if _, _, _, ok := s.Lookup(h); ok {
			t.Errorf("lookup %s after reset = hit, want miss", h)
		}
	}
	if got := s.UsedSegments(); got != 0 {
		t.Errorf("used after reset = %d, want 0", got)
	}
	if got := s.HighWater(); got != 0 {
		t.Errorf("high water after reset = %d, want 0", got)
	}

	// 复位后可重新写入，段号从最低空闲位重新分配。
	seq, isNew, err := s.Put(testKeyStr("hash-d"), data)
	if err != nil || seq != 0 || !isNew {
		t.Errorf("put after reset = seq %d isNew %v err %v, want 0 true nil", seq, isNew, err)
	}
	got, _, err := s.Get(testKeyStr("hash-d"))
	if err != nil || !bytes.Equal(got, data) {
		t.Errorf("get after reset = %v, %v, want intact data", got, err)
	}
}

// TestResetPersistsAcrossReopen 校验复位落盘：段头清零后重启对账不再补登，
// 映射与位图都从空态重建；复位后新写入的块照常跨重启恢复。
func TestResetPersistsAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 256*4, nil)
	data := make([]byte, 64)
	if _, _, err := s.Put(testKeyStr("hash-a"), data); err != nil {
		t.Fatalf("put a: %v", err)
	}
	if err := s.Reset(); err != nil {
		t.Fatalf("reset: %v", err)
	}
	if _, _, err := s.Put(testKeyStr("hash-b"), data); err != nil {
		t.Fatalf("put b after reset: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	s2, err := Open(dir, "node-1", testSpec(), 256*4, Options{})
	if err != nil {
		t.Fatalf("reopen after reset: %v", err)
	}
	defer s2.Close()
	if _, _, _, ok := s2.Lookup(testKeyStr("hash-a")); ok {
		t.Error("cleared block must not be re-registered after reopen")
	}
	if got := s2.UsedSegments(); got != 1 {
		t.Errorf("used after reopen = %d, want 1 (reset-then-put block only)", got)
	}
	if _, _, _, ok := s2.Lookup(testKeyStr("hash-b")); !ok {
		t.Error("block written after reset must survive reopen")
	}
}

// TestResetDuringConcurrentGet 校验复位与并发读的安全：读方要么拿到完整
// 数据要么按错误返回（良性竞态窗口与驱逐路径一致），不返回错数据、不
// panic；复位返回后全部 miss。
func TestResetDuringConcurrentGet(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 256*4, nil)
	want := make([]byte, 64)
	for i := range want {
		want[i] = byte(i)
	}
	if _, _, err := s.Put(testKeyStr("hash-a"), want); err != nil {
		t.Fatalf("put: %v", err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			got, _, err := s.Get(testKeyStr("hash-a"))
			if err == nil && !bytes.Equal(got, want) {
				t.Errorf("concurrent get returned corrupted data")
				return
			}
		}
	}()

	time.Sleep(10 * time.Millisecond)
	if err := s.Reset(); err != nil {
		t.Fatalf("reset: %v", err)
	}
	close(stop)
	wg.Wait()

	if _, _, _, ok := s.Lookup(testKeyStr("hash-a")); ok {
		t.Error("lookup after reset = hit, want miss")
	}
}

// TestResetDuringConcurrentPut 校验复位与并发写的安全：复位只清复位时刻
// 已登记的块，摘键后的新写入分配未释放段照常成功，复位返回后完成的写入
// 可查可读。
func TestResetDuringConcurrentPut(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, 256*4, nil)
	data := make([]byte, 64)
	if _, _, err := s.Put(testKeyStr("hash-live"), data); err != nil {
		t.Fatalf("put: %v", err)
	}

	stop := make(chan struct{})
	// done 标记复位返回后那次写入已完成：main 等它再断言，确保复位返回后
	// 确有一次 Put 完成，而不是最后一轮写入被复位清掉后 goroutine 直接退出。
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(done)
		for {
			select {
			case <-stop:
				// stop 在 Reset 返回后才关闭，这次写入必然发生在复位返回之后，
				// 其登记结果由 main 的 Lookup/Get 断言。
				if _, _, err := s.Put(testKeyStr("hash-live"), data); err != nil {
					t.Errorf("put after reset: %v", err)
				}
				return
			default:
			}
			if _, _, err := s.Put(testKeyStr("hash-live"), data); err != nil {
				t.Errorf("concurrent put: %v", err)
				return
			}
		}
	}()

	time.Sleep(10 * time.Millisecond)
	if err := s.Reset(); err != nil {
		t.Fatalf("reset: %v", err)
	}
	close(stop)
	<-done
	wg.Wait()

	// 复位返回后的写入必须可查可读（CRC 一致）。
	if _, _, _, ok := s.Lookup(testKeyStr("hash-live")); !ok {
		t.Fatal("put completed after reset must be registered")
	}
	got, _, err := s.Get(testKeyStr("hash-live"))
	if err != nil || !bytes.Equal(got, data) {
		t.Errorf("get after reset = %v, %v, want intact data", got, err)
	}
	if got := s.UsedSegments(); got != 1 {
		t.Errorf("used after reset = %d, want 1", got)
	}
}
