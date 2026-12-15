package arbitrate

import "testing"

// TestSegmentDeadlineReusesTransferFormula 覆盖段期限复用传输账算式（D264）：
// 等待项按队列长度乘平均步时间，传输项与块字节尾部项取较大者，再加固定收尾，
// 偏移整体夹在期限上下限之间。
// 手算（注入下界 1 GB/s）：等待 5×0.01×1.5 = 75ms；传输 0.2×1.5 = 300ms；
// 期限 = 1000 + 375 + 100 = 1475。传输为零时偏移 175ms 低于下限 200ms，取 1200。
func TestSegmentDeadlineReusesTransferFormula(t *testing.T) {
	a := newDeadlineArbiter(t, newFake())
	now := int64(1000)
	if got, want := a.segmentDeadline(now, 5, 0.01, 0.2, 0), a.computeDeadlineMs(now, 5, 0.01, 0.2, 0); got != want {
		t.Errorf("segmentDeadline with transmit = %d, want %d", got, want)
	}
	if got, want := a.segmentDeadline(now, 5, 0.01, 0.2, 0), int64(1475); got != want {
		t.Errorf("segmentDeadline = %d, want %d", got, want)
	}
	if got, want := a.segmentDeadline(now, 5, 0.01, 0, 0), int64(1200); got != want {
		t.Errorf("segmentDeadline zero transfer = %d, want %d", got, want)
	}
}

// segmentInput 构造段级输入：8 块候选，块 2 与块 6 缺候选。
func segmentInput(bitmap []byte, bitmapBlocks int, segments ...SegmentRange) SegmentInput {
	blocks := make([]HitBlock, 8)
	for i := range blocks {
		if i == 2 || i == 6 {
			continue
		}
		blocks[i] = HitBlock{
			Key:      ak(string(rune('a' + i))),
			Bytes:    640000,
			Replicas: []Replica{{Layer: PathDRAM, Node: "node-1"}},
		}
	}
	return SegmentInput{
		Blocks:        blocks,
		Snapshot:      baseSnap(),
		FormChunked:   true,
		BytesPerToken: 8,
		Bitmap:        bitmap,
		BitmapBlocks:  bitmapBlocks,
		BitmapVersion: 7,
		Segments:      segments,
	}
}

// TestDecideSegmentsSkipsMissingSegments 覆盖缺失段不出现在输出（D264）：位图
// 0x39 表示块 0、3、4、5 驻留，含块 2 或块 6 的段按缺失跳过，只保留块 3-4 段。
func TestDecideSegmentsSkipsMissingSegments(t *testing.T) {
	a := New(newFake())
	a.nowMs = func() int64 { return 1000 }
	in := segmentInput([]byte{0x39}, 8,
		SegmentRange{StartBlock: 0, BlockCount: 3},
		SegmentRange{StartBlock: 3, BlockCount: 2},
		SegmentRange{StartBlock: 5, BlockCount: 2},
	)
	decisions := a.DecideSegments(in)
	if len(decisions) != 1 {
		t.Fatalf("decisions = %+v, want only resident segment 3-4", decisions)
	}
	d := decisions[0]
	if d.StartBlock != 3 || d.BlockCount != 2 {
		t.Errorf("segment = %d+%d, want 3+2", d.StartBlock, d.BlockCount)
	}
	if d.Action != ActionRetrieve {
		t.Errorf("action = %v, want retrieve", d.Action)
	}
	if d.BitmapVersion != 7 {
		t.Errorf("bitmap_version = %d, want 7", d.BitmapVersion)
	}
	if d.Layer != PathDRAM {
		t.Errorf("layer = %q, want %q", d.Layer, PathDRAM)
	}
	if d.DeadlineMs <= 1000 {
		t.Errorf("deadline = %d, want absolute deadline after now", d.DeadlineMs)
	}
}

// TestDecideSegmentsRecomputeSegmentHasZeroDeadline 覆盖按段比较取回与重算
// （D264）：重算账更小时段动作取重算且期限为零。
func TestDecideSegmentsRecomputeSegmentHasZeroDeadline(t *testing.T) {
	f := newFake()
	f.tokenTime = 1e-12 // 重算账趋零，段输出重算
	a := New(f)
	a.nowMs = func() int64 { return 1000 }
	in := segmentInput([]byte{0x03}, 8, SegmentRange{StartBlock: 0, BlockCount: 2})
	decisions := a.DecideSegments(in)
	if len(decisions) != 1 {
		t.Fatalf("decisions = %+v, want one resident segment", decisions)
	}
	if decisions[0].Action != ActionRecompute {
		t.Errorf("action = %v, want recompute", decisions[0].Action)
	}
	if decisions[0].DeadlineMs != 0 {
		t.Errorf("recompute deadline = %d, want 0", decisions[0].DeadlineMs)
	}
}

// TestDecideSegmentsEmptyBitmapKeepsCandidates 覆盖位图为空时不做驻留过滤
// （D264）：段只要块候选齐就参与裁决。
func TestDecideSegmentsEmptyBitmapKeepsCandidates(t *testing.T) {
	a := New(newFake())
	a.nowMs = func() int64 { return 1000 }
	in := segmentInput(nil, 0,
		SegmentRange{StartBlock: 0, BlockCount: 2},
		SegmentRange{StartBlock: 3, BlockCount: 2},
	)
	decisions := a.DecideSegments(in)
	if len(decisions) != 2 {
		t.Fatalf("decisions = %+v, want both candidate segments", decisions)
	}
}

// TestDecideSegmentsFormNotChunkedEmpty 覆盖形态不支持分块取回时输出空，由调用
// 方整批按重算处理（D70、D264）。
func TestDecideSegmentsFormNotChunkedEmpty(t *testing.T) {
	a := New(newFake())
	in := segmentInput([]byte{0xff}, 8, SegmentRange{StartBlock: 0, BlockCount: 2})
	in.FormChunked = false
	if decisions := a.DecideSegments(in); len(decisions) != 0 {
		t.Errorf("decisions = %+v, want empty", decisions)
	}
}
