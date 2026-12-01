package transfer

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"strings"
	"testing"
)

func mustEncode(t *testing.T, f Frame) []byte {
	t.Helper()
	buf, err := f.Encode()
	if err != nil {
		t.Fatalf("encode frame: %v", err)
	}
	return buf
}

func TestFrameHeaderLayout(t *testing.T) {
	// 请求帧：只有头，type=request，result 取 na，长度与 CRC 均为零。
	req := mustEncode(t, Frame{Type: FrameRequest, BlockID: "abc123", SegmentOffset: 4096})
	if len(req) != FrameHeaderSize {
		t.Fatalf("request frame size = %d, want %d", len(req), FrameHeaderSize)
	}
	if !bytes.Equal(req[0:4], []byte{0x4B, 0x56, 0x46, 0x31}) {
		t.Fatalf("magic bytes = %v, want 4B 56 46 31", req[0:4])
	}
	if req[4] != FrameRequest {
		t.Fatalf("frame_type = %d, want %d", req[4], FrameRequest)
	}
	if req[5] != ResultNA {
		t.Fatalf("result = %d, want %d", req[5], ResultNA)
	}
	if got := binary.BigEndian.Uint16(req[6:8]); got != 0 {
		t.Fatalf("reserved = %d, want 0", got)
	}
	if !bytes.HasPrefix(req[8:72], []byte("abc123")) {
		t.Fatalf("block id bytes = %v", req[8:72])
	}
	if got := binary.BigEndian.Uint64(req[72:80]); got != 4096 {
		t.Fatalf("segment_offset = %d, want 4096", got)
	}
	if got := binary.BigEndian.Uint32(req[80:84]); got != 0 {
		t.Fatalf("length = %d, want 0", got)
	}
	if got := binary.BigEndian.Uint32(req[84:88]); got != 0 {
		t.Fatalf("crc32c = %d, want 0", got)
	}

	// 数据帧：长度与 CRC 字段填块数据对应值，大端序。
	data := []byte("block-bytes")
	dfr := mustEncode(t, Frame{Type: FrameData, BlockID: "abc123", Length: uint32(len(data)), Data: data})
	if len(dfr) != FrameHeaderSize+len(data) {
		t.Fatalf("data frame size = %d, want %d", len(dfr), FrameHeaderSize+len(data))
	}
	if dfr[4] != FrameData {
		t.Fatalf("frame_type = %d, want %d", dfr[4], FrameData)
	}
	if got := binary.BigEndian.Uint32(dfr[80:84]); got != uint32(len(data)) {
		t.Fatalf("length = %d, want %d", got, len(data))
	}
	wantCRC := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	if got := binary.BigEndian.Uint32(dfr[84:88]); got != wantCRC {
		t.Fatalf("crc32c = 0x%08x, want 0x%08x", got, wantCRC)
	}
	if !bytes.Equal(dfr[88:], data) {
		t.Fatalf("data payload = %v", dfr[88:])
	}

	// 确认帧：type=ack，result 取 ok 或 failed，长度为零。
	ack := mustEncode(t, Frame{Type: FrameAck, Result: ResultFailed, BlockID: "abc123"})
	if ack[4] != FrameAck {
		t.Fatalf("frame_type = %d, want %d", ack[4], FrameAck)
	}
	if ack[5] != ResultFailed {
		t.Fatalf("result = %d, want %d", ack[5], ResultFailed)
	}
	if got := binary.BigEndian.Uint32(ack[80:84]); got != 0 {
		t.Fatalf("length = %d, want 0", got)
	}
	if len(ack) != FrameHeaderSize {
		t.Fatalf("ack frame size = %d, want %d", len(ack), FrameHeaderSize)
	}
}

func TestFrameDataRoundTrip(t *testing.T) {
	data := bytes.Repeat([]byte{0x5a}, 1024)
	orig := Frame{
		Type:          FrameData,
		Result:        ResultNA,
		BlockID:       "0a1b2c3d",
		SegmentOffset: 8 << 20,
		Length:        uint32(len(data)),
		Data:          data,
	}
	buf := mustEncode(t, orig)

	got, err := Decode(buf, 1<<20)
	if err != nil {
		t.Fatalf("decode frame: %v", err)
	}
	if got.Type != FrameData || got.BlockID != orig.BlockID || got.SegmentOffset != orig.SegmentOffset {
		t.Fatalf("decoded header = %+v", got)
	}
	if got.Length != uint32(len(data)) {
		t.Fatalf("length = %d, want %d", got.Length, len(data))
	}
	if !bytes.Equal(got.Data, data) {
		t.Fatalf("payload differs after round trip")
	}
	wantCRC := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
	if got.CRC32C != wantCRC {
		t.Fatalf("crc32c = 0x%08x, want 0x%08x", got.CRC32C, wantCRC)
	}

	// 解码后再编码，字节串应与原串逐字节一致。
	again := mustEncode(t, got)
	if !bytes.Equal(again, buf) {
		t.Fatalf("re-encoded frame differs from original")
	}
}

func TestFrameDecodeTamperedData(t *testing.T) {
	data := []byte("block-bytes")
	buf := mustEncode(t, Frame{Type: FrameData, BlockID: "aa", Length: uint32(len(data)), Data: data})
	buf[len(buf)-1] ^= 0xff

	if _, err := Decode(buf, 1<<20); !errors.Is(err, ErrCRCMismatch) {
		t.Fatalf("decode error = %v, want ErrCRCMismatch", err)
	}
}

func TestFrameDecodeTruncated(t *testing.T) {
	req := mustEncode(t, Frame{Type: FrameRequest, BlockID: "aa"})
	if _, err := Decode(req[:FrameHeaderSize-1], 1<<20); !errors.Is(err, ErrShortFrame) {
		t.Fatalf("truncated header error = %v, want ErrShortFrame", err)
	}

	data := []byte("block-bytes")
	dfr := mustEncode(t, Frame{Type: FrameData, BlockID: "aa", Length: uint32(len(data)), Data: data})
	if _, err := Decode(dfr[:len(dfr)-1], 1<<20); !errors.Is(err, ErrShortFrame) {
		t.Fatalf("truncated payload error = %v, want ErrShortFrame", err)
	}
}

func TestFrameDecodeRejectsBadHeader(t *testing.T) {
	req := mustEncode(t, Frame{Type: FrameRequest, BlockID: "aa"})

	badMagic := append([]byte(nil), req...)
	badMagic[0] = 0
	if _, err := Decode(badMagic, 1<<20); !errors.Is(err, ErrBadMagic) {
		t.Fatalf("bad magic error = %v, want ErrBadMagic", err)
	}

	badType := append([]byte(nil), req...)
	badType[4] = 9
	if _, err := Decode(badType, 1<<20); !errors.Is(err, ErrUnknownFrameType) {
		t.Fatalf("bad type error = %v, want ErrUnknownFrameType", err)
	}

	data := []byte("block-bytes")
	dfr := mustEncode(t, Frame{Type: FrameData, BlockID: "aa", Length: uint32(len(data)), Data: data})
	if _, err := Decode(dfr, uint32(len(data)-1)); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("oversized error = %v, want ErrFrameTooLarge", err)
	}

	// 含非 ASCII 字节。
	nonASCII := append([]byte(nil), req...)
	copy(nonASCII[8:72], make([]byte, 64))
	nonASCII[8] = 0xff
	if _, err := Decode(nonASCII, 1<<20); !errors.Is(err, ErrBadBlockID) {
		t.Fatalf("non-ascii block id error = %v, want ErrBadBlockID", err)
	}
}

// TestFrameBlockIDFullSlot 断言 64 字符块 id 可以满槽无终止符地往返，块哈希
// 就是 64 字符十六进制，满槽是正常编码。
func TestFrameBlockIDFullSlot(t *testing.T) {
	id := strings.Repeat("a", blockIDSize)
	buf := mustEncode(t, Frame{Type: FrameRequest, BlockID: id})
	if !bytes.Equal(buf[8:8+blockIDSize], []byte(id)) {
		t.Fatalf("block id slot = %v, want %q", buf[8:8+blockIDSize], id)
	}
	got, err := Decode(buf, 1<<20)
	if err != nil {
		t.Fatalf("decode full block id: %v", err)
	}
	if got.BlockID != id {
		t.Fatalf("block id = %q, want %q", got.BlockID, id)
	}
}

// TestFrameBlockIDTooLong 断言超过槽长的块 id 编码报错。
func TestFrameBlockIDTooLong(t *testing.T) {
	id := strings.Repeat("a", blockIDSize+1)
	_, err := (Frame{Type: FrameRequest, BlockID: id}).Encode()
	if !errors.Is(err, ErrBadBlockID) {
		t.Fatalf("encode error = %v, want ErrBadBlockID", err)
	}
}

// TestFrameBlockIDNonZeroAfterTerminator 断言 0x00 终止符后再出现非零字节时解码报错。
func TestFrameBlockIDNonZeroAfterTerminator(t *testing.T) {
	req := mustEncode(t, Frame{Type: FrameRequest, BlockID: "ab"})
	bad := append([]byte(nil), req...)
	bad[8], bad[9], bad[10] = 'a', 0, 'b'
	if _, err := Decode(bad, 1<<20); !errors.Is(err, ErrBadBlockID) {
		t.Fatalf("decode error = %v, want ErrBadBlockID", err)
	}
}
