package segment

import (
	"errors"
	"strings"
	"testing"

	"github.com/TheWor1d877/KVFerry/storage/internal/block"
)

func roundTrip(t *testing.T, h Header) Header {
	t.Helper()
	buf := make([]byte, HeaderSize)
	if err := h.Encode(buf); err != nil {
		t.Fatalf("encode: %v", err)
	}
	got, err := Decode(buf)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	return got
}

func TestHeaderRoundTrip(t *testing.T) {
	h := Header{
		Key:        testKey("deadbeef01"),
		SegmentSeq: 12345,
		BlockBytes: 4096,
		DataCRC:    0xCAFEBABE,
		State:      StateWritten,
	}
	got := roundTrip(t, h)
	if got.Key != h.Key || got.SegmentSeq != h.SegmentSeq || got.BlockBytes != h.BlockBytes || got.DataCRC != h.DataCRC || got.State != h.State {
		t.Errorf("round trip mismatch: got %+v want %+v", got, h)
	}
}

// TestHeaderRoundTripShard 覆盖三段键的分片段：pp/dcp/tp 三个分片号写入段头后原样读回（D313）。
func TestHeaderRoundTripShard(t *testing.T) {
	h := Header{
		Key: block.Key{
			LayoutID: testLayoutID,
			Shard:    block.Shard{PPRank: 3, DCPRank: 5, TPRank: 7},
			Hash:     testKey("shard").Hash,
		},
		SegmentSeq: 9,
		BlockBytes: 512,
		State:      StateWritten,
	}
	got := roundTrip(t, h)
	if got.Key != h.Key {
		t.Fatalf("shard key lost in round trip: got %+v want %+v", got.Key, h.Key)
	}
}

func TestHeaderRejectsBadMagic(t *testing.T) {
	buf := make([]byte, HeaderSize)
	h := Header{Key: testKey("abc"), SegmentSeq: 1, BlockBytes: 8, State: StateWritten}
	if err := h.Encode(buf); err != nil {
		t.Fatalf("encode: %v", err)
	}
	buf[0] ^= 0xFF
	if _, err := Decode(buf); !errors.Is(err, ErrBadMagic) {
		t.Errorf("bad magic should be rejected with ErrBadMagic, got %v", err)
	}
}

func TestHeaderRejectsBadBufAndVersion(t *testing.T) {
	if _, err := Decode(make([]byte, HeaderSize-1)); !errors.Is(err, ErrBadBuf) {
		t.Errorf("truncated buffer should be rejected, got %v", err)
	}
	buf := make([]byte, HeaderSize)
	h := Header{Key: testKey("abc"), SegmentSeq: 1, BlockBytes: 8, State: StateWritten}
	if err := h.Encode(buf); err != nil {
		t.Fatalf("encode: %v", err)
	}
	buf[4] = 99
	if _, err := Decode(buf); !errors.Is(err, ErrBadVersion) {
		t.Errorf("bad version should be rejected, got %v", err)
	}
}

// TestHeaderRejectsVersion1 覆盖旧版本段头：版本 1 只存裸哈希，按 ErrBadVersion 拒绝，
// 不做兼容读取（D313）。
func TestHeaderRejectsVersion1(t *testing.T) {
	buf := make([]byte, HeaderSize)
	h := Header{Key: testKey("old"), SegmentSeq: 3, BlockBytes: 8, State: StateWritten}
	if err := h.Encode(buf); err != nil {
		t.Fatalf("encode: %v", err)
	}
	buf[4] = 1
	if _, err := Decode(buf); !errors.Is(err, ErrBadVersion) {
		t.Errorf("version 1 header should be rejected with ErrBadVersion, got %v", err)
	}
}

func TestHeaderCRC32CVerify(t *testing.T) {
	data := []byte("kvferry block payload")
	crc := block.CRC32C(data)
	h := Header{Key: testKey("hash-1"), SegmentSeq: 7, BlockBytes: int64(len(data)), DataCRC: crc, State: StateWritten}
	got := roundTrip(t, h)
	if got.DataCRC != crc {
		t.Fatalf("crc field lost in round trip: got %d want %d", got.DataCRC, crc)
	}
	if !block.VerifyCRC32C(data, got.DataCRC) {
		t.Fatal("intact data should pass crc verify")
	}
	tampered := append([]byte{}, data...)
	tampered[0] ^= 0x01
	if block.VerifyCRC32C(tampered, got.DataCRC) {
		t.Error("tampered data should fail crc verify")
	}
}

func TestHeaderStateTransitions(t *testing.T) {
	states := []SegmentState{StateEmpty, StateWriting, StateWritten, StateCorrupt}
	for _, st := range states {
		h := Header{Key: testKey("h"), SegmentSeq: 1, BlockBytes: 4, State: st}
		got := roundTrip(t, h)
		if got.State != st {
			t.Errorf("state %s lost in round trip, got %s", st, got.State)
		}
	}
	for _, st := range states {
		if st.String() == "unknown" {
			t.Errorf("state %d should have a name", st)
		}
	}
}

func TestHeaderRejectsInvalidState(t *testing.T) {
	buf := make([]byte, HeaderSize)
	h := Header{Key: testKey("h"), SegmentSeq: 1, BlockBytes: 4, State: SegmentState(200)}
	if err := h.Encode(buf); !errors.Is(err, ErrBadState) {
		t.Errorf("encoding invalid state should fail, got %v", err)
	}
	buf2 := make([]byte, HeaderSize)
	ok := Header{Key: testKey("h"), SegmentSeq: 1, BlockBytes: 4, State: StateWritten}
	if err := ok.Encode(buf2); err != nil {
		t.Fatalf("encode: %v", err)
	}
	buf2[5] = 9
	if _, err := Decode(buf2); !errors.Is(err, ErrBadState) {
		t.Errorf("decoding invalid state should fail, got %v", err)
	}
}

// TestHeaderKeySlot 覆盖三段键的定长槽：哈希满 64 位可读写，超长拒绝；布局槽不足
// 16 位拒绝（D313）。
func TestHeaderKeySlot(t *testing.T) {
	long := strings.Repeat("ab", block.HashHexLen/2)
	h := Header{Key: block.Key{LayoutID: testLayoutID, Hash: long}, SegmentSeq: 2, BlockBytes: 16, State: StateWritten}
	got := roundTrip(t, h)
	if got.Key.Hash != h.Key.Hash {
		t.Error("max length hash should round trip")
	}
	if err := (Header{Key: block.Key{LayoutID: testLayoutID, Hash: long + "0"}, State: StateEmpty}).Encode(make([]byte, HeaderSize)); !errors.Is(err, ErrHashTooLong) {
		t.Errorf("overlong hash should be rejected, got %v", err)
	}
	if err := (Header{Key: block.Key{LayoutID: "short", Hash: long}, State: StateWritten}).Encode(make([]byte, HeaderSize)); !errors.Is(err, ErrBadLayoutLen) {
		t.Errorf("short layout should be rejected, got %v", err)
	}
}
