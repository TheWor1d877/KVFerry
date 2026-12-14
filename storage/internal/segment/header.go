package segment

import (
	"encoding/binary"
	"errors"

	"github.com/TheWor1d877/KVFerry/storage/internal/block"
)

// SegmentState 是段头状态，四种取值见 D43。
type SegmentState uint8

const (
	StateEmpty   SegmentState = iota
	StateWriting              // 写入中，撕裂写按损坏处理
	StateWritten              // 已写，CRC32C 已写全
	StateCorrupt              // 损坏
)

func (s SegmentState) String() string {
	switch s {
	case StateEmpty:
		return "empty"
	case StateWriting:
		return "writing"
	case StateWritten:
		return "written"
	case StateCorrupt:
		return "corrupt"
	}
	return "unknown"
}

const (
	// HeaderSize 是段头定长编码长度（D43、D313）：版本 2 在块哈希之后带布局指纹与分片号。
	HeaderSize = 120
	// HashMaxSize 是块哈希定长槽长度，超长哈希拒绝。
	HashMaxSize = 64
	// LayoutSlotSize 是布局指纹定长槽长度，取 16 位十六进制口径（D312、D313）。
	LayoutSlotSize = 16
	// segmentMagic 与 headerVersion 标识段头格式；魔数不符一律拒绝（D43）。
	// 版本 2 起段头承载三段键，版本 1 的段头按 ErrBadVersion 拒绝，不做兼容读取（D313）。
	segmentMagic  uint32 = 0x46537631
	headerVersion uint8  = 2
)

var (
	ErrBadMagic     = errors.New("segment header magic mismatch")
	ErrBadVersion   = errors.New("segment header version mismatch")
	ErrBadBuf       = errors.New("segment header buffer size mismatch")
	ErrHashTooLong  = errors.New("block hash exceeds header slot")
	ErrBadHashLen   = errors.New("segment header hash length invalid")
	ErrBadLayoutLen = errors.New("segment header layout_id length invalid")
	ErrBadState     = errors.New("segment header state invalid")
	ErrBadHeaderKey = errors.New("segment header block key invalid")
)

// Header 是段头自描述信息，见 D43 与 D313：魔数、帧版本、状态、块哈希、布局指纹、
// 分片号、段序号、CRC32C 与块字节。块标识取三段键（layout_id，shard_id，block_hash），
// 同一 block_hash 在不同布局或不同分片下落在不同段头记录上（D312）。
type Header struct {
	Key        block.Key
	SegmentSeq int64
	BlockBytes int64
	DataCRC    uint32
	State      SegmentState
}

// Encode 把段头编码进定长缓冲，字段布局与 HeaderSize 对应（D43、D313）。
// 布局指纹必须恰好 16 字节、块哈希不得超过 64 字节，否则拒绝写入。
func (h Header) Encode(buf []byte) error {
	if len(buf) != HeaderSize {
		return ErrBadBuf
	}
	if len(h.Key.Hash) > HashMaxSize {
		return ErrHashTooLong
	}
	if len(h.Key.LayoutID) != LayoutSlotSize {
		return ErrBadLayoutLen
	}
	if h.State > StateCorrupt {
		return ErrBadState
	}
	for i := range buf {
		buf[i] = 0
	}
	binary.LittleEndian.PutUint32(buf[0:4], segmentMagic)
	buf[4] = headerVersion
	buf[5] = byte(h.State)
	binary.LittleEndian.PutUint16(buf[6:8], uint16(len(h.Key.Hash)))
	copy(buf[8:8+HashMaxSize], h.Key.Hash)
	copy(buf[72:72+LayoutSlotSize], h.Key.LayoutID)
	binary.LittleEndian.PutUint32(buf[88:92], h.Key.Shard.PPRank)
	binary.LittleEndian.PutUint32(buf[92:96], h.Key.Shard.DCPRank)
	binary.LittleEndian.PutUint32(buf[96:100], h.Key.Shard.TPRank)
	binary.LittleEndian.PutUint64(buf[100:108], uint64(h.SegmentSeq))
	binary.LittleEndian.PutUint64(buf[108:116], uint64(h.BlockBytes))
	binary.LittleEndian.PutUint32(buf[116:120], h.DataCRC)
	return nil
}

// Decode 解析段头，魔数不符、版本不符（含版本 1 旧段头）、缓冲截断、哈希长度或
// 状态非法一律拒绝（D43、D313）。布局槽与块哈希槽解出的三段键必须通过格式校验。
func Decode(buf []byte) (Header, error) {
	if len(buf) != HeaderSize {
		return Header{}, ErrBadBuf
	}
	if binary.LittleEndian.Uint32(buf[0:4]) != segmentMagic {
		return Header{}, ErrBadMagic
	}
	if buf[4] != headerVersion {
		return Header{}, ErrBadVersion
	}
	state := SegmentState(buf[5])
	if state > StateCorrupt {
		return Header{}, ErrBadState
	}
	hashLen := int(binary.LittleEndian.Uint16(buf[6:8]))
	if hashLen > HashMaxSize {
		return Header{}, ErrBadHashLen
	}
	h := Header{
		Key: block.Key{
			LayoutID: string(trimZero(buf[72 : 72+LayoutSlotSize])),
			Shard: block.Shard{
				PPRank:  binary.LittleEndian.Uint32(buf[88:92]),
				DCPRank: binary.LittleEndian.Uint32(buf[92:96]),
				TPRank:  binary.LittleEndian.Uint32(buf[96:100]),
			},
			Hash: string(buf[8 : 8+hashLen]),
		},
		SegmentSeq: int64(binary.LittleEndian.Uint64(buf[100:108])),
		BlockBytes: int64(binary.LittleEndian.Uint64(buf[108:116])),
		DataCRC:    binary.LittleEndian.Uint32(buf[116:120]),
		State:      state,
	}
	// 空状态段（从未写入或已清零）不带键，由调用方按空段处理，不做键校验。
	if state == StateEmpty && h.Key.Hash == "" && h.Key.LayoutID == "" {
		return h, nil
	}
	if err := h.Key.Valid(); err != nil {
		return Header{}, ErrBadHeaderKey
	}
	return h, nil
}

// trimZero 截掉定长槽尾部的零字节，布局槽未写满时还原实际长度。
func trimZero(b []byte) []byte {
	for i, c := range b {
		if c == 0 {
			return b[:i]
		}
	}
	return b
}
