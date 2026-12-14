package transfer

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	// FrameHeaderSize 是三种帧共用的定长头长度（D58）。
	FrameHeaderSize = 88
	// Magic 标识数据通道帧，取 ASCII "KVF1"。
	Magic uint32 = 0x4B564631
	// 三种帧类型，88 字节头里 frame_type 只取这三值。
	FrameRequest uint8 = 1
	FrameData    uint8 = 2
	FrameAck     uint8 = 3
	// FrameAuth 是连接建立后的鉴权帧类型（D316）；鉴权帧使用独立 8 字节头与
	// 魔数，不复用 88 字节数据帧头，块 id 为空也不会被数据帧解析拒绝。
	FrameAuth uint8 = 4
	// AuthMagic 标识鉴权帧，取 ASCII "KVFA"。
	AuthMagic uint32 = 0x4B564641
	// AuthHeaderSize 是鉴权帧定长头长度：魔数 4、类型 1、保留 1、token 长度 2。
	AuthHeaderSize = 8
	// AuthTokenMax 是 token 长度上限，避免按对端伪造的长度分配内存。
	AuthTokenMax = 4096
	// 确认帧结果取值，请求帧与数据帧固定 ResultNA。
	ResultNA     uint8 = 0
	ResultOK     uint8 = 1
	ResultFailed uint8 = 2
	// blockIDSize 是块 id 定长槽长度，不足右侧补 0x00。
	blockIDSize = 64
)

// 帧编解码的哨兵错误。调用方用 errors.Is 判定，日志只记一条原因。
var (
	ErrBadMagic         = errors.New("frame magic mismatch")
	ErrUnknownFrameType = errors.New("unknown frame type")
	ErrFrameTooLarge    = errors.New("frame length exceeds max block bytes")
	ErrShortFrame       = errors.New("frame buffer truncated")
	ErrCRCMismatch      = errors.New("frame CRC32C mismatch")
	ErrBadBlockID       = errors.New("frame block id invalid")
	ErrBadAuthToken     = errors.New("auth frame token invalid")
)

// crc32cTable 是 Castagnoli 多项式（反射 0x82F63B78）的查表，与段层块字节校验
// 共用同一个多项式，接收端对数据帧与块内容只算一次即可比对。
var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// Frame 是一条数据通道帧。请求帧与确认帧不带 Data，Length 为零（D58）。
type Frame struct {
	Type          uint8
	Result        uint8
	BlockID       string
	SegmentOffset int64
	Length        uint32
	CRC32C        uint32
	Data          []byte
}

// Encode 把帧编码为完整字节串。头按 D58 固定 88 字节：offset 0 魔数、4 类型、
// 5 结果、6 保留位、8 块 id（64 字节 ASCII，右侧补零）、72 段偏移、80 长度、
// 84 CRC32C，全部大端序。
// 头取定长是为了让接收端只读 88 字节就能确定帧类型与后续数据长度，不必先探测
// 变长字段，读循环可以按长度一次性读满数据区，也不会因为长度字段位置漂移而
// 错位解析下一条帧。
// 数据帧要求 Length 与 Data 长度一致，CRC32C 由 Data 现算；请求帧不带数据，
// Length 声明块内范围字节数（层段传输按偏移与长度定位层段），为零仍表示整块
// 的既有形态；确认帧要求 Length 为零且不带数据。
func (f Frame) Encode() ([]byte, error) {
	if !isKnownFrameType(f.Type) {
		return nil, fmt.Errorf("%w: %d", ErrUnknownFrameType, f.Type)
	}
	id, err := encodeBlockID(f.BlockID)
	if err != nil {
		return nil, err
	}

	var body []byte
	var length uint32
	var crc uint32
	if f.Type == FrameData {
		if f.Length != uint32(len(f.Data)) {
			return nil, fmt.Errorf("frame length %d differs from payload %d", f.Length, len(f.Data))
		}
		body = f.Data
		length = f.Length
		crc = crc32.Checksum(body, crc32cTable)
	} else if f.Type == FrameRequest {
		// 请求帧可声明块内范围长度，不带数据；Length 为零的整块请求形态不变。
		if len(f.Data) != 0 {
			return nil, fmt.Errorf("request frame carries %d payload bytes", len(f.Data))
		}
		length = f.Length
	} else if f.Length != 0 || len(f.Data) != 0 {
		return nil, fmt.Errorf("ack frame carries length %d and %d payload bytes", f.Length, len(f.Data))
	}

	buf := make([]byte, FrameHeaderSize+len(body))
	binary.BigEndian.PutUint32(buf[0:4], Magic)
	buf[4] = f.Type
	buf[5] = f.Result
	// buf[6:8] 是保留位，保持零。
	copy(buf[8:8+blockIDSize], id[:])
	binary.BigEndian.PutUint64(buf[72:80], uint64(f.SegmentOffset))
	binary.BigEndian.PutUint32(buf[80:84], length)
	binary.BigEndian.PutUint32(buf[84:88], crc)
	copy(buf[FrameHeaderSize:], body)
	return buf, nil
}

// Decode 解析完整帧字节串（头加数据区）。maxBlockBytes 是块字节上限，长度超过
// 上限直接拒绝，避免按对端伪造的长度分配内存。数据帧要求缓冲里已读满 length
// 字节，不足按截断处理；确认帧 length 必须为零，请求帧 Length 声明块内范围
// 字节数或为零表示整块，范围是否落在块数据区内由发送端按段层口径校验。
func Decode(buf []byte, maxBlockBytes uint32) (Frame, error) {
	f, err := decodeHeader(buf)
	if err != nil {
		return Frame{}, err
	}
	if f.Type != FrameData {
		// 确认帧不带长度；请求帧可声明块内范围长度（层段传输），Length 为零
		// 的整块请求形态不变。
		if f.Type == FrameAck && f.Length != 0 {
			return Frame{}, fmt.Errorf("%w: ack frame declares length %d", ErrShortFrame, f.Length)
		}
		return f, nil
	}
	if f.Length > maxBlockBytes {
		return Frame{}, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, f.Length, maxBlockBytes)
	}
	if len(buf)-FrameHeaderSize < int(f.Length) {
		return Frame{}, fmt.Errorf("%w: got %d payload bytes, want %d", ErrShortFrame, len(buf)-FrameHeaderSize, f.Length)
	}
	f.Data = buf[FrameHeaderSize : FrameHeaderSize+int(f.Length)]
	if got := crc32.Checksum(f.Data, crc32cTable); got != f.CRC32C {
		return Frame{}, fmt.Errorf("%w: got 0x%08x, want 0x%08x", ErrCRCMismatch, got, f.CRC32C)
	}
	return f, nil
}

// decodeHeader 只解析 88 字节定长头，供读循环先拿到类型与长度再读数据区。
// 魔数、类型与块 id 在此检查，长度与 CRC 交给 Decode。
func decodeHeader(buf []byte) (Frame, error) {
	if len(buf) < FrameHeaderSize {
		return Frame{}, fmt.Errorf("%w: %d bytes", ErrShortFrame, len(buf))
	}
	if binary.BigEndian.Uint32(buf[0:4]) != Magic {
		return Frame{}, ErrBadMagic
	}
	typ := buf[4]
	if !isKnownFrameType(typ) {
		return Frame{}, fmt.Errorf("%w: %d", ErrUnknownFrameType, typ)
	}
	id, err := decodeBlockID(buf[8 : 8+blockIDSize])
	if err != nil {
		return Frame{}, err
	}
	return Frame{
		Type:          typ,
		Result:        buf[5],
		BlockID:       id,
		SegmentOffset: int64(binary.BigEndian.Uint64(buf[72:80])),
		Length:        binary.BigEndian.Uint32(buf[80:84]),
		CRC32C:        binary.BigEndian.Uint32(buf[84:88]),
	}, nil
}

// EncodeAuth 把 token 编码为鉴权帧（D316）：8 字节头（魔数、类型、保留位、
// token 长度）后接 token 字节与 token 的 CRC32C。token 为空或超长拒绝。
func EncodeAuth(token string) ([]byte, error) {
	if token == "" {
		return nil, fmt.Errorf("%w: empty token", ErrBadAuthToken)
	}
	if len(token) > AuthTokenMax {
		return nil, fmt.Errorf("%w: token %d bytes exceeds %d", ErrFrameTooLarge, len(token), AuthTokenMax)
	}
	buf := make([]byte, AuthHeaderSize+len(token)+4)
	binary.BigEndian.PutUint32(buf[0:4], AuthMagic)
	buf[4] = FrameAuth
	// buf[5] 是保留位，buf[6:8] 是 token 长度。
	binary.BigEndian.PutUint16(buf[6:8], uint16(len(token)))
	copy(buf[AuthHeaderSize:], token)
	crc := crc32.Checksum(buf[AuthHeaderSize:AuthHeaderSize+len(token)], crc32cTable)
	binary.BigEndian.PutUint32(buf[AuthHeaderSize+len(token):], crc)
	return buf, nil
}

// DecodeAuth 解析完整鉴权帧（D316），返回 token；魔数、类型、长度与 CRC 任一
// 不符都拒绝。
func DecodeAuth(buf []byte) (string, error) {
	if len(buf) < AuthHeaderSize+4 {
		return "", fmt.Errorf("%w: %d bytes", ErrShortFrame, len(buf))
	}
	if binary.BigEndian.Uint32(buf[0:4]) != AuthMagic {
		return "", ErrBadMagic
	}
	if buf[4] != FrameAuth {
		return "", fmt.Errorf("%w: %d", ErrUnknownFrameType, buf[4])
	}
	length := int(binary.BigEndian.Uint16(buf[6:8]))
	if length == 0 || length > AuthTokenMax {
		return "", fmt.Errorf("%w: token length %d", ErrFrameTooLarge, length)
	}
	if len(buf) != AuthHeaderSize+length+4 {
		return "", fmt.Errorf("%w: got %d bytes, want %d", ErrShortFrame, len(buf), AuthHeaderSize+length+4)
	}
	token := buf[AuthHeaderSize : AuthHeaderSize+length]
	got := crc32.Checksum(token, crc32cTable)
	want := binary.BigEndian.Uint32(buf[AuthHeaderSize+length:])
	if got != want {
		return "", fmt.Errorf("%w: got 0x%08x, want 0x%08x", ErrCRCMismatch, got, want)
	}
	return string(token), nil
}

func isKnownFrameType(t uint8) bool {
	return t == FrameRequest || t == FrameData || t == FrameAck
}

// encodeBlockID 把块 id 写进 64 字节定长槽。块 id 取块哈希十六进制小写，
// 超出槽长或含不可打印字节都拒绝，避免两侧对同一帧解析出不同的块 id。
func encodeBlockID(id string) ([blockIDSize]byte, error) {
	var raw [blockIDSize]byte
	if len(id) > blockIDSize {
		return raw, fmt.Errorf("%w: %d bytes exceeds %d", ErrBadBlockID, len(id), blockIDSize)
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x20 || id[i] > 0x7e {
			return raw, fmt.Errorf("%w: non-printable byte at %d", ErrBadBlockID, i)
		}
	}
	copy(raw[:], id)
	return raw, nil
}

// decodeBlockID 从定长槽还原块 id。槽头到第一个 0x00 之间或满 64 字节都是块 id，
// 长度须为 1 到 64 且只允许可打印 ASCII；出现 0x00 后其余字节必须全零。
// 块哈希是 64 字符十六进制，满槽无终止符是合法编码，不能按未终止拒绝。
func decodeBlockID(raw []byte) (string, error) {
	if len(raw) != blockIDSize {
		return "", fmt.Errorf("%w: slot %d bytes, want %d", ErrBadBlockID, len(raw), blockIDSize)
	}
	end := len(raw)
	for i, b := range raw {
		if b == 0 {
			end = i
			break
		}
	}
	if end == 0 {
		return "", fmt.Errorf("%w: empty block id", ErrBadBlockID)
	}
	for i := 0; i < end; i++ {
		if raw[i] < 0x20 || raw[i] > 0x7e {
			return "", fmt.Errorf("%w: non-printable byte at %d", ErrBadBlockID, i)
		}
	}
	for i := end; i < len(raw); i++ {
		if raw[i] != 0 {
			return "", fmt.Errorf("%w: non-zero padding at %d", ErrBadBlockID, i)
		}
	}
	return string(raw[:end]), nil
}
