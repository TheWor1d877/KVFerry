package segment

import (
	"sort"
	"strings"

	"github.com/TheWor1d877/KVFerry/storage/internal/block"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

const (
	// DefaultListLimit 是 ListByPrefix 的缺省返回条数（D276）。
	DefaultListLimit = 1000
	// MaxListLimit 是 ListByPrefix 的返回条数上限（D276）。
	MaxListLimit = 10000
)

// 逐块校验状态取值（D276）。
const (
	// VerifyOK 表示段头已写、哈希一致且块字节 CRC32C 与段头一致。
	VerifyOK = "ok"
	// VerifyCRCMismatch 表示块在但段头哈希、块字节或 CRC32C 校验不符。
	VerifyCRCMismatch = "crc_mismatch"
	// VerifyMissing 表示映射无该键或段头不可读。
	VerifyMissing = "missing"
)

// BlockInfo 是管理面列出的单个已登记块（D276、D312）：Key 取三段键规范形态，
// 三段各自成列，便于按布局与分片核对。
type BlockInfo struct {
	Key        string
	LayoutID   string
	PPRank     uint32
	DCPRank    uint32
	TPRank     uint32
	SegmentSeq int64
	BlockBytes int64
}

// VerifyResult 是逐块校验结果（D276、D312）。
type VerifyResult struct {
	BlockHash string
	Status    string
}

// SegmentStats 是段层容量与登记统计（D276）。
type SegmentStats struct {
	CapacityBytes    int64
	TotalSegments    int64
	UsedSegments     int
	RegisteredBlocks int
	HighWater        int64
}

// ListByPrefix 按三段键规范形态升序返回满足条件的已登记块（D276、D312）。
// layoutID 非空时只列该布局的块，shard 非空时只列该分片的块；prefix 与 after 都按
// 规范形态比较，after 为排他游标；limit 非正取 1000，超过 10000 取 10000。
func (s *Store) ListByPrefix(layoutID string, shard *block.Shard, prefix string, after string, limit int) ([]BlockInfo, error) {
	limit = normalizeListLimit(limit)
	prefix = strings.ToLower(prefix)
	after = strings.ToLower(after)

	s.mu.RLock()
	defer s.mu.RUnlock()

	keys := make([]string, 0, len(s.index))
	for key := range s.index {
		k, err := block.ParseKey(key)
		if err != nil {
			continue
		}
		if layoutID != "" && k.LayoutID != layoutID {
			continue
		}
		if shard != nil && k.Shard != *shard {
			continue
		}
		if prefix != "" && !strings.HasPrefix(key, prefix) {
			continue
		}
		if after != "" && key <= after {
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if len(keys) > limit {
		keys = keys[:limit]
	}

	out := make([]BlockInfo, 0, len(keys))
	for _, key := range keys {
		k, err := block.ParseKey(key)
		if err != nil {
			continue
		}
		out = append(out, BlockInfo{
			Key:        key,
			LayoutID:   k.LayoutID,
			PPRank:     k.Shard.PPRank,
			DCPRank:    k.Shard.DCPRank,
			TPRank:     k.Shard.TPRank,
			SegmentSeq: s.index[key],
			BlockBytes: s.kvSpec.BlockBytes,
		})
	}
	return out, nil
}

// normalizeListLimit 把请求条数收敛到 [1, MaxListLimit]，非正值取缺省（D276）。
func normalizeListLimit(limit int) int {
	if limit <= 0 {
		return DefaultListLimit
	}
	if limit > MaxListLimit {
		return MaxListLimit
	}
	return limit
}

// VerifyBlock 逐块校验段头与块字节（D276、D312），只读不改状态。key 取三段键规范形态。
func (s *Store) VerifyBlock(key string) (res VerifyResult) {
	res = VerifyResult{BlockHash: key, Status: VerifyMissing}
	var seq int64
	defer func() {
		s.incVerify(res.Status == VerifyOK)
		if res.Status == VerifyOK {
			s.metrics.IncVerify("ok")
		} else {
			s.metrics.IncVerify("fail")
		}
		if res.Status != VerifyOK {
			s.log.Error("block verify failed", telemetry.Fields{
				NodeID:     s.nodeID,
				BlockHash:  key,
				SegmentSeq: seq,
				Result:     res.Status,
				Reason:     res.Status,
				Layer:      "local",
			})
		}
	}()

	s.mu.RLock()
	defer s.mu.RUnlock()

	var ok bool
	seq, ok = s.index[key]
	if !ok {
		return res
	}
	hbuf := make([]byte, HeaderSize)
	if _, err := s.f.ReadAt(hbuf, s.offset(seq)); err != nil {
		return res
	}
	h, err := Decode(hbuf)
	if err != nil || h.State != StateWritten {
		return res
	}
	if h.Key.Canonical() != key || h.BlockBytes != s.kvSpec.BlockBytes {
		res.Status = VerifyCRCMismatch
		return res
	}
	data := make([]byte, h.BlockBytes)
	if _, err := s.f.ReadAt(data, s.offset(seq)+HeaderSize); err != nil {
		res.Status = VerifyCRCMismatch
		return res
	}
	if !block.VerifyCRC32C(data, h.DataCRC) {
		res.Status = VerifyCRCMismatch
		return res
	}
	res.Status = VerifyOK
	return res
}

// Stats 返回容量字节、段总数、占用段数、登记块数与高水位（D276）。
// 容量字节按段总数乘段长计算，段长含段头与对齐。
func (s *Store) Stats() SegmentStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return SegmentStats{
		CapacityBytes:    s.totalSegments * s.segmentSize,
		TotalSegments:    s.totalSegments,
		UsedSegments:     s.bm.UsedCount(),
		RegisteredBlocks: len(s.index),
		HighWater:        s.bm.HighWater(),
	}
}
