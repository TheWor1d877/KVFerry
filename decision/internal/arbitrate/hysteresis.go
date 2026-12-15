package arbitrate

import (
	"hash/fnv"
	"math"
	"strconv"
	"sync"

	"github.com/TheWor1d877/KVFerry/decision/internal/index"
)

// hysteresisShards 是迟滞表分片数：按前缀哈希分片降锁竞争（D72）。
const hysteresisShards = 16

// hysteresis 按前缀哈希存上一次决策动作（D72）：读上一次结果、带内比较与写回
// 在同一临界区内完成，查表算术在临界区外算完再进来。
type hysteresis struct {
	shards [hysteresisShards]shard
}

type shard struct {
	mu   sync.Mutex
	last map[uint64]Action
}

func newHysteresis() *hysteresis {
	return &hysteresis{}
}

// resolve 在临界区内做带内沿用与写回（D72）：band 为代价表定值，两笔耗时中
// 较小者达到较大者的 band 比例以上判带内，带内沿用上一次动作；带外取耗时小的
// 一侧，两笔相等取重算；首次决策无旧结果可沿用，按裸比较写回初值。
func (h *hysteresis) resolve(key uint64, retrieveSec, recomputeSec, band float64) Action {
	s := &h.shards[key%hysteresisShards]
	s.mu.Lock()
	defer s.mu.Unlock()
	last, has := s.last[key]
	inBand := band > 0 && math.Min(retrieveSec, recomputeSec) >= band*math.Max(retrieveSec, recomputeSec)
	var action Action
	switch {
	case has && inBand:
		action = last
	case retrieveSec < recomputeSec:
		action = ActionRetrieve
	default:
		action = ActionRecompute
	}
	if !has || action != last {
		if s.last == nil {
			s.last = make(map[uint64]Action)
		}
		s.last[key] = action
	}
	return action
}

// prefixKey 由前缀三段键链算迟滞键（D67、键空间升级）：链内逐个键以分隔字节
// 混入布局、分片与块哈希三段，链长参与；不同深度的前缀互不同键，同一块哈希链
// 在布局或分片不同时也互不同键，迟滞沿用不跨布局、不跨分片。
func prefixKey(keys []index.Key) uint64 {
	h := fnv.New64a()
	for _, k := range keys {
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(k.String()))
	}
	_, _ = h.Write([]byte(strconv.Itoa(len(keys))))
	return h.Sum64()
}
