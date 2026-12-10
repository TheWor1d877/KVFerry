package segment

import (
	"sort"
	"time"
)

// ReasonTTLExpired 是块存活期到期被释放的驱逐原因（D278）。
const ReasonTTLExpired = "ttl_expired"

// reasonSinkDemoted 与 main 的下沉回收原因同值（D50），不进 Prometheus 驱逐计数（D157）。
const reasonSinkDemoted = "sink_demoted"

// SweepExpired 释放写入时刻距 now 已达到 BlockTTL 的块，返回被释放的块哈希（D278）。
// BlockTTL 非正时直接返回空，块永不按 TTL 释放；哈希按升序返回，方便断言与日志复现。
func (s *Store) SweepExpired(now time.Time) []string {
	if s.blockTTL <= 0 {
		return nil
	}
	s.mu.RLock()
	expired := make([]string, 0)
	for hash, written := range s.writtenAt {
		if _, ok := s.index[hash]; !ok {
			continue
		}
		if now.Sub(written) >= s.blockTTL {
			expired = append(expired, hash)
		}
	}
	s.mu.RUnlock()
	sort.Strings(expired)

	released := make([]string, 0, len(expired))
	for _, hash := range expired {
		// 收集与释放之间可能有覆写刷新写入时刻，释放前重新确认仍到期。
		s.mu.RLock()
		written, ok := s.writtenAt[hash]
		stillExpired := ok && now.Sub(written) >= s.blockTTL
		s.mu.RUnlock()
		if !stillExpired {
			continue
		}
		if _, ok := s.DropBlock(hash, ReasonTTLExpired); ok {
			released = append(released, hash)
		}
	}
	return released
}
