package segment

// Counters 是进程内块生命周期计数（D279）。
// 各字段累计自进程启动，复位不清零；EvictByReason 按驱逐原因分桶。
type Counters struct {
	PutSaved      int64
	PutExisting   int64
	Hits          int64
	Misses        int64
	VerifyOK      int64
	VerifyFail    int64
	TTLReleased   int64
	EvictByReason map[string]int64
}

// Snapshot 返回计数器的只读副本，map 逐项复制，调用方修改不影响 Store（D279）。
func (s *Store) Snapshot() Counters {
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	out := s.counters
	out.EvictByReason = make(map[string]int64, len(s.counters.EvictByReason))
	for reason, n := range s.counters.EvictByReason {
		out.EvictByReason[reason] = n
	}
	return out
}

func (s *Store) incPut(isNew bool) {
	s.statsMu.Lock()
	if isNew {
		s.counters.PutSaved++
	} else {
		s.counters.PutExisting++
	}
	s.statsMu.Unlock()
}

func (s *Store) incHit() {
	s.statsMu.Lock()
	s.counters.Hits++
	s.statsMu.Unlock()
}

func (s *Store) incMiss() {
	s.statsMu.Lock()
	s.counters.Misses++
	s.statsMu.Unlock()
}

func (s *Store) incVerify(ok bool) {
	s.statsMu.Lock()
	if ok {
		s.counters.VerifyOK++
	} else {
		s.counters.VerifyFail++
	}
	s.statsMu.Unlock()
}

func (s *Store) incEvict(reason string) {
	s.statsMu.Lock()
	s.counters.EvictByReason[reason]++
	if reason == ReasonTTLExpired {
		s.counters.TTLReleased++
	}
	s.statsMu.Unlock()
}
