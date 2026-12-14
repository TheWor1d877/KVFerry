package segment

import (
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

func openStatsStore(t *testing.T, clock *fakeClock) *Store {
	t.Helper()
	s, err := Open(t.TempDir(), "node-1", testSpec(), 256*16, Options{
		Log:      telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {}),
		Now:      clock.Now,
		BlockTTL: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestSnapshotCounters(t *testing.T) {
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	s := openStatsStore(t, clock)

	putBlock(t, s, "aa01")
	putBlock(t, s, "aa01")
	if _, _, err := s.Get(testKeyStr("aa01")); err != nil {
		t.Fatalf("get hit: %v", err)
	}
	if _, _, err := s.Get(testKeyStr("bb01")); err == nil {
		t.Fatal("get miss should fail")
	}
	if res := s.VerifyBlock(testKeyStr("aa01")); res.Status != VerifyOK {
		t.Fatalf("verify = %s, want ok", res.Status)
	}
	if _, ok := s.DropBlock(testKeyStr("aa01"), ReasonExplicitRelease); !ok {
		t.Fatal("drop should succeed")
	}
	if res := s.VerifyBlock(testKeyStr("aa01")); res.Status != VerifyMissing {
		t.Fatalf("verify after drop = %s, want missing", res.Status)
	}

	snap := s.Snapshot()
	if snap.PutSaved != 1 || snap.PutExisting != 1 {
		t.Errorf("put = %d/%d, want 1/1", snap.PutSaved, snap.PutExisting)
	}
	if snap.Hits != 1 || snap.Misses != 1 {
		t.Errorf("hit/miss = %d/%d, want 1/1", snap.Hits, snap.Misses)
	}
	if snap.VerifyOK != 1 || snap.VerifyFail != 1 {
		t.Errorf("verify = %d/%d, want 1/1", snap.VerifyOK, snap.VerifyFail)
	}
	if got := snap.EvictByReason[ReasonExplicitRelease]; got != 1 {
		t.Errorf("evict_by_reason[explicit_release] = %d, want 1", got)
	}

	snap.EvictByReason[ReasonExplicitRelease] = 99
	if again := s.Snapshot(); again.EvictByReason[ReasonExplicitRelease] != 1 {
		t.Errorf("Snapshot must copy map, got %d", again.EvictByReason[ReasonExplicitRelease])
	}
}

func TestSnapshotTTLReleased(t *testing.T) {
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	s := openStatsStore(t, clock)
	putBlock(t, s, "aa01")
	clock.Advance(10 * time.Second)
	released := s.SweepExpired(clock.Now())
	if len(released) != 1 {
		t.Fatalf("released = %v, want one", released)
	}
	snap := s.Snapshot()
	if snap.TTLReleased != 1 {
		t.Errorf("ttl_released = %d, want 1", snap.TTLReleased)
	}
	if got := snap.EvictByReason[ReasonTTLExpired]; got != 1 {
		t.Errorf("evict_by_reason[ttl_expired] = %d, want 1", got)
	}
}
