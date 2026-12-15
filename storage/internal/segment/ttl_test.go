package segment

import (
	"testing"
	"time"

	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

type fakeClock struct {
	t time.Time
}

func (c *fakeClock) Now() time.Time {
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.t = c.t.Add(d)
}

func openTTLStore(t *testing.T, dir string, clock *fakeClock, ttl time.Duration) *Store {
	t.Helper()
	s, err := Open(dir, "node-1", testSpec(), 256*16, Options{
		Log:      telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {}),
		Now:      clock.Now,
		BlockTTL: ttl,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func putBlock(t *testing.T, s *Store, hash string) {
	t.Helper()
	if _, _, err := s.Put(testKeyStr(hash), make([]byte, testSpec().BlockBytes)); err != nil {
		t.Fatalf("put %s: %v", hash, err)
	}
}

func TestSweepExpiredReleasesOnlyExpired(t *testing.T) {
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	s := openTTLStore(t, t.TempDir(), clock, 10*time.Second)
	putBlock(t, s, "aa01")
	putBlock(t, s, "aa02")

	clock.Advance(5 * time.Second)
	putBlock(t, s, "bb01")
	clock.Advance(5 * time.Second)

	released := s.SweepExpired(clock.Now())
	if len(released) != 2 || !containsKey(released, testKeyStr("aa01")) || !containsKey(released, testKeyStr("aa02")) {
		t.Fatalf("released = %v, want aa01 and aa02", released)
	}
	blocks, err := s.ListByPrefix("", nil, "", "", 0)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(blocks) != 1 || blocks[0].Key != testKeyStr("bb01") {
		t.Fatalf("remaining = %+v, want only bb01", blocks)
	}
	snap := s.Snapshot()
	if snap.TTLReleased != 2 {
		t.Errorf("ttl_released = %d, want 2", snap.TTLReleased)
	}
	if got := snap.EvictByReason[ReasonTTLExpired]; got != 2 {
		t.Errorf("evict_by_reason[ttl_expired] = %d, want 2", got)
	}
}

func TestSweepExpiredDisabled(t *testing.T) {
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	s := openTTLStore(t, t.TempDir(), clock, 0)
	putBlock(t, s, "aa01")
	clock.Advance(time.Hour)
	if released := s.SweepExpired(clock.Now()); len(released) != 0 {
		t.Fatalf("released = %v, want none with TTL disabled", released)
	}
	if _, _, err := s.Get(testKeyStr("aa01")); err != nil {
		t.Fatalf("block should remain: %v", err)
	}
}

func TestPutRefreshResetsTTL(t *testing.T) {
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	s := openTTLStore(t, t.TempDir(), clock, 10*time.Second)
	putBlock(t, s, "aa01")

	clock.Advance(8 * time.Second)
	putBlock(t, s, "aa01")
	clock.Advance(5 * time.Second)
	if released := s.SweepExpired(clock.Now()); len(released) != 0 {
		t.Fatalf("released = %v, want none after rewrite", released)
	}

	clock.Advance(5 * time.Second)
	released := s.SweepExpired(clock.Now())
	if len(released) != 1 || released[0] != testKeyStr("aa01") {
		t.Fatalf("released = %v, want [aa01]", released)
	}
}

func TestRestartResetsTTLFromStartup(t *testing.T) {
	dir := t.TempDir()
	clock := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}

	first := openTTLStore(t, dir, clock, 10*time.Second)
	putBlock(t, first, "aa01")
	if err := first.Close(); err != nil {
		t.Fatalf("close first: %v", err)
	}

	clock.Advance(time.Hour)
	second, err := Open(dir, "node-1", testSpec(), 256*16, Options{
		Log:      telemetry.NewWithHook(func(level, msg string, f telemetry.Fields, line []byte) {}),
		Now:      clock.Now,
		BlockTTL: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer second.Close()

	if released := second.SweepExpired(clock.Now()); len(released) != 0 {
		t.Fatalf("released = %v, want none right after restart", released)
	}
	blocks, err := second.ListByPrefix("", nil, "", "", 0)
	if err != nil || len(blocks) != 1 {
		t.Fatalf("blocks after restart = %+v, err = %v, want aa01", blocks, err)
	}

	clock.Advance(10 * time.Second)
	released := second.SweepExpired(clock.Now())
	if len(released) != 1 || released[0] != testKeyStr("aa01") {
		t.Fatalf("released = %v, want [aa01] after full TTL", released)
	}
}
