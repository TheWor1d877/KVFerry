package quota

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestReserveOverwriteAndLimit(t *testing.T) {
	table := New()
	added, err := table.Reserve("tenant-a", "hash-1", 100, 1000)
	if err != nil || !added {
		t.Fatalf("reserve = %v, %v; want true, nil", added, err)
	}
	added, err = table.Reserve("tenant-a", "hash-1", 300, 1000)
	if err != nil || added {
		t.Fatalf("overwrite reserve = %v, %v; want false, nil", added, err)
	}
	if got := table.Used("tenant-a"); got != 100 {
		t.Errorf("used after overwrite = %d, want 100", got)
	}

	added, err = table.Reserve("tenant-a", "hash-2", 901, 1000)
	if !errors.Is(err, ErrQuotaExceeded) || added {
		t.Fatalf("over-limit reserve = %v, %v; want false, ErrQuotaExceeded", added, err)
	}
	if got := table.Used("tenant-a"); got != 100 {
		t.Errorf("used after rejection = %d, want 100", got)
	}
}

func TestReserveMultipleTenants(t *testing.T) {
	table := New()
	if _, err := table.Reserve("tenant-a", "hash-1", 100, 1000); err != nil {
		t.Fatalf("reserve tenant-a: %v", err)
	}
	if _, err := table.Reserve("tenant-b", "hash-1", 40, 1000); err != nil {
		t.Fatalf("reserve tenant-b: %v", err)
	}
	if got := table.Used("tenant-a"); got != 100 {
		t.Errorf("tenant-a used = %d, want 100", got)
	}
	if got := table.Used("tenant-b"); got != 40 {
		t.Errorf("tenant-b used = %d, want 40", got)
	}

	affected := table.Release("hash-1")
	if len(affected) != 2 || affected[0] != "tenant-a" || affected[1] != "tenant-b" {
		t.Fatalf("release affected = %v, want [tenant-a tenant-b]", affected)
	}
	if table.Used("tenant-a") != 0 || table.Used("tenant-b") != 0 {
		t.Errorf("used after release = %d %d, want 0 0", table.Used("tenant-a"), table.Used("tenant-b"))
	}
}

func TestRollbackOnlyUndoesReservation(t *testing.T) {
	table := New()
	if _, err := table.Reserve("tenant-a", "hash-1", 100, 1000); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	table.Rollback("tenant-a", "hash-2")
	if got := table.Used("tenant-a"); got != 100 {
		t.Errorf("rollback unknown hash changed used to %d, want 100", got)
	}
	table.Rollback("tenant-a", "hash-1")
	if got := table.Used("tenant-a"); got != 0 {
		t.Errorf("rollback reserved hash used = %d, want 0", got)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	table := New()
	if _, err := table.Reserve("tenant-b", "hash-2", 20, 1000); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if _, err := table.Reserve("tenant-a", "hash-1", 10, 1000); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	snapshot := table.Snapshot()
	if len(snapshot.Tenants) != 2 || snapshot.Tenants[0].Tenant != "tenant-a" {
		t.Fatalf("snapshot tenants = %+v, want tenant-a first", snapshot.Tenants)
	}

	restored := New()
	restored.Load(snapshot)
	if restored.Used("tenant-a") != 10 || restored.Used("tenant-b") != 20 {
		t.Errorf("loaded used = %d %d, want 10 20", restored.Used("tenant-a"), restored.Used("tenant-b"))
	}
}

func TestReconcileDropsMissingBlocks(t *testing.T) {
	table := New()
	if _, err := table.Reserve("tenant-a", "keep", 10, 1000); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if _, err := table.Reserve("tenant-a", "drop", 20, 1000); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	table.Reconcile(func(hash string) bool { return hash == "keep" })
	if got := table.Used("tenant-a"); got != 10 {
		t.Errorf("used after reconcile = %d, want 10", got)
	}
	hashes := table.Snapshot().Tenants[0].Hashes
	if len(hashes) != 1 || hashes[0].BlockHash != "keep" {
		t.Errorf("remaining hashes = %+v, want [keep]", hashes)
	}
}

func TestPersistWritesReadableSnapshot(t *testing.T) {
	table := New()
	if _, err := table.Reserve("tenant-a", "hash-1", 100, 1000); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	path := filepath.Join(t.TempDir(), "tenants.snapshot")
	if err := table.Persist(path); err != nil {
		t.Fatalf("persist: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat snapshot: %v", err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Errorf("snapshot mode = %o, want 644", info.Mode().Perm())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read snapshot: %v", err)
	}
	want := `{
  "tenants": [
    {
      "tenant": "tenant-a",
      "used_bytes": 100,
      "hashes": [
        {
          "block_hash": "hash-1",
          "bytes": 100
        }
      ]
    }
  ]
}`
	if string(raw) != want {
		t.Errorf("snapshot content = %s, want %s", raw, want)
	}
}
