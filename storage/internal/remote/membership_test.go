package remote_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/TheWor1d877/KVFerry/storage/internal/remote"
	"github.com/TheWor1d877/KVFerry/storage/internal/telemetry"
)

// TestMembershipSaveLoadSorted 覆盖成员快照落盘与读回（D282）：文件内容成员按
// 字典序，副本数原样保留，读回成员同样有序。
func TestMembershipSaveLoadSorted(t *testing.T) {
	dir := t.TempDir()
	path := remote.MembershipPath(dir)
	if path != filepath.Join(dir, "remote-ring.json") {
		t.Fatalf("membership path = %q", path)
	}
	want := remote.Membership{Members: []string{"r3", "r1", "r2"}, ReplicationFactor: 2}
	if err := remote.SaveMembership(path, want, telemetry.New()); err != nil {
		t.Fatalf("save membership: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read snapshot: %v", err)
	}
	text := string(raw)
	if !strings.Contains(text, `"members":["r1","r2","r3"]`) {
		t.Errorf("snapshot members not sorted: %s", text)
	}
	if !strings.Contains(text, `"replication_factor":2`) {
		t.Errorf("snapshot replication factor missing: %s", text)
	}
	got, ok := remote.LoadMembership(path, telemetry.New())
	if !ok {
		t.Fatal("load membership = no snapshot, want snapshot")
	}
	if got.ReplicationFactor != 2 || strings.Join(got.Members, ",") != "r1,r2,r3" {
		t.Errorf("loaded membership = %+v", got)
	}
}

// TestMembershipChanged 覆盖成员新增、移除、副本数变化与相同（D282）。
func TestMembershipChanged(t *testing.T) {
	prev := remote.Membership{Members: []string{"r1", "r2"}, ReplicationFactor: 2}
	cases := []struct {
		name    string
		current remote.Membership
		want    bool
	}{
		{"same", remote.Membership{Members: []string{"r2", "r1"}, ReplicationFactor: 2}, false},
		{"member added", remote.Membership{Members: []string{"r1", "r2", "r3"}, ReplicationFactor: 2}, true},
		{"member removed", remote.Membership{Members: []string{"r1"}, ReplicationFactor: 2}, true},
		{"replication factor changed", remote.Membership{Members: []string{"r1", "r2"}, ReplicationFactor: 3}, true},
	}
	for _, tc := range cases {
		if got := remote.Changed(prev, true, tc.current); got != tc.want {
			t.Errorf("%s: changed = %v, want %v", tc.name, got, tc.want)
		}
	}
	if remote.Changed(remote.Membership{}, false, prev) {
		t.Error("no previous snapshot should be treated as unchanged")
	}
}

// TestMembershipNoSnapshotWritesCurrent 覆盖无快照（D282）：首次读返回无快照，
// 写入当前快照后再读视为无变化。
func TestMembershipNoSnapshotWritesCurrent(t *testing.T) {
	dir := t.TempDir()
	path := remote.MembershipPath(dir)
	if _, ok := remote.LoadMembership(path, telemetry.New()); ok {
		t.Fatal("load missing snapshot = ok, want no snapshot")
	}
	current := remote.Membership{Members: []string{"r1", "r2"}, ReplicationFactor: 1}
	if err := remote.SaveMembership(path, current, telemetry.New()); err != nil {
		t.Fatalf("save current snapshot: %v", err)
	}
	prev, ok := remote.LoadMembership(path, telemetry.New())
	if !ok {
		t.Fatal("load after save = no snapshot, want snapshot")
	}
	if remote.Changed(prev, ok, current) {
		t.Error("first saved snapshot should be unchanged")
	}
}

// TestMembershipCorruptTreatedAsMissing 覆盖损坏文件按无快照处理并记日志（D282）。
func TestMembershipCorruptTreatedAsMissing(t *testing.T) {
	dir := t.TempDir()
	path := remote.MembershipPath(dir)
	if err := os.WriteFile(path, []byte("{not json"), 0o644); err != nil {
		t.Fatalf("write corrupt snapshot: %v", err)
	}
	logs := &logSpy{}
	if _, ok := remote.LoadMembership(path, telemetry.NewWithHook(logs.record)); ok {
		t.Fatal("load corrupt snapshot = ok, want no snapshot")
	}
	warns := logs.byMsg("remote membership snapshot unreadable")
	if len(warns) != 1 || warns[0].level != "warn" {
		t.Fatalf("corrupt snapshot logs = %+v", warns)
	}
}
