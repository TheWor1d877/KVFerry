// Package quota 按租户维护驻留块字节账本（D284）。
package quota

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// ErrQuotaExceeded 表示新增块后租户驻留字节超过上限。
var ErrQuotaExceeded = errors.New("quota exceeded")

type tenantUsage struct {
	used   int64
	hashes map[string]int64
}

// Table 是租户到驻留字节与块哈希的账本，互斥锁保护。
type Table struct {
	mu      sync.Mutex
	tenants map[string]*tenantUsage
}

// New 建立空账本。
func New() *Table {
	return &Table{tenants: map[string]*tenantUsage{}}
}

// Reserve 为租户登记新块（D284）：同租户已有该块哈希时不重复计字节，返回
// added=false；新增后超过 limit 返回 ErrQuotaExceeded；登记成功返回 added=true。
func (t *Table) Reserve(tenant, hash string, bytes, limit int64) (bool, error) {
	if bytes < 0 {
		return false, fmt.Errorf("quota reserve bytes must be non-negative, got %d", bytes)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	usage, ok := t.tenants[tenant]
	if !ok {
		usage = &tenantUsage{hashes: map[string]int64{}}
		t.tenants[tenant] = usage
	}
	if _, exists := usage.hashes[hash]; exists {
		return false, nil
	}
	// limit 为 0 表示不限制（D284）。
	if limit > 0 && usage.used+bytes > limit {
		return false, ErrQuotaExceeded
	}
	usage.hashes[hash] = bytes
	usage.used += bytes
	return true, nil
}

// Rollback 撤销一次新增登记（D284）：只回滚该租户该次 Reserve 增加的字节。
func (t *Table) Rollback(tenant, hash string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	usage, ok := t.tenants[tenant]
	if !ok {
		return
	}
	bytes, exists := usage.hashes[hash]
	if !exists {
		return
	}
	delete(usage.hashes, hash)
	usage.used -= bytes
}

// Release 从所有租户账本删除块哈希并减字节（D284），返回受影响租户（升序）。
func (t *Table) Release(hash string) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	var affected []string
	for tenant, usage := range t.tenants {
		bytes, exists := usage.hashes[hash]
		if !exists {
			continue
		}
		delete(usage.hashes, hash)
		usage.used -= bytes
		affected = append(affected, tenant)
	}
	sort.Strings(affected)
	return affected
}

// Used 返回租户当前驻留字节。
func (t *Table) Used(tenant string) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if usage, ok := t.tenants[tenant]; ok {
		return usage.used
	}
	return 0
}

// TenantSnapshot 是单个租户的账本快照。
type TenantSnapshot struct {
	Tenant    string         `json:"tenant"`
	UsedBytes int64          `json:"used_bytes"`
	Hashes    []HashSnapshot `json:"hashes"`
}

// HashSnapshot 是单个块的字节数。
type HashSnapshot struct {
	BlockHash string `json:"block_hash"`
	Bytes     int64  `json:"bytes"`
}

// Snapshot 是全部租户的账本快照，字段形态见 D285。
type Snapshot struct {
	Tenants []TenantSnapshot `json:"tenants"`
}

// Snapshot 返回账本副本，租户与哈希按字典序排列。
func (t *Table) Snapshot() Snapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.snapshotLocked()
}

func (t *Table) snapshotLocked() Snapshot {
	tenants := make([]string, 0, len(t.tenants))
	for tenant := range t.tenants {
		tenants = append(tenants, tenant)
	}
	sort.Strings(tenants)
	out := Snapshot{Tenants: make([]TenantSnapshot, 0, len(tenants))}
	for _, tenant := range tenants {
		usage := t.tenants[tenant]
		hashes := make([]string, 0, len(usage.hashes))
		for hash := range usage.hashes {
			hashes = append(hashes, hash)
		}
		sort.Strings(hashes)
		entry := TenantSnapshot{Tenant: tenant, UsedBytes: usage.used, Hashes: make([]HashSnapshot, 0, len(hashes))}
		for _, hash := range hashes {
			entry.Hashes = append(entry.Hashes, HashSnapshot{BlockHash: hash, Bytes: usage.hashes[hash]})
		}
		out.Tenants = append(out.Tenants, entry)
	}
	return out
}

// Load 用快照替换账本，字节数按哈希条目重算。
func (t *Table) Load(snapshot Snapshot) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.tenants = map[string]*tenantUsage{}
	for _, entry := range snapshot.Tenants {
		if entry.Tenant == "" {
			continue
		}
		usage := &tenantUsage{hashes: map[string]int64{}}
		for _, hash := range entry.Hashes {
			if hash.BlockHash == "" {
				continue
			}
			usage.hashes[hash.BlockHash] = hash.Bytes
			usage.used += hash.Bytes
		}
		t.tenants[entry.Tenant] = usage
	}
}

// Reconcile 去掉盘上已不存在的块哈希（D285），已用字节随之重算。
func (t *Table) Reconcile(existing func(hash string) bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for tenant, usage := range t.tenants {
		removed := false
		for hash := range usage.hashes {
			if existing(hash) {
				continue
			}
			delete(usage.hashes, hash)
			removed = true
		}
		if !removed {
			continue
		}
		usage.used = 0
		for _, bytes := range usage.hashes {
			usage.used += bytes
		}
		if len(usage.hashes) == 0 {
			delete(t.tenants, tenant)
		}
	}
}

// Persist 原子写快照文件（D285）：同目录临时文件写完后改名，权限 0644。
func (t *Table) Persist(path string) error {
	t.mu.Lock()
	snapshot := t.snapshotLocked()
	t.mu.Unlock()

	raw, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal tenants snapshot: %w", err)
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".tenants-*.tmp")
	if err != nil {
		return fmt.Errorf("create tenants snapshot temp: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if _, err := tmp.Write(raw); err != nil {
		cleanup()
		return fmt.Errorf("write tenants snapshot: %w", err)
	}
	if err := tmp.Chmod(0o644); err != nil {
		cleanup()
		return fmt.Errorf("chmod tenants snapshot: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("sync tenants snapshot: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("close tenants snapshot: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("rename tenants snapshot: %w", err)
	}
	// 改名后同步目录项（D285）：只 fsync 临时文件不能保证改名落盘，掉电可能
	// 回退到旧快照，目录 fsync 让改名持久化。
	dirHandle, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open tenants snapshot dir: %w", err)
	}
	if err := dirHandle.Sync(); err != nil {
		_ = dirHandle.Close()
		return fmt.Errorf("sync tenants snapshot dir: %w", err)
	}
	if err := dirHandle.Close(); err != nil {
		return fmt.Errorf("close tenants snapshot dir: %w", err)
	}
	return nil
}
