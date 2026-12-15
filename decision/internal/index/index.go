package index

import (
	"sort"
	"sync"

	"github.com/TheWor1d877/KVFerry/storage/api"
)

// Record 是登记条目，四项见 D53：层、节点、偏移与长度。
type Record struct {
	Layer  api.BlockLayer
	Node   string
	Offset int64
	Length int64
}

// Index 是三段键到登记的映射，按节点分片保存，跨节点同键多份各记各的（R29、D53）。
// 键是（layout_id, shard_id, block_hash）三段键：同 block_hash 不同 layout_id
// 或不同 shard_id 的条目互相不可见，键空间升级后不再有裸块哈希入口。
type Index struct {
	mu    sync.RWMutex
	nodes map[string]map[Key]Record
}

// New 建立空索引（D53）。
func New() *Index {
	return &Index{nodes: make(map[string]map[Key]Record)}
}

// Insert 在节点登记内插入或覆盖一条（D53），键为三段键。
func (ix *Index) Insert(node string, key Key, r Record) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	shard := ix.nodes[node]
	if shard == nil {
		shard = make(map[Key]Record)
		ix.nodes[node] = shard
	}
	r.Node = node
	shard[key] = r
}

// Delete 删除节点登记内的一条，不存在时无动作（D53）。
func (ix *Index) Delete(node string, key Key) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if shard := ix.nodes[node]; shard != nil {
		delete(shard, key)
	}
}

// Replace 整体替换节点登记（D49）：全量重报分片收齐后调用。
func (ix *Index) Replace(node string, records map[Key]Record) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	shard := make(map[Key]Record, len(records))
	for key, r := range records {
		r.Node = node
		shard[key] = r
	}
	ix.nodes[node] = shard
}

// Lookup 返回节点登记内的一条（D53）。
func (ix *Index) Lookup(node string, key Key) (Record, bool) {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	r, ok := ix.nodes[node][key]
	return r, ok
}

// Nodes 返回有登记分片的节点名升序（D53）。
func (ix *Index) Nodes() []string {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	out := make([]string, 0, len(ix.nodes))
	for node := range ix.nodes {
		out = append(out, node)
	}
	sort.Strings(out)
	return out
}

// Count 返回节点登记条数，节点无分片返回零（D53）。
func (ix *Index) Count(node string) int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return len(ix.nodes[node])
}

// Keys 返回节点登记的三段键升序（键串序），供心跳对账做注销差集（D54）与
// 管理端导出。
func (ix *Index) Keys(node string) []Key {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	out := make([]Key, 0, len(ix.nodes[node]))
	for key := range ix.nodes[node] {
		out = append(out, key)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}
