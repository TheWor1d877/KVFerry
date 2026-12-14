package route

import (
	"encoding/binary"
	"hash/fnv"
)

// Pick 按 rendezvous 评分返回 nodes 中得分最高的节点地址，nodes 为空返回空串（D19）。
// session 是路由键（会话标识或空会话兜底键）；评分只依赖路由键与节点地址，与 nodes 顺序无关，
// 同一路由键在同一节点集上结果稳定，节点增删时只有原本选中被增删节点的路由键迁移到其他节点。
func Pick(session string, nodes []string) string {
	if len(nodes) == 0 {
		return ""
	}

	best := ""
	var bestScore uint64
	for i, node := range nodes {
		score := score(session, node)
		if i == 0 || score > bestScore || (score == bestScore && node < best) {
			best = node
			bestScore = score
		}
	}
	return best
}

// score 把 key 长度、key 与节点地址依次写入 FNV-1a 64 位哈希，避免拼接歧义。
func score(key, node string) uint64 {
	h := fnv.New64a()
	var keyLen [8]byte
	binary.BigEndian.PutUint64(keyLen[:], uint64(len(key)))
	_, _ = h.Write(keyLen[:])
	_, _ = h.Write([]byte(key))
	_, _ = h.Write([]byte(node))
	return h.Sum64()
}
