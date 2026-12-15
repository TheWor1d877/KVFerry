package arbitrate

// SegmentRange 是请求携带的段范围（D264）：块号为前缀内绝对块号，block_count
// 为正整数。
type SegmentRange struct {
	StartBlock int
	BlockCount int
}

// SegmentDecision 是一段的裁决输出（D264）：动作、绝对期限、来源层、位图版本与
// 本段两笔账估计耗时。重算段期限为零；缺失段不出现在输出中。两笔账随响应携带
// 供决策记录（D84），段路径不再只有动作没有数值。
type SegmentDecision struct {
	StartBlock    int
	BlockCount    int
	Action        Action
	DeadlineMs    int64
	Layer         Path
	BitmapVersion uint64
	RetrieveSec   float64
	RecomputeSec  float64
}

// SegmentInput 是段级裁决的输入（D264）：Blocks 与 Bitmap 同源，Blocks 的下标
// 即前缀内绝对块号相对 StartBlock 的偏移；位图为空表示不做驻留过滤，按块候选
// 连续口径裁决。Snapshot 与算术口径字段沿用整段裁决。
type SegmentInput struct {
	Blocks             []HitBlock
	Snapshot           Snapshot
	FormChunked        bool
	BytesPerToken      int64
	ReplicaID          string
	InflightBytesPerMs int64
	Bitmap             []byte
	BitmapBlocks       int
	BitmapVersion      uint64
	StartBlock         int
	Segments           []SegmentRange
}

// DecideSegments 逐段比较取回与重算耗时（D264）：段内全部块须在位图内置位且
// 有候选副本，否则该段按缺失段处理，不出现在输出中；重算段期限为零；取回段
// 期限复用传输账期限算式。形态不支持分块取回时输出空，由调用方整批按重算处理。
func (a *Arbiter) DecideSegments(in SegmentInput) []SegmentDecision {
	if !in.FormChunked || len(in.Segments) == 0 {
		return nil
	}
	decisions := make([]SegmentDecision, 0, len(in.Segments))
	for _, seg := range in.Segments {
		if seg.BlockCount <= 0 {
			continue
		}
		offset := seg.StartBlock - in.StartBlock
		if offset < 0 || offset+seg.BlockCount > len(in.Blocks) {
			continue
		}
		blocks := in.Blocks[offset : offset+seg.BlockCount]
		if !segmentResident(blocks, seg, in) {
			continue
		}
		sub := Input{
			Blocks:             blocks,
			Snapshot:           in.Snapshot,
			FormChunked:        in.FormChunked,
			BytesPerToken:      in.BytesPerToken,
			ReplicaID:          in.ReplicaID,
			InflightBytesPerMs: in.InflightBytesPerMs,
		}
		for _, b := range blocks {
			sub.PrefixKeys = append(sub.PrefixKeys, b.Key)
		}
		sub.Snapshot.InflightRatio = a.inflightRatio(sub, sub.Snapshot.InflightRatio)
		retrieve, groups, _, ok := a.retrieveCost(sub, gearRatio(a.gearOf(sub.ReplicaID)))
		recompute := a.recomputeCost(sub)
		decision := SegmentDecision{
			StartBlock:    seg.StartBlock,
			BlockCount:    seg.BlockCount,
			Action:        ActionRetrieve,
			BitmapVersion: in.BitmapVersion,
			RetrieveSec:   retrieve,
			RecomputeSec:  recompute,
		}
		if ok && len(groups) > 0 {
			decision.Layer = groups[0].Layer
		}
		if !ok || (recompute > 0 && retrieve >= recompute) {
			decision.Action = ActionRecompute
			decisions = append(decisions, decision)
			continue
		}
		decision.DeadlineMs = a.segmentDeadline(
			a.nowMs(),
			sub.Snapshot.QueueLength,
			sub.Snapshot.AvgDecodeStepSec,
			retrieve,
			blocksBytes(blocks),
		)
		decisions = append(decisions, decision)
	}
	return decisions
}

// segmentResident 判断段内块是否全部驻留且有候选副本（D262、D264）：位图为空
// 表示不做过滤；位图长度不足按缺失处理；位未置位的块存在跨机候选时仍算驻留
// （D303：块被 sink 下沉远端后本机副本已驱逐，登记只剩远端节点，跨机取回段
// 进段裁决），replica_id 为空不判跨机（D301 缺省口径）。缺候选副本的块同样缺失。
func segmentResident(blocks []HitBlock, seg SegmentRange, in SegmentInput) bool {
	for i, b := range blocks {
		blockNo := seg.StartBlock + i
		if blockNo >= in.BitmapBlocks && len(in.Bitmap) > 0 {
			return false
		}
		if len(in.Bitmap) > 0 && !bitSet(in.Bitmap, blockNo) {
			// 位图缺失块按跨机候选放行（D303）：hasRemoteReplica 在 replica_id
			// 为空时恒为 false，维持位图缺失即缺失的现状口径。
			if !hasRemoteReplica(b, in.ReplicaID) {
				return false
			}
		}
		if b.Key.IsZero() || len(b.shards()[0].Replicas) == 0 {
			return false
		}
	}
	return true
}

// hasRemoteReplica 判断块候选是否有跨机登记（D303）：候选登记节点不等于查询
// 方 replica_id 即跨机；任一分片有跨机候选即算跨机；replica_id 为空恒为 false，
// 避免缺 replica_id 部署误判。
func hasRemoteReplica(b HitBlock, replicaID string) bool {
	if replicaID == "" {
		return false
	}
	for _, sh := range b.shards() {
		for _, r := range sh.Replicas {
			if r.Node != replicaID {
				return true
			}
		}
	}
	return false
}

// bitSet 读位图第 i 位，字节内低位在前（D262）。
func bitSet(bitmap []byte, i int) bool {
	if i < 0 {
		return false
	}
	byteIndex := i / 8
	if byteIndex >= len(bitmap) {
		return false
	}
	return bitmap[byteIndex]&(1<<uint(i%8)) != 0
}

// segmentDeadline 复用传输账期限算式（D264、D71）：等待队列长度乘近期平均
// decode 步时间乘保守系数，加传输项（段传输估计乘保守系数与段块字节按带宽
// 下界折算时间的较大者），再把偏移夹在期限上下限之间。
func (a *Arbiter) segmentDeadline(nowMs int64, queueLength int, avgStepSec, transmitSec float64, bytes int64) int64 {
	return a.computeDeadlineMs(nowMs, queueLength, avgStepSec, transmitSec, bytes)
}
