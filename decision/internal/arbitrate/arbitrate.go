// Package arbitrate 实现决策算术与迟滞：形态裁决、逐层混合取回耗时、
// 重算耗时、按前缀哈希的迟滞比较与块期限算式（D70、D62、D71、D72、D89）。
package arbitrate

import (
	"sort"
	"time"
)

// Path 是 T1 取回带宽表的来源路径行键（D27），取值与标定产出的路径键逐字一致；
// 本机回环行只用于传输机制验证，不进决策查询（D91）。
type Path string

// T1 来源路径行键（D27、D91）。
const (
	PathDRAM       Path = "dram"
	PathNVMeDirect Path = "nvme-direct"
	PathNVMeStaged Path = "nvme-staged"
	PathTCPRemote  Path = "tcp-remote"
)

// Action 是决策动作（D68）：取回、重算、不可取回三值。
type Action int

// 决策动作三值（D68）。
const (
	ActionRetrieve Action = iota
	ActionRecompute
	ActionNotRetrievable
)

// String 返回动作的日志取值（D68）。
func (a Action) String() string {
	switch a {
	case ActionRetrieve:
		return "取回"
	case ActionRecompute:
		return "重算"
	default:
		return "不可取回"
	}
}

// 算术输出重算时的原因值（D68）：原因只在重算时有值。
const ReasonArithmetic = "算术判重算"

// Tables 是算术所需的表值入口：由代价表装载链注入实现，查询统一 25% 分位数口径（R16）。
// 表版本校验与装载在装载链内完成，本接口只消费装载后的表值。
type Tables interface {
	// FetchPath 返回 T1 路径行的稳态带宽（字节/秒）与固定开销（秒）（D27）；
	// 未标定路径返回 false，登记在该路径的块退回重算（D92）。
	FetchPath(path Path) (bandwidthBytesPerSec, fixedOverheadSec float64, ok bool)
	// ForwardDiscount 返回 T3 正向折扣，坐标为 decode 批与每步 prefill 段量（D28）。
	ForwardDiscount(decodeBatch, prefillTokens int) float64
	// TokenTime 返回 T2 每 token 时间（秒），按命中段 token 数取档（D27）。
	TokenTime(tokens int64) float64
	// BackwardBoost 返回 T3 反向增幅，坐标为拟发在飞块数与 decode 批（D28）。
	BackwardBoost(inflightBlocks, decodeBatch int) float64
	// HysteresisBand 返回迟滞带宽定值；定值归代价表，本包不定值（D72）。
	HysteresisBand() float64
}

// Snapshot 是取回算术引用的运行时快照读数：排队延迟与在途占用比例进耗时公式，
// decode 批、prefill 段量与拟发在飞块数是 T3 查表坐标；等待队列长度与近期平均
// decode 步时间进块期限算式（D71）。
type Snapshot struct {
	QueueDelaySec    float64 // 排队延迟，秒；排队延迟归快照（R20）
	InflightRatio    float64 // 在途取回带宽占用比例，区间 [0,1)
	DecodeBatch      int     // decode 批
	PrefillTokens    int     // 每步 prefill 段量
	InflightBlocks   int     // 本次决策拟发的在飞块数
	QueueLength      int     // 当前引擎等待队列长度（D67），来源：决策查询请求携带项，取回组件读引擎等待队列填入
	AvgDecodeStepSec float64 // 近期平均 decode 步时间，秒；来源：决策查询请求携带的钩子聚合值（D88 聚合随查询携带），钩子关闭或无数据时零值按保守缺省计（D71、D88）
}

// Replica 是命中块的一份登记候选：来源层路径与来源节点（D62）。
type Replica struct {
	Layer Path
	Node  string
}

// HitBlock 是一个命中块：块字节由形态口径换算，同块多份副本进来源层选路（D89）。
type HitBlock struct {
	Hash     string
	Bytes    int64
	Replicas []Replica
}

// Input 是一次决策算术的输入（D67）：前缀哈希链既定迟滞键也定块顺序，
// 命中块由调用方定位后传入，能否分块取回取自形态索引（D70）。
type Input struct {
	PrefixHashes  []string
	Blocks        []HitBlock
	Snapshot      Snapshot
	FormChunked   bool
	BytesPerToken int64
}

// SourceBlocks 是来源层块列表的一个分组（D68）：按来源层路径与来源节点分组，
// 组内块哈希按前缀深度顺序排列，跨来源节点的指令拆分以此为界。
type SourceBlocks struct {
	Layer  Path
	Node   string
	Hashes []string
}

// Decision 是决策算术的输出，字段对齐决策查询响应（D68）。
type Decision struct {
	Action           Action
	Layers           []SourceBlocks // 来源层块列表，组间按层路径与节点名升序；动作非取回时为空
	DeadlineMs       int64          // 块期限绝对时刻（单调毫秒），只随取回动作下发，同请求拆多条指令各指令同值（D71、D56、R54）
	Reason           string         // 只在重算时有值（D68）
	RetrieveSec      float64        // 取回估计耗时，供决策记录（D84）
	RecomputeSec     float64        // 重算估计耗时，供决策记录（D84）
	LookupOverheadMs float64        // 查表算术自测耗时（D75）
}

// Arbiter 是决策算术与迟滞：查表算术在迟滞临界区外完成，临界区只做读比较写回。
type Arbiter struct {
	tables Tables
	hyst   *hysteresis
	nowMs  func() int64 // 决策时刻读数，单调毫秒（R54）；测试注入固定值，缺省读本机单调时钟
}

// New 建立算术器：tables 为代价表装载后的表值入口（D27）。
func New(tables Tables) *Arbiter {
	return &Arbiter{tables: tables, hyst: newHysteresis(), nowMs: monotonicMs}
}

// Decide 对给定前缀算两笔耗时并按迟滞输出动作（D62、D72）：
// 命中形态不支持分块取回时直接输出不可取回，不查表（D70）。
// 动作是取回时按 D71 算式填块期限：决策时刻加等待队列长度乘近期平均 decode
// 步时间乘保守系数加命中段重算时间，重算时间复用本次决策的重算耗时（D71）。
func (a *Arbiter) Decide(in Input) Decision {
	start := time.Now()
	if !in.FormChunked {
		return Decision{Action: ActionNotRetrievable, LookupOverheadMs: elapsedMs(start)}
	}
	retrieve, groups, ok := a.retrieveCost(in)
	recompute := a.recomputeCost(in)
	if !ok {
		// 登记路径全部缺行：该前缀退回重算，缺行事件由调用方记（D92）；
		// 取回耗时无表值依据，本结果不进迟滞比较也不写迟滞表（R62）；
		// 重算无指令，期限不填（D71）。
		return Decision{
			Action:           ActionRecompute,
			Reason:           ReasonArithmetic,
			RecomputeSec:     recompute,
			LookupOverheadMs: elapsedMs(start),
		}
	}
	action := a.hyst.resolve(prefixKey(in.PrefixHashes), retrieve, recompute, a.tables.HysteresisBand())
	d := Decision{
		Action:           action,
		RetrieveSec:      retrieve,
		RecomputeSec:     recompute,
		LookupOverheadMs: elapsedMs(start),
	}
	if action == ActionRetrieve {
		d.Layers = groups
		// 期限只随取回指令下发（D71、D56）；同请求拆多条指令共用本值（D56）。
		d.DeadlineMs = computeDeadlineMs(a.nowMs(), in.Snapshot.QueueLength, in.Snapshot.AvgDecodeStepSec, recompute)
	} else {
		d.Reason = ReasonArithmetic
	}
	return d
}

// OverheadWithinLimit 判定决策开销是否落限内（D75）：查表算术自测耗时与调用方
// 上报的上一次回调耗时合计，对照当前 decode 步时间的 1%；越线后的退回由调用方处理。
func OverheadWithinLimit(lookupMs, reportedMs, decodeStepMs float64) bool {
	return lookupMs+reportedMs <= decodeStepMs*0.01
}

// retrieveCost 按逐层混合口径算取回总耗时（D62）：每块从登记层位按本层路径口径计
// 排队延迟、固定开销与字节项，固定开销按来源节点一次计，同节点的各层共用一次。
// 同块多份副本按各候选的本层带宽项比耗时取最小者作来源层（D89）。
// 任一块的全部候选路径缺行时返回 false（D92）。
func (a *Arbiter) retrieveCost(in Input) (totalSec float64, groups []SourceBlocks, ok bool) {
	snap := in.Snapshot
	discount := a.tables.ForwardDiscount(snap.DecodeBatch, snap.PrefillTokens)
	keep := 1 - snap.InflightRatio

	type pick struct {
		layer Path
		node  string
	}
	picks := make([]pick, len(in.Blocks))
	layerBandwidth := make(map[Path]float64)
	layerBytes := make(map[Path]float64)
	nodeFixed := make(map[string]float64)
	for i, b := range in.Blocks {
		var best pick
		var bestCost float64
		found := false
		for _, r := range b.Replicas {
			bw, fixed, has := a.tables.FetchPath(r.Layer)
			if !has {
				continue // 候选路径缺行不参与选路（D92）
			}
			eff := bw * discount * keep
			if eff <= 0 {
				continue // 折扣与占用把有效带宽压到零时该候选不可用
			}
			layerBandwidth[r.Layer] = bw
			if cur, seen := nodeFixed[r.Node]; !seen || fixed > cur {
				nodeFixed[r.Node] = fixed // 同节点各层共用一次，取各层路径固定开销的最大值以免低估
			}
			cost := float64(b.Bytes) / eff
			if !found || cost < bestCost {
				best, bestCost, found = pick{layer: r.Layer, node: r.Node}, cost, true
			}
		}
		if !found {
			return 0, nil, false
		}
		picks[i] = best
		layerBytes[best.layer] += float64(b.Bytes)
	}

	// 排队延迟与固定开销按指令计，指令按来源节点拆分，每节点各一次。
	nodeNames := make([]string, 0, len(nodeFixed))
	for node := range nodeFixed {
		nodeNames = append(nodeNames, node)
	}
	sort.Strings(nodeNames)
	for _, node := range nodeNames {
		totalSec += snap.QueueDelaySec + nodeFixed[node]
	}
	layerPaths := make([]Path, 0, len(layerBytes))
	for path := range layerBytes {
		layerPaths = append(layerPaths, path)
	}
	sort.Slice(layerPaths, func(i, j int) bool { return layerPaths[i] < layerPaths[j] })
	for _, path := range layerPaths {
		totalSec += layerBytes[path] / (layerBandwidth[path] * discount * keep)
	}

	// 来源层块列表按来源层路径与来源节点分组，组内按前缀深度顺序（D68）。
	type groupKey struct {
		layer Path
		node  string
	}
	grouped := make(map[groupKey][]string)
	for i, b := range in.Blocks {
		key := groupKey{layer: picks[i].layer, node: picks[i].node}
		grouped[key] = append(grouped[key], b.Hash)
	}

	nodeByPath := make(map[Path][]string)
	for node := range nodeFixed {
		for _, p := range layerPaths {
			if _, hit := grouped[groupKey{layer: p, node: node}]; hit {
				nodeByPath[p] = append(nodeByPath[p], node)
			}
		}
	}
	for _, path := range layerPaths {
		nodes := nodeByPath[path]
		sort.Strings(nodes)
		for _, node := range nodes {
			groups = append(groups, SourceBlocks{Layer: path, Node: node, Hashes: grouped[groupKey{layer: path, node: node}]})
		}
	}
	return totalSec, groups, true
}

// recomputeCost 按命中段口径算重算耗时：命中段 token 数 × 每 token 时间 × 反向增幅。
func (a *Arbiter) recomputeCost(in Input) float64 {
	if in.BytesPerToken <= 0 {
		return 0
	}
	var tokens int64
	for _, b := range in.Blocks {
		tokens += b.Bytes / in.BytesPerToken
	}
	if tokens <= 0 {
		return 0
	}
	return float64(tokens) * a.tables.TokenTime(tokens) * a.tables.BackwardBoost(in.Snapshot.InflightBlocks, in.Snapshot.DecodeBatch)
}

func elapsedMs(start time.Time) float64 {
	return time.Since(start).Seconds() * 1000
}
