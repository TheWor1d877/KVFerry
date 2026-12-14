// Package arbitrate 实现决策算术与迟滞：形态裁决、逐层混合取回耗时、
// 重算耗时、按前缀哈希的迟滞比较与块期限算式（D70、D62、D71、D72、D89）。
package arbitrate

import (
	"math"
	"sort"
	"sync/atomic"
	"time"

	"github.com/TheWor1d877/KVFerry/decision/internal/index"
)

// Path 是 T1 取回带宽表的来源路径行键（D27），取值与标定产出的路径键逐字一致；
// 回环路径行只用于传输机制验证，不进决策查询（D91）。
type Path string

// T1 来源路径行键（D27、D91、D180）。
const (
	PathDRAM        Path = "dram"
	PathNVMeDirect  Path = "nvme-direct"
	PathNVMeStaged  Path = "nvme-staged"
	PathTCPLoopback Path = "tcp-loopback"
	PathTCPRemote   Path = "tcp-remote"
	PathRDMAHBM     Path = "rdma-hbm"    // 跨机 RDMA 直落显存行（D180、D183）
	PathRDMAPinned  Path = "rdma-pinned" // 跨机 RDMA 主机中转行（D180、D183）
)

// TransferPath 是装配期路径口径（D183）：跨机取回走 tcp 或 rdma，与 connector
// 侧 transfer_path 同名同值；映射随装配期确定，决策查询期间不重读配置（D183）。
type TransferPath string

// 装配期路径两值（D183）。
const (
	TransferTCP  TransferPath = "tcp"
	TransferRDMA TransferPath = "rdma"
)

// Topology 是装配期拓扑口径（D183）：rdma 路径下接收落点直落显存或主机中转，
// 决定跨机登记块取 rdma-hbm 还是 rdma-pinned 行。
type Topology string

// 装配期拓扑两值（D183）：hbm 直落显存，pinned 主机中转。
const (
	TopologyHBM    Topology = "hbm"
	TopologyPinned Topology = "pinned"
)

// DirectMode 是装配期直连定档的决策声明值（D248）：gds 与 compat 表示直连可用，
// disabled 表示定档退 pinned；声明值经环境变量 KVFERRY_DECISION_DIRECT_MODE 注入，
// 是决策侧账目映射声明（D306），引擎侧直连装配开关独立经 kv-transfer-config 下发，
// 运行期不联动校验，账目以声明值为准（D248、R144）。
type DirectMode string

// 直连定档三值（D248）。
const (
	DirectGDS      DirectMode = "gds"
	DirectCompat   DirectMode = "compat"
	DirectDisabled DirectMode = "disabled"
)

// PathOfLayer 把登记层位映射成表行路径（D183、D249）：同主机登记块按装配期直连
// 定档映射——direct 取 gds 或 compat 时取 nvme-direct 行，disabled（含未声明零值）
// 取 tcp-loopback 行；跨机登记按装配期 transfer_path 选行——rdma 按装配期拓扑取
// rdma-hbm（直落显存）或 rdma-pinned（主机中转，拓扑缺省与未识别取值落主机中
// 转），tcp 取 tcp-remote，映射不随直连定档改变（D249）。映射随装配期确定，决策
// 查询期间不重读（D249）。选出的行缺表值时按缺行截断口径退回重算（D92）。
func PathOfLayer(remote bool, tp TransferPath, topo Topology, direct DirectMode) Path {
	if !remote {
		if direct == DirectGDS || direct == DirectCompat {
			return PathNVMeDirect
		}
		return PathTCPLoopback
	}
	if tp == TransferRDMA {
		if topo == TopologyHBM {
			return PathRDMAHBM
		}
		return PathRDMAPinned
	}
	return PathTCPRemote
}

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

// inflightRatioCap 是在途占用比例的显式竞争上限（D173、R109）：比例统一钳到
// [0, 0.9]，keep 项保有 0.1 下限，杜绝 1−ratio 数值下溢把取回账放大十几个数量级
// 的灾难（实测曾钳到 Nextafter(1,0) 使 keep≈1e-16、账达 1e15 秒量级）；竞争幅度
// 的经济性裁决交给两笔账比较与迟滞（D72）。
const inflightRatioCap = 0.9

// Tables 是算术所需的表值入口：由代价表装载链注入实现，查询统一 25% 分位数口径（R16）。
// 表版本校验与装载在装载链内完成，本接口只消费装载后的表值。
type Tables interface {
	// FetchPath 返回 T1 路径行的稳态带宽（字节/秒）与固定开销（秒）（D27）；
	// 未标定路径返回 false，登记在该路径的块退回重算（D92）。
	FetchPath(path Path) (bandwidthBytesPerSec, fixedOverheadSec float64, ok bool)
	// FetchMinBlock 返回 T1 路径行的最小档字节数与 p25 直测耗时（秒）（D27）；
	// 块字节低于最小档时按直测值线性折算，固定开销已含在直测值内。最小档
	// 未标定返回 false，调用方按带宽项加固定开销直算。
	FetchMinBlock(path Path) (minBlockBytes int64, minBlockSec float64, ok bool)
	// ForwardDiscount 返回 T3 正向折扣，坐标为 decode 批与每步 prefill 段量（D28）。
	ForwardDiscount(decodeBatch, prefillTokens int) float64
	// TokenTime 返回 T2 每 token 时间（秒），按命中段 token 数取档（D27）。
	TokenTime(tokens int64) float64
	// BackwardBoost 返回 T3 反向增幅，坐标为拟发在飞块数与 decode 批（D28）。
	BackwardBoost(inflightBlocks, decodeBatch int) float64
	// HysteresisBand 返回迟滞带宽定值；定值归代价表，本包不定值（D72）。
	HysteresisBand() float64
}

// GearReading 是一个副本档位槽的单次快照读数（D117）：档位块数与满额块数取
// 该槽最新值；读数缺失（零值）由调用方按满额缺省计（D116）。
type GearReading struct {
	GearBlocks int64
	FullBlocks int64
}

// GearSource 是档位读数源（D116、D117）：装配把按副本标识取槽的读数源注入
// 仲裁，仲裁按请求携带的副本标识取对应槽读数；接口只暴露单次快照读取，读数
// 更新在下一次决策生效，进行中的决策用进入时的读数（D116）。
type GearSource interface {
	GearOf(replicaID string) GearReading
}

// Option 注入算术器的装配依赖。
type Option func(*Arbiter)

// WithGearSource 注入档位读数源（D117）：未注入或读数源对请求副本标识无槽时
// 按满额缺省（D116）。
func WithGearSource(g GearSource) Option {
	return func(a *Arbiter) { a.gears = g }
}

// WithDeadlineParams 注入期限算式口径（D71）：带宽下界与上下限随机器与部署形态
// 变，装配期按标定与实测结论注入；未注入时用 DefaultDeadlineParams 一组缺省。
func WithDeadlineParams(p DeadlineParams) Option {
	return func(a *Arbiter) {
		def := DefaultDeadlineParams()
		if p.FetchFloorBytesPerSec > 0 {
			def.FetchFloorBytesPerSec = p.FetchFloorBytesPerSec
		}
		if p.FloorMs > 0 {
			def.FloorMs = p.FloorMs
		}
		if p.CapMs > 0 {
			def.CapMs = p.CapMs
		}
		if p.FixedTailMs > 0 {
			def.FixedTailMs = p.FixedTailMs
		}
		a.deadline = def
	}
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
	QueueLength      int     // 当前引擎等待队列长度（D67），来源：决策查询请求携带项；生产装配由 connector 取调度器待发块数代理填入（D212）
	AvgDecodeStepSec float64 // 近期平均 decode 步时间，秒；来源：决策查询请求携带的钩子聚合值（D88 聚合随查询携带），钩子关闭或无数据时零值按保守缺省计（D71、D88）
}

// Replica 是命中块的一份登记候选：来源层路径与来源节点（D62）。
type Replica struct {
	Layer Path
	Node  string
}

// ShardHit 是一个分片的命中候选（PDM2）：分片三段键（布局与块哈希同逻辑块、
// 分片段为本分片）与该分片在各节点的候选副本。逻辑块的全部分片都有候选副本时
// 该逻辑块才算命中，命中深度按逻辑块计。
type ShardHit struct {
	Key      index.Key
	Replicas []Replica
}

// HitBlock 是一个命中块：定位键为三段键（布局，分片，块哈希），块字节由形态
// 口径换算，同键多份副本进来源层选路（D89）。Bytes 是单分片块字节，重算口径与
// 分片字节计量都以它为准，不乘分片数（PDM2）；Shards 是分片级候选，顺序与请求
// 布局分片集一致，为空表示单分片块、按 Replicas 处理。
type HitBlock struct {
	Key      index.Key
	Bytes    int64
	Replicas []Replica
	Shards   []ShardHit
}

// shards 返回逻辑块的分片级候选（PDM2）：显式分片集为空时按单分片口径把逻辑块
// 自身的候选当作唯一分片，单分片与多分片两条口径在算术层同构。
func (b HitBlock) shards() []ShardHit {
	if len(b.Shards) > 0 {
		return b.Shards
	}
	return []ShardHit{{Key: b.Key, Replicas: b.Replicas}}
}

// shardCount 返回逻辑块的分片数（PDM2）：显式分片集为空按单分片计。
func (b HitBlock) shardCount() int {
	if len(b.Shards) > 0 {
		return len(b.Shards)
	}
	return 1
}

// Input 是一次决策算术的输入（D67）：前缀三段键链既定迟滞键也定块顺序，
// 迟滞键混入布局与分片，布局或分片不一致的前缀互不沿用旧动作；
// 命中块由调用方定位后传入，能否分块取回取自形态索引（D70）。副本标识随请求
// 携带（D67），仲裁按它取对应槽的档位读数（D117），空标识按满额缺省（D116）。
// InflightBytesPerMs 是在途取回的窗口聚合搬运速率（字节/毫秒，D100 窗口实测
// 口径），随决策查询请求携带（D88 快照随查询携带）；零值表示无数据或无在途
// 传输，换算不生效保持现状口径（D173 的 keep 项取快照原值）。
type Input struct {
	PrefixKeys         []index.Key
	Blocks             []HitBlock
	Snapshot           Snapshot
	FormChunked        bool
	BytesPerToken      int64
	ReplicaID          string
	InflightBytesPerMs int64
}

// ShardSource 是一个分片选路后的来源（PDM2）：分片三段键、来源层路径与来源节点。
type ShardSource struct {
	Key   index.Key
	Layer Path
	Node  string
}

// PlacedBlock 是一个逻辑块与它全部分片的来源（PDM2）：分片顺序与请求布局分片集
// 一致，单分片块只有一个元素；Key 是逻辑块三段键（分片段取首分片）。
type PlacedBlock struct {
	Key    index.Key
	Shards []ShardSource
}

// SourceBlocks 是来源层块列表的一个分组（D68）：按来源层路径与来源节点分组，
// 组内块按三段键以前缀深度顺序排列，跨来源节点的指令拆分以此为界。组的层位与
// 节点取逻辑块首个分片选中的来源（PDM2），单分片块即该块自身。
type SourceBlocks struct {
	Layer  Path
	Node   string
	Blocks []PlacedBlock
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
	GearBlocks       int64          // 本次算账用的档位块数读数（D116），读数缺失为零
	FullBlocks       int64          // 本次算账取比例的满额块数基数（D116），读数缺失为零
}

// Arbiter 是决策算术与迟滞：查表算术在迟滞临界区外完成，临界区只做读比较写回。
type Arbiter struct {
	tables   Tables
	gears    GearSource   // 档位读数源（D117），未注入时按满额缺省（D116）
	lastGear atomic.Value // 最近一次算账用的 GearReading，供打点对账（D116）
	hyst     *hysteresis
	deadline DeadlineParams // 期限算式口径（D71），装配期注入，缺省 DefaultDeadlineParams
	nowMs    func() int64   // 决策时刻读数，单调毫秒（R54）；测试注入固定值，缺省读进程内单调时钟
}

// New 建立算术器：tables 为代价表装载后的表值入口（D27），依赖经 Option 注入。
func New(tables Tables, opts ...Option) *Arbiter {
	a := &Arbiter{
		tables:   tables,
		hyst:     newHysteresis(),
		deadline: DefaultDeadlineParams(),
		nowMs:    monotonicMs,
	}
	for _, opt := range opts {
		opt(a)
	}
	return a
}

// Decide 对给定前缀算两笔耗时并按迟滞输出动作（D62、D72）：
// 命中形态不支持分块取回时直接输出不可取回，不查表（D70）。
// 档位折扣比例在仲裁进入时读一次，本次算术全程用同一值（D116、D117）：候选选路
// 与层汇总两处合成用同一比例，读数之间新上报到达不改变本次账。动作是取回时按
// D71 算式填块期限：决策时刻加等待队列长度乘近期平均 decode 步时间乘保守系数加
// 命中段传输估计乘保守系数，传输估计复用本次决策的传输账（D71），重算时间不进
// 期限，经济性比较由两笔账加迟滞承担（D72）。在途占用比例由请求携带的窗口聚合
// 速率换算填进快照（D88 快照随查询携带），经取回账的 keep 项生效（D173）。
func (a *Arbiter) Decide(in Input) Decision {
	start := time.Now()
	if !in.FormChunked {
		return Decision{Action: ActionNotRetrievable, LookupOverheadMs: elapsedMs(start)}
	}
	gear := a.gearOf(in.ReplicaID)
	a.lastGear.Store(gear)
	in.Snapshot.InflightRatio = a.inflightRatio(in, in.Snapshot.InflightRatio)
	retrieve, groups, usable, ok := a.retrieveCost(in, gearRatio(gear))
	truncated := truncateBlocks(in, usable)
	recompute := a.recomputeCost(truncated)
	if !ok {
		// 全部块缺行：该前缀退回重算，缺行事件由调用方记（D92）；
		// 取回耗时无表值依据，本结果不进迟滞比较也不写迟滞表（R62）；
		// 重算无指令，期限不填（D71）；重算账不经档位折扣（R79）。
		return Decision{
			Action:           ActionRecompute,
			Reason:           ReasonArithmetic,
			RecomputeSec:     recompute,
			LookupOverheadMs: elapsedMs(start),
		}
	}
	// 两笔账同口径（D92 部分取回）：取回与重算都按截断段计，尾部缺行块
	// 不进比较，剩余段无论如何本地算，不进决策账。
	action := a.hyst.resolve(prefixKey(in.PrefixKeys), retrieve, recompute, a.tables.HysteresisBand())
	d := Decision{
		Action:           action,
		RetrieveSec:      retrieve,
		RecomputeSec:     recompute,
		LookupOverheadMs: elapsedMs(start),
		GearBlocks:       gear.GearBlocks,
		FullBlocks:       gear.FullBlocks,
	}
	if action == ActionRetrieve {
		d.Layers = groups
		// 期限只随取回指令下发（D71、D56）；同请求拆多条指令共用本值（D56）。
		// 期限取传输账（retrieve 同源）兜取回通道故障，块字节和进尾部项，
		// 重算时间不进期限（D71）。
		d.DeadlineMs = a.computeDeadlineMs(a.nowMs(), in.Snapshot.QueueLength, in.Snapshot.AvgDecodeStepSec, retrieve, blocksBytes(truncated.Blocks))
	} else {
		d.Reason = ReasonArithmetic
	}
	return d
}

// EnumerateRetrieve 按既有选路与期限算式枚举取回块列表（D125）：供 force_action
// 旁路强制取回调用，只旁路最终动作选择这一步比较，块枚举、来源节点与逐块期限
// 计算仍走决策服务既有链路——候选选路与层汇总复用 retrieveCost，期限复用
// computeDeadlineMs，与正常仲裁路径（Decide）共用同一算式，不另立算式。
// 形态不支持分块取回（D70）或全部块候选缺行（D92 既有口径）时输出不可取回；
// 链中段缺行时按 D92 部分取回口径截断到缺行块之前，输出截断段的取回动作、
// 来源层块列表与块期限。不做迟滞比较，不读不写迟滞表；档位读数
// 不写回 LastGear 出口，旁路打点与记录不消费当次读数（D116 槽查询由调用方按需取）。
func (a *Arbiter) EnumerateRetrieve(in Input) (Decision, bool) {
	if !in.FormChunked {
		return Decision{Action: ActionNotRetrievable}, false
	}
	gear := a.gearOf(in.ReplicaID)
	// 在途占用比例换算与正常仲裁同口径（D88 快照随查询携带、D173 keep 项）。
	in.Snapshot.InflightRatio = a.inflightRatio(in, in.Snapshot.InflightRatio)
	totalSec, groups, usable, ok := a.retrieveCost(in, gearRatio(gear))
	if !ok {
		return Decision{Action: ActionNotRetrievable}, false
	}
	truncated := truncateBlocks(in, usable)
	recompute := a.recomputeCost(truncated)
	return Decision{
		Action: ActionRetrieve,
		Layers: groups,
		// 期限取传输账（totalSec 同源）兜取回通道故障，块字节和进尾部项，
		// 重算时间不进期限（D71）。
		DeadlineMs:   a.computeDeadlineMs(a.nowMs(), in.Snapshot.QueueLength, in.Snapshot.AvgDecodeStepSec, totalSec, blocksBytes(truncated.Blocks)),
		RetrieveSec:  totalSec,
		RecomputeSec: recompute,
		GearBlocks:   gear.GearBlocks,
		FullBlocks:   gear.FullBlocks,
	}, true
}

// truncateBlocks 把仲裁输入截到连续可用前缀段（D92 部分取回口径）：取回与重算
// 两笔账共用同一截断口径，usable 为 retrieveCost 返回的截断段块数，usable 越界
// 或非正时保持原输入（全量口径）。
func truncateBlocks(in Input, usable int) Input {
	if usable <= 0 || usable >= len(in.Blocks) {
		return in
	}
	truncated := in
	truncated.Blocks = in.Blocks[:usable]
	return truncated
}

// gearOf 取请求副本标识对应槽的读数（D117）：读数源未注入或空标识按满额缺省，
// 返回零值读数由 gearRatio 折算成满额比例（D116）。
func (a *Arbiter) gearOf(replicaID string) GearReading {
	if a.gears == nil || replicaID == "" {
		return GearReading{}
	}
	return a.gears.GearOf(replicaID)
}

// gearRatio 把档位读数换算成折扣比例（D116）：比例取档位块数除满额块数；读数
// 缺失（零值）按满额比例计。
func gearRatio(g GearReading) float64 {
	if g.GearBlocks <= 0 || g.FullBlocks <= 0 {
		return 1
	}
	return float64(g.GearBlocks) / float64(g.FullBlocks)
}

// inflightRatio 把请求携带的窗口聚合速率换算成在途占用比例（D88 快照随查询
// 携带）：口径是窗口聚合搬运速率 ÷ 块候选主导路径行的稳态带宽，单位换算
// bytes_per_ms×1000 = 字节/秒。分母取块候选里首个有表行的 Replicas[0].Layer
// 路径行带宽（T1 p25，字节/秒）。请求字段为零值（无数据或无在途传输，D100
// 窗口无样本）时按快照已显式携带的在途占用比例兜底（装配适配填值不被覆盖），
// 两路都无数据时竞争项取零——表带宽本身已是共享实测口径，不按队列长度摊分，
// bulk 并发场景不再经队列估压取回账（D173，结构性判重算的兜底分支已删，R108）。
// 换算结果统一钳到 [0, inflightRatioCap]：上限内侧保证 keep 项不被压零或压到
// 数值下溢（D92 候选不可用与账目放大都不发生）。
func (a *Arbiter) inflightRatio(in Input, fallback float64) float64 {
	ratio := 0.0
	if in.InflightBytesPerMs > 0 {
		for _, b := range in.Blocks {
			shards := b.shards()
			if len(shards[0].Replicas) == 0 {
				continue
			}
			bw, _, ok := a.tables.FetchPath(shards[0].Replicas[0].Layer)
			if !ok || bw <= 0 {
				continue
			}
			ratio = float64(in.InflightBytesPerMs) * 1000 / bw
			break
		}
	}
	if ratio <= 0 && fallback > 0 {
		ratio = fallback
	}
	if ratio <= 0 {
		return 0
	}
	if ratio >= inflightRatioCap {
		return inflightRatioCap
	}
	return ratio
}

// LastGear 返回最近一次算账用的档位读数（D116）：供装配侧打点与对账取当次
// 算账读数，并发决策下取完成时间最近一次的读数。
func (a *Arbiter) LastGear() (gearBlocks, fullBlocks int64) {
	g, _ := a.lastGear.Load().(GearReading)
	return g.GearBlocks, g.FullBlocks
}

// OverheadWithinLimit 判定决策开销是否落限内（D75）：查表算术自测耗时与调用方
// 上报的上一次回调耗时合计，对照当前 decode 步时间的 1%；越线后的退回由调用方处理。
// floorMs 是闸门绝对下限毫秒（D75 追加）：下限是整毫秒上报粒度的补偿——回调耗时
// 整毫秒上报最小 1ms，decode 步长偏小时 1% 比例闸门低于该粒度使合法开销恒越线，
// 限值取比例闸门与下限的较大者。
func OverheadWithinLimit(lookupMs, reportedMs, decodeStepMs, floorMs float64) bool {
	return lookupMs+reportedMs <= math.Max(decodeStepMs*0.01, floorMs)
}

// shardPick 是一个分片选路的结果：来源层路径、来源节点与该分片的耗时口径；
// direct 表示该分片低于最小档、走最小档 p25 直测折算（直测值已含固定开销）。
type shardPick struct {
	layer     Path
	node      string
	direct    bool
	directSec float64
	bw        float64
}

// pickShard 在单个分片的候选副本里选耗时项最小的来源（D89 选路口径，PDM2 按分片
// 各选各的）：返回选中的来源、候选里各节点的固定开销读数与是否找到可用候选。
// 路径行缺行或有效带宽被折扣、在途占用与档位压到零的候选不参与选路；同一节点的
// 各层固定开销取候选里的最大值，供汇总按请求帧计（D62）。无可用候选返回 false，
// 该逻辑块按不命中处理（D92 缺行口径）。
func (a *Arbiter) pickShard(sh ShardHit, bytes int64, discount, keep, gearRatioVal float64) (shardPick, map[string]float64, bool) {
	nodeFixed := make(map[string]float64)
	var best shardPick
	var bestCost float64
	found := false
	for _, r := range sh.Replicas {
		bw, fixed, has := a.tables.FetchPath(r.Layer)
		if !has {
			continue // 候选路径缺行不参与选路（D92）
		}
		eff := bw * discount * keep * gearRatioVal
		if eff <= 0 {
			continue // 折扣与占用把有效带宽压到零时该候选不可用
		}
		// 不大于最小档的块按最小档 p25 直测耗时线性折算，直测值已含固定
		// 开销，不再另加（D27）；最小档就是真实工作点，等号走直测值，
		// 不落到用大档拟合外推出来的带宽项。
		if minBytes, minSec, ok := a.tables.FetchMinBlock(r.Layer); ok &&
			bytes > 0 && bytes <= minBytes {
			directSec := minSec * float64(bytes) / float64(minBytes)
			cost := directSec / eff
			if !found || cost < bestCost {
				best = shardPick{
					layer:     r.Layer,
					node:      r.Node,
					direct:    true,
					directSec: directSec,
				}
				bestCost, found = cost, true
			}
			continue
		}
		if cur, seen := nodeFixed[r.Node]; !seen || fixed > cur {
			nodeFixed[r.Node] = fixed // 同节点各层取各路径固定开销的最大值，请求数在汇总时按分片计
		}
		cost := float64(bytes) / eff
		if !found || cost < bestCost {
			best, bestCost, found = shardPick{layer: r.Layer, node: r.Node, bw: bw}, cost, true
		}
	}
	return best, nodeFixed, found
}

// retrieveCost 按逐层混合口径算取回总耗时（D62）：每块从登记层位按本层路径口径计
// 排队延迟、固定开销与字节项，排队延迟按来源节点指令一次。块字节不低于最小档时
// 按带宽项加固定开销计，固定开销按请求帧一次；低于最小档时按最小档 p25 直测耗时
// 线性折算，直测值已含固定开销，不再另加（D27）。
// 分片口径（PDM2）：一个逻辑块按布局分片集展开成多个分片，各分片在自身候选里选
// 最优来源路径，固定开销与字节/带宽两项按分片逐项累加，排队延迟仍按来源节点指令
// 一次（D62 不变）——同节点多分片共用一条指令的排队等待。逻辑块的全部 shards
// 都选出可用候选才算命中；任一分片缺行按缺行截断处理（D92）。
// 同块多份副本按各候选的本层耗时项比耗时取最小者作来源层（D89）。
// 档位折扣比例乘进取回侧有效带宽合成（R78、D116）：候选选路与层汇总两处用调用方
// 读入的同一比例，本次算术全程一致。
// 缺行截断（D92 部分取回口径）：某块的全部候选路径缺行或有效带宽被压零时，选路
// 截断到该块之前——前缀深度顺序保证截断段仍是对齐前缀，尾部不可行块不参与算账
// 与块列表；usable 是截断后连续可用的逻辑块数，groups 只含截断段。首块即缺行时
// usable=0、ok=false，整体不可行（D92 既有口径）。
func (a *Arbiter) retrieveCost(in Input, gearRatioVal float64) (totalSec float64, groups []SourceBlocks, usable int, ok bool) {
	snap := in.Snapshot
	discount := a.tables.ForwardDiscount(snap.DecodeBatch, snap.PrefillTokens)
	keep := 1 - snap.InflightRatio

	layerBandwidth := make(map[Path]float64)
	layerBytes := make(map[Path]float64)
	layerDirect := make(map[Path]float64)
	nodeFixed := make(map[string]float64)
	blocksByNode := make(map[string]int)
	nodesUsed := make(map[string]bool)
	placed := make([]PlacedBlock, len(in.Blocks))
	primary := make([]shardPick, len(in.Blocks))
	for i, b := range in.Blocks {
		sources := make([]ShardSource, 0, b.shardCount())
		picks := make([]shardPick, 0, b.shardCount())
		blockFixed := make(map[string]float64)
		complete := true
		for _, sh := range b.shards() {
			p, fixed, found := a.pickShard(sh, b.Bytes, discount, keep, gearRatioVal)
			if !found {
				complete = false // 任一分片无可用候选：该逻辑块不命中（PDM2）
				break
			}
			picks = append(picks, p)
			sources = append(sources, ShardSource{Key: sh.Key, Layer: p.layer, Node: p.node})
			for node, v := range fixed {
				if cur, seen := blockFixed[node]; !seen || v > cur {
					blockFixed[node] = v
				}
			}
		}
		if !complete {
			break // 缺行截断（D92 部分取回口径）：该块及其后不再参与选路
		}
		for _, p := range picks {
			nodesUsed[p.node] = true
			if p.direct {
				layerDirect[p.layer] += p.directSec
				continue
			}
			layerBandwidth[p.layer] = p.bw
			layerBytes[p.layer] += float64(b.Bytes)
			blocksByNode[p.node]++ // 每个分片在数据面是一条独立请求帧（PDM2）
		}
		for node, v := range blockFixed {
			if cur, seen := nodeFixed[node]; !seen || v > cur {
				nodeFixed[node] = v
			}
		}
		primary[i] = picks[0]
		placed[i] = PlacedBlock{Key: b.Key, Shards: sources}
		usable = i + 1
	}
	if usable == 0 {
		return 0, nil, 0, false
	}

	// 排队延迟按指令计（每来源节点一次）；固定开销按请求帧计，每个分片在数据面
	// 是一条独立请求帧，存储侧每帧各付一次固定开销（D62、R20、PDM2）。低于最小档
	// 的分片走直测折算，直测值已含固定开销，不计入 blocksByNode；节点排队延迟仍按
	// 实际使用到的来源节点计一次。
	nodeNames := make([]string, 0, len(nodesUsed))
	for node := range nodesUsed {
		nodeNames = append(nodeNames, node)
	}
	sort.Strings(nodeNames)
	for _, node := range nodeNames {
		totalSec += snap.QueueDelaySec + nodeFixed[node]*float64(blocksByNode[node])
	}
	layerPaths := make([]Path, 0, len(layerBytes)+len(layerDirect))
	for path := range layerBytes {
		layerPaths = append(layerPaths, path)
	}
	for path := range layerDirect {
		if _, seen := layerBytes[path]; !seen {
			layerPaths = append(layerPaths, path)
		}
	}
	sort.Slice(layerPaths, func(i, j int) bool { return layerPaths[i] < layerPaths[j] })
	effFactor := discount * keep * gearRatioVal
	for _, path := range layerPaths {
		if bytes := layerBytes[path]; bytes > 0 {
			totalSec += bytes / (layerBandwidth[path] * effFactor)
		}
		if directSec := layerDirect[path]; directSec > 0 {
			totalSec += directSec / effFactor
		}
	}

	// 来源层块列表按来源层路径与来源节点分组，组内按前缀深度顺序（D68）：组的层位
	// 与节点取逻辑块首个分片选中的来源，条目携带全部分片的来源（PDM2）。
	type groupKey struct {
		layer Path
		node  string
	}
	grouped := make(map[groupKey][]PlacedBlock)
	for i := range usable {
		key := groupKey{layer: primary[i].layer, node: primary[i].node}
		grouped[key] = append(grouped[key], placed[i])
	}

	nodeByPath := make(map[Path][]string)
	for key := range grouped {
		nodeByPath[key.layer] = append(nodeByPath[key.layer], key.node)
	}
	for _, path := range layerPaths {
		nodes := nodeByPath[path]
		sort.Strings(nodes)
		for _, node := range nodes {
			groups = append(groups, SourceBlocks{Layer: path, Node: node, Blocks: grouped[groupKey{layer: path, node: node}]})
		}
	}
	return totalSec, groups, usable, true
}

// recomputeCost 按命中段口径算重算耗时：命中段 token 数 × 每 token 时间 × 反向增幅。
// 重算 token 与并行切分无关，每个逻辑块只计单分片块字节，不随分片数放大（PDM2）。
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
