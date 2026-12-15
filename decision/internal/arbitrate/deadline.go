package arbitrate

import (
	"math"
	"time"

	"golang.org/x/sys/unix"
)

// deadlineConservativeFactor 是 D71 算式的保守系数 1.5：等待项与顶层传输估计
// 都按 1.5 倍放大，期限在偏松方向取保守值，宁可晚撤读也不过早撤读。
const deadlineConservativeFactor = 1.5

// 期限尾部项与上下限的缺省口径（D71）：尾部项取「按实测带宽下界算的传输时间」
// 乘 1.2，不再用固定宽限——固定宽限既不随块数变，也不随机器与模型变，块多时
// 不够、块少时白等。取带宽下界而不是估计值时，尾部项天然覆盖「估计明显偏小」
// 的偏差方向：下界以下不发生（标定与 e2e 实测确认），下界以上的时间由这一项
// 兜住。下界值经环境变量按部署机器实测覆盖，缺省取跨机取回的保守量级。
const (
	deadlineFetchFloorBytesPerSecDefault = 20 * 1024 * 1024 // 缺省取回带宽下界，约 20 MiB/s
	deadlineTailFactor                   = 1.2              // 尾部项在带宽下界时间上再留的余量倍数
	deadlineFixedTailMsDefault           = 100              // 与数据量无关的固定收尾毫秒
	deadlineFloorMsDefault               = 200              // 期限偏移下限毫秒
	deadlineCapMsDefault                 = 5000             // 期限偏移上限毫秒
)

// defaultDecodeStepSec 是近期平均 decode 步时间无数据时的保守缺省，秒（D71）。
// 步时间来源是决策查询请求携带的钩子聚合值（D88 聚合随查询携带）；钩子关闭
// 或无数据时零值进算式，期限估计只用等待队列长度口径（D88）。零值不代表步
// 时间真实为零：置零会把等待项压没，期限只剩重算时间，撤读过早，与保守系数
// 的方向相反。取 decode 步时间典型量级的偏大值 100 毫秒，请求携带聚合值时由
// 调用方填实测值覆盖。
const defaultDecodeStepSec = 0.100

// DeadlineParams 是期限算式的部署口径（D71）：带宽下界与上下限随机器、模型与
// 部署形态变，所以按装配期注入，不由代码常量定死。装配期取值来自标定与 e2e
// 实测的下界带宽，写进部署清单。
type DeadlineParams struct {
	// FetchFloorBytesPerSec 是取回链路上的带宽下界（字节/秒）：尾部项按该带宽
	// 折算传输时间，代表「再慢也不会慢过这个带宽」的实测结论。
	FetchFloorBytesPerSec float64
	// FloorMs 是期限偏移下限毫秒：块极少时也不给过于紧的期限。
	FloorMs int64
	// CapMs 是期限偏移上限毫秒：估计异常放大时期限不跟着无限放大。
	CapMs int64
	// FixedTailMs 是与数据量无关的固定收尾毫秒。
	FixedTailMs int64
}

// DefaultDeadlineParams 返回期限口径缺省值（D71）：装配期未声明时为该组值。
func DefaultDeadlineParams() DeadlineParams {
	return DeadlineParams{
		FetchFloorBytesPerSec: deadlineFetchFloorBytesPerSecDefault,
		FloorMs:               deadlineFloorMsDefault,
		CapMs:                 deadlineCapMsDefault,
		FixedTailMs:           deadlineFixedTailMsDefault,
	}
}

// monotonicMs 返回进程内单调时钟毫秒（R54）：基准为 CLOCK_MONOTONIC，与传输引擎
// 指令期限基准同源（D56），避免墙钟跳变。内核单调时钟源恒存在，读失败时按
// 墙钟毫秒兜底，正常路径不发生。
func monotonicMs() int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		return time.Now().UnixMilli()
	}
	return ts.Sec*1000 + ts.Nsec/1e6
}

// computeDeadlineMs 按 D71 算式算块期限毫秒：决策时刻加等待队列长度乘近期平均
// decode 步时间乘保守系数，加传输项，再加固定收尾，最后把偏移夹在上下限之间。
// 传输项取两个量的较大者：命中段传输估计乘保守系数，与块字节按带宽下界折算的
// 时间乘尾部余量——后者把「估计偏小」的偏差方向兜住，前者覆盖估计本身。
// 估计取取回账的传输耗时（T1 p25 带宽、路径固定开销、折扣与档位口径，
// retrieveCost 同源），重算时间不进期限：取回与重算的经济性比较由决策两笔账
// 加迟滞承担（D72），期限只兜取回通道故障（挂死、断连、异常慢），不重复经济性
// 比较。bytes 是本次指令实际取回块的字节和，为零时传输项只留估计项。步时间
// 缺省零值时用保守缺省（defaultDecodeStepSec）；队列长度为零时等待项自然归零。
// 同请求拆多条指令各指令取同值（D56），值由调用方共用，每请求只算一次。
func (a *Arbiter) computeDeadlineMs(nowMs int64, queueLength int, avgDecodeStepSec, transmitSec float64, bytes int64) int64 {
	stepSec := avgDecodeStepSec
	if stepSec <= 0 {
		stepSec = defaultDecodeStepSec
	}
	waitSec := float64(queueLength) * stepSec * deadlineConservativeFactor
	tailSec := transmitSec * deadlineConservativeFactor
	params := a.deadline
	if bytes > 0 && params.FetchFloorBytesPerSec > 0 {
		floorSec := float64(bytes) / params.FetchFloorBytesPerSec * deadlineTailFactor
		if floorSec > tailSec {
			tailSec = floorSec
		}
	}
	offsetMs := int64(math.Round((waitSec+tailSec)*1000)) + params.FixedTailMs
	if offsetMs < params.FloorMs {
		offsetMs = params.FloorMs
	}
	if offsetMs > params.CapMs {
		offsetMs = params.CapMs
	}
	return nowMs + offsetMs
}

// blocksBytes 汇总块列表的字节和，供期限尾部项按数据量取宽限（D71）：命中字节
// 按实际分片字节计量，每块计单分片块字节乘分片数（PDM2），单分片块即块字节本身。
func blocksBytes(blocks []HitBlock) int64 {
	var total int64
	for _, b := range blocks {
		total += b.Bytes * int64(b.shardCount())
	}
	return total
}
