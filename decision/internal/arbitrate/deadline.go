package arbitrate

import (
	"math"
	"time"

	"golang.org/x/sys/unix"
)

// deadlineConservativeFactor 是 D71 算式的保守系数 1.5：等待项按 1.5 倍放大，
// 期限在偏松方向取保守值，宁可晚撤读也不过早撤读。
const deadlineConservativeFactor = 1.5

// deadlineTailGraceMs 是 D177 的传输尾部宽限：按保守系数估完传输项后，再给
// 最后一批在途块留落地窗口。2026-12-04 第六跑 layered high 实测五次 flip-ahead，
// 估计完成时刻比期限晚 2、2、12、236、963 毫秒，每次都有 18 块已收、最后一批
// 未发起；原 100 毫秒宽限只够覆盖前三例，后两例仍按失败出口回退。宽限取实测
// 最大偏差再加约 240 毫秒余量，定为 1.2 秒，给低吞吐窗口留出一次完整补发时间。
// 仅传输项为正（有取回块）时生效，队列等待项不放大。期限是上限值，正常请求
// 在块到齐时即返回，不因宽限增加等待。
const deadlineTailGraceMs = 1200

// defaultDecodeStepSec 是近期平均 decode 步时间无数据时的保守缺省，秒（D71）。
// 步时间来源是决策查询请求携带的钩子聚合值（D88 聚合随查询携带）；钩子关闭
// 或无数据时零值进算式，期限估计只用等待队列长度口径（D88）。零值不代表步
// 时间真实为零：置零会把等待项压没，期限只剩重算时间，撤读过早，与保守系数
// 的方向相反。取 decode 步时间典型量级的偏大值 100 毫秒，请求携带聚合值时由
// 调用方填实测值覆盖。
const defaultDecodeStepSec = 0.100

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
// decode 步时间再乘保守系数，加该请求命中段传输估计再乘保守系数，秒域两项合计
// 后一次取整毫秒（R54 绝对时刻、D68 单调毫秒下发）。传输估计取取回账的传输耗时
// （T1 p25 带宽、路径固定开销、折扣与档位口径，retrieveCost 同源），重算时间不进
// 期限：取回与重算的经济性比较由决策两笔账加迟滞承担（D72），期限只兜取回通道
// 故障（挂死、断连、异常慢），不重复经济性比较。步时间缺省零值时用保守缺省
// （defaultDecodeStepSec）；队列长度为零时等待项自然归零。同请求拆多条指令各
// 指令取同值（D56），值由调用方共用，每请求只算一次。
func computeDeadlineMs(nowMs int64, queueLength int, avgDecodeStepSec, transmitSec float64) int64 {
	stepSec := avgDecodeStepSec
	if stepSec <= 0 {
		stepSec = defaultDecodeStepSec
	}
	waitSec := float64(queueLength) * stepSec * deadlineConservativeFactor
	deadlineMs := nowMs + int64(math.Round((waitSec+transmitSec*deadlineConservativeFactor)*1000))
	if transmitSec > 0 {
		deadlineMs += deadlineTailGraceMs
	}
	return deadlineMs
}
