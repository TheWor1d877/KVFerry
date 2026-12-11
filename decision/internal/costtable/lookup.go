package costtable

import (
	"math"
	"sort"

	"github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"
)

// 接口对齐（arbitrate.Tables）：装载链把本表注入决策算术（D27、D70）。
var _ arbitrate.Tables = (*Tables)(nil)

// giB 是 GiB 的字节数（D27 带宽单位 GiB/s 换算字节/秒）。
const giB = 1 << 30

// FetchPath 返回 T1 路径行的 p25 稳态带宽（字节/秒）与 p25 固定开销（秒）
// （D27、R16）；未标定路径返回 false 作缺行信号（D92），登记在该路径的块由
// 调用方退回重算并记缺行事件（R62），本包只返回信号。回环行查表由调用方
// 不发起（R63），tcp-remote 行在单机装置下不产出、查即缺行（D91）。
func (t *Tables) FetchPath(path arbitrate.Path) (bandwidthBytesPerSec, fixedOverheadSec float64, ok bool) {
	fit, has := t.t1[string(path)]
	if !has {
		return 0, 0, false
	}
	return fit.BandwidthGiBSP25 * giB, fit.FixedCostSP25, true
}

// FetchMinBlock 返回 T1 路径行的最小档字节数与 p25 直测耗时（秒）（D27）。
// 块字节不大于最小档时，取回耗时按该直测值线性折算，固定开销已含在直测值里，
// 不再另加（D27）；最小档就是真实工作点，等号也走直测值而不落到带宽外推。
// 最小档未标定返回 false。
func (t *Tables) FetchMinBlock(path arbitrate.Path) (minBlockBytes int64, minBlockSec float64, ok bool) {
	fit, has := t.t1[string(path)]
	if !has || fit.MinBlockMib <= 0 || fit.MinBlockSP25 <= 0 {
		return 0, 0, false
	}
	// 最小档按字节存的是小数 MiB（工作点锚点不保证整 MiB），这里按字节还原
	return int64(math.Round(fit.MinBlockMib * float64(1<<20))), fit.MinBlockSP25, true
}

// TokenTime 返回 T2 混批口径的 p25 每 token 时间（秒）（D27、R16）：
// token 数落相邻档之间按 p25 线性插值，超过最大直测档按该档值不外推，
// 低于最低档按最低档值，口径对齐 calibrate 的 lookup_recompute（6.1）。
func (t *Tables) TokenTime(tokens int64) float64 {
	if tokens <= 0 {
		return 0
	}
	cells := t.t2[recomputeModeMixed]
	keys := sortedKeys(cells)
	loKey, hiKey := keys[0], keys[len(keys)-1]
	if tokens >= int64(hiKey) {
		return cells[hiKey].PerTokenSP25
	}
	if tokens <= int64(loKey) {
		return cells[loKey].PerTokenSP25
	}
	kLo, kHi := loKey, loKey
	for _, k := range keys {
		if int64(k) <= tokens {
			kLo = k
		}
		if int64(k) >= tokens {
			kHi = k
			break
		}
	}
	if kHi == kLo {
		return cells[kLo].PerTokenSP25
	}
	perLo, perHi := cells[kLo].PerTokenSP25, cells[kHi].PerTokenSP25
	frac := float64(tokens-int64(kLo)) / float64(int64(kHi)-int64(kLo))
	return perLo + (perHi-perLo)*frac
}

// ForwardDiscount 返回 T3 正向折扣（D28），坐标为 decode 批与每步 prefill 段量
// （0 为纯计算列，R19）。坐标落格间时先向不占便宜方向取整到格点再取值，不插值
// （R17）：折扣取两邻格较低值一侧，偏差压向重算一侧；取整方向按邻格值判定，
// 不假设表值随坐标单调。
func (t *Tables) ForwardDiscount(decodeBatch, prefillTokens int) float64 {
	return gridValue(t.t3Forward, decodeBatch, prefillTokens, true)
}

// BackwardBoost 返回 T3 反向增幅比值（D28），坐标为拟发在飞块数与 decode 批。
// 坐标落格间时先向不占便宜方向取整到格点再取值，不插值（R17）：增幅取两邻格
// 较高值一侧，偏差压向重算一侧。基线行已在加载时剔除（D94、R64），只剩下界
// 增幅行时按它钳制；子表无增幅行时按无增幅 1 兜底。
func (t *Tables) BackwardBoost(inflightBlocks, decodeBatch int) float64 {
	if len(t.t3Reverse) == 0 {
		return 1
	}
	return gridValue(t.t3Reverse, inflightBlocks, decodeBatch, false)
}

// HysteresisBand 返回迟滞带宽定值（D72）：定值归代价表 tuned 的 hysteresis 键，
// 不在决策算术侧定值。
func (t *Tables) HysteresisBand() float64 {
	return t.tuned[tunedHysteresis]
}

// OverheadLookupSec 返回 T4 lookup_s 的决策自测开销基准秒值（D28、D90）：
// 键缺失返回 false。
func (t *Tables) OverheadLookupSec() (float64, bool) {
	v, ok := t.t4[t4LookupS]
	return v, ok
}

// OverheadRPCSec 返回 T4 rpc_s 的决策 rpc 开销基准秒值（D28、D90）：键缺失
// 返回 false。
func (t *Tables) OverheadRPCSec() (float64, bool) {
	v, ok := t.t4[t4RPCS]
	return v, ok
}

// gridValue 查二维格值（D28）：坐标越界时钳到边界档，落格间时按 R17 取整到
// 格点取值——先按下界行作基准取整列，再按取整后的列取整行；lower 为 true 时
// 取两邻格较低值一侧（正向折扣），否则取较高值一侧（反向增幅）。
func gridValue(rows map[int]map[int]float64, row, col int, lower bool) float64 {
	rowKeys := sortedKeys(rows)
	loIdx, hiIdx, exact := bracket(rowKeys, row)
	baseKey := rowKeys[loIdx] // exact 时即命中行；落格间时为下界行（R17 取整基准）
	colPicked := pickInRow(rows[baseKey], col, lower)
	if exact {
		return rows[baseKey][colPicked]
	}
	rowPicked := pickSide(rowKeys[loIdx], rowKeys[hiIdx],
		rows[rowKeys[loIdx]][colPicked], rows[rowKeys[hiIdx]][colPicked], lower)
	return rows[rowPicked][colPicked]
}

// pickInRow 在单行内取列坐标的格：越界钳到边界档，落格间时取保守侧格值（R17）。
func pickInRow(row map[int]float64, col int, lower bool) int {
	keys := sortedKeys(row)
	loIdx, hiIdx, exact := bracket(keys, col)
	if exact {
		return keys[loIdx]
	}
	return pickSide(keys[loIdx], keys[hiIdx], row[keys[loIdx]], row[keys[hiIdx]], lower)
}

// pickSide 取保守侧格坐标（R17）：lower 为 true 时取两邻格较低值一侧，
// 否则取较高值一侧。
func pickSide(lo, hi int, loVal, hiVal float64, lower bool) int {
	takeLo := (lower && loVal <= hiVal) || (!lower && loVal >= hiVal)
	if takeLo {
		return lo
	}
	return hi
}

// bracket 定位 v 在升序 keys 中的位置：命中格点返回 (i, i, true)，落相邻格间
// 返回 (i, i+1, false)，越界钳到边界档（R17）。
func bracket(keys []int, v int) (loIdx, hiIdx int, exact bool) {
	last := len(keys) - 1
	if v <= keys[0] {
		return 0, 0, true
	}
	if v >= keys[last] {
		return last, last, true
	}
	for i := 1; i < len(keys); i++ {
		if v == keys[i] {
			return i, i, true
		}
		if v < keys[i] {
			return i - 1, i, false
		}
	}
	return last, last, true
}

// sortedKeys 返回升序键集。
func sortedKeys[V any](m map[int]V) []int {
	keys := make([]int, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	return keys
}
