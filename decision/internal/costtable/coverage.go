package costtable

import "github.com/TheWor1d877/KVFerry/decision/internal/arbitrate"

// Coverage 返回算账所需表值的缺口清单：取回选路必备的 T1 路径行、T2 混批档位、
// T3 两维表与 T4 两个开销键。required 由验证方按本次要验的取回路径给出，空集只
// 校验与路径无关的 T2/T3/T4：单机装置下 tcp-remote 行按 D91 不产出，按形态猜必需
// 项会把正常装置挡在启动之外。返回空表示表可直接用于算账；缺口非空时决策仍能
// 起来，但命中会一律退回重算（D92 缺行口径）。
func (t *Tables) Coverage(required ...arbitrate.Path) []string {
	var gaps []string
	for _, p := range required {
		if _, has := t.t1[string(p)]; !has {
			gaps = append(gaps, "t1 缺行 "+string(p))
		}
	}
	if len(t.t2[recomputeModeMixed]) == 0 {
		gaps = append(gaps, "t2 缺混批档位 "+recomputeModeMixed)
	}
	if len(t.t3Forward) == 0 {
		gaps = append(gaps, "t3 缺正向折扣表")
	}
	if len(t.t3Reverse) == 0 {
		gaps = append(gaps, "t3 缺反向增幅表")
	}
	if _, has := t.t4[t4LookupS]; !has {
		gaps = append(gaps, "t4 缺 "+t4LookupS)
	}
	if _, has := t.t4[t4RPCS]; !has {
		gaps = append(gaps, "t4 缺 "+t4RPCS)
	}
	return gaps
}
