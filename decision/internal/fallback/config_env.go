package fallback

import (
	"fmt"
	"strconv"
)

// EnvOverheadFloorMs 是开销闸门绝对下限的环境变量键（D75）：正数毫秒值，经
// Config.OverheadFloorMs 注入状态机判据，未设置时 New 内落缺省 2.0ms。
const EnvOverheadFloorMs = "KVFERRY_OVERHEAD_FLOOR_MS"

// LoadOverheadFloorMs 读开销闸门绝对下限环境变量（D75）：未设置返回 set=false
// 由调用方按缺省口径装配，已设值非数字或非正数报错。getenv 注入取值函数，
// 生产装配传 os.Getenv，读取模式与 costtable.LoadConfig 的 envFloat 一致。
func LoadOverheadFloorMs(getenv func(string) string) (floorMs float64, set bool, err error) {
	v := getenv(EnvOverheadFloorMs)
	if v == "" {
		return 0, false, nil
	}
	f, e := strconv.ParseFloat(v, 64)
	if e != nil || f <= 0 {
		return 0, false, fmt.Errorf("%s=%q 不是正数（D75）", EnvOverheadFloorMs, v)
	}
	return f, true, nil
}
