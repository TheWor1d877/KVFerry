# TODO

## 需要双机与硬件实测


(thewor1d877)： [C] GDS 直连路径实现：先试真实 GDS 不通再降级 cuFile compat 模式，GDS 与 pinned 两条直连口径各自出实测数字

重叠执行：真实传输挤计算干扰源未接，双机装置压低限速值制造真实干扰，替换人为注入复跑控制律
## 实施遗留

promise 包 TestFetcherConcurrentAppendNoLossNoDup 既有 flaky（fetcher_test.go:257 时序敏感断言，-race 下全绿，HEAD 快照实跑 20 次失败 8 次，先于 GDS 批次存在），影响全量命令稳定性
全仓 63 个 Python 既有文件未跑过 ruff format（GDS 批次新增文件已对齐基线），择机统一格式化

scheduler.py 出队闸门未加直连池槽检查，池满时 flush_sends 放回待发队列、块保持在飞由期限兜底，出队前置检查待优化
