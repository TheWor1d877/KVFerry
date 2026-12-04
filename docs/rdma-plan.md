# RDMA 路径与双机验证实施计划

## 里程碑：代价表 RDMA 行与口径
目标：标定装置产出跨机 RDMA 直落显存与主机中转两档行键、ACS 口径与 MR 注册耗时记录，本机可 soft-RoCE 联调。
- [ ] 在 fetchbench 增加跨机 RDMA 探针，产出 rdma-hbm 与 rdma-pinned 两行，字节档与读口径一致 | 无 | 双机实测两行落表，单机与无 IB 跳过不产出（D180）
- [ ] 口径字段加 acs_status，探测失败记 unknown | 无 | 表文件顶层九字段齐全，缺失可对账（D26）
- [ ] MR 注册耗时在 RDMA 标定同轮单独记录，不进拟合与固定开销 | RDMA 探针 | 表内附加字段有注册耗时中位数，取回公式不引用（D181、R115）
- [ ] soft-RoCE 产出只记联调不进 t1 收益行 | RDMA 探针 | 联调记录与收益行分离（R114）
- [ ] 把探针与标定新增打点登记进 docs/logging.md 与 docs/metrics.md | 无 | 字段与指标口径齐全
- [ ] 测试：test_fetchbench 覆盖双机实测、无 IB 跳过、soft-RoCE 只联调、MR 注册记录 | 上述任务 | pytest 通过
验收：`.venv/bin/python -m pytest calibrate/ -q` 通过，双机装置下 t1 出现 rdma-hbm 与 rdma-pinned 两行。

## 里程碑：存储节点 RDMA 暂存与地址交换
目标：存储节点把远端 NVMe 块暂存进 DRAM 注册区并按地址与 rkey 应答，暂存按回执、撤读、rkey 超期三源回收。
- [ ] 读缓存兼 RDMA 暂存注册区，暂存块 pin 住不驱逐不覆写，占读缓存比例上限 `rdma_staging_pin_pct` | 无 | 暂存期间驱逐跳过该块，到上限延迟回地址（D182）
- [ ] LookupBlocks 命中远端 NVMe 块先暂存、暂存完成才回地址与 rkey | 暂存缓冲 | 暂存未完成不回地址（D184）
- [ ] 读完成回执、撤读通知、rkey 超期三源释放暂存 | 地址交换 | 三源分别生效后暂存无残留（D182、D184）
- [ ] rdma 装配建立 verbs 通道并注册暂存区，失败退出不静默退化 TCP | 无 | 装配日志带 path=rdma，注册失败退出（D121）
- [ ] 把暂存水位、回执超时、解 pin 打点登记进 docs/logging.md 与 docs/metrics.md | 无 | 字段与指标口径齐全
- [ ] 测试：test_staging 与 path_test 覆盖暂存回收与装配 | 上述任务 | go test 通过
验收：`cd storage && go test ./internal/cache/... ./internal/transfer/... -race -count=1` 通过。

## 里程碑：传输引擎 RDMA 数据通道
目标：接收端用 RDMA READ 取块，支持条带化与主机中转、直落显存两档落点。
- [ ] 装配期按来源节点建 RC QP，MR 对接收落点各注册一次，CQ 轮询线程取完成 | 无 | 传输路径无注册调用，QP 数取 `rdma_qp_count`（D185）
- [ ] 按地址与 rkey post RDMA READ，超 `rdma_stripe_threshold_mib` 按 QP 数拆段、完成按段聚合成块 | QP/MR/CQ | 段失败整块失败（D185）
- [ ] 主机中转落共享 pinned 中转区，直落显存落显存中转池并设备内拷进 KV 块 | 中转区 | 两档装配期按拓扑与 ACS 判定（D185、R119）
- [ ] 数据面完成按源端 CRC 比对，不重算整块 CRC | RDMA READ | 注入 CRC 不符整块失败重算（R118）
- [ ] 请求结束发读完成回执，撤读逐 QP 撤并同步通知存储节点 | 暂存协议 | 回执与撤读驱动暂存释放（D184）
- [ ] 把 QP 状态、段完成、CRC 失败、两档带宽打点登记进 docs/logging.md 与 docs/metrics.md | 无 | 字段与指标口径齐全
- [ ] 测试：rdma_test 与 test_rdma 覆盖通道、条带、两档与回收 | 上述任务 | pytest 与 go test 通过
验收：`pytest connector/tests/test_rdma.py -q` 通过，`cd storage && go test ./internal/transfer/... -race` 通过。

## 里程碑：决策侧 RDMA 行选择与升温走 TCP
目标：决策按 transfer_path 与拓扑选 rdma 行算取回账，升温搬运按 TCP 行。
- [ ] 跨机块路径行按 transfer_path 选 rdma-hbm 或 rdma-pinned，本机取 tcp-loopback | 代价表两行 | 缺行按 D92 退回重算（D183）
- [ ] 升温收益的远层取回耗时按 transfer_path 行、搬运耗时按 TCP 行 | 路径行选择 | 两处取值分离（R117）
- [ ] 把路径行选择与升温路径打点登记进 docs/logging.md 与 docs/metrics.md | 无 | 字段与指标口径齐全
- [ ] 测试：arbitrate 与 warmup 覆盖行选择与 TCP 搬运 | 上述任务 | go test 通过
验收：`cd decision && go test ./internal/arbitrate/... ./internal/warmup/... -race -count=1` 通过。

## 里程碑：本机 soft-RoCE 端到端联调
目标：在上述软件全部就位后，用本机 soft-RoCE 把取回全链路跑通。
- [ ] 本机起两实例，RDMA 路径经 soft-RoCE 完成取回、装配与暂存回收 | 前四里程碑 | 单机回环取回成功，暂存无残留
- [ ] 注入无 IB、无 GPUDirect 情形，按主机中转跑通 | soft-RoCE 联调 | 主机中转路径可用
- [ ] 测试：双实例装置走 rdma 路径 | soft-RoCE | pytest 通过
验收：`bash scripts/demo_transfer_double.sh` 以 transfer_path=rdma 跑通，暂存无残留。

## 里程碑：租机窗口拓扑核实与 GPUDirect 验证
目标：进窗口先核实 PCIe 拓扑与 ACS，实测 GPUDirect 可用性并量两档带宽差。
- [ ] lspci 查网卡与 GPU 同 switch、查 ACS 状态，cudaDeviceCanAccessPeer 与 P2P 实测带宽 | 无 | 结论三态（直连可用、ACS 开不可用、无 P2P）写进口径
- [ ] GPUDirect 可用时量直落显存与主机中转两档带宽，不可用按主机中转并记录实测差 | 拓扑核实 | 两档带宽差有数
- [ ] 把拓扑结论与两档带宽写入 t1 表口径 | 探针 | 表内 acs_status 与两档行齐全
- [ ] 测试：租机窗口复跑带宽表偏差 | 拓扑与探针 | 复跑偏差记录
验收：租机双机装置下 t1 的 rdma-hbm 与 rdma-pinned 两行产出，两档带宽差与拓扑结论入库。

## 里程碑：租机窗口双机 RDMA 端到端与双口径对照
目标：双机跑通 RDMA 全流程，并与 TCP 同轨迹对照。
- [ ] 副本机跑引擎与传输请求侧、存储机跑存储节点与传输服务侧，IB 直连或经交换 | 前序里程碑 | 远端取回全流程跑通
- [ ] 同一轨迹按 RDMA 与 TCP 各跑一遍，决策分布与首 token 时间分开报 | 双机跑通 | 两套口径报告齐全
- [ ] 混合集群（RDMA 副本与 TCP 副本并存）验语义一致 | 双机跑通 | 各副本按本机表决策，功能与语义一致
- [ ] 负载下期限错过率与暂存回收对账 | 双机跑通 | 错过率有数，暂存无残留
- [ ] 把双机运行时指标接入 docs/metrics.md 口径 | 无 | 指标可采集
验收：双机 RDMA 端到端与 TCP 双口径报告产出，语义与单机主干一致。

## 里程碑：A100 标定重跑与表入库
目标：A100 机器重跑机器相关的表，定三个在线参数，旧表留档。
- [ ] t1 补 RDMA 两行、t2 重算表与 t3 干扰表在 A100 重跑 | 双机实测 | 三表 A100 版产出
- [ ] t4 决策开销与 GPU 无关，抽查复用 | 无 | 复用或复核记录
- [ ] tuned 三个在线参数按 A100 表重定 | 三表重跑 | 三个定值有扫描记录与选定值
- [ ] 旧表保留供对照，新表带版本与口径入库 | 上述任务 | manifest 校验通过
- [ ] 测试：四表与三定值齐全，同机重跑偏差在阈值内 | 标定 | pytest 通过
验收：`.venv/bin/python -m pytest calibrate/ -q` 通过，新版本目录四表与三定值齐全。

## 里程碑：日志指标收尾与文档交付
目标：RDMA 链路的日志与指标登记完整，退租数据带回，文档与代码一致。
- [ ] 汇总各里程碑打点，docs/logging.md 与 docs/metrics.md 覆盖 RDMA 全链路 | 前序里程碑 | 打点位置、字段、指标口径齐全
- [ ] 退租前按清单核对四表、profiler、演练与双口径报告入库 | 双机与标定 | 清单无缺项
- [ ] 校对 docs 与实现的契约编号一致，pitfalls 收录 RDMA 三条坑 | 无 | 构建与静态检查通过
验收：退租清单无缺项，docs/logging.md 与 docs/metrics.md 覆盖 RDMA 链路，契约编号对账通过。