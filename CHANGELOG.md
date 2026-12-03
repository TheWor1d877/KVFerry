# CHANGELOG

## 未发布

- 层段化 connector 侧落地（D146-D152，方向 owner 2026-12-03 追认，依据存档 issue/层段与分层选型笔记.md）：帧寻址带块内范围与发送端范围校验两侧（D146/D147）、段账本按（块哈希，层序号）记账与 discarded 段丢弃（D149）、层事件按段聚合（D109 段回执）、层数本地推导（D148：kv_spec_num_layers 显式优先、kv_cache_tensors 布局兜底、非整除降级）、出队统一 (绝对期限, 块序)（D152 落文、R76 改写）、等待侧段粒度（层事件按层段数过滤、写确认键带层号、撤读清账）；修复层账本按请求总块数增量对齐（跨节点拆条分批 enqueue 不放大）与写确认键一致性两处接线疑点；11.2 补 D108 作废裁决记录与 D110 按实现口径修订（读数查询捎带、决策不消费）；connector 全量 490 过 6 跳过零失败；worker 逐段写 HBM（R49/D115 stream 执行器）为独立后续项
- 11.5 出 git：`git rm --cached` docs/11.5-layered-prefill-estimate.md，.gitignore 补 `docs/*.5-*.md`（与 `docs/*.4-*.md` 口径对齐），本地文件保留，M5 推算内容仍为采纳判定依据
- 传输槽所有权单一化（D63/D64）：调度出队预占槽与接收侧装配二次 acquire 同一池导致同块双占（9 槽只够 4 块，42 块取回必挂 slot_unavailable），接收完成时双释放崩溃（slot already idle）；接收侧改经 slot_provider 复用出队预占槽不二次取槽，释放统一归调度侧 _release_block_resources，装配中心 provider 模式不释放；三用例覆盖槽复用/无预占槽失败/调度释放，两段式回执与失败终态旧用例改单元口径，connector 全量 474 过零回归；探针 42 块强制取回 result=ok、294MB/158ms 端到端 1.94GB/s、completed=42 failed=0 零 slot 错误
- D71 块期限算式修订（传输估计口径，issue #4）：期限 = 决策时刻 + 等待项 × 1.5 + 命中段传输估计 × 1.5，传输估计取 retrieveCost 传输账（T1 带宽、固定开销、折扣与档位口径），重算时间不进期限；期限职责收敛为兜取回通道故障，经济性比较归决策两笔账加迟滞（D72）。正常仲裁与 force_action 旁路枚举两调用点同步，期限手算用例按传输账重算（102115/101935/100167/101215/103456），decision 全包测试过；成本表复核：T1 标定带宽 8 GiB/s 与端到端实测（写回 664 MB/s）出入约一个量级，重标定待办
- 层段传输方案文档修订落文：8.2 新增 D146（层段传输寻址）/D147（发送端范围校验）/R90（存储按块、传输按段对象边界）并补 D56/D58 段口径，11.0 架构总览与必须成立的行为改层段口径，11.1 层序交付节重写为层段交付，11.2 D108 作废（编号保留）、D109-D113/D135 修订、新增 D148-D151 与 R91、R73 改写段序流水
- no-layered 门禁形态 tick 周期驱动缺位闭合（传输静止根因）：命中请求停 WAITING_FOR_REMOTE_KVS 不进 prefill 批次致 worker 侧 start_load_kv 每 step 驱动不发生，出队与期限判定全停；get_num_new_matched_tokens 门禁每步必经口补 tick 驱动（调度器每步扫描 WAITING 请求恒达，与 registrar 入队驱动同锁串行无并发风险）+ 门禁驱动与无 tick 视图 2 用例，connector 全量 471 过零回归；冒烟证实静止消除与撤读闭环生效，另暴露 S 档 D71 期限余量亚秒级口径问题（决策侧待拍板）
- 多进程引擎数据面闭环：共享 pinned 中转区两段式装配（收满保留槽、worker 回执驱动释放）、meta 通道携带区名与逐块槽偏移、worker 侧 worker_attach 只读视图与装配回执 stats 回流；D139 留尾占位路径对齐决策路径口径（修复全量命中触发 vLLM 零计算断言）；真实 vLLM 多进程形态端到端验证走通（scripts/verify_multiproc_datapath.py，768KiB 块 TCP 拉取、共享区装配、回执释放槽全链路）
- 11.4 M4 层间流水对照落地：bench 新增 layered 与 no-layered 两组（组配置与 kvferry 一致，层间流水开关承载在 connector 配置键 layered_prefill_enabled，bench 按组装配注入两态）、bench/layer_metrics.py 层等待打点按轮时间窗解析与按层分桶、读法分类（front_concentrated / uniform / insufficient）、bench/layered_check.py 两态两组乘短/长队列两档对照编排与 report.json 报告（主干列同表）；hot 轮预热沿 run.py 口径加清单同步窗（config.WARMUP_SETTLE_S）；补 test_layer_metrics.py 与 test_bench_layer_metrics.py（D113、D114 缺口闭合）
- 层间流水冒烟结果与缺口：layered 组 30/30 完成且决策走真实仲裁（27 条 retrieve）；层等待恒零受阻于决策侧指令层号下发缺口（D108 生产链路，块层号语义待裁决）；no-layered 组命中装配失败打崩引擎（vLLM 调度断言 num_computed_tokens 崩溃，必现，对照轮 15/30）——缺口登记 11.3 覆盖缺口，M5 固开销账推算复核与采纳判定落 docs/11.5（本机型标待验证不标采纳）
- KV 写块通路：bench 保存七键装配启用（块字节口径与 storage spec 同源注入）、connector CRC32C 块校验（C 扩展优先，缺扩展回退纯实现）、存储 SinkBlock 端点与 sinkRunner 下沉执行、决策服务 SinkDispatcher 异步下发
- D115 worker_copy_streams 契约落地：connector 自有配置键（缺省 1，取 0 退同步拷贝）、传输 stream 分摊拷贝执行器（CUDA event 完成轮询回调）、worker 注册期按配置注入
- 取回闭环装置修复：reset_engine 按当组重建引擎命令（recheck 编排 rep 外层组内层，复用登记命令会把 force_action 旁路带进 rep 2 起的当组轮次）；D92 部分取回截断（retrieveCost 可用口径与 truncateBlocks 两笔账同口径，首块缺行整体不可行）；recheck 豁免只对当轮无决策行请求生效（exempt_by_rep）
- 冒烟验证：S 档 p50-lenmid-low 热态对照六断言全过，决策 retrieve 且 fetch_ok=true 的端到端取回执行走通（234ms 传 14.7MB，CRC32C 修复后吞吐较历史 partial 现场约 9 倍）
- CI 重号检查：每次 push 校验 docs 文档编号唯一、CHANGELOG 版本标题唯一且降序、deploy 镜像 tag 三处一致（scripts/check_dr.py + .github/workflows/check-dr.yml）

## [v0.1.0] - 2026-12-01

- 首个发布版本：存储节点（KVCache 段存储、心跳清单与审计）、决策服务（仲裁、升温、退回与保留）、网关（上游聚合 HTTP 入口）三组件
- 传输引擎 Python connector：TCP 数据通道、档位控制律、层间流水预取与观测层接线
- 代价表库装载与标定装置（calibrate）：探针、漂移与开销异常九键配置
- 发布流水线：L1 快速 CI、L2 全量验证、L3 tag 门禁发布；发布物为三组件 GHCR 镜像与 `@sha256` digest 渲染的 install.yaml
- 文档：docs/CLI-CONFIG.md 组件启动参数与配置、docs/RELEASE.md 版本规则与发布约定