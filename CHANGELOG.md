# CHANGELOG

## 未发布

- 多进程引擎数据面闭环：共享 pinned 中转区两段式装配（收满保留槽、worker 回执驱动释放）、meta 通道携带区名与逐块槽偏移、worker 侧 worker_attach 只读视图与装配回执 stats 回流；D139 留尾占位路径对齐决策路径口径（修复全量命中触发 vLLM 零计算断言）；真实 vLLM 多进程形态端到端验证走通（scripts/verify_multiproc_datapath.py，768KiB 块 TCP 拉取、共享区装配、回执释放槽全链路）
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