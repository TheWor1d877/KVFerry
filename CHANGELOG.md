# CHANGELOG
格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)。版本号与 git tag 逐字一致，带 `v`；最新版本在最上面。
每完成一项改变交付镜像内容的改动就补一条，写在 `## 未发布` 下，先不写版本号；发版时把该节标题改成 `## [vX.Y.Z] - 日期`。
没有镜像内容改动的版本不发版，也不写条目：清单组织（含 Helm chart）、部署方式、文档与 bench 装置改动都不写入 CHANGELOG。

## 未发布

- 层段化 connector 侧落地（D146-D152）：帧寻址带块内范围与发送端范围校验、段账本按（块哈希，层序号）记账与段丢弃、层事件按段聚合、层数本地推导（显式声明优先、布局兜底、非整除降级）、出队统一 (绝对期限, 块序)、等待侧段粒度记账；修复层账本跨节点拆条分批 enqueue 的对齐缺陷；worker 段粒度提前写为后续项
- 传输槽所有权单一化（D63/D64）：出队预占槽与接收侧装配同池双占导致大块取回必挂 slot_unavailable 且双释放崩溃；接收侧经 slot_provider 复用预占槽，槽释放统一归调度侧
- D71 块期限算式改传输估计口径（issue #4）：重算时间不进期限，期限职责收敛为兜取回通道故障，经济性比较归决策；T1 标定带宽与写回实测差约一个量级，重标定待办
- no-layered 门禁形态 tick 驱动闭合：门禁每步必经口补传输调度器 tick 驱动，命中请求停门禁时出队与期限判定不再静止
- 多进程引擎数据面闭环：共享 pinned 中转区两段式装配、meta 通道携带区名与逐块槽偏移、worker 只读视图与装配回执回流；多进程端到端验证走通
- D92 部分取回截断：retrieveCost 可用口径与 truncateBlocks 两笔账同口径，首块缺行整体不可行
- KV 写块通路：bench 保存七键装配、connector CRC32C 块校验、存储 SinkBlock 端点与下沉执行、决策服务 SinkDispatcher 异步下发
- D115 worker_copy_streams 配置键：传输 stream 分摊拷贝执行器（CUDA event 完成回调），worker 注册期按配置注入，取 0 退同步拷贝

## [v0.1.0] - 2026-12-01

- 首个发布版本：存储节点（KVCache 段存储、心跳清单与审计）、决策服务（仲裁、升温、退回与保留）、网关（上游聚合 HTTP 入口）三组件
- 传输引擎 Python connector：TCP 数据通道、档位控制律、层间流水预取与观测层接线
- 代价表库装载与标定装置（calibrate）：探针、漂移与开销异常九键配置
- 发布流水线：L1 快速 CI、L2 全量验证、L3 tag 门禁发布；发布物为三组件 GHCR 镜像与 `@sha256` digest 渲染的 install.yaml
- 文档：docs/CLI-CONFIG.md 组件启动参数与配置、docs/RELEASE.md 版本规则与发布约定