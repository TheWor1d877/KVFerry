# CHANGELOG
格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)。版本号与 git tag 逐字一致，带 `v`；最新版本在最上面。
写在 `## 未发布` 下，先不写版本号；发版时把该节标题改成 `## [vX.Y.Z] - 日期`。
没有镜像内容改动的版本不发版，也不写条目：清单组织（含 Helm chart）、部署方式、文档与 bench 装置改动都不写入 CHANGELOG。
CHANGELOG不要长篇大论，每个version字数控制在500字之内

## [v0.7.2] - 2026-12-15

- 非连续命中开关关闭态恢复连续前缀取回（D268）：删除连接器入口早退，命中查询与决策查询照常发起，位图截到连续前缀，缺失块不取回、不登记预留；此前关闭态整段跳过查询与取回，装配该开关的主干组无外部命中

## [v0.7.1] - 2026-12-15

- TP 分片取回（D323-D325）：调度侧按布局分片集把逻辑块展开成全部分片查询与登记，全分片命中才算命中，终态事件在传输引擎边界翻译回逻辑块、前缀按逻辑块重算；分片可落不同存储节点、按节点各建连接，装配按分片偏移写进 worker 槽位；复制布局只由组内首个 rank 保存、非 owner 空提交回报完成；决策查询携带分片集、响应逐块带逐分片来源、取回成本逐片累加；准入与在飞额度按分片字节计
- 分片取回接收修正：帧只带逻辑哈希，按槽区间反查分片基址与分片块 id 后再记账，修复 TypeError 与取回终态 bytes=0
- 分片登记表按请求引用计数释放，长跑不随请求数增长
- 决策新增代价表覆盖自检与 kvferry-costcheck 账目预演命令，缺路径行启动退 1

## [v0.7.0] - 2026-12-14

- gateway 路由改为 rendezvous 哈希：同一会话固定选中同一引擎副本，引擎增删只迁移必要会话（D19、R11）
- connector 新增必填配置 model_identity（name@revision），缺失或非法时装配失败；块 ID 按模型身份命名空间（D322）
- 鉴权默认收紧（D314、D315、D316）：gateway、decision、storage 默认要求 token，仅健康检查与 /metrics 豁免；connector 携带 token
- 存储节点删除租户与配额半成品：移除 `tenant_quotas` 配置键、token 到租户的映射、PutBlock 配额预留与回滚、`tenants.snapshot` 快照、`quota_rejected_total{tenant}` 指标与 `/admin/stats` 的 `tenants` 分组，token 只做鉴权；`auth_tokens` 与 `auth_tokens_file` 改为 token 列表（D283），空 token 与重复 token 仍装载报错
- 决策服务滚动发布不中断（D317、D318、R173），就绪判据为进程装配与监听完成；存储节点断联后自动重连
- gateway 新增 /metrics 端点，与 /health 同端口、免鉴权（D20、D21）
- 空闲节点断联可被摘除并自动恢复；重启后清单重报可重新登记（D321、D257）

## [v0.6.2] - 2026-12-13

- 配置面产品化：配置载体收敛为五段集群段（`kvferry-cluster-nodes`、`-storage`、`-storage-files`、`-decision`、`-gateway`），由 `deploy/kustomization.yaml` 的 configMapGenerator 生成，各段独立内容哈希，改一段只重启读该段的负载；同一参数只在一个层写值
- 环境变量命名统一为 `KVFERRY_CLUSTER_*`、`KVFERRY_DEPLOY_*`、`KVFERRY_CONNECTOR_*`；storage 新增可重复 `--set key=value`，未知键、缺等号、类型不合法拒绝启动；三组件新增 `GET /admin/config`，按 `entries` 返回生效值与来源层
- 键清理：删 `down_after_s`（判死与滞回固定 30 秒，D305），删清单 `kv_pool_gib`（引擎 KV 池容量唯一真值是 `--kv-cache-memory-bytes`）；storage 配置面收缩为 8 个 `KVFERRY_*` 键加 `spec.*` 四项
- 引擎 `kv-transfer-config.json` 模板改为纯 JSON：原注释头会让 vLLM 解析配置失败
- 带洞命中尾段记账对齐（R170）：调度器按步下发已计算 token 起点，worker 前填前对齐，修复尾段按越过请求全长的位置取 token、首 token 偏离基线

## [v0.6.1] - 2026-12-11

- connector CRC 实现显式化（R175）：`pyproject.toml` 声明 `crc32c>=2.3`，原镜像缺扩展时静默回退纯 Python（256 KB 帧校验 21.14 ms 对 0.014 ms，差三个量级且持 GIL）；新增 `KVFERRY_CONNECTOR_CRC_IMPL` 三值——`auto` 缺省缺扩展记 ERROR 后回退、`extension` 缺扩展装配即报错、`pure` 供自检，传输引擎装配日志带 `crc_impl=` 字段，real overlay 生产镜像设 `extension` 不允许静默降级
- 期限算式改写（D71，D177 固定宽限作废）：尾部项从固定 1.2 秒改为 `块字节÷带宽下界×1.2` 与取回估计×1.5 取大，偏移夹在 `[200 ms, 5000 ms]`；带宽下界与上下限经 `KVFERRY_DECISION_FETCH_FLOOR_BYTES_PER_SEC`、`KVFERRY_DECISION_DEADLINE_FLOOR_MS`、`KVFERRY_DECISION_DEADLINE_CAP_MS` 装配期注入，非法值启动报错；三处调用点改传实际取回块字节和，等于最小档的块走直测值不落带宽外推
- 标定表锚点与自洽判据（D298）：档位按真实块字节插工作点锚点（`min_block_mib` 支持小数），锚点直测不进拟合，分界取 `max(8 MiB, 锚点)`；每轮耗时加接收侧整块 CRC32C 校验与拷贝进池，探针只测不超过 7 MiB 段再按块字节折算；写表与装载同判据——最小档隐含带宽不得超过拟合 p25 带宽两倍，违反时写表报错不落版本目录、决策服务拒绝装载
- 带洞命中块表对齐（D297 延续）：`allocate_slots` 包装，带洞请求在准入时把块表补到请求全长，槽 i 即绝对块号 i，驻留块按绝对块号装入、缺失块重算写同槽位，消除原生按段连续追加把驻留块压进前缀槽位的行下标错位；结构校验不通过的请求退回原生连续路径整段重算；扩展日志接 vLLM handler

## [v0.6.0] - 2026-12-11

- 会话缓存策略接线（D295、D296）：决策查询请求新增 `session_policy` 字段，connector 从 `kv_transfer_params` 的 `kvferry_policy` 键透传 pin 与 release；决策服务对 pin 会话在取回响应后登记 pin 变更（缺省与 must_fetch 不登记），release 请求入口短路发空前缀信号查询，到达即解除该会话 pin 并随心跳下发撤除，不再等闲置清扫与节点侧 pin TTL 到期
- 非连续命中分段 prefill（D297）：当前缺失段之后仍有驻留段时 prefill 每个调度步只计算当前缺失段，段相内已计算 token 读取点返回前沿值、调度步绝对位置经 `KVConnectorMetadata` 下发，全部缺失段完成后收敛为连续前缀；同步路径命中查询在原生调度步内执行，命中即挂段状态按段推进

## [v0.5.0] - 2026-12-11

- 破坏性变更：存储配置改为 `role` 角色化，删除 `remote_nodes` 与 `remote_replication_factor`；本地角色只配 `remote_entry`，远端角色配 `members`、`replication_factor`、`min_ack`，入口写按 `min_ack` 判成功；启动参数文档改名为 `docs/OPERATIONS.md`
- 存储节点新增块管理面与命令行（D276-D277、D279-D280）：段层 inspect 与 `/admin/blocks`、`/admin/stats`、`/admin/verify` 端点，`kvferry-storagectl` 子命令，部署清单接线
- 块生命周期与可观测（D278、D282）：`block_ttl_s` 周期释放超期块，块级日志与计数器接入 `/admin/stats` 与 Prometheus
- 远端放置、安全与恢复（D281、D283-D286）：环内放置目标与 `min_ack` 成功判据、异步迁移、mTLS 独立客户端证书与启动期 EKU 校验、静态 token 白名单映射租户、租户驻留字节配额与快照落盘、决策管理端点 Bearer 鉴权、决策 `/admin/index` 与索引漂移检查脚本
- 远端回源读与删除语义（D292、D293）：入口客户端按 RPC 消息上限接收块字节，大于默认 4 MiB 的块可随 `FetchBlock` 回传；显式释放与下沉回收同步清读缓存，删除后同一哈希不再命中旧字节
- 释放清段头（D294）：显式释放、下沉回收与水位/TTL 驱逐在段号回位图前清零段头并落盘，重启扫描不再登记已释放的块

## [v0.4.0] - 2026-12-08

- GDS 直连路径模块与行映射变更（D241-D256、R143-R148）：模块文档 13.0~13.3 与架构图入库，同主机登记块按装配期定档映射 nvme-direct 或 tcp-loopback 行（D91、R63、D183、D236 随改），cuFile 探测定档、connector 直连读通道、标定两口径、存储段 pin、决策快照与账本生命周期一并实现
- 决策失联恢复走心跳驱动（D257、R149）：Heartbeat 收到合法 node_id 即驱动失联状态机，恢复来源为事件流首条事件与心跳两条、按到达序生效，静默重连后 /healthz 不再依赖写块事件绕行恢复
- 发布物新增引擎副本镜像与 connector wheel：kvferry-replica（vLLM 官方底座叠加 connector）随 L3 推 GHCR 供 deploy/overlays/real 部署拉取，kvferry-connector wheel 版本号与 git tag 逐字对应，Release 正文新增全部镜像 digest 清单节

## [v0.3.1] - 2026-12-07

- connector 决策响应生成代码与 proto 同步（D84）：decision_pb2.py 按现行 decision.proto 重新生成，补齐 hit_depth、retrieve_sec、recompute_sec 三字段，旧生成代码解析新响应会丢这三个字段

## [v0.3.0] - 2026-12-07

- 存储节点传输面新增真实 verbs 装配器与 RDMA READ 数据面（D184、D185、R139-R141）：cgo 封装 libibverbs 最小调用集（build tag linux && cgo），装配按 transfer_path=rdma 建 RC QP 与暂存注册区，40 字节定长帧交换 QP 参数（与标定探针同协议），块读经 RDMA READ 条带化完成，单 WR 载荷上限 2 GiB 超限拆段，完成事件校验按落点分档（主机档 CRC 比对、显存档直通），回执直接注销、撤读与 rkey 超期走延迟宽限；RDMA 不可用时装配报错退出不退化 TCP（D121）
- 存储节点新增四个 RDMA 配置键（D60）：rdma_qp_count、rdma_cq_poll_batch、rdma_stripe_threshold_mib、rdma_hbm_pool_mib，缺省取标定回填前的保守值，非法值启动期拒绝并回指键名
- 决策服务决策记录新增 path_row 字段（D84）：记录取回账来源表行键，装配 rdma 路径时记录 rdma-pinned 行来源（D183），表行带口径字段（hardware/soft-roce）照常比较，缺行改用另一条 RDMA 行

## [v0.2.0] - 2026-12-06

- 平台壳新增 mock 副本组件与 kind 一键拉起（D193-D198）：mock 副本进程暴露 /health 健康端点并对任意路径回 200 固定 JSON 体，网关的路由、摘除与演练链路有真实对端；deploy/overlays/mock 把三组件 base 叠加成四组件拓扑，scripts/cluster.sh 提供 up、down、check 三个子命令，up 从空 kind 集群按建群、构建导入镜像、渲染 apply、就绪等待拉起四组件，重复执行按复用处理
- 网关新增演练事件落盘与采集口（D22）：摘除、恢复与改路事件按 JSONL 追加落盘，新增 GET /drill-events 按游标只读返回增量事件，重复请求幂等返回同一增量，事件留存文件不丢
- bench 新增演练编排与轮内签名锁定（D191、D192）：负载台每轮开始锁定表库签名、轮结束比对，签名变化的轮作废移隔离目录；演练编排脚本按 kill-storage、kill-replica、cut-data-plane（含 --heartbeat）三类时间线执行动作并采集网关与决策事件进演练记录，按恢复窗口参数判定命中率回落与恢复，判定与对账结论随 run_meta.json 入库，恢复请求数落 summary.csv 的 hit_recovery_requests 列
- 代价表运行期重读升级为行为级热替换（D186、R120）：表持有收口单一 Provider，重读成功原子换引用，下一条决策按新表算，决策记录表版本与实际算术同源，切换记事件含前后版本号；bench 轮内锁定表库签名，签名变化轮作废（D191）
- 决策服务新增违约事件拉取口：HTTP GET 带游标只读增量，事件留存文件不丢，采集不再用拉取即清空语义
- 存储节点 readiness 接盘路径运行期翻转：盘路径不可读写时 readiness 翻转触发 k8s 重启，重启走 startup 口径校验（match 不清盘）；网络故障由决策侧失联判定兜住
- 存储节点事件环形缓冲容量上调并新增配置键（D171，issue #6）：容量 4096 小于 bench 单轮事件量约 1.5 万条，重报收齐清除 resync 后缓冲随即再溢出，resync 反复置位使索引长期失真；新增 `event_buffer_capacity` 配置键，缺省 65536（正式跑最大单轮事件量乘两轮叠加与安全系数 2 后取 2 的幂），常驻内存增量约 14 MB，单轮事件量不再触发覆盖置 resync
- 决策服务事件流回放改批量合并（D168、R105，issue-5）：接收与应用分两个执行体，传输通道内立即可用的事件攒成一批，一批一次锁提交与一次确认，批内按到达序逐条应用与逐条应用同结果；补万条事件回放吞吐与等价性单测，重建窗口不再被事件补传逐条粒度拖延至覆盖整轮
- 存储节点新增 Prometheus 指标端点与指标族（D153-D159）：`-metrics-listen` 独立 HTTP 监听挂 /metrics，`kferry_storage_` 前缀五指标——读回分层计数（result 标签）、写入计数、驱逐计数（reason 标签）、占用段数 gauge、事件缓冲 lag gauge；补事件缓冲覆盖 warn 打点（仅未确认事件被覆盖时打）
- 决策服务新增 Prometheus 指标端点与指标族（D160-D167）：`-admin-listen` 的 HTTP 服务改 ServeMux 挂 /metrics（/healthz 判据不变，同开关），`kferry_decision_` 前缀五指标——决策查询计数（action 标签）与耗时分布、在飞裁决数、退回状态与进入计数（reason 标签）；补四个上报入口入参拒收 warn 打点；被动聚合样本登记接线经 `KVFERRY_DECISION_PASSIVE_ENABLED` 开启，缺省关闭
- connector 重叠观测接线（D101、R71）：`overlap_metrics_enabled` 开启后按请求记录三时刻（请求到达、取回发起、装配完成放行，同取传输引擎单调时钟毫秒），齐备行经 overlap_rows 供 bench 解析，缺省关闭零开销直通
- 网关补健康集为空的全摘不可用 warn 打点（request_id、reason=unavailable）
- D91 修订：决策本机登记块的账目路径从 nvme-direct 行改到 tcp-loopback 行——本机块取回实际走存储节点本机 tcp 数据通道（connector 统一帧协议，无介质直读旁路），按 nvme-direct 行 0.65 GiB/s 估账使取回账恒大于重算账、在线决策全程判重算；响应层位逆映射同步补 tcp-loopback 键，nvme-direct 行保留给将来的介质直读路径
- calibrate 回环标定修复（R21）：_measure_tcp_loopback sink 收满一轮即关连接致第二轮 sendall BrokenPipe，改逐轮收满回确认；tcp-loopback 梯子定 (8, 256, 1024, 4096)（64/128 MiB 档稳定慢形态约 2.1 GiB/s，与稳态断开且不在真实取回工作点）；残差与相邻档线性检查豁免最小档、残差容许值改 max(批内极差, 档耗时 10%)
- 层段化 connector 侧落地（D146-D152）：帧寻址带块内范围与发送端范围校验、段账本按（块哈希，层序号）记账与段丢弃、层事件按段聚合、层数本地推导（显式声明优先、布局兜底、非整除降级）、出队统一 (绝对期限, 块序)、等待侧段粒度记账；修复层账本跨节点拆条分批 enqueue 的对齐缺陷
- worker 段粒度提前写 HBM（R49 接入段粒度）：已收齐层段提前拷进 HBM 并逐段记写确认，层等待出口按段提前放行；请求级完成路径防双写，主干整块路径零改动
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
- 文档：docs/OPERATIONS.md 组件启动参数与配置、docs/RELEASE.md 版本规则与发布约定