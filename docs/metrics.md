# 指标

全局指标规范，按模块分节；新模块接入时在此增加一节，不写进各模块的 x.1。

## 通用约定

指标端点统一路径 /metrics，Prometheus 文本格式，按 Prometheus 拉取对接。指标命名 `kferry_<模块>_<指标名>`，标签先带 module 区分组件。

## 网关

网关暴露指标端点：`/metrics` 与 `/health` 同端口，Prometheus 文本格式，不要求鉴权。演练与对账的观测仍可走日志与 /drill-events 事件接口（D22）。指标名按通用约定带 `kferry_gateway_` 前缀，全部指标默认带 module=gateway 标签：

| 指标名                              | 类型    | 标签   | 含义                                         |
|-------------------------------------|---------|--------|----------------------------------------------|
| `kferry_gateway_remove_total`       | counter | node   | 探针摘除计数，node 记被摘除副本地址（D21）   |
| `kferry_gateway_reroute_total`      | counter | result | 改路计数，result 取 ok、failed（D20）        |
| `kferry_gateway_healthy_upstreams`  | gauge   | 无     | 健康副本数，探针摘除与恢复联动变化（D21）    |

摘除与恢复按探针回调计数：探针每摘除一个副本，`remove_total{node}` 加一、`healthy_upstreams` 减一；恢复时 `healthy_upstreams` 加一。一次改路只记一条结果：重发成功记 `reroute_total{result="ok"}`；无可用改路目标、请求体无法重放或重发失败记 `reroute_total{result="failed"}`。改路重发中再次失败时不进入第二次改路，不重复计数。

## 实验装置

bench 不暴露抓取端点：装置产出是数据目录里的轮次统计与汇总文件，指标口径由装置指标文档定义，抓取通道与之互不替代。取回字节由负载台从 connector 每请求账本聚合，账本不是指标端点。

轮作废与表签名（D191）：每轮 run_meta.json 的 validity.signature 记表签名判定（ok、reason），顶层 cost_table_signature 记锁定值 locked、轮末观察值 observed 与不一致时刻 mismatch_at；作废轮计数按各格 quarantine/ 目录内的轮目录数统计，逐轮作废原因见 run_meta.json 的 validity.reasons。命中率恢复窗口判定（D192）按 run_meta.json 的 hit_recovery 出逐窗命中率与恢复请求数，恢复请求数随 collect 进 summary.csv 的 hit_recovery_requests 列，非演练轮该列留空。

演练记录计数（D209、D201）：演练轮 run_meta.json 记录三类对账读数——负载读数与事件数交叉对账读数（三量差额口径，R126：读数 readings 按总请求数与命中、失败计数核对等式，网关事件 gateway_events 与决策事件 decision_events 按事件表截断后条数对记录引用条数核对，三量差额逐项核对，差额超容差列进差异清单 diffs，对账结论 verify_ok 随 run_meta.json 的 reconciliation 段落盘）、决策日志失联四态打点计数（decision_log_counts，按 disconnected、dead、recovered、connected 分计，D51 状态迁移打点条数）、传输失败违约事件计数（transport_failure_violations，按事件条数与涉及请求数分计，D126 违约事件 reason=storage_unreachable 的口径）。断数据面演练的核对口径：缺省断法传输失败违约事件计数非零而失联打点计数为零，`--heartbeat` 断法失联打点 disconnected 与 recovered 均非零，并以决策查询对 seed 块的命中率断窗跌破、恢复回升作生效与恢复判据（失联四态迁移驱动命中查询调度池摘除，D51、D228、D317；/healthz 判据只反映进程装配与监听完成，不随失联翻转）。演练负载逐请求读数（n_input、cached_tokens）落轮目录 hits.jsonl，窗口命中率与恢复点由 D192 判定参数出数，不产生独立指标族。演练产物验收结论随 run_meta.json 的 acceptance 段落盘（ok 与问题清单 problems，覆盖必填键、数值区间与读数自洽三类检查），验收不通过的轮经 blockers 带问题清单。

## 代价表

calibrate 不暴露指标端点：漂移与重标的观测走 D35 事件流，越阈窗口数、重标耗时与降级窗口时长从 expire、recalibrate、degrade 三类事件统计得出；表值与偏差的明细随版本目录的表文件与 manifest 落盘，对账按版本号与 calibrated_at 关联。接入 Prometheus 时在本节按通用约定补指标族清单与标签，候选为越阈窗口计数、重标耗时 gauge 与生效表版本信息。

RDMA 行与 MR 注册记录随版本目录表文件落盘（D180、D181）：rdma-hbm 与 rdma-pinned 两行键的字节档与跨机行一致（8、64、256、1024、4096 MiB 五档），未配置远端 RDMA sink 时两行跳过不产出；t1 表文件 mr_registration 附加字段记 MR 注册耗时中位数（elapsed_s_median，秒）与注册字节量（bytes，探针固定 64 MiB），不进拟合与固定开销（D181、R115），对账按版本号与 calibrated_at 关联。
## 存储节点

存储节点经启动参数 `--metrics-listen` 启用指标端点（D154）：取空不启用；启用时起独立 HTTP 监听挂 /metrics，Prometheus 文本格式，不复用 admin 端点。决策服务指标端点见下文决策服务节。指标基建（D153）：指标名统一 `kferry_storage_` 前缀，全部指标默认带 module=storage 标签。指标族与标签：

| 指标名                         | 类型    | 标签    | 含义                                    |
|--------------------------------|---------|---------|-----------------------------------------|
| `kferry_storage_get_total`     | counter | result  | 读回请求计数，result 取值见下表         |
| `kferry_storage_put_total`     | counter | result  | 写入计数，result 区分完成与拒收         |
| `kferry_storage_evict_total`   | counter | reason  | 驱逐计数，reason 记水位、pin 配额、抽读、显式释放与 TTL |
| `kferry_storage_verify_total`  | counter | result  | 逐块校验计数，result 取 ok、fail（D279） |
| `kferry_storage_used_segments` | gauge   | node_id | 占用段数，容量水位按段总数换算          |
| `kferry_storage_event_lag`     | gauge   | node_id | 事件缓冲中未确认的 seq 数               |
| `kferry_storage_probe_total`   | counter | result  | 盘路径探测计数，result 取 ok、failed    |

读回计数 result 取值与含义：

| result 取值       | 含义         |
|-------------------|--------------|
| `hit_nvme`        | 同主机盘读   |
| `hit_cache`       | 读缓存       |
| `hit_remote`      | 远端命中     |
| `failed`          | 读回失败，reason 为块不存在或段复用的计数即未命中 |

写入计数 result 取 saved 与 rejected；驱逐计数 reason 取 watermark_exceeded、pin_quota_exceeded、audit_hash_mismatch、explicit_release、ttl_expired，下沉回收不计入（D157、D279）。逐块校验计数在管理端与对账的逐块校验路径递增，result 取 ok 与 fail（D279）。盘路径探测计数按每次探测结论递增，result 取 ok 与 failed（D190），翻转与恢复的打点见 docs/logging.md 存储节点节。两个 gauge 在抓取时读段层位图占用段数与事件缓冲 lastSeq 减确认位点的差值，采集只读业务状态（D158、D159）。未启用指标端点时，命中率分层统计仍可从读回打点日志的 result 字段聚合（docs/logging.md 存储节点节）。分片布局下读回计数按分片块累计：一个逻辑块的取回在存储节点上表现为多条读回，命中率分层口径同样按分片块算（D323）。

RDMA 暂存不产指标族（D182、D184）：暂存水位（驻留字节与占读缓存比例上限）与回执、撤读、rkey 超期三源任一到达即释放的观测走存储节点日志的 staging_bytes 与 staging_pct 字段（docs/logging.md 存储节点节暂存释放、暂存超期释放行）。接入 Prometheus 时在本节按通用约定补暂存驻留字节 gauge。

## 决策服务

决策服务经 `-admin-listen` 的 HTTP 管理端点暴露 /metrics（D161）：Prometheus 文本格式，与 /healthz 同端口同 ServeMux 同开关，`-admin-listen` 为空时指标与健康端点都不暴露；配置 `-admin-listen` 时 admin token 必填，抓取始终带 Bearer（D286、D315）。指标基建（D160）挂 decision/internal/telemetry：指标名统一 `kferry_decision_` 前缀，全部指标默认带 module=decision 标签，业务侧构造即登记。指标族与标签：

| 指标名                                   | 类型      | 标签   | 含义                                                |
|------------------------------------------|-----------|--------|-----------------------------------------------------|
| `kferry_decision_query_total`            | counter   | action | 决策查询计数（D162），action 取值见下表             |
| `kferry_decision_query_duration_seconds` | histogram | 无     | 决策查询耗时分布（D163），供开销判定对账（D75、D90） |
| `kferry_decision_inflight_queries`       | gauge     | 无     | 在飞裁决数（D164），裁决 goroutine 进出场各增减      |
| `kferry_decision_fallback_state`         | gauge     | 无     | 退回状态机当前状态（D165），0 正常 1 退回            |
| `kferry_decision_fallback_enter_total`   | counter   | reason | 退回进入计数（D166），reason 取值见下表             |
| `kferry_decision_costtable_switch_total` | counter   | 无     | 代价表版本切换计数（D205），重读成功换引用一次计一  |
| `kferry_decision_promise_fetch_total`    | counter   | result | 违约事件拉取口访问计数（D207），result 取值见下表   |

决策查询计数 action 取值与含义：

| action 取值       | 含义                                                         |
|-------------------|--------------------------------------------------------------|
| `retrieve`        | 动作取回                                                     |
| `recompute`       | 动作重算，含退回覆盖为重算（D74）与强制重算旁路（D125）       |
| `not_retrievable` | 形态或索引判不可取回（D70）                                   |
| `timeout`         | 决策查询超时，按重算处理以 timeout 标签记（D69）             |

分片查询的一次请求仍按一次裁决计数，块级口径是逻辑块：请求携带的布局分片集只影响逐块查索引的次数，不改变计数单位（D325）。

退回进入计数 reason 取值（D74 触发原因）：

| reason 取值     | 含义                       |
|-----------------|----------------------------|
| `table_version` | 代价表缺失或过期           |
| `probe_drift`   | 主动探针偏差连续窗口越阈   |
| `overhead`      | 决策开销超标               |

拉取口访问计数 result 取值（D207）：

| result 取值 | 含义                                    |
|-------------|-----------------------------------------|
| `ok`        | 返回增量，含空增量                      |
| `invalid`   | 非法请求拒绝（游标非法 400、非 GET 405） |
| `error`     | 事件文件读取失败（500）                 |

指标采集只读不写业务状态：计数挂既有打点分支，耗时直方图挂处理耗时计算点，在飞 gauge 经裁决 goroutine 进出场增减、退回状态 gauge 经采集器读状态机 State() 读数、表版本切换计数挂重读成功换引用沿（D205）；注册器未注入时指标不登记，业务行为不变（D160）。违约事件拉取口访问计数挂拉取请求收尾同一处理点（D207），拉取口只读事件文件，游标与文件状态不因拉取改变（D189、D206）。被动聚合样本登记（D167）不产指标：登记与窗口聚合的观测走决策侧日志（docs/logging.md 决策服务侧表被动聚合窗口行）。

RDMA 路径行选择不产指标（D183）：行映射随装配期 transfer_path、拓扑与直连定档确定，直连可用（gds 或 compat）时同主机登记块映射 nvme-direct 行，退 pinned 映射 tcp-loopback 行（D248、D249），映射随装配期确定；决策查询计数与耗时指标不区分行键，直连映射不产指标，行选择效果的观测走决策查询打点与日志（选中行进取回账，缺行按 D92 重算）。

## 取回组件

connector 当前不暴露 /metrics 端点：档位回路的观测走 get_kv_connector_stats 统计通道（vLLM 引擎既有 stats 接口，调度器侧每步返回 decode 步时间读数喂回路窗口，读数取相邻两次调用的时钟差，单位秒，与反向子表基线行同口径，首步与时钟未推进的步无读数；worker 侧返回层号读数与装配回执集合），失败与状态迁移的观测走日志。每层等待时长按层序号逐条记录（D114，指标名 `layer_wait_ms`，单位毫秒），worker 侧落记录并在等待回调返回时打点，等待时长为零的层不计；bench 装置按轮时间窗解析后按层聚合出分布，层间流水对照的两组分开报。在飞块数、撤读与中转区槽占用按分片块计：多分片布局下一个逻辑块占 `shard_count` 份额度与槽，折算逻辑块时除以分片数（D323）。接入 Prometheus 时在本节按通用约定补指标族与标签，候选为取回请求计数（result 标签取 ok、partial、failed）、撤读计数、改判计数、在飞块数 gauge 与中转区槽占用 gauge。模型身份不新增指标：它只改变查询与保存出口的块 ID，观测走启动日志的 model_identity 字段（docs/logging.md 传输引擎接收端节）。

RDMA 数据通道不产指标族（D185）：通道装配读数（QP 数、MR 槽数、落点档位）走 RDMA 通道装配打点，段完成与失败按段聚合回块后走块级打点，落点选择在装配期按拓扑与 ACS 状态判定一次（R119），观测见 docs/logging.md 传输引擎接收端节。RDMA 通道不新增指标。

重叠执行的观测口径（D101、R71）：每请求记录三个时刻，请求到达取引擎请求入口时刻，取回发起取该请求首批块出队时刻，装配完成放行取请求级终态时刻，三点都取传输引擎单调时钟毫秒。三取点接线在 connector 调度进程侧（upstream.py）：请求到达挂命中查询入口，取回发起挂传输调度出队首发回调，装配完成放行挂 D61 终态回调；采集经 kv_connector_extra_config 的 overlap_metrics_enabled 开关装配，缺省关闭，关闭时不采集、不产三时刻行。占比计算组件在 connector 侧单点实现（metrics.py），重叠窗口取取回发起至装配完成放行，窗口内其他请求计算步推进的累计时长为重叠时长，占比为重叠时长除以窗口时长；分子由引擎逐步落盘的步时间（steps.jsonl，与钩子 step 上报同构，D88）按窗口切分求和而来。

占比逐请求落盘进 overlap.jsonl，行字段：

| 字段 | 含义 |
|------|------|
| request_id | 请求 id |
| mode | 组模式，overlap 或 serial |
| staging | 中转区口径，pinned 或 pageable |
| arrived_ms | 请求到达时刻 |
| fetch_start_ms | 取回发起时刻 |
| released_ms | 装配完成放行时刻 |
| window_ms | 重叠窗口时长 |
| overlap_ms | 窗口内重叠时长，bench 标注后回写 |

轮级按窗口时长加权聚合成轮值（总重叠时长除以总窗口时长）进 bench 报告。分报口径（D102）：pinned 主口径轮值进 overlap_ratio，pageable 降级窗口单独聚合进 overlap_ratio_pageable，各自出占比与首 token 时间，降级窗口不混进主口径。串行组口径：mode 为 serial 的行占比恒为零，串行组窗口内没有计算步，作占比口径的对照点。