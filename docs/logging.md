# 日志

全局日志规范，按模块分节；新模块接入时在此增加一节，不写进各模块的 x.1。

## 通用约定

每条日志带 component 字段区分组件，取值 gateway、bench、storage、decision、connector、cost，新增组件先在这里登记取值再落日志。请求正文、响应正文与 token 内容一律不落日志，块字节不落日志、只记块哈希。鉴权拒绝可记所呈 token 的 SHA-256 摘要前 8 字节（`token_digest`，16 位十六进制），用于关联同一被拒 token，不能反推原文；未携带 token 时为空串。组件进程把日志输出到 stdout 的 JSON 行，日志组件接入时按 stdout JSON 行对接，不写文件、不改 rotation。

## 网关

log/slog 的 JSONHandler 输出到 stdout，九处打点：

| 打点     | 级别  | 字段                                      |
|----------|-------|-------------------------------------------|
| 启动     | info  | listen、upstreams、config、version        |
| 摘除     | warn  | node、failures                            |
| 恢复     | info  | node                                      |
| 改路     | info  | request_id、session、from、to、elapsed_ms |
| 全摘不可用 | warn  | request_id、reason                        |
| 鉴权拒绝 | warn  | request_id、reason、token_digest          |
| 请求失败 | error | request_id、error                         |
| 落盘失败 | warn  | path、error                               |
| 停止     | error | error                                     |

`request_id` 在请求未带 `X-Request-Id` 时为空串；`from` 与 `to` 是副本地址；`failures` 是触发摘除时的连续失败次数；`version` 由构建期注入，缺省 dev；`listen` 与 `upstreams` 记启动配置值；`config` 记 resolved 配置键值紧凑描述（键=值空格连接），Secret 类值脱敏为 ***；`session` 是会话标识，无会话为空串；`error` 记读体或传输错误原文；`reason` 在全摘不可用时取 unavailable，在鉴权拒绝时取 missing_token 或 invalid_token；`token_digest` 是被拒 token 的 SHA-256 摘要前 8 字节；`path` 记演练事件落盘文件路径。

改路日志在 transport 层打，请求失败日志在主流程打，两处都带 request_id，演练记录对账时按 request_id 关联；摘除与恢复日志在探针回调返回后、锁外打；落盘失败日志在演练事件写入器追加写或 Sync 失败时打，事件照常进内存转发窗口，请求路径不受影响。

指标端点 `/metrics` 只输出指标，不新增日志字段；网关日志字段与九处打点不因指标端点变化。

## 实验装置

装置侧当前无统一进程日志：bench/loadgen.py 的 RoundLogger 按轮把轮次日志写进当轮目录（runs 层），轮次日志即观测记录，随轮落盘、不入库 stdout。其余 bench 模块的日志随实现补进实验装置一节。

签名锁定与轮内比对（D191）：负载台在 round_start 后 emit signature_locked 事件，字段 root、locked、versions、files 记表库根与锁定时的版本目录数、当前版本目录文件数；轮结束 emit signature_check 事件，字段 matched、mismatch_at 记比对结果与不一致时刻。判定不一致的轮走作废分支移进各格 quarantine/，round_end 事件的 reasons 携带表签名原因。

演练记录（D209、D201、R126）：演练动作与事件对账落 KVFERRY_DRILL_RECORD_PATH 指向的 JSONL 文件，每行一条记录，四字段 ts_ms（毫秒时刻）、node（集群节点名）、method（手段）、events（事件引用数组）。动作行由演练脚本在动作执行前追加，method 取动作名（kill-storage、kill-replica、cut-data-plane、resume-data-plane），events 记空数组；事件行由 collect 采集追加，method 取事件类型——网关事件取 action（remove、recover、reroute，D22），决策事件取 kind（enter、recover、measurement_anomaly、table_switch，D86）与 kind 记 promise_missed 的违约事件（D126）。events 元素取两形态：网关事件记 `{"source": "gateway", "event": <响应原文对象>}`，决策事件记 `{"source": "<事件表文件名>", "line": <行号>}`，决策事件行不带节点编号，node 记空串。演练编排的轮次摘要随轮写 run_meta.json：method、variant、node、手段说明、恢复窗口判定（hit_recovery）、对账结论（reconciliation）、决策日志失联四态打点计数（decision_log_counts）与传输失败违约事件计数（transport_failure_violations）。演练负载逐请求读数落轮目录 hits.jsonl（ts_ms、request_id、n_input、cached_tokens），供恢复窗口判定与事件对账复核；演练全程只读网关事件接口与决策事件表（R124），采集不改变游标与文件状态。

## 代价表

事件日志按 D35 输出：stdout JSON 行，component 固定取 cost，无级别字段，按 event 字段区分 expire、recalibrate、degrade 三类。打点三处：探针进程判定路径行过期时打 expire 与 degrade start；重标执行器打 recalibrate start 与 end，end 带 result（success 或 fail）；被动统计聚合器判定长度档过期时打 expire 与 degrade start。degrade end 在重标成功落盘后随 recalibrate end 打，重标失败时降级窗口保持开启、不补 degrade end。公共字段 ts_ms、source、table、target；recalibrate 与 degrade 另带 phase（start 或 end）；expire 另带 expected、observed、deviation_pct，分别记表值、实测值与偏差百分比（取绝对值）。事件不含请求正文与 token 内容，路径名与长度档为非敏感字段，无需脱敏。

事件输出集中在 calibrate/events.py，打点不改变任何业务状态；探针与被动聚合器所在进程内其余输出一律走 stderr，事件流保持纯 JSON 行。标定命令的进度与失败原因写 stderr，不进事件流；探针偏差上报走决策服务一元方法（D130、D131），不进事件流，上报失败记 warning 走 stderr，决策侧受理打点见存储节点节决策侧表。日志组件按 stdout JSON 行对接事件流。

RDMA 探针与 MR 注册记录随标定命令输出（D180、D181）：RDMA 行实测数据进 t1 表对应行，行口径字段 caliber 随行落盘（D236），探针装配成功时打一条提示走 stderr，带设备名、GID 索引与口径取值；rdma-hbm 与 rdma-pinned 未配置远端 RDMA sink 或探针未装配（无可用 RDMA 设备、pyverbs 不可用）时跳过不产出，每行打一条跳过提示走 stderr，tcp-remote 未配置远端 sink 同口径；rdma-hbm 无 peermem 支持时跳过并打跳过原因（无 peermem 支持）走 stderr（D240）。探针装配失败（pyverbs 导入失败、RDMA 设备枚举为空）打一条跳过提示走 stderr，RDMA 行按缺装置跳过不产出表行；MR 注册失败时 rdma-pinned 行按标定失败退出（D31），rdma-hbm 行按无 peermem 支持跳过（D240）。MR 注册耗时在 RDMA 行标定同轮单独测量一次（D181、R115）：探针字节量固定 64 MiB，测五次取中位数，产出 elapsed_s_median（秒）与 bytes（注册字节量）两个字段落 t1 表文件 mr_registration 附加字段，不进拟合与固定开销（R115）。

装配探测打点（D243、D250）：标定命令装配期调五级探测定档，定档结果打一条提示走 stderr，带 probe_level、mode、reason 三字段，probe_level 记探测到达的级号，mode 记定档三值 gds、compat、unavailable 之一，reason 记停级原因，全过为空；探测提示与 RDMA 探针提示同走 stderr，事件流保持 expire、recalibrate、degrade 三类。

nvme-direct 行测量注入与跳行（D242、D250）：定档 gds 或 compat 时 cuFile 端到端测量注入装配成功，打一条提示走 stderr，带定档取值；定档退 pinned 时 nvme-direct 行跳过不产出，跳行打一条提示走 stderr，带跳行原因，t1 表文件顶层 gds_mode 记 unavailable（D242）。提示与装配探测打点同走 stderr，事件流保持 expire、recalibrate、degrade 三类。

## 存储节点

存储节点（component=storage）与决策服务（component=decision）都是 stdout JSON 行。块字节与 prompt 内容不落日志，只记块哈希；请求级打点带 trace_id，过程级打点省略。节点侧打点位置与字段：

| 打点             | 级别      | 字段                                                                          |
|------------------|-----------|-------------------------------------------------------------------------------|
| 进程启动         | info      | node_id、result、version                                                      |
| 装配配置         | info      | node_id、config、reason、result                                               |
| 管理端点监听     | info/warn | node_id、result、reason                                                       |
| gRPC 鉴权拒绝    | warn      | node_id、reason、token_digest、result                                         |
| 管理鉴权拒绝     | warn      | node_id、reason、token_digest、result                                         |
| 数据通道鉴权拒绝 | warn      | node_id、reason、token_digest、result                                         |
| 启动口径校验     | info      | node_id、spec、segments、duration_ms、result                                  |
| 口径变更         | warn      | node_id、spec、duration_ms、reason、result                                    |
| 清空重建完成     | info      | node_id、spec、segments、duration_ms、result                                  |
| 清单重报         | info/warn | node_id、spec、entries、duration_ms、reason、result                           |
| 写入完成         | info      | trace_id、node_id、block_hash、segment_seq、bytes、result、layer              |
| 写入拒收         | warn      | trace_id、node_id、block_hash、bytes、reason、result                          |
| 读回命中         | info      | trace_id、node_id、block_hash、segment_seq、bytes、result、layer、duration_ms |
| 读回返回         | info      | trace_id、node_id、block_hash、segment_seq、bytes、result、layer、duration_ms |
| 读回失败         | warn      | trace_id、node_id、block_hash、reason、result、layer、duration_ms             |
| 批量查询         | info      | trace_id、node_id、count、found、missing、result、duration_ms                 |
| 段校验失败       | error     | node_id、block_hash、segment_seq、reason、result                              |
| 驱逐             | info      | node_id、block_hash、segment_seq、reason、result、layer、duration_ms          |
| 下沉             | info/warn | node_id、block_hash、target、bytes、duration_ms、reason、result、layer        |
| 下沉受理         | info      | trace_id、node_id、block_hash、duration_ms、result                            |
| 心跳             | info/warn | node_id、shard_index、reason、result                                          |
| pin 变更         | info/warn | node_id、block_hash、reason、result                                           |
| 直读命中         | info      | trace_id、node_id、blocks、result                                             |
| 段 pin 释放      | info/warn | trace_id、node_id、blocks、reason、result                                     |
| 环重建           | info      | node_count、result                                                            |
| seq 高水位落盘   | warn      | node_id、reason、result                                                       |
| 清单快照落盘     | warn      | node_id、reason、result                                                       |
| resync 状态变更  | info      | node_id、seq、reason、result                                                  |
| 事件流连接与断开 | info/warn | node_id、seq、retry、reason、result                                           |
| 缓冲覆盖         | warn      | node_id、seq、count、result                                                   |
| 对账             | info/warn | node_id、block_hash、segment_seq、reason、result                              |
| 复位             | info/warn | node_id、entries、reason、result                                              |
| 暂存释放         | info      | trace_id、node_id、request_id、blocks、staging_bytes、staging_pct、state_to、reason、result |
| 暂存超期释放     | info      | blocks、staging_bytes、staging_pct、result                                    |
| 盘故障翻转       | warn      | node_id、state_from、state_to、reason、result                                 |
| 盘故障恢复       | info      | node_id、state_from、state_to、result                                         |

`spec` 是口径四项的紧凑描述（block_bytes、precision、bytes_per_token、alignment_pad），启动四处打点必带；`result` 区分读回五类去向（hit_nvme、hit_cache、hit_remote、failed 与对账结果），命中率分层统计从这里聚合；pin 配额回收并入 pin 变更打点，事件流首次补传完成前跳过的心跳并入心跳打点（reason 记等待补传）。同一请求的完成与拒收打点经 trace_id 关联。缓冲覆盖打点只在被覆盖事件未确认时打（覆盖已确认事件不产生续传缺口），seq 记被覆盖事件序号，单次覆盖一条即区间起止，count 记覆盖条数。三类鉴权拒绝打点的 reason 取 missing_token、unknown_token 或 invalid_auth_frame，token_digest 记被拒 token 摘要前缀，原文不落日志。

写入完成的 result 取 saved 或 existing，新写记 saved，覆写记 existing。读回命中是独立打点，命中本地缓存与 NVMe 时 layer 记 local，命中远端时 layer 记 remote，result 固定 hit。批量查询一次批量只打一条，count 记本次请求块数，found 与 missing 记命中与未命中块数，result 取 hit、partial、miss。段校验失败打点覆盖 crc 不符与块缺失，result 取 crc_mismatch 或 missing。驱逐打点带触发原因与摘键到释放的耗时，reason 取 watermark_exceeded、pin_quota_exceeded、audit_hash_mismatch、explicit_release、ttl_expired。

暂存三源释放打点（D182、D184）：暂存由回执、撤读、rkey 超期三源任一到达即释放，回执与撤读共用同一打点位置，result 固定 staging_released，reason 区分 read_complete 与 read_abort，blocks 记本次释放块数，state_to 记回执携带的完成状态（撤读通知不带）；rkey 超期释放打点由暂存清扫周期任务输出，有释放才打，result 固定 staging_expired，过程级打点不带 trace_id 与 node_id。两类打点的 staging_bytes 记暂存驻留字节，staging_pct 记暂存占读缓存的比例上限（rdma_staging_pin_pct 配置值），不是当前占用百分比。批量查询打点在暂存启用时带两类读数，有块到比例上限延迟回地址时 reason 记 staging_deferred（D182），这些块本次按未命中返回、决策走重算（D184）。盘故障翻转与恢复打点由盘路径探测循环输出（D190）：result 取 flip_not_serving 与 restored_serving，state_from 与 state_to 记 serving 与 not_serving 前后值，翻转打点 reason 记探测失败原因，打点只在状态变化时输出，探测计数走盘路径探测计数指标。

直读命中与段 pin 释放打点（D246）：直读定档下批量查询命中项携段文件路径与现算整块 CRC32C（segment_path、source_crc），命中段对读加 pin 防驱逐复用；直读命中打点逐请求一条，本次查询存在直读命中段才打，blocks 记本次加 pin 的命中段数，result 固定 direct_pinned；段 pin 由读后校验回执（CompleteReadRequest）、撤读（AbortReadRequest）与 pin 超期三源任一到达即释放，回执与撤读共用同一打点位置，reason 区分 read_complete 与 read_abort，超期释放由 pin 清扫输出，reason 固定 pin_expired，两类释放 result 固定 segment_pin_released；段文件路径与块字节不落日志。段 pin 超期清扫按固定周期执行，间隔取常量 10s（D254），无释放不打，有释放按段 pin 释放打点输出，过程级不带 trace_id。

装配配置打点（D252、D253、D254）：装配期一条，config 记全部配置键与 spec-file 四项的 resolved 值紧凑描述（键=值空格连接）及派生读数 write_p25_gib_s、ttl_s、interval_s，Secret 类值脱敏为 ***，result 固定 loaded；save 限速器未构造时 reason 记关闭原因（save_rate_ratio closed 或 t1_table_path missing），T1 路径配置了但装载失败时装配报错退出，不进服务状态不打本打点。

决策服务侧打点位置与字段：

| 打点               | 级别      | 字段                                                                             |
|--------------------|-----------|----------------------------------------------------------------------------------|
| 服务启动           | info      | node_id、result（监听地址）、config、version                                     |
| 鉴权拒绝           | warn      | node_id、reason、token_digest、result                                            |
| 直连定档装配       | info      | node_id、result（生效定档值）                                                    |
| 重建开始           | info      | node_id、nodes、shards、result                                                   |
| 分片接收           | info      | trace_id、node_id、shard_index、entries、duration_ms、result                     |
| 重建完成           | info      | node_id、nodes、shards、entries、duration_ms、result                             |
| 重报完成           | info      | trace_id、node_id、shards、entries、duration_ms、result                          |
| 重建窗口内未命中   | info      | trace_id、node_id、duration_ms、result                                           |
| 决策查询与超时     | info/warn | trace_id、request_id、session、action、entries、gear_blocks、full_blocks、reason、duration_ms、result |
| 完成上报           | info      | request_id、duration_ms、result                                                  |
| 完成上报拒收       | warn      | request_id、reason、result                                                       |
| 节点连接与断开     | info/warn | node_id、state_from、state_to、duration_ms、result                               |
| 判死与复活         | warn/info | node_id、state_from、state_to、duration_ms、result                               |
| 下沉派发           | info/warn | node_id、session、entries、duration_ms、reason、result                           |
| 保留查询           | info      | trace_id、session、entries、duration_ms、result                                  |
| 保留查询拒收       | warn      | session、reason、result                                                          |
| 保留决策打点       | info      | session、reason、result（reason 记动作取值）                                     |
| 档位上报           | info      | replica_id、gear_blocks、full_blocks、gear_changed、gear_ts_ms、duration_ms、result |
| 档位上报拒收       | warn      | replica_id、reason、result                                                       |
| 探针偏差上报       | info      | probe_path、drifted、deviation_pct、probe_ts_ms、duration_ms、result             |
| 探针偏差上报拒收   | warn      | probe_path、reason、result                                                       |
| 退回进入与恢复     | warn/info | reason、state_from、state_to、duration_ms、result                                |
| 表版本切换         | info/warn | state_from、state_to、reason、result                                             |
| 被动聚合窗口       | info      | entries、duration_ms、result                                                     |
| 升温派发与中止     | info/warn | session、entries、duration_ms、wasted_bytes、reason、result                      |
| 代价表装载与重载   | warn      | reason、result                                                                   |
| 决策记录写入       | warn      | request_id、result                                                               |
| 违约事件           | warn      | session、request_id、reason、result                                              |
| 拉取口访问         | info      | entries、duration_ms、result、reason                                             |
| 事件批量应用       | info      | node_id、entries、seq、duration_ms、result                                       |
| 快照与账本清理     | info      | entries、reason、result                                                          |

重建完成打点记本次重建窗口的节点数、分片数与条目数；单节点重报完成另打重报完成打点，记该节点的分片数与条目数，两类打点不复用累计值。失联四态迁移经 state_from 与 state_to 记状态前后值，duration_ms 记当前状态持续时长。决策查询打点在正常仲裁路径带当次算账档位读数 gear_blocks 与 full_blocks，旁路与占位裁决不带，超时按重算处理以超时打点代记；退回进入打点不带 duration_ms，恢复打点带窗口时长；表版本切换打点在重读成功换引用沿输出（D188），state_from 与 state_to 记切换前后版本号，切换事件落退回与降级事件表的切换行，携 from_version 与 to_version（D188），写失败打点不回错；升温派发打点带搬运估计耗时，中止打点带浪费字节与落空原因；下沉派发失败记 warn 不阻塞响应；决策记录写失败与回填请求 id 未命中打点不回错；违约事件写入器未注入时事件只打点不落盘，保留决策打点的 reason 记动作取值。完成上报、档位上报、探针偏差上报与保留查询四个入口的入参非法拒绝分支（InvalidArgument）各打一条拒收打点（D129、D130 拒绝口径），result 固定 rejected，reason 记拒绝原因；被动聚合窗口打点在关窗时输出（D167），entries 记窗口样本数，duration_ms 记窗口样本间隔均值毫秒，聚合器未装载时不打。事件批量应用打点只在多事件批输出，单事件批不打（D168），entries 记批条数，seq 记批应用后的确认位。服务启动打点的 config 记 resolved 配置键值紧凑描述（flag 与环境变量两类来源），admin token 类值脱敏为 ***。

违约事件拉取口访问打点（D206）在每次拉取请求收尾输出，entries 记本次返回的事件条数，duration_ms 记请求处理耗时，result 取 ok、invalid、error 三值（D207 计数同口径），游标非法与事件文件读取失败的 reason 记拒绝原因或错误文本；打点在拉取响应写回后输出，拉取口对事件文件只读取，打点不改变文件内容与游标（D189）。

直连定档装配打点（D248）在启动装载 KVFERRY_DECISION_DIRECT_MODE 成功后输出一次，result 记生效定档值（gds、compat 或 disabled），未设置按 disabled 记，装载失败（取值非法）报错退出不打点。定档 gds 与 compat 时同主机登记块的取回账映射 nvme-direct 行，disabled 映射 tcp-loopback 行（D249）；映射随装配期一次确定，运行期不重探不换行（R144），选中行的带宽与固定开销经既有决策查询打点的算账读数体现，映射本身无独立运行期打点。

RDMA 路径行选择与升温路径（D183、R117）：跨机登记块的取回表行随装配期 transfer_path 与拓扑映射成 rdma-hbm（直落显存）或 rdma-pinned（主机中转），同主机登记块按装配期直连定档映射，直连可用（gds 或 compat）映射 nvme-direct 行，退 pinned 映射 tcp-loopback 行（D249），映射随装配期确定，决策查询期间不重读配置，无独立打点；选中行的带宽与固定开销经既有决策查询打点的算账读数体现，缺行按 D92 输出重算，不降级改用另一条映射行（D183）。决策记录行带所选表行路径键 path_row（D84），表行口径字段经该键到本次算术所用表版本的 t1 行核对，无独立打点。升温收益的远层取回耗时按装配期路径行取值，搬运耗时按 TCP 路径行取值，两处取值分离无独立打点（R117）；升温派发打点的搬运估计耗时按搬运行取值（D86），升温路径的观测沿用升温派发与中止打点。

会话快照与 pin 账本清理打点（D256）：清理在异步路径执行，有清理产出时打点，entries 记清理条数，reason 取 snapshot_ttl_expired（会话快照最后登记超过 TTL）、snapshot_cap_lru（快照会话数超上限按最久未更新）、ledger_expired（账本条目最后变更超过保留期）三类取值，result 固定 cleared；无清理产出不打，打点不带 trace_id。

存储节点与决策服务共用的结构化字段：

| 字段                | 含义                                       |
|---------------------|--------------------------------------------|
| trace_id            | 关联同一次链路，请求级打点必带，过程级打点可空 |
| node_id             | 标识节点，决策进程固定取 decision          |
| block_hash          | 标识块                                     |
| segment_seq         | 定位段                                     |
| layer               | 区分层位或发送介质                         |
| reason              | 记触发原因或错误文本                       |
| seq                 | 记事件序号                                 |
| bytes               | 记块字节数                                 |
| duration_ms         | 记阶段耗时                                 |
| result              | 记结果分类                                 |
| retry               | 记事件流重试次数                           |
| watermark_pct       | 记水位百分比                               |
| staging_bytes       | 记暂存驻留字节                             |
| staging_pct         | 记暂存占读缓存比例上限                     |
| spec                | 记口径四项紧凑描述                         |
| config              | 记 resolved 配置键值紧凑描述，Secret 类值脱敏为 ***（D252、D253、D254） |
| target              | 记远端目标节点                             |
| version             | 记二进制版本                               |
| request_id          | 记推理请求标识                             |
| source_node         | 记块来源存储节点                           |
| state_from、state_to | 记状态迁移前后值                          |
| rate_wait_ms        | 记令牌桶等待耗时                           |
| path                | 记传输路径（tcp 或 rdma）                  |
| frame_type          | 记数据通道帧类型                           |
| conn_id             | 记数据通道连接标识                         |
| hit、miss           | 记批量查询命中与未命中块数                 |
| found、missing      | 记批量查询命中与未命中块数                 |
| count               | 记批量查询总块数或事件缓冲覆盖条数         |
| blocks              | 记批级聚合块数                             |
| node_count          | 记环成员节点数                             |
| segments            | 记段总数                                   |
| shards、entries     | 记清单分片数与条目数                       |
| shard_index         | 记清单分片序号                             |
| session             | 记会话标识                                 |
| action              | 记决策动作                                 |

pin 清单只记块哈希与到期时刻。

## 传输引擎

传输引擎打点覆盖发送端与接收端两侧：发送端落在存储节点进程，component 取 storage，沿用存储节点节字段表；接收端落在取回组件进程，component 取 connector。两侧都是 stdout JSON 行，块字节与 prompt 内容留在日志之外，日志只记块 id 与来源节点，日志不改变业务行为。

发送端打点位置与字段：

| 打点                                 | 级别      | 字段                                                          |
|--------------------------------------|-----------|---------------------------------------------------------------|
| 数据面监听（就绪与停止）             | info/warn | result（监听地址）、path、reason                              |
| 传输路径选择（选中、非法、不可用）   | info/warn | path、reason、result                                          |
| 数据面发送（send start 与 send done）| info      | trace_id、conn_id、block_id、segment_seq、frame_type、state_from、state_to、bytes、duration_ms、rate_wait_ms、layer、result |
| 发送失败                             | warn      | trace_id、conn_id、block_id、segment_seq、frame_type、state_from、state_to、bytes、duration_ms、rate_wait_ms、result |
| 批次发送完成                         | info      | node_id、conn_id、blocks、bytes、duration_ms、result          |
| 结束确认接收                         | info      | trace_id、conn_id、block_id、frame_type、result               |
| 帧接收与处理失败                     | info/warn | conn_id、frame_type、block_id、bytes、reason、result          |
| 数据连接断开（正常关闭与失败）       | info/warn | conn_id、reason、result                                       |
| 发送降级回退（zerocopy 不可用回写、DRAM 长度不符回 sendfile、fadvise 失败） | warn      | conn_id、block_id、reason、result                             |
| 批量查询返回                         | info      | trace_id、node_id、hit、miss、duration_ms、result             |
| RDMA 通道装配（就绪与失败）           | info/warn | path、qp_count、gid_index、mtu、landing、result、reason       |
| RDMA 地址交换失败（存储节点）         | warn      | conn_id、path、result、reason                                  |

send done 的 layer 字段记发送介质（sendfile 或 zerocopy）；批次按连接聚合，相邻块完成间隔超过 100 毫秒拆批；发送失败与写期限到期同打点位置，reason 记错误文本。

RDMA 通道装配日志在连接器侧打出：path 取 rdma，qp_count 取本组 QP 数，gid_index 取本端选中项，mtu 取端口 active 与配置的较小值（字节），landing 取 hbm 或 host，result 取 ready 或 failed。

## 请求账本

connector 进程可经环境变量 `KVFERRY_CONNECTOR_REQUEST_LEDGER` 指定一个 JSONL 文件，逐请求记录准入、登记、首帧、发送进度、层就绪与结束事件。变量为空时不建文件、不写行，记录函数直接返回。路径在写入时解析，路径变化后重建文件句柄；打开或写入失败只记一次告警并关闭账本，后续记录静默丢弃，业务路径不受影响。

每条记录固定带 `t_ms`（单调时钟毫秒）、`event` 与事件字段。事件与字段：

| 事件 | 字段 | 触发点 |
|:--|:--|:--|
| admission | request_id、result（admit 或 deny）、blocks、queue_blocks、rate_bytes_per_ms、est_ms、remaining_ms、rate_source、reason | 准入放行与拒绝两条分支各一条，拒绝时 reason 为 queue_overrun 或 transfer_unreachable |
| register | request_id、blocks、deadline_ms、remaining_ms、budget_ms、reanchored | 传输登记完成、期限重锚后 |
| first_frame | request_id、blocks | 请求首个帧发出前 |
| send_layer | request_id、layer_no、blocks | 每发完一个请求的一层 |
| layer_ready | request_id、layer_no | 层内全部块装配齐 |
| done | request_id、result、failed、completed、bytes、duration_ms | 请求进入终态，result 取 ok 或 failed |
| abort | request_id、completed、failed、bytes、duration_ms、reason | 撤读与期限撤读收尾 |

`send_layer` 与 `layer_ready` 按层各记一条，不逐帧记；`done` 的 bytes 是该请求本次传输的字节数，bench 报告的成功取回字节只聚合 `result=ok`、failed 为 0 且 completed 大于 0 的最后一条 `done`。

接收端打点位置与字段：

| 打点                                     | 级别      | 字段                                                          |
|------------------------------------------|-----------|---------------------------------------------------------------|
| 启动                                     | info      | role、block_size、hash_block_size、kv_groups、deadline_ms、source_node、transfer_path、model_identity |
| 传输引擎装配（就绪、缓冲与共享区不可用） | info/warn | storage_addr、transfer_addr、block_bytes、slots、reason、result |
| 取回指令登记                             | info      | request_id、blocks、source_node、earliest_deadline_ms         |
| 命中查询                                 | info      | request_id、blocks、matched、external_tokens、prefix_depth、deadline_ms、result |
| 批量查询超时                             | warn      | blocks                                                        |
| 决策查询与超时                           | info/warn | trace_id、request_id、session、action、prefix_depth、layer、reason、duration_ms、result |
| 块发起                                   | debug     | block_id、request_id、source_node、state_from、state_to、inflight |
| 数据面完成                               | info      | block_id、request_id、state_from、state_to、bytes             |
| 装配回执接收                             | info      | block_id、request_id、state_from、state_to、bytes             |
| 迟到完成丢弃                             | info      | block_id、request_id                                          |
| 块失败                                   | warn      | block_id、request_id、state_to、result                        |
| 撤读                                     | warn      | request_id、reason、completed、failed、prefix_depth、bytes    |
| 取回请求完成                             | info      | request_id、blocks、bytes、duration_ms、result                |
| 改判                                     | warn      | request_id、flipped、remaining、est_finish_ms、deadline_ms、rate_bytes_per_ms |
| 数据通道连接与断开                       | info/warn | path、addr、reason、result                                    |
| 保存计划登记                             | info      | request_id、blocks、result                                    |
| 传输登记失败                             | warn      | request_id、blocks、prefix_depth、error、result               |
| 块上传结果                               | info/warn | request_id、block_id、bytes、duration_ms、result              |
| 保存读块与任务失败                       | warn      | request_id、block_id、error、result                           |
| 上传收尾                                 | info      | request_id、ok、failed、duration_ms                           |
| 保留查询与逐块指令                       | info/warn | trace_id、session、blocks、block_hash、action、confidence、layer、code、result |
| 完成上报失败                             | warn      | request_id、reason、result                                    |
| 档位回路与档位上报                       | info/debug/warn | zone、direction、gear_blocks、full_blocks、increase_pct、threshold、consecutive、since_change_ms、changed、reason |
| 档位基线装载                             | warn      | target、row、decode_batch、error、result                      |
| 基线测量异常                             | warn      | expected、observed、ratio、consecutive、result                |
| 层事件聚合                               | debug     | request_id、layer_no、block_count、assembled_ms、gear_blocks |
| 等待回调返回                             | info      | request_id、layer_no、wait_ms、exit、gear_blocks、wall        |
| 层号读数更新                             | debug     | request_id、layer_no、delta_ms                                |
| stats 采集失败                           | warn      | error、result                                                 |
| RDMA 通道装配                            | info      | path、qp_count、mr_slots、landing、stripe_threshold_bytes、result |
| RDMA 回执与撤读通知失败                  | warn      | request_id、blocks、reason、result                            |
| 装配探测定档                             | info/warn | probe_level、mode、reason                                     |
| 直连通道装配与判据                       | info/warn | mode、slots、block_bytes、pool_bytes、reason、result          |
| 直连读                                   | info/warn | block_id、request_id、mode、segment、crc_result、duration_ms  |

启动日志在 connector 构造完成时打一条，model_identity 记完整的 `name@revision`，不截断也不脱敏，供按模型核对块 ID 命名空间。取回请求完成的 result 区分 ok、partial、failed 三态，在装配回执前按数据面成败记录；批量查询超时与未命中块在块状态表记为同一个失败态，超时打点单独记录；保存计划登记的 result 记 save_registered 或 cleanup；档位回路打点含越阈（降档区与恢复区，带 threshold 与 consecutive 字段）与调档三条位置，档位上报失败记 warn；基线测量异常打点对齐代价表事件字段，expected 记静态基线、observed 记窗口均值，result 记 measurement_anomaly。接收端的 block_id 在多分片布局下是分片块 id，形态为「块哈希段#分片下标」，单分片布局即块哈希段；取回指令登记与命中查询的 blocks 记逻辑块数，数据面完成、装配回执、迟到完成丢弃与块失败按分片块逐条打（D323）。connector 侧特有字段：`session` 记会话标识、`action` 记决策或保留动作、`matched` 与 `external_tokens` 记命中块数与外部 token 数、`prefix_depth` 记连续前缀深度、`inflight` 记额度占用、`completed`、`failed` 与 `flipped` 记撤读与改判的块数、`est_finish_ms` 与 `deadline_ms` 记改判估计完成时刻与期限、`rate_bytes_per_ms` 记改判速率读数、`ok` 与 `failed` 记上传收尾的成功与失败块数、`layer_no` 记层序号、`block_count` 记层块数、`assembled_ms` 记层内末段装配完成时刻、`wait_ms` 记层等待时长毫秒、`delta_ms` 记距上层推进时长毫秒、`exit` 记等待出口类型（assembled、failed、deadline）、`wall` 记墙上时钟读数、`gear_blocks` 记档位块数。其余字段含义沿用存储节点节字段表。

装配探测定档打点（D243、D250）：取回组件装配期调五级探测收尾打一条，probe_level 记探测到达的级号（五级全过取 5），mode 记定档三值 gds、compat、unavailable 之一，reason 记停级原因，全过为空；停级打 warn，全过打 info。定档装配期一次定死（R144），运行期不重探不切换，无运行期打点。

层间流水三处打点：层事件聚合打点在取回组件进程的传输调度器内产生，等待回调返回与层号读数更新打点在 worker 进程的引擎回调内产生。等待回调返回打点的 request_id 单请求记请求 id，多请求合并记 none，回调入参不含完整请求对象；层号读数更新的 request_id 恒记 none，层推进为引擎全局事件无请求归属。层号读数随步经 get_kv_connector_stats 通道回流调度进程，回流通道的口径见指标文档取回组件节（D135）。
RDMA 数据通道打点（D185、D184、R118、R119）：RDMA 通道装配打点在装配期通道就绪时打一次，path 固定 rdma，qp_count 记每组 QP 数（rdma_qp_count 配置值），mr_slots 记对接收落点注册的 MR 数（每槽一次），landing 记接收落点档位（hbm 直落显存或 host 主机中转，装配期按拓扑与 ACS 状态判定一次，R119），stripe_threshold_bytes 记条带拆段阈值，result 固定 ready；装配期 verbs 探测或注册失败直接报错退出不回退 TCP（D121），无失败打点。读完成回执与撤读通知调用失败各打一条 warn，blocks 记回执或撤读块数，reason 记异常类型，result 固定 fallback_rkey_overdue，暂存由存储节点按 rkey 超期兜底回收（D184）。段完成按段聚合回块，不产段级打点：块完成复用数据面完成打点（直落显存档落点数据经设备内拷进 KV 块后置已装配，主机中转档 READ 直写共享 pinned 槽，R119）；块失败复用块失败打点，失败原因经 result 字段输出——crc_mismatch 记主机中转档源端 CRC 比对不符（R118）、no_slot 记落点槽缺席、post_failed 记 READ 提交失败、其余取值记段 READ 失败状态，任一段失败整块失败（D185）。QP 组在命中登记时按对端 exchange 地址建立并复用，QP 建立与逐 QP 撤读无独立打点，QP 数经装配打点 qp_count 字段输出（D185）。
直连通道装配与判据打点（D245、D251）：装配期通道就绪打一条 info，mode 记定档三值 gds、compat 之一，slots 记显存中转池槽数，block_bytes 记块字节，pool_bytes 记池容量字节，result 固定 ready；装配期开关关闭、定档 unavailable、性能判据判无收益（D251）、池容量推导不出、设备分配、缓冲注册或校验 kernel 任一失败时打一条 warn，reason 记失败原因，result 固定 fallback_pinned，取回落既有 pinned 通路；判据只在装配期读产物一次，运行期不复评（R148），判据比对无独立打点，判定结果经装配打点 reason 字段输出。

直连读打点（D247、D246）：每块直连读收尾打一条，mode 记定档取值，segment 记段文件名（段文件路径与块字节不落日志，D246 既有规定），crc_result 记读后校验结局，取 ok、short_read、crc_mismatch、open_failed、copy_failed 五值；duration_ms 记该块直连读耗时毫秒。校验不符与短读按块失败，块失败复用块失败打点；校验通过经读后校验回执通知存储节点释放段 pin（D246），回执调用失败复用 RDMA 回执与撤读通知失败打点形态，reason 记异常类型，result 固定 fallback_pin_overdue，段 pin 由存储节点按超期兜底释放（D254）。