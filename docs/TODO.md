
(thewor1d877)： [C] 网关在 k8s 清单拉起与滚动升级时的摘除行为，集群部署后做一次副本升级演练

(thewor1d877)： [C] 带宽表补 RDMA 行与 MR 注册时间标定，跨机取回缺双机实测代价

(thewor1d877)： [C] 反向干扰子表补 prefill 段量维度，传输拖慢 prefill 的量级要实测后才知道要不要加格

(thewor1d877)： [C] 探针与被动统计的越阈信号接入决策侧热切换与退回重算，联动属决策服务实现

(thewor1d877)： [C] 被动统计的长尾长度档样本积累慢，采样阈值与聚合窗口按真实流量调整


(thewor1d877)： [C] GDS 直连路径实现，先试真实 GDS 不通再降级 cuFile compat 模式，GDS 与 pinned 两条直连口径各自出实测数字

(thewor1d877)： [C] 发送端段驱逐复用竞态：Lookup 拿到偏移后段被回收复用，发送前需比对段头块哈希与请求块哈希，不符按失败处理

(thewor1d877)： [C] 发送端写超时：帧头与普通写路径未设写期限，对端不读时发送 goroutine 会永久阻塞，补写期限与慢读测试

(thewor1d877)： [C] 路径选择接入真实装配：storage main 与取回组件装配时调用路径选择，建立通道时记录 path，rdma 空实现尽早报错
(thewor1d877)： [C] 多进程引擎数据面：meta 计划已跨进程可达，块数据本体仍在调度进程缓冲内 worker 不可达，当前守卫拒绝命中，需按 worker 侧接收缓冲或共享内存下沉数据面

(thewor1d877)： [C] copy_to_hbm 异步化：当前同步 copy_，改 pinned 到 HBM 走传输 stream 的异步拷贝并按块等待 event

(thewor1d877)： [C] 调度槽与装配槽接缝：当前按额度加一槽接通，真实装配落地后槽数回到与在飞额度同口径

(thewor1d877)： [C] 限速口径与代价表对齐：限速值与标定表带宽基线的对照口径，当前只有实测偏差 +17% 的记录

(thewor1d877)： [C] vLLM 引擎层部分完成撤读用例：prefix_depth 大于零的撤读在真实引擎下复跑，当前传输层已覆盖、引擎层只测过全失败撤读


(kvferry-agent)： [C] docs/.gitignore 处于删除状态，8.4 plan 不入库依赖它排除，确认删除归属后恢复或重写
(kvferry-agent)： [C] 同一请求内边搬边算的块级流水深做：重叠执行当前只做整请求级，块级流水要动调度器块级状态与输入构造，量级与收益实测后再立项

(kvferry-agent)： [C] 决策侧档位热切换：档位上报落地后决策服务按上报档位即时折扣有效带宽，与既有「探针与被动统计的越阈信号接入决策侧热切换」条目合并落地，联动属决策服务实现

(kvferry-agent)： [C] 升温指令 Python 侧解析无用例：decision.py 的 DecisionWarmup 解析无测试断言，connector tests 补解析用例（9.3 缺口表已登记）

(kvferry-agent)： [C] 升温事件字段定名统一：Go 侧 Event.Bytes 与 bench/record.py 的 restored_bytes 语义同源，统一为 RestoredBytes 或补定名说明（9.3 缺口表已登记）

(kvferry-agent)： [C] 失败请求决策记录口径扩展：装配前置失败（BindingPhase.FAILED）的请求无失败语义标记、completed_ms 为终态时刻而非成功时刻，先扩 D85/D84 契约加取回结果成败字段，契约定案后在 connector 失败路径补回填（9.3 缺口表已登记）
(kvferry-agent)： [C] decision 侧 ReportGear 消息与接收落记录：decision/api/decision.proto 新增 ReportGear、决策服务接收方法落档位记录，connector 侧 gear_reporter.py 的 serialize_report 与 GrpcGearReportTransport 两处预留接线点待 proto 定型后一行接入，待与决策线归属对齐后动（10.2 D99）
(kvferry-agent)： [C] upstream.py 的 get_kv_connector_stats 一行转发：StepStatsHub 已在 conn.py 就绪，upstream.py 处于并行线占用期间未接线，引擎接线项（10.1 decode 步时间挂点节）
(kvferry-agent)： [C] 启动即报一条初始档位的口径裁决：现实现无上报历史不发首条心跳，决策侧首条消息前无档位信息按满额缺省，裁决是否启动即报（10.2 D99）
(kvferry-agent)： [C] D100 速率窗口 1000ms 是否补 config 键：现为 flip.py 模块常量 _RATE_WINDOW_MS，标定产出窗口值后再定契约（10.2 D100）
(kvferry-agent)： [C] D96 满额基准口径裁决：配置 inflight_blocks_cap 覆盖标定注入时谁是满额，D96 文字与配置覆盖场景有张力，现实现取构造期生效值（10.2 D96）
(kvferry-agent)： [C] D97 阈值键 float 口径写进 10.2 契约：代码以 float 落（5.0/2.0），契约文字写整数形式未定类型（10.2 D97）
(kvferry-agent)： [C] bench 两表四列同步 4.x 文档：overlap.jsonl 与 steps.jsonl 两表及 SUMMARY_COLUMNS 四列（占比两列、分口径 TTFT 两列）已落地，4.x 零提及（10.2 D101、D102）
