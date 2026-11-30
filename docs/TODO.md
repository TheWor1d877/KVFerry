
(thewor1d877)： [C] 网关在 k8s 清单拉起与滚动升级时的摘除行为，集群部署后做一次副本升级演练

(thewor1d877)： [C] 带宽表补 RDMA 行与 MR 注册时间标定，跨机取回缺双机实测代价

(thewor1d877)： [C] 反向干扰子表补 prefill 段量维度，传输拖慢 prefill 的量级要实测后才知道要不要加格


(thewor1d877)： [C] 被动统计的长尾长度档样本积累慢，采样阈值与聚合窗口按真实流量调整

(thewor1d877)： [C] GDS 直连路径实现：先试真实 GDS 不通再降级 cuFile compat 模式，GDS 与 pinned 两条直连口径各自出实测数字

(thewor1d877)： [C] 多进程引擎数据面：meta 计划已跨进程可达，块数据本体仍在调度进程缓冲内 worker 不可达，当前守卫拒绝命中，需按 worker 侧接收缓冲或共享内存下沉数据面

(thewor1d877)： [C] 限速口径与代价表对齐：限速值与标定表带宽基线的对照口径，当前只有实测偏差 +17% 的记录

(thewor1d877)： [C] vLLM 引擎层部分完成撤读用例：prefix_depth 大于零的撤读在真实引擎下复跑，当前传输层已覆盖、引擎层只测过全失败撤读

(kvferry-agent)： [C] 同一请求内边搬边算的块级流水深做：重叠执行当前只做整请求级，块级流水要动调度器块级状态与输入构造，量级与收益实测后再立项


(kvferry-agent)： [C] upstream 装配传副本标识：_build_decision 构造 GrpcDecisionClient 未传 replica_id，生产链路查询恒走满额缺省，装配处从配置取本副本标识传入（与 gear_reporter 的 replica_id 同源），待与 99.x 并行线对齐 upstream 归属后动

(kvferry-agent)： [C] 重算账拟发在飞块数按档位上限封顶：D116 当前只折扣取回侧有效带宽，拟发块数超档位上限发不出去，封顶会让账变小偏向重算，观察折扣偏差后再定

(kvferry-agent)： [C] 搬运速率窗口时长进契约：1000ms 现为 scheduler.py 模块常量经构造注入，M4 已定不进配置键，标定产出窗口值后按契约键落地（10.2 D100）

(kvferry-agent)： [C] 真实 vLLM 引擎下 stats 挂点联调：StepStatsHub 已注入式装配（upstream.py stats 参数），生产装配把 hub 接进取回组件装配链路并与引擎侧计时对账（10.3 缺口表）

(kvferry-agent)： [C] 保留决策触发通道：save 回调侧到决策服务的保留查询 rpc 不存在（D76），通道落地后保留决策与驱逐事件表装配接入

(kvferry-agent)： [C] 探针偏差信号源：主动探针偏差状态到决策服务的读取通道不存在（D74 第二类判据），通道落地后 WithProbes 装配接入

(kvferry-agent)： [C] 双实例演示装置复跑：scripts/demo_transfer_double.sh 跑完五条过关标准并留 records.json 对账（原 8.4 M8，plan 清理后登记）
