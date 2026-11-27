(thewor1d877)： [C] KVFERRY_STORAGE_ENDPOINT 与 KVFERRY_DECISION_ENDPOINT 已定义未使用，存储与决策服务的就绪判定协议待定

(thewor1d877)： [C] 代价表版本的注入方式待标定模块落地后定，run_meta.json 目前缺省记 unknown

(thewor1d877)： [C] 网关在 k8s 清单拉起与滚动升级时的摘除行为，集群部署后做一次副本升级演练

(thewor1d877)： [C] 带宽表补 RDMA 行与 MR 注册时间标定，4060 单机只有 loopback 口径，跨机取回缺实测代价

(thewor1d877)： [C] 反向干扰子表补 prefill 段量维度，传输拖慢 prefill 的量级要实测后才知道要不要加格

(thewor1d877)： [C] 探针与被动统计的越阈信号接入决策侧热切换与退回重算，联动属决策服务实现

(thewor1d877)： [C] 被动统计的长尾长度档样本积累慢，采样阈值与聚合窗口按真实流量调整

(thewor1d877)： [C] 取回组件落地后 rpc_s 改测真实块读请求，替换 D38 的单块查询占位口径

(thewor1d877)： [C] 下沉触发源替换：当前 Sink 以 pin 变更为触发源，保留决策指定下沉的块后再触发，替换 main.go 的 sinkOnPin 编排

(thewor1d877)： [C] GDS 直连路径实现，4060 先试真实 GDS 不通降级 cuFile compat 模式，GDS 与 pinned 两条直连口径各自出实测数字

(thewor1d877)： [C] 发送端段驱逐复用竞态：Lookup 拿到偏移后段被回收复用，发送前需比对段头块哈希与请求块哈希，不符按失败处理

(thewor1d877)： [C] 发送端写超时：帧头与普通写路径未设写期限，对端不读时发送 goroutine 会永久阻塞，补写期限与慢读测试

(thewor1d877)： [C] 路径选择接入真实装配：storage main 与取回组件装配时调用路径选择，建立通道时记录 path，rdma 空实现尽早报错
(thewor1d877)： [C] 多进程引擎数据面：meta 计划已跨进程可达，块数据本体仍在调度进程缓冲内 worker 不可达，当前守卫拒绝命中，需按 worker 侧接收缓冲或共享内存下沉数据面

(thewor1d877)： [C] copy_to_hbm 异步化：当前同步 copy_，改 pinned 到 HBM 走传输 stream 的异步拷贝并按块等待 event

(thewor1d877)： [C] 调度槽与装配槽接缝：当前按额度加一槽接通，真实装配落地后槽数回到与在飞额度同口径

(thewor1d877)： [C] 限速口径与代价表对齐：限速值与标定表带宽基线的对照口径，当前只有实测偏差 +17% 的记录

(thewor1d877)： [C] vLLM 引擎层部分完成撤读用例：prefix_depth 大于零的撤读在真实引擎下复跑，当前传输层已覆盖、引擎层只测过全失败撤读