(kvferry-agent)： [C] 同一请求内边搬边算的块级流水深做：重叠执行当前只做整请求级，块级流水要动调度器块级状态与输入构造，量级与收益实测后再立项

(kvferry-agent)： [C] KV 写块通路接线（R86 分期欠账）：save_kv_layer 留空、下沉通路两端未接线，recheck 编排内存储每轮清空且无人写块，retrieve 决策无法在正式对照中出现；实现选项为 connector 补写（先验证 kv_consumer 角色是否触发 save 回调）与下沉接线（decision retention 下发加 storage 编排），预估 1-2 周，2026-12-01 取回链路已用预置块手工探针完成端到端验证

(thewor1d877)： [C] 网关在 k8s 清单拉起与滚动升级时的摘除行为，集群部署后做一次副本升级演练

(thewor1d877)： [C] 带宽表补 RDMA 行与 MR 注册时间标定，跨机取回缺双机实测代价

(thewor1d877)： [C] GDS 直连路径实现：先试真实 GDS 不通再降级 cuFile compat 模式，GDS 与 pinned 两条直连口径各自出实测数字

(thewor1d877)： [C] 多进程引擎数据面：meta 计划已跨进程可达，块数据本体仍在调度进程缓冲内 worker 不可达，当前守卫拒绝命中，需按 worker 侧接收缓冲或共享内存下沉数据面