# 服务端启动与存储块操作

KVFerry 服务端无客户端 CLI。三个服务端组件读一份 YAML 配置或一组环境变量，部署清单在 `deploy/`。本文覆盖服务端启动参数、存储块操作命令与实验夹具做法：服务端启动按组件列 flag 与配置键；存储块操作经 `kvferry-storagectl` 与管理面完成，覆盖导出、导入、复制、删除、强制下沉、分层定位与环参数；实验夹具按序号到三段键建块、按 mask 删块、按需 sink、再用 where 确认。

| 组件 | 二进制 | 默认监听 | 部署形态 | 配置载体 |
|---|---|---|---|---|
| 存储节点 | `kvferry-storage` | gRPC `:9100`，数据通道 `:9101`，管理面 `127.0.0.1:9102`（始终鉴权） | DaemonSet，本地与远端两个工作负载 | 集群段 storage-files 的 `config.yaml`（`--config`）与 `spec.json`（`--spec-file`）；集群段 nodes 的 `--set` |
| 决策服务 | `kvferry-decision` | gRPC `:9200`，管理端点 `:9201` | Deployment，全局单副本 | 集群段 decision 的 `envFrom`；集群段 nodes 的 `-nodes` 与 `-sink-addr` |
| 网关 | `gateway` | HTTP `:9000` | 按拓扑部署 | 集群段 gateway 的 `config.yaml`（`--config`）；集群段 nodes 的 `--set upstreams` |

退出码三组件一致：flag 解析失败退 2，配置缺失或非法、启动与运行错误退 1。

修改配置后按段重启读取方：修改 nodes 段重启 decision、storage 两个工作负载与 gateway；修改 storage 或 storage-files 段重启 storage 两个工作负载与引擎副本；修改 decision 段重启 decision；修改 gateway 段重启 gateway。代价表库目录的表版本文件运行期重读生效，重读成功后决策按新表计算。

## kvferry-storage

```
kvferry-storage --config PATH --spec-file PATH [--set key=value]... [--admin-listen ADDR] [--metrics-listen ADDR]
```

| flag | 默认值 | 说明 |
|---|---|---|
| `--config` | 无，必填 | YAML 配置文件路径，缺失打印 `--config is required` 退 1 |
| `--spec-file` | 无，必填 | 引擎 KVCacheSpec JSON 文件路径 |
| `--set` | 空，不覆盖 | 单键覆盖，形如 `key=value`，键名与 YAML 键一致，可重复；按出现顺序叠加在配置文件之后，同键后者胜；未知键与类型不合法拒绝启动（退 1）并列出全部可用键；`auth_tokens`、`auth_tokens_file` 与 `remote_token` 不在覆盖范围 |
| `--admin-listen` | `127.0.0.1:9102` | 管理端点监听地址，挂块列表、字节读写、强制下沉、环参数、统计与复位；主机部分必须是回环地址，空串不启用（D316） |
| `--metrics-listen` | 空，不启用 | 指标端点监听地址，独立 HTTP 监听挂 /metrics，Prometheus 文本格式（D154） |

必填配置键五个：`node_id`、`decision_endpoint`、`data_dir`、`capacity_bytes`、`engine_endpoint`，缺一个或多个时一次性列出全部缺失键名。`capacity_bytes` 必须大于 0。`role` 必填，缺失或取值非法在角色校验处报错，取 `local` 或 `remote`，两种角色的专属键与禁止键：

| 角色 | 专属键 | 禁止键 |
|---|---|---|
| `local` | `remote_entry`，1 到 2 项 | `members`、`replication_factor`、`min_ack` |
| `remote` | `members`（含本机、无重复）、`replication_factor`、`min_ack` | `remote_entry` |

远端角色按 `members` 人数约束：`1 <= replication_factor <= len(members)`，`1 <= min_ack <= replication_factor`。违规项在启动时一次性列出。

### spec-file

KVCacheSpec 描述引擎侧 KV 形态，四个字段：

| 字段 | 说明 |
|---|---|
| `block_bytes` | 块字节数 |
| `kv_precision` | KV 精度，如 `fp16` |
| `bytes_per_token` | 每 token 字节数 |
| `alignment_pad` | 对齐修正字节 |

升级后 Pod 重挂同一 `data_dir`：文件头记录的口径与 spec 一致时段区与位图原样保留，不一致时清空数据大文件按新口径重建，重建后触发一次全量清单重报。换引擎口径前先确认数据可弃。

### 常用配置键

| 键 | 默认值 | 说明 |
|---|---|---|
| `role` | 无，必填 | `local` 或 `remote` |
| `remote_entry` | 空 | 本地角色的远端入口地址列表，1 到 2 项 |
| `members` | 空 | 远端角色的环成员地址，含本机 |
| `replication_factor` | `1` | 远端放置目标数，1 到成员数 |
| `min_ack` | `1` | 入口写判定成功的最少确认数，1 到 `replication_factor` |
| `listen` | `:9100` | gRPC 监听地址，健康检查（grpc.health.v1）同端口 |
| `transfer_listen` | gRPC 端口加一 | 数据通道监听地址，未配置时按 `listen` 同主机、端口加一推导 |
| `transfer_path` | `tcp` | 数据通道路径，取 `tcp` 或 `rdma`；`rdma` 的设备与挂载前提见 `docs/RELEASE.md` 的「前提条件」，设备名、端口号与 GID 索引由 `rdma_device`、`rdma_port_num`、`rdma_gid_index` 指定 |
| `rate_limit_mbps` | `0` | 数据通道令牌桶限速，兆比特每秒；`0` 关闭，负值拒绝启动 |
| `read_cache_bytes` | 64 GiB | DRAM 读缓存字节上限 |
| `nvme_watermark_pct` | `90` | NVMe 占用水位百分比 |
| `auth_required` | `true` | 数据通道与 gRPC 是否校验 token；管理面始终校验（D316） |
| `auth_tokens` | 空 | 静态 token 内联列表，gRPC、管理面与数据通道共用 |
| `auth_tokens_file` | 空 | token 列表 YAML 文件，白名单非空时配置装载通过 |
| `remote_token` | 空 | 入口与远端节点互调携带的 Bearer token，须在白名单内 |
| `remote_token_file` | 空 | `remote_token` 的文件路径，与内联值二选一 |

`transfer_path` 取 `rdma` 时，容器需挂载 `/dev/infiniband` 并带 `IPC_LOCK` 能力，设备名、端口号与 GID 索引由 `rdma_device`、`rdma_port_num`、`rdma_gid_index` 指定；设备与镜像前提见 `docs/RELEASE.md` 的「前提条件」。装配期探测不到设备时进程退出并记日志，不回退 TCP。

`decision_endpoint` 填决策服务 Service 地址，部署清单默认 `kvferry-decision.kvferry.svc.cluster.local:9200`。`node_id` 在两角色模板里是占位符，Pod 渲染时由 initContainer 替换为调度节点名，取值落在决策服务 `-nodes` 名单内。`data_dir` 部署在 NVMe 挂载点内，清单用 hostPath 挂进 Pod。`remote_entry` 填远端存储入口地址，按顺序尝试；`members`、`replication_factor`、`min_ack` 只属于远端角色。

### 进阶配置键

以下键有可用默认值，一般不动；语义与取舍见 docs/7.x（块存储）与 docs/8.x（传输引擎）设计文档。

| 键 | 默认值 |
|---|---|
| `heartbeat_interval_s` | `30` |
| `save_rate_ratio` | `0` |
| `pin_quota_bytes` | `0` |
| `pin_ttl_s` | `86400` |
| `manifest_shard_blocks` | `4096` |
| `rpc_max_message_mb` | `10` |
| `audit_interval_s` | `3600` |
| `audit_sample_pct` | `1` |
| `audit_max_mbps` | `128` |

`save_rate_ratio` 取值 [0, 1]；`rate_limit_mbps` 负值拒绝启动，其余键按缺省口径运行。

### 配置查询

`GET /admin/config` 与块操作共用 `--admin-listen` 的 HTTP 服务，清单里该端口为 `127.0.0.1:9102`。进程启动时按 `--set`、`--config` 与 `--spec-file` 的取值算出每个键的生效值与来源，请求到达时直接返回。

管理面始终校验 `Authorization: Bearer`，token 取自 `auth_tokens` 或 `auth_tokens_file` 指向的白名单，与 `auth_required` 无关（D316）。`auth_required` 只控制 gRPC 与数据通道是否校验 token。

响应是一个 `entries` 数组，每条含 `key`、`value`、`layer`、`source` 四个字段。键按 YAML 键名的字母顺序排列，spec 四项以 `spec.block_bytes`、`spec.kv_precision`、`spec.bytes_per_token`、`spec.alignment_pad` 追加在末尾。

| `layer` | 含义 | `source` |
|---|---|---|
| `L0` | 代码缺省 | `代码缺省` |
| `L2` | `--config` 或 `--spec-file` 指向的文件 | 文件路径 |
| `L3` | `--set` 覆盖 | `--set` |

配置键来自文件与 `--set`，端点的 `layer` 取 `L0`、`L2`、`L3` 三种。

`remote_token` 非空时输出 `***`；`auth_tokens` 输出与 token 数等长、每项为 `***` 的列表，token 原文不落输出，`source` 内联写值时为配置文件路径，仅经 token 文件配置时为 `auth_tokens_file` 的路径。响应摘录：

```json
{"entries":[{"key":"capacity_bytes","value":107374182400,"layer":"L2","source":"/etc/kvferry/config.yaml"},{"key":"remote_entry","value":["kvferry-dev-control-plane:9100","kvferry-dev-worker2:9100"],"layer":"L3","source":"--set"},{"key":"remote_token","value":"","layer":"L2","source":"/etc/kvferry/config.yaml"},{"key":"spec.block_bytes","value":7340032,"layer":"L2","source":"/etc/kvferry/spec.json"}]}
```

## 存储块操作命令

管理面复用 `--admin-listen` 的 HTTP 服务，始终校验 `Authorization: Bearer`，token 须在 `auth_tokens` 或 `auth_tokens_file` 白名单内（D316）。管理面只绑 Pod 回环，集群外操作先转发到本地端口：

```bash
kubectl -n kvferry port-forward pod/<storage-pod> 19102:9102
kvferry-storagectl stats --addr 127.0.0.1:19102 --token "$STORAGE_TOKEN"
```

远端角色同样开放管理面，块操作对两种角色都可用。

块标识一律用三段键规范形态 `layout-pp.dcp.tp-hash`：`layout` 为 16 位小写十六进制布局指纹，三个分片号为十进制无前置零，`hash` 为 64 位小写十六进制块哈希。路径段与查询参数都只认这个形态，缺段、大写或长度不符回 400，不做归一化也不回退裸哈希（D312）。

| 接口 | 作用 |
|---|---|
| `GET /admin/blocks` | 列出块，逐项回 block_key、layout_id、三个分片号、段序号与块字节；支持 layout_id、pp_rank、dcp_rank、tp_rank、prefix、after、limit 过滤 |
| `GET /admin/blocks/{block_key}/bytes` | 导出原始块字节，不存在回 404，键不成三段回 400 |
| `PUT /admin/blocks/{block_key}` | 按调用方给出的三段键写入原始块字节 |
| `DELETE /admin/blocks/{block_key}` | 删除单个块并清读缓存，重复删除回 deleted=false |
| `POST /admin/sink?block_key=` | 强制走本地到入口的下沉路径，远端角色回 409；202 表示请求已受理，完成结果看 `where` 与存储日志 |
| `GET /admin/ring` | 返回 role、members、replication_factor、min_ack、remote_entry_count |
| `GET /admin/stats` | 容量、水位、块数、进程内计数、驱逐分桶与迁移统计 |
| `GET /admin/verify?block_key=` | 逐块校验，status 取 ok、crc_mismatch、missing |
| `GET /admin/config` | 配置键的生效值与来源，返回 `{"entries":[{"key","value","layer","source"}...]}` |
| `POST /admin/reset` | 清回空态，实验装置复位用 |

段头按版本 2 落布局指纹与三个分片号，版本 1 的段文件按 `ErrBadVersion` 拒绝读取。键空间升级后旧块不可读，升级前须清空各存储节点的 `data_dir` 与 pin 清单，不做迁移也不保留双读。

命令行 `kvferry-storagectl` 覆盖同一组操作，块参数一律填三段键规范形态：

| 命令 | 用法 |
|---|---|
| `list` | `--addr <地址> [--layout-id <布局>] [--pp-rank <号>] [--dcp-rank <号>] [--tp-rank <号>] [--prefix <前缀>] [--after <游标>] [--limit <条数>]` |
| `get` | `--addr <地址> --hash <三段键> --out <文件>` |
| `put` | `--addr <地址> --hash <三段键> --file <文件>` |
| `copy` | `--from <源地址> --to <目标地址> --hash <三段键>` |
| `delete` | `--addr <地址> (--hash <三段键> ... \| --block <三段键> ... \| --hash-file <文件> \| <三段键> ...)` |
| `sink` | `--addr <地址> --hash <三段键> [--hash <三段键> ...]` |
| `where` | `--hash <三段键> --addr <地址> [--addr <地址> ...]` |
| `stats` | `--addr <地址>` |
| `verify` | `--addr <地址> --block <三段键>` |
| `ring` | `--addr <地址>` |

公共参数 `--token` 附 Bearer 令牌，`--ca` 用 HTTPS 并校验服务端证书。成功退出 0，远端或 HTTP 错误退出 1，参数错误退出 2。

### 实验夹具做法

1. 用真实请求按块边界递增建块，实验脚本维护序号到三段键的映射表。
2. 按 mask 删块：脚本按 mask 取需置零的序号集合，查表得到三段键，逐个执行 `delete`。
3. 对需要位于远端的块执行 `sink`，仅本地角色可执行；远端角色返回 409。
4. 用 `where` 对本地与全部远端地址逐个查询，确认块所在层与节点。
5. 跑请求，比对命中位图与段日志。

存储不引入序号概念，序号到三段键的映射只存在实验脚本里。

## kvferry-decision

```
kvferry-decision [-listen ADDR] [-nodes LIST] [-decision_rpc_timeout_ms N] [-admin-listen ADDR] [-admin-token TOKEN] [-rpc-token TOKEN] [-storage-token TOKEN]
```

| flag | 默认值 | 说明 |
|---|---|---|
| `-listen` | `:9200` | gRPC 监听地址，健康检查同端口 |
| `-nodes` | 空 | 全部存储节点编号名单，逗号分隔，作为重启后重建窗口的登记节点集合；须与各机 ConfigMap 的 `node_id` 一致 |
| `-sink-addr` | 空 | 下沉触发地址，只填本地存储地址；留空不触发下沉 |
| `-decision_rpc_timeout_ms` | `100` | 决策查询处理时限毫秒数，负值退 2 |
| `-admin-listen` | 空，不启用 | HTTP 管理端点监听地址，挂 /healthz 与 /metrics（D87、D161、D317），同开关，空为都不暴露 |
| `-admin-token` | 空 | 管理端点 Bearer token，空则读 `KVFERRY_DECISION_ADMIN_TOKEN`；配置 `-admin-listen` 时必填，空则启动报错（D315） |
| `-rpc-token` | 空 | 决策 gRPC Bearer token，空则读 `KVFERRY_DECISION_RPC_TOKEN`；始终必填（D315） |
| `-storage-token` | 空 | 发往存储的 Bearer token，空则读 `KVFERRY_DECISION_STORAGE_TOKEN`；配置 `-sink-addr` 时必填（D315） |

### 环境变量

数据路径四个，缺失或非法时打印键名退 1：

| 键 | 说明 |
|---|---|
| `KVFERRY_DECISION_RECORD_PATH` | 决策记录落盘路径 |
| `KVFERRY_DECISION_FORM_BLOCK_BYTES` | 形态块字节，正整数 |
| `KVFERRY_DECISION_FORM_BYTES_PER_TOKEN` | 每 token 字节数，正整数 |
| `KVFERRY_COST_TABLE_ROOT` | 代价表库根目录，装载失败退 1，缺表决策无法仲裁 |

常用键：

| 键 | 默认值 | 说明 |
|---|---|---|
| `KVFERRY_DECISION_WARMUP_ENABLED` | `true` | 取 `false` 整组关闭升温 |
| `KVFERRY_DECISION_WARMUP_BANDWIDTH_MBPS` | 未设置 | 显式升温带宽上限；未设置按路径上限的 10% 折算 |
| `KVFERRY_DECISION_PATH_LIMIT_MBPS` | 未设置 | 当前路径上限 Mbps，折算基准；不可得时不升温 |
| `KVFERRY_DECISION_WARMUP_BLOCK_BYTES` | 未设置 | 升温单块字节，非正时整批字节为零不升温 |
| `KVFERRY_DECISION_FALLBACK_EVENT_PATH` | 空 | 退回事件表落盘路径，不设置时事件只打日志 |
| `KVFERRY_DECISION_RETENTION_EVENT_PATH` | 空 | 驱逐事件表落盘路径，不设置时事件只打点 |
| `KVFERRY_DECISION_PASSIVE_ENABLED` | 未设置 | 取 `1` 或 `true` 开启被动样本登记，决策查询完成按会话登记间隔样本（D167） |
| `KVFERRY_DECISION_RPC_TOKEN` | 未设置 | 决策 gRPC Bearer token，`-rpc-token` 未给时生效；始终必填（D315） |
| `KVFERRY_DECISION_ADMIN_TOKEN` | 未设置 | 管理端点 Bearer token，`-admin-token` 未给时生效；配置 `-admin-listen` 时必填（D315） |
| `KVFERRY_DECISION_STORAGE_TOKEN` | 未设置 | 发往存储的 Bearer token，`-storage-token` 未给时生效；配置 `-sink-addr` 时必填（D315） |
| `KVFERRY_DECISION_REQUIRED_PATHS` | 空 | 启动期覆盖自检的必需 T1 路径行，逗号分隔；空表示只校验 T2/T3/T4（D92） |
| `KVFERRY_DECISION_STRICT_COST_TABLE` | 未设置 | 取 `1` 时覆盖自检有缺口即退 1；未设置时缺口只打 WARN 后照常启动（D92） |

健康判据：进程装配与 gRPC 监听完成即就绪（D87、D317），`/healthz` 与 grpc.health.v1 共用同一判据；索引重建窗口开着或存在失联节点时仍就绪，窗口内命中查询按未命中返回，失联节点摘出调度池。失联判死时长与滞回周期固定在决策进程内，均为 30 秒，没有配置键。

### 进阶键

代价表九键与形态补充键有可用默认值，语义见 docs/6.x（代价表）与 docs/9.x（决策服务）设计文档。

| 键 | 默认值 |
|---|---|
| `KVFERRY_COST_TABLE_VERSION` | 未设置按 `unknown` |
| `KVFERRY_PROBE_INTERVAL_S` | `30` |
| `KVFERRY_PROBE_BLOCK_MIB` | `64` |
| `KVFERRY_DRIFT_THRESHOLD_PCT` | `20` |
| `KVFERRY_DRIFT_TRIGGER_CONSECUTIVE` | `3` |
| `KVFERRY_DRIFT_SAMPLE_MIN` | `100` |
| `KVFERRY_DRIFT_WINDOW_MIN_S` | `60` |
| `KVFERRY_DRIFT_WINDOW_MAX_S` | `1800` |
| `KVFERRY_OVERHEAD_ANOMALY_CONSECUTIVE` | `3` |
| `KVFERRY_OVERHEAD_ANOMALY_RATIO` | `5` |
| `KVFERRY_DECISION_FORM_CHUNKED` | 不支持 |
| `KVFERRY_DECISION_FORM_KV_PRECISION` | 空 |
| `KVFERRY_DECISION_FORM_MIGRATION_UNIT_BYTES` | 空 |
| `KVFERRY_DECISION_FORM_ALIGNMENT_PAD` | 空 |
| `KVFERRY_OVERHEAD_FLOOR_MS` | `2.0` |

九键已设值必须为正数，否则启动报错；`FORM_CHUNKED` 取 `1` 或 `true` 为支持。

### 配置查询

`GET /admin/config` 挂在 `-admin-listen` 的 HTTP 服务，清单里该端口为 `:9201`，与 `/healthz`、`/metrics` 同一 mux。`-admin-token` 非空时用它，未给时读 `KVFERRY_DECISION_ADMIN_TOKEN`；配置 `-admin-listen` 时 token 必填，空则启动报错（D315）。`/healthz` 始终放行，其余管理端点校验 `Authorization: Bearer`，失败回 401 与 `{"error":"unauthenticated"}`。

响应是一个 `entries` 数组，每条含 `key`、`value`、`layer`、`source` 四个字段。条目顺序为十个 flag 键（`listen`、`admin-listen`、`admin-token`、`rpc-token`、`storage-token`、`nodes`、`sink-addr`、`decision_rpc_timeout_ms`、`grpc_keepalive_time_s`、`grpc_keepalive_timeout_s`），随后是 flag 未传而环境变量有值的三个 token 键（`KVFERRY_DECISION_ADMIN_TOKEN`、`KVFERRY_DECISION_RPC_TOKEN`、`KVFERRY_DECISION_STORAGE_TOKEN`），之后是 34 个环境变量键。

| `layer` | 含义 | `source` |
|---|---|---|
| `L0` | 未配置，取代码缺省 | `代码缺省` |
| `L1` | flag 显式传值 | `命令行 flag` |
| `L3` | 环境变量有值 | 环境变量键名 |

集群段 decision 的值以环境变量进入容器，在本端点里记为 `L3`，来源是键名；`layer` 记的是值进入进程的入口，段落归属见配置分层一节。

`-admin-token`、`-rpc-token`、`-storage-token` 与对应环境变量的值输出 `***`，空值输出空串。响应摘录：

```json
{"entries":[{"key":"listen","value":":9200","layer":"L1","source":"命令行 flag"},{"key":"admin-token","value":"","layer":"L0","source":"代码缺省"},{"key":"rpc-token","value":"","layer":"L0","source":"代码缺省"},{"key":"nodes","value":"kvferry-dev-control-plane,kvferry-dev-worker,kvferry-dev-worker2","layer":"L1","source":"命令行 flag"},{"key":"KVFERRY_DECISION_ADMIN_TOKEN","value":"***","layer":"L3","source":"KVFERRY_DECISION_ADMIN_TOKEN"},{"key":"KVFERRY_DECISION_RPC_TOKEN","value":"***","layer":"L3","source":"KVFERRY_DECISION_RPC_TOKEN"},{"key":"KVFERRY_DECISION_FORM_BLOCK_BYTES","value":"7340032","layer":"L3","source":"KVFERRY_DECISION_FORM_BLOCK_BYTES"}]}
```

### 单副本滚动发布与重连

决策 Deployment 单副本发布用 `RollingUpdate` 策略，`maxUnavailable=0`、`maxSurge=1`，不设 PDB，不用 `Recreate`（D317、R173；清单见 `deploy/decision-deployment.yaml`，base、`deploy/overlays` 与 `deploy/pd` 渲染继承同一策略）。容器 readinessProbe 指向管理端口 `:9201` 的 HTTP `/healthz`（D87、D203、D317），探针通过后 Pod 进入 Ready。

1. 新副本拉起并完成装配与 gRPC 监听后 `/healthz` 返回 200 `serving`、grpc.health.v1 Check/Watch 报 SERVING；索引重建窗口开着、存储节点尚未重连不影响就绪（D87、D317）。
2. 旧副本终止会断开存储节点到决策的事件流；存储节点写 offline 事件并按退避自动重连，从决策确认 seq 后续传，首次补传完成前心跳跳过清单上报，补传完成后心跳上报并触发新副本重建窗口下的全量清单重报，窗口在名单节点重报收齐后关闭（D47、D49、D318）。窗口未关闭期间的命中查询按未命中返回、请求走重算，不报错。
3. 存储节点无需重启；发布完成后用 `kubectl -n kvferry rollout status deployment/kvferry-decision --timeout=600s` 确认旧副本退出、新副本 Ready，再用管理端点 `/healthz` 确认进程处于 serving。`/healthz` 只表示进程可服务，不代表索引重建完成；重建进度看决策日志重建完成打点或 `/admin/index`（D280）。

## gateway

```
gateway --config PATH [--set key=value]...
```

`--config` 必填，缺失退 1。`--set` 可重复，按 `key=value` 覆盖单项配置，键名与 YAML 键一致，未知键报错退 1；显式 `--set` 优先于配置文件。

| 键 | 默认值 | 说明 |
|---|---|---|
| `upstreams` | 无，必填 | 上游存储节点地址列表，空列表拒绝启动 |
| `listen` | `:9000` | HTTP 监听地址 |
| `probe.interval` | `1s` | 上游探活周期 |
| `probe.threshold` | `3` | 连续失败判死次数，须大于 0 |
| `probe.timeout` | `1s` | 单次探活超时 |
| `probe.path` | `/health` | 探活请求路径 |
| `auth.token_file` | 无，必填 | 入口 Bearer token 文件路径，由 Secret 挂载；文件缺失或为空拒绝启动（D314） |
| `engine.api_key_file` | 无，必填 | 上游引擎 API key 文件路径，由 Secret 挂载；文件缺失或为空拒绝启动（D314） |

`upstreams` 在 YAML 里是列表，用 `--set` 覆盖时写逗号分隔串：`--set upstreams=10.0.0.1:9100,10.0.0.2:9100`。两个 Secret 文件键都必填，启动时读取并去空白；文件缺失或内容为空即退出（D314）。

### 配置查询

`GET /admin/config` 与 `/health`、`/metrics`、`/drill-events` 共用 `listen` 的 HTTP 服务，清单里该端口为 `:9000`。`/health` 与 `/metrics` 豁免鉴权，`/admin/config`、`/drill-events` 与代理入口要求 `Authorization: Bearer <token>`（D314）。

响应是一个 `entries` 数组，每条含 `key`、`value`、`layer`、`source` 四个字段。条目固定九条，键序为 `listen`、`upstreams`、`probe.interval`、`probe.threshold`、`probe.timeout`、`probe.path`、`drill.events_path`、`auth.token_file`、`engine.api_key_file`；`upstreams` 的 `value` 是数组，`probe.threshold` 是整数，其余是字符串。两个文件键输出路径，不输出 token 值。

| `layer` | 含义 | `source` |
|---|---|---|
| `L0` | 两处都未写，取代码缺省 | `代码缺省` |
| `L2` | 配置文件写值 | `--config` 指向的路径 |
| `L3` | `--set` 覆盖 | `--set` |

键值来自配置文件与 `--set`，端点的 `layer` 取 `L0`、`L2`、`L3` 三种。两个 Secret 文件键只输出挂载路径，token 原文不落端点输出。响应摘录：

```json
{"entries":[{"key":"listen","value":":9000","layer":"L2","source":"/etc/kvferry/config.yaml"},{"key":"upstreams","value":["kvferry-replica-0.kvferry-replica.kvferry.svc.cluster.local:8000"],"layer":"L3","source":"--set"},{"key":"probe.interval","value":"1s","layer":"L0","source":"代码缺省"},{"key":"drill.events_path","value":"/var/lib/kvferry/drill-events.jsonl","layer":"L2","source":"/etc/kvferry/config.yaml"}]}
```

## N-1 演练

演练在安装清单已就位的集群执行，作为发布验收项，不进 CI。两类演练各删除一个 Pod，命令里的 `<...>` 按实际 Pod 名替换。

### gateway 单 Pod 失效

前提：`kvferry-gateway` Deployment 两副本，PDB `minAvailable: 1`。

1. 记录起始状态：

```bash
kubectl -n kvferry get pods -l app=kvferry-gateway -o wide
kubectl -n kvferry get endpoints kvferry-gateway
```

2. 另开终端把网关 Service 转发到本地 `:9000`（已有转发则跳过；转发进程因所连 Pod 被删而退出时，重新执行同一命令）；再另开终端取入口 token 并持续请求代理入口，记录每次的状态码：

```bash
kubectl -n kvferry port-forward svc/kvferry-gateway 9000:9000
```

```bash
GATEWAY_TOKEN="$(kubectl -n kvferry get secret kvferry-gateway-auth -o jsonpath='{.data.token}' | base64 -d)"
while true; do
  curl -s -o /dev/null -w '%{http_code}\n' \
    -H "Authorization: Bearer $GATEWAY_TOKEN" \
    -H "X-Request-Id: drill-gateway-$RANDOM" \
    http://127.0.0.1:9000/v1/models
  sleep 0.2
done
```

3. 删除一个 gateway Pod：

```bash
kubectl -n kvferry delete pod <gateway-pod>
```

4. 等待重建并核对：

```bash
kubectl -n kvferry rollout status deployment/kvferry-gateway --timeout=300s
kubectl -n kvferry get pods -l app=kvferry-gateway -o wide
kubectl -n kvferry get endpoints kvferry-gateway
```

预期：新 Pod 在 300 秒内 Ready，Deployment 回到 2/2；Service 端点集合始终至少有一个地址；请求循环的 200 占比不下降，只有落在被删 Pod 上、尚未完成的请求可能在删除瞬间收到一次连接错误，下一次请求由存活副本返回 200。

判据：任一时刻至少一个 gateway Pod Ready，`get endpoints` 的 ready 地址数不为 0；请求循环无连续失败，恢复后全部返回 200。

回退：新 Pod 超时未 Ready 时先看 `kubectl -n kvferry describe pod <new-pod>` 与容器日志；仍不 Ready 执行 `kubectl -n kvferry rollout restart deployment/kvferry-gateway`；多副本清单本身导致入口不可用时执行 `kubectl -n kvferry rollout undo deployment/kvferry-gateway` 回到上一修订。

### storage 单节点失效

前提：至少两个远端存储节点，`replication_factor` 大于 1。演练删除一个远端存储 Pod，验证单节点失效只影响该节点的分片。

1. 记录目标 Pod、所在节点与决策侧该节点的索引条数：

```bash
kubectl -n kvferry get pods -l app=kvferry-storage-remote -o wide
kubectl -n kvferry port-forward deployment/kvferry-decision 9201:9201
```

另开终端取节点名、管理 token 并查询索引：

```bash
NODE="$(kubectl -n kvferry get pod <storage-pod> -o jsonpath='{.spec.nodeName}')"
DECISION_TOKEN="$(kubectl -n kvferry get secret kvferry-decision-rpc -o jsonpath='{.data.admin-token}' | base64 -d)"
curl -s -H "Authorization: Bearer $DECISION_TOKEN" "http://127.0.0.1:9201/admin/index?node=$NODE"
curl -s -H "Authorization: Bearer $DECISION_TOKEN" http://127.0.0.1:9201/metrics | grep 'kferry_decision_query_total'
```

记录响应里的 `count` 与 `action="recompute"` 的计数，请求循环沿用 gateway 节的写法。

2. 删除该 storage Pod：

```bash
kubectl -n kvferry delete pod <storage-pod>
```

3. 在查询终端等待重建并核对：

```bash
kubectl -n kvferry rollout status daemonset/kvferry-storage-remote --timeout=300s
kubectl -n kvferry get pods -l app=kvferry-storage-remote -o wide
curl -s -H "Authorization: Bearer $DECISION_TOKEN" "http://127.0.0.1:9201/admin/index?node=$NODE"
curl -s -H "Authorization: Bearer $DECISION_TOKEN" http://127.0.0.1:9201/metrics | grep 'kferry_decision_query_total'
```

预期：重启窗口内，该节点上的块不可读，需要这些块的请求按取回失败转为重算，决策查询计数里 `action="recompute"` 增长；窗口超过 30 秒时，决策按固定 30 秒判死把该节点摘出调度池，命中查询跳过该节点的块。其他存储节点的分片不受影响；Pod 重启后重报清单，`/admin/index` 对该节点重新返回登记块。重建期间客户端请求全部返回 200，只有命中率短暂下降。

判据：请求循环无 5xx；除目标节点外其余 storage Pod 保持 Ready；目标节点的 `/admin/index` 的 `count` 恢复到杀前值或更大；`action="recompute"` 的计数在窗口内增长；恢复后再次请求受影响前缀，命中率回升。

回退：Pod 超时未 Ready 时看 `kubectl -n kvferry describe pod <new-pod>` 与容器日志，执行 `kubectl -n kvferry rollout restart daemonset/kvferry-storage-remote`。数据目录在宿主机上保留，不删除、不清空；节点持续不可用时保留现场并记录失败，不执行破坏数据的操作。

### 引擎 N-1 的适用前提

引擎 N-1 演练要求至少两个引擎副本、至少两个本地 storage 节点。当前部署为 1 个引擎副本、1 个本地 storage 节点，前提不满足，不写演练步骤。补齐副本与本地存储节点后，按 gateway 与 storage 两节的口径另立演练。

## 接入自己的模型

模型接入的口径数字由 `scripts/gen_model_spec.py` 统一推算，三处取值同源：存储节点 spec-file 的四个字段、决策服务的 FORM 两键、引擎容器的写块通路五键。存储节点与引擎两侧口径不一致时 PutBlock 校验拒收（D44），写块失败；决策 FORM 与两侧不一致时决策算术失真。

生成器从模型 `config.json` 的结构字段推算口径：bytes_per_token = num_key_value_heads × head_dim × 精度字节数 × 2（K 与 V 各一份）× num_hidden_layers，block_bytes = bytes_per_token × block_tokens。输入给模型名（在 `~/models` 与 modelscope、huggingface 缓存根按名发现）、config.json 路径或模型目录路径均可；模型 config 不可得时用 `--layers/--kv-heads/--head-dim` 手工参数，无网络也能跑：

```bash
python3 scripts/gen_model_spec.py Qwen/Qwen3-1.7B
python3 scripts/gen_model_spec.py ~/models/qwen3-1.7b
python3 scripts/gen_model_spec.py --layers 28 --kv-heads 8 --head-dim 128 --dtype fp16
```

输出三件套。Qwen3-1.7B 算例：

```
# 存储节点 spec-file（写入文件后经 kvferry-storage --spec-file 指向）
{"block_bytes": 7340032, "kv_precision": "fp16", "bytes_per_token": 114688, "alignment_pad": 0}

# 决策 FORM 环境变量（kvferry-decision 启动环境）
KVFERRY_DECISION_FORM_BLOCK_BYTES=7340032
KVFERRY_DECISION_FORM_BYTES_PER_TOKEN=114688

# connector 写块通路七键（集群段 storage 段注入口径五键，开关与并发取 connector 代码缺省）
KVFERRY_PUT_KV_ENABLED=true
KVFERRY_KV_SPEC_BLOCK_BYTES=7340032
KVFERRY_KV_SPEC_PRECISION=fp16
KVFERRY_KV_SPEC_BYTES_PER_TOKEN=114688
KVFERRY_KV_SPEC_ALIGNMENT_PAD=0
KVFERRY_PUT_KV_CONCURRENCY=2
KVFERRY_PUT_KV_TIMEOUT_MS=5000
```

真副本集群的写块通路五键经集群段 storage 段注入引擎容器，`KVFERRY_PUT_KV_ENABLED` 与 `KVFERRY_PUT_KV_CONCURRENCY` 取 connector 代码缺省。`--format configmap` 输出独立 ConfigMap（缺省名 `kvferry-replica-save-env`），供不接集群段的场景直接应用：

```bash
python3 scripts/gen_model_spec.py Qwen/Qwen3-1.7B --format configmap
```

换模型或换精度时重新生成三件套并修改集群段：口径四项写 `deploy/cluster/storage/spec.json`，写块通路键写 `deploy/cluster/storage/save-env.env`，真副本另写 `deploy/overlays/real/cluster/storage/save-env.env` 的三键，FORM 键写 `deploy/cluster/decision.env`；修改后按配置分层一节的口径重启读取方。spec-file 重挂同一 `data_dir` 的数据重建语义见 kvferry-storage 的 spec-file 节。bench 实验档位的口径数字以 `bench/config.py` 的档位表为唯一写点，S 档与本算例逐值一致，一致性由 `scripts/test_gen_model_spec.py` 断言。

部署前跑一致性校验，校验通过才 `kubectl apply`：

```bash
python3 scripts/gen_model_spec.py --verify-deploy
```

校验按部署引擎模型 Qwen3-1.7B 推算口径（本机无模型缓存时用 `--layers/--kv-heads/--head-dim` 手工参数），落点 16 处：口径四项在 `deploy/cluster/storage/spec.json`；写块通路五键在 base 与 real 的 `cluster/storage/save-env.env`；FORM 四键在 base 与 mock 的 `cluster/decision.env`；mock 副本 ConfigMap 的 `block_bytes`；站点键一致性覆盖 base 与 mock 的 decision 段（表库根、三张事件表路径、直连定档声明）、real 引擎的表库根、三份网关段的 `drill.events_path`、存储两角色模板的 `auth_tokens_file`、引擎 `kv-transfer-config.json` 的 `model_identity`（键在位、名字段等于 Qwen/Qwen3-1.7B、修订号非空）、直连开关与 storage_token、决策 Deployment 的管理端点 token Secret 名。一致退出 0，差异逐条列出后退出 1，不一致的清单不得 apply。

## 集群部署入口

部署形态见 `docs/12.0-platform-shell.md` 的「部署」节；本节只写拉起命令与就绪核对，不重复形态。部署前先核对 `docs/RELEASE.md` 的「前提条件」节，本节不重复列出。

```bash
bash scripts/deploy.sh mock   # mock 集群：模拟副本
bash scripts/deploy.sh real   # 真副本集群：vLLM 引擎副本
```

脚本按 target 渲染 `deploy/overlays/<target>` 并 `kubectl apply`，逐工作负载等待就绪（`kubectl rollout status`），把网关 `svc/kvferry-gateway` 转发到本地 `:9000`，随后验证 `http://127.0.0.1:9000/health` 返回 200。mock 与真副本的 overlay 资源集不同，脚本按清单实际含有的资源逐个等待。转发进程 pid 落 `/tmp/kvferry-deploy-port-forward.pid`，停止转发 kill 该 pid。单资源就绪超时经 `KVFERRY_DEPLOY_WAIT_TIMEOUT_S` 调整（缺省 600 秒），健康验证超时经 `KVFERRY_DEPLOY_HEALTH_TIMEOUT_S` 调整（缺省 120 秒）。`kvferry-storage-local` 的内存限额由 real overlay 自带 16Gi（base 清单 1Gi，真副本引擎写透的 KV 块先进本地存储进程内存，1Gi 在写透阶段被 OOMKill；mock 沿用 1Gi），换机器规格用 `KVFERRY_CLUSTER_STORAGE_LOCAL_MEM=<资源量>`（形如 `16Gi`）覆盖，脚本在 apply 之后按容器名做战略合并 patch 并等其就绪，未设置则沿用清单渲染值。该值改写 L1 的容器资源限额，不是组件配置键，不进集群段。脚本不含卸载与数据清理。

## 配置分层

参数值按四层来源叠加，优先级由低到高：

| 层 | 载体 | 写点 |
|---|---|---|
| L0 | 代码缺省 | 代码里的缺省常量与 `defaults()`，decision 取 flag 缺省值 |
| L1 | base 清单与 overlay patch 的 flag、`images` 块 | `deploy/` 下的工作负载清单与 overlay patch |
| L2 | 集群段 ConfigMap | `deploy/cluster/` 与 `deploy/overlays/<target>/cluster/` 的段源文件 |
| L3 | 运行期覆盖 | storage 与 gateway 的 `--set`；decision 与 connector 的环境变量 |

同一参数只在一个层写值。进程按此顺序取已写值的最高层。六类载体各归一层的写点：

| 载体 | 归属层 | 写点 |
|---|---|---|
| 硬编码 | L0 | 代码常量与缺省值 |
| flag | L1 | base 清单与 overlay patch 的 `args`，如 `deploy/decision-deployment.yaml:29` |
| ConfigMap | L2 | 五段集群段 ConfigMap 的 envs 与 files |
| YAML 字段 | L2 | 存储两角色模板与网关段 `config.yaml` 的字段 |
| 生成器 | L2 | `scripts/gen_model_spec.py` 推算的口径四项，落 `spec.json` 与 storage 段 |
| env | L3 | decision 与 connector 的运行期 `KVFERRY_*` 键 |

### 五段 ConfigMap

`deploy/kustomization.yaml` 的 configMapGenerator 生成本地集群段，两个 overlay 的同名 generator 覆盖相同段的源文件：

| 段 | 生成名 | 形态 | 内容 | 源文件 |
|---|---|---|---|---|
| nodes | `kvferry-cluster-nodes` | env | 7 键 | `deploy/cluster/nodes.env`，两个 overlay 各一份覆盖 |
| storage | `kvferry-cluster-storage` | env | 5 键，real 8 键 | `deploy/cluster/storage/save-env.env`、`deploy/overlays/real/cluster/storage/save-env.env` |
| storage-files | `kvferry-cluster-storage-files` | files | `config-local.yaml`、`config-remote.yaml`、`spec.json`，real 另加 `kv-transfer-config.json` | `deploy/cluster/storage/`、`deploy/overlays/real/cluster/storage/` |
| decision | `kvferry-cluster-decision` | env | 21 键，mock 19 键 | `deploy/cluster/decision.env`、`deploy/overlays/mock/cluster/decision.env` |
| gateway | `kvferry-cluster-gateway` | files | `config.yaml` | `deploy/cluster/gateway/config.yaml`，两个 overlay 的同名文件 |

各段独立计算内容哈希，后缀由 kustomize 追加，名字形如 `kvferry-cluster-nodes-<哈希>`。修改一段时只有该段的名字变化，其余四段不变。各段的读取方：

| 段 | 读取方 | 读法 |
|---|---|---|
| nodes | decision、storage 本地与远端、gateway | decision 的 `-nodes`、`-sink-addr` 用 `$(KVFERRY_CLUSTER_*)` 展开；storage 与 gateway 用 `--set` 注入 |
| storage | 引擎副本容器 | `envFrom` 注入环境变量 |
| storage-files | storage 本地与远端、引擎副本 | `config-src` 卷挂载，initContainer 渲染配置与 spec |
| decision | decision 容器 | `envFrom` 注入环境变量 |
| gateway | gateway 容器 | `--config` 指向挂载文件 |

### L3 入口分工

storage 与 gateway 用 `--set key=value`，可重复，键名与 YAML 键一致。storage 的覆盖叠加在 `--config` 指向的 `config.yaml` 与 `--spec-file` 之后，同键后写者获胜；未知键、缺等号、类型不合法都拒绝启动退 1，未知键的报错列出全部可用键；`auth_tokens`、`auth_tokens_file`、`remote_token` 不接受覆盖。gateway 的覆盖同样在配置文件之后生效，未知键报错退 1，`upstreams` 写逗号分隔串。

decision 与 connector 用环境变量：decision 读 `KVFERRY_DECISION_*`、`KVFERRY_COST_TABLE_*` 与 `KVFERRY_OVERHEAD_FLOOR_MS`，connector 读 `KVFERRY_PUT_KV_*` 与 `KVFERRY_KV_SPEC_*`。

`GET /admin/config` 的 `layer` 记值进入进程的入口，不记段号：nodes 段的值经 `$(VAR)` 进 flag 的记 `L1`，经 `--set` 进的记 `L3`，经 `envFrom` 进的记 `L3`，配置文件字段记 `L2`。

### 站点参数落层清单

判定标准：换集群、换机器、换节点分配、换模型或换口径时要修改的值属站点参数，进 L2 集群段。镜像 tag 属 L1，写点是 `deploy/kustomization.yaml:46` 与两个 overlay 的 `images` 块，四个 `newTag` 由 `scripts/check_dr.py` 校验一致。Secret 类值不进集群段：网关入口 token 在 `kvferry-gateway-auth` Secret，decision RPC 与管理端点 token 在 `kvferry-decision-rpc` Secret，存储 token 白名单与节点互调 token 在 `kvferry-storage-auth` Secret，引擎 API key 在 `kvferry-engine-api-key` Secret。PD 拓扑的 `deploy/pd` 与 `deploy/overlays/pd` 同样产出这四个 Secret，决策管理 NetworkPolicy 覆盖 9201。

写点列按 base、真副本 overlay、mock overlay 的顺序给出该参数的落点，只列实际写值的文件。两角色模板里的 `remote_token_file`、`tls_*` 三项与 `auth_tokens_file` 固定为模板值，值由 Secret 与固定挂载点提供，不在清单列。

| 参数 | 段 | 写点 |
|---|---|---|
| `KVFERRY_CLUSTER_NODES` | nodes | deploy/cluster/nodes.env:10、deploy/overlays/real/cluster/nodes.env:7、deploy/overlays/mock/cluster/nodes.env:6 |
| `KVFERRY_CLUSTER_SINK_ADDR` | nodes | deploy/cluster/nodes.env:13、deploy/overlays/real/cluster/nodes.env:10、deploy/overlays/mock/cluster/nodes.env:9 |
| `KVFERRY_CLUSTER_STORAGE_REMOTE_ENTRY` | nodes | deploy/cluster/nodes.env:15、deploy/overlays/real/cluster/nodes.env:12、deploy/overlays/mock/cluster/nodes.env:11 |
| `KVFERRY_CLUSTER_STORAGE_MEMBERS` | nodes | deploy/cluster/nodes.env:17、deploy/overlays/real/cluster/nodes.env:14、deploy/overlays/mock/cluster/nodes.env:13 |
| `KVFERRY_CLUSTER_STORAGE_REPLICATION_FACTOR` | nodes | deploy/cluster/nodes.env:18、deploy/overlays/real/cluster/nodes.env:15、deploy/overlays/mock/cluster/nodes.env:14 |
| `KVFERRY_CLUSTER_STORAGE_MIN_ACK` | nodes | deploy/cluster/nodes.env:19、deploy/overlays/real/cluster/nodes.env:16、deploy/overlays/mock/cluster/nodes.env:15 |
| `KVFERRY_CLUSTER_GATEWAY_UPSTREAMS` | nodes | deploy/cluster/nodes.env:22、deploy/overlays/real/cluster/nodes.env:18、deploy/overlays/mock/cluster/nodes.env:18 |
| `KVFERRY_KV_SPEC_BLOCK_BYTES` | storage | deploy/cluster/storage/save-env.env:7、deploy/overlays/real/cluster/storage/save-env.env:9 |
| `KVFERRY_KV_SPEC_PRECISION` | storage | deploy/cluster/storage/save-env.env:8、deploy/overlays/real/cluster/storage/save-env.env:10 |
| `KVFERRY_KV_SPEC_BYTES_PER_TOKEN` | storage | deploy/cluster/storage/save-env.env:9、deploy/overlays/real/cluster/storage/save-env.env:11 |
| `KVFERRY_KV_SPEC_ALIGNMENT_PAD` | storage | deploy/cluster/storage/save-env.env:10、deploy/overlays/real/cluster/storage/save-env.env:12 |
| `KVFERRY_PUT_KV_TIMEOUT_MS` | storage | deploy/cluster/storage/save-env.env:11、deploy/overlays/real/cluster/storage/save-env.env:13 |
| `KVFERRY_CONNECTOR_COST_TABLE_ROOT` | storage | deploy/overlays/real/cluster/storage/save-env.env:14 |
| `KVFERRY_ENGINE_KV_CACHE_MEMORY_BYTES` | storage | deploy/overlays/real/cluster/storage/save-env.env:15 |
| `KVFERRY_ENGINE_MODEL_DIR` | storage | deploy/overlays/real/cluster/storage/save-env.env:16 |
| `block_bytes` | storage-files | deploy/cluster/storage/spec.json:2 |
| `kv_precision` | storage-files | deploy/cluster/storage/spec.json:3 |
| `bytes_per_token` | storage-files | deploy/cluster/storage/spec.json:4 |
| `alignment_pad` | storage-files | deploy/cluster/storage/spec.json:5 |
| `decision_endpoint` | storage-files | deploy/cluster/storage/config-local.yaml:9、deploy/cluster/storage/config-remote.yaml:11 |
| `data_dir` | storage-files | deploy/cluster/storage/config-local.yaml:10、deploy/cluster/storage/config-remote.yaml:12 |
| `capacity_bytes` | storage-files | deploy/cluster/storage/config-local.yaml:11、deploy/cluster/storage/config-remote.yaml:13 |
| `listen` | storage-files | deploy/cluster/storage/config-local.yaml:13、deploy/cluster/storage/config-remote.yaml:15 |
| `heartbeat_interval_s` | storage-files | deploy/cluster/storage/config-local.yaml:16、deploy/cluster/storage/config-remote.yaml:18 |
| `probe_mode` | storage-files | deploy/cluster/storage/config-local.yaml:23、deploy/cluster/storage/config-remote.yaml:25 |
| `probe_interval_s` | storage-files | deploy/cluster/storage/config-local.yaml:24、deploy/cluster/storage/config-remote.yaml:26 |
| `probe_fail_threshold` | storage-files | deploy/cluster/storage/config-local.yaml:25、deploy/cluster/storage/config-remote.yaml:27 |
| `probe_success_threshold` | storage-files | deploy/cluster/storage/config-local.yaml:26、deploy/cluster/storage/config-remote.yaml:28 |
| `t1_table_path` | storage-files | deploy/cluster/storage/config-local.yaml:28、deploy/cluster/storage/config-remote.yaml:30 |
| `auth_required` | storage-files | deploy/cluster/storage/config-local.yaml:32、deploy/cluster/storage/config-remote.yaml:34 |
| `decision_addr` | storage-files | deploy/overlays/real/cluster/storage/kv-transfer-config.json:9 |
| `recv_buffer_mib` | storage-files | deploy/overlays/real/cluster/storage/kv-transfer-config.json:12 |
| `direct_read_enabled` | storage-files | deploy/overlays/real/cluster/storage/kv-transfer-config.json:13 |
| `KVFERRY_DECISION_RECORD_PATH` | decision | deploy/cluster/decision.env:6、deploy/overlays/mock/cluster/decision.env:6 |
| `KVFERRY_DECISION_FALLBACK_EVENT_PATH` | decision | deploy/cluster/decision.env:7、deploy/overlays/mock/cluster/decision.env:7 |
| `KVFERRY_DECISION_PROMISE_EVENT_PATH` | decision | deploy/cluster/decision.env:8、deploy/overlays/mock/cluster/decision.env:8 |
| `KVFERRY_DECISION_RETENTION_EVENT_PATH` | decision | deploy/cluster/decision.env:9、deploy/overlays/mock/cluster/decision.env:9 |
| `KVFERRY_COST_TABLE_ROOT` | decision | deploy/cluster/decision.env:10、deploy/overlays/mock/cluster/decision.env:10 |
| `KVFERRY_COST_TABLE_VERSION` | decision | deploy/cluster/decision.env:11、deploy/overlays/mock/cluster/decision.env:11 |
| `KVFERRY_DECISION_FORM_BLOCK_BYTES` | decision | deploy/cluster/decision.env:12、deploy/overlays/mock/cluster/decision.env:12 |
| `KVFERRY_DECISION_FORM_BYTES_PER_TOKEN` | decision | deploy/cluster/decision.env:13、deploy/overlays/mock/cluster/decision.env:13 |
| `KVFERRY_DECISION_FORM_CHUNKED` | decision | deploy/cluster/decision.env:14、deploy/overlays/mock/cluster/decision.env:14 |
| `KVFERRY_DECISION_FORM_KV_PRECISION` | decision | deploy/cluster/decision.env:15、deploy/overlays/mock/cluster/decision.env:15 |
| `KVFERRY_DECISION_FORM_ALIGNMENT_PAD` | decision | deploy/cluster/decision.env:16、deploy/overlays/mock/cluster/decision.env:16 |
| `KVFERRY_DECISION_FETCH_FLOOR_BYTES_PER_SEC` | decision | deploy/cluster/decision.env:17 |
| `KVFERRY_OVERHEAD_FLOOR_MS` | decision | deploy/cluster/decision.env:18 |
| `KVFERRY_DECISION_DEADLINE_FLOOR_MS` | decision | deploy/cluster/decision.env:19、deploy/overlays/mock/cluster/decision.env:17 |
| `KVFERRY_DECISION_DEADLINE_CAP_MS` | decision | deploy/cluster/decision.env:20、deploy/overlays/mock/cluster/decision.env:18 |
| `KVFERRY_DECISION_TRANSFER_PATH` | decision | deploy/cluster/decision.env:21、deploy/overlays/mock/cluster/decision.env:19 |
| `KVFERRY_DECISION_RDMA_TOPOLOGY` | decision | deploy/cluster/decision.env:22、deploy/overlays/mock/cluster/decision.env:20 |
| `KVFERRY_DECISION_DIRECT_MODE` | decision | deploy/cluster/decision.env:23、deploy/overlays/mock/cluster/decision.env:21 |
| `KVFERRY_DECISION_WARMUP_BANDWIDTH_MBPS` | decision | deploy/cluster/decision.env:24、deploy/overlays/mock/cluster/decision.env:22 |
| `KVFERRY_DECISION_PATH_LIMIT_MBPS` | decision | deploy/cluster/decision.env:25、deploy/overlays/mock/cluster/decision.env:23 |
| `KVFERRY_DECISION_WARMUP_BLOCK_BYTES` | decision | deploy/cluster/decision.env:26、deploy/overlays/mock/cluster/decision.env:24 |
| `listen` | gateway | deploy/cluster/gateway/config.yaml:4、deploy/overlays/real/cluster/gateway/config.yaml:4、deploy/overlays/mock/cluster/gateway/config.yaml:5 |
| `drill.events_path` | gateway | deploy/cluster/gateway/config.yaml:6、deploy/overlays/real/cluster/gateway/config.yaml:6、deploy/overlays/mock/cluster/gateway/config.yaml:12 |

### 修改配置到生效

以修改真副本集群的远端成员表为例。

1. 修改段源文件。`KVFERRY_CLUSTER_STORAGE_MEMBERS` 写 `deploy/overlays/real/cluster/nodes.env:14`。

2. 渲染并核对后缀：

```bash
kubectl kustomize --load-restrictor=LoadRestrictionsNone deploy/overlays/real > /tmp/kvferry-rendered.yaml
grep '^  name: kvferry-cluster-' /tmp/kvferry-rendered.yaml
```

预期输出五行，后缀为 kustomize 计算的内容哈希，改动段的后缀变化：

```
  name: kvferry-cluster-decision-<哈希>
  name: kvferry-cluster-gateway-<哈希>
  name: kvferry-cluster-nodes-<新哈希>
  name: kvferry-cluster-storage-files-<哈希>
  name: kvferry-cluster-storage-<哈希>
```

判据：只有 nodes 段的名字与上一次部署不同。

3. 修改的是口径类键时，先跑校验：

```bash
python3 scripts/gen_model_spec.py --verify-deploy
```

预期输出 `部署清单口径一致：<仓库根>/deploy 下 14 处落点比对通过`，退出码 0。差异逐条列出时退出码 1，清单清空后才继续。

4. 应用渲染结果：

```bash
kubectl apply -f /tmp/kvferry-rendered.yaml
```

预期输出包含 `configmap/kvferry-cluster-nodes-<新哈希> created`，其余资源为 `unchanged` 或 `configured`。

5. 删除旧后缀的 ConfigMap：

```bash
kubectl -n kvferry delete configmap kvferry-cluster-nodes-<旧哈希>
kubectl -n kvferry get configmap | grep '^kvferry-cluster-nodes-'
```

预期输出 `configmap "kvferry-cluster-nodes-<旧哈希>" deleted`，随后只剩一行新后缀。判据：同名段在集群里只有一个。

6. 重启该段的读取方：

```bash
kubectl -n kvferry rollout restart deployment/kvferry-decision daemonset/kvferry-storage-local daemonset/kvferry-storage-remote deployment/kvferry-gateway
```

预期输出四行 `restarted`。修改 storage、storage-files 或 decision 段时按同一方式重启对应读取方。

7. 等待就绪：

```bash
kubectl -n kvferry rollout status deployment/kvferry-decision --timeout=600s
kubectl -n kvferry rollout status daemonset/kvferry-storage-remote --timeout=600s
```

预期输出 `deployment "kvferry-decision" successfully rolled out` 与 `daemonset "kvferry-storage-remote" successfully rolled out`。

8. 核对生效值。三个组件都在管理端点回报配置键；端口转发占住当前终端，另开终端执行 `curl`。决策服务：

```bash
kubectl -n kvferry port-forward deployment/kvferry-decision 9201:9201
DECISION_TOKEN="$(kubectl -n kvferry get secret kvferry-decision-rpc -o jsonpath='{.data.admin-token}' | base64 -d)"
curl -s -H "Authorization: Bearer $DECISION_TOKEN" http://127.0.0.1:9201/admin/config
```

存储节点管理面只绑 Pod 回环，经 port-forward 访问：

```bash
kubectl -n kvferry port-forward pod/<storage-pod> 19102:9102
STORAGE_TOKEN="$(kubectl -n kvferry get secret kvferry-storage-auth -o jsonpath='{.data.token}' | base64 -d)"
curl -s -H "Authorization: Bearer $STORAGE_TOKEN" http://127.0.0.1:19102/admin/config
```

网关经 Service 转发，`/admin/config` 带入口 token：

```bash
kubectl -n kvferry port-forward svc/kvferry-gateway 9000:9000
GATEWAY_TOKEN="$(kubectl -n kvferry get secret kvferry-gateway-auth -o jsonpath='{.data.token}' | base64 -d)"
curl -s -H "Authorization: Bearer $GATEWAY_TOKEN" http://127.0.0.1:9000/admin/config
```

判据：改动键的 `value` 为新值，`layer` 与写点相符（nodes 段经 `--set` 注入的记 `L3`，经 `$(VAR)` 进 flag 的记 `L1`，配置文件字段记 `L2`）。值与写点不符时先确认该段后缀已变化，再确认读取方 Pod 已重建。

## 磁盘容量估算

部署前按 docker 数据根估算磁盘余量，`docker info -f '{{.DockerRootDir}}'` 取实际路径，缺省 `/var/lib/docker`，可用量下限 20 GiB。估算公式：（镜像层 + 模型文件 + KV 块文件 + 日志与产物）× 余量系数，余量系数建议值 1.5。镜像层按部署清单各镜像体积合计，模型文件按各档模型目录体积合计，KV 块文件按存储节点 `capacity_bytes` 合计，日志与产物按运行周期估计。生产部署的余量系数与各项体积按实际负载估算，不取固定值。

## connector 接入参数

传输引擎的配置由接入方在 Python 侧构造 `TransferConfig` 传入，不经过命令行与环境变量。键与默认值见 `connector/kvferry_connector/config.py`，口径见 docs/8.x 设计文档。

`model_identity` 必填，取值 `name@revision`，缺失或非法时 connector 装配失败。部署清单写在 `deploy/overlays/real/cluster/storage/kv-transfer-config.json` 的 `kv_connector_extra_config` 内；值由发布流水线写入，模型名与引擎 `--served-model-name` 同源，修订号取发布模型版本。

分片布局下的容量口径（D323、D324）：`inflight_blocks_cap` 与 `recv_buffer_mib` 按分片块计，一个逻辑块占 `shard_count` 份，折算成逻辑块并发时除以分片数；准入的单块字节取单分片字节乘分片数。复制布局（MLA 类，replicas 等于 tp_size）的分片宽度为一，全部 rank 读同一份分片块，保存只由组内首个 rank 执行，非 owner rank 空提交回报完成。分片来源节点不同时每个节点各建一条数据连接，部署时按分片分布核对存储节点端口与传输端口（gRPC 端口加一）的连通关系。

## 装置与脚本 token

bench、drillload 与演练脚本按调用方向读取下列环境变量，值由部署清单从对应 Secret 注入，不写 ConfigMap，也不落日志。

| 变量 | 用途 | Secret 与键 |
|---|---|---|
| `KVFERRY_GATEWAY_TOKEN` | bench 与演练脚本调网关入口及 `/drill-events` 的 Bearer | `kvferry-gateway-auth` / `token` |
| `KVFERRY_STORAGE_TOKEN` | connector 调存储 gRPC 与数据通道鉴权首帧；bench 复位存储管理端点 | `kvferry-storage-auth` / `token` |
| `KVFERRY_DECISION_TOKEN` | connector 调决策 RPC（查询、保留、上报、档位上报） | `kvferry-decision-rpc` / `rpc-token` |
| `KVFERRY_DECISION_RPC_TOKEN` | 决策服务 gRPC 入口的一元与流式方法校验 | `kvferry-decision-rpc` / `rpc-token` |
| `KVFERRY_DECISION_ADMIN_TOKEN` | 决策管理端点 Bearer（`/healthz` 除外）；bench 与演练脚本健康检查 | `kvferry-decision-rpc` / `admin-token` |
| `KVFERRY_STORAGE_DECISION_TOKEN` | 存储节点向决策服务发送 `StreamEvents` 的 Bearer | `kvferry-decision-rpc` / `rpc-token` |

本地装置脚本 `scripts/demo_transfer_double.sh` 与 `scripts/start_local.sh` 使用装置档：存储配置显式写 `auth_required: false`，不改变生产缺省；`demo_transfer_double.sh` 与 `start_local.sh smoke` 以 `--admin-listen 127.0.0.1:0` 起存储，避开本机缺省管理端口冲突。`start_local.sh` 在运行时生成一次性 RPC token，传给决策 `-rpc-token` 与存储 `KVFERRY_STORAGE_DECISION_TOKEN`，不写文件；在 `KVFERRY_COST_TABLE_ROOT` 指向的目录（未设置时取临时目录）生成结构自洽的合成代价表，并补齐决策的 `KVFERRY_DECISION_RECORD_PATH` 与形态环境变量。
