# 组件启动与参数

KVFerry 有三个服务端组件，没有独立客户端 CLI。每个组件读一份 YAML 配置或一组环境变量，部署清单在 `deploy/`。

| 组件 | 二进制 | 默认监听 | 部署形态 | 配置载体 |
|---|---|---|---|---|
| 存储节点 | `kvferry-storage` | gRPC `:9100`，数据通道 `:9101` | DaemonSet，一机一个 | `--config` 指向的 YAML |
| 决策服务 | `kvferry-decision` | gRPC `:9200` | Deployment，全局单副本 | 命令行 flag + 环境变量 |
| 网关 | `gateway` | HTTP `:9000` | 按拓扑部署 | `--config` 指向的 YAML，`--set` 覆盖 |

退出码三组件一致：flag 解析失败退 2，配置缺失或非法、启动与运行错误退 1。

改配置后的生效方式分三类：代价表库目录的表版本文件运行期重读生效，重读成功后决策按新表算；传输并发上限运行期可调；其余配置编辑 ConfigMap 或清单，`kubectl apply` 后重启读取方工作负载生效，其中路径开关重启级生效。

## kvferry-storage

```
kvferry-storage --config PATH --spec-file PATH [--admin-listen ADDR] [--metrics-listen ADDR]
```

| flag | 默认值 | 说明 |
|---|---|---|
| `--config` | 无，必填 | YAML 配置文件路径，缺失打印 `--config is required` 退 1 |
| `--spec-file` | 无，必填 | 引擎 KVCacheSpec JSON 文件路径 |
| `--admin-listen` | 空，不启用 | 管理端点监听地址，bench 装置清态复位用（`POST /admin/reset`），部署不配置 |
| `--metrics-listen` | 空，不启用 | 指标端点监听地址，独立 HTTP 监听挂 /metrics，Prometheus 文本格式（D154） |

必填配置键五个，缺一个或多个时一次性列出全部缺失键名：`node_id`、`decision_endpoint`、`data_dir`、`capacity_bytes`、`engine_endpoint`。`capacity_bytes` 必须大于 0。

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
| `listen` | `:9100` | gRPC 监听地址，健康检查（grpc.health.v1）同端口 |
| `transfer_listen` | `:9101` | 数据通道监听地址，与 gRPC 分开 |
| `transfer_path` | `tcp` | 数据通道路径，取 `tcp` 或 `rdma`；`rdma` 当前是空实现，配置它启动失败 |
| `rate_limit_mbps` | `0` | 数据通道令牌桶限速，兆比特每秒；`0` 关闭，负值拒绝启动 |
| `read_cache_bytes` | 64 GiB | DRAM 读缓存字节上限 |
| `nvme_watermark_pct` | `90` | NVMe 占用水位百分比 |

`decision_endpoint` 填决策服务 Service 地址，部署清单默认 `kvferry-decision.kvferry.svc.cluster.local:9200`。`node_id` 按部署机逐机替换，与决策服务 `-nodes` 名单一致。`data_dir` 部署在 NVMe 挂载点内，清单用 hostPath 挂进 Pod。

### 进阶配置键

以下键有可用默认值，一般不动；语义与取舍见 docs/7.x（块存储）与 docs/8.x（传输引擎）设计文档。

| 键 | 默认值 |
|---|---|
| `heartbeat_interval_s` | `30` |
| `down_after_s` | `30` |
| `save_rate_ratio` | `0.5` |
| `pin_quota_bytes` | `0` |
| `pin_ttl_s` | `86400` |
| `manifest_shard_blocks` | `4096` |
| `remote_nodes` | 空，多机远端块服务名单 |
| `rpc_max_message_mb` | `10` |
| `audit_interval_s` | `3600` |
| `audit_sample_pct` | `1` |
| `audit_max_mbps` | `128` |

`save_rate_ratio` 取值 [0, 1]；`rate_limit_mbps` 负值拒绝启动，其余键按缺省口径运行。

## kvferry-decision

```
kvferry-decision [-listen ADDR] [-nodes LIST] [-decision_rpc_timeout_ms N] [-admin-listen ADDR]
```

| flag | 默认值 | 说明 |
|---|---|---|
| `-listen` | `:9200` | gRPC 监听地址，健康检查同端口 |
| `-nodes` | 空 | 存储节点编号名单，逗号分隔，作为重启后重建窗口的登记节点集合；须与各机 ConfigMap 的 `node_id` 一致 |
| `-decision_rpc_timeout_ms` | `100` | 决策查询处理时限毫秒数，负值退 2 |
| `-admin-listen` | 空，不启用 | HTTP 管理端点监听地址，挂 /healthz 与 /metrics（D87、D161），同开关，空为都不暴露 |

### 环境变量

必填四个，缺失或非法时打印键名退 1：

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

健康判据：重建窗口关闭且无失联节点；窗口开着或存在失联节点时 grpc.health.v1 报不健康。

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

`upstreams` 在 YAML 里是列表，用 `--set` 覆盖时写逗号分隔串：`--set upstreams=10.0.0.1:9100,10.0.0.2:9100`。

## connector 接入参数

传输引擎的配置由接入方在 Python 侧构造 `TransferConfig` 传入，不经过命令行与环境变量。键与默认值见 `connector/kvferry_connector/config.py`，口径见 docs/8.x 设计文档。