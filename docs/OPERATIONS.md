# 服务端启动与存储块操作

KVFerry 服务端无客户端 CLI。三个服务端组件读一份 YAML 配置或一组环境变量，部署清单在 `deploy/`。本文覆盖服务端启动参数、存储块操作命令与实验夹具做法：服务端启动按组件列 flag 与配置键；存储块操作经 `kvferry-storagectl` 与管理面完成，覆盖导出、导入、复制、删除、强制下沉、分层定位与环参数；实验夹具按序号到哈希建块、按 mask 删块、按需 sink、再用 where 确认。

| 组件 | 二进制 | 默认监听 | 部署形态 | 配置载体 |
|---|---|---|---|---|
| 存储节点 | `kvferry-storage` | gRPC `:9100`，数据通道 `:9101`，管理面 `:9102`（可选） | DaemonSet，本地与远端两个工作负载 | `--config` 指向的 YAML |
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
| `--admin-listen` | 空，不启用 | 管理端点监听地址，挂块列表、字节读写、强制下沉、环参数、统计与复位；缺省端口 `:9102` |
| `--metrics-listen` | 空，不启用 | 指标端点监听地址，独立 HTTP 监听挂 /metrics，Prometheus 文本格式（D154） |

必填配置键六个：`role`、`node_id`、`decision_endpoint`、`data_dir`、`capacity_bytes`、`engine_endpoint`，缺一个或多个时一次性列出全部缺失键名。`capacity_bytes` 必须大于 0。`role` 取 `local` 或 `remote`，两种角色的专属键与禁止键：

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
| `transfer_listen` | `:9101` | 数据通道监听地址，与 gRPC 分开 |
| `transfer_path` | `tcp` | 数据通道路径，取 `tcp` 或 `rdma`；`rdma` 当前是空实现，配置它启动失败 |
| `rate_limit_mbps` | `0` | 数据通道令牌桶限速，兆比特每秒；`0` 关闭，负值拒绝启动 |
| `read_cache_bytes` | 64 GiB | DRAM 读缓存字节上限 |
| `nvme_watermark_pct` | `90` | NVMe 占用水位百分比 |

`decision_endpoint` 填决策服务 Service 地址，部署清单默认 `kvferry-decision.kvferry.svc.cluster.local:9200`。`node_id` 按部署机逐机替换，与决策服务 `-nodes` 名单一致。`data_dir` 部署在 NVMe 挂载点内，清单用 hostPath 挂进 Pod。`remote_entry` 填远端存储入口地址，按顺序尝试；`members`、`replication_factor`、`min_ack` 只属于远端角色。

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
| `rpc_max_message_mb` | `10` |
| `audit_interval_s` | `3600` |
| `audit_sample_pct` | `1` |
| `audit_max_mbps` | `128` |

`save_rate_ratio` 取值 [0, 1]；`rate_limit_mbps` 负值拒绝启动，其余键按缺省口径运行。

## 存储块操作命令

管理面复用 `--admin-listen` 的 HTTP 服务，带 admin token 时校验 `authorization: Bearer`。远端角色同样开放管理面，块操作对两种角色都可用。

| 接口 | 作用 |
|---|---|
| `GET /admin/blocks` | 列出块哈希、段序号与块字节，支持 prefix、after、limit |
| `GET /admin/blocks/{hash}/bytes` | 导出原始块字节，不存在回 404 |
| `PUT /admin/blocks/{hash}` | 按调用方给出的块哈希写入原始块字节 |
| `DELETE /admin/blocks/{hash}` | 删除单个块，重复删除回 deleted=false |
| `POST /admin/sink?block_hash=` | 强制走本地到入口的下沉路径，远端角色回 409；202 表示请求已受理，完成结果看 `where` 与存储日志 |
| `GET /admin/ring` | 返回 role、members、replication_factor、min_ack、remote_entry_count |
| `GET /admin/stats` | 容量、水位、块数、进程内计数、驱逐分桶与迁移统计 |
| `GET /admin/verify?block_hash=` | 逐块校验，status 取 ok、crc_mismatch、missing |
| `POST /admin/reset` | 清回空态，实验装置复位用 |

命令行 `kvferry-storagectl` 覆盖同一组操作：

| 命令 | 用法 |
|---|---|
| `list` | `--addr <地址> [--prefix <前缀>] [--after <游标>] [--limit <条数>]` |
| `get` | `--addr <地址> --hash <块哈希> --out <文件>` |
| `put` | `--addr <地址> --hash <块哈希> --file <文件>` |
| `copy` | `--from <源地址> --to <目标地址> --hash <块哈希>` |
| `delete` | `--addr <地址> (--hash <哈希> ... \| --block <哈希> ... \| --hash-file <文件> \| <哈希> ...)` |
| `sink` | `--addr <地址> --hash <块哈希> [--hash <块哈希> ...]` |
| `where` | `--hash <块哈希> --addr <地址> [--addr <地址> ...]` |
| `stats` | `--addr <地址>` |
| `verify` | `--addr <地址> --block <块哈希>` |
| `ring` | `--addr <地址>` |

公共参数 `--token` 附 Bearer 令牌，`--ca` 用 HTTPS 并校验服务端证书。成功退出 0，远端或 HTTP 错误退出 1，参数错误退出 2。

### 实验夹具做法

1. 用真实请求按块边界递增建块，实验脚本维护序号到块哈希的映射表。
2. 按 mask 删块：脚本按 mask 取需置零的序号集合，查表得到哈希，逐个执行 `delete`。
3. 对需要位于远端的块执行 `sink`，仅本地角色可执行；远端角色返回 409。
4. 用 `where` 对本地与全部远端地址逐个查询，确认块所在层与节点。
5. 跑请求，比对命中位图与段日志。

存储不引入序号概念，序号到哈希的映射只存在实验脚本里。

## kvferry-decision

```
kvferry-decision [-listen ADDR] [-nodes LIST] [-decision_rpc_timeout_ms N] [-admin-listen ADDR] [-admin-token TOKEN]
```

| flag | 默认值 | 说明 |
|---|---|---|
| `-listen` | `:9200` | gRPC 监听地址，健康检查同端口 |
| `-nodes` | 空 | 全部存储节点编号名单，逗号分隔，作为重启后重建窗口的登记节点集合；须与各机 ConfigMap 的 `node_id` 一致 |
| `-sink-addr` | 空 | 下沉触发地址，只填本地存储地址；留空不触发下沉 |
| `-decision_rpc_timeout_ms` | `100` | 决策查询处理时限毫秒数，负值退 2 |
| `-admin-listen` | 空，不启用 | HTTP 管理端点监听地址，挂 /healthz 与 /metrics（D87、D161），同开关，空为都不暴露 |
| `-admin-token` | 空 | 管理端点 Bearer token，空则读 `KVFERRY_DECISION_ADMIN_TOKEN`，再空不校验；/healthz 始终放行（D286） |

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
| `KVFERRY_DECISION_ADMIN_TOKEN` | 未设置 | 管理端点 Bearer token，`-admin-token` 未给时生效；两者都空不校验（D286） |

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

## 接入自己的模型

模型接入的口径数字由 `scripts/gen_model_spec.py` 统一推算，三处取值同源：存储节点 spec-file 的四个字段、决策服务的 FORM 两键、引擎容器的写块通路七键。存储节点与引擎两侧口径不一致时 PutBlock 校验拒收（D44），写块失败；决策 FORM 与两侧不一致时决策算术失真。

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

# connector 写块通路七键环境变量（引擎容器 envFrom 或 export）
KVFERRY_PUT_KV_ENABLED=true
KVFERRY_KV_SPEC_BLOCK_BYTES=7340032
KVFERRY_KV_SPEC_PRECISION=fp16
KVFERRY_KV_SPEC_BYTES_PER_TOKEN=114688
KVFERRY_KV_SPEC_ALIGNMENT_PAD=0
KVFERRY_PUT_KV_CONCURRENCY=2
KVFERRY_PUT_KV_TIMEOUT_MS=5000
```

真副本集群的七键经 ConfigMap 注入引擎容器，`--format configmap` 输出可直接 `kubectl apply` 的 save-env ConfigMap：

```bash
python3 scripts/gen_model_spec.py Qwen/Qwen3-1.7B --format configmap
```

`deploy/overlays/real/save-env-configmap.yaml` 即该命令对部署引擎模型 Qwen3-1.7B 的产出；换模型或换精度时重新生成三件套并同步更新四处落点：spec-file、决策 FORM env、save-env ConfigMap 与存储节点 spec，更新后重启读取方工作负载生效。spec-file 重挂同一 `data_dir` 的数据重建语义见 kvferry-storage 的 spec-file 节。bench 实验档位的口径数字以 `bench/config.py` 的档位表为唯一写点，S 档与本算例逐值一致，一致性由 `scripts/test_gen_model_spec.py` 断言。

部署前跑一致性校验，校验通过才 `kubectl apply`：

```bash
python3 scripts/gen_model_spec.py --verify-deploy
```

校验按部署引擎模型 Qwen3-1.7B 推算口径（本机无模型缓存时用 `--layers/--kv-heads/--head-dim` 手工参数），落点四处：存储节点清单内嵌 spec.json 四项、真副本决策 patch 的 FORM 四键、save-env ConfigMap 七键、引擎 ConfigMap 的 `block_bytes`。一致退出 0，差异逐条列出后退出 1，不一致的清单不得 apply。

## 集群部署入口

```bash
bash scripts/deploy.sh mock   # mock 集群：模拟副本
bash scripts/deploy.sh real   # 真副本集群：vLLM 引擎副本
```

脚本按 target 渲染 `deploy/overlays/<target>` 并 `kubectl apply`，逐工作负载等待就绪（`kubectl rollout status`），把网关 `svc/kvferry-gateway` 转发到本地 `:9000`，随后验证 `http://127.0.0.1:9000/health` 返回 200。mock 与真副本的 overlay 资源集不同，脚本按清单实际含有的资源逐个等待。转发进程 pid 落 `/tmp/kvferry-deploy-port-forward.pid`，停止转发 kill 该 pid。单资源就绪超时经 `KVFERRY_DEPLOY_WAIT_TIMEOUT_S` 调整（缺省 600 秒），健康验证超时经 `KVFERRY_DEPLOY_HEALTH_TIMEOUT_S` 调整（缺省 120 秒）。脚本不含卸载与数据清理。

## 磁盘容量估算

部署前按 docker 数据根估算磁盘余量，`docker info -f '{{.DockerRootDir}}'` 取实际路径，缺省 `/var/lib/docker`，可用量下限 20 GiB。估算公式：（镜像层 + 模型文件 + KV 块文件 + 日志与产物）× 余量系数，余量系数建议值 1.5。镜像层按部署清单各镜像体积合计，模型文件按各档模型目录体积合计，KV 块文件按存储节点 `capacity_bytes` 合计，日志与产物按运行周期估计。生产部署的余量系数与各项体积按实际负载估算，不取固定值。

## connector 接入参数

传输引擎的配置由接入方在 Python 侧构造 `TransferConfig` 传入，不经过命令行与环境变量。键与默认值见 `connector/kvferry_connector/config.py`，口径见 docs/8.x 设计文档。