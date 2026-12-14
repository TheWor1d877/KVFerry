# 发布

版本号唯一来源是 git tag `vX.Y.Z`。镜像 tag、二进制注入版本、CHANGELOG 版本标题三处与 git tag 逐字一致。发布清单里的镜像引用一律用 `@sha256` digest 固定。

## 组件与镜像

| 组件 | 镜像 | Dockerfile |
|---|---|---|
| 存储节点 | `ghcr.io/thewor1d877/kvferry/kvferry-storage` | `deploy/Dockerfile.storage` |
| 决策服务 | `ghcr.io/thewor1d877/kvferry/kvferry-decision` | `deploy/Dockerfile.decision` |
| 网关 | `ghcr.io/thewor1d877/kvferry/kvferry-gateway` | `deploy/Dockerfile.gateway` |
| 引擎副本 | `ghcr.io/thewor1d877/kvferry/kvferry-replica` | `deploy/Dockerfile.replica` |

- 镜像名固定，仓库内任何文件不写私有镜像站域名；Dockerfile 基础镜像写官方短名，拉取加速由宿主 docker daemon 的 `registry-mirrors` 处理。
- 开发镜像用与仓库清单一致的版本标签；候选镜像打 `sha-<7 位短 sha>` 标签供人工复现；发布清单只用 `@sha256`。
- 网关镜像由 `deploy/Dockerfile.gateway` 构建，四组件镜像同版本发布，不允许清单内镜像版本不一致；`install.yaml` 渲染只覆盖三组件 digest，引擎副本镜像供 `deploy/overlays/real` 部署拉取，不进 install.yaml。

## 构建与候选

从仓库根构建，显式传随后要打的 tag：

```bash
docker build -f deploy/Dockerfile.storage \
  --build-arg VERSION=vX.Y.Z \
  -t ghcr.io/thewor1d877/kvferry/kvferry-storage:vX.Y.Z .
```

候选构建产物打 `sha-<7 位短 sha>` 标签推送 GHCR，供发布前装机验证。候选阶段失败不消耗版本号，重跑仍用同一版本；版本号在 Release 转正那一刻才算用掉。

## 发布物

| 文件 | 内容 |
|---|---|
| `install.yaml` | 单文件安装清单，三组件镜像用 `@sha256` digest 引用 |
| `SHA256SUMS` | install.yaml 的校验和 |
| `kvferry-connector-*.whl` | connector wheel，版本号与 git tag 逐字对应（不带 v） |
| `CHANGELOG.md` | 版本条目随 Release 发布 |

- `install.yaml` 由 kustomize 渲染产出：`deploy/kustomization.yaml` 的 `images:` 覆盖三组件镜像引用为对应 digest。组件 YAML 里的镜像标签不手改。
- 发布物不含 `survey/`、`bench/`、`docs/` 与调研脚本。
- 发版装机验证：临时集群导入镜像后 apply `install.yaml`，探活三组件健康端点通过才算候选可用。

## 流水线

三层流水线设计与路径决策见 `.github/PIPELINE.md`；本文写发布侧的最终形态。

| 层 | 触发 | 内容 |
|---|---|---|
| L1 | push 任意分支 / PR → main | lint + build + 单测（gateway + calibrate + connector 单进程回归），已实现 |
| L2 | push 到 main | L1 + 全量 e2e/smoke + 集群 mock 副本 overlay 全流程，红则 revert |
| L3 | push tag `v*` | 对 tag commit 重跑 L2 全量验证，通过后构建并发布 |

## 手动验证通道

本节收两类手动验证：真实 vLLM 多进程数据面验证与 GPU 集群全流程发版验收，两者共用有 GPU 才跑、无卡优雅跳过的口径。

真实 vLLM 多进程形态的数据面链路验证走手动通道，不进自动门禁：

- 入口：GitHub Actions → `E2E Multi-Process` → Run workflow。
- Runner：`runner_labels` 填 JSON 数组。默认 `["ubuntu-latest"]`（无 GPU）；有 GPU 的自建 runner 填如 `["self-hosted","gpu"]`。
- 硬件探测：`nvidia-smi -L` 无卡时输出说明并优雅退出（exit 0，workflow 显示成功），e2e job 自动跳过，不报错。
- 有卡时执行 `scripts/verify_multiproc_datapath.py`，模型 `Qwen/Qwen2.5-0.5B-Instruct` 由 vLLM 自动下载，验证共享中转区 attach、数据面装配与装配回执回流。
- 本地一键复跑：`source .venv/bin/activate && python scripts/verify_multiproc_datapath.py`。

GPU 全流程属发版验收。集群按顺序配 GPU 透传：节点容器挂 /dev/nvidia* 与驱动库，装 nvidia device plugin，副本 Pod 声明 nvidia.com/gpu 资源，节点挂载传播用 rslave；配完 apply `install.yaml`，跑四组件全流程。集群 mock 副本 overlay 的四组件全流程为日常验证口径，不占发版门禁。

## N-1 演练验收

演练作为发布验收项，不进 CI。执行前记录起始时刻与 gateway 入口 token，执行后记录客户端错误率、受影响前缀重算与恢复时间；同批清单先渲染核对，演练不提交集群改动。完整观测步骤见 `docs/OPERATIONS.md` 的 N-1 演练节。

### gateway 单 Pod

1. 确认 Deployment 两副本且 PDB 生效：

```bash
kubectl -n kvferry get deployment kvferry-gateway
kubectl -n kvferry get pdb kvferry-gateway
```

2. 在网关代理入口跑请求循环，删除一个 gateway Pod：

```bash
kubectl -n kvferry delete pod <gateway-pod>
kubectl -n kvferry rollout status deployment/kvferry-gateway --timeout=300s
kubectl -n kvferry get endpoints kvferry-gateway
```

预期：新 Pod 在 300 秒内 Ready，Deployment 回到 2/2，Service 端点始终至少一个 ready 地址；请求循环无持续错误，恢复后全部返回 200。

判据：客户端错误率不高于演练前的基线；只有落在被删 Pod 上的在飞请求可能失败一次，重试成功。

回退：新 Pod 超时未 Ready 时查看 Pod 事件与容器日志，执行 `kubectl -n kvferry rollout restart deployment/kvferry-gateway`；入口持续不可用时执行 `kubectl -n kvferry rollout undo deployment/kvferry-gateway`。

### storage 单节点

1. 确认远端存储节点数与放置参数，另开终端转发决策管理端点：

```bash
kubectl -n kvferry get pods -l app=kvferry-storage-remote -o wide
kubectl -n kvferry port-forward deployment/kvferry-decision 9201:9201
```

再开终端记录目标节点在决策侧的索引条数与重算计数：

```bash
NODE="$(kubectl -n kvferry get pod <storage-pod> -o jsonpath='{.spec.nodeName}')"
DECISION_TOKEN="$(kubectl -n kvferry get secret kvferry-decision-rpc -o jsonpath='{.data.admin-token}' | base64 -d)"
curl -s -H "Authorization: Bearer $DECISION_TOKEN" "http://127.0.0.1:9201/admin/index?node=$NODE"
curl -s -H "Authorization: Bearer $DECISION_TOKEN" http://127.0.0.1:9201/metrics | grep 'kferry_decision_query_total'
```

2. 删除一个远端存储 Pod 并等待重建：

```bash
kubectl -n kvferry delete pod <storage-pod>
kubectl -n kvferry rollout status daemonset/kvferry-storage-remote --timeout=300s
kubectl -n kvferry get pods -l app=kvferry-storage-remote -o wide
```

3. 重建后在同一终端再次查询该节点索引与重算计数，并对受影响前缀复跑请求：

```bash
curl -s -H "Authorization: Bearer $DECISION_TOKEN" "http://127.0.0.1:9201/admin/index?node=$NODE"
curl -s -H "Authorization: Bearer $DECISION_TOKEN" http://127.0.0.1:9201/metrics | grep 'kferry_decision_query_total'
```

预期：重启窗口内受该节点分片影响的请求按重算返回，客户端无 5xx；其他节点分片不受影响；Pod 重建后重报清单，索引条数恢复到杀前值或更大，命中率回升。

判据：客户端错误率为 0 或与基线一致；只有目标节点分片出现命中率下降；决策查询计数 `action="recompute"` 在窗口内增长；恢复时间与索引重现时间有记录。

回退：Pod 超时未 Ready 时查看 Pod 事件与容器日志，执行 `kubectl -n kvferry rollout restart daemonset/kvferry-storage-remote`；数据目录保留在宿主机，不删除、不清空；节点持续不可用时保留现场并记录失败。

### 引擎 N-1

引擎 N-1 要求至少两个引擎副本、至少两个本地 storage 节点。当前部署为 1 个引擎副本、1 个本地 storage 节点，前提不满足，本次验收不执行引擎 N-1。

## 重号检查（DR）

每次 push 任意分支触发 `.github/workflows/check-dr.yml`，独立于三层流水线，不进 `CI / gate` 汇总；检查实体是 `scripts/check_dr.py`，检查不通过则 workflow 失败。

| 检查 | 规则 |
|---|---|
| 文档编号重号 | `docs/` 下 `x.N-*.md` 编号全仓唯一，同号出现第二个文件即失败 |
| CHANGELOG 版本标题 | `## [vX.Y.Z] - YYYY-MM-DD` 格式合法、版本号不重号、按版本号降序、`## 未发布` 至多一个且排在最前 |
| 镜像版本一致 | `deploy/kustomization.yaml` 三组件 `newTag` 逐字一致，组件清单镜像 tag 与对应 `newTag` 一致，仓库内清单不出现 `@sha256` digest 引用 |

git tag、镜像 tag、CHANGELOG 标题、二进制注入版本四处的逐字一致由 L3 发布时校验（见「流水线」与 `.github/PIPELINE.md`）；本检查覆盖 push 阶段可静态判定的重号与不一致。

L3 流程：

1. push tag `vX.Y.Z` 触发 `release.yml`。
2. 门禁 job 对 tag 指向的 commit 重跑 L2 全量验证；验证实体以 L2 落地结果为准，L2 实现时回填本节。不通过则 workflow 失败，人工删 tag。
3. 通过后构建四组件镜像并推 `:vX.Y.Z`，构建 connector wheel，渲染 `install.yaml`（digest 引用），生成 `SHA256SUMS`。
4. 建 GitHub Release，正文取 CHANGELOG 该版本标题下的段落，附件传发布物。

## CHANGELOG

- `CHANGELOG.md` 随功能更新及时追加条目，日常条目不写版本号；版本号在 Release 前统一写入。
- 版本标题格式 `## [vX.Y.Z] - YYYY-MM-DD`，标题唯一、按版本号降序；`## 未发布` 至多一个且排在最前，发版时改成版本标题。
- Release 正文取版本标题下的段落；该版本无条目时 tag job 失败，不空发版本。

## 前提条件

支持前提按底座、可选功能与存储三类，CUDA 与驱动跟随底座，NVMe 只要求容量与文件系统，不列版本矩阵。

| 项 | 前提 |
|---|---|
| 引擎 | vLLM 0.34 为硬要求，其他版本不承诺兼容。 |
| 底座镜像 | 真副本引擎镜像以 vLLM 镜像为底座，构建参数 `BASE_IMAGE` 指向底座；CUDA 与驱动版本跟随底座，不单独列要求。换底座经 `--build-arg BASE_IMAGE=<镜像名>` 注入。 |
| GDS | 可选前提。有 GDS 装置时同主机 NVMe 块经 cuFile 直落显存；缺件时装配期定档退 pinned，直连通道不装配，取回复用共享 pinned 中转区与两段式装配，语义不变。降级链见 `docs/13.0-gds-direct-path.md`。 |
| RDMA | 可选前提，`transfer_path` 缺省 `tcp`。启用 `rdma` 时工作负载挂载 `/dev/infiniband` 并带 `IPC_LOCK` 能力；存储节点配 `rdma_device`、`rdma_port_num`、`rdma_gid_index` 三项设备定位键；连接器配同样三键，另配 `rdma_mtu_bytes` 与 `rdma_exchange_addr`，经 pyverbs 与存储节点交换 QP 参数并发起 RDMA READ。存储镜像以 `CGO_ENABLED=1` 构建，连接器运行环境装 `python3-pyverbs`。装配期探测不到设备时退出，不回退 TCP。 |
| NVMe | 本地与远端存储都挂本地 NVMe；只要求容量大于 0 并按 `capacity_bytes` 配置、文件系统可读写，不限定盘型号与固件版本。 |

发布与集群前提：

- GHCR 三个 package 首次推送自动创建，发布前改为 Public；仓库 public 不等于 package public，package 不是 Public 时外部装机拉镜像失败。
- 推送方需要 `packages: write` 权限，Release 建档另需 `contents: write`。
- 集群版本 Kubernetes 1.28 及以上；namespace `kvferry` 需预先创建。

## 升级

四个组件（网关、决策服务、存储节点、引擎副本）同一版本发布、同一版本升级。升级窗口内不混跑新旧版本，也不承诺跨版本协议兼容。

协议与磁盘格式都带版本：

- gRPC 协议为 v1：`decision.proto` 与 `reporter.proto` 的包名为 `kvferry.decision.v1`，`storage.proto` 为 `kvferry.storage.v1`；数据通道定长帧魔数为 `KVF1`。
- 存储数据大文件头固定 71 字节，含魔数、版本字节、口径四项与段总数，当前版本字节为 1。
- 存储段头固定 120 字节，含魔数、版本字节、三段键（布局指纹、分片号、块哈希）、段序号、CRC32C、块字节与状态，当前版本字节为 2。

存储启动时先校验数据大文件头。数据大文件不存在时按当前口径新建；文件头损坏、版本不符，或口径四项（`block_bytes`、`kv_precision`、`bytes_per_token`、`alignment_pad`）与段总数任一项和当前配置算出的值不一致时，存储删除 `blocks.dat`，按当前口径重建段区与位图，再向决策服务重报一次全量清单。段头解码失败的段在启动对账时按损坏处理，段号回位图，块不进索引。

### 升级顺序

1. 停旧引擎：停止全部引擎副本，确认没有在飞请求。网关与决策服务不持有块数据，按同一版本清单一并重启，不与引擎、存储混版本。
2. 改配置并重启存储：按新版本修改集群段、`spec.json` 与存储配置，重启两个存储 DaemonSet。存储按上一节规则决定保留段区还是清空重建。
3. 起新引擎：用同一版本镜像拉起新引擎副本，确认连接器、决策服务与存储重新建立连接。
4. 清旧数据目录：确认新版本工作正常后回收旧数据。`data_dir` 路径不变且口径一致时，存储保留原段区，旧块可继续命中；需要回收空间时，先停对应节点上的存储进程，再清空该节点的旧数据目录，然后按当前口径重新拉起。

升级窗口 HBM 缓存全冷：引擎停止后 HBM 缓存清空，升级完成后从冷缓存重新累积，不承诺升级后立即恢复到升级前的命中率；存储块是否保留由启动校验决定，数据可弃。未被复用的旧块由 TTL、LRU 与 reset 回收。TTL 由 `block_ttl_s` 控制，按 `block_ttl_s/4` 与 60 秒取小且不小于 1 秒的周期扫描，到期块释放，取值 0 关闭。LRU 在 NVMe 占用超过 `nvme_watermark_pct` 时按最后访问序号从旧到新驱逐。reset 经存储管理面 `POST /admin/reset` 执行，把全部已占用段头清零、索引与位图回空。

回滚引擎 revision 时，若旧块未被 TTL、LRU 或 reset 回收，且启动校验未清库，`model_identity` 的哈希回到旧命名空间，原块仍可命中；已回收或已被清库的块按重算处理。第 4 步清掉旧数据目录会放弃这条复用路径。

发布物不含气隙安装包，本文不列离线介质与离线导入步骤；升级只覆盖四组件同版本替换，不承诺跨版本混跑。