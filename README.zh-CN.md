[English](README.md)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo/kvferry-logo-dark.svg">
  <img src="docs/assets/logo/kvferry-logo.svg" width="420" alt="KVFerry">
</picture>

KVFerry 是推理引擎与分层存储之间的 KV 决策层：按块裁决这次是把前缀 KV 取回 HBM，还是对这段前缀重算，并让搬运与 GPU 计算重叠。

[![CI](https://github.com/TheWor1d877/KVFerry/actions/workflows/ci.yml/badge.svg)](https://github.com/TheWor1d877/KVFerry/actions/workflows/ci.yml)
[![Main](https://github.com/TheWor1d877/KVFerry/actions/workflows/main.yml/badge.svg)](https://github.com/TheWor1d877/KVFerry/actions/workflows/main.yml)
[![DR Check](https://github.com/TheWor1d877/KVFerry/actions/workflows/check-dr.yml/badge.svg)](https://github.com/TheWor1d877/KVFerry/actions/workflows/check-dr.yml)
[![Release](https://github.com/TheWor1d877/KVFerry/actions/workflows/release.yml/badge.svg)](https://github.com/TheWor1d877/KVFerry/actions/workflows/release.yml)

[![v0.7.2](https://img.shields.io/badge/release-v0.7.2-blue)](https://github.com/TheWor1d877/KVFerry/releases)
[![Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-blue)](docs/1-kvferry-introduction.md)
[![Go 1.23](https://img.shields.io/badge/Go-1.23-blue)](docs/1-kvferry-introduction.md)
[![vLLM 0.34.0](https://img.shields.io/badge/vLLM-0.34.0-green)](docs/1-kvferry-introduction.md)

[![RDMA and TCP](https://img.shields.io/badge/transport-RDMA%20%7C%20TCP-blue)](docs/8.0-transmission-engine.md)
[![Kubernetes](https://img.shields.io/badge/deploy-Kubernetes-blue)](deploy/)
[![Bilingual docs](https://img.shields.io/badge/docs-English%20%7C%20%E4%B8%AD%E6%96%87-blue)](README.md)

![一个批次在各层之间的流动](docs/assets/gifs/kvferry-flow.gif)

*Figure 1: 同一个会话的三次请求：首轮全量重算，次轮把块从存储复制回 HBM，第三轮命中位图出现缺口，后续块照样取回。*

## 差距

复用缓存前缀的三种做法，各自在不同条件下失效。

| 做法 | 在什么条件下失效 |
|:--|:--|
| 引擎自带前缀缓存 | 命中语义是连续的：前面一段缺失，后面仍驻留的块也不计入；一块被逐出后，整段复用随之失效 |
| 连接器整段取回 | 没有取回准入，取回与计算争同一份带宽，高负载下整段搬回比重算更慢 |
| 静态钉住 | 钉住的块跳过逐出决策，容量在会话存续期内一直被占住；钉住按会话登记，无法按块、按当前负载决定去向 |

KVFerry 在请求到达时按块回答同一个问题，依据是与机器绑定的代价表。

## 决策方式

决策服务在三个时机各做一次判断，每次只管相邻一跳。

| 时机 | 输入 | 动作 |
|:--|:--|:--|
| 请求到达 | 静态能力表与运行时快照合成后的有效值，加当前命中深度与层位 | 取回 / 重算 / 不可取回 |
| HBM 逐出 | 会话再活跃间隔的统计与一条预测 | 留在近层 / 沉到远层 / 丢弃 |
| 会话再活跃 | 同上 | 升温 / 不升温 |

不可取回指该块的 KV 形态不支持按块搬运，请求路径上这一状态退回重算。应用声明保留的块跳过逐出决策。

一次判断比较两笔账：

```
取回耗时 = 排队延迟 + 固定开销 + 前缀字节 ÷ 有效带宽
有效带宽 = 该路径冷态上限 × 正向折扣 × (1 − 在途占用比例)，在途占用比例钳到 0.9 上限

重算耗时 = 命中段 token 数 × 每 token 时间 × 反向增幅比值
```

两笔账都取代价表的 25% 分位数。坐标落在两个格点之间时按线性插值，插值前先把坐标向重算一侧取整：带宽取更低的一格，增幅取更高的一格。

取回算慢的代价是首 token 时间拉长，并占用带宽影响其余请求。重算算慢的代价只是多花算力。两种误差不对称，偏差统一压向重算一侧。

两笔耗时的差值落在迟滞带内时，决策不翻转动作，沿用上一次的决策结果。命中块分布在多个层位时按逐层取回，每块从登记层位取，各层耗时分别算出后求和。

查表与算术的耗时加上决策回调的 RPC 耗时，超过当前 decode 步时间的 1% 时，请求直接按重算回答，并记一条开销超标事件。每次取回带逐块期限；期限错过的块取消，已装配的连续前缀保留，截断点之后的段重算。

![逐块决策分配](docs/assets/figures/fig-decision-mix.zh.png)

*Figure 2: 低载下 96 块里有 56 块判为重算；高载下 48 块判为重算，另有 8 块改从远端取回。口径：Qwen3-4B，A100-SXM4-40GB，6K 输入，50% 前缀命中，本地块存储，2 副本，每格 5 轮。*

## 代价表

标定装置在空闲机器上写出静态能力表，四张表存放决策需要的单价。

| 编号 | 名称 | 回答的问题 | 更新时机 |
|:--|:--|:--|:--|
| T1 | 取回带宽表 | 这条路径搬 X 字节裸耗时多少 | 重标定时换版 |
| T2 | 重算时间表 | 这个模型算 N 个 token 裸耗时多少 | 换模型或精度时整表重标 |
| T3 | 干扰表 | 计算抢走几成带宽、传输拖慢几成计算 | 重标定时换版 |
| T4 | 决策开销表 | 一次决策自身的查表与 RPC 耗时 | 随版本 |

表记冷态上限，即机器空闲时的物理能力。负载造成的差异由 T3 的折扣与运行时快照承担，表内不存热态数据。

表跟机器相绑定。同一套代码可以在另一台机器上跑，代价表需要重新标定。

主动探针每 30 秒传一个 64 MiB 的固定块，实测耗时与表值偏差超过阈值且连续三个窗口成立，判定带宽表过期。过期后只重标受影响的行，新版本运行期重读生效，不重启进程。重标期间决策退回重算，产品语义等于原生引擎加本地前缀缓存。

## 架构

网关把请求路由到引擎副本，决策服务判这次该取回还是重算，传输引擎按期限把块从存储节点搬进副本的 HBM。

| 组件 | 语言 | 职责 | 位置 |
|:--|:--|:--|:--|
| `decision/` | Go | 决策服务：三个时机的裁决、代价表查表与算术、块索引与形态索引 | 集群内，独立 Deployment，单副本 |
| `gateway/` | Go | 网关：接入、透传 `session_id` 与策略字段、rendezvous 路由、上游摘除改路 | 集群内，Deployment 两副本 |
| `storage/` | Go | 存储节点：块落盘为段文件、本地与远端两种角色、心跳与驱逐 | 本地与引擎同机 DaemonSet / 远端独立 DaemonSet |
| `connector/` | Python | 引擎侧取回组件：命中查询、块装配、数据传输编排 | 引擎进程内 |
| `kvferry_vllm_ext/` | Python | vLLM 插件组：引擎侧按段记账的扩展，vLLM 源码文件不改 | 引擎进程内 |
| `mockreplica/` | Go | 副本模拟，用于无 GPU 环境拉起 | 集群内，StatefulSet |
| `bench/` | Python | 实验装置：轨迹生成、组态编排、指标汇总 | 离线 |
| `calibrate/` | Python | 代价表标定与漂移探查 | 离线 |
| `survey/` | Shell + Python | 现场测量与硬件现勘 | 离线 |
| `deploy/` | YAML | 容器镜像与集群编排清单，kustomize 渲染 | — |
| `scripts/` | Python + Bash | 拉起、演练、校验与例行脚本 | — |

网关只做接入、透传、路由、摘除四件事。它把 `X-Session-ID` 透传为 `X-KVFerry-Session` 与请求体里的 `session_id`，把策略字段放在 `kv_transfer_params.kvferry_policy` 下，路由用 rendezvous 评分取最高分副本，同一会话落在一个副本上。策略取值是 `pin`、`must_fetch`、`release`（`docs/5.0-gateway.md`、`docs/9.0-decision-service.md`）。

决策服务把块索引与形态索引放在同一进程，在请求路径上用 gRPC 应答，方法有 `QueryDecision`、`ReportCompletion`、`ReportGear`、`ReportProbeDrift`、`QueryRetention`。应答带来源层块列表与块序、逐块分片来源、逐块期限、原因与升温指令。决策调用超过 100 毫秒超时按重算回答，决策服务不可用时请求路径不阻塞。

传输引擎的发送端在存储节点进程内，接收端在引擎副本的取回组件进程内。块按优先级与期限排队，收进共享 pinned 中转区后由副本 worker 在独立于推理计算的 CUDA stream 上拷进 HBM，用 CUDA event 标记完成。它的数据路径只有 TCP 与 RDMA 两条，路径开关在装配期定一次。存储节点跑同一个镜像、同一个进程，分本地与远端两种角色：本地节点与引擎同机并服务本地命中，远端节点独立部署并持有一致性哈希环。同主机 NVMe 直读是独立模块，见 `docs/13.0-gds-direct-path.md`。

<picture>
  <source srcset="docs/assets/kvferry-architecture.zh.svg" type="image/svg+xml">
  <img src="docs/assets/kvferry-architecture.zh.png" alt="架构总览">
</picture>

*Figure 3: 控制面、数据面、存储节点与离线工作，以及前序块缺失后后续块仍可用的三步流程。*

## 结果

下表数字统一用一套测量口径：Qwen3-4B，A100-SXM4-40GB，6K 输入，50% 前缀命中，本地块存储，2 副本，每格 5 轮。

| 配置 | 低载 TTFT P50 | 相对原生 | 高载 TTFT P50 | 相对原生 |
|:--|--:|--:|--:|--:|
| 原生 | 623 ms | — | 982 ms | — |
| 静态钉住 | 578 ms | −7.2% | 883 ms | −10.1% |
| 连接器 | 597 ms | −4.2% | 1012 ms | +3.1% |
| KVFerry | 551 ms | −11.6% | 798 ms | −18.7% |

两档负载下 KVFerry 的 TTFT P50 都最低。高载的收益更大，重算变贵而取回的耗时不变。连接器没有取回准入，高载下比原生慢 3.1%。

![TTFT P50](docs/assets/figures/fig-ttft-p50.zh.png)

*Figure 4: 两档负载下 KVFerry 的 TTFT P50 都最低，低载比原生低 11.6%，高载低 18.7%。口径：Qwen3-4B，A100-SXM4-40GB，6K 输入，50% 前缀命中，本地块存储，2 副本，每格 5 轮。*

![收益随前缀命中比例变化](docs/assets/figures/fig-gain-vs-prefix.zh.png)

*Figure 5: 收益随前缀命中比例增长，命中 50% 时低载 11.6%、高载 18.7%，命中 100% 时高载 26.6%，低载在命中 42% 之后走平于 11.6%。口径：Qwen3-4B，A100-SXM4-40GB，6K 输入，本地块存储，2 副本，每格 5 轮。*

## 快速开始

kind 集群由一条脚本拉起，三条命令。

```bash
bash scripts/cluster.sh check
bash scripts/cluster.sh up
bash scripts/cluster.sh down
```

| 命令 | 作用 | 判据 |
|:--|:--|:--|
| `check` | 渲染 mock 与 real 两套 overlay，校验资源齐备、镜像 tag 一致，不访问 Kubernetes API | 退出码 0 |
| `up` | 建 kind 集群、构建并导入镜像（含 `kvferry-replica:v0.7.2`）、apply mock overlay、等待就绪 | 退出码 0，四类工作负载 Pod Ready，网关 `:9000` 的 `/health` 与决策 `:9201` 的 `/healthz` 均返回 200 |
| `down` | 执行 `kind delete cluster --name kvferry-dev` | 退出码 0 |

三条命令共用一套退出码语义：全部阶段成功退 0，前置检查或任一阶段失败退 1，参数非法退 2。

三条限制：

- `up` 需要本地存在底座镜像 `vllm/vllm-openai:v0.34.0`，或把 `KVFERRY_CLUSTER_VLLM_BASE` 指向等价镜像
- `up` 拉起的是 mock 副本，不产生真实推理；真引擎路径是 `deploy/overlays/real` 配 `scripts/e2e_non_contiguous_kind.sh`
- 网关是 ClusterIP 服务，宿主机访问需要 `kubectl port-forward`

kind 参数的权威来源是平台壳文档 `docs/12.0-platform-shell.md` 与 `docs/OPERATIONS.md`，`docs/4.4-bench-manual.md` 不是它们的来源。跑分装置是另一种形态，同一份手册里有它的步骤：把 Go 二进制构建到 `/tmp/kvferry-run`，用 `nohup` 起网关与存储节点，写 `procs/S.json`，跑 `bench.recheck`。

## 仓库与文档

| 目录 | 内容 |
|:--|:--|
| `decision/` | 决策服务：三个决策时机的裁决、代价表查表与算术、块索引与形态索引 |
| `gateway/` | 网关：接入、透传、rendezvous 路由、上游摘除改路 |
| `storage/` | 存储节点：块落盘为段文件、本地与远端两种角色、心跳与驱逐 |
| `connector/` | 引擎侧取回组件：命中查询、块装配、数据传输编排 |
| `kvferry_vllm_ext/` | vLLM 插件组：引擎侧按段记账的扩展 |
| `mockreplica/` | 副本模拟，用于无 GPU 环境拉起 |
| `bench/` | 实验装置：轨迹生成、组态编排、指标汇总 |
| `calibrate/` | 代价表标定与漂移探查 |
| `survey/` | 现场测量与硬件现勘 |
| `deploy/` | 容器镜像与集群编排清单，kustomize 渲染 |
| `scripts/` | 拉起、演练、校验与例行脚本 |
| `docs/` | 设计文档、运维指南、日志与指标参考 |

| 编号 | 内容 |
|:--|:--|
| 1–3 | 整体介绍、架构、现场测量 |
| 4.x | 实验装置 bench，其中 4.4 是用户手册 |
| 5.x | 网关；6.x 代价表；7.x 最小块存储；8.x 传输引擎；9.x 决策服务 |
| 10.x | 重叠执行；11.x 分层预取；12.x 平台壳；13.x GDS 直连路径；14.x 非连续命中 |
| — | 每族 `.0` 是总览，`.1` 是设计，`.2` 是决策，`.3` 是测试 |

另有 `docs/OPERATIONS.md`、`docs/RELEASE.md`、`docs/logging.md`、`docs/metrics.md`、`docs/pitfalls.md`、`docs/TODO.md`。

## 范围与边界

| 范围之内 | 范围之外 |
|:--|:--|
| 按块判定命中，块口径对齐引擎 KV block，逐块在取回与重算之间裁决 | attention kernel 与量化实现（语义不同） |
| 三个决策时机：请求到达、块被逐出、块再活跃，各做一次判断 | 跨机张量并行与模型并行切分（语义不同） |
| 取回数据路径 TCP 与 RDMA 两条，路径开关装配期定一次 | KV 形态变换：压缩、量化、重排（语义不同） |
| 同主机 NVMe 直读（GDS / cuFile）作为独立模块提供 | 请求路由策略本身，网关只透传字段并执行确定性路由（上游负责） |
| 代价表 t1–t4 的标定、按版本加载与随机器更新 | 引擎调度器改写，只做前置跳过（上游负责） |
| 单机与集群部署，PD 分离拓扑下的 KV 交接 | 训练侧与 checkpoint 管理（不在链路） |
| 命中非连续时按块跳过驻留段、只重算缺失段 | 完整 KV 存储与传输体系的建设，复用成熟基础能力（不在链路） |
| 会话级策略 `pin`、`must_fetch`、`release` 的透传与执行 | 多网卡池化与多协议通用化（不在链路） |
| 对照、重叠、分层、非连续命中四类闸门实验装置 | 集合通信语义，不引入 NCCL（语义不同） |
| 决策不可用或超时退回重算，请求路径不阻塞 | 合同结算与 SLO 赔付（不在链路） |

## 许可证

KVFerry 按 Apache License 2.0 发布，许可证全文见 [LICENSE](LICENSE)。
