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
| L2 | push 到 main | L1 + 全量 e2e/smoke + kind mock 副本 overlay 全流程，红则 revert |
| L3 | push tag `v*` | 对 tag commit 重跑 L2 全量验证，通过后构建并发布 |

## 手动验证通道

本节收两类手动验证：真实 vLLM 多进程数据面验证与 GPU 集群全流程发版验收，两者共用有 GPU 才跑、无卡优雅跳过的口径。

真实 vLLM 多进程形态的数据面链路验证走手动通道，不进自动门禁：

- 入口：GitHub Actions → `E2E Multi-Process` → Run workflow。
- Runner：`runner_labels` 填 JSON 数组。默认 `["ubuntu-latest"]`（无 GPU）；有 GPU 的自建 runner 填如 `["self-hosted","gpu"]`。
- 硬件探测：`nvidia-smi -L` 无卡时输出说明并优雅退出（exit 0，workflow 显示成功），e2e job 自动跳过，不报错。
- 有卡时执行 `scripts/verify_multiproc_datapath.py`，模型 `Qwen/Qwen2.5-0.5B-Instruct` 由 vLLM 自动下载，验证共享中转区 attach、数据面装配与装配回执回流。
- 本地一键复跑：`source .venv/bin/activate && python scripts/verify_multiproc_datapath.py`。

GPU kind 全流程属发版验收。kind 集群按顺序配 GPU 透传：节点容器挂 /dev/nvidia* 与驱动库，装 nvidia device plugin，副本 Pod 声明 nvidia.com/gpu 资源，节点挂载传播用 rslave；配完 apply `install.yaml`，跑四组件 TCP/RDMA 全流程。kind 集群 mock 副本 overlay 的四组件全流程为日常验证口径，不占发版门禁。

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

- GHCR 三个 package 首次推送自动创建，发布前改为 Public；仓库 public 不等于 package public，package 不是 Public 时外部装机拉镜像失败。
- 推送方需要 `packages: write` 权限，Release 建档另需 `contents: write`。
- 集群版本 Kubernetes 1.28 及以上；namespace `kvferry` 需预先创建。