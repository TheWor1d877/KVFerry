# 流水线设计（CI / RELEASE）

> 本文档是三层流水线与手动 e2e 通道的设计占位与决策记录。L1 / L2 / L3 / DR 均已实现；
> 改动 CI 时先按本文档核对设计，有出入先更新本文档再动手。

## 总览

| 层 | 触发 | 内容 | 状态 |
|----|------|------|------|
| L1 | push 任意分支 / PR → main | lint + build + 单测（gateway + calibrate + connector 单进程回归） | ✅ 已实现 |
| L2 | push 到 main | L1 + 网关起服冒烟（`.github/workflows/main.yml`） | ✅ 已实现，e2e 实体扩容待定 |
| L3 | push tag `v*` | 对 tag commit 重跑 L2，通过后构建镜像并发布（`.github/workflows/release.yml`） | ✅ 已实现 |
| E2E-MP | `workflow_dispatch` 手动 | 多进程数据面 e2e（GPU runner 可选，无卡优雅跳过；`.github/workflows/e2e-multiproc.yml`） | ✅ 已实现 |
| DR | push 任意分支 | 重号检查：docs 编号唯一、CHANGELOG 版本标题唯一降序、deploy 镜像 tag 一致（`.github/workflows/check-dr.yml` + `scripts/check_dr.py`，规则见 `docs/RELEASE.md`） | ✅ 已实现 |

DR 独立于三层，不进 `CI / gate` 汇总，不做路径过滤——文档编号与版本号的重号在任何分支都可能引入，每次 push 全量检查。

范围约定：进 CI 自动卡点的有 `gateway/`（Go）、`calibrate/`（Python）与 `connector/`（单进程回归，不含 integration）。
`survey/`、`bench/`、`docs/`、`scripts/` 为调研/环境脚本，不进 CI 卡点。

## L1 现状（ci.yml）

- changes job（dorny/paths-filter）按路径拆分：`gateway/**` → go job，`calibrate/**` + `ruff.toml` → python job，`connector/**` → connector job；workflow 自身变更时全部强制跑。
- go job：build + vet + golangci-lint（v2.15.0，standard 默认集，配置在 `gateway/.golangci.yml`）+ `go test -race`。
- python job：ruff check（默认集 + B/I/UP，配置在根 `ruff.toml`）+ ruff format --check + pytest。
- connector job：装 torch CPU wheel 与 vllm（版本取自 `scripts/requirements.lock`）后跑 `pytest connector/tests --ignore=connector/tests/integration`，即单进程回归；integration 需引擎与 GPU，且默认 `KVFERRY_RUN_E2E=1` 才真跑，不进自动卡点。
- `gate` job（`if: always()`）汇总：skip 视为通过，failure/cancelled 视为失败。分支保护唯一 required check。
- 工具版本钉死：golangci-lint v2.15.0、ruff 0.17.6、pytest 9.2.0、Python 3.12、torch 2.14.0、vllm 0.34.0。

## L2 现状（main.yml）

- 触发：`push` 到 `main`，另支持 `workflow_dispatch` 与 `workflow_call`（供 L3 复用）。
- 结构：`verify` job 复用 L1（`uses: ./.github/workflows/ci.yml`），加 `smoke` job。
- smoke 实体：构建网关二进制，起一个本地假上游（`/health` 与任意路径都 200），起网关探活 `/health` 200，再经网关代理一次请求断言透传。calibrate 联通类 e2e 实体仍待定，定型时先更新本文档再回填 `main.yml`。
- 语义：事后验证（merge 后跑），红则 revert。main 的 required check 仍只挂 L1 的 `gate`。

## L3 现状（release.yml）

- 触发：push tag `vX.Y.Z`。
- 门禁（路径 C）：`verify` job 对 tag 指向的 commit 调用 `main.yml` 重跑 L2 全量验证；不通过 → workflow 失败，人工删 tag。
- 通过后 `release` job 执行：校验 tag 格式与 CHANGELOG 版本条目（无条目即失败，不空发版本）；构建三组件镜像（`--build-arg VERSION=<tag>` 注入二进制）推 GHCR `:vX.Y.Z`；kustomization `images:` 的 `newTag` 改写为 `@sha256` digest 后渲染 `install.yaml`（断言三处 digest 引用）；生成 `SHA256SUMS`；`gh release create` 建档，正文取 CHANGELOG 版本段落，附件传发布物。发布物形态与版本规则见 `docs/RELEASE.md`。

### 决策记录：为什么选路径 C

备选路径：A = main smoke 通过后给 commit 记 status，tag 时校验（省时间，但门禁是事后拒且要维护状态）；B = release 由 workflow_dispatch 触发、CI 检查后自己打 tag（门禁物理不可绕过，但改操作习惯）。
选 C 的理由：零状态、实现最简、无法作弊；e2e 时长在可接受范围内时重复跑的代价最小。
演进条件：若 e2e 时长超过约 30 分钟，重跑代价过高，届时评估演进到 A 或 B。

## 手动多进程 e2e 通道（e2e-multiproc.yml）

- 触发：仅 `workflow_dispatch`，不进自动门禁。
- Runner：`runner_labels` 输入为 JSON 数组，默认 `["ubuntu-latest"]`；有 GPU 的自建 runner 填如 `["self-hosted","gpu"]`。
- 硬件探测前置：`probe` job 跑 `nvidia-smi -L`，无卡输出说明并以 exit 0 结束（job 绿色）；`e2e` job 以探测输出为 ``if`` 条件，无卡自动跳过，不报错。
- 有卡实体：装 torch/vllm 后跑 `scripts/verify_multiproc_datapath.py`（HF 模型 id 自动下载），验证共享中转区 attach、数据面装配与装配回执回流。
- 与 L2/L3 的关系：多进程 e2e 不进 L2/L3 自动门禁，发布闸门仍只依赖 L1/L2 的确定性子集；GPU 资源不可控时手动触发，避免 tag 发布被硬件可用性卡住。

### 决策记录：分支工作流

双分支制（main + dev），单人仓库。main 与 dev 均通过 Rulesets 挂 `CI / gate` 为 required check，禁 force push / 禁删除；**不开 approval 要求**（GitHub 不允许 approve 自己的 PR，单人仓库会锁死）。合并方式 squash only。