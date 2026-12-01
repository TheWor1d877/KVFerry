# CHANGELOG

## 未发布

## [v0.1.0] - 2026-12-01

- 首个发布版本：存储节点（KVCache 段存储、心跳清单与审计）、决策服务（仲裁、升温、退回与保留）、网关（上游聚合 HTTP 入口）三组件
- 传输引擎 Python connector：TCP 数据通道、档位控制律、层间流水预取与观测层接线
- 代价表库装载与标定装置（calibrate）：探针、漂移与开销异常九键配置
- 发布流水线：L1 快速 CI、L2 全量验证、L3 tag 门禁发布；发布物为三组件 GHCR 镜像与 `@sha256` digest 渲染的 install.yaml
- 文档：docs/CLI-CONFIG.md 组件启动参数与配置、docs/RELEASE.md 版本规则与发布约定