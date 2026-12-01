# CHANGELOG

## 未发布

- 新增 docs/CLI-CONFIG.md：三组件启动参数与配置文档
- 新增 docs/RELEASE.md：版本规则、镜像与发布物约定、L2/L3 流水线最终形态
- 发布流水线：新增 L2 全量验证 main.yml 与 L3 tag 门禁发布 release.yml，L1 CI 支持被复用
- 发布物：新增 gateway 镜像 Dockerfile、gateway 部署清单与 deploy/kustomization.yaml，三组件二进制经 `-ldflags -X main.version` 注入版本号并在启动日志输出