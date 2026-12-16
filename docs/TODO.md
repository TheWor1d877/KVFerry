# TODO

## 需要双机与硬件实测
(thewor1d877)： [C] GDS 直连路径实现：先试真实 GDS 不通再降级 cuFile compat 模式，GDS 与 pinned 两条直连口径各自出实测数字

(thewor1d877)： [C] scheduler.py 出队闸门未加直连池槽检查，池满时 flush_sends 放回待发队列、块保持在飞由期限兜底，出队前置检查待优化。真机验收跑直连链路时回看池满频率：一次未满即关闭本条，频繁出现则按真机数据定改法。

## 测试文件未落地

(thewor1d877)： [B] storage/internal/transfer/promote_test.go 未落地：升温搬运的远端到同主机落 NVMe、限速生效、期限超期撤读与完成事件字段四项场景缺契约测试，storage 侧升温接收端组件本身也未实现

(thewor1d877)： [B] connector/tests/integration/test_decision_local.py 未落地：Go 决策服务与 Python 客户端的双端回环缺集成测试，查询与回填往返、超时路径目前只有两侧各自的单测
