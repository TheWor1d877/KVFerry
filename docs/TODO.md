# TODO

## 需要双机与硬件实测
(thewor1d877)： [C] GDS 直连路径实现：先试真实 GDS 不通再降级 cuFile compat 模式，GDS 与 pinned 两条直连口径各自出实测数字

(thewor1d877)： [C] scheduler.py 出队闸门未加直连池槽检查，池满时 flush_sends 放回待发队列、块保持在飞由期限兜底，出队前置检查待优化。真机验收跑直连链路时回看池满频率：一次未满即关闭本条，频繁出现则按真机数据定改法。
