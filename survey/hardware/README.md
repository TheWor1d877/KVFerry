# hardware

采集这台机器的硬件参数，作为代价表的机器口径。

## 运行

```
python survey/hardware/collect.py
```

可选参数：`--out 目录`。

## 采集项

| 项 | 内容 |
|---|---|
| 主机 | 主机名、系统、内核、时间 |
| CPU | 型号、物理核、逻辑核 |
| 内存 | 总量 |
| GPU | 型号、显存、驱动、CUDA 版本、PCIe 链路代数与宽度、GPU 间拓扑 |
| PCIe | 显卡、网卡、存储控制器 |
| NVMe | 型号、容量 |
| GDS | GPU 直接读盘定档与逐级原因、模块信息、cufile 库缓存、设备节点序号 |
| 网卡 | 名称、MAC、速率、RoCE 能力 |

采不到的项写「未测」，不中断脚本。

## 结果

`survey/results/<主机名>/<时间戳>/hardware/hardware.json` 和 `hardware.md`。

`hardware.md` 直接读，`hardware.json` 给后续脚本取参数。

## 字段说明

- `pcie.link_gen` / `pcie.link_width`：GPU 当前协商到的 PCIe 代数与通道数。降级运行会显示比规格低的值。
- `topology`：`nvidia-smi topo -m` 的原始输出。PIX 表示 GPU 与网卡同桥，SYS 表示跨 CPU。
- `gds`：GPU 直接读盘定档与原因，接传输引擎共享探测模块（引入失败降级独立最小探测，只查模块、设备节点与库缓存三级）。`状态` 取四值：`可用` 表示定档 `gds`，直接读端到端可用；`compat 档` 表示定档 `compat`，驱动打开成功而 `is_gds_enabled` 为假；`缺失` 表示定档 `unavailable` 且原因指向确认缺失（模块未加载、无设备节点、无 cufile 库）；`未测` 表示定档 `unavailable` 但原因指向驱动打开或属性读取失败，或降级探测三级全过而驱动级判定未执行。`定档` 取 `gds`、`compat`、`unavailable` 三值，降级探测三级全过时为 null。`依据` 携逐级停级原因或探针事实。
- `nic.roce`：网卡是否暴露 RoCE 设备。