"""KVFerry 取回组件：传输引擎接收端与上游 connector 适配。"""

from .logging_setup import setup_logging

# 包导入即接入 vLLM 日志体系：各子模块 logger 经层级冒泡到此生效。
setup_logging()
