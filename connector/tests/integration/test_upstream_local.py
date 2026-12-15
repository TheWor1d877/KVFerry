"""本机 vLLM 联调（可选）。

默认跳过。设 KVFERRY_RUN_E2E=1 且本机有足够显存时，起真实 vLLM 引擎并挂
KVFerryConnector，验证三件事：connector 能被 kv_connector_module_path 加载
并挂接进引擎；装配守卫通过后每条请求都触发一次命中查询（connector 确实被
调用）；未命中返回 (0, False) 不把请求卡在 WAITING_FOR_REMOTE_KVS。

命中取回与撤读在 test_hit_path_local.py 里验证。
"""

import os
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[3]
MODEL = Path("/home/howardhe/models/Qwen2.5-0.5B-Instruct")
# 128 个 token 覆盖 2 个 hash 块（vLLM 0.34 对该模型取 hash_block_size=64），
# 保证 Request.block_hashes 非空、命中查询会发生。
PROMPT_TOKEN_IDS = [100 + (index % 200) for index in range(128)]

pytestmark = [
    pytest.mark.skipif(
        os.environ.get("KVFERRY_RUN_E2E") != "1",
        reason="端到端验证默认关闭，设 KVFERRY_RUN_E2E=1 开启",
    ),
    pytest.mark.skipif(not MODEL.exists(), reason=f"模型目录不存在: {MODEL}"),
]


def _cuda_ready() -> bool:
    try:
        import torch
    except Exception:
        return False
    if not torch.cuda.is_available():
        return False
    # 0.5B 模型加 KV 缓存需要留出至少 5 GiB，显存不足时跳过。
    return torch.cuda.get_device_properties(0).total_memory >= 5 * 1024**3


class _MinimalFetch:
    """未命中验证的占位接收侧视图：只满足装配守卫，状态恒为在途。"""

    def block_bytes(self) -> int:
        return 4096

    def state(self, request_id: str, block_hash: str) -> str:
        return "pending"

    def data(self, block_hash: str) -> memoryview | None:
        return None


@pytest.mark.skipif(not _cuda_ready(), reason="无可用 CUDA 显存")
def test_engine_loads_connector_and_miss_does_not_block(monkeypatch):
    monkeypatch.setenv("VLLM_ENABLE_V1_MULTIPROCESSING", "0")
    monkeypatch.syspath_prepend(str(REPO / "connector"))

    from vllm import LLM, SamplingParams

    from kvferry_connector.upstream import _ASSEMBLY_HUB, reset_assembly_hub

    reset_assembly_hub()
    # 接齐装配守卫的最小装置：命中查询会真实发生，但块状态恒在途，
    # 查询返回全 miss，请求走本地计算。
    _ASSEMBLY_HUB.bind_transfer(registrar=lambda binding: None, fetch=_MinimalFetch())
    llm = LLM(
        model=str(MODEL),
        enforce_eager=True,
        gpu_memory_utilization=0.55,
        max_model_len=512,
        kv_transfer_config={
            "kv_connector": "KVFerryConnector",
            "kv_connector_module_path": "kvferry_connector.upstream",
            "kv_role": "kv_consumer",
            "kv_load_failure_policy": "recompute",
            "kv_connector_extra_config": {
                "model_identity": "Qwen/Qwen3-1.7B@r20261213",
            },
        },
    )
    outputs = llm.generate(
        [{"prompt_token_ids": PROMPT_TOKEN_IDS}],
        SamplingParams(max_tokens=8, temperature=0.0),
    )

    assert outputs
    assert outputs[0].outputs[0].text != ""
    # connector 确实被加载并挂接：装配中心里能拿到 scheduler 侧实例。
    connector = _ASSEMBLY_HUB.scheduler_connector
    assert connector is not None, "KVFerryConnector 未挂接进引擎"
    # connector 确实被调用：每条请求触发一次降级查询，返回全 miss。
    assert len(connector._lookup.calls) >= 1, "命中查询未发生"
    assert all(call for call in connector._lookup.calls)
    # 未命中路径没有留下任何登记，不把请求卡在等待状态。
    assert not connector._bindings
    # worker 侧 HBM 已绑定本进程装配中心（单进程模式）。
    assert _ASSEMBLY_HUB.worker_ready
