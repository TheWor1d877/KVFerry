#!/usr/bin/env python3
"""PD 双池显存兜底路线：离线随机初始化一个极小模型供 PD 双引擎使用。

不联网：权重随机初始化（空壳按 config 参数建），tokenizer 与 chat 模板文件从
/home/howardhe/models/qwen3-1.7b 复制。产物目录默认
/home/howardhe/models/kvferry-pd-tiny，之后用 scripts/gen_model_spec.py 为该
目录生成 KV 口径，再改写 deploy/pd 的 spec.json 与 save-env.env。

KVFERRY_TINY_ARCH=mla 时建 DeepseekV3ForCausalLM 极小模型（4.8 MLA 复制布局
装置）。MLA 维度取 DeepSeek-V3 原值 kv_lora_rank=512、qk_nope=128、qk_rope=64、
v_head=128：解码侧 head_size = kv_lora_rank + qk_rope = 576，落在
MLACommonBackend.get_supported_head_sizes 的 [320, 512, 576]；预填侧
(128, 64, 128) 在 FlashAttnPrefillBackend.supports_mla_dimensions 白名单内。
把 kv_lora_rank 缩到 64 一档会让 head_size=128 过不了第一道校验，A100 装置
因此整轮作废，MLA 维度只缩 hidden/heads/layers/intermediate，不缩 MLA 四键。
"""
import json
import os
import shutil
import sys

SRC = os.environ.get("KVFERRY_TINY_SRC", os.path.expanduser("~/models/qwen3-1.7b"))
ARCH = os.environ.get("KVFERRY_TINY_ARCH", "qwen3")
DST = os.environ.get("KVFERRY_TINY_DST", os.path.expanduser(
    "~/models/kvferry-tiny-mla576" if ARCH == "mla" else "~/models/kvferry-pd-tiny"))


def main() -> int:
    import torch
    from transformers import AutoConfig

    base = AutoConfig.from_pretrained(SRC)
    torch.manual_seed(0)
    if ARCH == "mla":
        from transformers import DeepseekV3Config
        from transformers.models.deepseek_v3.modeling_deepseek_v3 import (
            DeepseekV3ForCausalLM,
        )

        cfg = DeepseekV3Config(
            vocab_size=base.vocab_size,
            hidden_size=int(os.environ.get("KVFERRY_TINY_HIDDEN", "384")),
            num_hidden_layers=int(os.environ.get("KVFERRY_TINY_LAYERS", "2")),
            num_attention_heads=int(os.environ.get("KVFERRY_TINY_HEADS", "8")),
            num_key_value_heads=1,
            intermediate_size=int(os.environ.get("KVFERRY_TINY_INTERMEDIATE", "768")),
            kv_lora_rank=512,
            qk_nope_head_dim=128,
            qk_rope_head_dim=64,
            v_head_dim=128,
            tie_word_embeddings=True,
        )
        print("tiny mla config:", json.dumps({
            "layers": cfg.num_hidden_layers, "hidden": cfg.hidden_size,
            "heads": cfg.num_attention_heads,
            "kv_lora_rank": cfg.kv_lora_rank, "qk_nope": cfg.qk_nope_head_dim,
            "qk_rope": cfg.qk_rope_head_dim, "v_head": cfg.v_head_dim,
            "head_size": cfg.kv_lora_rank + cfg.qk_rope_head_dim,
            "vocab": cfg.vocab_size,
        }))
        model = DeepseekV3ForCausalLM(cfg).to(torch.bfloat16)
    else:
        from transformers.models.qwen3.modeling_qwen3 import Qwen3ForCausalLM

        cfg = AutoConfig.from_pretrained(SRC)
        cfg.num_hidden_layers = int(os.environ.get("KVFERRY_TINY_LAYERS", "2"))
        cfg.layer_types = ["full_attention"] * cfg.num_hidden_layers
        cfg.hidden_size = int(os.environ.get("KVFERRY_TINY_HIDDEN", "384"))
        cfg.num_attention_heads = int(os.environ.get("KVFERRY_TINY_HEADS", "8"))
        cfg.num_key_value_heads = int(os.environ.get("KVFERRY_TINY_KV_HEADS", "2"))
        cfg.head_dim = int(os.environ.get("KVFERRY_TINY_HEAD_DIM", "64"))
        cfg.intermediate_size = int(os.environ.get("KVFERRY_TINY_INTERMEDIATE", "768"))
        cfg.tie_word_embeddings = True
        print("tiny config:", json.dumps({
            "layers": cfg.num_hidden_layers, "hidden": cfg.hidden_size,
            "heads": cfg.num_attention_heads, "kv_heads": cfg.num_key_value_heads,
            "head_dim": cfg.head_dim, "intermediate": cfg.intermediate_size,
            "vocab": cfg.vocab_size, "dtype": str(base.torch_dtype),
        }))
        model = Qwen3ForCausalLM(cfg).to(torch.bfloat16)
    os.makedirs(DST, exist_ok=True)
    model.save_pretrained(DST, safe_serialization=True)

    for fname in ("tokenizer.json", "tokenizer_config.json", "vocab.json",
                  "merges.txt", "generation_config.json"):
        src = os.path.join(SRC, fname)
        if os.path.exists(src):
            shutil.copy2(src, os.path.join(DST, fname))
    print("saved to", DST, "files:", sorted(os.listdir(DST)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
