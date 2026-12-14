#!/usr/bin/env python3
"""PD 双池显存兜底路线：离线随机初始化一个极小 Qwen3 供 PD 双引擎使用。

不联网：权重随机初始化（Qwen3ForCausalLM 空壳按 config 参数建），tokenizer 与
chat 模板文件从 /home/howardhe/models/qwen3-1.7b 复制。产物目录
/home/howardhe/models/kvferry-pd-tiny，之后用 scripts/gen_model_spec.py 为该
目录生成 KV 口径，再改写 deploy/pd 的 spec.json 与 save-env.env。
"""
import json
import os
import shutil
import sys

SRC = os.environ.get("KVFERRY_TINY_SRC", os.path.expanduser("~/models/qwen3-1.7b"))
DST = os.environ.get("KVFERRY_TINY_DST", os.path.expanduser("~/models/kvferry-pd-tiny"))


def main() -> int:
    import torch
    from transformers import AutoConfig, AutoTokenizer
    from transformers.models.qwen3.modeling_qwen3 import Qwen3ForCausalLM

    base = AutoConfig.from_pretrained(SRC)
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

    torch.manual_seed(0)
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
