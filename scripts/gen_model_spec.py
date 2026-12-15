#!/usr/bin/env python3
"""模型 KV 口径生成器：从模型 config.json 或显式结构参数推算 KV 口径，输出三件套。

三件套：存储节点 spec-file JSON、决策 FORM 环境变量、connector 写块通路七键
环境变量。--format configmap 输出可直接 kubectl apply 的写块通路七键 ConfigMap
（引擎容器 envFrom 注入形态）。无网络依赖，纯标准库实现，本地缓存的 config.json
与手工参数两种输入都能离线运行。

算式：bytes_per_token = num_key_value_heads × head_dim × dtype 字节数 × 2
（K 与 V 各一份）× num_hidden_layers，block_bytes = bytes_per_token ×
block_tokens。MLA 布局（config 带 kv_lora_rank 与 qk_rope_head_dim）单
latent 存放，算式取 (kv_lora_rank + qk_rope_head_dim) × dtype 字节数 ×
num_hidden_layers，KV 头数按 1 计。Qwen3-1.7B 算例（8 × 128 × 2 × 2 =
4096 B/token/层，28 层）与 bench/config.py 档位表 S 档逐值一致，一致性由
scripts/test_gen_model_spec.py 断言。

用法：
  python3 scripts/gen_model_spec.py Qwen/Qwen3-1.7B
  python3 scripts/gen_model_spec.py ~/models/qwen3-1.7b --format configmap
  python3 scripts/gen_model_spec.py --layers 28 --kv-heads 8 --head-dim 128 --dtype fp16
  python3 scripts/gen_model_spec.py --verify-deploy   # 部署前校验仓库清单口径一致
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

# KV 精度到单值字节数的映射：bytes_per_token 算式的 dtype 字节数取这里。
DTYPE_BYTES = {"fp16": 2, "bf16": 2, "fp32": 4, "fp8": 1}

# connector 写块通路七键环境变量名（与 connector/kvferry_connector/config.py
# 的 SAVE_ENV_KEYS 键集一致，并发与超时按 D143 缺省注入）。
PUT_KV_ENABLED_ENV = "KVFERRY_PUT_KV_ENABLED"
KV_SPEC_BLOCK_BYTES_ENV = "KVFERRY_KV_SPEC_BLOCK_BYTES"
KV_SPEC_PRECISION_ENV = "KVFERRY_KV_SPEC_PRECISION"
KV_SPEC_BYTES_PER_TOKEN_ENV = "KVFERRY_KV_SPEC_BYTES_PER_TOKEN"
KV_SPEC_ALIGNMENT_PAD_ENV = "KVFERRY_KV_SPEC_ALIGNMENT_PAD"
PUT_KV_CONCURRENCY_ENV = "KVFERRY_PUT_KV_CONCURRENCY"
PUT_KV_TIMEOUT_ENV = "KVFERRY_PUT_KV_TIMEOUT_MS"
FORM_BLOCK_BYTES_ENV = "KVFERRY_DECISION_FORM_BLOCK_BYTES"
FORM_BYTES_PER_TOKEN_ENV = "KVFERRY_DECISION_FORM_BYTES_PER_TOKEN"
FORM_KV_PRECISION_ENV = "KVFERRY_DECISION_FORM_KV_PRECISION"
FORM_ALIGNMENT_PAD_ENV = "KVFERRY_DECISION_FORM_ALIGNMENT_PAD"

# 站点键一致性校验的 decision 段键集（D305、D306 落点）：表库根、决策记录与三张
# 事件表落盘路径、直连定档声明，base 与 mock 两份 decision 段逐键同值。
SITE_ENV_KEYS = (
    "KVFERRY_COST_TABLE_ROOT",
    "KVFERRY_DECISION_RECORD_PATH",
    "KVFERRY_DECISION_FALLBACK_EVENT_PATH",
    "KVFERRY_DECISION_PROMISE_EVENT_PATH",
    "KVFERRY_DECISION_RETENTION_EVENT_PATH",
    "KVFERRY_DECISION_DIRECT_MODE",
)

# 部署清单口径校验（--verify-deploy）的缺省模型：真副本集群部署引擎模型，
# 与 deploy/ 下七处落点的生成口径同源。
DEFAULT_DEPLOY_MODEL = "Qwen/Qwen3-1.7B"

# --verify-deploy 的落点数：口径四项落在 base 集群段 storage 的 spec.json、
# base 与 real 的写块通路五键、base 与 mock 集群段 decision 的 FORM 四键、mock
# 副本 configmap 的块字节；站点键一致性落在 base 与 mock 的 decision 段（表库根、
# 事件落盘路径、直连定档声明）、real 的引擎表库根、三份网关段 config.yaml 的
# drill.events_path、存储两角色模板的 auth_tokens_file、引擎
# kv-transfer-config.json 的模型身份三键、直连开关与 storage_token、决策
# Deployment 的管理端点 Secret 名。
DEPLOY_VERIFY_TARGET_COUNT = 16
# 决策管理端点 token 的 Secret 名（D315）：rpc-token 与 admin-token 同在此 Secret。
DECISION_ADMIN_SECRET = "kvferry-decision-rpc"

REPO_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_BLOCK_TOKENS = 64
DEFAULT_ALIGNMENT_PAD = 0
DEFAULT_CONCURRENCY = 2
DEFAULT_TIMEOUT_MS = 5000

MODEL_ROOT = Path.home() / "models"
MODELSCOPE_ROOT = Path.home() / ".cache" / "modelscope" / "hub"
HUGGINGFACE_ROOT = Path.home() / ".cache" / "huggingface" / "hub"

USAGE_MODEL_HINT = (
    "模型输入三选一：本地 config.json 路径、模型目录路径、模型名"
    "（在 ~/models 与 modelscope/huggingface 缓存中按名发现）；"
    "缓存里没有时用 --layers/--kv-heads/--head-dim/--dtype 手工参数"
)


def compute_spec(
    layers: int,
    kv_heads: int,
    head_dim: int,
    dtype: str,
    block_tokens: int,
    alignment_pad: int,
    mla: bool = False,
) -> dict[str, object]:
    """按算式推算单模型 KV 口径，返回携带结构参数与四个口径数字的字典。

    mla=True 时 KV 缓存按单 latent 存放（K 与 V 共用同一份压缩向量），
    bytes_per_token 不再乘 2，head_dim 取 kv_lora_rank + qk_rope_head_dim。
    """
    if dtype not in DTYPE_BYTES:
        raise ValueError(f"未知精度 {dtype!r}（取值 {'/'.join(DTYPE_BYTES)}）")
    for name, value in (
        ("层数 layers", layers),
        ("KV 头数 kv_heads", kv_heads),
        ("头维度 head_dim", head_dim),
        ("块 token 数 block_tokens", block_tokens),
        ("对齐修正 alignment_pad", alignment_pad),
    ):
        if value < 0 or (name != "对齐修正 alignment_pad" and value == 0):
            raise ValueError(f"{name} 必须为正整数，got {value}")
    kv_copies = 1 if mla else 2
    bytes_per_token = layers * kv_heads * head_dim * DTYPE_BYTES[dtype] * kv_copies
    return {
        "layers": layers,
        "kv_heads": kv_heads,
        "head_dim": head_dim,
        "dtype": dtype,
        "mla": mla,
        "bytes_per_token": bytes_per_token,
        "block_tokens": block_tokens,
        "block_bytes": bytes_per_token * block_tokens,
        "precision": dtype,
        "alignment_pad": alignment_pad,
    }


def model_slug(model: str) -> str:
    """模型名归一化为目录匹配片段：Qwen/Qwen3-1.7B → qwen3-1.7b。"""
    return model.rstrip("/").rpartition("/")[2].strip().lower()


def _config_candidates(model: str) -> list[Path]:
    """按模型名收集各缓存根下的 config.json 候选（存在与否不限，排序后逐个试）。"""
    slug = model_slug(model)
    if not slug:
        return []
    roots: list[Path] = [
        MODEL_ROOT / slug / "config.json",
    ]
    patterns = [
        (
            MODELSCOPE_ROOT,
            (
                "*/config.json",
                "*/*/config.json",
                "models/*/*/config.json",
                "models/*/*/*/config.json",
            ),
        ),
        (HUGGINGFACE_ROOT, ("models--*/snapshots/*/config.json",)),
    ]
    for root, globs in patterns:
        for pattern in globs:
            for path in sorted(root.glob(pattern)):
                parts = [part.lower() for part in path.parts]
                if any(part == slug or part.endswith(slug) for part in parts):
                    roots.append(path)
    return roots


def load_model_config(model: str) -> tuple[dict, Path]:
    """读模型 config.json：路径直取，模型名按缓存根发现；找不到报错退出。

    返回 (config 字典, config.json 路径)。目录输入取目录下 config.json，
    文件输入直接读。
    """
    path = Path(model).expanduser()
    if path.is_dir():
        path = path / "config.json"
    if not path.exists():
        candidates = _config_candidates(model)
        path = candidates[0] if candidates else path
    if not path.exists():
        raise FileNotFoundError(f"找不到模型 config：{model}；{USAGE_MODEL_HINT}")
    with open(path, encoding="utf-8") as handle:
        config = json.load(handle)
    return config, path


def spec_from_model_config(
    config: dict,
    dtype: str,
    block_tokens: int,
    alignment_pad: int,
) -> dict[str, object]:
    """从 config.json 结构字段取参数后走统一算式；字段缺失逐名报错。

    config 带 kv_lora_rank 与 qk_rope_head_dim 时按 MLA 布局取参：
    head_dim = kv_lora_rank + qk_rope_head_dim，KV 头数按 1 计，单 latent
    不乘 2。head_dim 缺失时按 hidden_size 除以 num_attention_heads 推算
    （头维度未显式声明的模型走该口径）。
    """
    layers = config.get("num_hidden_layers")
    kv_lora_rank = config.get("kv_lora_rank")
    qk_rope = config.get("qk_rope_head_dim")
    if kv_lora_rank and qk_rope:
        return compute_spec(
            int(layers), 1, int(kv_lora_rank) + int(qk_rope),
            dtype, block_tokens, alignment_pad, mla=True,
        )
    kv_heads = config.get("num_key_value_heads")
    head_dim = config.get("head_dim")
    if head_dim is None:
        hidden_size = config.get("hidden_size")
        attention_heads = config.get("num_attention_heads")
        if hidden_size and attention_heads:
            head_dim = hidden_size // attention_heads
    missing = [
        name
        for name, value in (
            ("num_hidden_layers", layers),
            ("num_key_value_heads", kv_heads),
            ("head_dim", head_dim),
        )
        if not value
    ]
    if missing:
        raise ValueError(
            f"config.json 缺少结构字段：{', '.join(missing)}；"
            "缺失时改用 --layers/--kv-heads/--head-dim 手工参数"
        )
    return compute_spec(
        int(layers), int(kv_heads), int(head_dim), dtype, block_tokens, alignment_pad
    )


def spec_file_json(spec: dict[str, object]) -> str:
    """存储节点 spec-file 内容（--spec-file 参数指向的 JSON 文件正文）。"""
    return json.dumps(
        {
            "block_bytes": spec["block_bytes"],
            "kv_precision": spec["precision"],
            "bytes_per_token": spec["bytes_per_token"],
            "alignment_pad": spec["alignment_pad"],
        },
        ensure_ascii=False,
    )


def form_env_lines(spec: dict[str, object]) -> list[str]:
    """决策 FORM 形态两键环境变量行（kvferry-decision 启动环境）。"""
    return [
        f"{FORM_BLOCK_BYTES_ENV}={spec['block_bytes']}",
        f"{FORM_BYTES_PER_TOKEN_ENV}={spec['bytes_per_token']}",
    ]


def save_env_lines(spec: dict[str, object]) -> list[str]:
    """connector 写块通路七键环境变量行（引擎容器 envFrom 注入口径）。"""
    return [
        f"{PUT_KV_ENABLED_ENV}=true",
        f"{KV_SPEC_BLOCK_BYTES_ENV}={spec['block_bytes']}",
        f"{KV_SPEC_PRECISION_ENV}={spec['precision']}",
        f"{KV_SPEC_BYTES_PER_TOKEN_ENV}={spec['bytes_per_token']}",
        f"{KV_SPEC_ALIGNMENT_PAD_ENV}={spec['alignment_pad']}",
        f"{PUT_KV_CONCURRENCY_ENV}={DEFAULT_CONCURRENCY}",
        f"{PUT_KV_TIMEOUT_ENV}={DEFAULT_TIMEOUT_MS}",
    ]


CONFIGMAP_HEADER_TEMPLATE = (
    "# 写块通路七键（D143、D221）：ConfigMap 键名即容器环境变量名，经\n"
    "# envFrom 注入引擎容器；connector 侧解析键名与键集见\n"
    "# connector/kvferry_connector/config.py 的 SAVE_ENV_KEYS 与 upstream 的\n"
    "# _SAVE_CFG_KEYS，两处同键集。本文件是生成物，生成命令：\n"
    "#   python3 scripts/gen_model_spec.py <模型名或config.json路径> --format configmap\n"
    "# 口径四项与存储节点 spec 逐项一致（D44）：块字节 {block_bytes}、精度\n"
    "# {precision}、每 token 字节 {bytes_per_token}、对齐修正 {alignment_pad}。\n"
    "# 手工编辑会在下次生成时被覆盖；部署前跑\n"
    "# python3 scripts/gen_model_spec.py --verify-deploy 校验仓库清单口径一致。\n"
)


def render_configmap(spec: dict[str, object], name: str, namespace: str) -> str:
    """渲染写块通路七键 ConfigMap YAML 完整文件（含注释头）：kubectl apply 后
    经 envFrom 注入引擎容器七键。"""
    header = CONFIGMAP_HEADER_TEMPLATE.format(
        block_bytes=spec["block_bytes"],
        precision=spec["precision"],
        bytes_per_token=spec["bytes_per_token"],
        alignment_pad=spec["alignment_pad"],
    )
    lines = [
        "apiVersion: v1",
        "kind: ConfigMap",
        "metadata:",
        f"  name: {name}",
        f"  namespace: {namespace}",
        "data:",
    ]
    for line in save_env_lines(spec):
        key, value = line.split("=", 1)
        lines.append(f'  {key}: "{value}"')
    return header + "\n".join(lines) + "\n"


def render_json(spec: dict[str, object]) -> str:
    """渲染三件套文本输出：spec-file JSON、决策 FORM 两键、connector 七键。"""
    return (
        "# 存储节点 spec-file（写入文件后经 kvferry-storage --spec-file 指向）\n"
        f"{spec_file_json(spec)}\n"
        "\n"
        "# 决策 FORM 环境变量（kvferry-decision 启动环境）\n"
        + "\n".join(form_env_lines(spec))
        + "\n"
        "\n"
        "# connector 写块通路七键环境变量（引擎容器 envFrom 或 export）\n"
        + "\n".join(save_env_lines(spec))
        + "\n"
    )


def _read_text(path: Path, diffs: list[str]) -> str | None:
    try:
        return path.read_text(encoding="utf-8")
    except OSError:
        diffs.append(f"{path}: 文件缺失，无法校验")
        return None


def _single_match(
    pattern: str,
    text: str,
    path: Path,
    label: str,
    diffs: list[str],
    flags: int = 0,
) -> str | None:
    found = re.findall(pattern, text, flags=flags)
    if len(found) != 1:
        diffs.append(f"{path}: {label} 匹配到 {len(found)} 处，期望 1 处")
        return None
    return found[0]


def _env_key_values(text: str) -> dict[str, str]:
    """解析 KEY=value 行文本（envs 生成器输入形态）为键值字典，忽略注释与空行。"""
    found: dict[str, str] = {}
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        key, sep, value = stripped.partition("=")
        if sep:
            found[key.strip()] = value
    return found


def verify_deploy_values(spec: dict[str, object], deploy_dir: Path) -> list[str]:
    """比对仓库部署清单的口径数字与推算值，返回差异描述列表（空列表为一致）。

    口径四项落点：base 集群段 storage 的 spec.json 四项与写块通路五键、base 与
    real 集群段 storage 的写块通路五键、base 与 mock 集群段 decision 的 FORM
    四键（CHUNKED 是形态开关，不在口径校验范围）、mock overlay 副本 ConfigMap
    的 block_bytes。站点键一致性落点：base 与 mock decision 段的表库根、事件
    落盘路径与直连定档声明同值且声明取 disabled，real 引擎表库根与决策侧同值，
    三份网关段 config.yaml 的 drill.events_path 键在位，存储两角色模板的
    auth_tokens_file 同值，引擎 kv-transfer-config.json 的直连开关写 false、
    storage_token 键在位、model_identity 键在位且名字段等于 Qwen/Qwen3-1.7B、
    修订号非空，决策 Deployment 的管理端点 token 引 kvferry-decision-rpc。
    文件缺失或键匹配异常都记差异，不静默跳过。
    """
    diffs: list[str] = []
    block_bytes = int(spec["block_bytes"])
    bytes_per_token = int(spec["bytes_per_token"])
    precision = str(spec["precision"])
    alignment_pad = int(spec["alignment_pad"])
    spec_expect = {
        "block_bytes": str(block_bytes),
        "kv_precision": precision,
        "bytes_per_token": str(bytes_per_token),
        "alignment_pad": str(alignment_pad),
    }
    save_env_expect = {
        KV_SPEC_BLOCK_BYTES_ENV: str(block_bytes),
        KV_SPEC_PRECISION_ENV: precision,
        KV_SPEC_BYTES_PER_TOKEN_ENV: str(bytes_per_token),
        KV_SPEC_ALIGNMENT_PAD_ENV: str(alignment_pad),
        PUT_KV_TIMEOUT_ENV: str(DEFAULT_TIMEOUT_MS),
    }
    form_expect = {
        FORM_BLOCK_BYTES_ENV: str(block_bytes),
        FORM_BYTES_PER_TOKEN_ENV: str(bytes_per_token),
        FORM_KV_PRECISION_ENV: precision,
        FORM_ALIGNMENT_PAD_ENV: str(alignment_pad),
    }

    # base 与 mock 两份 decision 段键文件：real 的 decision 段生成器引用 base
    # 文件，单写点在 base；FORM 键同口径，表库根、事件落盘路径与直连定档声明
    # 以 base 为基准逐键比对同值（D305 落点、D306 落点）。
    site_benchmark: dict[str, str] = {}
    for index, rel_parts in enumerate(
        (
            ("cluster", "decision.env"),
            ("overlays", "mock", "cluster", "decision.env"),
        )
    ):
        path = deploy_dir.joinpath(*rel_parts)
        text = _read_text(path, diffs)
        if text is None:
            continue
        found = _env_key_values(text)
        for env_name, expected in form_expect.items():
            actual = found.get(env_name)
            if actual is None:
                diffs.append(f"{path}: 缺少键 {env_name}")
            elif actual != expected:
                diffs.append(f"{path}: {env_name} 为 {actual}，期望 {expected}")
        for env_name in SITE_ENV_KEYS:
            actual = found.get(env_name)
            if actual is None:
                diffs.append(f"{path}: 缺少键 {env_name}")
            elif index == 0:
                site_benchmark[env_name] = actual
            elif site_benchmark.get(env_name) != actual:
                diffs.append(
                    f"{path}: {env_name} 为 {actual}，期望 {site_benchmark.get(env_name)}"
                )
    # 直连定档部署口径（D306）：决策侧声明取 disabled，三侧部署取值全关。
    declared = site_benchmark.get("KVFERRY_DECISION_DIRECT_MODE")
    if declared is not None and declared != "disabled":
        diffs.append(
            "cluster/decision.env: KVFERRY_DECISION_DIRECT_MODE 为 "
            f"{declared}，期望 disabled"
        )

    # base 集群段 storage 的 spec.json：本地与远端两角色渲染共用同一写点。
    path = deploy_dir / "cluster" / "storage" / "spec.json"
    text = _read_text(path, diffs)
    if text is not None:
        found = dict(
            re.findall(r'"([a-z_]+)":\s*"?([^"\s,]+)"?', text, flags=re.MULTILINE)
        )
        for key, expected in spec_expect.items():
            actual = found.get(key)
            if actual is None:
                diffs.append(f"{path}: 缺少键 {key}")
            elif actual != expected:
                diffs.append(f"{path}: spec.json 的 {key} 为 {actual}，期望 {expected}")

    # base 与 real 两份写块通路键文件：mock 的 storage 段生成器引用 base 文件，
    # 单写点在 base；real 追加引擎三键，口径五键同校验，引擎表库根与决策侧
    # 基准同值（D305 落点）。
    for rel_parts in (
        ("cluster", "storage", "save-env.env"),
        ("overlays", "real", "cluster", "storage", "save-env.env"),
    ):
        path = deploy_dir.joinpath(*rel_parts)
        text = _read_text(path, diffs)
        if text is None:
            continue
        found = _env_key_values(text)
        expected_envs = dict(save_env_expect)
        if "overlays" in rel_parts:
            expected_envs["KVFERRY_CONNECTOR_COST_TABLE_ROOT"] = site_benchmark.get(
                "KVFERRY_COST_TABLE_ROOT"
            )
        for env_name, expected in expected_envs.items():
            actual = found.get(env_name)
            if actual is None:
                diffs.append(f"{path}: 缺少键 {env_name}")
            elif expected is not None and actual != expected:
                diffs.append(f"{path}: {env_name} 为 {actual}，期望 {expected}")

    path = deploy_dir / "overlays" / "mock" / "replica-mock-configmap.yaml"
    text = _read_text(path, diffs)
    if text is not None:
        raw = _single_match(
            r"^\s*block_bytes:\s*(\d+)\s*$",
            text,
            path,
            "config.yaml 的 block_bytes",
            diffs,
            flags=re.MULTILINE,
        )
        if raw is not None and int(raw) != block_bytes:
            diffs.append(
                f"{path}: config.yaml 的 block_bytes 为 {raw}，期望 {block_bytes}"
            )

    # 三份网关段 config.yaml 的 drill.events_path 键在位（D204 落点）；值随装置
    # 形态不同，不比同值。
    for rel_parts in (
        ("cluster", "gateway", "config.yaml"),
        ("overlays", "mock", "cluster", "gateway", "config.yaml"),
        ("overlays", "real", "cluster", "gateway", "config.yaml"),
    ):
        path = deploy_dir.joinpath(*rel_parts)
        text = _read_text(path, diffs)
        if text is None:
            continue
        if not re.search(r"^\s*events_path:\s*\S+", text, flags=re.MULTILINE):
            diffs.append(f"{path}: 缺少 drill.events_path 键")

    # 存储两角色模板的 token 白名单文件路径同值（D283 落点）：token 值走
    # Secret，配置面唯一写点是模板键。
    auth_tokens_file = None
    for name in ("config-local.yaml", "config-remote.yaml"):
        path = deploy_dir / "cluster" / "storage" / name
        text = _read_text(path, diffs)
        if text is None:
            continue
        found = re.search(r"^auth_tokens_file:\s*(\S+)\s*$", text, flags=re.MULTILINE)
        if not found:
            diffs.append(f"{path}: 缺少 auth_tokens_file 键")
            continue
        if auth_tokens_file is None:
            auth_tokens_file = found.group(1)
        elif auth_tokens_file != found.group(1):
            diffs.append(
                f"{path}: auth_tokens_file 为 {found.group(1)}，期望 {auth_tokens_file}"
            )

    # 引擎 kv-transfer-config.json（D306、D283、D322 落点）：模型身份键在位、
    # 名字段取部署引擎模型、修订号非空；直连开关写 false；storage_token 键在位
    # （空值合法，部署经 Secret 回填）。
    path = (
        deploy_dir
        / "overlays"
        / "real"
        / "cluster"
        / "storage"
        / "kv-transfer-config.json"
    )
    text = _read_text(path, diffs)
    if text is not None:
        found = dict(re.findall(r'"([a-z_]+)":\s*("[^"]*"|[^,\s}]+)', text))
        identity = found.get("model_identity", "").strip('"')
        if "model_identity" not in found:
            diffs.append(f"{path}: 缺少键 model_identity")
        else:
            identity_name, separator, identity_revision = identity.rpartition("@")
            if not separator:
                diffs.append(
                    f"{path}: model_identity 为 {identity}，期望 name@revision 形式"
                )
            else:
                if identity_name != DEFAULT_DEPLOY_MODEL:
                    diffs.append(
                        f"{path}: model_identity 名字为 {identity_name}，"
                        f"期望 {DEFAULT_DEPLOY_MODEL}"
                    )
                if not identity_revision:
                    diffs.append(f"{path}: model_identity 修订号为空")
        direct = found.get("direct_read_enabled", "").strip('"')
        if "direct_read_enabled" not in found:
            diffs.append(f"{path}: 缺少键 direct_read_enabled")
        elif direct != "false":
            diffs.append(
                f"{path}: direct_read_enabled 为 {found['direct_read_enabled']}，期望 false"
            )
        if "storage_token" not in found:
            diffs.append(f"{path}: 缺少键 storage_token")

    # 决策管理端点 token 的 Secret 引用（D315 落点）：Deployment 的
    # KVFERRY_DECISION_ADMIN_TOKEN 引 kvferry-decision-rpc，token 值在 Secret 里。
    path = deploy_dir / "decision-deployment.yaml"
    text = _read_text(path, diffs)
    if text is not None:
        found = re.search(
            r"name:\s*KVFERRY_DECISION_ADMIN_TOKEN\s*\n\s*valueFrom:\s*\n"
            r"\s*secretKeyRef:\s*\n\s*name:\s*(\S+)",
            text,
        )
        if not found:
            diffs.append(f"{path}: 缺少 KVFERRY_DECISION_ADMIN_TOKEN 的 secretKeyRef name")
        elif found.group(1) != DECISION_ADMIN_SECRET:
            diffs.append(
                f"{path}: secretKeyRef name 为 {found.group(1)}，期望 {DECISION_ADMIN_SECRET}"
            )

    return diffs


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="模型 KV 口径生成器：输出 spec-file JSON、决策 FORM 环境变量与 connector 七键环境变量三件套",
    )
    parser.add_argument(
        "model",
        nargs="?",
        default=None,
        help="模型名或 config.json、模型目录路径（与手工参数二选一）",
    )
    parser.add_argument(
        "--layers", type=int, default=None, help="层数 num_hidden_layers"
    )
    parser.add_argument(
        "--kv-heads", type=int, default=None, help="KV 头数 num_key_value_heads"
    )
    parser.add_argument("--head-dim", type=int, default=None, help="头维度 head_dim")
    parser.add_argument(
        "--dtype",
        choices=sorted(DTYPE_BYTES),
        default="fp16",
        help="KV 精度（bytes_per_token 算式的 dtype 字节数取值），缺省 fp16",
    )
    parser.add_argument(
        "--block-tokens",
        type=int,
        default=DEFAULT_BLOCK_TOKENS,
        help=f"块 token 数，缺省 {DEFAULT_BLOCK_TOKENS}",
    )
    parser.add_argument(
        "--alignment-pad",
        type=int,
        default=DEFAULT_ALIGNMENT_PAD,
        help=f"对齐修正字节，缺省 {DEFAULT_ALIGNMENT_PAD}",
    )
    parser.add_argument(
        "--format",
        choices=("json", "spec-file", "configmap"),
        default="json",
        help=(
            "输出形态：json 为三件套文本，spec-file 为存储节点 spec JSON 单段，"
            "configmap 为可直接 apply 的写块通路七键 ConfigMap"
        ),
    )
    parser.add_argument(
        "--verify-deploy",
        action="store_true",
        help=(
            "校验仓库部署清单口径与推算值一致（部署前跑）：一致退出 0，"
            "差异逐条列出后退出 1"
        ),
    )
    parser.add_argument(
        "--deploy-dir",
        default=None,
        help="一致性校验的清单目录，缺省仓库 deploy/ 目录",
    )
    parser.add_argument(
        "--configmap-name",
        default="kvferry-replica-save-env",
        help="configmap 形态的 ConfigMap 名，缺省 kvferry-replica-save-env",
    )
    parser.add_argument(
        "--namespace",
        default="kvferry",
        help="configmap 形态的命名空间，缺省 kvferry",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    manual = {
        "layers": args.layers,
        "kv_heads": args.kv_heads,
        "head_dim": args.head_dim,
    }
    if any(value is not None for value in manual.values()):
        missing = [name for name, value in manual.items() if value is None]
        if missing:
            print(
                f"手工参数缺项：{', '.join(missing)}；--layers/--kv-heads/--head-dim 三个参数须同时给出",
                file=sys.stderr,
            )
            return 2
        if args.model:
            print("手工参数与模型输入互斥，二者只取其一", file=sys.stderr)
            return 2
        spec = compute_spec(
            args.layers,
            args.kv_heads,
            args.head_dim,
            args.dtype,
            args.block_tokens,
            args.alignment_pad,
        )
        source = "手工参数"
    else:
        model_arg = args.model
        if args.verify_deploy and not model_arg:
            # 校验模式缺省按部署引擎模型取口径，与部署清单生成口径同源。
            model_arg = DEFAULT_DEPLOY_MODEL
        if not model_arg:
            parser.error(f"缺少模型输入：{USAGE_MODEL_HINT}")
        config, path = load_model_config(model_arg)
        spec = spec_from_model_config(
            config, args.dtype, args.block_tokens, args.alignment_pad
        )
        source = str(path)
    if args.verify_deploy:
        deploy_dir = (
            Path(args.deploy_dir).expanduser()
            if args.deploy_dir
            else REPO_ROOT / "deploy"
        )
        diffs = verify_deploy_values(spec, deploy_dir)
        if diffs:
            for diff in diffs:
                print(diff, file=sys.stderr)
            print(
                f"部署清单口径不一致：{len(diffs)} 处差异，不一致的清单不得 apply",
                file=sys.stderr,
            )
            return 1
        print(
            f"部署清单口径一致：{deploy_dir} 下 {DEPLOY_VERIFY_TARGET_COUNT} 处落点比对通过"
        )
        return 0
    if args.format == "configmap":
        print(render_configmap(spec, args.configmap_name, args.namespace), end="")
    elif args.format == "spec-file":
        print(spec_file_json(spec))
    else:
        print(f"# 口径来源：{source}")
        print(render_json(spec), end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
