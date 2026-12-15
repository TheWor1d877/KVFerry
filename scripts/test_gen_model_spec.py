"""scripts/gen_model_spec.py 的算例一致性与三件套输出单测。

生成器与 bench/config.py 档位表按路径加载（scripts 与 bench 目录无包结构，
同进程模块名互斥，沿用 bench/test_bench_config.py 的 importlib 模式）。
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

_SCRIPTS_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _SCRIPTS_DIR.parent


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules.setdefault(name, module)
    spec.loader.exec_module(module)
    return module


gen = _load_module("gen_model_spec", _SCRIPTS_DIR / "gen_model_spec.py")
bench_config = _load_module("bench_config_gen_spec", _REPO_ROOT / "bench" / "config.py")

# connector 侧七键定义：生成器输出键集与其 SAVE_ENV_KEYS 逐一比对。
connector_config = _load_module(
    "kvferry_connector_config_gen_spec",
    _REPO_ROOT / "connector" / "kvferry_connector" / "config.py",
)


def _tier_spec(tier: str) -> dict[str, object]:
    row = bench_config.KV_SPEC_BY_TIER[tier]
    return {
        "layers": row.layers,
        "bytes_per_token": row.bytes_per_token,
        "block_tokens": row.block_tokens,
        "block_bytes": row.block_bytes,
        "precision": row.precision,
    }


# ---- 算例一致：Qwen3-1.7B 输出与档位表 S 档逐值一致 ----


def test_qwen3_1_7b_matches_tier_table_s():
    # 定案算例：num_key_value_heads=8、head_dim=128、fp16（2 字节）× 2
    # = 4096 B/token/层，乘 28 层得 114688，乘 64 token 块得 7340032。
    spec = gen.compute_spec(28, 8, 128, "fp16", 64, 0)
    assert spec["layers"] == 28
    assert spec["bytes_per_token"] == 114688
    assert spec["block_tokens"] == 64
    assert spec["block_bytes"] == 7340032
    assert spec["precision"] == "fp16"
    assert spec["alignment_pad"] == 0
    for key, value in _tier_spec("S").items():
        assert spec[key] == value, key


def test_manual_params_match_tier_table_m_and_l():
    # M/L 档结构参数（36 层、8 KV 头、head_dim 128、fp16）与表值逐值一致。
    spec = gen.compute_spec(36, 8, 128, "fp16", 64, 0)
    assert spec["bytes_per_token"] == 147456
    assert spec["block_bytes"] == 9437184
    for key, value in _tier_spec("M").items():
        assert spec[key] == value, key
    for key, value in _tier_spec("L").items():
        assert spec[key] == value, key


def test_compute_spec_rejects_bad_inputs():
    with pytest.raises(ValueError, match="未知精度"):
        gen.compute_spec(28, 8, 128, "int8", 64, 0)
    with pytest.raises(ValueError, match="正整数"):
        gen.compute_spec(0, 8, 128, "fp16", 64, 0)
    with pytest.raises(ValueError, match="正整数"):
        gen.compute_spec(28, 8, 128, "fp16", 0, 0)
    with pytest.raises(ValueError, match="正整数"):
        gen.compute_spec(28, 8, 128, "fp16", -64, 0)
    with pytest.raises(ValueError, match="正整数"):
        gen.compute_spec(28, 8, 128, "fp16", 64, -1)


# ---- 模型 config 模式：结构字段读取、缺字段报错、head_dim 推算 ----


def test_spec_from_model_config_reads_fields(tmp_path):
    config = {
        "num_hidden_layers": 28,
        "num_key_value_heads": 8,
        "head_dim": 128,
    }
    spec = gen.spec_from_model_config(config, "fp16", 64, 0)
    assert spec["bytes_per_token"] == 114688
    assert spec["block_bytes"] == 7340032


def test_spec_from_model_config_derives_head_dim():
    # head_dim 未显式声明的模型按 hidden_size 除以 num_attention_heads 推算。
    config = {
        "num_hidden_layers": 28,
        "num_key_value_heads": 8,
        "hidden_size": 2048,
        "num_attention_heads": 16,
    }
    spec = gen.spec_from_model_config(config, "fp16", 64, 0)
    assert spec["head_dim"] == 128
    assert spec["bytes_per_token"] == 114688


def test_spec_from_model_config_reports_missing_fields():
    with pytest.raises(ValueError, match="num_hidden_layers"):
        gen.spec_from_model_config(
            {"num_key_value_heads": 8, "head_dim": 128}, "fp16", 64, 0
        )


def test_spec_from_model_config_mla_layout():
    # MLA 布局按单 latent 取参：head_dim = kv_lora_rank + qk_rope_head_dim，
    # KV 头数按 1 计，不乘 2。4.8 装置算例（512+64=576、fp16、2 层、16 token
    # 块）→ 2304 B/token、36864 B/块。
    config = {
        "num_hidden_layers": 2,
        "num_key_value_heads": 1,
        "kv_lora_rank": 512,
        "qk_rope_head_dim": 64,
        "qk_nope_head_dim": 128,
        "v_head_dim": 128,
    }
    spec = gen.spec_from_model_config(config, "fp16", 16, 0)
    assert spec["mla"] is True
    assert spec["head_dim"] == 576
    assert spec["kv_heads"] == 1
    assert spec["bytes_per_token"] == 2304
    assert spec["block_bytes"] == 36864


def test_load_model_config_accepts_directory(tmp_path):
    # 目录输入取目录下 config.json；文件输入直接读。
    config = {"num_hidden_layers": 28, "num_key_value_heads": 8, "head_dim": 128}
    model_dir = tmp_path / "qwen3-1.7b"
    model_dir.mkdir()
    (model_dir / "config.json").write_text(json.dumps(config), encoding="utf-8")
    loaded, path = gen.load_model_config(str(model_dir))
    assert loaded["num_hidden_layers"] == 28
    assert path == model_dir / "config.json"


def test_load_model_config_unknown_name_fails(tmp_path, monkeypatch):
    # 模型名在缓存根找不到时报错并提示手工参数；发现根按 Path.home 打桩隔离。
    monkeypatch.setattr(gen, "MODEL_ROOT", tmp_path / "models")
    monkeypatch.setattr(gen, "MODELSCOPE_ROOT", tmp_path / "modelscope")
    monkeypatch.setattr(gen, "HUGGINGFACE_ROOT", tmp_path / "huggingface")
    with pytest.raises(FileNotFoundError, match="手工参数"):
        gen.load_model_config("Qwen/Qwen3-99B")


def test_load_model_config_discovers_in_model_root(tmp_path, monkeypatch):
    monkeypatch.setattr(gen, "MODEL_ROOT", tmp_path)
    monkeypatch.setattr(gen, "MODELSCOPE_ROOT", tmp_path / "nope")
    monkeypatch.setattr(gen, "HUGGINGFACE_ROOT", tmp_path / "nope")
    model_dir = tmp_path / "qwen3-1.7b"
    model_dir.mkdir()
    (model_dir / "config.json").write_text(
        json.dumps(
            {"num_hidden_layers": 28, "num_key_value_heads": 8, "head_dim": 128}
        ),
        encoding="utf-8",
    )
    loaded, path = gen.load_model_config("Qwen/Qwen3-1.7B")
    assert loaded["num_hidden_layers"] == 28
    assert path == model_dir / "config.json"


# ---- 三件套输出：spec-file JSON、FORM 两键、connector 七键 ----


_S_SPEC = gen.compute_spec(28, 8, 128, "fp16", 64, 0)


def test_spec_file_json_matches_cli_config_fields():
    # 四字段与 docs/OPERATIONS.md spec-file 节一致：block_bytes、kv_precision、
    # bytes_per_token、alignment_pad。
    payload = json.loads(gen.spec_file_json(_S_SPEC))
    assert payload == {
        "block_bytes": 7340032,
        "kv_precision": "fp16",
        "bytes_per_token": 114688,
        "alignment_pad": 0,
    }


def test_form_env_lines_values():
    assert gen.form_env_lines(_S_SPEC) == [
        "KVFERRY_DECISION_FORM_BLOCK_BYTES=7340032",
        "KVFERRY_DECISION_FORM_BYTES_PER_TOKEN=114688",
    ]
    # 与 bench 侧档位表缺省逐值一致（同一口径的两个出口）。
    assert gen.form_env_lines(_S_SPEC) == [
        f"{k}={v}" for k, v in bench_config.decision_form_defaults("S").items()
    ]


def test_save_env_lines_key_set_matches_connector():
    # 七键名与 connector/kvferry_connector/config.py 的 SAVE_ENV_KEYS 键集一致。
    lines = gen.save_env_lines(_S_SPEC)
    env_names = [line.split("=", 1)[0] for line in lines]
    assert env_names == list(connector_config.SAVE_ENV_KEYS)
    values = dict(line.split("=", 1) for line in lines)
    assert values["KVFERRY_PUT_KV_ENABLED"] == "true"
    assert values["KVFERRY_KV_SPEC_BLOCK_BYTES"] == "7340032"
    assert values["KVFERRY_KV_SPEC_PRECISION"] == "fp16"
    assert values["KVFERRY_KV_SPEC_BYTES_PER_TOKEN"] == "114688"
    assert values["KVFERRY_KV_SPEC_ALIGNMENT_PAD"] == "0"
    assert values["KVFERRY_PUT_KV_CONCURRENCY"] == "2"
    assert values["KVFERRY_PUT_KV_TIMEOUT_MS"] == "5000"


def test_render_json_contains_three_parts(capsys):
    exit_code = gen.main(["Qwen/Qwen3-1.7B"])
    assert exit_code == 0
    out = capsys.readouterr().out
    assert "spec-file" in out
    assert (
        '{"block_bytes": 7340032, "kv_precision": "fp16", "bytes_per_token": 114688, "alignment_pad": 0}'
        in out
    )
    assert "KVFERRY_DECISION_FORM_BLOCK_BYTES=7340032" in out
    assert "KVFERRY_DECISION_FORM_BYTES_PER_TOKEN=114688" in out
    assert "KVFERRY_KV_SPEC_BLOCK_BYTES=7340032" in out
    assert "KVFERRY_KV_SPEC_NUM_LAYERS" not in out


def test_cli_manual_params_mode(capsys):
    exit_code = gen.main(["--layers", "28", "--kv-heads", "8", "--head-dim", "128"])
    assert exit_code == 0
    out = capsys.readouterr().out
    assert '"block_bytes": 7340032' in out


def test_cli_manual_params_missing_arg_exits_2(capsys):
    # 手工参数缺项打印缺项清单后以退出码 2 结束，不进入推算。
    assert gen.main(["--layers", "28", "--kv-heads", "8"]) == 2


def test_cli_model_and_manual_mutually_exclusive(capsys):
    assert (
        gen.main(
            [
                "Qwen/Qwen3-1.7B",
                "--layers",
                "28",
                "--kv-heads",
                "8",
                "--head-dim",
                "128",
            ]
        )
        == 2
    )


# ---- configmap 形态输出 ----


def test_render_configmap_shape():
    text = gen.render_configmap(_S_SPEC, "kvferry-replica-save-env", "kvferry")
    # 注释头声明生成命令、口径四项与部署前校验命令，configmap 形态整体由生成器产出。
    assert "本文件是生成物，生成命令：" in text
    assert (
        "python3 scripts/gen_model_spec.py --verify-deploy 校验仓库清单口径一致" in text
    )
    assert "块字节 7340032" in text
    assert "apiVersion: v1" in text
    assert "kind: ConfigMap" in text
    assert "  name: kvferry-replica-save-env" in text
    assert "  namespace: kvferry" in text
    for line in gen.save_env_lines(_S_SPEC):
        key, value = line.split("=", 1)
        assert f'  {key}: "{value}"' in text


# ---- 部署清单一致性校验（--verify-deploy）：正常一致与人为不一致各一 ----


def _write_deploy_tree(base: Path, block_bytes: int) -> Path:
    """按 S 档口径造 14 处校验落点，block_bytes 用于注入人为不一致。"""
    deploy_dir = base / "deploy"
    (deploy_dir / "cluster" / "storage").mkdir(parents=True)
    (deploy_dir / "cluster" / "gateway").mkdir(parents=True)
    (deploy_dir / "overlays" / "real" / "cluster" / "storage").mkdir(parents=True)
    (deploy_dir / "overlays" / "real" / "cluster" / "gateway").mkdir(parents=True)
    (deploy_dir / "overlays" / "mock" / "cluster" / "gateway").mkdir(parents=True)
    spec_json = deploy_dir / "cluster" / "storage" / "spec.json"
    spec_json.write_text(
        "{\n"
        f'  "block_bytes": {block_bytes},\n'
        '  "kv_precision": "fp16",\n'
        '  "bytes_per_token": 114688,\n'
        '  "alignment_pad": 0\n'
        "}\n",
        encoding="utf-8",
    )
    # base 与 real 两份写块通路键文件按 S 档口径写死，不随 block_bytes 参数
    # 漂移；real 追加引擎表库根，与决策段基准同值；口径漂移的差异集只含旧口径
    # 文件。
    for rel in (
        ("cluster", "storage", "save-env.env"),
        ("overlays", "real", "cluster", "storage", "save-env.env"),
    ):
        save_env = deploy_dir.joinpath(*rel)
        lines = (
            "KVFERRY_KV_SPEC_BLOCK_BYTES=7340032\n"
            "KVFERRY_KV_SPEC_PRECISION=fp16\n"
            "KVFERRY_KV_SPEC_BYTES_PER_TOKEN=114688\n"
            "KVFERRY_KV_SPEC_ALIGNMENT_PAD=0\n"
            "KVFERRY_PUT_KV_TIMEOUT_MS=5000\n"
        )
        if "overlays" in rel:
            lines += "KVFERRY_CONNECTOR_COST_TABLE_ROOT=/var/lib/kvferry/tables\n"
        save_env.write_text(lines, encoding="utf-8")
    form_lines = (
        f"KVFERRY_DECISION_FORM_BLOCK_BYTES={block_bytes}\n"
        "KVFERRY_DECISION_FORM_BYTES_PER_TOKEN=114688\n"
        "KVFERRY_DECISION_FORM_KV_PRECISION=fp16\n"
        "KVFERRY_DECISION_FORM_ALIGNMENT_PAD=0\n"
        "KVFERRY_COST_TABLE_ROOT=/var/lib/kvferry/tables\n"
        "KVFERRY_DECISION_RECORD_PATH=/tmp/kvferry-decision-records.jsonl\n"
        "KVFERRY_DECISION_FALLBACK_EVENT_PATH=/tmp/kvferry-decision-fallback-events.jsonl\n"
        "KVFERRY_DECISION_PROMISE_EVENT_PATH=/tmp/kvferry-decision-promise-events.jsonl\n"
        "KVFERRY_DECISION_RETENTION_EVENT_PATH=\n"
        "KVFERRY_DECISION_DIRECT_MODE=disabled\n"
    )
    for rel in (("cluster", "decision.env"), ("overlays", "mock", "cluster", "decision.env")):
        decision_env = deploy_dir.joinpath(*rel)
        decision_env.write_text(form_lines, encoding="utf-8")
    mock_config = deploy_dir / "overlays" / "mock" / "replica-mock-configmap.yaml"
    mock_config.write_text(
        "data:\n"
        "  config.yaml: |\n"
        "    kv_pool_gib: 16\n"
        f"    block_bytes: {block_bytes}\n"
        "    transfer_path: tcp\n",
        encoding="utf-8",
    )
    gateway_lines = (
        "listen: :9000\n"
        "drill:\n"
        "  events_path: /tmp/kvferry-gateway-drill-events.jsonl\n"
    )
    for rel in (
        ("cluster", "gateway", "config.yaml"),
        ("overlays", "mock", "cluster", "gateway", "config.yaml"),
        ("overlays", "real", "cluster", "gateway", "config.yaml"),
    ):
        gateway = deploy_dir.joinpath(*rel)
        gateway.write_text(gateway_lines, encoding="utf-8")
    for name in ("config-local.yaml", "config-remote.yaml"):
        template = deploy_dir / "cluster" / "storage" / name
        template.write_text(
            "role: local\n"
            "auth_required: false\n"
            "auth_tokens_file: /etc/kvferry-auth/tokens.yaml\n",
            encoding="utf-8",
        )
    transfer = (
        deploy_dir / "overlays" / "real" / "cluster" / "storage" / "kv-transfer-config.json"
    )
    transfer.write_text(
        "{\n"
        '  "kv_connector_extra_config": {\n'
        '    "model_identity": "Qwen/Qwen3-1.7B@r20261213",\n'
        '    "storage_addr": "__STORAGE_ADDR__",\n'
        '    "direct_read_enabled": false,\n'
        '    "storage_token": ""\n'
        "  }\n"
        "}\n",
        encoding="utf-8",
    )
    deployment_lines = (
        "apiVersion: apps/v1\n"
        "kind: Deployment\n"
        "spec:\n"
        "  template:\n"
        "    spec:\n"
        "      containers:\n"
        "        - env:\n"
        "            - name: KVFERRY_DECISION_ADMIN_TOKEN\n"
        "              valueFrom:\n"
        "                secretKeyRef:\n"
        "                  name: kvferry-decision-rpc\n"
        "                  key: admin-token\n"
    )
    (deploy_dir / "decision-deployment.yaml").write_text(
        deployment_lines, encoding="utf-8"
    )
    return deploy_dir


def test_verify_deploy_values_consistent(tmp_path):
    deploy_dir = _write_deploy_tree(tmp_path, 7340032)
    assert gen.verify_deploy_values(_S_SPEC, deploy_dir) == []


def test_verify_deploy_values_detects_drift(tmp_path):
    # 口径落点的人为不一致逐个检出；写块通路键两份文件按 S 档口径写死，
    # 口径未漂移不报差异，差异集只含旧口径文件。
    deploy_dir = _write_deploy_tree(tmp_path, 1048576)
    diffs = gen.verify_deploy_values(_S_SPEC, deploy_dir)
    joined = "\n".join(diffs)
    assert "cluster/storage/spec.json: spec.json 的 block_bytes 为 1048576，期望 7340032" in joined
    assert "KVFERRY_DECISION_FORM_BLOCK_BYTES 为 1048576，期望 7340032" in joined
    assert "overlays/mock/replica-mock-configmap.yaml" in joined
    assert not any("save-env.env" in diff for diff in diffs)


def test_verify_deploy_values_detects_site_drift(tmp_path):
    # 站点键一致性落点的人为不一致逐个检出：表库根两侧不同值、决策段两份文件
    # 同键不同值、直连定档声明偏离 disabled、引擎直连开关写 true、auth 文件路径
    # 两侧不同值、管理端点 Secret 名偏离 kvferry-decision-rpc。
    deploy_dir = _write_deploy_tree(tmp_path, 7340032)
    real_save_env = (
        deploy_dir / "overlays" / "real" / "cluster" / "storage" / "save-env.env"
    )
    real_save_env.write_text(
        "KVFERRY_KV_SPEC_BLOCK_BYTES=7340032\n"
        "KVFERRY_KV_SPEC_PRECISION=fp16\n"
        "KVFERRY_KV_SPEC_BYTES_PER_TOKEN=114688\n"
        "KVFERRY_KV_SPEC_ALIGNMENT_PAD=0\n"
        "KVFERRY_PUT_KV_TIMEOUT_MS=5000\n"
        "KVFERRY_CONNECTOR_COST_TABLE_ROOT=/var/lib/kvferry/other\n",
        encoding="utf-8",
    )
    mock_decision = deploy_dir / "overlays" / "mock" / "cluster" / "decision.env"
    mock_decision.write_text(
        "KVFERRY_DECISION_FORM_BLOCK_BYTES=7340032\n"
        "KVFERRY_DECISION_FORM_BYTES_PER_TOKEN=114688\n"
        "KVFERRY_DECISION_FORM_KV_PRECISION=fp16\n"
        "KVFERRY_DECISION_FORM_ALIGNMENT_PAD=0\n"
        "KVFERRY_COST_TABLE_ROOT=/var/lib/kvferry/tables\n"
        "KVFERRY_DECISION_RECORD_PATH=/tmp/other-records.jsonl\n"
        "KVFERRY_DECISION_FALLBACK_EVENT_PATH=/tmp/kvferry-decision-fallback-events.jsonl\n"
        "KVFERRY_DECISION_PROMISE_EVENT_PATH=/tmp/kvferry-decision-promise-events.jsonl\n"
        "KVFERRY_DECISION_RETENTION_EVENT_PATH=\n"
        "KVFERRY_DECISION_DIRECT_MODE=disabled\n",
        encoding="utf-8",
    )
    base_decision = deploy_dir / "cluster" / "decision.env"
    base_decision.write_text(
        "KVFERRY_DECISION_FORM_BLOCK_BYTES=7340032\n"
        "KVFERRY_DECISION_FORM_BYTES_PER_TOKEN=114688\n"
        "KVFERRY_DECISION_FORM_KV_PRECISION=fp16\n"
        "KVFERRY_DECISION_FORM_ALIGNMENT_PAD=0\n"
        "KVFERRY_COST_TABLE_ROOT=/var/lib/kvferry/tables\n"
        "KVFERRY_DECISION_RECORD_PATH=/tmp/kvferry-decision-records.jsonl\n"
        "KVFERRY_DECISION_FALLBACK_EVENT_PATH=/tmp/kvferry-decision-fallback-events.jsonl\n"
        "KVFERRY_DECISION_PROMISE_EVENT_PATH=/tmp/kvferry-decision-promise-events.jsonl\n"
        "KVFERRY_DECISION_RETENTION_EVENT_PATH=\n"
        "KVFERRY_DECISION_DIRECT_MODE=gds\n",
        encoding="utf-8",
    )
    transfer = (
        deploy_dir / "overlays" / "real" / "cluster" / "storage" / "kv-transfer-config.json"
    )
    transfer.write_text(
        "{\n"
        '  "kv_connector_extra_config": {\n'
        '    "model_identity": "Qwen/Qwen3-1.7B@r20261213",\n'
        '    "direct_read_enabled": true,\n'
        '    "storage_token": ""\n'
        "  }\n"
        "}\n",
        encoding="utf-8",
    )
    remote = deploy_dir / "cluster" / "storage" / "config-remote.yaml"
    remote.write_text(
        "role: remote\n"
        "auth_required: false\n"
        "auth_tokens_file: /etc/kvferry-auth/other-tokens.yaml\n",
        encoding="utf-8",
    )
    deployment = deploy_dir / "decision-deployment.yaml"
    deployment.write_text(
        "apiVersion: apps/v1\n"
        "kind: Deployment\n"
        "spec:\n"
        "  template:\n"
        "    spec:\n"
        "      containers:\n"
        "        - env:\n"
        "            - name: KVFERRY_DECISION_ADMIN_TOKEN\n"
        "              valueFrom:\n"
        "                secretKeyRef:\n"
        "                  name: kvferry-decision-rpc-other\n"
        "                  key: admin-token\n",
        encoding="utf-8",
    )
    diffs = gen.verify_deploy_values(_S_SPEC, deploy_dir)
    joined = "\n".join(diffs)
    assert "KVFERRY_CONNECTOR_COST_TABLE_ROOT 为 /var/lib/kvferry/other，期望 /var/lib/kvferry/tables" in joined
    assert "KVFERRY_DECISION_RECORD_PATH 为 /tmp/other-records.jsonl，期望 /tmp/kvferry-decision-records.jsonl" in joined
    assert "KVFERRY_DECISION_DIRECT_MODE 为 gds，期望 disabled" in joined
    assert "direct_read_enabled 为 true，期望 false" in joined
    assert "auth_tokens_file 为 /etc/kvferry-auth/other-tokens.yaml，期望 /etc/kvferry-auth/tokens.yaml" in joined
    assert "secretKeyRef name 为 kvferry-decision-rpc-other，期望 kvferry-decision-rpc" in joined


def test_verify_deploy_values_missing_files(tmp_path):
    # 13 份落点文件缺失逐个记差异，不静默跳过。
    diffs = gen.verify_deploy_values(_S_SPEC, tmp_path / "empty")
    assert len(diffs) == 13
    assert all("文件缺失" in diff for diff in diffs)


@pytest.mark.parametrize(
    ("identity", "expected"),
    [
        ('"direct_read_enabled": false', "缺少键 model_identity"),
        ('"model_identity": "Qwen/Qwen3-1.7B"', "期望 name@revision 形式"),
        ('"model_identity": "Qwen/Qwen3-4B@r20261213"', "名字为 Qwen/Qwen3-4B"),
        ('"model_identity": "Qwen/Qwen3-1.7B@"', "修订号为空"),
    ],
)
def test_verify_deploy_values_model_identity(
    tmp_path, identity: str, expected: str
) -> None:
    deploy_dir = _write_deploy_tree(tmp_path, 7340032)
    transfer = (
        deploy_dir / "overlays" / "real" / "cluster" / "storage" / "kv-transfer-config.json"
    )
    text = transfer.read_text(encoding="utf-8")
    if "model_identity" in identity:
        text = text.replace(
            '"model_identity": "Qwen/Qwen3-1.7B@r20261213",', f"{identity},", 1
        )
    else:
        text = text.replace(
            '"model_identity": "Qwen/Qwen3-1.7B@r20261213",\n', "", 1
        )
    transfer.write_text(text, encoding="utf-8")
    joined = "\n".join(gen.verify_deploy_values(_S_SPEC, deploy_dir))
    assert expected in joined


def test_cli_verify_deploy_pass_and_fail(tmp_path, capsys):
    ok_dir = _write_deploy_tree(tmp_path / "ok", 7340032)
    assert (
        gen.main(
            [
                "--verify-deploy",
                "--deploy-dir",
                str(ok_dir),
                "--layers",
                "28",
                "--kv-heads",
                "8",
                "--head-dim",
                "128",
            ]
        )
        == 0
    )
    assert "16 处落点比对通过" in capsys.readouterr().out
    bad_dir = _write_deploy_tree(tmp_path / "bad", 1048576)
    assert (
        gen.main(
            [
                "--verify-deploy",
                "--deploy-dir",
                str(bad_dir),
                "--layers",
                "28",
                "--kv-heads",
                "8",
                "--head-dim",
                "128",
            ]
        )
        == 1
    )
    assert "不一致的清单不得 apply" in capsys.readouterr().err


def test_cli_format_spec_file(capsys):
    # --format spec-file 输出存储节点 spec JSON 单段，供清单内嵌段直接复制。
    exit_code = gen.main(
        [
            "--format",
            "spec-file",
            "--layers",
            "28",
            "--kv-heads",
            "8",
            "--head-dim",
            "128",
        ]
    )
    assert exit_code == 0
    assert capsys.readouterr().out.strip() == (
        '{"block_bytes": 7340032, "kv_precision": "fp16", '
        '"bytes_per_token": 114688, "alignment_pad": 0}'
    )
