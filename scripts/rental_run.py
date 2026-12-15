#!/usr/bin/env python3
"""租机一键跑：预检、起服务、跨节点验收、起引擎、引擎验收，逐段给结论。

目标是下一次租机一次过。每一段都有自己的前置校验与失败原因，任何一段不过
立即停止并打印对应日志尾部，不再靠人到机器上逐条翻日志。

段：

1. `preflight`：GPU 数、模型目录、venv、vllm 可导入、go 工具链；
2. `build`：构建决策、存储与账目预演三个二进制；
3. `config`：按布局写出 dec.env、spec、connector 配置、存储配置（同一处取值，
   避免口径漂移）；
4. `precheck`：跑 deploy_precheck.py 五项检查，不过不起服务；
5. `stack`：跑 accept_decision_shards.py，验两个存储节点的分片落点与逐片取回；
6. `engine`：起 vLLM 引擎接连接器，发两次同前缀请求，跑 accept_engine_kv.py。

用法：
    python3 scripts/rental_run.py --stage all --layout replicated
    python3 scripts/rental_run.py --stage config --workdir /tmp/kvf --layout sharded
    python3 scripts/rental_run.py --stage precheck --workdir /tmp/kvf --layout sharded

布局取值：replicated（MLA，TP=2 单片复制）与 sharded（TP=2 两片非复制）。
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
VENV_PY = REPO / ".venv" / "bin" / "python"

EXIT_OK = 0
EXIT_FAIL = 1
EXIT_SETUP = 2

# 两种布局的全部取值集中在这里：spec、dec.env、连接器写块七键、引擎参数与
# 验收形态都从这一处取，避免各处手抄漂移（历史上两轮白跑都出在手抄的配置上）。
LAYOUTS = {
    "replicated": {
        "shards": 1,
        "block_bytes": 36864,
        "bytes_per_token": 2304,
        "tp": 2,
        "model": "kvferry-tiny-mla576",
        "attention_backend": "TRITON_MLA",
        "storage_nodes": 1,
    },
    "sharded": {
        "shards": 2,
        "block_bytes": 8192,
        "bytes_per_token": 512,
        "tp": 2,
        "model": "kvferry-tiny-qwen3",
        "attention_backend": "FLASH_ATTN",
        "storage_nodes": 1,
    },
}


def _log(stage: str, message: str) -> None:
    print(f"[{stage}] {message}", flush=True)


def _tail(path: Path, lines: int = 15) -> str:
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""
    return "\n".join(text.strip().splitlines()[-lines:])


def _wait_tcp(host: str, port: int, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return
        except OSError:
            time.sleep(0.3)
    raise TimeoutError(f"{host}:{port} 在 {timeout_s}s 内未就绪")


def _wait_http(url: str, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=3) as resp:
                if resp.status == 200:
                    return
        except (urllib.error.URLError, OSError):
            time.sleep(1.0)
    raise TimeoutError(f"{url} 在 {timeout_s}s 内未就绪")


def stage_preflight(args, layout: dict, paths: dict) -> None:
    """环境事实：GPU 数、模型目录、venv、vllm 可导入、go 工具链。"""
    nvidia = shutil.which("nvidia-smi")
    if not nvidia:
        raise RuntimeError("找不到 nvidia-smi：这台机器没有可用 GPU")
    out = subprocess.run(
        [nvidia, "--query-gpu=index,name,memory.total", "--format=csv,noheader"],
        capture_output=True, text=True, timeout=60,
    )
    if out.returncode != 0:
        raise RuntimeError(
            "nvidia-smi 查询失败（无驱动或无 GPU）："
            f"{out.stderr.strip() or '无输出'}"
        )
    gpus = [line for line in out.stdout.strip().splitlines() if line.strip()]
    if len(gpus) < layout["tp"]:
        raise RuntimeError(f"GPU 数 {len(gpus)} 少于 TP={layout['tp']}：{gpus}")
    _log("preflight", f"GPU {len(gpus)} 张：{' | '.join(gpus[:layout['tp']])}")

    model_dir = Path(args.models_dir) / layout["model"]
    if not model_dir.is_dir():
        raise RuntimeError(
            f"缺模型目录 {model_dir}：先跑 python3 scripts/pd_make_tiny.py 生成"
        )
    if not VENV_PY.is_file():
        raise RuntimeError(f"缺 venv python：{VENV_PY}")
    probe = subprocess.run(
        [str(VENV_PY), "-c", "import vllm, torch; print(vllm.__version__)"],
        capture_output=True, text=True, timeout=180,
    )
    if probe.returncode != 0:
        raise RuntimeError(f"venv 里 vllm 导入失败：{probe.stderr.strip()[-400:]}")
    _log("preflight", f"vllm {probe.stdout.strip()} 可导入")

    go = shutil.which("go") or "/usr/local/go/bin/go"
    if subprocess.run([go, "version"], capture_output=True, timeout=60).returncode != 0:
        raise RuntimeError(f"go 工具链不可用：{go}")
    paths["go"] = go


def _bin_dir(args) -> Path:
    """二进制目录：默认在装置目录下，多套装置可共享同一份构建产物。"""
    return Path(args.bin_dir) if args.bin_dir else Path(args.workdir) / "bin"


def stage_build(args, layout: dict, paths: dict) -> None:
    """构建三个二进制：决策、存储、账目预演。"""
    bin_dir = _bin_dir(args)
    bin_dir.mkdir(parents=True, exist_ok=True)
    for name, pkg in (
        ("kvferry-decision", "./decision/cmd/kvferry-decision"),
        ("kvferry-storage", "./storage/cmd/kvferry-storage"),
        ("kvferry-costcheck", "./decision/cmd/kvferry-costcheck"),
    ):
        _log("build", f"构建 {name}")
        subprocess.run(
            [paths["go"], "build", "-o", str(bin_dir / name), pkg],
            cwd=REPO, check=True, timeout=600,
        )
    paths["bin_dir"] = bin_dir


def stage_config(args, layout: dict, paths: dict) -> None:
    """按布局写出 dec.env、spec、connector 与存储配置。"""
    workdir = Path(args.workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    spec = {
        "block_bytes": layout["block_bytes"],
        "kv_precision": "fp16",
        "bytes_per_token": layout["bytes_per_token"],
        "alignment_pad": 0,
    }
    (workdir / "spec.json").write_text(json.dumps(spec) + "\n", encoding="utf-8")

    tables_root = Path(args.tables_root) if args.tables_root else workdir / "tables"
    version = args.tables_version
    if not version:
        out = subprocess.run(
            ["bash", str(REPO / "scripts" / "start_local.sh"), "tables", str(tables_root)],
            capture_output=True, text=True, timeout=180,
        )
        if out.returncode != 0:
            raise RuntimeError(f"生成代价表失败：{out.stderr.strip() or out.stdout.strip()}")
        version = out.stdout.strip().splitlines()[-1].strip()
    (workdir / "dec.env").write_text(
        "\n".join(
            [
                f"KVFERRY_COST_TABLE_ROOT={tables_root}",
                f"KVFERRY_COST_TABLE_VERSION={version}",
                f"KVFERRY_DECISION_RECORD_PATH={workdir / 'decision-record.jsonl'}",
                f"KVFERRY_DECISION_FORM_BLOCK_BYTES={layout['block_bytes']}",
                f"KVFERRY_DECISION_FORM_BYTES_PER_TOKEN={layout['bytes_per_token']}",
                "KVFERRY_DECISION_FORM_CHUNKED=true",
                "KVFERRY_DECISION_FORM_KV_PRECISION=fp16",
                "KVFERRY_DECISION_FORM_ALIGNMENT_PAD=0",
                "KVFERRY_DECISION_REQUIRED_PATHS=dram,nvme-direct,tcp-loopback,tcp-remote",
                "KVFERRY_DECISION_STRICT_COST_TABLE=1",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    (workdir / "engine-connector.json").write_text(
        json.dumps(
            {
                "kv_connector": "KVFerryConnector",
                "kv_connector_module_path": "kvferry_connector.upstream",
                "kv_role": "kv_both",
                "kv_load_failure_policy": "recompute",
                "kv_connector_extra_config": {
                    "storage_addr": "127.0.0.1:9100",
                    "decision_addr": "127.0.0.1:9200",
                    "source_node": "node-1",
                    "replica_id": "node-1",
                    "recv_buffer_mib": 512,
                    "direct_read_enabled": False,
                },
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    (workdir / "single.yaml").write_text(
        "\n".join(
            [
                "node_id: node-1",
                "role: remote",
                'members: ["127.0.0.1:9100"]',
                "decision_endpoint: 127.0.0.1:9200",
                f"data_dir: {workdir / 'data'}",
                "capacity_bytes: 268435456",
                "engine_endpoint: 127.0.0.1:0",
                "listen: 127.0.0.1:9100",
                "transfer_listen: 127.0.0.1:9101",
                "transfer_path: tcp",
                "heartbeat_interval_s: 1",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    _log("config", f"装置配置已写入 {workdir}（表版本 {version}，分片 {layout['shards']}）")
    paths["tables_root"] = tables_root
    paths["tables_version"] = version


def stage_precheck(args, layout: dict, paths: dict) -> None:
    """部署预检：五项检查全过才继续。"""
    workdir = Path(args.workdir)
    cmd = [
        str(VENV_PY if VENV_PY.is_file() else Path(sys.executable)),
        str(REPO / "scripts" / "deploy_precheck.py"),
        "--env", str(workdir / "dec.env"),
        "--spec", str(workdir / "spec.json"),
        "--connector", str(workdir / "engine-connector.json"),
        "--storage", str(workdir / "single.yaml"),
        "--costcheck", str(_bin_dir(args) / "kvferry-costcheck"),
        "--shards", str(layout["shards"]),
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
    print(proc.stdout, end="")
    if proc.returncode != 0:
        raise RuntimeError(f"部署预检未通过（退出码 {proc.returncode}）：{proc.stderr.strip()}")
    _log("precheck", "五项检查通过")


def stage_stack(args, layout: dict, paths: dict) -> None:
    """跨节点分片验收：两个存储节点 + 决策，逐片落点与取回。"""
    workdir = Path(args.workdir)
    python = VENV_PY if VENV_PY.is_file() else Path(sys.executable)
    out = workdir / "accept-shards.json"
    cmd = [
        str(python),
        str(REPO / "scripts" / "accept_decision_shards.py"),
        "--bin-dir", str(_bin_dir(args)),
        "--tables-root", str(paths["tables_root"]),
        "--tables-version", str(paths["tables_version"]),
        "--block-bytes", str(layout["block_bytes"]),
        "--bytes-per-token", str(layout["bytes_per_token"]),
        "--json-out", str(out),
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
    print(proc.stdout, end="")
    if proc.returncode != 0:
        raise RuntimeError(
            f"跨节点分片验收未通过（退出码 {proc.returncode}）：{proc.stderr.strip()[-800:]}"
        )
    _log("stack", "分片落点与逐片取回通过")


def _engine_env(layout: dict) -> dict:
    env = dict(os.environ)
    env.update(
        {
            "PYTHONPATH": ".",
            "VLLM_ATTENTION_BACKEND": layout["attention_backend"],
            "VLLM_USE_FLASHINFER_SAMPLER": "0",
            "KVFERRY_PUT_KV_ENABLED": "true",
            "KVFERRY_KV_SPEC_BLOCK_BYTES": str(layout["block_bytes"]),
            "KVFERRY_KV_SPEC_PRECISION": "fp16",
            "KVFERRY_KV_SPEC_BYTES_PER_TOKEN": str(layout["bytes_per_token"]),
            "KVFERRY_KV_SPEC_ALIGNMENT_PAD": "0",
            "KVFERRY_PUT_KV_CONCURRENCY": "2",
            "KVFERRY_PUT_KV_TIMEOUT_MS": "5000",
        }
    )
    return env


def _probe(engine_url: str, prompt: str) -> None:
    body = json.dumps(
        {
            "model": "tiny",
            "messages": [{"role": "user", "content": prompt}],
            "max_tokens": 8,
            "temperature": 0,
        }
    ).encode()
    req = urllib.request.Request(
        f"{engine_url}/chat/completions",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=180) as resp:
        if resp.status != 200:
            raise RuntimeError(f"请求失败：HTTP {resp.status}")


def _storage_block_count(admin_addr: str) -> int:
    """存储已登记的块数；读不到按零算，由上层轮询兜底。"""
    try:
        with urllib.request.urlopen(f"http://{admin_addr}/admin/stats", timeout=5) as resp:
            return int(json.loads(resp.read()).get("registered_blocks", 0))
    except (urllib.error.URLError, OSError, ValueError):
        return 0


def _record_has_retrieve(path: Path) -> bool:
    """决策记录里是否已出现成立的一次取回。"""
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return False
    for line in text.splitlines():
        if '"action":"retrieve"' in line.replace(" ", ""):
            return True
    return False


def stage_engine(args, layout: dict, paths: dict) -> None:
    """起引擎、发两次同前缀请求、按日志验收。"""
    workdir = Path(args.workdir)
    engine_log = workdir / "engine.log"
    dec_env = {}
    for line in (workdir / "dec.env").read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.startswith("#"):
            key, _, value = line.partition("=")
            dec_env[key.strip()] = value.strip()

    services_log = workdir / "services.log"
    services = subprocess.Popen(
        [
            "bash", "-c",
            f"set -a; . {workdir}/dec.env; set +a; "
            f"{_bin_dir(args) / 'kvferry-decision'} -listen 127.0.0.1:9200 "
            f"-admin-listen 127.0.0.1:9201 -nodes node-1 & "
            f"{_bin_dir(args) / 'kvferry-storage'} "
            f"--config {workdir}/single.yaml --spec-file {workdir}/spec.json "
            f"-admin-listen 127.0.0.1:9102 & wait",
        ],
        stdout=services_log.open("wb"),
        stderr=subprocess.STDOUT,
    )
    engine = None
    try:
        _wait_tcp("127.0.0.1", 9100, 30)
        _wait_tcp("127.0.0.1", 9200, 30)
        _log("engine", "存储与决策已就绪")

        connector_json = (workdir / "engine-connector.json").read_text(encoding="utf-8").strip()
        model_dir = Path(args.models_dir) / layout["model"]
        with engine_log.open("wb") as logf:
            engine = subprocess.Popen(
                [
                    str(VENV_PY), "-m", "vllm.entrypoints.openai.api_server",
                    "--model", str(model_dir),
                    "--served-model-name", "tiny",
                    "--tensor-parallel-size", str(layout["tp"]),
                    "--dtype", "float16",
                    "--block-size", "16",
                    "--no-enable-prefix-caching",
                    "--gpu-memory-utilization", str(args.gpu_mem),
                    "--port", "8000",
                    "--kv-transfer-config", connector_json,
                ],
                cwd=REPO / "connector",
                env=_engine_env(layout),
                stdout=logf,
                stderr=subprocess.STDOUT,
            )
        _wait_http("http://127.0.0.1:8000/v1/models", args.engine_wait_s)
        _log("engine", "引擎就绪，发首请求让块落盘")
        prompt = "kvferry acceptance probe " * 20
        _probe("http://127.0.0.1:8000/v1", prompt)

        # 块在请求结束后异步写入存储，存储再按心跳上报决策；上一次失败就是
        # 第二个请求的查询早于这两步完成（决策记录为空、存储 hit/miss 均为零）。
        # 先等存储登记块，再给决策留一个心跳周期，然后重发到出现取回为止。
        deadline = time.monotonic() + args.save_wait_s
        while time.monotonic() < deadline and _storage_block_count("127.0.0.1:9102") <= 0:
            time.sleep(0.5)
        registered = _storage_block_count("127.0.0.1:9102")
        _log("engine", f"存储已登记 {registered} 个块，等待决策索引")
        time.sleep(max(1.5, args.decision_lag_s))

        record_path = dec_env.get("KVFERRY_DECISION_RECORD_PATH", "")
        if not record_path:
            raise RuntimeError("dec.env 缺 KVFERRY_DECISION_RECORD_PATH，取不到验收依据")
        record = Path(record_path)
        for attempt in range(1, args.max_probes + 1):
            if _record_has_retrieve(record):
                break
            _log("engine", f"第 {attempt} 次探测")
            _probe("http://127.0.0.1:8000/v1", prompt)
            time.sleep(2.0)
        proc = subprocess.run(
            [
                str(VENV_PY), str(REPO / "scripts" / "accept_engine_kv.py"),
                "--engine-log", str(engine_log),
                "--decision-record", str(record),
                "--json-out", str(workdir / "accept-engine.json"),
            ],
            capture_output=True, text=True, timeout=300,
        )
        print(proc.stdout, end="")
        if proc.returncode != 0:
            raise RuntimeError(
                f"引擎验收未通过：{proc.stderr.strip()}\n引擎日志尾：\n{_tail(engine_log)}"
            )
        _log("engine", "写入、命中、取回、装配四项通过")
    finally:
        if engine is not None:
            engine.terminate()
            try:
                engine.wait(timeout=30)
            except subprocess.TimeoutExpired:
                engine.kill()
        services.terminate()
        try:
            services.wait(timeout=15)
        except subprocess.TimeoutExpired:
            services.kill()


STAGES = {
    "preflight": stage_preflight,
    "build": stage_build,
    "config": stage_config,
    "precheck": stage_precheck,
    "stack": stage_stack,
    "engine": stage_engine,
}

ORDER = ("preflight", "build", "config", "precheck", "stack", "engine")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="租机一键跑：预检到引擎验收")
    parser.add_argument("--stage", default="all", choices=("all",) + ORDER)
    parser.add_argument("--layout", default="replicated", choices=tuple(LAYOUTS))
    parser.add_argument("--workdir", default="/home/howardhe/kvf/gpu-run", help="装置目录")
    parser.add_argument("--bin-dir", default="", help="二进制目录，空则用 <workdir>/bin")
    parser.add_argument("--models-dir", default="/home/howardhe/models", help="模型根目录")
    parser.add_argument("--tables-root", default="", help="复用已有代价表根目录")
    parser.add_argument("--tables-version", default="", help="复用已有表版本")
    parser.add_argument("--gpu-mem", type=float, default=0.55, help="显存占比")
    parser.add_argument("--engine-wait-s", type=float, default=600.0, help="等引擎就绪秒数")
    parser.add_argument("--save-wait-s", type=float, default=120.0, help="等存储登记块秒数")
    parser.add_argument("--decision-lag-s", type=float, default=2.0, help="留给决策索引的心跳周期")
    parser.add_argument("--max-probes", type=int, default=6, help="出现取回前的最大探测次数")
    args = parser.parse_args(argv)

    layout = LAYOUTS[args.layout]
    paths: dict = {}
    stages = ORDER if args.stage == "all" else (args.stage,)
    # 单段执行时补齐前序产物的位置，避免每段都要重建一遍。
    if args.stage not in ("all", "preflight"):
        paths["go"] = shutil.which("go") or "/usr/local/go/bin/go"
    if args.stage in ("precheck", "stack", "engine") and not args.tables_version:
        env_path = Path(args.workdir) / "dec.env"
        if env_path.is_file():
            for line in env_path.read_text(encoding="utf-8").splitlines():
                if line.startswith("KVFERRY_COST_TABLE_ROOT="):
                    paths["tables_root"] = line.split("=", 1)[1].strip()
                if line.startswith("KVFERRY_COST_TABLE_VERSION="):
                    paths["tables_version"] = line.split("=", 1)[1].strip()
    if args.tables_root:
        paths["tables_root"] = Path(args.tables_root)
    if args.tables_version:
        paths["tables_version"] = args.tables_version

    for name in stages:
        _log(name, "开始")
        try:
            STAGES[name](args, layout, paths)
        except Exception as exc:
            print(f"[{name}] 失败：{exc}", file=sys.stderr)
            return EXIT_FAIL if name not in ("preflight",) else EXIT_SETUP
    _log("all", f"全部通过（布局 {args.layout}）")
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
