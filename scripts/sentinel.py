"""作废哨兵进程：轮询 run 产物与关键计数，命中作废条件时终止 run 进程（D8、D13、D179）。

哨兵是独立进程，只读 run 产物，不改产物内容。判据分两类：

- 产物与计数：run 目录下 ``*.jsonl`` 与 ``loadgen.log`` 的新增行、bench console
  新增内容、vLLM ``/metrics`` 的 token 计数与 ``reason="deferred"`` 等待数、
  ``nvidia-smi`` 的显存占用。进度信号只取上述来源，engine 日志增长不计入。
- 引擎日志：只用于致命栈判定，不参与进度统计。含 ``Traceback`` 的栈块必须同时
  出现 ``EngineCore`` 行，且不含停机噪音 ``async_llm.py``、``EngineDeadError``、
  ``[shutdown]``；bench console 的 ``Traceback`` 仍判致命。

所有被监控文件在哨兵启动时刻记字节基线，只读基线之后的增量，历史轮内容不参与
统计。基线可经 ``--baseline-offset PATH=BYTES`` 显式覆盖。

退出码：0 run 进程已退出或单次轮询无命中；1 参数错误；2 命中作废并已处理。
"""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

CONDITION_RESULT_FAILED = "result_failed"
CONDITION_HTTP_500 = "http_500"
CONDITION_STALL = "stall"
CONDITION_DEFERRED_STALL = "deferred_stall"
CONDITION_VRAM = "vram_exceeded"
CONDITION_ENGINE_FATAL = "engine_fatal"
CONDITION_BENCH_TRACEBACK = "bench_traceback"


SECONDARY_LOG_NAMES = ("loadgen.log",)
PERIODIC_EVENTS = frozenset({"sample", "drill_events"})
TOKEN_METRICS = ("vllm:prompt_tokens_total", "vllm:generation_tokens_total")
DEFERRED_METRIC = "vllm:num_requests_waiting_by_reason"
WAITING_METRIC = "vllm:num_requests_waiting"

SHUTDOWN_NOISE = ("async_llm.py", "EngineDeadError", "[shutdown]")
TRACEBACK_MARK = "Traceback (most recent call last)"
ENGINE_TAIL_LIMIT = 4000
CONSOLE_TAIL_LIMIT = 4000
STACK_WINDOW_LINES = 40

_LABEL_RE = re.compile(r'([A-Za-z_][A-Za-z0-9_]*)="((?:[^"\\]|\\.)*)"')
_HTTP_500_RE = re.compile(
    r"\bHTTP[\s:=]*500\b|\b500\s+Internal\s+Server\s+Error\b|\bstatus_code\s*[=:]\s*500\b"
)


@dataclass(frozen=True)
class Metric:
    """一条 Prometheus 文本样本：指标名、标签与读数。"""

    name: str
    labels: dict[str, str]
    value: float


@dataclass
class SentinelConfig:
    """哨兵运行配置，CLI 参数与环境变量都可落到这里。"""

    run_dir: Path
    run_pid: int | None = None
    bench_console: Path | None = None
    engine_logs: list[Path] = field(default_factory=list)
    metrics_url: str = ""
    sentinel_log: Path = Path("sentinel.log")
    state_path: Path | None = None
    interval_s: float = 60.0
    stall_s: float = 600.0
    deferred_s: float = 600.0
    startup_grace_s: float = 300.0
    vram_ratio: float = 0.95
    grace_s: float = 30.0
    kill: bool = True
    gpu_enabled: bool = True
    nvidia_smi: str = "nvidia-smi"
    baseline_offsets: dict[str, int] = field(default_factory=dict)


@dataclass
class SentinelState:
    """跨轮状态：文件偏移、完成数、token 累计、进度与 deferred 计时。"""

    offsets: dict[str, int] = field(default_factory=dict)
    completions: int = 0
    tokens: float | None = None
    last_progress_ts: float = 0.0
    started_ts: float = 0.0
    deferred_since: float | None = None
    console_tail: str = ""
    engine_tail: str = ""
    polls: int = 0
    last_hit: list[str] = field(default_factory=list)


@dataclass
class Hit:
    """一次轮询命中的作废条件与现场计数。"""

    conditions: list[str]
    details: list[str]
    counts: dict[str, Any]


# ---- Prometheus 文本解析与关键读数 ----


def parse_metrics(text: str) -> list[Metric]:
    """解析 Prometheus 文本格式：跳过注释，指标名可按标签展开。"""
    result: list[Metric] = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        brace = line.find("{")
        if brace >= 0:
            close = line.find("}", brace)
            if close < 0:
                continue
            name = line[:brace].strip()
            labels = {
                match.group(1): match.group(2)
                for match in _LABEL_RE.finditer(line[brace + 1 : close])
            }
            rest = line[close + 1 :].strip()
        else:
            parts = line.split(None, 1)
            if len(parts) < 2:
                continue
            name = parts[0]
            labels = {}
            rest = parts[1]
        try:
            value = float(rest.split()[0])
        except (IndexError, ValueError):
            continue
        if name:
            result.append(Metric(name=name, labels=labels, value=value))
    return result


def sum_metric(metrics: list[Metric], name: str) -> float:
    """按指标名求和；指标缺席时返回 0。"""
    return sum(item.value for item in metrics if item.name == name)


def metric_present(metrics: list[Metric], name: str) -> bool:
    return any(item.name == name for item in metrics)


def token_total(metrics: list[Metric]) -> float | None:
    """token 累计计数：prompt 与 generation 两类都有时相加，缺一类取另一类。"""
    present = [name for name in TOKEN_METRICS if metric_present(metrics, name)]
    if not present:
        return None
    return sum(sum_metric(metrics, name) for name in present)


def deferred_waiting(metrics: list[Metric]) -> float | None:
    """按 reason="deferred" 汇总等待请求数；该指标缺席时返回 None。"""
    if not metric_present(metrics, DEFERRED_METRIC):
        return None
    return sum(
        item.value
        for item in metrics
        if item.name == DEFERRED_METRIC and item.labels.get("reason") == "deferred"
    )


def waiting_total(metrics: list[Metric]) -> float | None:
    if not metric_present(metrics, WAITING_METRIC):
        return None
    return sum_metric(metrics, WAITING_METRIC)


# ---- 文件增量与行解析 ----


def read_increment(path: Path, offset: int) -> tuple[str, int]:
    """从字节偏移读增量文本，只返回完整行；文件截断时从 0 重读。

    未写完的行不返回，下一轮从该行行首重读，避免半行 JSON 被丢弃。
    """
    try:
        size = path.stat().st_size
    except OSError:
        return "", offset
    if size < offset:
        offset = 0
    if size == offset:
        return "", offset
    with open(path, "rb") as handle:
        handle.seek(offset)
        data = handle.read(size - offset)
    new_offset = offset + len(data)
    if data and not data.endswith(b"\n"):
        last_newline = data.rfind(b"\n")
        if last_newline < 0:
            return "", offset
        new_offset = offset + last_newline + 1
        data = data[: last_newline + 1]
    return data.decode("utf-8", errors="replace"), new_offset


def iter_json_objects(text: str) -> list[dict[str, Any]]:
    """逐行解析 JSON 对象，非法行跳过。"""
    rows: list[dict[str, Any]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(row, dict):
            rows.append(row)
    return rows


def product_files(run_dir: Path) -> list[Path]:
    """轮目录下的产物文件：``*.jsonl`` 与 ``loadgen.log``（D8、D13）。"""
    if not run_dir.is_dir():
        return []
    files = set(run_dir.glob("*.jsonl"))
    for name in SECONDARY_LOG_NAMES:
        candidate = run_dir / name
        if candidate.exists():
            files.add(candidate)
    return sorted(files, key=str)


def find_product_hits(
    source: Path, rows: list[dict[str, Any]]
) -> list[tuple[str, str]]:
    """产物行判据：result=failed 与 HTTP 500。"""
    hits: list[tuple[str, str]] = []
    for row in rows:
        request_id = str(row.get("request_id") or "")
        if str(row.get("result") or "") == "failed":
            hits.append(
                (
                    CONDITION_RESULT_FAILED,
                    f"{source.name} request_id={request_id} result=failed",
                )
            )
        error = row.get("error")
        if not isinstance(error, str):
            error = str(error or "")
        event = str(row.get("event") or "")
        if (
            event == "request_done"
            and row.get("completed") is False
            and _HTTP_500_RE.search(error)
        ):
            hits.append(
                (
                    CONDITION_HTTP_500,
                    f"{source.name} request_id={request_id} 请求失败 error={error[:200]}",
                )
            )
        elif event != "request_done" and _HTTP_500_RE.search(error):
            hits.append(
                (
                    CONDITION_HTTP_500,
                    f"{source.name} request_id={request_id} error={error[:200]}",
                )
            )
    return hits


def text_has_http_500(text: str) -> bool:
    return bool(_HTTP_500_RE.search(text))


def has_traceback(text: str) -> bool:
    return TRACEBACK_MARK in text


def find_engine_fatal(text: str) -> str | None:
    """引擎日志致命栈：Traceback 窗口内出现 EngineCore 行且不含停机噪音。"""
    lines = text.splitlines()
    for index, line in enumerate(lines):
        if TRACEBACK_MARK not in line:
            continue
        block = "\n".join(lines[index : index + STACK_WINDOW_LINES])
        if "EngineCore" not in block:
            continue
        if any(marker in block for marker in SHUTDOWN_NOISE):
            continue
        return block[:500]
    return None


# ---- 显存与死进程处理 ----


def parse_nvidia_smi(text: str) -> dict[str, Any] | None:
    """解析 ``memory.used,memory.total`` 行；比例取各卡最大值（OOM 风险口径）。"""
    rows: list[tuple[int, int]] = []
    for line in text.splitlines():
        parts = [part.strip() for part in line.split(",")]
        if len(parts) < 2:
            continue
        try:
            used = int(float(parts[0]))
            total = int(float(parts[1]))
        except ValueError:
            continue
        if total > 0:
            rows.append((used, total))
    if not rows:
        return None
    return {
        "used_mib": sum(used for used, _ in rows),
        "total_mib": sum(total for _, total in rows),
        "ratio": max(used / total for used, total in rows),
    }


def read_nvidia_memory(
    command: str = "nvidia-smi", timeout: float = 5.0
) -> dict[str, Any] | None:
    try:
        result = subprocess.run(
            [
                command,
                "--query-gpu=memory.used,memory.total",
                "--format=csv,noheader,nounits",
            ],
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    return parse_nvidia_smi(result.stdout)


def fetch_metrics(url: str, timeout: float = 5.0) -> str | None:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            if response.status >= 400:
                return None
            return response.read().decode("utf-8", errors="replace")
    except (OSError, urllib.error.URLError):
        return None


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def terminate_pid(
    pid: int | None,
    grace_s: float,
    *,
    enabled: bool = True,
    kill_fn: Callable[[int, int], None] = os.kill,
    alive_fn: Callable[[int], bool] = pid_alive,
    sleep_fn: Callable[[float], None] = time.sleep,
    clock_fn: Callable[[], float] = time.monotonic,
) -> dict[str, Any]:
    """终止 run 进程：先 SIGTERM，宽限期内未退出再 SIGKILL。"""
    action: dict[str, Any] = {"pid": pid, "signals": [], "action": "observed"}
    if not enabled or pid is None or pid <= 0:
        return action
    if not alive_fn(pid):
        action["action"] = "already_exited"
        return action
    action["action"] = "terminated"
    kill_fn(pid, signal.SIGTERM)
    action["signals"].append("SIGTERM")
    if grace_s <= 0:
        kill_fn(pid, signal.SIGKILL)
        action["signals"].append("SIGKILL")
        return action
    deadline = clock_fn() + grace_s
    while alive_fn(pid) and clock_fn() < deadline:
        sleep_fn(0.5)
    if alive_fn(pid):
        kill_fn(pid, signal.SIGKILL)
        action["signals"].append("SIGKILL")
    return action


# ---- 状态与哨兵日志 ----


def state_to_dict(state: SentinelState) -> dict[str, Any]:
    return asdict(state)


def state_from_dict(payload: dict[str, Any]) -> SentinelState:
    state = SentinelState()
    state.offsets = {
        str(key): int(value) for key, value in (payload.get("offsets") or {}).items()
    }
    state.completions = int(payload.get("completions") or 0)
    tokens = payload.get("tokens")
    state.tokens = float(tokens) if tokens is not None else None
    state.last_progress_ts = float(payload.get("last_progress_ts") or 0.0)
    state.started_ts = float(payload.get("started_ts") or 0.0)
    deferred = payload.get("deferred_since")
    state.deferred_since = float(deferred) if deferred is not None else None
    state.console_tail = str(payload.get("console_tail") or "")
    state.engine_tail = str(payload.get("engine_tail") or "")
    state.polls = int(payload.get("polls") or 0)
    state.last_hit = [str(item) for item in (payload.get("last_hit") or [])]
    return state


def init_state(config: SentinelConfig, now: float) -> SentinelState:
    """建初始状态：已有状态文件则续读，否则按当前文件大小记字节基线。"""
    state: SentinelState | None = None
    if config.state_path is not None and config.state_path.exists():
        try:
            state = state_from_dict(
                json.loads(config.state_path.read_text(encoding="utf-8"))
            )
        except (OSError, ValueError):
            state = None
    if state is None:
        state = SentinelState()
        for path in _monitored_files(config):
            state.offsets[str(path)] = _file_size(path)
    for path, offset in config.baseline_offsets.items():
        state.offsets[str(Path(path).expanduser())] = max(0, int(offset))
    if not state.started_ts:
        state.started_ts = now
    if not state.last_progress_ts:
        state.last_progress_ts = now
    return state


def save_state(config: SentinelConfig, state: SentinelState) -> None:
    if config.state_path is None:
        return
    config.state_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = config.state_path.with_suffix(config.state_path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8", newline="\n") as handle:
        json.dump(state_to_dict(state), handle, ensure_ascii=False, indent=2)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, config.state_path)


def append_sentinel_log(path: Path, record: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8", newline="\n") as handle:
        handle.write(
            json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n"
        )
        handle.flush()
        os.fsync(handle.fileno())


def _file_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except OSError:
        return 0


def _monitored_files(config: SentinelConfig) -> list[Path]:
    files = list(product_files(config.run_dir))
    if config.bench_console is not None:
        files.append(config.bench_console)
    files.extend(config.engine_logs)
    return files


def iso_utc(epoch: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch))


# ---- 单轮判定 ----


def _dedupe(items: list[tuple[str, str]]) -> tuple[list[str], list[str]]:
    conditions: list[str] = []
    details: list[str] = []
    for condition, detail in items:
        if condition not in conditions:
            conditions.append(condition)
        details.append(detail)
    return conditions, details


def run_cycle(
    config: SentinelConfig,
    state: SentinelState,
    now: float,
    *,
    metrics_text: str | None = None,
    gpu: dict[str, Any] | None = None,
    run_alive: bool | None = None,
) -> Hit | None:
    """执行一轮判定并更新状态；命中返回 Hit，未命中返回 None。

    ``metrics_text`` 与 ``gpu`` 传 None 时按配置自行拉取；传空串或空字典表示本轮
    没有读数。``run_alive`` 传 None 时按 run pid 查存活。
    """
    hits: list[tuple[str, str]] = []
    notes: list[str] = []
    new_product_rows = 0
    progress_events = 0
    completion_grew = False
    console_progress = False

    for path in product_files(config.run_dir):
        key = str(path)
        text, offset = read_increment(path, state.offsets.get(key, 0))
        state.offsets[key] = offset
        if not text:
            continue
        rows = iter_json_objects(text)
        new_product_rows += len(rows)
        hits.extend(find_product_hits(path, rows))
        completions = sum(
            1
            for row in rows
            if row.get("event") == "request_done" and row.get("completed")
        )
        if completions:
            state.completions += completions
            completion_grew = True
        progress_events += sum(
            1 for row in rows if str(row.get("event") or "") not in PERIODIC_EVENTS
        )

    if config.bench_console is not None:
        key = str(config.bench_console)
        text, offset = read_increment(config.bench_console, state.offsets.get(key, 0))
        state.offsets[key] = offset
        if text:
            state.console_tail = (state.console_tail + text)[-CONSOLE_TAIL_LIMIT:]
            console_progress = bool(text.strip())
            if text_has_http_500(text):
                hits.append(
                    (
                        CONDITION_HTTP_500,
                        f"bench console 出现 HTTP 500: {text.strip()[:200]}",
                    )
                )
        if has_traceback(state.console_tail):
            hits.append((CONDITION_BENCH_TRACEBACK, "bench console 出现 Traceback"))

    if metrics_text is None and config.metrics_url:
        fetched = fetch_metrics(config.metrics_url)
        metrics_text = fetched if fetched is not None else ""
        if fetched is None:
            notes.append("metrics 拉取失败")
    metrics = parse_metrics(metrics_text or "")
    tokens = token_total(metrics)
    token_grew = False
    if tokens is not None:
        if state.tokens is not None and tokens > state.tokens + 1e-9:
            token_grew = True
        state.tokens = tokens
    deferred = deferred_waiting(metrics)
    waiting = waiting_total(metrics)

    if gpu is None and config.gpu_enabled:
        gpu = read_nvidia_memory(config.nvidia_smi)
    gpu_ratio = gpu.get("ratio") if gpu else None
    if gpu_ratio is not None and gpu_ratio >= config.vram_ratio:
        hits.append(
            (
                CONDITION_VRAM,
                f"显存占用比例 {gpu_ratio:.3f} 达到阈值 {config.vram_ratio:.3f}",
            )
        )

    for path in config.engine_logs:
        key = str(path)
        text, offset = read_increment(path, state.offsets.get(key, 0))
        state.offsets[key] = offset
        if text:
            state.engine_tail = (state.engine_tail + text)[-ENGINE_TAIL_LIMIT:]
    fatal = find_engine_fatal(state.engine_tail)
    if fatal is not None:
        hits.append((CONDITION_ENGINE_FATAL, fatal.replace("\n", " ")[:300]))

    if completion_grew or progress_events or console_progress or token_grew:
        state.last_progress_ts = now

    alive = run_alive
    if alive is None:
        alive = True if config.run_pid is None else pid_alive(config.run_pid)

    if deferred is not None and deferred > 0:
        if state.deferred_since is None:
            state.deferred_since = now
        elif now - state.deferred_since >= config.deferred_s:
            hits.append(
                (
                    CONDITION_DEFERRED_STALL,
                    f"deferred 等待数 {deferred:g} 持续 {now - state.deferred_since:.0f} 秒",
                )
            )
    else:
        state.deferred_since = None

    past_grace = now - state.started_ts >= config.startup_grace_s
    if alive and past_grace and now - state.last_progress_ts >= config.stall_s:
        hits.append(
            (
                CONDITION_STALL,
                f"完成数与 token 计数 {now - state.last_progress_ts:.0f} 秒无推进",
            )
        )

    state.polls += 1
    if not hits:
        return None
    conditions, details = _dedupe(hits)
    state.last_hit = conditions
    counts = {
        "poll": state.polls,
        "completions": state.completions,
        "tokens_total": state.tokens,
        "deferred_waiting": deferred,
        "waiting_total": waiting,
        "gpu_used_ratio": gpu_ratio,
        "gpu_used_mib": (gpu or {}).get("used_mib"),
        "gpu_total_mib": (gpu or {}).get("total_mib"),
        "seconds_since_progress": round(now - state.last_progress_ts, 3),
        "deferred_seconds": (
            round(now - state.deferred_since, 3)
            if state.deferred_since is not None
            else None
        ),
        "new_product_rows": new_product_rows,
        "progress_events": progress_events,
        "run_alive": alive,
        "offsets": dict(state.offsets),
        "notes": notes,
    }
    return Hit(conditions=conditions, details=details, counts=counts)


# ---- CLI ----


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _env_int(name: str, default: int | None) -> int | None:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_list(name: str) -> list[str]:
    raw = os.environ.get(name, "")
    return [item.strip() for item in raw.split(",") if item.strip()]


def parse_baseline_offsets(items: list[str]) -> dict[str, int]:
    result: dict[str, int] = {}
    for item in items:
        path, sep, raw = item.rpartition("=")
        if not sep or not path:
            raise ValueError(f"--baseline-offset 需要 PATH=BYTES，收到 {item!r}")
        try:
            value = int(raw)
        except ValueError as exc:
            raise ValueError(f"--baseline-offset 字节数非法: {item!r}") from exc
        if value < 0:
            raise ValueError(f"--baseline-offset 字节数不能为负: {item!r}")
        result[str(Path(path).expanduser())] = value
    return result


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="sentinel.py", description="演练作废哨兵")
    parser.add_argument(
        "--run-dir",
        default=os.environ.get("KVFERRY_SENTINEL_RUN_DIR", ""),
        help="轮目录（KVFERRY_SENTINEL_RUN_DIR）",
    )
    parser.add_argument(
        "--run-pid",
        type=int,
        default=_env_int("KVFERRY_SENTINEL_RUN_PID", None),
        help="run 进程 pid（KVFERRY_SENTINEL_RUN_PID）",
    )
    parser.add_argument(
        "--bench-console",
        default=os.environ.get("KVFERRY_SENTINEL_BENCH_CONSOLE", ""),
        help="bench console 日志路径（KVFERRY_SENTINEL_BENCH_CONSOLE）",
    )
    parser.add_argument(
        "--engine-log",
        action="append",
        default=_env_list("KVFERRY_SENTINEL_ENGINE_LOGS"),
        metavar="PATH",
        help="引擎日志，可重复；逗号分隔 env（KVFERRY_SENTINEL_ENGINE_LOGS）",
    )
    parser.add_argument(
        "--metrics-url",
        default=os.environ.get(
            "KVFERRY_SENTINEL_METRICS_URL", "http://127.0.0.1:8000/metrics"
        ),
        help="vLLM /metrics 地址（KVFERRY_SENTINEL_METRICS_URL）",
    )
    parser.add_argument(
        "--sentinel-log",
        default=os.environ.get("KVFERRY_SENTINEL_LOG", ""),
        help="哨兵日志，缺省 run_dir/sentinel.log（KVFERRY_SENTINEL_LOG）",
    )
    parser.add_argument(
        "--state-file",
        default=os.environ.get("KVFERRY_SENTINEL_STATE", ""),
        help="状态文件，缺省 run_dir/sentinel_state.json（KVFERRY_SENTINEL_STATE）",
    )
    parser.add_argument(
        "--interval-s",
        type=float,
        default=_env_float("KVFERRY_SENTINEL_INTERVAL_S", 60.0),
    )
    parser.add_argument(
        "--stall-s", type=float, default=_env_float("KVFERRY_SENTINEL_STALL_S", 600.0)
    )
    parser.add_argument(
        "--deferred-s",
        type=float,
        default=_env_float("KVFERRY_SENTINEL_DEFERRED_S", 600.0),
    )
    parser.add_argument(
        "--startup-grace-s",
        type=float,
        default=_env_float("KVFERRY_SENTINEL_STARTUP_GRACE_S", 300.0),
    )
    parser.add_argument(
        "--vram-ratio",
        type=float,
        default=_env_float("KVFERRY_SENTINEL_VRAM_RATIO", 0.95),
    )
    parser.add_argument(
        "--grace-s", type=float, default=_env_float("KVFERRY_SENTINEL_GRACE_S", 30.0)
    )
    parser.add_argument(
        "--nvidia-smi",
        default=os.environ.get("KVFERRY_SENTINEL_NVIDIA_SMI", "nvidia-smi"),
    )
    parser.add_argument(
        "--baseline-offset",
        action="append",
        default=[],
        metavar="PATH=BYTES",
        help="显式指定某文件的起始字节基线，可重复",
    )
    parser.add_argument("--no-kill", action="store_true", help="只观测不终止 run 进程")
    parser.add_argument("--disable-vram", action="store_true", help="关闭显存判据")
    parser.add_argument(
        "--once", action="store_true", help="只轮询一次，便于接入与调试"
    )
    return parser


def config_from_args(args: argparse.Namespace) -> SentinelConfig:
    run_dir = Path(args.run_dir).expanduser() if args.run_dir else Path("")
    sentinel_log = (
        Path(args.sentinel_log).expanduser()
        if args.sentinel_log
        else run_dir / "sentinel.log"
    )
    state_path = (
        Path(args.state_file).expanduser()
        if args.state_file
        else run_dir / "sentinel_state.json"
    )
    return SentinelConfig(
        run_dir=run_dir,
        run_pid=args.run_pid,
        bench_console=Path(args.bench_console).expanduser()
        if args.bench_console
        else None,
        engine_logs=[Path(item).expanduser() for item in args.engine_log],
        metrics_url=args.metrics_url or "",
        sentinel_log=sentinel_log,
        state_path=state_path if str(state_path) else None,
        interval_s=args.interval_s,
        stall_s=args.stall_s,
        deferred_s=args.deferred_s,
        startup_grace_s=args.startup_grace_s,
        vram_ratio=args.vram_ratio,
        grace_s=args.grace_s,
        kill=not args.no_kill,
        gpu_enabled=not args.disable_vram,
        nvidia_smi=args.nvidia_smi,
        baseline_offsets=parse_baseline_offsets(args.baseline_offset),
    )


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        config = config_from_args(args)
    except ValueError as exc:
        print(f"sentinel: {exc}", file=sys.stderr)
        return 1
    if not args.run_dir:
        print("sentinel: --run-dir 必填", file=sys.stderr)
        return 2

    now = time.time()
    state = init_state(config, now)
    append_sentinel_log(
        config.sentinel_log,
        {
            "ts": iso_utc(now),
            "event": "start",
            "run_dir": str(config.run_dir),
            "run_pid": config.run_pid,
            "baseline_ts": iso_utc(now),
            "offsets": dict(state.offsets),
            "config": {
                "interval_s": config.interval_s,
                "stall_s": config.stall_s,
                "deferred_s": config.deferred_s,
                "startup_grace_s": config.startup_grace_s,
                "vram_ratio": config.vram_ratio,
                "grace_s": config.grace_s,
                "kill": config.kill,
            },
        },
    )

    while True:
        now = time.time()
        hit = run_cycle(config, state, now)
        save_state(config, state)
        if hit is not None:
            action = terminate_pid(config.run_pid, config.grace_s, enabled=config.kill)
            append_sentinel_log(
                config.sentinel_log,
                {
                    "ts": iso_utc(now),
                    "event": "invalidated",
                    "conditions": hit.conditions,
                    "details": hit.details,
                    "counts": hit.counts,
                    "run_pid": config.run_pid,
                    "action": action,
                },
            )
            save_state(config, state)
            return 2
        if config.run_pid is not None and not pid_alive(config.run_pid):
            append_sentinel_log(
                config.sentinel_log,
                {
                    "ts": iso_utc(now),
                    "event": "run_exited",
                    "run_pid": config.run_pid,
                    "counts": {
                        "completions": state.completions,
                        "tokens_total": state.tokens,
                    },
                },
            )
            return 0
        if args.once:
            return 0
        time.sleep(config.interval_s)


if __name__ == "__main__":
    raise SystemExit(main())
