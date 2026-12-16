#!/usr/bin/env python3
"""PD 两段路由器：先向 P 发预填（max_tokens=1，do_remote_decode），拿回
kv_transfer_params 后向 D 发同 prompt 的解码段（do_remote_prefill），可选第三段
向 --baseline-url 直发同 prompt 作对照（不经 PD）。

只用标准库。结果按段落盘 JSON，含请求体原文、状态码、耗时、P 的预填 token 数、
D 的首 token 与 logprobs 与 P 返回的原始 kv_transfer_params，供人工复核。
任何一段失败即显式报错并以非 0 退出，不降级、不重试。

用法：
  python3 scripts/pd_router.py --p-url http://127.0.0.1:8100/v1 \
      --d-url http://127.0.0.1:8101/v1 --prompt "hello" --max-tokens 4 \
      --out /tmp/kvferry-pd-evidence/gate.json
"""

import argparse
import http.client
import json
import os
import sys
import time
import urllib.parse

DEFAULT_MODEL = "Qwen/Qwen3-1.7B"


class RouterError(Exception):
    """路由器失败口径：任何一段不通都抛到这里，统一非 0 退出。"""


def _split_url(url, label):
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise RouterError(f"{label} 不是合法 http(s) URL：{url!r}")
    prefix = parsed.path.rstrip("/")
    if not prefix.endswith("/v1"):
        raise RouterError(f"{label} 需指向 /v1 端点，当前路径 {parsed.path!r}")
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    return parsed.scheme, parsed.hostname, port, f"{prefix}/completions"


def _post(scheme, host, port, endpoint, body, timeout_s, api_key=None):
    payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
    conn_cls = (
        http.client.HTTPSConnection if scheme == "https" else http.client.HTTPConnection
    )
    conn = conn_cls(host, port, timeout=timeout_s)
    started = time.perf_counter()
    try:
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"
        conn.request(
            "POST",
            endpoint,
            body=payload,
            headers=headers,
        )
        response = conn.getresponse()
        raw = response.read().decode("utf-8", "replace")
        status = response.status
    finally:
        conn.close()
    elapsed_ms = round((time.perf_counter() - started) * 1000, 3)
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RouterError(
            f"{endpoint} 响应非 JSON（HTTP {status}）：{exc}: {raw[:400]}"
        ) from None
    if status < 200 or status >= 300:
        raise RouterError(f"{endpoint} HTTP {status}：{raw[:800]}")
    return status, elapsed_ms, parsed


def _prompt_value(args):
    if args.prompt_tokens is not None:
        try:
            tokens = json.loads(args.prompt_tokens)
        except json.JSONDecodeError as exc:
            raise RouterError(f"--prompt-tokens 不是合法 JSON 数组：{exc}") from None
        if not isinstance(tokens, list) or not all(isinstance(t, int) for t in tokens):
            raise RouterError(f"--prompt-tokens 必须是整数 JSON 数组，当前 {tokens!r}")
        return tokens
    if args.prompt is None:
        raise RouterError("必须给 --prompt 或 --prompt-tokens")
    return args.prompt


def _body(model, prompt, max_tokens, args, kv_params=None):
    body = {
        "model": model,
        "prompt": prompt,
        "max_tokens": max_tokens,
        "temperature": args.temperature,
        # 判据④ 要比首 token id，非流式 completions 只有带这个开关才回 token_ids。
        "return_token_ids": True,
    }
    if args.logprobs is not None:
        body["logprobs"] = args.logprobs
    if kv_params is not None:
        body["kv_transfer_params"] = kv_params
    return body


def _choice(response):
    choices = response.get("choices")
    if not choices:
        raise RouterError(f"响应缺 choices：{json.dumps(response)[:600]}")
    return choices[0]


def _first_token(choice):
    token_ids = choice.get("token_ids")
    logprobs = choice.get("logprobs") or {}
    text_tokens = logprobs.get("tokens") or []
    token_id = token_ids[0] if token_ids else None
    token_text = text_tokens[0] if text_tokens else None
    if token_id is None and token_text is None:
        raise RouterError(f"响应取不到首 token：{json.dumps(choice)[:600]}")
    return token_id, token_text


def _logprobs_of(choice):
    """有哪个记哪个：content logprobs 与 prompt_logprobs。"""
    record = {}
    if choice.get("logprobs") is not None:
        record["content"] = choice["logprobs"]
    if choice.get("prompt_logprobs") is not None:
        record["prompt_logprobs"] = choice["prompt_logprobs"]
    if not record:
        raise RouterError("响应既无 logprobs 也无 prompt_logprobs，检查 --logprobs")
    return record


def main(argv):
    parser = argparse.ArgumentParser(description="PD 两段路由器（P 预填 → D 解码）")
    parser.add_argument("--p-url", required=True, help="P 引擎的 /v1 地址")
    parser.add_argument("--d-url", required=True, help="D 引擎的 /v1 地址")
    parser.add_argument("--prompt", help="文本 prompt")
    parser.add_argument("--prompt-tokens", help="已分词 prompt，JSON 整数数组")
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--max-tokens", type=int, default=16)
    parser.add_argument("--temperature", type=float, default=0.0)
    parser.add_argument("--logprobs", type=int, default=1)
    parser.add_argument("--baseline-url", help="对照段地址（不经 PD）")
    parser.add_argument("--out", help="结果 JSON 落盘路径")
    parser.add_argument("--timeout-s", type=float, default=120.0)
    parser.add_argument(
        "--api-key",
        default=os.environ.get("KVFERRY_PD_ENGINE_API_KEY"),
        help="引擎 Bearer 凭据；缺省读 KVFERRY_PD_ENGINE_API_KEY",
    )
    parser.add_argument("--dry-run", action="store_true", help="只打印请求体，不发请求")
    args = parser.parse_args(argv)

    prompt = _prompt_value(args)
    p_target = _split_url(args.p_url, "--p-url")
    d_target = _split_url(args.d_url, "--d-url")
    b_target = (
        _split_url(args.baseline_url, "--baseline-url") if args.baseline_url else None
    )

    prefill_body = _body(args.model, prompt, 1, args, {"do_remote_decode": True})
    stages = {"prefill": {"url": args.p_url, "request_body": prefill_body}}

    if args.dry_run:
        printable = {"prefill": prefill_body}
        decode_body = _body(
            args.model,
            prompt,
            args.max_tokens,
            args,
            {
                "do_remote_prefill": True,
                "remote_engine_id": "<P 返回值>",
                "remote_request_id": "<P 返回值>",
                "remote_host": "<P 返回值>",
                "remote_port": "<P 返回值>",
                "tp_size": "<P 返回值>",
                "remote_block_ids": "<P 返回值>",
            },
        )
        printable["decode"] = decode_body
        if b_target:
            printable["baseline"] = _body(args.model, prompt, args.max_tokens, args)
        print(json.dumps(printable, ensure_ascii=False, indent=2))
        return 0

    status, elapsed, response = _post(*p_target, prefill_body, args.timeout_s, args.api_key)
    p_choice = _choice(response)
    p_tokens, p_text = _first_token(p_choice)
    kv_params = response.get("kv_transfer_params")
    if not isinstance(kv_params, dict) or not kv_params:
        raise RouterError(
            f"P 未返回 kv_transfer_params，PD 段无法接续：{json.dumps(response)[:600]}"
        )
    stages["prefill"].update(
        {
            "status": status,
            "elapsed_ms": elapsed,
            "prefill_tokens": (response.get("usage") or {}).get("prompt_tokens"),
            "first_token_id": p_tokens,
            "first_token_text": p_text,
            "kv_transfer_params": kv_params,
        }
    )

    decode_params = dict(kv_params)
    decode_params["do_remote_prefill"] = True
    decode_params["do_remote_decode"] = False
    decode_body = _body(args.model, prompt, args.max_tokens, args, decode_params)
    stages["decode"] = {"url": args.d_url, "request_body": decode_body}
    status, elapsed, response = _post(*d_target, decode_body, args.timeout_s, args.api_key)
    d_choice = _choice(response)
    d_tokens, d_text = _first_token(d_choice)
    stages["decode"].update(
        {
            "status": status,
            "elapsed_ms": elapsed,
            "first_token_id": d_tokens,
            "first_token_text": d_text,
            "output_text": d_choice.get("text"),
            "token_ids": d_choice.get("token_ids"),
            "logprobs": _logprobs_of(d_choice),
            "usage": response.get("usage"),
            "kv_transfer_params": response.get("kv_transfer_params"),
        }
    )

    if b_target:
        baseline_body = _body(args.model, prompt, args.max_tokens, args)
        stages["baseline"] = {"url": args.baseline_url, "request_body": baseline_body}
        status, elapsed, response = _post(*b_target, baseline_body, args.timeout_s, args.api_key)
        b_choice = _choice(response)
        b_tokens, b_text = _first_token(b_choice)
        stages["baseline"].update(
            {
                "status": status,
                "elapsed_ms": elapsed,
                "first_token_id": b_tokens,
                "first_token_text": b_text,
                "output_text": b_choice.get("text"),
                "token_ids": b_choice.get("token_ids"),
                "logprobs": _logprobs_of(b_choice),
                "usage": response.get("usage"),
            }
        )

    result = {
        "model": args.model,
        "prompt": prompt,
        "max_tokens": args.max_tokens,
        "temperature": args.temperature,
        "logprobs": args.logprobs,
        "stages": stages,
        "prefill_tokens": stages["prefill"]["prefill_tokens"],
        "prefill_kv_transfer_params": stages["prefill"]["kv_transfer_params"],
        "decode_first_token_id": stages["decode"]["first_token_id"],
        "decode_first_token_text": stages["decode"]["first_token_text"],
        "decode_output_text": stages["decode"]["output_text"],
    }
    text = json.dumps(result, ensure_ascii=False, indent=2, default=str)
    if args.out:
        parent = os.path.dirname(os.path.abspath(args.out))
        os.makedirs(parent, exist_ok=True)
        with open(args.out, "w", encoding="utf-8") as handle:
            handle.write(text + "\n")
        print(f"pd_router: 结果写入 {args.out}")
    print(text)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except RouterError as exc:
        print(f"pd_router: 失败：{exc}", file=sys.stderr)
        sys.exit(1)
    except OSError as exc:
        print(f"pd_router: 网络失败：{exc}", file=sys.stderr)
        sys.exit(1)
