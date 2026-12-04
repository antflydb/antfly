# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Check the production generate endpoint against saved native greedy comparisons."""

import argparse
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen


def generate(url, body):
    request = Request(
        url,
        headers={"Content-Type": "application/json"},
        data=json.dumps(body).encode(),
    )
    return urlopen(request, timeout=600)


def check(url, model, directory):
    summary = json.loads((directory / "summary.json").read_text())
    prompt = (directory / "prompt.txt").read_text()
    prefix = "<|im_start|>system\nReasoning effort is set to off.<|im_end|>\n<|im_start|>user\n"
    suffix = "<|im_end|>\n<|im_start|>assistant\n<think></think>"
    assert prompt.startswith(prefix) and prompt.endswith(suffix), (
        "unexpected fixture template"
    )
    body = {
        "model": model,
        "backend": "cuda",
        "max_tokens": summary["positions"],
        "messages": [{"role": "user", "content": prompt[len(prefix) : -len(suffix)]}],
        "temperature": 0,
        "chat_template_kwargs": {"enable_thinking": False},
    }
    with generate(url, body) as response:
        result = json.load(response)
    choice = result["choices"][0]
    expected = summary["native_greedy"]["completion"]
    assert choice["message"]["content"] == expected, (choice, expected)
    assert choice["finish_reason"] == "length", choice
    assert result["usage"]["prompt_tokens"] == summary["prompt_tokens"], result["usage"]
    assert result["usage"]["completion_tokens"] == body["max_tokens"], result["usage"]
    with generate(
        url, dict(body, stream=True, stream_options={"include_usage": True})
    ) as stream:
        chunks, usage, finish, done = [], None, None, False
        for line in stream:
            if not line.startswith(b"data:"):
                continue
            data = line[5:].strip()
            if data == b"[DONE]":
                done = True
                break
            event = json.loads(data)
            if event.get("usage"):
                usage = event["usage"]
            for choice in event.get("choices", []):
                chunks.append(choice.get("delta", {}).get("content") or "")
                finish = choice.get("finish_reason") or finish
    assert done and finish == "length" and "".join(chunks) == expected, (
        chunks,
        finish,
        done,
    )
    assert usage and usage["prompt_tokens"] == summary["prompt_tokens"], usage
    assert usage["completion_tokens"] == body["max_tokens"], usage
    item = {"custom_id": directory.name, "body": body}
    with generate(url + "/batch", {"mode": "sync", "requests": [item]}) as response:
        batch = json.load(response)["data"][0]
    assert batch["custom_id"] == directory.name and not batch.get("error"), batch
    assert batch["response"]["choices"][0]["message"]["content"] == expected, batch
    assert batch["response"]["usage"]["prompt_tokens"] == summary["prompt_tokens"], (
        batch
    )
    last_valid = 2048 - summary["prompt_tokens"] + 1
    if summary["prompt_tokens"] == 2000:
        with generate(url, dict(body, max_tokens=last_valid)) as response:
            boundary = json.load(response)
        assert boundary["choices"][0]["message"]["content"].startswith(expected), (
            boundary
        )
        assert 0 < boundary["usage"]["completion_tokens"] <= last_valid, boundary
    for overrides, code in [
        ({"max_tokens": last_valid + 1}, "INPUT_TOKENS_EXCEEDED"),
        ({"temperature": 0.7, "stream": True}, "UNSUPPORTED_FEATURE"),
    ]:
        try:
            with generate(url, dict(body, **overrides)) as response:
                raise AssertionError(
                    f"unsupported request succeeded: {response.status}"
                )
        except HTTPError as err:
            detail = err.read().decode()
            assert err.code in (400, 413) and code in detail, (err.code, detail)
    print(
        f"HTTP, stream and batch matched for {summary['prompt_tokens']} prompt tokens and "
        f"{body['max_tokens']} output tokens: {expected!r}",
        flush=True,
    )

    return body, expected


def check_concurrent(url, cases):
    def verify(case):
        body, expected = case
        with generate(url, body) as response:
            result = json.load(response)
        assert result["choices"][0]["message"]["content"] == expected, result

    with ThreadPoolExecutor(max_workers=2) as workers:
        list(workers.map(verify, cases[:2]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8090/ai/v1/generate")
    parser.add_argument("--model", required=True)
    parser.add_argument("comparisons", type=Path, nargs="+")
    args = parser.parse_args()
    cases = [check(args.url, args.model, comparison) for comparison in args.comparisons]
    if len(cases) >= 2:
        check_concurrent(args.url, cases)
        print(
            "Both concurrent requests matched their respective continuations.",
            flush=True,
        )
