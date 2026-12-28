# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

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


def check_efforts(url, model):
    base = {
        "model": model,
        "backend": "cuda",
        "temperature": 0,
        "max_tokens": 512,
        "messages": [
            {"role": "user", "content": "What is 2 + 2? Reply with just the digit."}
        ],
    }
    batch = []
    expected = {}
    for effort in ("off", "low", "high", "xhigh"):
        body = dict(base, reasoning_effort=effort)
        with generate(url, body) as response:
            result = json.load(response)
        choice = result["choices"][0]
        message = choice["message"]
        assert choice["finish_reason"] == "stop" and "4" in message["content"], effort
        assert bool(message.get("reasoning_content")) == (effort != "off"), effort
        expected[effort] = message
        parts = {"content": [], "reasoning_content": []}
        with generate(url, dict(body, stream=True)) as stream:
            for line in stream:
                if line.startswith(b"data:") and line[5:].strip() != b"[DONE]":
                    for update in json.loads(line[5:])["choices"]:
                        for field in parts:
                            parts[field].append(update["delta"].get(field) or "")
        for field in parts:
            assert "".join(parts[field]) == (message.get(field) or ""), (effort, field)
        batch.append({"custom_id": effort, "body": body})
        print(f"{effort} matched across scalar and streamed replies", flush=True)
    with generate(url + "/batch", {"mode": "sync", "requests": batch}) as response:
        items = json.load(response)["data"]
    assert len(items) == len(batch)
    for item in items:
        msg = item["response"]["choices"][0]["message"]
        reference = expected[item["custom_id"]]
        for field in ("content", "reasoning_content"):
            assert msg.get(field) == reference.get(field)
    for options, level in [
        ({}, "off"),
        ({"chat_template_kwargs": {"enable_thinking": False}}, "off"),
        ({"chat_template_kwargs": {"enable_thinking": True}}, "high"),
    ]:
        with generate(url, dict(base, **options)) as response:
            assert json.load(response)["choices"][0]["message"] == expected[level]
    with generate(url, dict(base, reasoning_effort="high", max_tokens=1)) as response:
        choice = json.load(response)["choices"][0]
    assert choice["finish_reason"] == "length"
    assert not choice["message"]["content"] and choice["message"].get(
        "reasoning_content"
    )
    history = base["messages"] + [
        {"role": "assistant", "content": "4"},
        {"role": "user", "content": "Double it."},
    ]

    def prompt_tokens(messages):
        with generate(url, dict(base, messages=messages, max_tokens=1)) as response:
            return json.load(response)["usage"]["prompt_tokens"]

    without_reasoning = prompt_tokens(history)
    history[1]["reasoning_content"] = "I added two and two."
    assert prompt_tokens(history) > without_reasoning
    for effort, switch in [("medium", None), (1, None), ("off", True), ("low", False)]:
        body = dict(base, reasoning_effort=effort)
        if switch is not None:
            body["chat_template_kwargs"] = {"enable_thinking": switch}
        try:
            with generate(url, body):
                raise AssertionError((effort, switch))
        except HTTPError as err:
            assert err.code == 400 and json.load(err)["error"] == "INVALID_REQUEST"


def check_concurrent(url, cases):
    def verify(case):
        body, expected = case
        with generate(url, body) as response:
            result = json.load(response)
        assert result["choices"][0]["message"]["content"] == expected, result

    with ThreadPoolExecutor(max_workers=2) as workers:
        list(workers.map(verify, cases[:2]))


def check_decode_lanes(url, model):
    def request(country):
        text = (
            f"What is the capital of {country}? Reply with the name of the city only. "
            "Then count from 1 to 12, separated by commas."
        )
        body = {
            "model": model,
            "backend": "cuda",
            "messages": [{"role": "user", "content": text}],
            "reasoning_effort": "off",
            "temperature": 0,
            "max_tokens": 24,
            "cache_dtype": "f16",
        }
        with generate(url, body) as response:
            result = json.load(response)
        return result["choices"][0]["message"]["content"], result["usage"]

    countries = ["Japan", "France", "Italy", "Germany"]
    serial = list(map(request, countries))
    for (text, usage), city in zip(serial, ["Tokyo", "Paris", "Rome", "Berlin"]):
        assert city in text and usage["completion_tokens"] == 24, (text, usage)
    with ThreadPoolExecutor(max_workers=4) as workers:
        for _ in range(4):
            concurrent = list(workers.map(request, countries))
            assert concurrent == serial, (concurrent, serial)
    print(
        "Four rounds of concurrent F16 decode matched all serial responses.", flush=True
    )


def check_mtp(url, model):
    """Run with ANTFLY_QWEN4_CUDA_MTP=1 and the ModelOpt checkpoint."""
    def request(prompt, limit, **overrides):
        body = dict(model=model, backend="cuda", max_tokens=limit, temperature=0,
                    messages=[dict(role="user", content=prompt)], reasoning_effort="off",
                    prompt_cache=False, cache_dtype="f16")
        body.update(overrides)
        with generate(url, body) as response:
            result = json.load(response)
        choice = result["choices"][0]
        return (choice["message"]["content"], choice["finish_reason"], result["usage"]), result.get("speculation")

    # Include non-divisible tails, early EOS, repeated prefixes, code, and
    # prompts long enough to use tiled prefill and split decode attention.
    cases = [
        ("What is the capital of Japan? Reply with just the city name.", 16),
        ("Print the integers from 1 through 100, separated by commas.", 37),
        ("Write Python that performs a binary search. Include tests.", 65),
        ("A record has fields name and count. " * 75 + "Describe a schema and give five example records.", 42),
    ]
    cases.append(("请用中文描述如何设计分布式存储系统。", 39))
    baseline = []
    for text, limit in cases:
        expected, _ = request(text, limit)
        baseline.append(expected)
        assert expected[0]
        for k in (1, 2, 3):
            actual, status = request(text, limit, speculation_policy="force", speculative_k=k)
            assert status and status["decision"] == "forced", status
            assert actual == expected, (k, actual, expected)
        actual, status = request(text, limit, speculation_policy="auto", speculative_k=3)
        assert status and status["policy"] == "auto", status
        assert actual == expected, (actual, expected)

    # Mix independently sized proposal chains on all four execution streams.
    with ThreadPoolExecutor(max_workers=4) as pool:
        pending = [pool.submit(request, text, limit, speculation_policy="force", speculative_k=1 + i % 3)
                   for i, (text, limit) in enumerate(cases[1:])]
        for future, expected in zip(pending, baseline[1:]):
            actual, status = future.result()
            assert status and status["decision"] == "forced", status
            assert actual == expected, (actual, expected)
    text = cases[1][0]
    for limit, policy, decision in [(2, "force", "disabled_unavailable"), (17, "off", "disabled_off")]:
        expected, _ = request(text, limit)
        actual, status = request(text, limit, speculation_policy=policy)
        assert actual == expected and status["decision"] == decision, (actual, status)
    expected, _ = request(text, 17, cache_dtype="fp8")
    actual, status = request(text, 17, cache_dtype="fp8", speculation_policy="force")
    assert actual == expected and status["decision"] == "disabled_unavailable", (actual, status)
    try:
        request(text, 17, speculative_k=4)
    except HTTPError as err:
        assert err.code == 400, err
    else:
        raise AssertionError("out-of-range MTP window was accepted")
    print("Qwen4 MTP matched greedy text, finish reasons and usage for all windows and fallback cases.", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8090/ai/v1/generate")
    parser.add_argument("--model", required=True)
    parser.add_argument("--mtp", action="store_true", help="Compare all bundled MTP windows with greedy F16 decode")
    parser.add_argument(
        "--decode-lanes",
        action="store_true",
        help="Check four distinct concurrent requests against serial decode",
    )
    parser.add_argument("comparisons", type=Path, nargs="*")
    args = parser.parse_args()
    if args.mtp:
        check_mtp(args.url, args.model)
    if args.decode_lanes:
        check_decode_lanes(args.url, args.model)
    if (args.mtp or args.decode_lanes) and not args.comparisons:
        raise SystemExit(0)
    check_efforts(args.url, args.model)
    cases = [check(args.url, args.model, comparison) for comparison in args.comparisons]
    if len(cases) >= 2:
        check_concurrent(args.url, cases)
        print(
            "Both concurrent requests matched their respective continuations.",
            flush=True,
        )
