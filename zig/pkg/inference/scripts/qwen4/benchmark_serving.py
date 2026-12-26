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

"""Measure warm Qwen4 HTTP serving on the DGX Spark comparison workloads."""

import argparse
import hashlib
import json
import uuid
from concurrent.futures import ThreadPoolExecutor
from statistics import mean, median
from time import perf_counter

from check_serving import generate

ESSAY = (
    "Write a detailed, multi-section technical essay (at least 1500 words) on the history of "
    "the GPU, from fixed-function graphics pipelines to modern AI accelerators. Use headings."
)
FILLER = (
    "The quick brown fox jumps over the lazy dog near the riverbank at dawn. " * 560
)


def stream(url, model, prompt, limit, engine="native"):
    body = {
        "model": model,
        "temperature": 0,
        "reasoning_effort": "none" if engine == "vllm" else "off",
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": limit,
        "stream": True,
        "stream_options": {"include_usage": True},
    }
    if engine == "native":
        body.update(backend="cuda", cache_dtype="fp8")
    first = last = usage = None
    digest = hashlib.sha256()
    done = False
    start = perf_counter()
    with generate(url, body) as response:
        for line in response:
            if not line.startswith(b"data:"):
                continue
            payload = line[5:].strip()
            if payload == b"[DONE]":
                done = True
                break
            event = json.loads(payload)
            if "error" in event:
                raise RuntimeError(event["error"])
            usage = event.get("usage") or usage
            for choice in event.get("choices", []):
                text = choice.get("delta", {}).get("content")
                if text:
                    last = perf_counter()
                    if first is None:
                        first = last
                    digest.update(text.encode())
    if not done or not usage or first is None:
        raise RuntimeError("Incomplete generation stream")
    tokens = usage["completion_tokens"]
    return {
        "prompt_tokens": usage["prompt_tokens"],
        "completion_tokens": tokens,
        "ttft_s": first - start,
        "decode_tok_s": (tokens - 1) / (last - first) if last > first else None,
        "text_sha256": digest.hexdigest(),
    }


def long_prompt(url, model, nonce=None, engine="native"):
    nonce = nonce or uuid.uuid4().hex
    prompt = f"[{nonce}] {FILLER}\nSummarize the text above in one line."
    result = stream(url, model, prompt, 32, engine)
    if not 9000 <= result["prompt_tokens"] < 9100:
        raise RuntimeError(
            f"Expected a 9K Qwen4 prompt, received {result['prompt_tokens']} tokens"
        )
    return {"nonce": nonce, **result}


def prompt_nonce(seed, key):
    if seed is None:
        return uuid.uuid4().hex
    return hashlib.sha256(f"{seed}-{key}".encode()).hexdigest()[:32]


def concurrent_long(url, model, engine="native", prompt_seed=None):
    nonces = [prompt_nonce(prompt_seed, f"concurrent-long-{lane}") for lane in range(4)]
    with ThreadPoolExecutor(max_workers=4) as workers:
        start = perf_counter()
        requests = [
            workers.submit(long_prompt, url, model, nonce, engine) for nonce in nonces
        ]
        replies = [request.result() for request in requests]
        elapsed = perf_counter() - start
    for reply in replies:
        serial = long_prompt(url, model, reply["nonce"], engine)
        if any(
            reply[key] != serial[key]
            for key in ("text_sha256", "prompt_tokens", "completion_tokens")
        ):
            raise RuntimeError(
                f"Concurrent long response differs for nonce {reply['nonce']}"
            )
    return {"requests": replies, "wall_s": elapsed}


def benchmark(url, model, runs, essay_tokens=512, engine="native", prompt_seed=None):
    stream(url, model, "Say hi.", 16, engine)
    nonces = [prompt_nonce(prompt_seed, i) for i in range(runs)]
    short = (
        [
            stream(
                url,
                model,
                f"[{nonce[:8]}] In one sentence, what is unified memory?",
                64,
                engine,
            )
            for nonce in nonces
        ]
        if prompt_seed is not None
        else []
    )
    essays = [stream(url, model, ESSAY, essay_tokens, engine) for _ in range(runs)]
    variants = [f"{ESSAY} (Variant {i})" for i in range(4)]

    def variant(prompt):
        return stream(url, model, prompt, essay_tokens, engine)

    serial = [variant(prompt) for prompt in variants]
    if any(row["completion_tokens"] != essay_tokens for row in essays + serial):
        raise RuntimeError(f"Expected {essay_tokens} output tokens from each essay")
    waves = []
    with ThreadPoolExecutor(max_workers=4) as workers:
        for _ in range(runs):
            start = perf_counter()
            concurrent = list(workers.map(variant, variants))
            elapsed = perf_counter() - start
            for index, (row, reference) in enumerate(zip(concurrent, serial)):
                for key in ("prompt_tokens", "completion_tokens"):
                    if row[key] != reference[key]:
                        raise RuntimeError(
                            f"Concurrent essay {index} differs from serial in {key}"
                        )
                row["matches_serial_text"] = (
                    row["text_sha256"] == reference["text_sha256"]
                )
                if engine == "native" and not row["matches_serial_text"]:
                    raise RuntimeError(
                        f"Concurrent essay {index} differs from serial in text_sha256"
                    )
            waves.append(
                {
                    "requests": concurrent,
                    "wall_s": elapsed,
                    "aggregate_tok_s": sum(
                        row["completion_tokens"] for row in concurrent
                    )
                    / elapsed,
                }
            )

    long = [long_prompt(url, model, nonce, engine) for nonce in nonces]
    return {
        "engine": engine,
        "model": model,
        "essay_tokens": essay_tokens,
        "single_decode_tok_s": mean(row["decode_tok_s"] for row in essays),
        "single_median_decode_tok_s": median(row["decode_tok_s"] for row in essays),
        "short": short,
        "short_ttft_median_s": median(row["ttft_s"] for row in short)
        if short
        else None,
        "four_aggregate_tok_s": waves[0]["aggregate_tok_s"],
        "four_median_aggregate_tok_s": median(
            wave["aggregate_tok_s"] for wave in waves
        ),
        "long_ttft_median_s": median(row["ttft_s"] for row in long),
        "single": essays,
        "four_wall_s": waves[0]["wall_s"],
        "four": waves[0]["requests"],
        "four_runs": waves,
        "long": long,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", help="override the engine's local generation endpoint")
    parser.add_argument("--model", default="qwen/Qwen4-35B-A3B-Q4_K_M")
    parser.add_argument("--engine", choices=("native", "vllm"), default="native")
    parser.add_argument(
        "--prompt-seed",
        help="replay identical short and 9K prefixes across runs or engines",
    )
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument(
        "--essay-tokens",
        type=int,
        default=512,
        help="required output length for the solo and four-client essays",
    )
    parser.add_argument(
        "--concurrent-long",
        action="store_true",
        help="also send four fresh 9K prompts simultaneously",
    )
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    if args.essay_tokens < 2:
        parser.error("--essay-tokens must be at least two to measure decode rate")
    url = args.url or (
        "http://127.0.0.1:8000/v1/chat/completions"
        if args.engine == "vllm"
        else "http://127.0.0.1:8090/ai/v1/generate"
    )
    result = benchmark(
        url, args.model, args.runs, args.essay_tokens, args.engine, args.prompt_seed
    )
    if args.concurrent_long:
        result["four_long"] = concurrent_long(
            url, args.model, args.engine, args.prompt_seed
        )
    print(json.dumps(result, indent=2))
