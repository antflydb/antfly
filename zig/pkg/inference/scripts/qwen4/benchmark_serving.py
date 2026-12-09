# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0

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


def stream(url, model, prompt, limit):
    body = {
        "model": model,
        "backend": "cuda",
        "cache_dtype": "fp8",
        "temperature": 0,
        "reasoning_effort": "off",
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": limit,
        "stream": True,
        "stream_options": {"include_usage": True},
    }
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


def long_prompt(url, model, nonce=None):
    nonce = nonce or uuid.uuid4().hex
    prompt = f"[{nonce}] {FILLER}\nSummarize the text above in one line."
    result = stream(url, model, prompt, 32)
    if not 9000 <= result["prompt_tokens"] < 9100:
        raise RuntimeError(
            f"Expected a 9K Qwen4 prompt, received {result['prompt_tokens']} tokens"
        )
    return {"nonce": nonce, **result}


def concurrent_long(url, model):
    with ThreadPoolExecutor(max_workers=4) as workers:
        start = perf_counter()
        requests = [workers.submit(long_prompt, url, model) for _ in range(4)]
        replies = [request.result() for request in requests]
        elapsed = perf_counter() - start
    for reply in replies:
        serial = long_prompt(url, model, reply["nonce"])
        if any(
            reply[key] != serial[key]
            for key in ("text_sha256", "prompt_tokens", "completion_tokens")
        ):
            raise RuntimeError(
                f"Concurrent long response differs for nonce {reply['nonce']}"
            )
    return {"requests": replies, "wall_s": elapsed}


def benchmark(url, model, runs, essay_tokens=512):
    stream(url, model, "Say hi.", 16)
    essays = [stream(url, model, ESSAY, essay_tokens) for _ in range(runs)]
    variants = [f"{ESSAY} (Variant {i})" for i in range(4)]

    def variant(prompt):
        return stream(url, model, prompt, essay_tokens)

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
                for key in ("prompt_tokens", "completion_tokens", "text_sha256"):
                    if row[key] != reference[key]:
                        raise RuntimeError(
                            f"Concurrent essay {index} differs from serial in {key}"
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

    long = [long_prompt(url, model) for _ in range(runs)]
    return {
        "model": model,
        "essay_tokens": essay_tokens,
        "single_decode_tok_s": mean(row["decode_tok_s"] for row in essays),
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
    parser.add_argument("--url", default="http://127.0.0.1:8090/ai/v1/generate")
    parser.add_argument("--model", default="qwen/Qwen4-35B-A3B-Q4_K_M")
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
    result = benchmark(args.url, args.model, args.runs, args.essay_tokens)
    if args.concurrent_long:
        result["four_long"] = concurrent_long(args.url, args.model)
    print(json.dumps(result, indent=2))
