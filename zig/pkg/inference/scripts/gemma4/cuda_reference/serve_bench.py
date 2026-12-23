#!/usr/bin/env python3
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

"""Warm-server prefill (and optional decode) latency of our server against llama-server.

    serve_bench.py <out.json> <reps> <lengths csv of 15,200,800,3000> <decode 0|1> name=kind=url=model ...

kind is `ours` (antfly-inference-dev run, model = <org>/<name> under the model
store) or `llama` (llama-server, model ignored). Each request asks for one
token, so the wall time is the prefill; a nonce in the prompt defeats prompt
caches. Arms alternate request by request and reverse order every repetition,
so both orders are in every row. Start the servers with server.sh and run
under `flock ~/gpu-timing.lock` on a shared host. Prints (prompt tokens, min,
median, max ms) a length and writes every sample to out.json.
"""

import json, sys, time, urllib.request, statistics, os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import prompts

out, reps, lens, do_decode = (
    sys.argv[1],
    int(sys.argv[2]),
    sys.argv[3].split(","),
    sys.argv[4] == "1",
)
arms = [a.split("=", 3) for a in sys.argv[5:]]


def prompt(L, nonce):
    body = prompts.BY_LENGTH[L]
    if L == "15":
        return body if nonce is None else body + " (%d)" % nonce
    return body if nonce is None else ("Run %d. " % nonce) + body


def call(kind, url, model, text, n):
    if kind == "ours":
        path = "/ai/v1/generate"
        body = {
            "model": model,
            "max_tokens": n,
            "temperature": 0,
            "ignore_eos": True,
            "messages": [{"role": "user", "content": text}],
        }
    else:
        path = "/v1/chat/completions"
        body = {
            "model": model,
            "max_tokens": n,
            "temperature": 0,
            "ignore_eos": True,
            "cache_prompt": False,
            "messages": [{"role": "user", "content": text}],
        }
    t = time.time()
    raw = urllib.request.urlopen(
        urllib.request.Request(
            url + path, json.dumps(body).encode(), {"Content-Type": "application/json"}
        ),
        timeout=1800,
    ).read()
    dt = time.time() - t
    try:
        j = json.loads(raw)
    except Exception:
        j = {"raw": raw[:200].decode("utf8", "replace")}
    return dt, j


def ptoks(j):
    u = j.get("usage") or {}
    return u.get("prompt_tokens") or u.get("input_tokens")


res = {}
nonce = int(time.time()) % 100000
for L in lens:
    for name, kind, url, model in arms:  # warm
        dt, j = call(kind, url, model, prompt(L, nonce), 1)
        nonce += 1
        res.setdefault(name, {}).setdefault(L, {"ms": [], "llama_prompt_ms": []})[
            "ptok"
        ] = ptoks(j)
        if L == lens[0] and kind == "ours":
            res[name]["sample"] = {
                k: (v if not isinstance(v, (list, dict)) else str(v)[:300])
                for k, v in j.items()
            }
    for r in range(reps):
        order = arms if r % 2 == 0 else arms[::-1]
        for name, kind, url, model in order:
            dt, j = call(kind, url, model, prompt(L, nonce), 1)
            nonce += 1
            res[name][L]["ms"].append(round(dt * 1000, 1))
            if kind == "llama" and "timings" in j:
                res[name][L]["llama_prompt_ms"].append(
                    round(j["timings"].get("prompt_ms", 0), 1)
                )
    print(
        L,
        {
            n: (
                res[n][L]["ptok"],
                min(res[n][L]["ms"]),
                statistics.median(res[n][L]["ms"]),
                max(res[n][L]["ms"]),
            )
            for n in res
        },
        flush=True,
    )
if do_decode:
    for r in range(2):
        for name, kind, url, model in arms:
            a, ja = call(kind, url, model, prompt("15", nonce), 65)
            nonce += 1
            b, jb = call(kind, url, model, prompt("15", nonce), 321)
            nonce += 1
            ua = ja.get("usage") or {}
            ub = jb.get("usage") or {}
            ca = ua.get("completion_tokens") or ua.get("output_tokens") or 65
            cb = ub.get("completion_tokens") or ub.get("output_tokens") or 321
            res[name].setdefault("decode", []).append(
                {
                    "marginal_tok_s": round((cb - ca) / (b - a), 2),
                    "n": [ca, cb],
                    "llama_tps": (jb.get("timings") or {}).get("predicted_per_second"),
                }
            )
            print("decode", name, res[name]["decode"][-1], flush=True)
json.dump(res, open(out, "w"), indent=1)
