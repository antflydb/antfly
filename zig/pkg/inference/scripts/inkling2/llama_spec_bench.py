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

# Greedy chat completions against a running llama-server; prints median decode
# tok/s and draft acceptance. usage: llama_spec_bench.py URL REPS MAX_TOKENS PROMPT_OR_@FILE [label]
import json, statistics, sys, urllib.request

url, reps, max_tokens, prompt = (
    sys.argv[1],
    int(sys.argv[2]),
    int(sys.argv[3]),
    sys.argv[4],
)
label = sys.argv[5] if len(sys.argv) > 5 else "llama"
if prompt.startswith("@"):
    prompt = open(prompt[1:]).read()
body = {
    "messages": [{"role": "user", "content": prompt}],
    "temperature": 0,
    "top_k": 1,
    "max_tokens": max_tokens,
    "chat_template_kwargs": {"reasoning_effort": 0},
    "cache_prompt": False,
    "seed": 0,
}
rates, accepted, drafted, texts, prompt_n, predicted = [], 0, 0, set(), 0, []
for i in range(reps + 1):
    req = urllib.request.Request(
        url + "/v1/chat/completions",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    out = json.load(urllib.request.urlopen(req, timeout=3600))
    t = out.get("timings", {})
    if i == 0:
        continue  # warmup
    rates.append(t.get("predicted_per_second", 0.0))
    predicted.append(t.get("predicted_n", 0))
    prompt_n = t.get("prompt_n", 0)
    drafted += t.get("draft_n", 0) or 0
    accepted += t.get("draft_n_accepted", 0) or 0
    texts.append(
        out["choices"][0]["message"].get("content", "")
    ) if False else texts.add(out["choices"][0]["message"].get("content", ""))
print(
    json.dumps(
        {
            "label": label,
            "prompt_tokens": prompt_n,
            "predicted": predicted,
            "median_tok_s": statistics.median(rates),
            "rates": [round(r, 2) for r in rates],
            "drafted": drafted,
            "accepted": accepted,
            "acceptance": (accepted / drafted) if drafted else None,
            "distinct_texts": len(texts),
        }
    )
)
print("TEXT:", next(iter(texts))[:300].replace("\n", " "))
