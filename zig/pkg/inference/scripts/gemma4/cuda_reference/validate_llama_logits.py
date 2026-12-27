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

"""First-token logits of each validate_llama.py arm against llama.cpp's top log-probabilities.

    validate_llama_logits.py <outdir>/result.json <llama-port>

Prints, a prompt and arm, whether the top token agrees, the overlap of the top
five, and the largest difference of logits relative to llama.cpp's top token;
then LOGITSUM totals an arm.
"""

import json, sys, urllib.request

res = json.load(open(sys.argv[1]))
port = int(sys.argv[2])


def post(path, body):
    return json.loads(
        urllib.request.urlopen(
            urllib.request.Request(
                "http://127.0.0.1:%d%s" % (port, path),
                json.dumps(body).encode(),
                {"Content-Type": "application/json"},
            ),
            timeout=7200,
        ).read()
    )


agg = {}
for name, row in res.items():
    arms = [k for k in row if isinstance(row[k], dict) and "top" in row[k]]
    pid = row[arms[0]]["prompt_ids"]
    j = post(
        "/completion",
        {
            "prompt": pid,
            "n_predict": 1,
            "temperature": 0,
            "ignore_eos": True,
            "cache_prompt": False,
            "n_probs": 10,
        },
    )
    cp = j.get("completion_probabilities") or []
    if not cp:
        print("no probs", list(j.keys())[:12])
        break
    tl = cp[0].get("top_logprobs") or cp[0].get("probs")
    ll = [(t["id"], t["logprob"]) for t in tl][:5]
    out = []
    for a in arms:
        top = dict(row[a]["top"])
        order = [i for i, _ in row[a]["top"][:5]]
        if not top:
            out.append("%s:none" % a)
            continue
        base = top.get(ll[0][0])
        diffs = [
            abs((top[i] - base) - (lp - ll[0][1]))
            for i, lp in ll
            if i in top and base is not None
        ]
        same1 = order[0] == ll[0][0]
        set5 = len(set(order) & set(i for i, _ in ll))
        d = max(diffs) if diffs else float("nan")
        g = agg.setdefault(a, {"top1": 0, "set5": 0, "max": 0.0, "sum": 0.0, "n": 0})
        g["top1"] += same1
        g["set5"] += set5
        g["max"] = max(g["max"], d)
        g["sum"] += d
        g["n"] += 1
        out.append("%s:top1=%d set5=%d/5 dmax=%.3f" % (a, same1, set5, d))
    print("LOGIT %s ptok=%d | %s" % (name, len(pid), " | ".join(out)))
for a, g in agg.items():
    print(
        "LOGITSUM %s top1_agree=%d/%d top5_overlap=%d/%d rel_logit_err_mean=%.3f max=%.3f"
        % (
            a,
            g["top1"],
            g["n"],
            g["set5"],
            5 * g["n"],
            g["sum"] / max(g["n"], 1),
            g["max"],
        )
    )
