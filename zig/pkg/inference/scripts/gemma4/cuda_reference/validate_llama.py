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

"""Greedy continuations of our CLI against llama.cpp fed the same prompt token ids.

    ANTFLY_BIN=<antfly-inference-dev> [PROMPTSET=short] [ONLY=name,name] \\
        validate_llama.py <E2B|E4B|A4B> <outdir> <llama-port> name=ENV=V,ENV=V ...

Each arm is one environment for our binary (`name=X=1` for none); the first
arm is the baseline the others are also compared with. A llama-server for the
same GGUF must be listening on <llama-port> (server.sh). The default set is 13
prompts of 31 to 3,481 tokens; PROMPTSET=short is 16 short questions and
PROMPTSET=deep:172,2845 the depths of depth_bench.py (prompts.deep; start
llama-server with LLAMA_CTX at least the deepest). For each
prompt and arm it prints where the 64 greedy tokens first differ from
llama.cpp's and from the baseline's, with our logit margin between the two
choices at that step (a prefill of prompt + common prefix), and the largest
first-token logit difference from the baseline. `(eos)` marks a difference
where we emit end-of-turn and llama.cpp, which bans it under ignore_eos, takes
its next choice. Ends with SUMMARY exact-match counts an arm. Run under
`flock ~/gpu-timing.lock` on a shared host.
"""

import json, os, re, subprocess, sys, urllib.request, hashlib

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import prompts as shared_prompts

model, out, port = sys.argv[1], sys.argv[2], int(sys.argv[3])
arms = [(a.split("=", 1)[0], a.split("=", 1)[1].split(",")) for a in sys.argv[4:]]
H = os.path.expanduser("~")
BIN = os.environ["ANTFLY_BIN"]
D = (
    os.environ.get("MODELS", H + "/.antfly/inference/models/google")
    + "/"
    + {
        "E2B": "gemma-4-E2B-it-qat-q4_0-gguf",
        "E4B": "gemma-4-E4B-it-qat-q4_0-gguf",
        "A4B": "gemma-4-26B-A4B-it-qat-q4_0-gguf",
    }[model]
)
os.makedirs(out, exist_ok=True)
LC = shared_prompts.LONG
N = int(os.environ.get("NEW_TOKENS", "64"))
TOPK = 50
prompts = [
    ("short", "Write a detailed 500 word essay about the history of Paris."),
    ("q60", "Summarize in two sentences: " + LC[6000:6200]),
    ("c480", LC[3000:3480]),
    ("p200", LC[:880]),
    ("c1400", LC[9000:10400]),
    ("c2200", LC[5000:7200]),
    ("p800", LC[:3800]),
    ("c5200", LC[len(LC) - 5200 :]),
    ("c7000", LC[2000:9000]),
    ("c9000", LC[len(LC) - 9000 :]),
    ("c11000", LC[:11000]),
    ("c12500", LC[len(LC) - 12500 :]),
    ("long", LC),
]
if os.environ.get("PROMPTSET") == "short":
    qs = [
        "What is the capital of Australia, and why was it chosen?",
        "Explain how a refrigerator works in simple terms.",
        "Write a haiku about autumn rain.",
        "List three differences between TCP and UDP.",
        "Translate 'the library closes at nine tonight' into French and Spanish.",
        "Why is the sky blue? Answer in one paragraph.",
        "Give me a recipe for a simple tomato soup.",
        "What causes the seasons on Earth?",
        "Write a Python function that reverses a linked list.",
        "Summarize the plot of Romeo and Juliet in three sentences.",
        "What is the difference between a virus and a bacterium?",
        "Describe the water cycle to a ten year old.",
        "Suggest five names for a bakery that specializes in sourdough.",
        "How do vaccines train the immune system? Keep it brief.",
        "Summarize: " + LC[1000:1300],
        "Continue this text: " + LC[7000:7400],
    ]
    prompts = [("s%02d" % i, q) for i, q in enumerate(qs)]
if os.environ.get("PROMPTSET", "").startswith("deep:"):
    prompts = [
        ("d%s" % k, shared_prompts.deep(int(k)))
        for k in os.environ["PROMPTSET"][5:].split(",")
    ]
if os.environ.get("ONLY"):
    prompts = [p for p in prompts if p[0] in os.environ["ONLY"].split(",")]


def ints(s):
    return [int(x) for x in re.findall(r"-?\d+", s)]


def ours(tag, env, text, raw=False, n=N):
    f = "%s/%s.txt" % (out, tag)
    open(f, "w").write(text)
    e = dict(os.environ)
    for kv in env:
        k, v = kv.split("=", 1)
        e[k] = v
    e["ANTFLY_INFERENCE_GENERATE_FIRST_TOKEN_TOP_K"] = str(TOPK)
    cmd = [
        BIN,
        "generate",
        D,
        "--prompt-file",
        f,
        "--backend",
        "cuda",
        "--temperature",
        "0",
        "--ignore-eos",
        "--print-token-ids",
        "--print-prompt-token-ids",
        "--max-tokens",
        str(n),
    ] + (["--raw-prompt"] if raw else [])
    p = subprocess.run(cmd, env=e, stdin=subprocess.DEVNULL, capture_output=True)
    txt = (p.stdout + b"\n" + p.stderr).decode("utf8", "replace")
    open("%s/%s.log" % (out, tag), "w").write(txt)
    r = {"rc": p.returncode, "prompt_ids": [], "ids": [], "top": []}
    for line in txt.split("\n"):
        if line.startswith("prompt_token_ids:"):
            r["prompt_ids"] = ints(line.split(":", 1)[1])
        elif re.match(r"^(token_ids|raw_token_ids|ids)", line) and not r["ids"]:
            r["ids"] = ints(re.sub(r"^\w+", "", line))
    blocks = re.split(r"\n(?=\S[^\n]*:\n  rank=1 )", txt)
    for b in blocks:
        m = re.findall(r"  rank=(\d+) id=(\d+) logit=(-?[\d.]+)", b)
        if m and not r["top"]:
            r["top"] = [(int(i), float(l)) for _, i, l in m]
    return r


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


def llama(ids, n=N):
    j = post(
        "/completion",
        {
            "prompt": ids,
            "n_predict": n,
            "temperature": 0,
            "ignore_eos": True,
            "cache_prompt": False,
            "return_tokens": True,
        },
    )
    return j.get("tokens", [])


def detok(ids):
    return post("/detokenize", {"tokens": ids}).get("content", "")


def firstdiff(a, b):
    for i, (x, y) in enumerate(zip(a, b)):
        if x != y:
            return i
    return None if len(a) == len(b) else min(len(a), len(b))


def margin(tag, env, prompt_ids, prefix, mine, other):
    """Our logits at the step after prompt+prefix, by prefilling the whole prefix as a raw prompt."""
    want = prompt_ids + prefix
    for variant in (want, want[1:]):
        r = ours(tag, env, detok(variant), raw=True, n=1)
        if r["prompt_ids"] == want:
            break
    else:
        return {
            "error": "raw prompt did not tokenize back",
            "got": len(r["prompt_ids"]),
            "want": len(want),
        }
    top = dict(r["top"])
    res = {
        "top1": r["top"][0] if r["top"] else None,
        "top2": r["top"][1] if len(r["top"]) > 1 else None,
        "mine": top.get(mine),
        "other": top.get(other),
    }
    if res["mine"] is not None and res["other"] is not None:
        res["margin"] = round(res["mine"] - res["other"], 4)
    elif r["top"]:
        res["margin_at_least"] = round(r["top"][0][1] - r["top"][-1][1], 3)
    return res


EOS = {1, 106}


def prefill_logits(tag, env, pid):
    for variant in (pid, pid[1:]):
        r = ours(tag, env, detok(variant), raw=True, n=1)
        if r["prompt_ids"] == pid:
            return r["top"]
    return []


res = {}
for name, text in prompts:
    row = {}
    for arm, env in arms:
        row[arm] = ours("%s-%s" % (name, arm), env, text)
    base = row[arms[0][0]]
    pid = base["prompt_ids"]
    row["ptok"] = len(pid)
    row["llama"] = llama(pid)
    for arm, env in arms:
        row[arm]["top"] = prefill_logits("%s-%s-pl" % (name, arm), env, pid)
    for arm, env in arms:
        r = row[arm]
        r["md5"] = hashlib.md5(("token_ids: " + str(r["ids"])).encode()).hexdigest()[:8]
        r["prompt_same"] = r["prompt_ids"] == pid
        d = firstdiff(r["ids"], row["llama"])
        r["vs_llama"] = d
        if d is not None and d < min(len(r["ids"]), len(row["llama"])):
            r["margin_vs_llama"] = margin(
                "%s-%s-ml" % (name, arm),
                env,
                pid,
                r["ids"][:d],
                r["ids"][d],
                row["llama"][d],
            )
            m = r["margin_vs_llama"]
            # llama.cpp bans end-of-turn under ignore_eos and takes its next choice; ours emits it and goes on.
            r["eos"] = r["ids"][d] in EOS
        if arm != arms[0][0]:
            d2 = firstdiff(r["ids"], base["ids"])
            r["vs_old"] = d2
            if d2 is not None and d2 < min(len(r["ids"]), len(base["ids"])):
                r["margin_vs_old"] = margin(
                    "%s-%s-mo" % (name, arm),
                    env,
                    pid,
                    r["ids"][:d2],
                    r["ids"][d2],
                    base["ids"][d2],
                )
            a, b = dict(base["top"]), dict(r["top"])
            common = [k for k in a if k in b]
            r["prefill_logits"] = {
                "max_abs": round(
                    max([abs(a[k] - b[k]) for k in common] or [float("nan")]), 4
                ),
                "common": len(common),
                "top5_same_order": [i for i, _ in base["top"][:5]]
                == [i for i, _ in r["top"][:5]],
                "top5_same_set": set(i for i, _ in base["top"][:5])
                == set(i for i, _ in r["top"][:5]),
                "top1_gap_old": round(base["top"][0][1] - base["top"][1][1], 4)
                if len(base["top"]) > 1
                else None,
            }
    res[name] = row

    def short(r):
        s = "llama@%s" % ("=" if r["vs_llama"] is None else r["vs_llama"])
        if r.get("eos"):
            s += "(eos)"
        elif "margin_vs_llama" in r:
            s += " m=%s" % (
                r["margin_vs_llama"].get(
                    "margin",
                    r["margin_vs_llama"].get(
                        "margin_at_least", r["margin_vs_llama"].get("error")
                    ),
                )
            )
        if "vs_old" in r:
            s += " old@%s" % ("=" if r["vs_old"] is None else r["vs_old"])
            if "margin_vs_old" in r:
                s += " m=%s" % (
                    r["margin_vs_old"].get(
                        "margin",
                        r["margin_vs_old"].get(
                            "margin_at_least", r["margin_vs_old"].get("error")
                        ),
                    )
                )
            s += " dlogit=%s top5=%s" % (
                r["prefill_logits"]["max_abs"],
                r["prefill_logits"]["top5_same_order"],
            )
        return s

    print(
        "VAL %s %s ptok=%d n=%s | "
        % (
            model,
            name,
            row["ptok"],
            [len(row[a]["ids"]) for a, _ in arms] + [len(row["llama"])],
        )
        + " | ".join("%s rc=%d %s" % (a, row[a]["rc"], short(row[a])) for a, _ in arms),
        flush=True,
    )
    json.dump(res, open(out + "/result.json", "w"))
for arm, _ in arms:
    print(
        "SUMMARY %s %s exact_llama=%d/%d exact_or_to_eos=%d/%d"
        % (
            model,
            arm,
            sum(1 for n in res if res[n][arm]["vs_llama"] is None),
            len(res),
            sum(
                1
                for n in res
                if res[n][arm]["vs_llama"] is None or res[n][arm].get("eos")
            ),
            len(res),
        )
    )
