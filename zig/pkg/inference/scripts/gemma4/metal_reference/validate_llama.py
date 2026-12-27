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

"""Greedy agreement with llama.cpp on Metal, the counterpart of
../cuda_reference/validate_llama.py, run in phases so that our CLI and
llama-server never hold the model at the same time (two A4B copies do not fit
the device).

  validate_llama.py <A|B|C|S> <E2B|E4B|A4B> <outdir> <llama-port> name=ENV=V[,ENV=V] ...

Each `name=ENV=V` is an arm: our CLI is run once a prompt with that
environment (use `off=X=1` for the defaults). The first arm is the one the
others are compared with. PROMPTSET=short selects the 16 short questions;
the default is the 13 prompts of the long set (both come from
../cuda_reference). ANTFLY_BIN names the CLI; MODELS the directory holding the
gemma-4-*-it-qat-q4_0-gguf directories (default
~/.antfly/inference/models/google).

  A  our CLI: 64 greedy tokens with the end of turn ignored, the prompt ids,
     and the first token's 50 largest logits (from
     ANTFLY_METAL_DUMP_GENERATE_LOGITS_F32), for every arm.
  B  llama-server on <llama-port>, fed our prompt ids: its 64 tokens and its
     first token's log-probabilities; notes every divergence to re-prefill.
  C  our CLI again, raw prompt plus the common prefix: the margin at each
     divergence (our logit for our token less our logit for the other's).
  S  prints VAL lines a prompt and SUMMARY lines an arm: exact matches,
     exact or diverging only where we emit an end of turn, first-token top-1
     agreement, and the logit error (over llama.cpp's five most likely first
     tokens, the largest difference between our logit gap to the top token
     and its log-probability gap; mean and maximum over prompts).

run.sh runs the four phases for both prompt sets and starts llama-server for
phase B. State is kept in <outdir>/state.json, so a phase can be repeated.
"""

import json, os, re, subprocess, sys, urllib.request, hashlib, array

phase, model, out, port = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
arms = [(a.split("=", 1)[0], a.split("=", 1)[1].split(",")) for a in sys.argv[5:]]
H = os.path.expanduser("~")
BIN = os.environ["ANTFLY_BIN"]
REF = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "cuda_reference")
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
# the prompt sets, taken from the CUDA script's own text
src = open(REF + "/validate_llama.py").read()
sys.path.insert(0, REF)
import prompts as shared_prompts

ns = {"shared_prompts": shared_prompts, "os": os}
exec(src[src.index("LC = shared_prompts.LONG") : src.index("def ints(s):")], ns)
prompts = ns["prompts"]
N = 64
EOS = {1, 106}
ST = out + "/state.json"
res = json.load(open(ST)) if os.path.exists(ST) else {}


def save():
    json.dump(res, open(ST, "w"))


def ints(s):
    return [int(x) for x in re.findall(r"-?\d+", s)]


def ours(tag, env, text, raw=False, n=N):
    f = "%s/%s.txt" % (out, tag)
    open(f, "w").write(text)
    e = dict(os.environ)
    for kv in env:
        k, v = kv.split("=", 1)
        e[k] = v
    dump = "%s/%s.lg" % (out, tag)
    e["ANTFLY_METAL_DUMP_GENERATE_LOGITS_F32"] = dump
    cmd = [
        BIN,
        "generate",
        D,
        "--prompt-file",
        f,
        "--backend",
        "metal",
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
    r = {"rc": p.returncode, "prompt_ids": [], "ids": [], "lg": None}
    for line in txt.split("\n"):
        if line.startswith("prompt_token_ids:"):
            r["prompt_ids"] = ints(line.split(":", 1)[1])
        elif re.match(r"^(token_ids|raw_token_ids|ids)", line) and not r["ids"]:
            r["ids"] = ints(re.sub(r"^\w+", "", line))
    lf = dump + ".0.prefill.f32"
    if os.path.exists(lf):
        r["lg"] = lf
    if p.returncode != 0:
        open("%s/%s.log" % (out, tag), "w").write(txt)
    return r


def logits(path):
    a = array.array("f")
    a.frombytes(open(path, "rb").read())
    return a


def post(path, body):
    return json.loads(
        urllib.request.urlopen(
            urllib.request.Request(
                "http://127.0.0.1:%d%s" % (port, path),
                json.dumps(body).encode(),
                {"Content-Type": "application/json"},
            ),
            timeout=900,
        ).read()
    )


def firstdiff(a, b):
    for i, (x, y) in enumerate(zip(a, b)):
        if x != y:
            return i
    return None if len(a) == len(b) else min(len(a), len(b))


if phase == "A":
    for name, text in prompts:
        if name in res:
            continue
        row = {}
        for arm, env in arms:
            r = ours("%s-%s" % (name, arm), env, text)
            if r["lg"]:
                lg = logits(r["lg"])
                top = sorted(range(len(lg)), key=lambda i: -lg[i])[:50]
                r["top"] = [(i, lg[i]) for i in top]
                r["lgmd5"] = hashlib.md5(open(r["lg"], "rb").read()).hexdigest()[:8]
                os.remove(r["lg"])
            row[arm] = r
        res[name] = row
        save()
        print(
            "A %s %s ptok=%d " % (model, name, len(row[arms[0][0]]["prompt_ids"]))
            + " ".join(
                "%s rc=%d n=%d lg=%s"
                % (a, row[a]["rc"], len(row[a]["ids"]), row[a].get("lgmd5"))
                for a, _ in arms
            ),
            flush=True,
        )
elif phase == "B":
    for name, _ in prompts:
        row = res[name]
        base = row[arms[0][0]]
        pid = base["prompt_ids"]
        if "llama" not in row:
            row["llama"] = post(
                "/completion",
                {
                    "prompt": pid,
                    "n_predict": N,
                    "temperature": 0,
                    "ignore_eos": True,
                    "cache_prompt": False,
                    "return_tokens": True,
                },
            ).get("tokens", [])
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
            tl = (cp[0].get("top_logprobs") or cp[0].get("probs")) if cp else []
            row["llama_top"] = [(t["id"], t["logprob"]) for t in tl][:5]
        row["need"] = []
        for arm, _ in arms:
            r = row[arm]
            for other_name, other in (("llama", row["llama"]),) + (
                (("old", base["ids"]),) if arm != arms[0][0] else ()
            ):
                d = firstdiff(r["ids"], other)
                r["vs_" + other_name] = d
                if d is not None and d < min(len(r["ids"]), len(other)):
                    want = pid + r["ids"][:d]
                    row["need"].append(
                        {
                            "arm": arm,
                            "vs": other_name,
                            "d": d,
                            "want": want,
                            "mine": r["ids"][d],
                            "other": other[d],
                            "texts": [
                                post("/detokenize", {"tokens": v}).get("content", "")
                                for v in (want, want[1:])
                            ],
                        }
                    )
        save()
        print(
            "B %s %s llama=%d need=%d"
            % (model, name, len(row["llama"]), len(row["need"])),
            flush=True,
        )
elif phase == "C":
    envs = dict(arms)
    for name, _ in prompts:
        row = res[name]
        for k, need in enumerate(row.get("need", [])):
            if "margin" in need or "error" in need:
                continue
            for t in need["texts"]:
                r = ours("%s-m%d" % (name, k), envs[need["arm"]], t, raw=True, n=1)
                if r["prompt_ids"] == need["want"] and r["lg"]:
                    lg = logits(r["lg"])
                    need["margin"] = round(lg[need["mine"]] - lg[need["other"]], 4)
                    top = sorted(range(len(lg)), key=lambda i: -lg[i])[:2]
                    need["top2gap"] = round(lg[top[0]] - lg[top[1]], 4)
                    os.remove(r["lg"])
                    break
            else:
                need["error"] = "raw prompt did not tokenize back"
            save()
elif phase == "S":
    agg = {}
    for name, _ in prompts:
        row = res[name]
        base = row[arms[0][0]]
        s = []
        for arm, _ in arms:
            r = row[arm]
            g = agg.setdefault(
                arm,
                {
                    "exact": 0,
                    "eos": 0,
                    "n": 0,
                    "top1": 0,
                    "sum": 0.0,
                    "max": 0.0,
                    "ln": 0,
                    "same_old": 0,
                },
            )
            g["n"] += 1
            d = r.get("vs_llama")
            eos = d is not None and d < len(r["ids"]) and r["ids"][d] in EOS
            g["exact"] += d is None
            g["eos"] += d is None or eos
            t = "llama@%s%s" % ("=" if d is None else d, "(eos)" if eos else "")
            for need in row.get("need", []):
                if need["arm"] == arm:
                    t += " [%s@%d m=%s gap=%s]" % (
                        need["vs"],
                        need["d"],
                        need.get("margin", need.get("error")),
                        need.get("top2gap"),
                    )
            if arm != arms[0][0]:
                g["same_old"] += r.get("vs_old") is None
                a, b = dict(base.get("top", [])), dict(r.get("top", []))
                common = [k for k in a if k in b]
                t += " old@%s dlogit=%.4f" % (
                    "=" if r.get("vs_old") is None else r["vs_old"],
                    max([abs(a[k] - b[k]) for k in common] or [float("nan")]),
                )
            top = dict(r.get("top", []))
            ll = row.get("llama_top", [])
            if top and ll:
                b0 = top.get(ll[0][0])
                diffs = [
                    abs((top[i] - b0) - (lp - ll[0][1]))
                    for i, lp in ll
                    if i in top and b0 is not None
                ]
                g["top1"] += r["top"][0][0] == ll[0][0]
                g["ln"] += 1
                if diffs:
                    g["sum"] += max(diffs)
                    g["max"] = max(g["max"], max(diffs))
            s.append("%s %s" % (arm, t))
        print(
            "VAL %s %s ptok=%d | %s"
            % (model, name, len(base["prompt_ids"]), " | ".join(s))
        )
    for arm, g in agg.items():
        print(
            "SUMMARY %s %s exact_llama=%d/%d exact_or_to_eos=%d/%d first_top1=%d/%d rel_logit_err_mean=%.4f max=%.4f same_as_first_arm=%d"
            % (
                model,
                arm,
                g["exact"],
                g["n"],
                g["eos"],
                g["n"],
                g["top1"],
                g["ln"],
                g["sum"] / max(g["ln"], 1),
                g["max"],
                g["same_old"],
            )
        )
