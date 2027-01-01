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

"""Next-token distributions of our runtime and llama.cpp against an unquantized oracle.

The oracle is the BF16 checkpoint the Q4_0 GGUF was quantized from (for
Gemma 4 the `-qat-q4_0-unquantized` repository), run with transformers. Every
arm is teacher-forced on the oracle's own greedy tokens: position k is the
distribution after prompt + oracle[:k], so all arms see the same inputs.

    oracle_tvd.py oracle <hf-dir> <out> [N]        # transformers, BF16, on CUDA
    oracle_tvd.py teacher <hf-dir> <out>           # raw prompt text per position
    oracle_tvd.py ours <out> <arm> <bin> <gguf-dir> [ENV=V ...]
    oracle_tvd.py llama <out> <port> [name]        # a llama-server for the GGUF
    oracle_tvd.py report <out> <arm>...            # TVD and agreement per arm
    oracle_tvd.py paired <out> <arm-a> <arm-b> [prefix]

`oracle` greedy-decodes N (default 16) tokens of each short prompt (the
PROMPTSET=short questions of validate_llama.py; IMAGES=a.png,b.png adds one
image prompt per file, VIDEOS one video prompt per file) and stores
log-probabilities over the full vocabulary at each of the N positions.
`teacher` writes, for position k of each text or image prompt, the raw prompt
text of prompt + oracle[:k] (an image's soft tokens collapsed to the one
marker our template writes). `ours` runs `antfly-inference-dev gpt generate
--raw-prompt --prefill-logits-f32le` once a position (with `--image` for an
image prompt) and keeps one logits file each under <out>/<arm>/. `llama`
asks llama-server for the same positions (`n_probs` over the whole
vocabulary; start it with LLAMA_MEDIA_MARKER="<__media__>" and --mmproj for
image prompts). `report` prints, per arm, the mean and maximum total
variation distance to the oracle, the KL divergence oracle||arm, and how
often the arm's top token is the oracle's. `paired` bootstraps the
difference of two arms over prompts (95% interval). Run the GPU steps under
the host's GPU lock; python with -I.
"""

import json
import math
import re
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import prompts as shared_prompts

LC = shared_prompts.LONG
SHORT = [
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
VIDEO_QUESTION = os.environ.get("VIDEO_QUESTION", "Describe this video.")
IMAGE_QUESTION = os.environ.get(
    "IMAGE_QUESTION", "Describe this image in one paragraph."
)


def text_prompts():
    return [("s%02d" % i, q) for i, q in enumerate(SHORT)]


def cmd_oracle(hf_dir, out, n):
    import torch
    from transformers import AutoProcessor, AutoModelForImageTextToText

    os.makedirs(out, exist_ok=True)
    proc = AutoProcessor.from_pretrained(hf_dir)
    model = AutoModelForImageTextToText.from_pretrained(
        hf_dir, dtype=torch.bfloat16, device_map="cuda"
    )
    model.eval()
    items = [(name, [{"type": "text", "text": q}], None) for name, q in text_prompts()]
    for i, path in enumerate(p for p in os.environ.get("IMAGES", "").split(",") if p):
        items.append(
            (
                "img%02d" % i,
                [
                    {"type": "image", "path": path},
                    {"type": "text", "text": IMAGE_QUESTION},
                ],
                path,
            )
        )
    for i, path in enumerate(p for p in os.environ.get("VIDEOS", "").split(",") if p):
        items.append(
            (
                "vid%02d" % i,
                [
                    {"type": "video", "path": path},
                    {"type": "text", "text": VIDEO_QUESTION},
                ],
                path,
            )
        )
    meta = {}
    for name, content, image in items:
        if os.environ.get("ONLY") and name not in os.environ["ONLY"].split(","):
            continue
        inputs = proc.apply_chat_template(
            [{"role": "user", "content": content}],
            add_generation_prompt=True,
            tokenize=True,
            return_dict=True,
            return_tensors="pt",
        ).to("cuda")
        with torch.no_grad():
            gen = model.generate(**inputs, max_new_tokens=n, do_sample=False)
            prompt_len = inputs["input_ids"].shape[1]
            new = gen[0, prompt_len:].tolist()
            full = dict(inputs)
            full["input_ids"] = gen
            full["attention_mask"] = torch.ones_like(gen)
            logits = (
                model(**full)
                .logits[0, prompt_len - 1 : prompt_len - 1 + len(new)]
                .float()
            )
            logp = torch.log_softmax(logits, dim=-1).cpu().numpy().astype(np.float32)
        np.save("%s/oracle_%s.npy" % (out, name), logp)
        meta[name] = {
            "prompt_ids": inputs["input_ids"][0].tolist(),
            "oracle_ids": new,
            "image": image,
        }
        # Each prompt's record is kept as soon as it exists: a later
        # prompt's failure (a video decoder, say) keeps the earlier ones.
        old = (
            json.load(open(out + "/oracle.json"))
            if os.path.exists(out + "/oracle.json")
            else {}
        )
        old.update(meta)
        json.dump(old, open(out + "/oracle.json", "w"))
        print(name, "prompt", prompt_len, "ids", new[:8], flush=True)
        if os.environ.get("PRINT_PROMPT"):
            print(
                repr(proc.tokenizer.decode(inputs["input_ids"][0].tolist())[:3000]),
                flush=True,
            )


def cmd_teacher(hf_dir, out):
    from transformers import AutoTokenizer

    tok = AutoTokenizer.from_pretrained(hf_dir)
    meta = json.load(open(out + "/oracle.json"))
    arm = os.environ.get("ARM", "ours")
    os.makedirs("%s/text" % out, exist_ok=True)
    lines = []
    for name, row in meta.items():
        if name.startswith("vid"):
            continue  # video arms are compared at the first position only
        image = name.startswith("img")
        own = []
        for k in range(len(row["oracle_ids"])):
            ids = row["prompt_ids"] + row["oracle_ids"][:k]
            # Our runtime adds BOS itself; the text carries the rest.
            body = ids[1:] if ids[0] == tok.bos_token_id else ids
            text = tok.decode(body, skip_special_tokens=False)
            if image:
                # Our template marks an image once; the runtime expands it.
                text = re.sub(r"<\|image>(?:<\|image\|>)+<image\|>", "<|image|>", text)
            path = "%s/text/%s_%02d.txt" % (out, name, k)
            open(path, "w").write(text)
            own.append("%s\t%s/ARM/%s_%02d.f32" % (path, out, name, k))
        if image:
            open("%s/teacher-%s.tsv" % (out, name), "w").write("\n".join(own) + "\n")
        else:
            lines += own
    open("%s/teacher.tsv" % out, "w").write("\n".join(lines) + "\n")
    print("positions", len(lines))


def cmd_llama(out, port, arm):
    import urllib.request

    meta = json.load(open(out + "/oracle.json"))
    os.makedirs("%s/%s" % (out, arm), exist_ok=True)
    import base64

    for name, row in meta.items():
        if (
            os.environ.get("ONLY") and name not in os.environ["ONLY"].split(",")
        ) or name.startswith("vid"):
            continue
        for k in range(len(row["oracle_ids"])):
            ids = row["prompt_ids"] + row["oracle_ids"][:k]
            prompt = ids
            if row.get("image"):
                # llama.cpp places the image at its media marker; the rest
                # of the text is the teacher text our runtime reads.
                text = (
                    open("%s/text/%s_%02d.txt" % (out, name, k))
                    .read()
                    .replace("<|image|>", "<__media__>")
                )
                data = base64.b64encode(open(row["image"], "rb").read()).decode()
                prompt = {"prompt_string": text, "multimodal_data": [data]}
            body = {
                "prompt": prompt,
                "n_predict": 1,
                "temperature": 0,
                "cache_prompt": False,
                "n_probs": int(os.environ.get("N_PROBS", "262144")),
                "post_sampling_probs": False,
            }
            req = urllib.request.Request(
                "http://127.0.0.1:%d/completion" % port,
                json.dumps(body).encode(),
                {"Content-Type": "application/json"},
            )
            j = json.loads(urllib.request.urlopen(req, timeout=600).read())
            cp = j["completion_probabilities"][0]
            top = cp.get("top_logprobs") or cp.get("probs")
            ids_ = np.array([t["id"] for t in top], dtype=np.int64)
            lps = np.array([t["logprob"] for t in top], dtype=np.float32)
            np.savez("%s/%s/%s_%02d.npz" % (out, arm, name, k), ids=ids_, logprobs=lps)
            if k == 0:
                print(
                    name,
                    "prompt tokens",
                    (j.get("timings") or {}).get("prompt_n"),
                    "want",
                    len(ids),
                    flush=True,
                )
        print(name, "done", flush=True)


def cmd_ours(out, arm, binary, gguf_dir, env_pairs):
    import subprocess

    meta = json.load(open(out + "/oracle.json"))
    env = dict(os.environ)
    for kv in env_pairs:
        key, value = kv.split("=", 1)
        env[key] = value
    os.makedirs("%s/%s" % (out, arm), exist_ok=True)
    for name, row in meta.items():
        if (
            os.environ.get("ONLY") and name not in os.environ["ONLY"].split(",")
        ) or name.startswith("vid"):
            continue
        for k in range(len(row["oracle_ids"])):
            dest = "%s/%s/%s_%02d.f32" % (out, arm, name, k)
            if os.path.exists(dest):
                continue
            cmd = [
                binary,
                "gpt",
                "generate",
                "--model",
                gguf_dir,
                "--prompt-file",
                "%s/text/%s_%02d.txt" % (out, name, k),
                "--raw-prompt",
                "--backend",
                os.environ.get("BACKEND", "cuda"),
                "--max-tokens",
                "1",
                "--prefill-logits-f32le",
                dest + ".tmp",
            ]
            if row.get("image"):
                cmd += ["--image", row["image"]]
            p = subprocess.run(
                cmd, env=env, stdin=subprocess.DEVNULL, capture_output=True
            )
            if p.returncode == 0:
                os.replace(dest + ".tmp", dest)
            else:
                print(
                    name,
                    k,
                    "failed",
                    p.returncode,
                    p.stderr.decode(errors="replace")[-300:],
                    flush=True,
                )
        print(name, "done", flush=True)


def cmd_paired(out, a, b, prefix):
    meta = json.load(open(out + "/oracle.json"))
    names = [n for n in meta if n.startswith(prefix)]
    diffs = {"tvd": {}, "kl": {}}
    for n in names:
        oracle = np.load("%s/oracle_%s.npy" % (out, n)).astype(np.float64)
        dt, dk = [], []
        for k in range(oracle.shape[0]):
            p = np.exp(oracle[k])
            mask = p > 0
            r = []
            for arm in (a, b):
                lp = load_arm(out, arm, n, k, oracle.shape[1])
                with np.errstate(divide="ignore", invalid="ignore"):
                    kl = float(
                        np.sum(p[mask] * (oracle[k][mask] - np.maximum(lp[mask], -1e4)))
                    )
                r.append((0.5 * np.abs(p - np.exp(lp)).sum(), kl))
            dt.append(r[0][0] - r[1][0])
            dk.append(r[0][1] - r[1][1])
        diffs["tvd"][n] = np.array(dt)
        diffs["kl"][n] = np.array(dk)
    rng = np.random.default_rng(0)
    for label, per in diffs.items():
        allv = np.concatenate(list(per.values()))
        boot = [
            np.concatenate([per[n] for n in rng.choice(names, len(names))]).mean()
            for _ in range(4000)
        ]
        lo, hi = np.percentile(boot, [2.5, 97.5])
        worse = sum(per[n].mean() > 0 for n in names)
        print(
            "%s %s-%s mean diff %.5f  95%% interval [%.5f, %.5f]  prompts where %s is worse: %d/%d"
            % (label, a, b, allv.mean(), lo, hi, a, worse, len(names))
        )


def load_arm(out, arm, name, k, vocab):
    f32 = "%s/%s/%s_%02d.f32" % (out, arm, name, k)
    if os.path.exists(f32):
        logits = np.fromfile(f32, dtype="<f4").astype(np.float64)
        logits = logits[:vocab]
        m = logits.max()
        return logits - m - math.log(np.exp(logits - m).sum())
    npz = "%s/%s/%s_%02d.npz" % (out, arm, name, k)
    if os.path.exists(npz):
        z = np.load(npz)
        lp = np.full(vocab, -np.inf)
        lp[z["ids"]] = z["logprobs"]
        return lp
    return None


def cmd_report(out, arms):
    meta = json.load(open(out + "/oracle.json"))
    only = set(os.environ["ONLY"].split(",")) if os.environ.get("ONLY") else None
    for arm in arms:
        tvds, kls, agree, n, missing = [], [], 0, 0, 0
        per_prompt = []
        for name, row in meta.items():
            if only and name not in only:
                continue
            oracle = np.load("%s/oracle_%s.npy" % (out, name)).astype(np.float64)
            pt = []
            for k in range(oracle.shape[0]):
                lp = load_arm(out, arm, name, k, oracle.shape[1])
                if lp is None:
                    missing += 1
                    continue
                p = np.exp(oracle[k])
                q = np.exp(lp)
                t = 0.5 * np.abs(p - q).sum()
                mask = p > 0
                with np.errstate(divide="ignore", invalid="ignore"):
                    kl = float(
                        np.sum(p[mask] * (oracle[k][mask] - np.maximum(lp[mask], -1e4)))
                    )
                tvds.append(t)
                kls.append(kl)
                pt.append(t)
                agree += int(np.argmax(lp) == np.argmax(oracle[k]))
                n += 1
            if pt:
                per_prompt.append("%s:%.4f" % (name, float(np.mean(pt))))
        if not n:
            print("%-16s no data" % arm)
            continue
        print(
            "%-16s positions=%d mean_tvd=%.5f median_tvd=%.5f p95_tvd=%.5f max_tvd=%.4f mean_kl=%.5f top1=%d/%d missing=%d"
            % (
                arm,
                n,
                np.mean(tvds),
                np.median(tvds),
                np.percentile(tvds, 95),
                np.max(tvds),
                np.mean(kls),
                agree,
                n,
                missing,
            )
        )
        if os.environ.get("PER_PROMPT"):
            print("  ", " ".join(per_prompt))


if __name__ == "__main__":
    c = sys.argv[1]
    if c == "oracle":
        cmd_oracle(
            sys.argv[2], sys.argv[3], int(sys.argv[4]) if len(sys.argv) > 4 else 16
        )
    elif c == "teacher":
        cmd_teacher(sys.argv[2], sys.argv[3])
    elif c == "llama":
        cmd_llama(
            sys.argv[2], int(sys.argv[3]), sys.argv[4] if len(sys.argv) > 4 else "llama"
        )
    elif c == "ours":
        cmd_ours(sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5], sys.argv[6:])
    elif c == "paired":
        cmd_paired(
            sys.argv[2],
            sys.argv[3],
            sys.argv[4],
            sys.argv[5] if len(sys.argv) > 5 else "s",
        )
    elif c == "report":
        cmd_report(sys.argv[2], sys.argv[3:])
    else:
        sys.exit(__doc__)
