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

"""Inkling 2 image requests against one warm server: agreement, time and memory.

    image_bench.py <cases.json> <out.json> <reps> name=kind=url=model[=pid] ...

cases.json is a list of {"name", "images": [paths], "text", "max_tokens"}.
Each request puts the images, in order, before the text in one user message,
streams greedy tokens at thinking effort 0 and records the time to the first
streamed piece, the whole request, the prompt and completion token counts and
the text. kind `ours` posts to /ai/v1/generate with reasoning_effort 0; `vllm`
posts to /v1/chat/completions with an empty assistant text message continued
(continue_final_message), which opens the answer channel as ours does, and
asks for the top two logprobs of each token; `llama` posts to llama-server's
chat endpoint with the same assistant prefill. Memory sampling and the
`others=` column follow depth_bench.py (same directory).
"""

import base64, json, mimetypes, os, statistics, sys, time, urllib.error, urllib.request

sys.path.insert(
    0,
    os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "..", "gemma4", "cuda_reference"
    ),
)

cases_path, out, reps = sys.argv[1], sys.argv[2], int(sys.argv[3])
arms = [(a.split("=", 4) + [""])[:5] for a in sys.argv[4:]]
cases = json.load(open(cases_path))
base = os.path.dirname(os.path.abspath(cases_path))

# depth_bench.py runs at import, so its sampler is reproduced here.
import re, subprocess, threading

DARWIN = sys.platform == "darwin"


def session(pid):
    if DARWIN:
        return str(pid)
    return subprocess.run(
        ["ps", "-o", "sid=", "-p", pid], capture_output=True, text=True
    ).stdout.strip()


def tree(root):
    children = {}
    for line in subprocess.run(
        ["ps", "-e", "-o", "pid=,ppid="], capture_output=True, text=True
    ).stdout.split("\n"):
        f = line.split()
        if len(f) == 2:
            children.setdefault(f[1], []).append(f[0])
    found, todo = [], [root]
    while todo:
        p = todo.pop()
        found.append(p)
        todo += children.get(p, [])
    return found


def memory(sid):
    if DARWIN:
        foot = rss = 0
        for p in tree(sid):
            text = subprocess.run(
                ["footprint", "-p", p], capture_output=True, text=True
            ).stdout
            m = re.search(r"Footprint: ([\d.]+) (KB|MB|GB)", text)
            if m:
                foot += (
                    float(m.group(1))
                    * {"KB": 1 / 1024, "MB": 1, "GB": 1024}[m.group(2)]
                )
            r = subprocess.run(
                ["ps", "-o", "rss=", "-p", p], capture_output=True, text=True
            ).stdout.strip()
            rss += int(r or 0)
        return int(foot), rss // 1024
    device = 0
    for row in subprocess.run(
        [
            "nvidia-smi",
            "--query-compute-apps=pid,used_memory",
            "--format=csv,noheader,nounits",
        ],
        capture_output=True,
        text=True,
    ).stdout.split("\n"):
        if "," in row:
            pid, used = [x.strip() for x in row.split(",")]
            if session(pid) == sid:
                device += int(used)
    rss = 0
    for line in subprocess.run(
        ["ps", "-e", "-o", "sid=,rss="], capture_output=True, text=True
    ).stdout.split("\n"):
        f = line.split()
        if len(f) == 2 and f[0] == sid:
            rss += int(f[1])
    return device, rss // 1024


def other_load(sid):
    if DARWIN:
        return 0
    total = 0
    try:
        rows = subprocess.run(
            ["nvidia-smi", "pmon", "-c", "1", "-s", "u"],
            capture_output=True,
            text=True,
            timeout=10,
        ).stdout.split("\n")
    except Exception:
        return 0
    for row in rows:
        f = row.split()
        if len(f) > 3 and f[1].isdigit() and f[3].isdigit() and session(f[1]) != sid:
            total += int(f[3])
    return total


class Sampler(threading.Thread):
    def __init__(self, sid):
        super().__init__(daemon=True)
        self.sid, self.peak, self.done, self.others = sid, (0, 0), threading.Event(), []

    def run(self):
        turn = 0
        while not self.done.is_set():
            d, r = memory(self.sid)
            self.peak = (max(self.peak[0], d), max(self.peak[1], r))
            if turn % 4 == 0:
                self.others.append(other_load(self.sid))
            turn += 1
            self.done.wait(0.5)


def body_for(kind, model, case, rep):
    content = []
    for path in case["images"]:
        # Each repetition reads its own variant (make_variants.py) when present.
        variant = path[:-4] + "-rep%s.png" % rep
        if os.path.exists(
            variant if os.path.isabs(variant) else os.path.join(base, variant)
        ):
            path = variant
        full = path if os.path.isabs(path) else os.path.join(base, path)
        data = base64.b64encode(open(full, "rb").read()).decode()
        mime = mimetypes.guess_type(full)[0] or "image/png"
        content.append(
            {"type": "image_url", "image_url": {"url": f"data:{mime};base64,{data}"}}
        )
    content.append({"type": "text", "text": case["text"]})
    body = {
        "model": model,
        "max_tokens": case.get("max_tokens", 64),
        "temperature": 0,
        "stream": True,
        "stream_options": {"include_usage": True},
        "messages": [{"role": "user", "content": content}],
    }
    if case.get("ignore_eos"):
        body["ignore_eos"] = True
    if kind == "ours":
        body["reasoning_effort"] = 0
        body["prompt_cache"] = False
    else:
        body["messages"].append({"role": "assistant", "content": ""})
        body["continue_final_message"] = True
        body["add_generation_prompt"] = False
        body["chat_template_kwargs"] = {"reasoning_effort": 0}
        body["logprobs"] = True
        body["top_logprobs"] = 2
        if kind == "vllm":
            body["return_tokens_as_token_ids"] = True
            body["skip_special_tokens"] = False
        else:
            body["cache_prompt"] = False
    return body


OPENING = "<|message_model|><|content_text|>"


def post(url, path, body):
    req = urllib.request.Request(
        url + path, json.dumps(body).encode(), {"Content-Type": "application/json"}
    )
    return json.loads(urllib.request.urlopen(req, timeout=600).read())


def llama_body(url, case, rep):
    """llama-server: its chat endpoint lets the model think first, so render the
    messages with its template, append the text-channel opening as ours and
    vLLM have it, and continue that prompt through /completion."""
    chat = body_for("vllm", "x", case, rep)
    messages = chat["messages"][:1]
    rendered = post(
        url,
        "/apply-template",
        {"messages": messages, "chat_template_kwargs": {"reasoning_effort": 0}},
    )["prompt"]
    # apply-template writes a per-request media marker; /completion reads the
    # server's global one, pinned to <__media__> with LLAMA_MEDIA_MARKER.
    rendered = re.sub(r"<__media_[A-Za-z0-9]+__>", "<__media__>", rendered)
    media = [
        part["image_url"]["url"].split(",", 1)[1]
        for part in messages[0]["content"]
        if part["type"] == "image_url"
    ]
    return {
        "prompt": {"prompt_string": rendered + OPENING, "multimodal_data": media},
        "n_predict": chat["max_tokens"],
        "temperature": 0,
        "stream": True,
        "cache_prompt": False,
        "n_probs": 2,
        "return_tokens": True,
    }


def call(kind, url, model, case, rep):
    if kind == "llama":
        body = llama_body(url, case, rep)
        path = "/completion"
    else:
        body = body_for(kind, model, case, rep)
        path = "/ai/v1/generate" if kind == "ours" else "/v1/chat/completions"
    r = {"text": "", "tokens": []}
    start = time.time()
    try:
        resp = urllib.request.urlopen(
            urllib.request.Request(
                url + path,
                json.dumps(body).encode(),
                {"Content-Type": "application/json"},
            ),
            timeout=int(os.environ.get("REQUEST_TIMEOUT", "1800")),
        )
        for raw in resp:
            line = raw.decode("utf8", "replace").strip()
            if not line.startswith("data:") or line.endswith("[DONE]"):
                continue
            j = json.loads(line[5:])
            if j.get("error"):
                r["error"] = str(j["error"])[:400]
            if kind == "llama" and j.get("content") is not None:
                if j["content"]:
                    r.setdefault("first_ms", round((time.time() - start) * 1000, 1))
                    r["text"] += j["content"]
                for t in j.get("tokens") or []:
                    r["tokens"].append({"t": t})
            for c in j.get("choices") or []:
                delta = c.get("delta") or {}
                piece = (
                    delta.get("content")
                    or delta.get("reasoning")
                    or delta.get("reasoning_content")
                    or ""
                )
                if delta.get("reasoning") or delta.get("reasoning_content"):
                    r["reasoning"] = True
                if piece:
                    r.setdefault("first_ms", round((time.time() - start) * 1000, 1))
                    r["text"] += piece
                for lp in (c.get("logprobs") or {}).get("content") or []:
                    r["tokens"].append(
                        {
                            "t": lp.get("token"),
                            "lp": lp.get("logprob"),
                            "top": [
                                (t.get("token"), t.get("logprob"))
                                for t in lp.get("top_logprobs") or []
                            ],
                        }
                    )
            u = j.get("usage") or {}
            if u:
                r["ptok"] = u.get("prompt_tokens") or u.get("input_tokens")
                r["ctok"] = u.get("completion_tokens") or u.get("output_tokens")
            if "timings" in j:
                t = j["timings"]
                r["llama"] = {
                    "prompt_ms": round(t.get("prompt_ms", 0), 1),
                    "predicted_ms": round(t.get("predicted_ms", 0), 1),
                    "predicted_n": t.get("predicted_n"),
                    "prompt_n": t.get("prompt_n"),
                }
                r["ptok"] = t.get("prompt_n")
                r["ctok"] = t.get("predicted_n")
    except urllib.error.HTTPError as e:
        r["error"] = "HTTP %d %s" % (e.code, e.read()[:400].decode("utf8", "replace"))
    except Exception as e:
        r["error"] = repr(e)[:400]
    r["total_ms"] = round((time.time() - start) * 1000, 1)
    if not r["tokens"]:
        del r["tokens"]
    return r


res = {}
# One unrecorded warm-up pass over every case (variant "w") visits each shape first.
if os.environ.get("WARMUP", "1") == "1":
    for case in cases:
        for name, kind, url, model, pid in arms:
            r = call(kind, url, model, case, "w")
            print(
                "WARM",
                case["name"],
                name,
                r.get("first_ms"),
                r.get("total_ms"),
                r.get("error"),
                flush=True,
            )
for case in cases:
    for rep in range(reps):
        for name, kind, url, model, pid in arms:
            sampler = Sampler(session(pid)) if pid else None
            if sampler:
                sampler.start()
            r = call(kind, url, model, case, rep)
            if sampler:
                sampler.done.set()
                sampler.join()
                after = memory(sampler.sid)
                r["device_mib_peak"], r["rss_mib_peak"] = (
                    max(sampler.peak[0], after[0]),
                    max(sampler.peak[1], after[1]),
                )
                r["other_tenants_percent"] = round(
                    sum(sampler.others) / max(len(sampler.others), 1)
                )
            res.setdefault(case["name"], {}).setdefault(name, []).append(r)
            print(
                "REQ",
                case["name"],
                name,
                {
                    k: (
                        v
                        if k not in ("text", "tokens")
                        else (v[:80] if k == "text" else len(v))
                    )
                    for k, v in r.items()
                },
                flush=True,
            )
            json.dump(res, open(out, "w"), indent=1)
    for name in res[case["name"]]:
        ok = [
            r for r in res[case["name"]][name] if "first_ms" in r and not r.get("error")
        ]
        if ok:
            print(
                "CASE %s %s ptok=%s ctok=%s first_ms=%.1f total_ms=%.1f device_mib_peak=%s rss_mib_peak=%s others=%s n=%d/%d text=%r"
                % (
                    case["name"],
                    name,
                    ok[0].get("ptok"),
                    ok[0].get("ctok"),
                    statistics.median(r["first_ms"] for r in ok),
                    statistics.median(r["total_ms"] for r in ok),
                    max(r.get("device_mib_peak", 0) for r in ok),
                    max(r.get("rss_mib_peak", 0) for r in ok),
                    "/".join(str(r.get("other_tenants_percent", "")) for r in ok),
                    len(ok),
                    len(res[case["name"]][name]),
                    ok[-1]["text"][:200],
                ),
                flush=True,
            )
        else:
            print(
                "CASE %s %s FAILED %s"
                % (case["name"], name, res[case["name"]][name][-1].get("error")),
                flush=True,
            )
