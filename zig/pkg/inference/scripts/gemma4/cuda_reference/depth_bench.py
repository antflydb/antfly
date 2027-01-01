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

"""Requests at a context depth: our server against llama-server, up to the model's context.

    depth_bench.py <out.json> <reps> <paragraphs csv> <tokens> name=kind=url=model[=pid] ...

A depth is prompts.deep(paragraphs): the paragraph of prompts.LONG repeated,
about 46 tokens each (172, 345, 690, 1380 and 2760 are 8k to 127k tokens).
kind is `ours` or `llama` as in serve_bench.py. Every request streams <tokens>
greedy tokens with a nonce in the prompt, so the time to the first token is
the prefill and the rest over tokens - 1 is a decode step at that depth
(llama-server's chat stream withholds its first tokens, so its split is the
request's wall time less its own predicted_ms). Any other kind (`vllm`) is an
OpenAI chat server measured from its stream like ours. DEPTH_BODY is a JSON
object of extra request fields keyed by arm name, e.g.
'{"v":{"chat_template_kwargs":{"reasoning_effort":0}},"o":{"reasoning_effort":0}}'
for a model whose template takes an effort. DEPTH_NONCE sets the first
nonce, so servers measured in separate runs answer the same prompts and
their texts in out.json compare; the arms of one repetition share its nonce,
so their texts compare too. Arms
run in the order given every repetition (pass ours, llama, ours as three arms
to interleave). With a server pid (server.sh's pid file) the device MiB
nvidia-smi attributes to the server's session and the session's resident set
are sampled twice a second during each request and their peaks reported,
with the mean device utilization of the other tenants' processes (`others=`,
a request: timings taken while another job has the device are not comparable
with ones taken alone). A
refused or failed request is reported with its status and body, not dropped.
On macOS the device column is the
`footprint` of the server and its children (Metal buffers are in it) and
`others=` is 0: hold the host's lock instead. Start llama-server with
LLAMA_CTX at least the depth plus <tokens>. Run under
`flock ~/gpu-timing.lock` on a shared host.
"""

import json, os, re, statistics, subprocess, sys, threading, time, urllib.error, urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import prompts

out, reps, depths, tokens = (
    sys.argv[1],
    int(sys.argv[2]),
    sys.argv[3].split(","),
    int(sys.argv[4]),
)
arms = [(a.split("=", 4) + [""])[:5] for a in sys.argv[5:]]
extra_body = json.loads(os.environ.get("DEPTH_BODY", "{}"))


DARWIN = sys.platform == "darwin"


def session(pid):
    """The session a server runs in; on macOS the server's own pid."""
    if DARWIN:
        return str(pid)
    return subprocess.run(
        ["ps", "-o", "sid=", "-p", pid], capture_output=True, text=True
    ).stdout.strip()


def tree(root):
    """A process and its descendants (macOS)."""
    children = {}
    for line in subprocess.run(
        ["ps", "-e", "-o", "pid=,ppid="], capture_output=True, text=True
    ).stdout.split("\n"):
        f = line.split()
        if len(f) == 2:
            children.setdefault(f[1], []).append(f[0])
    out, todo = [], [root]
    while todo:
        p = todo.pop()
        out.append(p)
        todo += children.get(p, [])
    return out


def darwin_memory(root):
    """(footprint MiB, resident MiB) of a server and its children. On Apple
    silicon the footprint holds the Metal buffers, so it is the device column."""
    foot = rss = 0
    for p in tree(root):
        text = subprocess.run(
            ["footprint", "-p", p], capture_output=True, text=True
        ).stdout
        m = re.search(r"Footprint: ([\d.]+) (KB|MB|GB)", text)
        if m:
            foot += (
                float(m.group(1)) * {"KB": 1 / 1024, "MB": 1, "GB": 1024}[m.group(2)]
            )
        r = subprocess.run(
            ["ps", "-o", "rss=", "-p", p], capture_output=True, text=True
        ).stdout.strip()
        rss += int(r or 0)
    return int(foot), rss // 1024


def memory(sid):
    """(device MiB, resident MiB) of every process in a session."""
    if DARWIN:
        return darwin_memory(sid)
    device = 0
    rows = subprocess.run(
        [
            "nvidia-smi",
            "--query-compute-apps=pid,used_memory",
            "--format=csv,noheader,nounits",
        ],
        capture_output=True,
        text=True,
    ).stdout.split("\n")
    for row in rows:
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
    """Device utilization (percent) of compute processes outside a session: the
    other tenants. macOS has no per-process GPU counter: 0 (hold the host's lock)."""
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


def call(kind, url, model, text, n, extra=None):
    body = {
        "model": model,
        "max_tokens": n,
        "temperature": 0,
        "ignore_eos": True,
        "stream": True,
        "stream_options": {"include_usage": True},
        "messages": [{"role": "user", "content": text}],
    }
    if kind == "llama":
        body["cache_prompt"] = False
    body.update(extra or {})
    path = "/ai/v1/generate" if kind == "ours" else "/v1/chat/completions"
    r = {"text": ""}
    start = time.time()
    try:
        resp = urllib.request.urlopen(
            urllib.request.Request(
                url + path,
                json.dumps(body).encode(),
                {"Content-Type": "application/json"},
            ),
            timeout=7200,
        )
        for raw in resp:
            line = raw.decode("utf8", "replace").strip()
            if not line.startswith("data:") or line.endswith("[DONE]"):
                continue
            j = json.loads(line[5:])
            if j.get("error"):
                r["error"] = str(j["error"])[:400]
            for c in j.get("choices") or []:
                delta = c.get("delta") or {}
                # A server with a reasoning parser streams the thinking apart.
                piece = (
                    delta.get("content")
                    or delta.get("reasoning")
                    or delta.get("reasoning_content")
                    or ""
                )
                if piece:
                    r.setdefault("first_ms", round((time.time() - start) * 1000, 1))
                    r["text"] += piece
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
                }
    except urllib.error.HTTPError as e:
        r["error"] = "HTTP %d %s" % (e.code, e.read()[:400].decode("utf8", "replace"))
    except Exception as e:
        r["error"] = repr(e)[:400]
    r["total_ms"] = round((time.time() - start) * 1000, 1)
    if "llama" in r and r["llama"]["predicted_n"]:
        # Its chat stream withholds the first tokens while it parses them, so
        # the split is its own: the tokens after the first are predicted_ms.
        r["first_ms"] = round(r["total_ms"] - r["llama"]["predicted_ms"], 1)
        r["ctok"] = r["llama"]["predicted_n"]
    if "first_ms" in r and not r.get("error"):
        r["decode_ms_per_token"] = round(
            (r["total_ms"] - r["first_ms"]) / max((r.get("ctok") or n) - 1, 1), 3
        )
    return r


res = {}
nonce = int(os.environ.get("DEPTH_NONCE") or int(time.time()) % 100000)
for depth in depths:
    body = prompts.deep(int(depth))
    for rep in range(reps):
        # Every arm of a repetition answers the same prompt; the next
        # repetition gets a fresh nonce, so no server answers it from a
        # cached prefix.
        for name, kind, url, model, pid in arms:
            sampler = Sampler(session(pid)) if pid else None
            if sampler:
                sampler.start()
            r = call(
                kind,
                url,
                model,
                ("Run %d. " % nonce) + body,
                tokens,
                extra_body.get(name),
            )
            if sampler:
                sampler.done.set()
                sampler.join()
                after = memory(sampler.sid)
                r["device_mib_peak"], r["rss_mib_peak"] = (
                    max(sampler.peak[0], after[0]),
                    max(sampler.peak[1], after[1]),
                )
                r["device_mib_after"], r["rss_mib_after"] = after
                r["other_tenants_percent"] = round(
                    sum(sampler.others) / max(len(sampler.others), 1)
                )
            res.setdefault(depth, {}).setdefault(name, []).append(r)
            print(
                "REQ",
                depth,
                name,
                {k: (v if k != "text" else v[:60]) for k, v in r.items()},
                flush=True,
            )
            json.dump(res, open(out, "w"), indent=1)
        nonce += 1
    for name in res[depth]:
        ok = [r for r in res[depth][name] if "decode_ms_per_token" in r]
        if ok:
            print(
                "DEPTH %s %s ptok=%s prefill_ms=%.1f decode_ms_per_token=%.3f total_ms=%.1f device_mib_peak=%s rss_mib_peak=%s others=%s n=%d/%d"
                % (
                    depth,
                    name,
                    ok[0].get("ptok"),
                    statistics.median(r["first_ms"] for r in ok),
                    statistics.median(r["decode_ms_per_token"] for r in ok),
                    statistics.median(r["total_ms"] for r in ok),
                    max(r.get("device_mib_peak", 0) for r in ok),
                    max(r.get("rss_mib_peak", 0) for r in ok),
                    "/".join(str(r.get("other_tenants_percent", "")) for r in ok),
                    len(ok),
                    len(res[depth][name]),
                ),
                flush=True,
            )
        else:
            print(
                "DEPTH %s %s FAILED %s"
                % (depth, name, res[depth][name][-1].get("error")),
                flush=True,
            )
