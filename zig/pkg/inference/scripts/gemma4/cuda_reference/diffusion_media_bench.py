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

"""Image and video requests to DiffusionGemma: our server against vLLM.

    diffusion_media_bench.py <out.json> <reps> <media dir> <cases csv> name=kind=url=model[=pid]

Each case is one chat request with its media before the question. Media come
from <media dir>, written by diffusion_media.py (cards and counting clips)
plus invoice.png:

  invoice   invoice.png (1200 x 360), "invoice number", expects 12345
  large     large4032.png (4032 x 3024), expects 58
  images4   card00..03 (768 x 512), expects 10 17 24 31
  images8   card00..07, expects 10 17 24 31 38 45 52 59
  video4    count4.mp4 (256 x 256, 1 fps), expects 1..4
  video16   count16.mp4, expects 1..16
  video32   count32.mp4, expects 1..32

kind `ours` posts to /ai/v1/generate (images as image_url data URIs, video
as a `media` part); any other kind is an OpenAI chat server (vLLM: image_url
and video_url data URIs). Requests stream, stop at EOS (at most MAX_TOKENS,
default 256: one canvas) after one unmeasured warm-up request, and sample with the checkpoint's schedule
(temperature 0 selects it on both servers). `first_ms` is the first streamed
text (DiffusionGemma's first committed block), `total_ms` the whole request,
`ptok` the prompt tokens the server reports (the equal-token check), and
`found` how many expected numbers appear in the answer, in order. Each
question starts "Request <nonce>." (MEDIA_NONCE, default 1000, then one
more a request), and vLLM should run with --no-enable-prefix-caching and
--mm-processor-cache-gb 0: our server caches neither prompts nor media. With a
server pid the device MiB nvidia-smi attributes to the server's session is
sampled twice a second and its peak reported (macOS: `footprint`), with
other tenants' mean device utilization (`others`). Run under
`flock ~/gpu-timing.lock` on a shared host.
"""

import base64, json, os, re, statistics, sys, time, urllib.error, urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

out, reps, media_dir, cases = (
    sys.argv[1],
    int(sys.argv[2]),
    sys.argv[3],
    sys.argv[4].split(","),
)
arms = [(a.split("=", 4) + [""])[:5] for a in sys.argv[5:]]
max_tokens = int(os.environ.get("MAX_TOKENS", "256"))

CARDS = [10 + 7 * i for i in range(16)]
CASES = {
    "invoice": (
        ["invoice.png"],
        "What is the invoice number? Answer briefly.",
        [12345],
    ),
    "large": (
        ["large4032.png"],
        "What number is shown in the image? Answer briefly.",
        [58],
    ),
    "images4": (
        ["card%02d.png" % i for i in range(4)],
        "Each image shows a number. List the numbers in image order, separated by spaces.",
        CARDS[:4],
    ),
    "images8": (
        ["card%02d.png" % i for i in range(8)],
        "Each image shows a number. List the numbers in image order, separated by spaces.",
        CARDS[:8],
    ),
}
for n in (4, 16, 32):
    CASES["video%d" % n] = (
        ["count%d.mp4" % n],
        "Each second of this video shows a number. List the numbers in order, separated by spaces.",
        list(range(1, n + 1)),
    )


def found(text, expected):
    """How many expected numbers appear in order (a subsequence of the answer's numbers)."""
    nums = [int(x) for x in re.findall(r"\d+", text)]
    i = 0
    for v in nums:
        if i < len(expected) and v == expected[i]:
            i += 1
    return i


def data_uri(path):
    mime = "video/mp4" if path.endswith(".mp4") else "image/png"
    with open(path, "rb") as f:
        return mime, "data:%s;base64,%s" % (mime, base64.b64encode(f.read()).decode())


def content(kind, files, question):
    parts = []
    for name in files:
        mime, uri = data_uri(os.path.join(media_dir, name))
        if mime.startswith("image/"):
            parts.append({"type": "image_url", "image_url": {"url": uri}})
        elif kind == "ours":
            parts.append({"type": "media", "mime_type": mime, "data": uri})
        else:
            parts.append({"type": "video_url", "video_url": {"url": uri}})
    parts.append({"type": "text", "text": question})
    return parts


def call(kind, url, model, parts):
    """One request; a request the server refuses as busy (a shared host's
    memory pressure, retryable) is retried every 30 s for up to an hour and
    timed from its last attempt."""
    for _ in range(120):
        r = call_once(kind, url, model, parts)
        if not any(
            m in r.get("error", "")
            for m in (
                "MODEL_RESOURCE_BUSY",
                "inference_capacity",
                "insufficient inference capacity",
            )
        ):
            return r
        time.sleep(30)
    return r


def call_once(kind, url, model, parts):
    body = {
        "model": model,
        "max_tokens": max_tokens,
        "temperature": 0,
        "stream": True,
        "stream_options": {"include_usage": True},
        "messages": [{"role": "user", "content": parts}],
    }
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
            try:
                j = json.loads(line[5:])
            except json.JSONDecodeError:
                r["error"] = line[:400]
                continue
            if j.get("error"):
                r["error"] = str(j["error"])[:400]
            for c in j.get("choices") or []:
                d = c.get("delta") or {}
                piece = (
                    d.get("content")
                    or d.get("reasoning")
                    or d.get("reasoning_content")
                    or ""
                )
                if piece:
                    r.setdefault("first_ms", round((time.time() - start) * 1000, 1))
                    r["text"] += piece
            u = j.get("usage") or {}
            if u:
                r["ptok"] = u.get("prompt_tokens") or u.get("input_tokens")
                r["ctok"] = u.get("completion_tokens") or u.get("output_tokens")
    except urllib.error.HTTPError as e:
        r["error"] = "HTTP %d %s" % (e.code, e.read()[:400].decode("utf8", "replace"))
    except Exception as e:
        r["error"] = repr(e)[:400]
    r["total_ms"] = round((time.time() - start) * 1000, 1)
    return r


def main():
    # Reuse depth_bench's memory sampler (session, memory, other_load,
    # Sampler) without running its benchmark, which happens at import.
    import subprocess, threading, types

    src = open(
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "depth_bench.py")
    ).read()
    db = types.SimpleNamespace()
    scope = {
        "subprocess": subprocess,
        "threading": threading,
        "re": re,
        "sys": sys,
        "DARWIN": sys.platform == "darwin",
    }
    exec(src[src.index("def session(") : src.index("def call(")], scope)
    for k in ("session", "memory", "Sampler"):
        setattr(db, k, scope[k])
    res = {}
    # One unmeasured request of the first case per arm: a server loads its
    # model on the first request.
    for name, kind, url, model, pid in arms:
        files, question, _ = CASES[cases[0]]
        w = call(kind, url, model, content(kind, files, question))
        print(
            "WARMUP",
            name,
            {k: (v if k != "text" else v[:60]) for k, v in w.items()},
            flush=True,
        )
    # A nonce in every question keeps a server's prefix cache from serving a
    # repeated prompt; equal nonces give both servers the same prompts.
    nonce = int(os.environ.get("MEDIA_NONCE", "1000"))
    for case in cases:
        files, question, expected = CASES[case]
        for rep in range(reps):
            for name, kind, url, model, pid in arms:
                sampler = db.Sampler(db.session(pid)) if pid else None
                if sampler:
                    sampler.start()
                r = call(
                    kind,
                    url,
                    model,
                    content(kind, files, "Request %d. %s" % (nonce, question)),
                )
                nonce += 1
                r["found"] = "%d/%d" % (found(r["text"], expected), len(expected))
                if sampler:
                    sampler.done.set()
                    sampler.join()
                    after = db.memory(sampler.sid)
                    r["device_mib_peak"] = max(sampler.peak[0], after[0])
                    r["rss_mib_peak"] = max(sampler.peak[1], after[1])
                    r["other_tenants_percent"] = round(
                        sum(sampler.others) / max(len(sampler.others), 1)
                    )
                res.setdefault(case, {}).setdefault(name, []).append(r)
                print(
                    "REQ",
                    case,
                    name,
                    {k: (v if k != "text" else v[:120]) for k, v in r.items()},
                    flush=True,
                )
                json.dump(res, open(out, "w"), indent=1)
        for name, runs in res[case].items():
            ok = [r for r in runs if not r.get("error") and "first_ms" in r]
            if not ok:
                print(
                    "CASE %s %s FAILED %s" % (case, name, runs[-1].get("error")),
                    flush=True,
                )
                continue
            print(
                "CASE %s %s ptok=%s first_ms=%.1f total_ms=%.1f ctok=%s found=%s device_mib_peak=%s others=%s n=%d/%d"
                % (
                    case,
                    name,
                    ok[0].get("ptok"),
                    statistics.median(r["first_ms"] for r in ok),
                    statistics.median(r["total_ms"] for r in ok),
                    "/".join(str(r.get("ctok")) for r in ok),
                    ",".join(r["found"] for r in ok),
                    max(r.get("device_mib_peak", 0) for r in ok),
                    "/".join(str(r.get("other_tenants_percent", "")) for r in ok),
                    len(ok),
                    len(runs),
                ),
                flush=True,
            )


main()
