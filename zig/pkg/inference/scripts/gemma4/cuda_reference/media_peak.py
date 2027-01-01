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

"""Image and audio first tokens for Gemma 4 E2B/E4B, with the device peak.

    media_peak.py <out.json> <reps> <image.png> <audio.wav> name=kind=url=model=pid ...

Each arm is one warm server: kind `ours` (our server, /ai/v1/generate) or
`llama` (llama-server started with --mmproj, /v1/chat/completions). Per
input, three unmeasured warm-ups then <reps> requests with one-token
answers; every request changes one pixel of the image (or one sample of the
audio), so neither server can reuse cached media. `first_ms` is the whole
one-token request. The device MiB nvidia-smi attributes to every process in
the server's session (our server's worker holds the device memory, not the
process server.sh started) is sampled twice a second over the arm and its
peak reported, with the session's resident set. llama-server prompts place
the media with LLAMA_MEDIA_MARKER ("<__media__>") before the question.
Run under the host's GPU lock.
"""

import base64, io, json, os, re, statistics, struct, subprocess, sys, threading, time, types, urllib.request

out, reps, image_path, audio_path = (
    sys.argv[1],
    int(sys.argv[2]),
    sys.argv[3],
    sys.argv[4],
)
arms = [a.split("=", 4) for a in sys.argv[5:]]
marker = os.environ.get("LLAMA_MEDIA_MARKER", "<__media__>")

here = os.path.dirname(os.path.abspath(__file__))
src = open(os.path.join(here, "depth_bench.py")).read()
scope = {
    "subprocess": subprocess,
    "threading": threading,
    "re": re,
    "sys": sys,
    "time": time,
    "DARWIN": sys.platform == "darwin",
}
exec(src[src.index("def session(") : src.index("def call(")], scope)
db = types.SimpleNamespace(**{k: scope[k] for k in ("session", "memory", "Sampler")})

image_bytes = bytearray(open(image_path, "rb").read())
audio_bytes = bytearray(open(audio_path, "rb").read())


def png_variant(n):
    """The PNG with its last pixel byte in the last IDAT changed: decode the
    stream, flip one byte, re-encode (zlib), keep every other chunk."""
    import zlib

    data = bytes(image_bytes)
    chunks, pos = [], 8
    while pos < len(data):
        length = struct.unpack(">I", data[pos : pos + 4])[0]
        kind = data[pos + 4 : pos + 8]
        chunks.append((kind, data[pos + 8 : pos + 8 + length]))
        pos += 12 + length
    raw = bytearray(zlib.decompress(b"".join(c for k, c in chunks if k == b"IDAT")))
    raw[-1] = (raw[-1] + 1 + n) % 256
    body = zlib.compress(bytes(raw))
    outb = bytearray(data[:8])
    wrote = False
    for kind, chunk in chunks:
        if kind == b"IDAT":
            if wrote:
                continue
            chunk, wrote = body, True
        outb += (
            struct.pack(">I", len(chunk))
            + kind
            + chunk
            + struct.pack(">I", zlib.crc32(kind + chunk) & 0xFFFFFFFF)
        )
    return bytes(outb)


def wav_variant(n):
    data = bytearray(audio_bytes)
    data[-2] = (data[-2] + 1 + n) % 256
    return bytes(data)


def parts(kind, which, n):
    if which == "image":
        uri = "data:image/png;base64," + base64.b64encode(png_variant(n)).decode()
        media = {"type": "image_url", "image_url": {"url": uri}}
        question = "Describe this image."
    else:
        media = {
            "type": "input_audio",
            "input_audio": {
                "data": base64.b64encode(wav_variant(n)).decode(),
                "format": "wav",
            },
        }
        question = "Transcribe this audio."
    if kind == "llama":
        return [media, {"type": "text", "text": marker + question}]
    return [media, {"type": "text", "text": question}]


def call(kind, url, model, content):
    body = {
        "model": model,
        "max_tokens": 1,
        "temperature": 0,
        "messages": [{"role": "user", "content": content}],
    }
    if kind == "llama":
        body["cache_prompt"] = False
    path = "/ai/v1/generate" if kind == "ours" else "/v1/chat/completions"
    start = time.time()
    r = {}
    try:
        resp = json.loads(
            urllib.request.urlopen(
                urllib.request.Request(
                    url + path,
                    json.dumps(body).encode(),
                    {"Content-Type": "application/json"},
                ),
                timeout=600,
            ).read()
        )
        u = resp.get("usage") or {}
        r["ptok"] = u.get("prompt_tokens") or u.get("input_tokens")
    except Exception as e:
        r["error"] = repr(e)[:300]
    r["ms"] = round((time.time() - start) * 1000, 1)
    return r


res = {}
for name, kind, url, model, pid in arms:
    sampler = None
    if pid:
        sampler = db.Sampler(db.session(pid))
        sampler.start()
    arm = {}
    nonce = 0
    for which in ("image", "audio"):
        for _ in range(3):
            call(kind, url, model, parts(kind, which, nonce))
            nonce += 1
        runs = []
        for _ in range(reps):
            runs.append(call(kind, url, model, parts(kind, which, nonce)))
            nonce += 1
        good = [r["ms"] for r in runs if "error" not in r]
        arm[which] = {
            "median_ms": statistics.median(good) if good else None,
            "ptok": runs[-1].get("ptok"),
            "errors": [r["error"] for r in runs if "error" in r][:2],
            "ms": [r["ms"] for r in runs],
        }
        print(name, which, json.dumps(arm[which]), flush=True)
    if sampler:
        sampler.done.set()
        sampler.join()
        stats = sampler.peak
        arm["device_mib_peak"], arm["rss_mib_peak"] = stats[0], stats[1]
        print(
            name,
            "device_mib_peak=%s rss_mib_peak=%s" % (stats[0], stats[1]),
            flush=True,
        )
    res[name] = arm
json.dump(res, open(out, "w"), indent=1)
