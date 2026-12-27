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

"""Request phases against a warm server, with the process footprint after each.

usage: driver.py <ours|llama|wcpp> <url> <case> <pid> <outprefix>

Run by mem.sh, which documents the inputs. Each phase sends its request
REPS times (default two or three), then writes `footprint <pid>` to
<outprefix>-<n>-<phase>.fp and prints one line: phys_footprint, its peak,
RSS, the request times in ms, `all=` a hash over every response of the
phase, and the start of the last response. Requests carry a counter so no
cache serves them, which makes the hash comparable only between runs with
the same PHASES and REPS. Our server forks a worker: the footprint is taken
from the largest process serving the port, not from <pid>."""

import sys, json, time, base64, struct, subprocess, urllib.request, urllib.error, uuid, os, re

kind, url, case, pid, outp = sys.argv[1:6]
H = os.path.expanduser("~")
TE = os.environ.get("EMB_ROOT", H + "/t1emb") + "/inputs"
TN = os.environ.get("ENC_ROOT", H + "/t1enc") + "/inputs"
MM = os.environ.get("MEDIA", H + "/mm-media")
IDS = {
    "e2b": "google/gemma-4-E2B-it-qat-q4_0-gguf",
    "e4b": "google/gemma-4-E4B-it-qat-q4_0-gguf",
    "a4b": "google/gemma-4-26B-A4B-it-qat-q4_0-gguf",
    "eg2": "google/embeddinggemma-2",
    "whisper": "openai/whisper-small",
    "parakeet": "nvidia/parakeet-tdt-0.6b-v3",
    "diar": "nvidia/Nemotron-3-Diarization",
    "gliner": "fastino/gliner2.5-base-v1",
    "ocr08": "lightonai/LightOnOCR-3-0.8B",
    "ocr4": "lightonai/LightOnOCR-3-4B",
}


def post(path, body, raw=None, ctype="application/json"):
    data = raw if raw is not None else json.dumps(body).encode()
    req = urllib.request.Request(url + path, data=data, headers={"Content-Type": ctype})
    t = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=1800) as r:
            out = json.loads(r.read())
    except urllib.error.HTTPError as e:
        out = {"http_error": e.code, "body": e.read()[:300].decode(errors="replace")}
    return (time.perf_counter() - t) * 1e3, out


import hashlib

DROP = {
    "id",
    "created",
    "timing_ms",
    "timings",
    "timing",
    "request_id",
    "duration_ms_total",
    "elapsed_ms",
    "system_fingerprint",
    "stage_trace",
}


def strip(o):
    if isinstance(o, dict):
        return {
            k: strip(v)
            for k, v in o.items()
            if k not in DROP
            and not k.endswith("_ms")
            or k in ("start_ms", "end_ms", "duration_ms")
        }
    if isinstance(o, list):
        return [strip(v) for v in o]
    return o


HS = []


def hh(o):
    h = hashlib.md5(json.dumps(strip(o), sort_keys=True).encode()).hexdigest()[:8]
    HS.append(h)
    return h


def b64(p):
    return base64.b64encode(open(p, "rb").read()).decode()


def wav(path, i):
    raw = bytearray(open(path, "rb").read())
    off = 44 + ((len(raw) - 44) // 4) * 2 + 2 * i
    v = struct.unpack_from("<h", raw, off)[0]
    struct.pack_into("<h", raw, off, v + 1 if v < 32767 else v - 1)
    return bytes(raw)


ctr = [0]


def nxt():
    ctr[0] += 1
    return ctr[0]


def chat(content, max_tokens):
    i = nxt()
    if isinstance(content, str):
        content = f"{i}. " + content
    body = {
        "max_tokens": max_tokens,
        "temperature": 0,
        "messages": [{"role": "user", "content": content}],
    }
    if kind == "llama":
        body.update(
            {"cache_prompt": False, "chat_template_kwargs": {"enable_thinking": False}}
        )
        ms, r = post("/v1/chat/completions", body)
    else:
        body["model"] = IDS[case]
        ms, r = post("/ai/v1/generate", body)
    u = r.get("usage", {})
    txt = (
        (r.get("choices") or [{}])[0].get("message", {}).get("content")
        if "choices" in r
        else json.dumps(r)[:200]
    )
    return (
        ms,
        f"prompt={u.get('prompt_tokens')} out={u.get('completion_tokens')} h={hh(txt)} {str(txt)[:50]!r}",
    )


def img_part(p):
    return {
        "type": "image_url",
        "image_url": {"url": "data:image/png;base64," + b64(p)},
    }


def aud_part(p):
    if kind == "llama":
        return {"type": "input_audio", "input_audio": {"data": b64(p), "format": "wav"}}
    return {
        "type": "image_url",
        "image_url": {"url": "data:audio/wav;base64," + b64(p)},
    }


LONG = open(os.environ.get("LONG_PROMPT", H + "/lc-3000.txt")).read()


def gemma():
    yield "short", 3, lambda: chat("Write a short story about a lighthouse keeper.", 64)
    yield "long", 2, lambda: chat(LONG + "\n\nSummarize the text above.", 64)
    yield (
        "image",
        2,
        lambda: chat(
            [
                img_part(MM + "/invoice1440.png"),
                {"type": "text", "text": "Describe this image in detail."},
            ],
            32,
        ),
    )

    def audio():
        if kind == "llama":
            return chat(
                [
                    aud_part(MM + "/whisper_quality.wav"),
                    {"type": "text", "text": "Transcribe this audio."},
                ],
                32,
            )
        ms, r = post(
            "/ai/v1/read",
            {
                "model": IDS[case],
                "audio": "data:audio/wav;base64," + b64(MM + "/whisper_quality.wav"),
            },
        )
        return ms, f"h={hh(r.get('data'))} " + json.dumps(r)[:120]

    yield "audio", 2, audio
    yield "short2", 1, lambda: chat("Explain how a refrigerator works.", 64)


def eg2():
    eg = json.load(open(TE + "/eg2.json"))["bodies"]

    def emb(L, B):
        i = nxt()
        ms, r = post(
            "/ai/v1/embed",
            {
                "model": IDS[case],
                "task_type": "RETRIEVAL_DOCUMENT",
                "input": [f"{1000 + i * 32 + j} " + eg[f"t{L}"] for j in range(B)],
            },
        )
        return (
            ms,
            f"n={len(r.get('data', []))} h={hh(r.get('data'))} {json.dumps(r)[:60] if 'data' not in r else ''}",
        )

    def image(name):
        i = nxt()
        ms, r = post(
            "/ai/v1/embed",
            {"model": IDS[case], "input": [img_part(f"{TE}/{name}_{i % 13}.png")]},
        )
        return (
            ms,
            f"n={len(r.get('data', []))} h={hh(r.get('data'))} {json.dumps(r)[:60] if 'data' not in r else ''}",
        )

    yield "t16b1", 3, lambda: emb(16, 1)
    yield "t512b32", 3, lambda: emb(512, 32)
    yield "image", 2, lambda: image("page")
    yield "t16b1again", 1, lambda: emb(16, 1)


def read_audio(path, opts):
    def f():
        i = nxt()
        ms, r = post(
            "/ai/v1/read",
            {
                "model": IDS[case],
                "audio": "data:audio/wav;base64,"
                + base64.b64encode(wav(path, i)).decode(),
                "audio_options": opts,
            },
        )
        return ms, f"h={hh(r.get('data'))} " + repr(
            (r.get("data") or [{}])[0].get("text", json.dumps(r)[:200])[:60]
        )

    return f


def whisper():
    if kind == "wcpp":

        def call(secs):
            def f():
                audio = wav(f"{TE}/speech_{secs}s.wav", nxt())
                b = "mm-" + uuid.uuid4().hex
                body = bytearray()
                for k, v in {
                    "language": "en",
                    "temperature": "0",
                    "temperature_inc": "0.2",
                    "beam_size": "1",
                    "best_of": "1",
                    "response_format": "json",
                    "token_timestamps": "false",
                    "no_context": "true",
                    "no_timestamps": "true",
                }.items():
                    body += f'--{b}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode()
                body += (
                    f'--{b}\r\nContent-Disposition: form-data; name="file"; filename="audio.wav"\r\nContent-Type: audio/wav\r\n\r\n'.encode()
                    + audio
                    + f"\r\n--{b}--\r\n".encode()
                )
                ms, r = post(
                    "/inference",
                    None,
                    raw=bytes(body),
                    ctype="multipart/form-data; boundary=" + b,
                )
                return ms, f"h={hh(r.get('text'))} " + repr(str(r.get("text"))[:60])

            return f

        yield "5s", 3, call(5)
        yield "30s", 3, call(30)
        return
    yield "5s", 3, read_audio(TE + "/speech_5s.wav", {"language": "en"})
    yield "30s", 3, read_audio(TE + "/speech_30s.wav", {"language": "en"})


def parakeet():
    yield "10s", 3, read_audio(TN + "/speech_10s.wav", {})
    yield "180s", 2, read_audio(TN + "/speech_180s.wav", {})
    yield "10sagain", 1, read_audio(TN + "/speech_10s.wav", {})


def diar():
    def f(secs):
        def g():
            i = nxt()
            ms, r = post(
                "/ai/v1/chunk",
                {
                    "input": {
                        "type": "media",
                        "mime_type": "audio/wav",
                        "data": base64.b64encode(
                            wav(f"{TN}/speech_{secs}s.wav", i)
                        ).decode(),
                    },
                    "outputs": {
                        "boundary_model": "voices",
                        "targets": [
                            {"name": "voices", "kind": "diarize", "model": IDS[case]}
                        ],
                    },
                },
            )
            return (
                ms,
                f"status={r.get('status')} h={hh(r.get('data'))} {json.dumps(r)[:80] if r.get('status') != 'completed' else ''}",
            )

        return g

    yield "10s", 3, f(10)
    yield "180s", 2, f(180)
    yield "10sagain", 1, f(10)


def gliner():
    inp = json.load(open(TN + "/gliner.json"))
    names = sorted(inp["texts"], key=lambda k: len(inp["texts"][k]))

    def f(name):
        def g():
            ms, r = post(
                "/ai/v1/extract",
                {
                    "model": IDS[case],
                    "inputs": [{"content": f"{nxt()} " + inp["texts"][name]}],
                    "schema": {"entities": inp["labels"]},
                    "options": {
                        "include_confidence": True,
                        "include_spans": True,
                        "offset_unit": "unicode_codepoints",
                    },
                },
            )
            return (
                ms,
                f"{name} chars={len(inp['texts'][name])} h={hh(r.get('data'))} {json.dumps(r)[:60]}",
            )

        return g

    yield "short", 3, f(names[0])
    yield "long", 3, f(names[-1])
    yield "shortagain", 1, f(names[0])


def ocr():
    def f(img):
        def g():
            i = nxt()
            ms, r = post(
                "/ai/v1/read",
                {
                    "model": IDS[case],
                    "images": [
                        {
                            "url": "data:image/png;base64,"
                            + b64(f"{TE}/{img}_{i % 13}.png")
                        }
                    ],
                    "max_tokens": 2048,
                },
            )
            return (
                ms,
                f"tokens={r.get('usage', {}).get('completion_tokens')} prompt={r.get('usage', {}).get('prompt_tokens')} h={hh(r.get('data'))} {json.dumps(r)[:80] if 'data' not in r else ''}",
            )

        return g

    yield "invoice", 2, f("invoice")
    yield "page", 2, f("page")
    yield "invoiceagain", 1, f("invoice")


PH = {
    "e2b": gemma,
    "e4b": gemma,
    "a4b": gemma,
    "eg2": eg2,
    "whisper": whisper,
    "parakeet": parakeet,
    "diar": diar,
    "gliner": gliner,
    "ocr08": ocr,
    "ocr4": ocr,
}[case]


def snap(n, phase):
    global pid
    time.sleep(1.0)
    if kind == "ours":
        best = (0, pid)
        for p in subprocess.run(
            [
                "pgrep",
                "-f",
                f"run --host 127.0.0.1 --port {url.rsplit(':', 1)[1]} --models-dir",
            ],
            capture_output=True,
            text=True,
        ).stdout.split():
            r = subprocess.run(
                ["ps", "-o", "rss=", "-p", p], capture_output=True, text=True
            ).stdout.strip()
            if r and int(r) > best[0]:
                best = (int(r), p)
        pid = best[1]
    fp = subprocess.run(["footprint", pid], capture_output=True, text=True).stdout
    open(f"{outp}-{n}-{phase}.fp", "w").write(fp)
    g = lambda k: (re.search(k + r":\s*([0-9.]+ [KMG]B)", fp) or [None, "?"])[1]
    rss = subprocess.run(
        ["ps", "-o", "rss=", "-p", pid], capture_output=True, text=True
    ).stdout.strip()
    return f"footprint={g('phys_footprint')} peak={g('phys_footprint_peak')} rss={int(rss or 0) // 1024}MiB"


print(f"{case} {kind} loaded: {snap(0, 'start')}", flush=True)
only = set(os.environ.get("PHASES", "").split(",")) - {""}
for n, (phase, reps, fn) in enumerate(PH(), 1):
    if only and phase not in only:
        continue
    ms = []
    note = ""
    del HS[:]
    for _ in range(int(os.environ.get("REPS", reps))):
        m, note = fn()
        ms.append(round(m))
    allh = hashlib.md5("".join(HS).encode()).hexdigest()[:8]
    print(
        f"{case} {kind} {phase}: {snap(n, phase)} ms={ms} all={allh} {note}", flush=True
    )
print("MEM_DONE", flush=True)
