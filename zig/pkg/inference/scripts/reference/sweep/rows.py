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

"""Row groups for sweep.py: models, cases, request bodies, agreement, tables.

Inputs (--inputs DIR), prepared once:
  diar/speech_{10,60,180}s.wav   synthetic four-voice meeting (16 kHz mono)
  t1/eg2.json, t1/gliner.json, t1/media/img*.png, t1/ocr/*.png  (the Metal
                                 maximum-input rows' inputs)
  gemma/image.png, gemma/audio.wav, gemma/video.mp4
prepare() derives audio/clip_{5,30}s.wav (the start of the 180 s clip) and
audio/meeting_300s.wav (the 180 s, 60 s and 60 s clips joined, 9.6 MB) and
audio/meeting_600s.wav (that twice, 19.2 MB). Their base64 bodies are over the server's
default 10 MiB body limit, so the diarizer group starts ours with --http-max-body-mb 64.
"""

import glob, itertools, json, math, os, re, wave

HOME = os.path.expanduser("~")
STORE = os.path.join(HOME, ".antfly/inference/models")
REF = os.path.join(HOME, "ref")


def store_dir(org_name):
    """The model store directory of org/name, with or without a receipt suffix."""
    p = os.path.join(STORE, org_name)
    if os.path.isdir(p):
        # A pull with named variants keeps the checkpoint in `default/`.
        leaf = os.path.join(p, "default")
        if not os.path.exists(os.path.join(p, "config.json")) and os.path.isdir(leaf):
            return leaf
        return p
    c = sorted(glob.glob(p + "--antfly-*"), key=os.path.getmtime)
    return c[-1] if c else p


def _cut(src, dst, start_s, secs):
    with wave.open(src) as w:
        w.setpos(int(start_s * 16000))
        raw = w.readframes(int(secs * 16000))
    with wave.open(dst, "wb") as o:
        o.setnchannels(1)
        o.setsampwidth(2)
        o.setframerate(16000)
        o.writeframes(raw)


def prepare(inp):
    a = os.path.join(inp, "audio")
    os.makedirs(a, exist_ok=True)
    s180 = os.path.join(inp, "diar/speech_180s.wav")
    for secs in (5, 30):
        p = f"{a}/clip_{secs}s.wav"
        if not os.path.exists(p):
            _cut(s180, p, 0, secs)
    p = f"{a}/meeting_300s.wav"
    if not os.path.exists(p):
        raw = b""
        for s in (180, 60, 60):
            with wave.open(os.path.join(inp, f"diar/speech_{s}s.wav")) as w:
                raw += w.readframes(w.getnframes())
        with wave.open(p, "wb") as o:
            o.setnchannels(1)
            o.setsampwidth(2)
            o.setframerate(16000)
            o.writeframes(raw)
    p600 = f"{a}/meeting_600s.wav"
    if not os.path.exists(p600):
        with wave.open(p) as w:
            raw = w.readframes(w.getnframes())
        with wave.open(p600, "wb") as o:
            o.setnchannels(1)
            o.setsampwidth(2)
            o.setframerate(16000)
            o.writeframes(raw + raw)


def groups(inp):
    prepare(inp)
    A = os.path.join(inp, "audio")
    D = os.path.join(inp, "diar")
    T = os.path.join(inp, "t1")
    G = {}
    for size in ("tiny", "small", "large-v3-turbo", "large-v3"):
        big = size.startswith("large")
        G[f"whisper-{size}"] = {
            "family": "whisper",
            "model": f"openai/whisper-{size}",
            "ggml": f"{REF}/models/whisper-ggml/{size}/ggml-{size}.bin",
            "refs": ["whispercpp", "torch"],
            "torch": {
                "kind": "whisper",
                "model": store_dir(f"openai/whisper-{size}"),
                "dtype": "float16",
            },
            "torch_label": "pytorch-f16",
            "cases": [
                {"name": "5s", "audio": f"{A}/clip_5s.wav", "warm": 3, "n": 10},
                {
                    "name": "30s",
                    "audio": f"{A}/clip_30s.wav",
                    "warm": 2,
                    "n": 7 if big else 10,
                },
                {
                    "name": "180s",
                    "audio": f"{D}/speech_180s.wav",
                    "warm": 1,
                    "n": 3 if big else 5,
                },
                {
                    "name": "30s x4",
                    "audio": f"{A}/clip_30s.wav",
                    "concurrency": 4,
                    "warm": 2,
                    "n": 5,
                },
                {
                    "name": "30s x8",
                    "audio": f"{A}/clip_30s.wav",
                    "concurrency": 8,
                    "warm": 2,
                    "n": 5,
                },
            ],
        }
    G["parakeet"] = {
        "family": "parakeet",
        "model": "nvidia/parakeet-tdt-0.6b-v3",
        "refs": ["torch"],
        "torch": {
            "kind": "parakeet",
            "model": store_dir("nvidia/parakeet-tdt-0.6b-v3"),
            "dtype": "float32",
        },
        "torch_label": "pytorch-f32",
        "cases": [
            {"name": "10s", "audio": f"{D}/speech_10s.wav", "warm": 3, "n": 10},
            {"name": "60s", "audio": f"{D}/speech_60s.wav", "warm": 2, "n": 7},
            {"name": "180s", "audio": f"{D}/speech_180s.wav", "warm": 1, "n": 5},
            {
                "name": "30s x1",
                "audio": f"{A}/clip_30s.wav",
                "concurrency": 1,
                "warm": 2,
                "n": 7,
            },
            {
                "name": "30s x4",
                "audio": f"{A}/clip_30s.wav",
                "concurrency": 4,
                "warm": 2,
                "n": 5,
            },
            {
                "name": "30s x8",
                "audio": f"{A}/clip_30s.wav",
                "concurrency": 8,
                "warm": 2,
                "n": 5,
            },
        ],
    }
    G["diarizer"] = {
        "family": "diar",
        "model": "nvidia/Nemotron-3-Diarization",
        "refs": ["torch"],
        "torch": {
            "kind": "diar",
            "model": store_dir("nvidia/Nemotron-3-Diarization"),
            "dtype": "float32",
        },
        "torch_label": "pytorch-f32",
        "cases": [
            {"name": "10s", "audio": f"{D}/speech_10s.wav", "warm": 5, "n": 20},
            {"name": "60s", "audio": f"{D}/speech_60s.wav", "warm": 3, "n": 10},
            {"name": "180s", "audio": f"{D}/speech_180s.wav", "warm": 2, "n": 7},
            {"name": "300s", "audio": f"{A}/meeting_300s.wav", "warm": 1, "n": 5},
            {"name": "600s", "audio": f"{A}/meeting_600s.wav", "warm": 1, "n": 3},
        ],
        # a 300 s WAV is a 12.8 MB base64 body, over the default 10 MiB limit
        "ours_args": ["--http-max-body-mb", "64"],
    }
    gl = json.load(open(f"{T}/gliner.json"))
    G["gliner25"] = {
        "family": "gliner",
        # two store entries share these weights; the bare id answers AmbiguousModelIdentifier
        "model": "fastino/" + os.path.basename(store_dir("fastino/gliner2.5-base-v1")),
        "refs": ["torch"],
        "torch": {
            "kind": "gliner",
            "model": store_dir("fastino/gliner2.5-base-v1"),
            "dtype": "float32",
        },
        "torch_label": "pytorch-f32",
        "cases": [
            {
                "name": "80 words, 4 labels",
                "texts": [gl["texts"]["w80"][0]],
                "labels": gl["labels"]["4"],
                "warm": 3,
                "n": 10,
            },
            {
                "name": "384 words, 32 labels",
                "texts": [gl["texts"]["w384"][0]],
                "labels": gl["labels"]["32"],
                "warm": 3,
                "n": 10,
            },
            {
                "name": "4,096 words, 4 labels",
                "texts": [gl["texts"]["w4096"][0]],
                "labels": gl["labels"]["4"],
                "warm": 2,
                "n": 5,
            },
            {
                "name": "8 x 384 words",
                "texts": gl["texts"]["w384"][:8],
                "labels": gl["labels"]["4"],
                "warm": 2,
                "n": 5,
            },
        ],
    }
    eg = json.load(open(f"{T}/eg2.json"))
    G["embeddinggemma2"] = {
        "family": "eg2",
        "model": "google/embeddinggemma-2",
        "refs": ["torch"],
        "prefix": eg["prefix"],
        "torch": {
            "kind": "eg2",
            "model": store_dir("google/embeddinggemma-2"),
            "dtype": "float32",
        },
        "torch_label": "pytorch-f32",
        "cases": [
            {"name": "16 tokens", "text": eg["texts"]["t16"][0], "warm": 3, "n": 10},
            {
                "name": "2,048 tokens",
                "text": eg["texts"]["t2048"][0],
                "warm": 3,
                "n": 10,
            },
            {
                "name": "8,192 tokens",
                "text": eg["texts"]["t8192"][0],
                "warm": 2,
                "n": 5,
            },
            {
                "name": "image 896",
                "image": f"{T}/media/img896_0.png",
                "warm": 3,
                "n": 10,
            },
            {
                "name": "image 5,600",
                "image": f"{T}/media/img5600_0.png",
                "warm": 2,
                "n": 5,
            },
        ],
    }
    for size, util in (("0.8B", "0.12"), ("4B", "0.18")):
        G[f"lightonocr3-{size}"] = {
            "family": "ocr",
            "model": f"lightonai/LightOnOCR-3-{size}",
            "refs": ["vllm"],
            "vllm_model": store_dir(f"lightonai/LightOnOCR-3-{size}"),
            "vllm_args": [
                "--max-model-len",
                "16384",
                "--gpu-memory-utilization",
                util,
                "--mm-processor-cache-gb",
                "0",
                "--limit-mm-per-prompt",
                '{"image":1,"video":0}',
                # vllm_flash_attn's PTX does not load on sm_121 with driver 580; FlashInfer for the
                # decoder is 2.5x faster than TRITON_ATTN here (5.0 against 12.8 s for the 1,024 page)
                "--mm-encoder-attn-backend",
                "TORCH_SDPA",
                "--attention-backend",
                "FLASHINFER",
            ]
            + os.environ.get("SWEEP_VLLM_EXTRA", "").split(),
            "cases": [
                {
                    "name": "page 1,024",
                    "image": f"{T}/ocr/p1024_0.png",
                    "max_tokens": 4096,
                    "warm": 1,
                    "n": 3,
                },
                {
                    "name": "dense 4,096 rows",
                    "image": f"{T}/ocr/dense4096_0.png",
                    "max_tokens": 8192,
                    # about 7,200 tokens: no warm-up for the 4B (six minutes a request in vLLM)
                    "warm": 1 if size == "0.8B" else 0,
                    "n": 2 if size == "0.8B" else 1,
                },
            ],
        }
    # Full-size pages (16,384 merged tokens): their 16,398-token prompt needs
    # a longer vLLM context than the group above.
    for size, util in (("0.8B", "0.18"), ("4B", "0.25")):
        base = G[f"lightonocr3-{size}"]
        args = list(base["vllm_args"])
        args[args.index("--max-model-len") + 1] = "24576"
        G[f"lightonocr3-{size}-full"] = {
            **base,
            "vllm_args": args,
            "cases": [
                {
                    "name": "page 8,160",
                    "image": f"{T}/ocr/p8160_0.png",
                    "max_tokens": 8192,
                    "warm": 1,
                    "n": 2,
                },
                {
                    "name": "page 16,384",
                    "image": f"{T}/ocr/p16384_0.png",
                    "max_tokens": 8192,
                    "warm": 1,
                    "n": 2,
                },
            ],
        }
        args[args.index("--gpu-memory-utilization") + 1] = util
    M = os.path.join(inp, "gemma")
    for tag, d, gguf, mm in (
        (
            "E2B",
            "gemma-4-E2B-it-qat-q4_0-gguf",
            "gemma-4-E2B_q4_0-it.gguf",
            "gemma-4-E2B-it-mmproj.gguf",
        ),
        (
            "E4B",
            "gemma-4-E4B-it-qat-q4_0-gguf",
            "gemma-4-E4B_q4_0-it.gguf",
            "gemma-4-E4B-it-mmproj.gguf",
        ),
        (
            "A4B",
            "gemma-4-26B-A4B-it-qat-q4_0-gguf",
            "default/gemma-4-26B_q4_0-it.gguf",
            "default/gemma-4-26B-it-mmproj.gguf",
        ),
    ):
        cases = []
        for media in ("image", "audio", "video"):
            if media == "audio" and tag == "A4B":
                continue  # the 26B checkpoint has no audio tower
            for kind, mt in (("first token", 1), ("whole", 64)):
                c = {
                    "name": f"{media}, {kind}",
                    "media": media,
                    "path": f"{M}/{media}."
                    + {"image": "png", "audio": "wav", "video": "mp4"}[media],
                    "max_tokens": mt,
                    "warm": 2,
                    "n": 5,
                }
                if media == "video":
                    c["skip_llama"] = True  # llama.cpp on the host has no video input
                cases.append(c)
        G[f"gemma4-{tag}"] = {
            "family": "gemma",
            "model": f"google/{d}",
            "refs": ["llama"],
            "gguf": os.path.join(STORE, "google", d, gguf),
            "mmproj": os.path.join(STORE, "google", d, mm),
            "cases": cases,
        }
    # bfloat16 as a second PyTorch arm where the checkpoint is float32: the bar is the fastest reference
    for k in ("parakeet", "diarizer", "gliner25", "embeddinggemma2"):
        G[k]["refs"].append("torch_bf16")
        G[k]["torch_bf16"] = dict(G[k]["torch"], dtype="bfloat16")
        G[k]["torch_bf16_label"] = "pytorch-bf16"
    for k, v in G.items():
        v["name"] = k
    return G


# ---------------------------------------------------------------- requests
_wav_cache = {}
_SALT = tuple(os.urandom(2))


def wav_bytes(path, i):
    """The WAV with its last two samples' low bytes set from i, so every request's bytes differ."""
    if path not in _wav_cache:
        _wav_cache[path] = open(path, "rb").read()
    b = bytearray(_wav_cache[path])
    b[-2], b[-4] = i % 256, (i // 256) % 256
    # and a per-process salt: the diarizer's result cache is on disk and outlives the server
    b[-6], b[-8] = _SALT
    return bytes(b)


_wavb = wav_bytes


def _b64(b):
    import base64

    return base64.b64encode(b).decode()


def ours_path(fam):
    return {
        "whisper": "/ai/v1/read",
        "parakeet": "/ai/v1/read",
        "diar": "/ai/v1/chunk",
        "gliner": "/ai/v1/extract",
        "eg2": "/ai/v1/embed",
        "ocr": "/ai/v1/read",
        "gemma": "/ai/v1/generate",
    }[fam]


PROMPT = {
    "image": "Describe this image in detail.",
    "audio": "Transcribe this audio.",
    "video": "Describe this video.",
}


def ours_body(g, c, i):
    fam, model = g["family"], g["model"]
    if fam in ("whisper", "parakeet"):
        return {
            "model": model,
            "audio": "data:audio/wav;base64," + _b64(_wavb(c["audio"], i)),
            # Parakeet answers UnsupportedAudioReadCapability to a forced language
            "audio_options": {"timestamps": False}
            | ({"language": "en"} if fam == "whisper" else {}),
        }
    if fam == "diar":
        return {
            "input": {
                "type": "media",
                "data": _b64(_wavb(c["audio"], i)),
                "mime_type": "audio/wav",
            },
            "outputs": {
                "boundary_model": "diarize",
                "targets": [{"name": "diarize", "kind": "diarize", "model": model}],
            },
        }
    if fam == "gliner":
        return {
            "model": model,
            "inputs": [{"content": t} for t in c["texts"]],
            "schema": {"entities": c["labels"]},
            "options": {
                "include_confidence": True,
                "include_spans": True,
                "offset_unit": "unicode_codepoints",
            },
        }
    if fam == "eg2":
        if "image" in c:
            return {
                "model": model,
                "input": [
                    {
                        "type": "media",
                        "mime_type": "image/png",
                        "data": _b64(open(c["image"], "rb").read()),
                    }
                ],
            }
        return {"model": model, "task_type": "RETRIEVAL_DOCUMENT", "input": [c["text"]]}
    if fam == "ocr":
        return {
            "model": model,
            "images": [
                {"url": "data:image/png;base64," + _b64(open(c["image"], "rb").read())}
            ],
            "max_tokens": c["max_tokens"],
        }
    if fam == "gemma":
        return {
            "model": model,
            "max_tokens": c["max_tokens"],
            "temperature": 0,
            "ignore_eos": True,
            "messages": [
                {
                    "role": "user",
                    "content": [
                        _media_part(c, i, "ours"),
                        {"type": "text", "text": PROMPT[c["media"]] + _nonce(i)},
                    ],
                }
            ],
        }
    raise ValueError(fam)


def _nonce(i):
    return (
        "" if i == 0 else f" ({i})"
    )  # defeats prompt caches; the same token count for i < 10 on both sides


def _media_part(c, i, kind):
    raw = open(c["path"], "rb").read() if c["media"] != "audio" else _wavb(c["path"], i)
    if c["media"] == "image":
        return {
            "type": "image_url",
            "image_url": {"url": "data:image/png;base64," + _b64(raw)},
        }
    if c["media"] == "audio":
        return {
            "type": "input_audio",
            "input_audio": {"data": _b64(raw), "format": "wav"},
        }
    return {"type": "media", "mime_type": "video/mp4", "data": _b64(raw)}


def chat_body(g, c, i, kind):
    if g["family"] == "ocr":
        return {
            "model": "ref",
            "max_tokens": c["max_tokens"],
            "temperature": 0,
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "image_url",
                            "image_url": {
                                "url": "data:image/png;base64,"
                                + _b64(open(c["image"], "rb").read())
                            },
                        }
                    ],
                }
            ],
        }
    body = {
        "model": "ref",
        "max_tokens": c["max_tokens"],
        "temperature": 0,
        "messages": [
            {
                "role": "user",
                "content": [
                    _media_part(c, i, kind),
                    {"type": "text", "text": PROMPT[c["media"]] + _nonce(i % 10)},
                ],
            }
        ],
    }
    if kind == "llama":
        body.update(
            {
                "ignore_eos": True,
                "cache_prompt": False,
                "chat_template_kwargs": {"enable_thinking": False},
            }
        )
    return body


def torch_case(g, c, quick):
    d = dict(c)
    if quick:
        d["warm"], d["n"] = 1, 2
    if g["family"] in ("parakeet", "whisper"):
        d["batch"] = c.get("concurrency", 1)
    if g["family"] == "eg2" and "text" in c:
        d["text"] = g["prefix"] + c["text"]
    return d


# ---------------------------------------------------------------- outputs
def ours_canon(fam, r):
    if fam in ("whisper", "parakeet", "ocr"):
        return {
            "text": " ".join((d.get("text") or "").strip() for d in r["data"]),
            "status": [d.get("status") for d in r["data"]],
        }
    if fam == "diar":
        segs = []
        for item in r.get("data", []):
            for o in item.get("outputs", []):
                for s in o.get("speaker_spans", []):
                    # "speaker": "SPEAKER_00" (older responses: "speaker_index": 0)
                    spk = s.get("speaker_index")
                    if spk is None and s.get("speaker"):
                        spk = int(str(s["speaker"]).rsplit("_", 1)[-1])
                    if spk is not None:
                        segs.append((spk, s["start_ns"] / 1e9, s["end_ns"] / 1e9))
        return {"segments": segs}
    if fam == "gliner":
        return {"entities": _gliner_ours(r)}
    if fam == "eg2":
        return {
            "embedding": r["data"][0]["embedding"],
            "tokens": (r.get("usage") or {}).get("prompt_tokens"),
        }
    if fam == "gemma":
        ch = r["choices"][0]["message"]
        return {
            "text": (ch.get("content") or "").strip(),
            "prompt_tokens": r.get("usage", {}).get("prompt_tokens"),
            "completion_tokens": r.get("usage", {}).get("completion_tokens"),
        }
    return r


def _gliner_ours(r):
    out = []
    for k, item in enumerate(r.get("data", [])):
        ents = item.get("entities") or item.get("result", {}).get("entities") or {}
        if isinstance(ents, dict):
            for label, vals in ents.items():
                for v in vals:
                    out.append(
                        (k, label, (v.get("text") if isinstance(v, dict) else v))
                    )
        else:
            for v in ents:
                out.append((k, v.get("label"), v.get("text")))
    return sorted(out)


def torch_canon(fam, o):
    if fam == "diar":
        segs = []
        for e in o["segments"]:
            segs.append(
                (
                    int(e.get("Speaker", e.get("speaker"))),
                    float(e.get("Start", e.get("start"))),
                    float(e.get("End", e.get("end"))),
                )
            )
        return {"segments": segs}
    if fam == "gliner":
        out = []
        for k, res in enumerate(o["results"]):
            ents = res.get("entities", res)
            for label, vals in ents.items():
                for v in vals:
                    out.append((k, label, v.get("text") if isinstance(v, dict) else v))
        return {"entities": sorted(out)}
    return o


def _words(t):
    return re.sub(r"[^\w\s']", " ", (t or "").lower()).split()


def _lev(a, b):
    prev = list(range(len(b) + 1))
    for i, x in enumerate(a, 1):
        cur = [i]
        for j, y in enumerate(b, 1):
            cur.append(min(prev[j] + 1, cur[j - 1] + 1, prev[j - 1] + (x != y)))
        prev = cur
    return prev[-1]


def word_agreement(a, b):
    wa, wb = _words(a), _words(b)
    if not wb:
        return 1.0 if not wa else 0.0
    return max(0.0, 1 - _lev(wa, wb) / len(wb))


def der(ours, ref, step=0.01):
    """Frame error of ours against ref (both [(speaker, start, end)]), best one-to-one mapping, no collar."""
    end = max([e for _, _, e in ours + ref] + [0])
    n = int(end / step) + 1

    def frames(segs):
        f = {}
        for s, a, b in segs:
            f.setdefault(s, set()).update(range(int(a / step), int(b / step)))
        return f

    fo, fr = frames(ours), frames(ref)
    ref_speech = sum(len(v) for v in fr.values())
    if not ref_speech:
        return 0.0
    so, sr = list(fo), list(fr)
    best = 0
    k = max(len(so), len(sr))
    so += [None] * (k - len(so))
    if k <= 7:
        for perm in itertools.permutations(so):
            best = max(
                best, sum(len(fr[r] & fo[o]) for r, o in zip(sr, perm) if o is not None)
            )
    else:  # greedy beyond seven labels
        used = set()
        for r in sorted(sr, key=lambda s: -len(fr[s])):
            o = max(
                (o for o in so if o is not None and o not in used),
                key=lambda o: len(fr[r] & fo[o]),
                default=None,
            )
            if o is not None:
                used.add(o)
                best += len(fr[r] & fo[o])
    # per frame max(reference speakers, our speakers) less the mapped matches: missed speech, false
    # alarm and confusion together, over reference speech (the NIST frame definition, no collar)
    count_r, count_o = {}, {}
    for v in fr.values():
        for f in v:
            count_r[f] = count_r.get(f, 0) + 1
    for v in fo.values():
        for f in v:
            count_o[f] = count_o.get(f, 0) + 1
    worst = sum(
        max(count_r.get(f, 0), count_o.get(f, 0)) for f in set(count_r) | set(count_o)
    )
    return (worst - best) / ref_speech


def cosine(a, b):
    num = sum(x * y for x, y in zip(a, b))
    return num / (
        math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in b)) or 1
    )


def agreement(fam, o, r):
    if not o or not r:
        return None
    if fam in ("whisper", "parakeet"):
        return f"words {100 * word_agreement(o['text'], r['text']):.1f}%"
    if fam == "ocr":
        return f"words {100 * word_agreement(o['text'], r['text']):.1f}%"
    if fam == "diar":
        return f"DER {100 * der(o['segments'], r['segments']):.2f}%"
    if fam == "gliner":
        a, b = [tuple(x) for x in o["entities"]], [tuple(x) for x in r["entities"]]
        inter = sum(min(a.count(x), b.count(x)) for x in set(a))
        f1 = 2 * inter / (len(a) + len(b)) if a or b else 1.0
        return f"entity F1 {f1:.3f} ({len(a)}/{len(b)})"
    if fam == "eg2":
        return f"cosine {cosine(o['embedding'], r['embedding']):.6f}"
    if fam == "gemma":
        same = o["text"] == r["text"]
        pre = len(os.path.commonprefix([o["text"], r["text"]]))
        return f"{'same text' if same else f'prefix {pre} chars'}; prompt {o.get('prompt_tokens')}/{r.get('prompt_tokens')}"
    return None


# ---------------------------------------------------------------- vLLM memory
def vllm_log_memory(log):
    out = {"vllm_lines": []}
    for line in log.splitlines():
        if re.search(r"GiB", line) and re.search(
            r"(weights|non.torch|activation|[Gg]raph|KV cache|Model loading)", line
        ):
            out["vllm_lines"].append(line[-300:])

    def grab(pat):
        m = re.findall(pat, log)
        return float(m[-1]) if m else None

    out["weights_gib"] = grab(r"Model loading took ([0-9.]+) ?GiB")
    # vLLM 0.35: "Actual usage is X GiB for consumed memory (weights + non-torch), Y GiB for peak
    # activation, and Z GiB for CUDAGraph memory."
    consumed = grab(r"Actual usage is ([0-9.]+) GiB for consumed memory")
    if consumed is not None and out["weights_gib"] is not None:
        out["non_torch_gib"] = round(consumed - out["weights_gib"], 3)
    else:
        out["non_torch_gib"] = grab(r"non.torch.memory takes ([0-9.]+) ?GiB")
    out["activation_gib"] = grab(r"([0-9.]+) GiB for peak activation") or grab(
        r"activation peak memory takes ([0-9.]+) ?GiB"
    )
    g = grab(r"(-?[0-9.]+) GiB for CUDAGraph memory")
    out["graph_gib"] = (
        max(0.0, g)
        if g is not None
        else grab(r"[Gg]raph capturing finished in [0-9.]+ secs?, took ([0-9.]+) ?GiB")
    )
    return out


def vllm_kv_mib(model_dir, tokens):
    """KV of the full-attention layers for `tokens` positions (bf16), from the checkpoint's config."""
    c = json.load(open(os.path.join(model_dir, "config.json")))
    t = c.get("text_config", c)
    full = (
        sum(1 for x in t.get("layer_types", []) if x == "full_attention")
        or t["num_hidden_layers"]
    )
    return (
        2
        * full
        * t["num_key_value_heads"]
        * t.get("head_dim", t["hidden_size"] // t["num_attention_heads"])
        * 2
        * tokens
        / 2**20
    )


# ---------------------------------------------------------------- scoring and tables
def score(g, rec):
    fam = g["family"]
    rec["rows"] = {}
    ours = rec["arms"].get("ours", {"cases": {}})["cases"]
    for c in g["cases"]:
        n = c["name"]
        o = ours.get(n, {})
        refs = {
            k: v["cases"].get(n, {})
            for k, v in rec["arms"].items()
            if k not in ("ours", "main")
        }
        timed = {k: v for k, v in refs.items() if "median_ms" in v}
        row = {"ours_ms": o.get("median_ms"), "ours_error": o.get("error"), "refs": {}}
        for k, v in refs.items():
            row["refs"][k] = {
                "ms": v.get("median_ms"),
                "error": v.get("error"),
                "agreement": agreement(fam, o.get("output"), v.get("output")),
            }
        if timed and o.get("median_ms"):
            fk = min(timed, key=lambda k: timed[k]["median_ms"])
            row["fastest"] = fk
            row["ratio"] = o["median_ms"] / timed[fk]["median_ms"]
        if "main" in rec["arms"]:
            row["main_ms"] = rec["arms"]["main"]["cases"].get(n, {}).get("median_ms")
        rec["rows"][n] = row
    if fam == "ocr" and "vllm" in rec["arms"]:
        m = rec["arms"]["vllm"]["memory"]
        used = 0
        for c in g["cases"]:
            out = rec["arms"]["vllm"]["cases"].get(c["name"], {}).get("output") or {}
            used = max(
                used,
                (out.get("prompt_tokens") or 0) + (out.get("completion_tokens") or 0),
            )
        parts = [
            m.get(k)
            for k in ("weights_gib", "non_torch_gib", "activation_gib", "graph_gib")
        ]
        if all(p is not None for p in parts):
            m["fair_mib"] = round(
                sum(parts) * 1024 + vllm_kv_mib(g["vllm_model"], used)
            )
            m["kv_tokens_used"] = used


def _ms(v):
    return "–" if v is None else (f"{v:,.0f}" if v >= 100 else f"{v:.1f}")


def table(g, rec):
    arms = [k for k in rec["arms"] if k not in ("ours", "main")]
    cols = (
        ["Case", "Ours ms"]
        + [f"{a} ms" for a in arms]
        + (["main ms"] if "main" in rec["arms"] else [])
    )
    head = "| " + " | ".join(cols + ["Ours / fastest", "Agreement"]) + " |"
    lines = [
        f"### {rec['group']} ({rec['time']})",
        "",
        head,
        "|" + "---|" * (head.count("|") - 1),
    ]
    for c in g["cases"]:
        r = rec["rows"][c["name"]]
        cells = [c["name"], _ms(r["ours_ms"]) if r["ours_ms"] else "error"]
        for a in arms:
            x = r["refs"].get(a, {})
            cells.append(
                _ms(x.get("ms"))
                if x.get("ms")
                else ("error" if x.get("error") else "–")
            )
        if "main" in rec["arms"]:
            cells.append(_ms(r.get("main_ms")))
        cells.append(f"{r['ratio']:.2f}" if r.get("ratio") else "–")
        cells.append(
            "; ".join(
                f"{a}: {x['agreement']}"
                for a, x in r["refs"].items()
                if x.get("agreement")
            )
            or "–"
        )
        lines.append("| " + " | ".join(cells) + " |")
    lines.append("")
    for k, v in rec["arms"].items():
        m = v["memory"]
        extra = (
            f", fair {m['fair_mib']} MiB (KV for {m.get('kv_tokens_used')} tokens)"
            if m.get("fair_mib")
            else ""
        )
        lines.append(
            f"- {k}: peak device {m.get('peak_device_mib')} MiB, peak RSS {m.get('peak_rss_mib')} MiB{extra}; GPU util {v['util']}%"
        )
    for n, r in rec["rows"].items():
        for a, x in r["refs"].items():
            if x.get("error"):
                lines.append(f"- {n}, {a} error: {x['error'][:200]}")
        if r.get("ours_error"):
            lines.append(f"- {n}, ours error: {r['ours_error'][:200]}")
        p = r.get("profile")
        if p and p.get("top"):
            lines.append(
                f"- profile {n}: kernels {p.get('gpu_ms_per_request')} ms a request over {p.get('launches_per_request')} launches (wall under nsys {p.get('wall_ms_profiled')}): "
                + "; ".join(
                    f"{k['pct']:.1f}% {k['kernel'][:70]} x{k['calls']}"
                    for k in p["top"][:6]
                )
            )
        elif p:
            lines.append(f"- profile {n}: {p.get('error')}")
    return "\n".join(lines) + "\n"
