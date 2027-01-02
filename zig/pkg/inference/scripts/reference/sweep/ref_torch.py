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

"""PyTorch reference rows for sweep.py (CUDA, or MPS with "device": "mps"), in process.

    python -I ref_torch.py <spec.json> <out.json>

spec: {"kind": whisper|parakeet|diar|gliner|eg2, "model": dir, "dtype": "float16",
       "device": "cuda", "cases": [{"name", "warm", "n", ...case fields}]}

Case fields by kind:
  whisper   audio (16 kHz mono WAV), batch (up to 30 s: the same recording
            N times, one batch, as N concurrent requests)
  parakeet  audio, batch (the same recording N times, one padded batch)
  diar      audio
  gliner    texts (list), labels; more than one text runs batch_extract_entities
  eg2       text (string, the task prefix included) or image (path)

Each timed call covers host preprocessing, the forward, the CUDA
synchronization and read-back, and post-processing, as a server must. Audio
is perturbed per call (one sample's lowest bit) only to match what sweep.py
sends ours; it does not change the output. Prints one `REF <name> median_ms=`
line a case, then REF_DONE; out.json holds samples, outputs and
torch.cuda.max_memory_reserved per case. Run with -I: GLINER2_PATH names the
gliner2 package directory because -I ignores PYTHONPATH.
"""

import json, os, statistics, sys, time, wave

import numpy as np
import torch

# torch 2.16 removed torch.jit.script, which older transformers' DeBERTa-v2
# applies as a decorator; the eager function is the same arithmetic.
if not hasattr(torch.jit, "script"):
    torch.jit.script = lambda fn=None, *args, **kwargs: fn

spec = json.load(open(sys.argv[1]))
out_path = sys.argv[2]
dev = torch.device(spec.get("device", "cuda"))
dtype = getattr(torch, spec.get("dtype", "float32"))
kind = spec["kind"]
model_dir = spec["model"]


def sync():
    if dev.type == "cuda":
        torch.cuda.synchronize()
    elif dev.type == "mps":
        torch.mps.synchronize()


def wav(path):
    with wave.open(path) as w:
        assert (
            w.getframerate() == 16000
            and w.getnchannels() == 1
            and w.getsampwidth() == 2
        ), path
        return np.frombuffer(w.readframes(w.getnframes()), dtype="<i2").copy()


def pcm(raw, i):
    x = raw.copy()
    x[-1] ^= i & 1
    return x.astype(np.float32) / 32768.0


res = {
    "kind": kind,
    "torch": torch.__version__,
    "dtype": spec.get("dtype"),
    "cases": {},
}
import transformers

res["transformers"] = transformers.__version__
t0 = time.perf_counter()

with torch.inference_mode():
    if kind == "whisper":
        from transformers import AutoProcessor, WhisperForConditionalGeneration

        proc = AutoProcessor.from_pretrained(model_dir, local_files_only=True)
        m = (
            WhisperForConditionalGeneration.from_pretrained(
                model_dir,
                local_files_only=True,
                dtype=dtype,
                attn_implementation="sdpa",
            )
            .eval()
            .to(dev)
        )

        def make(case):
            raw = wav(case["audio"])
            long = len(raw) > 30 * 16000
            b = case.get("batch", 1)
            assert b == 1 or not long, "batched whisper cases are up to 30 s"

            def run(i):
                a = pcm(raw, i) if b == 1 else [pcm(raw, i + k) for k in range(b)]
                if long:
                    x = proc(
                        a,
                        sampling_rate=16000,
                        return_tensors="pt",
                        truncation=False,
                        padding="longest",
                        return_attention_mask=True,
                    )
                else:
                    x = proc(a, sampling_rate=16000, return_tensors="pt")
                x = {
                    k: (v.to(dev, dtype=dtype) if v.is_floating_point() else v.to(dev))
                    for k, v in x.items()
                }
                ids = m.generate(
                    **x,
                    language="en",
                    task="transcribe",
                    num_beams=1,
                    do_sample=False,
                    return_timestamps=long,
                    condition_on_prev_tokens=False,
                )
                seq = ids.sequences if hasattr(ids, "sequences") else ids
                texts = [
                    t.strip() for t in proc.batch_decode(seq, skip_special_tokens=True)
                ]
                out = {"text": texts[0]}
                if b > 1:
                    out["texts"] = texts
                return out

            return run
    elif kind == "parakeet":
        from transformers import AutoProcessor, ParakeetForTDT

        proc = AutoProcessor.from_pretrained(model_dir, local_files_only=True)
        m = (
            ParakeetForTDT.from_pretrained(
                model_dir, local_files_only=True, dtype=dtype
            )
            .eval()
            .to(dev)
        )

        def make(case):
            raw = wav(case["audio"])
            b = case.get("batch", 1)

            def run(i):
                x = proc(
                    [pcm(raw, i + k) for k in range(b)],
                    sampling_rate=16000,
                    return_tensors="pt",
                )
                x = {
                    k: (v.to(dev, dtype=dtype) if v.is_floating_point() else v.to(dev))
                    for k, v in x.items()
                }
                ids = m.generate(**x)
                seq = ids.sequences if hasattr(ids, "sequences") else ids
                return {
                    "text": proc.batch_decode(seq, skip_special_tokens=True)[0].strip()
                }

            return run
    elif kind == "diar":
        from transformers import AutoModelForAudioFrameClassification, AutoProcessor

        proc = AutoProcessor.from_pretrained(model_dir, local_files_only=True)
        m = (
            AutoModelForAudioFrameClassification.from_pretrained(
                model_dir, local_files_only=True, dtype=dtype
            )
            .eval()
            .to(dev)
        )

        def make(case):
            raw = wav(case["audio"])

            def run(i):
                x = proc(pcm(raw, i), sampling_rate=16000)
                x = {
                    k: (v.to(dev, dtype=dtype) if v.is_floating_point() else v.to(dev))
                    for k, v in x.items()
                }
                logits = m(**x).logits.float().cpu()
                segs = proc.extract_speaker_dict(
                    logits, x["attention_mask"].cpu() if "attention_mask" in x else None
                )[0]
                return {"segments": segs}

            return run
    elif kind == "gliner":
        sys.path.insert(0, os.environ["GLINER2_PATH"])
        from gliner2 import AutoExtractor

        m = (
            AutoExtractor.from_pretrained(model_dir, local_files_only=True)
            .eval()
            .to(dev)
        )
        if dtype != torch.float32:
            m = m.to(dtype)

        def make(case):
            texts, labels = case["texts"], case["labels"]

            def run(i):
                if len(texts) == 1:
                    r = [
                        m.extract_entities(
                            texts[0],
                            labels,
                            threshold=0.5,
                            include_confidence=True,
                            include_spans=True,
                        )
                    ]
                else:
                    r = m.batch_extract_entities(
                        texts,
                        labels,
                        batch_size=len(texts),
                        threshold=0.5,
                        include_confidence=True,
                        include_spans=True,
                    )
                sync()
                return {"results": r}

            return run
    elif kind == "eg2":
        from PIL import Image
        from transformers import AutoModel, AutoProcessor

        proc = AutoProcessor.from_pretrained(model_dir, local_files_only=True)
        m = (
            AutoModel.from_pretrained(model_dir, dtype=dtype, local_files_only=True)
            .eval()
            .to(dev)
        )

        def make(case):
            if "image" in case:
                raw = open(case["image"], "rb").read()
                import io

                enc = lambda: proc(
                    images=[[Image.open(io.BytesIO(raw)).convert("RGB")]],
                    text=["<|image|>"],
                    return_tensors="pt",
                )
            else:
                text = case["text"]
                enc = lambda: proc(text=[text], return_tensors="pt")

            def run(i):
                x = enc()
                ntok = int(x["input_ids"].shape[1])
                x = {
                    k: (v.to(dev, dtype=dtype) if v.is_floating_point() else v.to(dev))
                    for k, v in x.items()
                    if hasattr(v, "to")
                }
                h = m(**x).last_hidden_state.float()
                mask = x["attention_mask"].unsqueeze(-1).float()
                v = torch.nn.functional.normalize(
                    (h * mask).sum(1) / mask.sum(1), dim=-1
                )
                return {"embedding": v[0].cpu().tolist(), "tokens": ntok}

            return run
    else:
        raise SystemExit(f"unknown kind {kind}")

    res["load_s"] = time.perf_counter() - t0
    for case in spec["cases"]:
        name = case["name"]
        try:
            fn = make(case)
            if dev.type == "cuda":
                torch.cuda.reset_peak_memory_stats()
            ts, first = [], None
            for i in range(case.get("warm", 2) + case.get("n", 5)):
                sync()
                t = time.perf_counter()
                o = fn(i)
                sync()
                ms = (time.perf_counter() - t) * 1e3
                if i >= case.get("warm", 2):
                    ts.append(ms)
                    first = o if first is None else first
            row = {
                "median_ms": statistics.median(ts),
                "runs_ms": [round(x, 2) for x in ts],
                "output": first,
            }
            if dev.type == "cuda":
                row["torch_reserved_mib"] = round(
                    torch.cuda.max_memory_reserved() / 2**20
                )
                row["torch_allocated_mib"] = round(
                    torch.cuda.max_memory_allocated() / 2**20
                )
            elif dev.type == "mps":
                # MPS keeps no peak; the driver's allocation after the case.
                row["torch_reserved_mib"] = round(
                    torch.mps.driver_allocated_memory() / 2**20
                )
                row["torch_allocated_mib"] = round(
                    torch.mps.current_allocated_memory() / 2**20
                )
        except (
            Exception
        ) as e:  # report and continue: a reference failure at depth is a result
            row = {"error": repr(e)[:800]}
            if dev.type == "cuda":
                torch.cuda.empty_cache()
        res["cases"][name] = row
        json.dump(res, open(out_path, "w"))
        print(
            f"REF {name} "
            + (
                f"median_ms={row['median_ms']:.2f}"
                if "median_ms" in row
                else "error=" + row["error"][:300]
            ),
            flush=True,
        )
print("REF_DONE", flush=True)
