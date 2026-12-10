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

"""Compare batch-one Parakeet transcription on the same checkpoint and corpus."""

import argparse
import io
import json
from pathlib import Path
import statistics
import subprocess
import time


def samples(parquet, directory, join_seconds=None):
    import numpy as np
    import pyarrow.parquet as pq
    import soundfile as sf

    directory.mkdir(parents=True, exist_ok=True)
    rows = pq.read_table(parquet, columns=["id", "audio", "text"]).to_pylist()

    def write(identifier, reference, audio):
        path = directory / f"{identifier}.wav"
        sf.write(path, audio, 16000, subtype="PCM_16")
        return path, reference, len(audio) / 16000

    target = 0 if join_seconds is None else int(join_seconds * 16000)
    gap = np.zeros(4000, dtype=np.float32)
    segments = []
    text = []
    samples_in_group = 0
    first = ""
    for row in rows:
        audio, rate = sf.read(io.BytesIO(row["audio"]["bytes"]), dtype="float32")
        if rate != 16000 or audio.ndim != 1:
            raise ValueError("Expected mono audio at 16 kHz")
        if not target:
            yield write(row["id"], row["text"], audio)
            continue
        if segments and samples_in_group + len(gap) + len(audio) > target:
            yield write(
                f"joined-{join_seconds}s-{first}",
                " ".join(text),
                np.concatenate(segments),
            )
            segments.clear()
            text.clear()
            samples_in_group = 0
        if segments:
            segments.append(gap)
            samples_in_group += len(gap)
        else:
            first = row["id"]
        segments.append(audio)
        text.append(row["text"])
        samples_in_group += len(audio)
    if segments:
        yield write(
            f"joined-{join_seconds}s-{first}", " ".join(text), np.concatenate(segments)
        )


def pytorch(model_dir, backend, dtype, paths, compile_generate):
    import soundfile as sf
    import torch
    from transformers import AutoModelForCTC, AutoModelForTDT, AutoProcessor

    device = "mps" if backend == "metal" else backend
    accelerator = getattr(torch, device)
    if not accelerator.is_available():
        raise RuntimeError(f"PyTorch {device} is unavailable")
    processor = AutoProcessor.from_pretrained(model_dir, local_files_only=True)
    model_type = json.loads((model_dir / "config.json").read_text())["model_type"]
    constructor = {"parakeet_ctc": AutoModelForCTC, "parakeet_tdt": AutoModelForTDT}[
        model_type
    ]
    precision = {"f32": torch.float32, "f16": torch.float16}[dtype]
    model = (
        constructor.from_pretrained(model_dir, dtype=precision, local_files_only=True)
        .eval()
        .to(device)
    )
    generate = (
        torch.compile(model.generate, fullgraph=True, mode="reduce-overhead")
        if compile_generate
        else model.generate
    )
    audio = [path.read_bytes() for path in paths]
    results = []
    with torch.inference_mode():
        # Warm the model and let the optional static-shape graph compile and capture.
        for index in [0, 0, *range(len(paths))]:
            accelerator.synchronize()
            start = time.perf_counter()
            pcm, rate = sf.read(io.BytesIO(audio[index]), dtype="float32")
            inputs = processor(
                pcm,
                sampling_rate=rate,
                **(
                    {"padding": "max_length", "max_length": 30 * rate}
                    if compile_generate
                    else {}
                ),
            ).to(device, dtype=precision)
            output = generate(**inputs, return_dict_in_generate=True)
            text = processor.batch_decode(output.sequences, skip_special_tokens=True)[0]
            accelerator.synchronize()
            results.append(
                {
                    "audio": paths[index].name,
                    "text": text,
                    "ms": (time.perf_counter() - start) * 1000,
                }
            )
    return results[2:]


def antfly(cli, model_dir, backend, dtype, paths, join_seconds=None):
    result = subprocess.run(
        [
            cli,
            "transcribe",
            model_dir,
            "--backend",
            backend,
            "--precision",
            dtype,
            *(
                ["--max-chunk-seconds", str(join_seconds)]
                if (join_seconds or 0) > 60
                else []
            ),
            paths[0],
            *paths,
        ],
        text=True,
        capture_output=True,
    )
    if result.returncode:
        raise RuntimeError(
            f"Antfly exited with status {result.returncode}\n{result.stderr}"
        )
    rows = [
        json.loads(line) for line in result.stderr.splitlines() if line.startswith("{")
    ]
    if len(rows) != len(paths) + 1:
        raise ValueError(
            f"Expected {len(paths) + 1} Antfly transcripts, got {len(rows)}"
        )
    return [
        {
            "audio": Path(row["audio"]).name,
            "text": row["text"],
            "ms": row["timing_ms"]["transcription"],
        }
        for row in rows[1:]
    ]


def word_errors(reference, actual):
    row = list(range(len(actual) + 1))
    for word in reference:
        next_row = [row[0] + 1]
        for j, candidate in enumerate(actual):
            next_row.append(
                min(row[j + 1] + 1, next_row[j] + 1, row[j] + (word != candidate))
            )
        row = next_row
    return row[-1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", type=Path, required=True)
    parser.add_argument("--parquet", type=Path, required=True)
    parser.add_argument("--audio-dir", type=Path, required=True)
    parser.add_argument("--backend", choices=("metal", "cuda"), required=True)
    parser.add_argument("--engine", choices=("antfly", "torch"), required=True)
    parser.add_argument("--precision", choices=("f32", "f16"), default="f32")
    parser.add_argument("--cli", type=Path)
    parser.add_argument(
        "--compile",
        action="store_true",
        help="Use PyTorch full-graph static 30-second inputs",
    )
    parser.add_argument("--limit", type=int)
    parser.add_argument(
        "--join-seconds",
        type=int,
        help="Cap joins at this duration, with 250 ms gaps between utterances",
    )
    args = parser.parse_args()
    if args.engine == "antfly" and (args.cli is None or args.compile):
        parser.error("Antfly requires --cli and does not use --compile")
    if args.join_seconds is not None and not 1 <= args.join_seconds <= 80:
        parser.error("--join-seconds must be between 1 and 80")
    if args.compile and (args.join_seconds or 0) > 30:
        parser.error("--compile uses a fixed 30-second input")
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be positive")

    from transformers.models.whisper.english_normalizer import BasicTextNormalizer

    corpus = list(samples(args.parquet, args.audio_dir, args.join_seconds))[
        : args.limit
    ]
    paths = [path for path, _, _ in corpus]
    if args.engine == "torch":
        rows = pytorch(args.model, args.backend, args.precision, paths, args.compile)
    else:
        rows = antfly(
            args.cli, args.model, args.backend, args.precision, paths, args.join_seconds
        )
    normalize = BasicTextNormalizer()
    edits = words = 0
    for (path, reference, seconds), row in zip(corpus, rows, strict=True):
        if path.name != row["audio"]:
            raise ValueError(f"Input order changed at {path}")
        gold = normalize(reference).split()
        edits += word_errors(gold, normalize(row["text"]).split())
        words += len(gold)
        print(json.dumps({**row, "audio_seconds": seconds}))
    total_ms = sum(row["ms"] for row in rows)
    print(
        json.dumps(
            {
                "engine": args.engine,
                "backend": args.backend,
                "precision": args.precision,
                "compiled": args.compile,
                "clips": len(rows),
                "total_ms": total_ms,
                "median_ms": statistics.median(row["ms"] for row in rows),
                "rtf": total_ms / (1000 * sum(seconds for _, _, seconds in corpus)),
                "wer": edits / words,
            }
        )
    )


if __name__ == "__main__":
    main()
