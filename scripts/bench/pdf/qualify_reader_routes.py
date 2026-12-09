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

"""Compare native, full-page and region-only reading on the same labeled pixels."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import tempfile
import time
from pathlib import Path


def scores(text, labels):
    flat = " ".join(text.split())

    def occurrences(term):
        # Reject fragments of a word or amount, including 391.62 in 1,391.62
        # or 391.62.50. Sentence punctuation can still follow a label.
        pattern = r"(?<!\w)(?<!\d[.,])" + re.escape(term) + r"(?!\w|[.,]\d)"
        return len(re.findall(pattern, flat))

    counts = [occurrences(term) for term in labels["body"]]
    return {
        "labels_found": sum(count > 0 for count in counts),
        "body_labels": len(labels["body"]),
        "exact_numbers": sum(occurrences(token) > 0 for token in labels["numbers"]),
        "number_labels": len(labels["numbers"]),
        "duplicate_labels": sum(max(0, count - 1) for count in counts),
    }


def read(binary, model, path, cap, backend):
    started = time.monotonic()
    try:
        proc = subprocess.run(
            [
                binary,
                "inference",
                "read",
                model,
                path,
                "--backend",
                backend,
                "--max-tokens",
                str(cap),
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=180,
            env=dict(os.environ, ANTFLY_BENCH_LIGHTONOCR3="1"),
        )
    except subprocess.TimeoutExpired:
        return None, time.monotonic() - started, None, "deadline"
    elapsed = time.monotonic() - started
    # Only decoder frames have this counter. It excludes vision, load and host work.
    gpu = (
        [
            nanos
            for frames, nanos in re.findall(
                r"runtime_frames=(\d+) frame_gpu_ns=(\d+)", proc.stderr
            )
            if int(frames)
        ]
        if backend == "metal"
        else []
    )
    failure = None
    if proc.returncode:
        names = re.findall(r"\berror\.(\w+)", proc.stderr)
        failure = names[-1] if names else f"exit_{proc.returncode}"
    return (
        None if failure else json.loads(proc.stdout)["text"],
        elapsed,
        sum(map(int, gpu)) / 1e9 if gpu else None,
        failure,
    )


def trial(args):
    from PIL import Image

    rows = []
    args.output.mkdir(exist_ok=True, parents=True)
    for page in json.loads(args.manifest.read_text())["pages"]:
        root = args.manifest.parent
        path = root / page["image"]
        if hashlib.sha256(path.read_bytes()).hexdigest() != page["sha256"]:
            raise ValueError("unexpected raster digest for " + page["id"])
        native = (root / page["native_text"]).read_text()
        results = {
            "native": dict(
                scores(native, page), calls=0, wall_seconds=0, decoder_gpu_seconds=0
            )
        }
        with (
            Image.open(path) as image,
            tempfile.TemporaryDirectory(dir=args.output) as tmp,
        ):
            for name, boxes in (("full", [None]), ("regions", page["regions"])):
                texts, durations, frames, failures = [], [], [], []
                for box in boxes:
                    if box is not None and not (
                        0 <= box[0] < box[2] <= image.width
                        and 0 <= box[1] < box[3] <= image.height
                    ):
                        raise ValueError("invalid region on " + page["id"])
                    pixels = image if box is None else image.crop(tuple(box))
                    resized = pixels.resize(
                        tuple(max(1, round(n * args.scale)) for n in pixels.size),
                        Image.Resampling.LANCZOS,
                    )
                    image_path = Path(tmp) / "input.png"
                    resized.save(image_path)
                    text, seconds, gpu, failure = read(
                        args.binary, args.model, image_path, args.cap, args.backend
                    )
                    if failure:
                        failures.append(failure)
                    else:
                        texts.append(text)
                    durations.append(seconds)
                    frames.append(gpu)
                results[name] = dict(
                    {} if failures else scores("\n".join(texts), page),
                    calls=len(durations),
                    failures=failures,
                    wall_seconds=sum(durations),
                    decoder_gpu_seconds=(
                        sum(frames) if all(v is not None for v in frames) else None
                    ),
                )
                if name == "regions":
                    results["native_plus_regions"] = {
                        **results[name],
                        **(
                            {}
                            if failures
                            else scores("\n".join([native, *texts]), page)
                        ),
                    }
        route = page.get("observed_auto_route")
        if route is not None:
            if route not in ("native", "full"):
                raise ValueError("unknown automatic route")
            results["auto"] = {"route": route, **results[route]}
        rows.append({"id": page["id"], "sha256": page["sha256"], "arms": results})
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("manifest", "output", "binary", "model"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("--backend", choices=("metal", "cuda", "native"), required=True)
    parser.add_argument("--cap", type=int, default=256)
    parser.add_argument("--scale", type=float, default=0.60)
    args = parser.parse_args()
    if not 0 < args.scale <= 1 or not 0 < args.cap:
        parser.error("expected a positive cap and scale in (0, 1]")
    print(json.dumps(trial(args), indent=2))
