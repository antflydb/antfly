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

"""Compare a pinned local reader on the same composited PDF crops. Requires Pillow and pdftoppm."""

import argparse
import hashlib
import json
import math
import subprocess
import tempfile
import time
from pathlib import Path

from PIL import Image, ImageOps


def crop_page(pdf, page, bbox, folder):
    if not (
        page >= 1
        and len(bbox) == 4
        and 0 <= bbox[0] < bbox[2] <= 1
        and 0 <= bbox[1] < bbox[3] <= 1
    ):
        raise ValueError("invalid display-space page or crop")
    prefix = folder / "page"
    subprocess.run(
        [
            "pdftoppm",
            "-f",
            str(page),
            "-l",
            str(page),
            "-singlefile",
            "-cropbox",
            "-scale-to",
            "2400",
            "-png",
            str(pdf),
            str(prefix),
        ],
        check=True,
        timeout=90,
    )
    with Image.open(prefix.with_suffix(".png")) as image:
        w, h = image.size
        return image.crop(
            (
                math.floor(bbox[0] * w),
                math.floor(bbox[1] * h),
                math.ceil(bbox[2] * w),
                math.ceil(bbox[3] * h),
            )
        ).convert("RGB")


def normalize(image, angle):
    # Preserve edge pixels; white padding is outside the source display.
    result = image.rotate(
        angle, resample=Image.Resampling.BICUBIC, expand=True, fillcolor="white"
    )
    return ImageOps.expand(result, border=12, fill="white")


def score(expected, actual):
    expected, actual = " ".join(expected.split()), " ".join(actual.split())
    prev = list(range(len(actual) + 1))
    for i, a in enumerate(expected, 1):
        row = [i]
        for j, b in enumerate(actual, 1):
            row.append(min(prev[j] + 1, row[-1] + 1, prev[j - 1] + (a != b)))
        prev = row
    return {
        "exact": expected == actual,
        "edit_distance": prev[-1],
        "expected_chars": len(expected),
        "false_positive": not expected and bool(actual),
    }


def run(args):
    cases = json.loads(args.manifest.read_text())
    output = []
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        for i, case in enumerate(cases):
            pdf = args.manifest.parent / case["pdf"]
            with pdf.open("rb") as fp:
                digest = hashlib.sha256()
                for block in iter(lambda: fp.read(1 << 20), b""):
                    digest.update(block)
                if digest.hexdigest() != case["sha256"]:
                    raise ValueError("source digest mismatch")
            image = crop_page(pdf, case["page"], case["bbox"], folder)
            variants = [("baseline", 0), ("oriented", case["angle"])]
            if i % 2:
                variants.reverse()
            for name, angle in variants:
                if not math.isfinite(angle) or abs(angle) > 180:
                    raise ValueError("invalid orientation")
                start = time.monotonic()
                path = folder / "crop.png"
                normalize(image, angle).save(path)
                result = subprocess.run(
                    [
                        args.antfly,
                        "inference",
                        "read",
                        args.model,
                        str(path),
                        "--backend",
                        "native",
                    ],
                    capture_output=True,
                    timeout=180,
                    check=True,
                )
                actual = json.loads(result.stdout)["text"]
                output.append(
                    {
                        "case": case["id"],
                        "variant": name,
                        "angle": angle,
                        "ms": round(1000 * (time.monotonic() - start)),
                        "calls": 1,
                        **score(case["expected"], actual),
                    }
                )
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--antfly", required=True)
    parser.add_argument("--model", required=True)
    print(json.dumps(run(parser.parse_args()), indent=2))
