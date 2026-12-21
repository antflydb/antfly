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

"""Run a synthetic LightOnOCR reader smoke test. Requires Pillow and DejaVu Sans."""

import argparse
import json
import subprocess
import tempfile
from pathlib import Path

from PIL import Image, ImageChops, ImageDraw, ImageFont


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--antfly", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--backend", default="cuda")
    parser.add_argument("--font", default="DejaVuSans-Bold.ttf")
    args = parser.parse_args()
    page = Image.new("RGB", (1200, 1600), "white")
    draw = ImageDraw.Draw(page)
    font = ImageFont.truetype(args.font, 40)
    lines = ["24 HOUR", "VIDEO SURVEILLANCE", "3RD FLOOR"]
    for i, text in enumerate(lines):
        draw.text((350, 600 + i * 65), text, fill="black", font=font)
    x, y, u, v = ImageChops.difference(
        page, Image.new("RGB", page.size, "white")
    ).getbbox()
    # Mirrors the padding for this page. Does not benchmark PDF routing.
    crop = page.crop((x - 50, y - 50, u + 50, v + 50))
    with tempfile.TemporaryDirectory() as work:
        for name, image in (("full", page), ("region", crop)):
            path = Path(work) / f"{name}.png"
            image.save(path)
            for prompt in ("", "grounding"):
                report = path.with_suffix(f".{prompt or 'plain'}.json")
                subprocess.run(
                    [
                        args.antfly,
                        "inference",
                        "read",
                        args.model,
                        str(path),
                        "--backend",
                        args.backend,
                        "--max-tokens",
                        "256",
                        "--warmup-iters",
                        "1",
                        "--measure-iters",
                        "3",
                        "--json-timing",
                        str(report),
                    ]
                    + (["--prompt", prompt] if prompt else []),
                    check=True,
                    stdout=subprocess.DEVNULL,
                    timeout=300,
                )
                row = json.loads(report.read_text())
                print(
                    json.dumps(
                        {
                            "frame": name,
                            "size": image.size,
                            "reference": " ".join(lines),
                            **{
                                key: row[key]
                                for key in (
                                    "backend",
                                    "model",
                                    "prompt",
                                    "avg_ms",
                                    "last_text",
                                    "iterations_consistent",
                                )
                            },
                        }
                    )
                )


if __name__ == "__main__":
    main()
