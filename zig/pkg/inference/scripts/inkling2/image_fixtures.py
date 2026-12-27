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

"""Deterministic Inkling 2 image fixtures and per-repetition variants.

    image_fixtures.py <out dir>

Writes a scene with a house, a tree, the sun and a numbered sign at
640x480, 1000x750 (not a multiple of 40), 1280x960, 2048x1536, 4096x4096
(our largest) and 320x240, then for every PNG in the directory copies
`<name>-rep{w,0,...,4}.png` with one changed top-left pixel, so no engine
can reuse a cached encoder output or prefix between repetitions (the token
count is unchanged). Run with `uv run --with pillow`.
"""

import math, os, sys
from PIL import Image, ImageDraw, ImageFont

out = sys.argv[1]


def font(size):
    for path in [
        "/System/Library/Fonts/Supplemental/Arial Bold.ttf",
        "/System/Library/Fonts/Helvetica.ttc",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    ]:
        try:
            return ImageFont.truetype(path, size)
        except OSError:
            pass
    return ImageFont.load_default(size)


def scene(w, h, number, sky=(120, 170, 235)):
    img = Image.new("RGB", (w, h), sky)
    d = ImageDraw.Draw(img)
    # ground with a gradient
    for y in range(h * 3 // 5, h):
        t = (y - h * 3 // 5) / max(1, h - h * 3 // 5)
        d.line(
            [(0, y), (w, y)],
            fill=(int(60 + 40 * t), int(150 - 50 * t), int(60 + 10 * t)),
        )
    s = min(w, h)
    # sun
    d.ellipse([w - s // 4, s // 20, w - s // 20, s // 4], fill=(250, 210, 40))
    # red house
    hx, hy = w // 8, h * 3 // 5
    d.rectangle([hx, hy - s // 4, hx + s // 3, hy], fill=(200, 40, 40))
    d.polygon(
        [
            (hx - s // 30, hy - s // 4),
            (hx + s // 6, hy - s * 2 // 5),
            (hx + s // 3 + s // 30, hy - s // 4),
        ],
        fill=(90, 50, 30),
    )
    d.rectangle([hx + s // 8, hy - s // 9, hx + s // 5, hy], fill=(70, 40, 20))
    # tree
    tx = w * 3 // 5
    d.rectangle([tx, hy - s // 6, tx + s // 25, hy + s // 30], fill=(100, 60, 20))
    d.ellipse([tx - s // 10, hy - s // 3, tx + s // 7, hy - s // 8], fill=(30, 120, 40))
    # number sign
    f = font(max(12, s // 6))
    d.rectangle(
        [w // 2 - s // 8, h // 12, w // 2 + s // 8, h // 12 + s // 5],
        fill=(255, 255, 255),
        outline=(0, 0, 0),
        width=max(1, s // 150),
    )
    d.text(
        (w // 2, h // 12 + s // 10), str(number), fill=(0, 0, 0), font=f, anchor="mm"
    )
    return img


for name, (w, h, n) in {
    "scene-640x480": (640, 480, 42),
    "scene-1000x750": (1000, 750, 17),
    "scene-1280x960": (1280, 960, 73),
    "scene-2048x1536": (2048, 1536, 58),
    "scene-4096x4096": (4096, 4096, 36),
    "scene-320x240": (320, 240, 9),
}.items():
    scene(w, h, n).save(f"{out}/{name}.png")

for name in sorted(os.listdir(out)):
    if not name.endswith(".png") or "-rep" in name:
        continue
    img = Image.open(os.path.join(out, name))
    img.load()
    for i, tag in enumerate(["w", "0", "1", "2", "3", "4"]):
        variant = img.copy()
        px = list(variant.getpixel((0, 0)))
        px[0] = (px[0] + 17 * (i + 1)) % 256
        variant.putpixel((0, 0), tuple(px))
        variant.save(os.path.join(out, name[:-4] + f"-rep{tag}.png"))
