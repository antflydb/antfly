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

"""Media for diffusion_media_bench.py: numbered cards and counting clips.

    uv run --with pillow python diffusion_media.py <out dir>

Writes countN.mp4 (N = 4, 16, 32: 256 x 256 H.264 at one frame a second,
frame i showing i + 1 on one of eight colors), card00..15.png (768 x 512,
card i showing 10 + 7i) and large4032.png (4032 x 3024 showing 58). Needs
ffmpeg with libx264. Both servers take a clip of N whole seconds as N
frames at 0, 1, ... s, so the prompts carry the same tokens. count4.mp4 is
committed as src/testdata/video/counting-1fps-4s.mp4.
"""

import sys, os, subprocess
from PIL import Image, ImageDraw, ImageFont

out = sys.argv[1]
colors = [
    ("red", (220, 30, 30)),
    ("green", (30, 170, 60)),
    ("blue", (30, 60, 220)),
    ("yellow", (240, 220, 30)),
    ("purple", (140, 40, 180)),
    ("orange", (250, 140, 20)),
    ("black", (10, 10, 10)),
    ("white", (245, 245, 245)),
]


def card(w, h, n, ci, path):
    name, rgb = colors[ci % len(colors)]
    im = Image.new("RGB", (w, h), rgb)
    d = ImageDraw.Draw(im)
    fg = (0, 0, 0) if name in ("yellow", "white", "orange") else (255, 255, 255)
    f = ImageFont.load_default(size=int(h * 0.6))
    t = str(n)
    bb = d.textbbox((0, 0), t, font=f)
    d.text(
        ((w - (bb[2] - bb[0])) / 2 - bb[0], (h - (bb[3] - bb[1])) / 2 - bb[1]),
        t,
        fill=fg,
        font=f,
    )
    im.save(path)


os.makedirs(out, exist_ok=True)
# video frames: N seconds at 1 fps, 256x256
for N in (4, 16, 32):
    fd = os.path.join(out, f"frames{N}")
    os.makedirs(fd, exist_ok=True)
    for i in range(N):
        card(256, 256, i + 1, i, os.path.join(fd, f"f{i:03d}.png"))
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-loglevel",
            "error",
            "-framerate",
            "1",
            "-i",
            os.path.join(fd, "f%03d.png"),
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-r",
            "1",
            "-g",
            "1",
            "-profile:v",
            "high",
            os.path.join(out, f"count{N}.mp4"),
        ],
        check=True,
    )
# images: 16 distinct 768x512 cards
for i in range(16):
    card(768, 512, 10 + i * 7, i, os.path.join(out, f"card{i:02d}.png"))
# large photo-like image 4032x3024
card(4032, 3024, 58, 2, os.path.join(out, "large4032.png"))
