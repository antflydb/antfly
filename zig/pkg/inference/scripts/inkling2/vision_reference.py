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

"""F32 per-layer reference of the Inkling 2 vision tower.

    vision_reference.py <checkpoint dir> <out dir> <image>...

Each image is `fixture:<x>x<y>` (the released-weight tests' `fixtureImage`:
RGB bytes `[y, x, 3]`, byte i = (i * 17) & 0xff) or a PNG path. For each
image this writes `<out dir>/<x>x<y>/` with `embedded.f32` (rows after
ln_pre), `layer_<i>.f32` (rows after layer i, class row first),
`rows.f32` (the projected decoder rows) and `meta.json`, all little-endian
F32, row-major.

This is a plain PyTorch re-statement of vLLM 0.35's
`vllm/models/inkling2/nvidia/vision.py` and its Triton ops
(`ops/vision.py`), with every operation in F32 and attention through
`torch.nn.functional.scaled_dot_product_attention`. vLLM itself runs the
tower in BF16 with flash attention, rounding at every op. The only BF16
rounding kept is the processor's: the CLIP-normalized pixel values, as
vLLM's `gather_patches` rounds them. Padding pixels enter at -1 in raw RGB
units, as vLLM's `Inkling2ImageProcessor` pads them.

Run on glowworm with `~/ref/torch/bin/python -I` (torch, safetensors and
numpy are installed there; no vLLM import is needed).
"""

import json, math, os, sys

import numpy as np
import torch
import torch.nn.functional as F
from safetensors import safe_open

CLIP_MEAN = (0.48145466, 0.4578275, 0.40821073)
CLIP_STD = (0.26862954, 0.26130258, 0.27577711)
PROCESSOR_CLIP_STD = (0.26862954, 0.2613026, 0.2757771)
PATCH = 20
MERGE = 2
SIDE = PATCH * MERGE


def load_image(spec):
    if spec.startswith("fixture:"):
        x, y = (int(v) for v in spec[len("fixture:") :].split("x"))
        data = (np.arange(x * y * 3, dtype=np.uint64) * 17 & 0xFF).astype(np.uint8)
        return data.reshape(y, x, 3)
    from PIL import Image

    return np.asarray(Image.open(spec).convert("RGB"))


def weights(dir):
    path = os.path.join(dir, "model-00001-of-00001.safetensors")
    out = {}
    with safe_open(path, framework="pt") as f:
        for name in f.keys():
            if name.startswith("model.visual."):
                out[name[len("model.visual.") :]] = f.get_tensor(name).float()
    return out


def patches(rgb):
    """Native 20-pixel patch rows in grid row-major order, `(py, px, c)`."""
    height, width, _ = rgb.shape
    rows, cols = math.ceil(height / SIDE), math.ceil(width / SIDE)
    padded = np.full((rows * SIDE, cols * SIDE, 3), -1.0, dtype=np.float32)
    padded[:height, :width] = rgb.astype(np.float32)
    value = torch.from_numpy(padded)
    mean = torch.tensor(CLIP_MEAN, dtype=torch.float32)
    clip_std = torch.tensor(PROCESSOR_CLIP_STD, dtype=torch.float32)
    std = torch.tensor(CLIP_STD, dtype=torch.float32)
    clip = ((value / 255.0 - mean) / clip_std).to(torch.bfloat16).float()
    value = 2.0 * (clip * std + mean) - 1.0
    gy, gx = rows * MERGE, cols * MERGE
    grid = value.view(gy, PATCH, gx, PATCH, 3).permute(0, 2, 1, 3, 4)
    return grid.reshape(gy * gx, PATCH * PATCH * 3), gx, gy


def positions(table, gx, gy):
    """The 32x32 table resized bilinearly (align_corners=False) to the grid."""
    side = int(math.isqrt(table.shape[0]))
    grid = table.view(side, side, -1).permute(2, 0, 1).unsqueeze(0)
    resized = F.interpolate(grid, size=(gy, gx), mode="bilinear", align_corners=False)
    return resized[0].permute(1, 2, 0).reshape(gy * gx, -1)


def rotary(t, gx, gy, heads):
    """Interleaved 2D RoPE: the first quarter of each head's pairs by x + 1,
    the next by y + 1; the class row (first) by 0."""
    rows, width = t.shape
    dim = width // heads
    inv = torch.tensor(
        [10000.0 ** (-d / dim) for d in range(0, dim, 4)],
        dtype=torch.float32,
        device=t.device,
    )
    index = torch.arange(gx * gy, device=t.device)
    ys, xs = index // gx, index % gx
    x = torch.cat([torch.zeros(1, device=t.device), xs.float() + 1])
    y = torch.cat([torch.zeros(1, device=t.device), ys.float() + 1])
    angle = torch.cat(
        [x[:, None] * inv[None], y[:, None] * inv[None]], dim=1
    )  # [rows, dim/2]
    cos, sin = angle.cos()[:, None, :], angle.sin()[:, None, :]
    pairs = t.view(rows, heads, dim // 2, 2)
    even, odd = pairs[..., 0], pairs[..., 1]
    return torch.stack([even * cos - odd * sin, odd * cos + even * sin], dim=-1).view(
        rows, width
    )


def encode(w, rgb, device, sink):
    layer_count = 1 + max(
        int(k.split(".")[2]) for k in w if k.startswith("backbone.layers.")
    )
    width = w["backbone.ln_pre.weight"].shape[0]
    heads = width // 64
    g = {k: v.to(device) for k, v in w.items()}
    rows, gx, gy = patches(rgb)
    embedded = rows.to(device) @ g["backbone.embeddings.patch_embedding.weight"].T
    embedded = embedded + positions(g["backbone.embeddings.position_embedding"], gx, gy)
    cls = (
        g["backbone.embeddings.class_embedding"]
        + g["backbone.embeddings.cls_position_embedding"]
    )[None]
    hidden = torch.cat([cls, embedded])
    ln = lambda x, name: F.layer_norm(
        x, (width,), g[name + ".weight"], g[name + ".bias"], 1e-5
    )
    hidden = ln(hidden, "backbone.ln_pre")
    sink("embedded", hidden)
    for i in range(layer_count):
        p = f"backbone.layers.{i}."
        lin = lambda x, name: x @ g[p + name + ".weight"].T + g[p + name + ".bias"]
        normed = ln(hidden, p + "ln_1")
        q = rotary(lin(normed, "self_attn.q_proj"), gx, gy, heads)
        k = rotary(lin(normed, "self_attn.k_proj"), gx, gy, heads)
        v = lin(normed, "self_attn.v_proj")
        shape = lambda t: t.view(-1, heads, 64).transpose(0, 1)[None]
        attended = F.scaled_dot_product_attention(
            shape(q), shape(k), shape(v), scale=0.125
        )
        attended = attended[0].transpose(0, 1).reshape(-1, width)
        hidden = hidden + lin(attended, "self_attn.out_proj") * g[p + "ls_1.gamma"]
        mlp = lin(F.gelu(lin(ln(hidden, p + "ln_2"), "mlp.c_fc")), "mlp.c_proj")
        hidden = hidden + mlp * g[p + "ls_2.gamma"]
        sink(f"layer_{i}", hidden)
    # 2x2 merge of the patch rows (class row dropped), [h, w, m, m] order.
    grid = (
        hidden[1:]
        .view(gy // MERGE, MERGE, gx // MERGE, MERGE, width)
        .permute(0, 2, 1, 3, 4)
    )
    merged = grid.reshape(-1, MERGE * MERGE * width)
    out = F.gelu(merged @ g["proj_in.weight"].T) @ g["proj_out.weight"].T
    sink("rows", out)
    return gx, gy, hidden.shape[0], out.shape[0]


def main():
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    w = weights(sys.argv[1])
    device = "cuda" if torch.cuda.is_available() else "cpu"
    torch.backends.cuda.matmul.allow_tf32 = False
    torch.backends.cudnn.allow_tf32 = False
    for spec in sys.argv[3:]:
        rgb = load_image(spec)
        name = f"{rgb.shape[1]}x{rgb.shape[0]}"
        out = os.path.join(sys.argv[2], name)
        os.makedirs(out, exist_ok=True)

        def sink(stage, t):
            t.detach().float().cpu().numpy().astype("<f4").tofile(
                os.path.join(out, stage + ".f32")
            )

        with torch.no_grad():
            gx, gy, rows, merged = encode(w, rgb, device, sink)
        with open(os.path.join(out, "meta.json"), "w") as f:
            json.dump(
                {
                    "image": spec,
                    "grid_x": gx,
                    "grid_y": gy,
                    "rows": rows,
                    "merged_rows": merged,
                    "width": 1024,
                },
                f,
            )
        print(f"{name}: grid {gx}x{gy}, {rows} rows, {merged} merged rows -> {out}")


if __name__ == "__main__":
    main()
