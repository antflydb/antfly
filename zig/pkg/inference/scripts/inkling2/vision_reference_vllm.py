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

"""vLLM's own BF16 Inkling 2 vision tower against the F32 reference.

    vision_reference_vllm.py <checkpoint dir> <reference dir> <image>...

Runs vLLM 0.35's `Inkling2VisionEncoder` (flash attention, BF16, its Triton
ops, with `vllm_sdpa_launch.py`'s BF16 SDPA in place of varlen flash
attention, as on GB10 everywhere vLLM runs the tower) on the images
`vision_reference.py` dumped (`fixture:<x>x<y>` or PNG
paths), through vLLM's own `Inkling2ImageProcessor`, and prints, per layer
and for the projected rows, the same agreement figures the released-weight
test "Inkling 2 ops vision tower layers follow the F32 reference" prints for
ours: relative L2, worst row cosine and largest difference. Needs a CUDA
device and the vLLM install (`~/ref/torch/bin/python -I` on glowworm).
"""

import json, os, sys

import numpy as np
import torch
from safetensors import safe_open

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from vision_reference import load_image  # noqa: E402


def agreement(reference, ours, width):
    reference = reference.reshape(-1, width).astype(np.float64)
    ours = ours.reshape(-1, width).astype(np.float64)
    rel = np.sqrt(((reference - ours) ** 2).sum() / max((reference**2).sum(), 1e-30))
    dots = (reference * ours).sum(1)
    norms = np.sqrt((reference**2).sum(1) * (ours**2).sum(1))
    worst = float(np.min(np.where(norms > 0, dots / np.maximum(norms, 1e-30), 1.0)))
    return rel, worst, float(np.abs(reference - ours).max())


def main():
    if len(sys.argv) < 4:
        sys.exit(__doc__)
    # GB10: vllm_flash_attn's FA2 kernels do not load there; the vision
    # attention takes the same BF16 SDPA shim the served comparisons use.
    import vllm_sdpa_launch  # noqa: F401
    from vllm.models.inkling2.nvidia import vision as vision_mod
    from vllm.models.inkling2.processing import Inkling2ImageProcessor

    with open(os.path.join(sys.argv[1], "config.json")) as f:
        config = json.load(f)["vision_config"]
    device = torch.device("cuda")
    torch.set_default_device(device)
    encoder = vision_mod.Inkling2VisionEncoder(config, config["text_hidden_size"])
    path = os.path.join(sys.argv[1], "model-00001-of-00001.safetensors")
    with safe_open(path, framework="pt") as f:
        names = [n for n in f.keys() if n.startswith("model.visual.")]
        encoder.load_weights(
            (n[len("model.visual.") :], f.get_tensor(n).to(device)) for n in names
        )
    encoder.eval()
    captured = []
    original = vision_mod.Inkling2VisionLayer.forward

    def capture(self, hidden, normed, metadata, next_norm):
        out = original(self, hidden, normed, metadata, next_norm)
        captured.append(hidden.float().cpu().numpy())
        return out

    vision_mod.Inkling2VisionLayer.forward = capture
    processor = Inkling2ImageProcessor()
    width = config["hidden_size"]
    for spec in sys.argv[3:]:
        rgb = load_image(spec)
        name = f"{rgb.shape[1]}x{rgb.shape[0]}"
        ref = os.path.join(sys.argv[2], name)
        inputs = processor.preprocess([rgb])
        captured.clear()
        with torch.no_grad():
            rows = (
                encoder(inputs["vision_pixels"].to(device), inputs["vision_grid_thw"])
                .float()
                .cpu()
                .numpy()
            )
        worst_layer = 0.0
        for index, hidden in enumerate(captured):
            expected = np.fromfile(os.path.join(ref, f"layer_{index}.f32"), dtype="<f4")
            rel, cos, diff = agreement(expected, hidden, width)
            worst_layer = max(worst_layer, rel)
            print(
                f"vLLM BF16 vision {name} layer {index}: relative L2 {rel:.5f}, worst row cosine {cos:.6f}, largest difference {diff:.4f}"
            )
        expected = np.fromfile(os.path.join(ref, "rows.f32"), dtype="<f4")
        rel, cos, diff = agreement(expected, rows, rows.shape[-1])
        print(
            f"vLLM BF16 vision {name} rows: relative L2 {rel:.5f}, worst row cosine {cos:.6f}, largest difference {diff:.4f} (worst layer relative L2 {worst_layer:.5f})"
        )


if __name__ == "__main__":
    main()
