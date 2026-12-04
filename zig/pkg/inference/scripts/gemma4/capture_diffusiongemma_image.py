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

"""Capture DiffusionGemma's original CPU BF16 image embeddings for native parity checks."""

import argparse
import json
from pathlib import Path

from PIL import Image
from safetensors import safe_open
from safetensors.torch import save_file
import torch
from transformers import AutoConfig, AutoModel, AutoProcessor
from transformers.models.diffusion_gemma.modeling_diffusion_gemma import (
    DiffusionGemmaMultimodalEmbedder,
)


def load_vision(checkpoint, device="cpu"):
    config = AutoConfig.from_pretrained(checkpoint, local_files_only=True)
    config.vision_config._attn_implementation = "eager"
    vision = AutoModel.from_config(config.vision_config).to(torch.bfloat16).eval()
    projector = (
        DiffusionGemmaMultimodalEmbedder(config.vision_config, config.text_config)
        .to(torch.bfloat16)
        .eval()
    )
    weights = json.loads((checkpoint / "model.safetensors.index.json").read_text())[
        "weight_map"
    ]
    for module, prefix in (
        (vision, "model.encoder.vision_tower."),
        (projector, "model.encoder.embed_vision."),
    ):
        state = {}
        for shard in sorted(
            {shard for name, shard in weights.items() if name.startswith(prefix)}
        ):
            with safe_open(checkpoint / shard, framework="pt") as reader:
                for name in reader.keys():
                    if name.startswith(prefix):
                        state[name.removeprefix(prefix)] = reader.get_tensor(name)
        module.load_state_dict(state, strict=True, assign=True)

    return config, vision.to(device), projector.to(device)


def capture(checkpoint, image_path, output, device="cpu"):
    config, vision, projector = load_vision(checkpoint, device)
    processor = AutoProcessor.from_pretrained(
        checkpoint, local_files_only=True
    ).image_processor
    with Image.open(image_path) as image:
        inputs = processor(images=[image.convert("RGB")], return_tensors="pt")
    with torch.inference_mode():
        vision_rows = vision(
            pixel_values=inputs["pixel_values"].to(device=device, dtype=torch.bfloat16),
            pixel_position_ids=inputs["image_position_ids"].to(device),
        ).last_hidden_state
        rows = projector(vision_rows).reshape(-1, config.text_config.hidden_size)
    save_file({"embeddings": rows.float().cpu().contiguous()}, output)
    print(f"{rows.shape[0]} image tokens, {rows.shape[1]} values per token")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("image", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--device", default="cpu", help="PyTorch device for the BF16 vision tower"
    )
    args = parser.parse_args()
    capture(args.checkpoint, args.image, args.output, args.device)
