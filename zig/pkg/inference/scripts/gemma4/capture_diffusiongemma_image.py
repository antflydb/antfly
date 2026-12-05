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
import contextlib
import json
from pathlib import Path
from unittest.mock import patch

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


@contextlib.contextmanager
def capture_stages(vision, positions, output):
    """Capture valid patch rows with the native test's sample stride."""
    if output is None:
        yield
        return

    from transformers.models.gemma4 import modeling_gemma4

    valid = (positions >= 0).all(-1).reshape(-1, positions.size(-2))
    stages = {}

    def save(name, tensor):
        rows = tensor.reshape(*valid.shape, -1)[valid]
        stages[name] = rows.flatten()[::127].float().cpu().contiguous()

    with contextlib.ExitStack() as hooks:

        def observe(module, name, input_value=False):
            if input_value:
                handle = module.register_forward_pre_hook(
                    lambda _, args: save(name, args[0])
                )
            else:
                handle = module.register_forward_hook(
                    lambda _, args, result: save(name, result)
                )
            hooks.callback(handle.remove)

        observe(vision.patch_embedder.input_proj, "linear")
        first = vision.encoder.layers[0]
        attn = first.self_attn
        observe(first.input_layernorm, "positioned", input_value=True)
        observe(first.input_layernorm, "layer0_attn_norm")
        for name in ("q", "k", "v"):
            observe(getattr(attn, f"{name}_proj"), f"layer0_attn_{name}_linear")
            observe(getattr(attn, f"{name}_norm"), f"layer0_attn_{name}_normalized")
        observe(attn.o_proj, "layer0_attention_mixed", input_value=True)
        observe(attn.o_proj, "layer0_attn_out")
        observe(
            first.pre_feedforward_layernorm, "layer0_attn_residual", input_value=True
        )
        observe(first.pre_feedforward_layernorm, "layer0_ffn_norm")
        observe(first.mlp.gate_proj, "layer0_ffn_gate")
        observe(first.mlp.up_proj, "layer0_ffn_up")
        observe(first.mlp.down_proj, "layer0_ffn_gated", input_value=True)
        observe(first.mlp.down_proj, "layer0_ffn_out")
        for index, layer in enumerate(vision.encoder.layers):
            observe(layer, f"layer_{index}")

        rotate = modeling_gemma4.apply_multidimensional_rope
        operands = iter(("layer0_attn_q_operand", "layer0_attn_k_operand"))

        def capture_rotary(*args, **kwargs):
            result = rotate(*args, **kwargs)
            key = next(operands, None)
            if key is not None:
                save(key, result)
            return result

        hooks.enter_context(
            patch.object(modeling_gemma4, "apply_multidimensional_rope", capture_rotary)
        )
        yield
    stages["layer0_attn_v_operand"] = stages["layer0_attn_v_normalized"].clone()
    save_file(stages, output)


def capture(checkpoint, image_path, output, device="cpu", stages=None):
    config, vision, projector = load_vision(checkpoint, device)
    processor = AutoProcessor.from_pretrained(
        checkpoint, local_files_only=True
    ).image_processor
    with Image.open(image_path) as image:
        inputs = processor(images=[image.convert("RGB")], return_tensors="pt")
    positions = inputs["image_position_ids"].to(device)
    with torch.inference_mode(), capture_stages(vision, positions, stages):
        vision_rows = vision(
            pixel_values=inputs["pixel_values"].to(device=device, dtype=torch.bfloat16),
            pixel_position_ids=positions,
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
    parser.add_argument(
        "--stages",
        type=Path,
        help="Save sampled vision activations for native CUDA source comparison",
    )
    args = parser.parse_args()
    capture(args.checkpoint, args.image, args.output, args.device, args.stages)
