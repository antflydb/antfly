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

"""Export a qualify_floodgates adapter for the native CUDA generation pilot."""

import argparse
import json
from pathlib import Path

from safetensors import safe_open
from safetensors.torch import load_file, save_file
import torch


PROJECTIONS = (
    ("q", "q_proj", "wq_du"),
    ("k", "k_proj", "wk_dv"),
    ("v", "v_proj", "wv_dv"),
    ("out", "o_proj", "wo_ud"),
)


def export(checkpoint, run, output):
    adapter = run / "adapter"
    config = json.loads((adapter / "adapter_config.json").read_text())
    if (
        config["peft_type"] != "LORA"
        or config["bias"] != "none"
        or config.get("use_dora")
        or config.get("use_rslora")
        or config.get("rank_pattern")
        or config.get("alpha_pattern")
        or config.get("fan_in_fan_out")
        or config.get("modules_to_save")
    ):
        raise ValueError("Expected the uniform attention-only LoRA pilot adapter")
    rank = config["r"]
    scale = config["lora_alpha"] / rank
    tensors = load_file(run / "mask.safetensors")
    mask = tensors["mask_embedding"]
    if mask.shape != (2304,) or not torch.isfinite(mask).all():
        raise ValueError("Expected a finite 2304-wide draft mask")
    merged = {"mask_embedding": mask.to(torch.bfloat16)}
    with (
        safe_open(
            checkpoint / "model-00001-of-00001.safetensors", framework="pt"
        ) as base,
        safe_open(adapter / "adapter_model.safetensors", framework="pt") as lora,
    ):
        used = set()
        for layer in range(24):
            for key, peft, native in PROJECTIONS:
                path = f"base_model.model.model.language_model.layers.{layer}.self_attn.{peft}.linear"
                a_key, b_key = f"{path}.lora_A.weight", f"{path}.lora_B.weight"
                a, b = lora.get_tensor(a_key), lora.get_tensor(b_key)
                weight = base.get_tensor(
                    f"model.llm.layers.{layer}.attn.{native}.weight"
                )
                rows, columns = weight.shape
                if (
                    a.shape != (rank, columns)
                    or b.shape != (rows, rank)
                    or weight.dtype != torch.bfloat16
                ):
                    raise ValueError(f"Incompatible LoRA projection {path}")
                delta = (b.float() @ a.float()) * scale
                merged[f"layers.{layer}.{key}"] = (weight.float() + delta).to(
                    torch.bfloat16
                )
                used.update((a_key, b_key))
        if used != set(lora.keys()):
            raise ValueError("Unexpected weights in the draft adapter")
    save_file(merged, output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument(
        "run", type=Path, help="output directory from qualify_floodgates.py"
    )
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    export(args.checkpoint, args.run, args.output)
