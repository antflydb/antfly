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

"""Capture BF16 projection boundaries at DiffusionGemma's first attention layer."""

import argparse
import json
from pathlib import Path

import torch
from safetensors import safe_open
from safetensors.torch import load_file, save_file


def norm(x, gamma=None):
    x = x.float()
    result = x * (x.square().mean(-1, keepdim=True) + 1e-6).pow(-0.5)
    return (result if gamma is None else result * gamma.float()).bfloat16()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--checkpoint", type=Path, required=True)
    parser.add_argument("--refinement-fixture", type=Path, required=True)
    parser.add_argument("--projection-fixture", type=Path, required=True)
    parser.add_argument("--layer-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    index = json.loads((args.checkpoint / "model.safetensors.index.json").read_text())
    shards = index["weight_map"]

    def weight(name):
        with safe_open(args.checkpoint / shards[name], framework="pt") as shard:
            return shard.get_tensor(name)

    projection = load_file(args.projection_fixture)
    layer = "model.decoder.layers.0."
    embedding = "model.decoder.embed_tokens.weight"
    with (
        safe_open(args.refinement_fixture, framework="pt") as refinement,
        safe_open(args.checkpoint / shards[embedding], framework="pt") as embeddings,
    ):
        table = embeddings.get_slice(embedding)
        for side, ids_key, hidden_key in (
            ("encoder", "prompt_ids", "encoder_hidden"),
            ("decoder", "canvas_ids", "hidden"),
        ):
            ids = refinement.get_tensor(ids_key).flatten()
            rows = torch.cat([table[i : i + 1] for i in ids.tolist()])
            scaled = rows * torch.tensor(rows.shape[1] ** 0.5, dtype=rows.dtype)
            layer_ref = load_file(
                args.layer_dir / f"{side}_sliding_attention.safetensors"
            )
            input_ = layer_ref["input"]
            hidden = projection[hidden_key]
            input_reference = scaled if side == "encoder" else norm(scaled)
            torch.testing.assert_close(input_, input_reference.float(), rtol=0, atol=0)
            hidden_reference = norm(input_, weight(f"{layer}input_layernorm.weight"))
            torch.testing.assert_close(hidden, hidden_reference.float(), rtol=0, atol=0)
            # Anchoring the replay to the original hidden states isolates each GEMM.
            tensors = dict(rows=rows, scaled=scaled, input=input_, hidden=hidden)
            for name in ("attention", "residual", "router_logits"):
                tensors[name] = layer_ref[name]
            for name in ("q", "k", "v"):
                w = weight(f"{layer}self_attn.{name}_proj.weight")
                tensors[f"raw_{name}"] = hidden.bfloat16() @ w.T
            save_file(
                {
                    **{k: v.float().contiguous() for k, v in tensors.items()},
                    "ids": ids,
                    "topk_ids": layer_ref["topk_ids"],
                },
                args.output_dir / f"{side}.safetensors",
                metadata={"side": side, "layer": "0", "reference": "torch-cpu-bf16"},
            )


if __name__ == "__main__":
    with torch.inference_mode():
        main()
