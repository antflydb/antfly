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

"""Produce a BF16 Gemma 4 vision projector from the original DiffusionGemma checkpoint."""

import argparse
from collections import defaultdict
import hashlib
import json
import math
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

import numpy as np
import torch
from safetensors import safe_open
from safetensors.torch import save_file


def verify(tensors, candidate, layers, converter):
    sys.path.insert(0, str(converter.resolve().parent / "gguf-py"))
    try:
        import gguf
    finally:
        sys.path.pop(0)
    names = gguf.get_tensor_name_map(gguf.MODEL_ARCH.MMPROJ, layers)
    reader = gguf.GGUFReader(candidate)
    remaining = {tensor.name: tensor for tensor in reader.tensors}
    for source_name, source in tensors.items():
        name = source_name.replace("model.vision_tower.encoder.", "vision_model.model.")
        name = name.replace(".linear.weight", ".weight")
        if name.endswith(("layer_scalar", "position_embedding_table")):
            name += ".weight"
        if name.endswith("patch_embedder.input_proj.weight"):
            channels, pixels = source.shape
            patch = math.isqrt(pixels // 3)
            source = source.reshape(channels, patch, patch, 3).permute(0, 3, 1, 2)
        mapped = names.get_name(
            name,
            try_suffixes=(
                ".weight",
                ".bias",
                ".input_max",
                ".input_min",
                ".output_max",
                ".output_min",
            ),
        )
        tensor = remaining.pop(mapped)
        shape = source.shape or (1,)
        if tuple(reversed(tensor.shape)) != tuple(shape):
            raise ValueError(f"shape mismatch for {mapped}")
        if (
            tensor.tensor_type == gguf.GGMLQuantizationType.BF16
            and source.dtype == torch.bfloat16
        ):
            expected = source.contiguous().view(torch.uint16).numpy()
            actual = tensor.data.view(np.uint16)
        elif tensor.tensor_type == gguf.GGMLQuantizationType.F32:
            expected = source.float().contiguous().numpy().view(np.uint32)
            actual = tensor.data.view(np.uint32)
        else:
            raise ValueError(f"unexpected projector dtype for {mapped}")
        if not np.array_equal(expected.reshape(-1), actual.reshape(-1)):
            raise ValueError(f"weight mismatch for {mapped}")
    if remaining:
        raise ValueError(f"unexpected projector tensors: {list(remaining)}")


def convert(checkpoint, converter, output):
    config = json.loads((checkpoint / "config.json").read_text())
    if config.get("model_type") != "diffusion_gemma" or not config.get("vision_config"):
        raise ValueError("expected a DiffusionGemma checkpoint with a vision tower")
    weights = json.loads((checkpoint / "model.safetensors.index.json").read_text())[
        "weight_map"
    ]
    shards = defaultdict(list)
    for name, shard in weights.items():
        if name.startswith(
            ("model.encoder.vision_tower.", "model.encoder.embed_vision.")
        ):
            shards[shard].append(name)
    projection = "model.encoder.embed_vision.embedding_projection.weight"
    if projection not in weights or not any(
        "vision_tower." in name for names in shards.values() for name in names
    ):
        raise ValueError("missing vision tower or language embedding projection")
    if output.exists():
        raise FileExistsError(output)

    with tempfile.TemporaryDirectory(dir=output.parent) as scratch:
        stage = Path(scratch) / "vision"
        stage.mkdir()
        # Gemma4VisionAudioModel accepts the same vision tower at model.vision_tower.
        # The checkpoint and its decoder configuration stay at their original paths.
        config.update(
            architectures=["Gemma4ForConditionalGeneration"], model_type="gemma4"
        )
        (stage / "config.json").write_text(json.dumps(config))
        shutil.copy2(checkpoint / "processor_config.json", stage)
        tensors = {}
        for shard, names in shards.items():
            with safe_open(checkpoint / shard, framework="pt", device="cpu") as reader:
                for name in names:
                    tensors[name.replace("model.encoder.", "model.", 1)] = (
                        reader.get_tensor(name)
                    )
        save_file(tensors, stage / "model.safetensors")
        count = len(tensors)
        candidate = Path(scratch) / "mmproj.gguf"
        subprocess.run(
            [
                sys.executable,
                str(converter),
                str(stage),
                "--mmproj",
                "--outtype",
                "bf16",
                "--outfile",
                str(candidate),
            ],
            check=True,
        )
        verify(
            tensors, candidate, config["vision_config"]["num_hidden_layers"], converter
        )
        with candidate.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        output.hardlink_to(candidate)
    return {"source_tensors": count, "bytes": output.stat().st_size, "sha256": digest}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("converter", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    print(
        json.dumps(
            convert(args.checkpoint, args.converter, args.output), sort_keys=True
        )
    )
