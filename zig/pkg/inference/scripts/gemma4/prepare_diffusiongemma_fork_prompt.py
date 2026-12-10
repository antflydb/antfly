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

"""Write the unscaled FP32 prompt rows for a decoder-only DiffusionGemma fork check."""

import argparse
import json
from pathlib import Path

import numpy as np
from gguf import GGMLQuantizationType, GGUFReader
from safetensors import safe_open


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model", type=Path)
    parser.add_argument(
        "request", type=Path, help="JSON containing the expanded prompt_ids"
    )
    parser.add_argument("output", type=Path)
    media = parser.add_mutually_exclusive_group()
    media.add_argument("--embeddings", type=Path, help="reference safetensors")
    media.add_argument(
        "--raw-embeddings",
        type=Path,
        help="little-endian FP32 rows from the fork projector",
    )
    parser.add_argument("--placeholder", choices=("<|image|>", "<|video|>"))
    args = parser.parse_args()
    if bool(args.embeddings or args.raw_embeddings) != bool(args.placeholder):
        parser.error("projected rows and --placeholder must be used together")
    reader = GGUFReader(args.model)
    weight = next(t for t in reader.tensors if t.name == "token_embd.weight")
    if weight.tensor_type != GGMLQuantizationType.BF16:
        raise ValueError("a BF16 token embedding table is required")
    width, vocab = map(int, weight.shape)
    ids = json.loads(args.request.read_text())["prompt_ids"]
    if not ids or any(
        type(token) is not int or not 0 <= token < vocab for token in ids
    ):
        raise ValueError("invalid prompt_ids")
    bits = weight.data.view("<u2").reshape(vocab, width)[ids, :].astype("<u4")
    rows = (bits << 16).view("<f4")
    if args.embeddings or args.raw_embeddings:
        tokens = reader.get_field("tokenizer.ggml.tokens")
        locations = [
            i
            for i, token in enumerate(ids)
            if tokens.contents(token) == args.placeholder
        ]
        if args.raw_embeddings:
            expected_bytes = len(locations) * width * np.dtype("<f4").itemsize
            if not locations or args.raw_embeddings.stat().st_size != expected_bytes:
                raise ValueError(
                    "raw projector output size differs from expanded prompt"
                )
            vision = np.memmap(
                args.raw_embeddings,
                dtype="<f4",
                mode="r",
                shape=(len(locations), width),
            )
        else:
            with safe_open(args.embeddings, framework="numpy") as source:
                vision = source.get_tensor("embeddings")
        if (
            not locations
            or vision.shape != (len(locations), width)
            or not np.isfinite(vision).all()
        ):
            raise ValueError(
                "projected rows must match the placeholder count and embedding width"
            )
        # The fork applies its word-embedding scale to the entire input batch.
        # Projector outputs already represent final prompt rows.
        rows[locations] = vision / np.sqrt(np.float32(width))
    rows.tofile(args.output)


if __name__ == "__main__":
    main()
