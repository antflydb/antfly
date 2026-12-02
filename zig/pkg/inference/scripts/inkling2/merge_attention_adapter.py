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

"""Materialize an Inkling text LoRA adapter into a native CUDA checkpoint."""

import argparse
import json
import math
from pathlib import Path
import shutil
import struct
from tempfile import TemporaryDirectory

from safetensors import safe_open
import torch

SHARD = "model-00001-of-00001.safetensors"
PROJECTION_NAMES = {
    "q_proj": "wq_du",
    "k_proj": "wk_dv",
    "v_proj": "wv_dv",
    "o_proj": "wo_ud",
}
HEAD_PREFIXES = ("base_model.model.lm_head", "base_model.model.model.llm.unembed")


def adapter_settings(path):
    config = json.loads((path / "adapter_config.json").read_text(encoding="utf-8"))
    if (
        config["peft_type"] != "LORA"
        or config["bias"] != "none"
        or any(
            config.get(key)
            for key in (
                "use_dora",
                "use_rslora",
                "rank_pattern",
                "alpha_pattern",
                "fan_in_fan_out",
                "modules_to_save",
                "lora_bias",
            )
        )
    ):
        raise ValueError("Expected a uniform text LoRA adapter")
    rank = config["r"]
    if type(rank) is not int or rank <= 0:
        raise ValueError("Adapter rank must be a positive integer")
    scale = config["lora_alpha"] / rank
    if not math.isfinite(scale) or scale <= 0:
        raise ValueError("Adapter scale must be finite and positive")
    return rank, scale


def verify_frozen(source, output, ranges):
    size = source.stat().st_size
    if output.stat().st_size != size:
        raise RuntimeError("Materialization changed the checkpoint shard size")
    with source.open("rb") as before, output.open("rb") as after:
        cursor = 0
        for start, end in ranges + [(size, size)]:
            while cursor < start:
                chunk = min(8 * 1024 * 1024, start - cursor)
                if before.read(chunk) != after.read(chunk):
                    raise RuntimeError(
                        "Materialization modified data outside the adapter's projection ranges"
                    )
                cursor += chunk
            cursor = end
            before.seek(cursor)
            after.seek(cursor)


def merge(checkpoint, adapter, destination):
    if destination.exists():
        raise FileExistsError(destination)
    rank, scale = adapter_settings(adapter)
    source = checkpoint / SHARD
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(
        dir=destination.parent, prefix=".inkling-merge-"
    ) as temporary:
        stage = Path(temporary) / "checkpoint"
        stage.mkdir()
        for path in checkpoint.iterdir():
            if path.is_file() and (
                path.suffix in (".json", ".jinja") or path.name == "mtp.safetensors"
            ):
                shutil.copy2(path, stage / path.name)
        output = stage / SHARD
        shutil.copyfile(source, output)
        with source.open("rb") as header_file:
            (size,) = struct.unpack("<Q", header_file.read(8))
            if size > 4 * 1024 * 1024:
                raise ValueError("Unexpected Inkling checkpoint header size")
            header = json.loads(header_file.read(size))
        data_start = size + 8
        used = set()
        ranges = []
        changed = 0
        with (
            safe_open(source, framework="pt") as base,
            safe_open(adapter / "adapter_model.safetensors", framework="pt") as lora,
            output.open("r+b") as merged_file,
        ):
            keys = set(lora.keys())
            if not keys:
                raise ValueError("The adapter is empty")
            pairs = []
            if any(".self_attn." in name for name in keys):
                pairs.extend(
                    (
                        f"model.llm.layers.{layer}.attn.{native}.weight",
                        f"base_model.model.model.language_model.layers.{layer}.self_attn.{peft}.linear",
                        None,
                    )
                    for layer in range(24)
                    for peft, native in PROJECTION_NAMES.items()
                )
            for prefix in HEAD_PREFIXES:
                if any(name.startswith(prefix + ".") for name in keys):
                    config = json.loads(
                        (checkpoint / "config.json").read_text(encoding="utf-8")
                    )["text_config"]
                    rows = (
                        config["unpadded_vocab_size"]
                        if prefix == HEAD_PREFIXES[0]
                        else config["vocab_size"]
                    )
                    pairs.append(("model.llm.unembed.weight", prefix, rows))
            for name, prefix, rows in pairs:
                a_name, b_name = (
                    f"{prefix}.lora_{factor}.weight" for factor in ("A", "B")
                )
                a, b = lora.get_tensor(a_name), lora.get_tensor(b_name)
                total, columns = header[name]["shape"]
                rows = total if rows is None else rows
                if (
                    not 0 < rows <= total
                    or header[name]["dtype"] != "BF16"
                    or not a.is_floating_point()
                    or not b.is_floating_point()
                    or a.shape != (rank, columns)
                    or b.shape != (rows, rank)
                ):
                    raise ValueError(f"Incompatible adapter projection {name}")
                start, end = (
                    data_start + offset for offset in header[name]["data_offsets"]
                )
                if end - start != total * columns * 2 or any(
                    lo == start for lo, _ in ranges
                ):
                    raise ValueError(
                        f"Mismatched or duplicate checkpoint payload for {name}"
                    )
                # Bound the head GEMMs and staging to the same scale as an
                # attention matrix. An unpadded PEFT head leaves its tail intact.
                changed_projection = False
                factor_a = a.float()
                for offset in range(0, rows, 3072):
                    stop = min(rows, offset + 3072)
                    weight = base.get_slice(name)[offset:stop]
                    merged = (
                        weight.float() + (b[offset:stop].float() @ factor_a) * scale
                    ).to(torch.bfloat16)
                    if not torch.isfinite(merged).all():
                        raise ValueError(f"Non-finite merged projection {name}")
                    merged_file.seek(start + offset * columns * 2)
                    merged_file.write(merged.view(torch.uint16).numpy().tobytes())
                    changed_projection |= not torch.equal(
                        merged.view(torch.uint16), weight.view(torch.uint16)
                    )
                changed += changed_projection
                ranges.append((start, start + rows * columns * 2))
                used.update((a_name, b_name))
            if used != keys:
                raise ValueError("Unexpected tensors in the attention adapter")
        verify_frozen(source, output, sorted(ranges))
        report = {
            "projections": len(ranges),
            "changed_projections": changed,
            "frozen_bytes_equal": True,
        }
        (stage / "merge-report.json").write_text(json.dumps(report, indent=2) + "\n")
        if destination.exists():
            raise FileExistsError(destination)
        stage.rename(destination)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("adapter", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    torch.set_num_threads(6)
    print(json.dumps(merge(args.checkpoint, args.adapter, args.output)))
