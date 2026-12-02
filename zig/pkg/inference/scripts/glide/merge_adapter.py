#!/usr/bin/env python3
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Merge a native GLiDE adapter into a fresh, standalone CUDA serving checkpoint."""

import argparse
import json
import shutil
import tempfile
from pathlib import Path

import torch
from safetensors import safe_open
from safetensors.torch import load_file, save_file

# The NormalFloat4 reconstruction levels, ordered by value. Scales are FP32
# absmax per contiguous block of 64, with nearest-code ties going left.
NF4 = torch.tensor([
    -1, -0.6961928009986877, -0.5250730514526367, -0.39491748809814453,
    -0.28444138169288635, -0.18477343022823334, -0.09105003625154495, 0,
    0.07958029955625534, 0.16093020141124725, 0.24611230194568634, 0.33791524171829224,
    0.44070982933044434, 0.5626170039176941, 0.7229568362236023, 1,
])


def nf4_base(weight):
    flat = weight.flatten()
    out = torch.empty_like(flat, dtype=torch.float16)
    for start in range(0, flat.numel(), 1 << 20):
        chunk = flat[start:start + (1 << 20)].float()
        padded = torch.nn.functional.pad(chunk, (0, -len(chunk) % 64)).reshape(-1, 64)
        scale = padded.abs().amax(1, keepdim=True)
        scale.masked_fill_(scale == 0, 1.0)
        values = padded / scale
        hi = torch.searchsorted(NF4, values).clamp_(1, 15)
        lo = hi - 1
        idx = torch.where((values - NF4[lo]).abs() <= (values - NF4[hi]).abs(), lo, hi)
        out[start:start + len(chunk)] = (NF4[idx] * scale).flatten()[:len(chunk)]
    return out.reshape(weight.shape)


def is_projection(name, value):
    return (value.ndim == 2 and name.endswith(".weight") and
            name.startswith(("model.layers.", "model.language_model.layers.")))


def merge(base, run, output):
    if output.exists():
        raise FileExistsError(output)
    report = json.loads((run / "report.json").read_text())
    expected_quant = {"lora": "none", "qlora": "nf4-block64"}[report["method"]]
    if report["quantization"] != expected_quant:
        raise ValueError("unsupported GLiDE quantization")
    index = json.loads((base / "model.safetensors.index.json").read_text())
    adapter = load_file(run / "adapter_model.safetensors")
    targets = set(report["target_weights"])
    if targets - index["weight_map"].keys() or set(adapter) != {
        f"{target}.lora_{letter}" for target in targets for letter in "AB"
    }:
        raise ValueError("adapter and checkpoint targets differ")
    scale = report["alpha"] / report["rank"]
    nf4 = report["method"] == "qlora"
    # Snapshot sources before staging, including when the destination is
    # under the original checkpoint. Avoid copying the staging tree into itself.
    destination = output.resolve()
    sources = [path for path in base.iterdir() if not path.name.startswith(".") and not destination.is_relative_to(path.resolve())]
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        stage = Path(tmp) / "model"
        stage.mkdir()
        shards = set(index["weight_map"].values())
        for path in sources:
            if path.name not in shards:
                if path.is_dir():
                    shutil.copytree(path, stage / path.name)
                elif path.is_file():
                    shutil.copyfile(path, stage / path.name)
        total_bytes = 0
        for shard in sorted(shards):
            if Path(shard).name != shard:
                raise ValueError("invalid shard path")
            values = {}
            with safe_open(base / shard, framework="pt", device="cpu") as reader:
                metadata = reader.metadata()
                for name in reader.keys():
                    value = reader.get_tensor(name)
                    if nf4 and is_projection(name, value):
                        value = nf4_base(value)
                    if name in targets:
                        a, b = (adapter[f"{name}.lora_{letter}"] for letter in "AB")
                        if a.shape != (report["rank"], value.shape[1]) or b.shape != (value.shape[0], report["rank"]):
                            raise ValueError(f"invalid adapter shape for {name}")
                        value = torch.addmm(value.half().float(), b, a, alpha=scale).half()
                    values[name] = value
                    total_bytes += value.numel() * value.element_size()
                save_file(values, stage / shard, metadata=metadata)
        index.setdefault("metadata", {})["total_size"] = total_bytes
        (stage / "model.safetensors.index.json").write_text(json.dumps(index, indent=2))
        stage.rename(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("adapter_dir", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    torch.set_num_threads(min(8, torch.get_num_threads()))
    merge(args.base, args.adapter_dir, args.output)
