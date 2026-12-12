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

"""Merge a native GLiDE adapter into a fresh, standalone CUDA serving checkpoint."""

import argparse
import ctypes
import json
import os
import shutil
import tempfile
import sys
from pathlib import Path

import torch
from safetensors import safe_open
from safetensors.torch import load_file, save_file

# The NormalFloat4 reconstruction levels, ordered by value. Scales are FP32
# absmax per contiguous block of 64, with nearest-code ties going left.
NF4 = torch.tensor(
    [
        -1,
        -0.6961928009986877,
        -0.5250730514526367,
        -0.39491748809814453,
        -0.28444138169288635,
        -0.18477343022823334,
        -0.09105003625154495,
        0,
        0.07958029955625534,
        0.16093020141124725,
        0.24611230194568634,
        0.33791524171829224,
        0.44070982933044434,
        0.5626170039176941,
        0.7229568362236023,
        1,
    ]
)


def nf4_base(weight):
    flat = weight.flatten()
    out = torch.empty_like(flat, dtype=torch.float16)
    for start in range(0, flat.numel(), 1 << 20):
        chunk = flat[start : start + (1 << 20)].float()
        padded = torch.nn.functional.pad(chunk, (0, -len(chunk) % 64)).reshape(-1, 64)
        scale = padded.abs().amax(1, keepdim=True)
        scale.masked_fill_(scale == 0, 1.0)
        values = padded / scale
        hi = torch.searchsorted(NF4, values).clamp_(1, 15)
        lo = hi - 1
        idx = torch.where((values - NF4[lo]).abs() <= (values - NF4[hi]).abs(), lo, hi)
        out[start : start + len(chunk)] = (NF4[idx] * scale).flatten()[: len(chunk)]
    return out.reshape(weight.shape)


def is_projection(name, value):
    return (
        value.ndim == 2
        and name.endswith(".weight")
        and name.startswith(("model.layers.", "model.language_model.layers."))
    )


def checkpoint_index(base):
    index_path = base / "model.safetensors.index.json"
    shard = "model.safetensors"
    if not (base / shard).is_file():
        return json.loads(index_path.read_text())
    # A valid single-shard index should agree with its only file. Other
    # indexes can be leftovers from a sharded layout; the native loader
    # selects the consolidated file even if an obsolete index is malformed.
    if index_path.is_file() and index_path.stat().st_size <= 2 * 1024**2:
        try:
            index = json.loads(index_path.read_bytes())
        except (UnicodeError, json.JSONDecodeError):
            index = None
        mapping = index.get("weight_map") if isinstance(index, dict) else None
        if (
            isinstance(mapping, dict)
            and mapping
            and all(name == shard for name in mapping.values())
        ):
            return index
    with safe_open(base / shard, framework="pt", device="cpu") as reader:
        return {"weight_map": dict.fromkeys(reader.keys(), shard)}


def publish(stage, output):
    # Another writer can create the destination while the shards are being
    # serialized. POSIX rename would replace a concurrently created empty dir.
    if os.name == "nt":
        stage.rename(output)
        return
    libc = ctypes.CDLL(None, use_errno=True)
    src, dst = os.fsencode(stage), os.fsencode(output)
    if sys.platform == "darwin":
        result = libc.renamex_np(src, dst, 4)  # RENAME_EXCL
    elif sys.platform.startswith("linux"):
        result = libc.renameat2(-100, src, -100, dst, 1)  # AT_FDCWD, RENAME_NOREPLACE
    else:
        raise OSError("exclusive directory rename unavailable on this platform")
    if result:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err), output)


def merge(base, run, output):
    if output.exists():
        raise FileExistsError(output)
    # Snapshot sources before staging, including when the destination is
    # under the original checkpoint. Avoid copying the staging tree into itself.
    destination = output.resolve()
    sources = [
        path
        for path in base.iterdir()
        if not path.name.startswith(".")
        and not destination.is_relative_to(path.resolve())
    ]
    inputs = [path for path in sources if path.is_file()]
    inputs.extend(run / name for name in ("report.json", "adapter_model.safetensors"))

    def identity(path):
        stat = path.stat()
        return (
            stat.st_dev,
            stat.st_ino,
            stat.st_size,
            stat.st_mtime_ns,
            stat.st_ctime_ns,
        )

    initial = {path: identity(path) for path in inputs}
    report = json.loads((run / "report.json").read_text())
    expected_quant = {"lora": "none", "qlora": "nf4-block64"}[report["method"]]
    if report["quantization"] != expected_quant:
        raise ValueError("unsupported GLiDE quantization")
    index = checkpoint_index(base)
    adapter = load_file(run / "adapter_model.safetensors")
    targets = set(report["target_weights"])
    if (
        not targets
        or targets - index["weight_map"].keys()
        or set(adapter)
        != {f"{target}.lora_{letter}" for target in targets for letter in "AB"}
    ):
        raise ValueError("adapter and checkpoint targets differ")
    scale = report["alpha"] / report["rank"]
    nf4 = report["method"] == "qlora"
    dtype = {"bf16": torch.bfloat16, "f16": torch.float16, "f32": torch.float32}[
        report.get("projection_dtype", "f16")
    ]
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        stage = Path(tmp) / "model"
        stage.mkdir()
        shards = set(index["weight_map"].values())
        index_path = base / "model.safetensors.index.json"
        weight_files = shards | {index_path.name}
        for path in sources:
            # Old publisher shards can each be several GB. Preserve all
            # sidecars regardless of the contents of an obsolete index.
            if shards == {"model.safetensors"} and path.match("model-*.safetensors"):
                continue
            if path.name not in weight_files:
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
                expected = {
                    name
                    for name, location in index["weight_map"].items()
                    if location == shard
                }
                if set(reader.keys()) != expected:
                    raise ValueError(f"weight index differs from shard {shard}")
                if not nf4 and targets.isdisjoint(expected):
                    # Vision-only LoRA leaves every decoder shard unchanged. Copy
                    # their original bytes without materializing or reserializing them.
                    total_bytes += sum(
                        reader.get_tensor(name).nbytes for name in expected
                    )
                    shutil.copyfile(base / shard, stage / shard)
                    continue
                metadata = reader.metadata()
                for name in reader.keys():
                    value = reader.get_tensor(name)
                    if nf4 and is_projection(name, value):
                        value = nf4_base(value)
                    if name in targets:
                        a, b = (adapter[f"{name}.lora_{letter}"] for letter in "AB")
                        if a.shape != (report["rank"], value.shape[1]) or b.shape != (
                            value.shape[0],
                            report["rank"],
                        ):
                            raise ValueError(f"invalid adapter shape for {name}")
                        value = torch.addmm(
                            value.to(dtype).float(), b, a, alpha=scale
                        ).to(dtype)
                        if not torch.isfinite(value).all():
                            raise ValueError(f"nonfinite merged weight for {name}")
                    values[name] = value
                    total_bytes += value.numel() * value.element_size()
                save_file(values, stage / shard, metadata=metadata)
        index.setdefault("metadata", {})["total_size"] = total_bytes
        if index_path.is_file():
            (stage / "model.safetensors.index.json").write_text(
                json.dumps(index, indent=2)
            )
        if any(identity(path) != old for path, old in initial.items()) or any(
            path.is_file() != (path in initial)
            for path in (index_path, base / "model.safetensors")
        ):
            raise RuntimeError("source checkpoint or adapter changed during the merge")
        publish(stage, output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("adapter_dir", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    torch.set_num_threads(min(8, torch.get_num_threads()))
    merge(args.base, args.adapter_dir, args.output)
