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

"""Fine-tune GLiDE vision encoder projections on end-to-end decision loss."""

import argparse
from contextlib import contextmanager
import ctypes
from dataclasses import dataclass
from functools import partial
import hashlib
import inspect
import io
import json
import math
import os
from pathlib import Path
import re
import sys
import tempfile
from unittest.mock import patch

import numpy as np
from PIL import Image
import safetensors
from safetensors.torch import load_file, save_file
import torch
from torch.nn import functional as F
from torch.utils.checkpoint import checkpoint


# Linear projections of the vision tower, named as in the checkpoint. Block
# modules follow vision_layers. The merger maps the tower output to the decoder.
VISION_MODULES = (
    "attn.qkv",
    "attn.proj",
    "mlp.linear_fc1",
    "mlp.linear_fc2",
    "merger.linear_fc1",
    "merger.linear_fc2",
)
DEFAULT_VISION_MODULES = ("mlp.linear_fc2",)


@dataclass
class Example:
    text: str
    instruction: str
    criteria: dict
    target: int
    paths: tuple
    identity: bytes | None = None


def read_examples(path):
    path = Path(path)
    examples = []
    if path.stat().st_size > 64 * 1024**2:
        raise ValueError(f"training split exceeds 64 MiB: {path}")
    # Match the native trainer, which separates rows at CR and LF only. Raw
    # U+2028, U+2029 and U+0085 are legal inside JSON strings.
    lines = re.split(r"\r\n|\r|\n", path.read_text(encoding="utf-8"))
    for number, line in enumerate(lines, 1):
        if not line.strip():
            continue
        row = json.loads(line)
        if not isinstance(row, dict) or row.keys() - {
            "text",
            "image_paths",
            "instruction",
            "options",
            "target",
        }:
            raise ValueError(f"unexpected training example fields at {path}:{number}")
        text = row.get("text", "")
        images = row.get("image_paths", [])
        options = row.get("options")
        location = f"{path}:{number}"
        if (
            not isinstance(images, list)
            or len(images) > 8
            or any(not isinstance(x, str) or not x for x in images)
        ):
            raise ValueError(f"invalid image_paths at {location}")
        if not isinstance(text, str) or (not text and not images):
            raise ValueError(f"missing text and image evidence at {location}")
        if not isinstance(row.get("instruction"), str) or not row["instruction"]:
            raise ValueError(f"missing instruction at {location}")
        if not isinstance(options, list) or not 2 <= len(options) <= 255:
            raise ValueError(f"expected 2 to 255 ordered options at {location}")
        if type(row.get("target")) is not int or not 0 <= row["target"] < len(options):
            raise ValueError(f"target outside option range at {location}")
        criteria = {}
        for option in options:
            key, description = option["key"], option["description"]
            if (
                not isinstance(key, str)
                or not key
                or key in criteria
                or not isinstance(description, str)
            ):
                raise ValueError(f"invalid option at {path}:{number}")
            criteria[key] = description
        examples.append(
            Example(
                text,
                row["instruction"],
                criteria,
                row["target"],
                tuple(path.parent / name for name in images),
            )
        )
    if not examples:
        raise ValueError(f"empty training split: {path}")
    return examples


def prepare(model, row):
    from glide.images import image_inputs, smart_resize
    from glide.prompt import options_for

    visual = []
    for path in row.paths:
        with path.open("rb") as stream:
            data = stream.read(64 * 1024**2 + 1)
        if len(data) > 64 * 1024**2:
            raise ValueError(f"image exceeds 64 MiB: {path}")
        with Image.open(io.BytesIO(data)) as image:
            if (
                image.format not in {"PNG", "JPEG", "WEBP", "GIF", "TIFF", "BMP"}
                or image.width * image.height > 32 * 1024**2
            ):
                raise ValueError(f"unsupported image format or dimensions: {path}")
            patch_size, temporal, merge = model._patch
            factor = patch_size * merge
            limits = {"min_pixels": 64 * factor**2, "max_pixels": 1024 * factor**2}
            height, width = smart_resize(
                image.height, image.width, factor=factor, **limits
            )
            if height * width > limits["max_pixels"]:
                raise ValueError(
                    f"image exceeds 1024 visual tokens after resize: {path}"
                )
            visual.append(
                image_inputs(
                    image.convert("RGB"),
                    patch=patch_size,
                    temporal=temporal,
                    merge=merge,
                    **limits,
                )
            )
    question = {
        "type": "choice",
        "instructions": row.instruction,
        "criteria": row.criteria,
    }
    prompt = model.prompter.text(
        row.text, question, options_for(question), [count for _, _, count in visual]
    )
    ids = model.tokenizer(prompt, add_special_tokens=False)["input_ids"]
    if len(ids) + 8 > model.max_len:
        raise ValueError("training prompt exceeds the model context length")
    digest = hashlib.sha256(np.asarray(ids, dtype="<i4").tobytes())
    for pixels, grid, _ in visual:
        digest.update(np.asarray(grid, dtype="<i8").tobytes())
        digest.update(memoryview(pixels).cast("B"))
    return ids, visual, digest.digest()


def validate_splits(model, training, evaluation):
    # Pixels are reconstructed per row to keep host memory independent of split size.
    training_ids = set()
    for rows in (training, evaluation):
        for row in rows:
            _, _, identity = prepare(model, row)
            if rows is training:
                training_ids.add(identity)
            elif identity in training_ids:
                raise ValueError(
                    "training and evaluation contain the same tokenized prompt and image patches"
                )
            row.identity = identity


class VisionAdapter(torch.nn.Module):
    def __init__(self, base, rank, alpha, seed=0):
        super().__init__()
        if rank > min(base.weight.shape):
            raise ValueError("adapter rank exceeds the target dimensions")
        self.base = base
        self.scale = alpha / rank
        self.capture_gradient = False
        self.dense_gradient = None
        self.a = torch.nn.Parameter(
            torch.empty(
                rank, base.in_features, dtype=torch.float32, device=base.weight.device
            )
        )
        self.b = torch.nn.Parameter(
            torch.zeros(
                base.out_features, rank, dtype=torch.float32, device=base.weight.device
            )
        )
        generator = torch.Generator(device=self.a.device).manual_seed(seed)
        torch.nn.init.kaiming_uniform_(self.a, a=math.sqrt(5), generator=generator)

    def forward(self, x):
        # Train against the same BF16 effective weight consumed by the merged checkpoint.
        weight = torch.addmm(
            self.base.weight.float(), self.b, self.a, alpha=self.scale
        ).to(self.base.weight.dtype)
        if self.capture_gradient and weight.requires_grad:
            weight.register_hook(self.capture_dense_gradient)
        return F.linear(x, weight, self.base.bias)

    def capture_dense_gradient(self, gradient):
        # Each row's seeded loss already includes the minibatch denominator.
        if self.dense_gradient is None:
            self.dense_gradient = gradient.detach().float()
        else:
            self.dense_gradient.add_(gradient.detach())


class Readout(torch.nn.Module):
    """Score the BF16 hidden state in FP32, as the native serving readout does.

    A BF16 product rounds logits near 10 to steps of 1/16, which hides
    small adapter updates from the loss and the reported metrics. The
    publisher also rounds a natively tuned FP32 readout to BF16 on load.
    """

    def __init__(self, weight):
        super().__init__()
        self.register_buffer("weight", weight, persistent=False)

    def forward(self, hidden):
        return F.linear(hidden.float(), self.weight)


class CheckpointedLayer(torch.nn.Module):
    def __init__(self, layer):
        super().__init__()
        self.layer = layer

    def forward(self, hidden, **kwargs):
        if torch.is_grad_enabled() and hidden.requires_grad:
            return checkpoint(self.layer, hidden, use_reentrant=False, **kwargs)
        return self.layer(hidden, **kwargs)


@contextmanager
def publisher_checkpoint(base):
    # The publisher expects an index even for a consolidated SafeTensors file.
    single = base / "model.safetensors"
    if not single.is_file():
        yield base
        return
    with tempfile.TemporaryDirectory() as temp:
        view = Path(temp)
        for path in base.iterdir():
            if path.name != "model.safetensors.index.json":
                (view / path.name).symlink_to(
                    path.resolve(), target_is_directory=path.is_dir()
                )
        with safetensors.safe_open(single, framework="pt", device="cpu") as reader:
            index = {"weight_map": dict.fromkeys(reader.keys(), single.name)}
        (view / "model.safetensors.index.json").write_text(json.dumps(index))
        yield view


def load_model(base):
    from glide import Glide

    with publisher_checkpoint(base) as source:
        # On unified-memory GPUs, pread keeps the file mapping outside the process's RSS.
        reader = safetensors.safe_open
        if "backend" in inspect.signature(reader).parameters:
            reader = partial(reader, backend="pread")
        with patch.object(safetensors, "safe_open", reader):
            return Glide.from_pretrained(
                str(source), device="cuda", dtype=torch.bfloat16, vision=True
            )


def decision(model, row):
    from glide.model import left_pad

    ids, visual, actual = prepare(model, row)
    if actual != row.identity:
        raise ValueError("training image or prompt changed during the job")
    tokens, mask = left_pad([ids], model.pad_id, model.device)
    media = {}
    if visual:
        patches, grids, _ = zip(*visual)
        media["pixel_values"] = torch.from_numpy(np.concatenate(patches)).to(
            model.device
        )
        media["image_grid_thw"] = torch.tensor(grids, device=model.device)
    logits = model.network(tokens, mask, **media)[0, : len(row.criteria)].float()
    scaled = logits / model.temperature
    loss = torch.logsumexp(scaled, dim=0) - scaled[row.target]
    if not loss.isfinite().item():
        raise FloatingPointError("nonfinite vision training loss")
    return loss, logits


@torch.no_grad()
def evaluate(model, rows):
    total, correct = 0.0, 0
    for row in rows:
        loss, logits = decision(model, row)
        total += loss.item()
        correct += int(logits.argmax().item() == row.target)
    return {"nll": total / len(rows), "correct": correct, "rows": len(rows)}


def vision_modules(job):
    names = job.get("vision_modules") or list(DEFAULT_VISION_MODULES)
    if (
        not isinstance(names, list)
        or any(name not in VISION_MODULES for name in names)
        or len(set(names)) != len(names)
    ):
        raise ValueError(
            f"vision_modules must be distinct names from {', '.join(VISION_MODULES)}"
        )
    return [name for name in VISION_MODULES if name in names]


def install_adapters(visual, vision_layers, modules, rank, alpha, capture):
    blocks = visual.blocks
    if not blocks:
        raise ValueError("the vision tower has no encoder blocks")
    indices = range(len(blocks)) if vision_layers == "all" else [len(blocks) - 1]
    paths = [
        f"blocks.{index}.{name}"
        for index in indices
        for name in modules
        if not name.startswith("merger.")
    ]
    paths += [name for name in modules if name.startswith("merger.")]
    adapters = {}
    for seed, path in enumerate(paths):
        owner, _, leaf = path.rpartition(".")
        parent = visual.get_submodule(owner)
        adapter = VisionAdapter(getattr(parent, leaf), rank, alpha, seed)
        adapter.capture_gradient = capture
        setattr(parent, leaf, adapter)
        adapters[f"model.visual.{path}.weight"] = adapter
    return adapters


def snapshot(path, adapters, gradients=False):
    data = {}
    for target, adapter in adapters.items():
        for suffix, param in (("A", adapter.a), ("B", adapter.b)):
            key = f"{target}.lora_{suffix}"
            data[key] = param.detach().cpu().contiguous()
            if gradients:
                data[f"grad.{key}"] = param.grad.detach().cpu().contiguous()
        if gradients:
            # A text-only batch has a zero cotangent for the entire vision tower.
            data["grad." + target] = (
                adapter.dense_gradient.cpu()
                if adapter.dense_gradient is not None
                else torch.zeros_like(
                    adapter.base.weight, dtype=torch.float32, device="cpu"
                )
            )
    save_file(data, path)


def publish(stage, destination):
    if sys.platform.startswith("linux"):
        # RENAME_NOREPLACE also protects a destination created during a long run.
        libc = ctypes.CDLL(None, use_errno=True)
        if libc.renameat2(-100, os.fsencode(stage), -100, os.fsencode(destination), 1):
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err), str(destination))
    elif os.name == "nt":
        stage.rename(destination)
    else:
        raise OSError("exclusive publication is unavailable on this CUDA host")


def train(job):
    if job.get("target") != "vision" or job.get("method") != "lora":
        raise ValueError(
            'the vision training preset requires target "vision" and method "lora"'
        )
    vision_layers = job.get("vision_layers", "last")
    if vision_layers not in ("last", "all"):
        raise ValueError('vision_layers must be "last" or "all"')
    modules = vision_modules(job)
    rank, alpha = job.get("rank", 8), job.get("alpha", 16)
    epochs, batch_size = job.get("epochs", 3), job.get("batch_size", 8)
    rate = job.get("learning_rate", 1e-4)
    if any(type(x) is not int or x < 1 for x in (rank, epochs, batch_size)) or any(
        type(x) not in (float, int) or not math.isfinite(x) or x <= 0
        for x in (alpha, rate)
    ):
        raise ValueError(
            "rank, epochs, batch size, alpha and learning rate must be positive and finite"
        )
    base = Path(job["model_dir"]).resolve()
    if not base.is_dir():
        raise ValueError(f"expected a local GLiDE checkpoint directory: {base}")
    output = Path(job["output_dir"])
    if output.exists():
        raise FileExistsError(output)
    training, evaluation = (
        read_examples(job["train_file"]),
        read_examples(job["eval_file"]),
    )
    if not any(row.paths for row in training):
        raise ValueError(
            "vision training requires a training example containing an image"
        )
    if not torch.cuda.is_available():
        raise RuntimeError("vision training requires CUDA PyTorch")
    torch.set_float32_matmul_precision("highest")
    model = load_model(base)
    net = model.network
    if not model.vision or not net.recurrence:
        raise ValueError(
            "vision training requires the GLiDE recurrent decoder and vision tower"
        )
    net.eval().requires_grad_(False)
    capture = job.get("capture_trajectory", False)
    if capture:
        # The memory-efficient attention backward differs by a few percent
        # between runs. The math kernel is reproducible, so a captured
        # trajectory can be replayed. Its memory grows with the squared length.
        torch.backends.cuda.enable_flash_sdp(False)
        torch.backends.cuda.enable_mem_efficient_sdp(False)
    adapters = install_adapters(
        net.visual, vision_layers, modules, rank, alpha, capture
    )
    net.readout = Readout(
        load_file(base / "readout.safetensors")["weight"].to(
            model.device, torch.float32
        )
    )
    if vision_layers == "all":
        for index, block in enumerate(net.visual.blocks):
            net.visual.blocks[index] = CheckpointedLayer(block)
    for index, layer in enumerate(net.backbone.layers):
        net.backbone.layers[index] = CheckpointedLayer(layer)
    validate_splits(model, training, evaluation)
    factors = [
        param for adapter in adapters.values() for param in (adapter.a, adapter.b)
    ]
    optimizer = torch.optim.AdamW(factors, lr=rate, weight_decay=0)
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        stage = Path(tmp) / "run"
        stage.mkdir()
        if capture:
            snapshot(stage / "initial.safetensors", adapters)
        initial_train = evaluate(model, training)
        initial_eval = evaluate(model, evaluation)
        losses = []
        for _ in range(epochs):
            for start in range(0, len(training), batch_size):
                batch = training[start : start + batch_size]
                optimizer.zero_grad(set_to_none=True)
                total = 0.0
                for row in batch:
                    loss, _ = decision(model, row)
                    total += loss.detach().item()
                    if row.paths:
                        (loss / len(batch)).backward()
                # Text-only rows are independent of both factors. Explicit zeros
                # let AdamW advance the same trajectory for every optimizer batch.
                for param in factors:
                    if param.grad is None:
                        if any(row.paths for row in batch):
                            raise RuntimeError(
                                "vision adapter disconnected from decision loss"
                            )
                        param.grad = torch.zeros_like(param)
                    if not torch.isfinite(param.grad).all().item():
                        raise FloatingPointError("nonfinite vision adapter gradient")
                optimizer.step()
                if not all(torch.isfinite(p).all().item() for p in factors):
                    raise FloatingPointError("nonfinite vision adapter weights")
                losses.append(total / len(batch))
                if capture:
                    snapshot(
                        stage / f"step-{len(losses)}.safetensors",
                        adapters,
                        gradients=True,
                    )
                    for adapter in adapters.values():
                        adapter.dense_gradient = None
        final_train = evaluate(model, training)
        final_eval = evaluate(model, evaluation)
        snapshot(stage / "adapter_model.safetensors", adapters)
        report = {
            "backend": "cuda",
            "trainer": "pytorch",
            "method": "lora",
            "target": "vision",
            "backbone": "decoder",
            "vision_layers": vision_layers,
            "vision_modules": modules,
            "target_weights": list(adapters),
            "rank": rank,
            "alpha": alpha,
            "projection_dtype": "bf16",
            "readout_dtype": "f32",
            "quantization": "none",
            "updates": len(losses),
            "step_nll": losses,
            "initial_train": initial_train,
            "initial_eval": initial_eval,
            "final_train": final_train,
            "final_eval": final_eval,
        }
        if capture:
            report["attention_kernel"] = "math"
            report["trajectory_dense_gradient"] = (
                "BF16 effective-weight cotangent per image row, summed in FP32 over the mean batch loss"
            )
        (stage / "report.json").write_text(
            json.dumps(report, indent=2, allow_nan=False) + "\n"
        )
        publish(stage, output)
    print(
        f"GLiDE CUDA vision LoRA, {len(losses)} updates, train NLL "
        f"{initial_train['nll']:.5f} -> {final_train['nll']:.5f}, eval NLL "
        f"{initial_eval['nll']:.5f} -> {final_eval['nll']:.5f}"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("job", nargs="?", type=Path)
    source.add_argument("--job-json")
    args = parser.parse_args()
    train(json.loads(args.job.read_text() if args.job else args.job_json))
