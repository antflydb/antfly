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

"""Benchmark a text routing job with the checkpoint's PyTorch backbone and fused CUDA AdamW."""

import argparse
import json
import time
from importlib import metadata
from pathlib import Path

import torch
from safetensors.torch import load_file, save_file
from torch.nn import functional as F

from capture_reference import import_reference
from check_readout_training import records


def clock():
    torch.cuda.synchronize()
    return time.perf_counter()


def features(model, rows, batch_size):
    from glide.model import left_pad

    texts = []
    for row in rows:
        choice = {
            "type": "choice",
            "instructions": row["instruction"],
            "criteria": {item["key"]: item["description"] for item in row["options"]},
        }
        entries, _ = model._prepare(
            {"state": row["text"], "questions": {"route": choice}}
        )
        texts.append(entries[0][3])
    ids = model.tokenizer(texts, add_special_tokens=False)["input_ids"]
    order = sorted(range(len(ids)), key=lambda i: len(ids[i]))
    pooled = [None] * len(ids)
    with torch.no_grad():
        for start in range(0, len(order), batch_size):
            batch = order[start : start + batch_size]
            tokens, mask = left_pad([ids[i] for i in batch], model.pad_id, model.device)
            hidden = model.network(tokens, mask).float()
            for i, vector in zip(batch, hidden.unbind(), strict=True):
                pooled[i] = vector
        result = torch.stack(pooled)
    if not torch.isfinite(result).all():
        raise ValueError("nonfinite frozen features")
    return result, sum(map(len, ids))


def metrics(x, y, weight, options, temperature):
    with torch.no_grad():
        scores = (x @ weight.T)[:, :options] / temperature
        return {
            "nll": F.cross_entropy(scores, y).item(),
            "correct": (scores.argmax(1) == y).sum().item(),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "job", type=Path, help="native routing job JSON with a fresh output directory"
    )
    parser.add_argument("--dtype", choices=["fp16", "bf16"], required=True)
    parser.add_argument("--feature-batch", type=int, default=24)
    parser.add_argument(
        "--active-readout",
        action="store_true",
        help="train only the rows used by the fixture and export the complete readout",
    )
    parser.add_argument(
        "--cpu-threads",
        type=int,
        help="override the default PyTorch intra-op thread count",
    )
    args = parser.parse_args()
    cfg = json.loads(args.job.read_text())
    model_dir, output = Path(cfg["model_dir"]), Path(cfg["output_dir"])
    epochs, batch = cfg.get("epochs", 3), cfg.get("batch_size", 8)
    if min(epochs, batch, args.feature_batch) < 1 or (
        args.cpu_threads is not None and args.cpu_threads < 1
    ):
        parser.error("batch sizes, epoch count and thread count must be positive")
    if cfg.get("capture_trajectory") or output.exists():
        parser.error(
            "timing requires capture_trajectory disabled and a fresh output directory"
        )
    if args.cpu_threads is not None:
        torch.set_num_threads(args.cpu_threads)
    torch.set_float32_matmul_precision("highest")
    glide, _ = import_reference(model_dir)
    dtype = {"bf16": torch.bfloat16, "fp16": torch.float16}[args.dtype]
    started = time.perf_counter()
    model = glide.Glide.from_pretrained(
        str(model_dir), device="cuda", dtype=dtype, vision=False
    )
    model.network.readout = (
        torch.nn.Identity()
    )  # Return the same pooled row the serving readout consumes.
    initial = load_file(model_dir / "readout.safetensors")["weight"].float().cuda()
    loaded = clock()
    train, validation = records(cfg["train_file"]), records(cfg["eval_file"])
    counts = {len(r["options"]) for r in train + validation}
    if not train or not validation or len(counts) != 1:
        parser.error(
            "this routing benchmark requires nonempty splits with a common active-option count"
        )
    options = counts.pop()
    x, train_tokens = features(model, train, args.feature_batch)
    v, eval_tokens = features(model, validation, args.feature_batch)
    extracted = clock()
    y = torch.tensor([r["target"] for r in train], device="cuda")
    ey = torch.tensor([r["target"] for r in validation], device="cuda")
    temperature = float(model.config.get("temperature", 1.0))
    trained_rows = options if args.active_readout else len(initial)
    before = {
        "train": metrics(x, y, initial[:trained_rows], options, temperature),
        "eval": metrics(v, ey, initial[:trained_rows], options, temperature),
    }
    weight = initial[:trained_rows].clone().requires_grad_()
    optimizer = torch.optim.AdamW(
        [weight], lr=cfg.get("learning_rate", 0.0001), weight_decay=0, fused=True
    )
    losses = []
    updates_start = clock()
    for _ in range(epochs):
        for i in range(0, len(x), batch):
            optimizer.zero_grad(set_to_none=True)
            scores = (x[i : i + batch] @ weight.T)[:, :options] / temperature
            loss = F.cross_entropy(scores, y[i : i + batch])
            loss.backward()
            optimizer.step()
            losses.append(loss.detach())
    updated = clock()
    output.mkdir()
    full_weight = weight.detach()
    if trained_rows < len(initial):
        full_weight = torch.cat((full_weight, initial[trained_rows:]))
    save_file({"weight": full_weight.cpu()}, output / "readout.safetensors")
    reloaded = load_file(output / "readout.safetensors")["weight"].cuda()
    if not torch.equal(full_weight, reloaded) or not torch.equal(
        initial[options:], reloaded[options:]
    ):
        raise ValueError("readout verification failed")
    after = {
        "train": metrics(x, y, reloaded[:trained_rows], options, temperature),
        "eval": metrics(v, ey, reloaded[:trained_rows], options, temperature),
    }
    if (
        not torch.isfinite(torch.stack(losses)).all()
        or after["train"]["nll"] >= before["train"]["nll"]
    ):
        raise ValueError("expected finite losses and improved routing train NLL")
    versions = {}
    for name in (
        "torch",
        "transformers",
        "flash-linear-attention",
        "fla-core",
        "causal-conv1d",
    ):
        try:
            versions[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            versions[name] = None
    result = {
        "dtype": args.dtype,
        "feature_batch": args.feature_batch,
        "torch_threads": torch.get_num_threads(),
        "optimizer_rows": len(weight),
        "load_s": loaded - started,
        "feature_s": extracted - loaded,
        "update_s": updated - updates_start,
        "updates": len(losses),
        "train_tokens": train_tokens,
        "eval_tokens": eval_tokens,
        "initial": before,
        "final": after,
        "versions": versions,
    }
    (output / "report.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
