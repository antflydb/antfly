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

"""Compare a captured native Decider vision LoRA update trajectory with publisher BF16."""

import argparse
import functools
import hashlib
import json
import math
import os
import time
from pathlib import Path

import torch
from safetensors.torch import load_file

from check_decider_publisher import request
from check_readout_training import cross_entropy, training_records
from qualify_decider import decision_records

BLOCK = ("attn.qkv", "attn.proj", "mlp.linear_fc1", "mlp.linear_fc2")
MERGER = ("merger.linear_fc1", "merger.linear_fc2")


def targets(job, depth):
    modules = job.get("vision_modules") or ["mlp.linear_fc2"]
    layers = job.get("vision_layers", "last")
    if (
        layers not in ("last", "all")
        or depth < 1
        or not isinstance(modules, list)
        or len(set(modules)) != len(modules)
        or set(modules).difference(BLOCK + MERGER)
    ):
        raise ValueError("Invalid vision target selection")
    return [
        f"visual.blocks.{i}.{name}.weight"
        for i in range(0 if layers == "all" else depth - 1, depth)
        for name in BLOCK
        if name in modules
    ] + [f"visual.{name}.weight" for name in MERGER if name in modules]


def initialize(base, rank, initial):
    rng = torch.Generator().manual_seed(2211)
    factors = {}
    for key, weight in base.items():
        out, width = weight.shape
        if not 1 <= rank <= min(out, width) or weight.dtype != torch.bfloat16:
            raise ValueError("Expected a BF16 projection and compatible rank")
        bound = width**-0.5
        factors[key + ".lora_A"] = torch.empty(rank, width).uniform_(
            -bound, bound, generator=rng
        )
        factors[key + ".lora_B"] = torch.zeros(out, rank)
    if initial is not None:
        given = load_file(initial)
        if given.keys() != factors.keys():
            raise ValueError("Initial factor names do not match targets")
        for name, value in given.items():
            if (
                value.shape != factors[name].shape
                or value.dtype != torch.float32
                or not value.isfinite().all()
                or (name.endswith(".lora_B") and value.count_nonzero())
            ):
                raise ValueError(f"Invalid initial factor {name}")
        factors = given
    return {k: v.requires_grad_() for k, v in factors.items()}


def projections(base, factors, scale):
    # Build the same effective BF16 weights as the merged checkpoint. Keep
    # the FP32 factor graph separate so the BF16 adjoints accumulate over
    # the whole minibatch before differentiating the low-rank product.
    delta, params = {}, {}
    for key, weight in base.items():
        update = scale * (factors[key + ".lora_B"] @ factors[key + ".lora_A"])
        delta[key] = update
        matrix = weight.float() + update.detach().to(weight.device)
        params[key] = matrix.bfloat16().requires_grad_()
    return delta, params


def factor_backward(delta, params, has_images):
    grads = {}
    for name, weight in params.items():
        if weight.grad is None:
            if has_images:
                raise ValueError(f"Disconnected vision projection {name}")
            grads[name] = torch.zeros_like(delta[name])
        else:
            grads[name] = weight.grad.float().cpu()
            if not grads[name].isfinite().all():
                raise ValueError("Nonfinite projection gradient")
    torch.autograd.backward(list(delta.values()), list(grads.values()))
    return grads


def batches(rows, labels, size):
    # Boundaries count decisions, while attention must see a complete state.
    offset = 0
    batch = []
    for row in rows:
        n = len(row["questions"])
        if not n:
            raise ValueError("Empty decision state")
        start = 0
        while start < n:
            take = min(n - start, size - offset % size)
            batch.append((row, start, labels[offset : offset + take]))
            offset += take
            start += take
            if offset % size == 0:
                yield batch
                batch = []
    if offset != len(labels) or not offset:
        raise ValueError("Invalid label count")
    if batch:
        yield batch


def encode(encoder, row, path):
    chunk = encoder.encode(request(row, path))
    counts = [len(q["options"]) for q in row["questions"]]
    if len(chunk.markers) != len(counts) or list(chunk.counts) != counts:
        raise ValueError("Publisher encoding changed the decision or option count")
    return chunk


def input_id(chunk):
    # Compare the actual model inputs, independent of labels and filenames.
    digest = hashlib.sha256()
    for tensor in (chunk.input_ids, chunk.image_grid_thw, chunk.pixel_values):
        if tensor is not None:
            digest.update(str((tensor.shape, tensor.dtype)).encode())
            digest.update(tensor.contiguous().view(torch.uint8).numpy())
    return digest.digest()


def prepare_split(job, split, encoder):
    rows, labels = supervised_rows(job, split)
    path = job[split + "_file"]
    for row in rows:
        row["_input_id"] = input_id(encode(encoder, row, path))
    return rows, labels


def forward(model, params, row, path):
    from pplx_decider.model import left_pad

    chunk = encode(model.encoder, row, path)
    if input_id(chunk) != row["_input_id"]:
        raise ValueError("Vision input changed after split validation")
    inputs = {
        k: v.to(model.device)
        for k, v in left_pad([chunk], model.encoder.pad_id).items()
    }
    out = torch.func.functional_call(
        model.backbone, params, (), dict(inputs, use_cache=False)
    )
    return model.readout(out.last_hidden_state[0, chunk.markers]).double()


def supervised_rows(job, split):
    rows = decision_records(job[split + "_file"])
    if not rows or any(not row.get("questions") for row in rows):
        raise ValueError("Empty decision split or state")
    for row in rows:
        for q in row["questions"]:
            n = len(q["options"])
            target = q.get("target")
            if not 1 <= n <= 255 or (
                target is not None and (type(target) is not int or not 0 <= target < n)
            ):
                raise ValueError("Invalid decision width or target")
    return rows, training_records(job, split)


@torch.no_grad()
def evaluate(model, params, job, evaluation):
    path = job["eval_file"]
    rows, labels = evaluation
    logits = torch.cat(
        [forward(model, params, row, path).float().cpu() for row in rows]
    )
    if logits.shape != (len(labels), 255):
        raise ValueError("Invalid Decider evaluation shape")
    nll = cross_entropy(logits, labels, model.temperature)
    correct = sum(
        int(scores[: len(label["options"])].argmax()) == label["target"]
        for scores, label in zip(logits, labels, strict=True)
    )
    return dict(rows=len(labels), correct=correct, nll=float(nll)), logits


def _reference_steps(job, model, initial, *, timed=False, observe=None):
    rank, alpha = job.get("rank", 8), job.get("alpha", 16)
    scale = alpha / rank
    keys = targets(job, len(model.backbone.visual.blocks))
    base = {name: model.backbone.get_parameter(name).detach() for name in keys}
    factors = initialize(base, rank, initial)
    optimizer = torch.optim.AdamW(
        list(factors.values()), lr=job.get("learning_rate", 0.0001), weight_decay=0
    )
    if observe is not None:
        observe("initial", factors)
    path = job["train_file"]
    rows, labels = prepare_split(job, "train", model.encoder)
    if not any(row.get("image_paths") for row in rows):
        raise ValueError("Vision LoRA requires training images")
    evaluation = prepare_split(job, "eval", model.encoder)
    train_ids = {row["_input_id"] for row in rows}
    if any(row["_input_id"] in train_ids for row in evaluation[0]):
        raise ValueError("Overlapping vision training and evaluation splits")
    before, _ = evaluate(model, base, job, evaluation)
    losses = []
    active = False
    if timed:
        # Match the native training window without synchronizing each step.
        torch.cuda.synchronize(model.device)
        start_ns = time.monotonic_ns()
    for _ in range(job.get("epochs", 3)):
        for batch in batches(rows, labels, job.get("batch_size", 8)):
            optimizer.zero_grad(set_to_none=True)
            delta, params = projections(base, factors, scale)
            count = sum(len(group) for _, _, group in batch)
            total = 0.0
            images = False
            for row, start, group in batch:
                scores = forward(model, params, row, path)[start : start + len(group)]
                loss = cross_entropy(scores, group, model.temperature) * (
                    len(group) / count
                )
                if row.get("image_paths"):
                    images = True
                    # Release each decoder tape before processing the next state.
                    loss.backward()
                total += float(loss.detach())
            if not math.isfinite(total):
                raise ValueError("Nonfinite training loss")
            grads = factor_backward(delta, params, images)
            active = active or any(bool(v.count_nonzero()) for v in grads.values())
            optimizer.step()
            if any(not p.isfinite().all() for p in factors.values()):
                raise ValueError("Nonfinite adapter update")
            losses.append(total)
            if observe is not None:
                snapshot = {
                    **factors,
                    **{"grad." + k: v for k, v in grads.items()},
                    **{"grad." + k: v.grad for k, v in factors.items()},
                }
                observe(f"step-{len(losses)}", snapshot)
    if timed:
        torch.cuda.synchronize(model.device)
        elapsed = time.monotonic_ns() - start_ns
        print(
            f"training_window updates={len(losses)} elapsed_ns={elapsed} "
            f"peak_bytes={torch.cuda.max_memory_allocated(model.device)}",
            flush=True,
        )
    if not active:
        raise ValueError("No nonzero image gradients")
    _, params = projections(base, factors, scale)
    after, logits = evaluate(model, params, job, evaluation)
    if observe is not None:
        observe("eval_logits", {"logits": logits})

    report = dict(
        trainer="publisher_torch_bf16",
        backend="cuda",
        world_size=1,
        method="lora",
        target="vision",
        joint=True,
        backbone="decoder",
        target_weights=keys,
        rank=rank,
        alpha=alpha,
        projection_dtype="bf16",
        readout_dtype="bf16",
        quantization="none",
        vision_eval="training",
        teacher_weight=job.get("teacher_weight", 0.5),
        updates=len(losses),
        step_nll=losses,
        initial_eval=before,
        final_eval=after,
    )
    return report, factors


def _replay(job, initial, *, checkpoint_decoder=True):
    if (
        job.get("target") != "vision"
        or job.get("method") != "lora"
        or job.get("vision_eval", "training") != "training"
        or job.get("vision_precision", "default") != "default"
        or job.get("vision_cache_mib", 0)
        or not 0 <= job.get("teacher_weight", 0.5) <= 1
    ):
        raise ValueError(
            "Expected single-device vision LoRA with training evaluation and no native cache"
        )
    for key in ("batch_size", "rank", "epochs"):
        if type(job.get(key, 1)) is not int or job.get(key, 1) < 1:
            raise ValueError(f"Invalid {key}")
    for key in ("alpha", "learning_rate"):
        if not 0 < job.get(key, 1) < math.inf:
            raise ValueError(f"Invalid {key}")
    from pplx_decider.model import Decider
    from torch.utils.checkpoint import checkpoint

    model = Decider(Path(job["model_dir"]), fast=False)
    if model.device.type != "cuda":
        raise ValueError("Publisher BF16 training requires CUDA")
    if checkpoint_decoder:
        for block in model.backbone.language_model.layers:
            block.forward = functools.partial(
                checkpoint, block.forward, use_reentrant=False
            )
    return _reference_steps(
        job, model, initial, timed=os.getenv("ANTFLY_TRAIN_WINDOW") == "1"
    )


def compare(job, *, checkpoint_decoder=True):
    native = Path(job["output_dir"])
    report = json.loads((native / "report.json").read_text())
    if report.get("trainer") != "zig" or report.get("target") != "vision":
        raise ValueError("Expected a completed native Zig vision run")
    initial = native / "initial.safetensors"
    if not initial.is_file():
        raise ValueError("Run native training with capture_trajectory enabled")
    actual = load_file(native / "adapter_model.safetensors")
    # These options affect native placement and precision only.
    reference, factors = _replay(
        dict(job, vision_precision="default", vision_cache_mib=0),
        initial,
        checkpoint_decoder=checkpoint_decoder,
    )
    for key in ("updates", "rank", "alpha", "target_weights"):
        if report[key] != reference[key]:
            raise ValueError(f"Native and reference runs disagree on {key}")
    if not actual or actual.keys() != factors.keys():
        raise ValueError("Mismatched adapter tensors")
    worst = 0.0
    for name, tensor in actual.items():
        expected = factors[name].detach().cpu()
        if tensor.shape != expected.shape:
            raise ValueError(f"Shape mismatch for {name}")
        delta = (tensor - expected).abs().max().item()
        if not math.isfinite(delta):
            raise ValueError(f"Nonfinite comparison for {name}")
        worst = max(worst, delta)
    steps = list(zip(report["step_nll"], reference["step_nll"], strict=True))
    if len(steps) != report["updates"] or not steps:
        raise ValueError("Incomplete update trajectory")
    if any(not math.isfinite(a) or not math.isfinite(b) for a, b in steps):
        raise ValueError("Nonfinite step loss")
    return dict(
        updates=len(steps),
        max_abs_weight_error=worst,
        max_abs_step_nll_error=max(abs(a - b) for a, b in steps),
        native_step_nll=report["step_nll"],
        reference_step_nll=reference["step_nll"],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", type=Path)
    parser.add_argument(
        "--no-decoder-checkpointing",
        dest="checkpoint_decoder",
        action="store_false",
        help="Keep decoder activations through backward. Requires more GPU memory.",
    )
    args = parser.parse_args()
    # Nondeterministic SDPA backward can change the sign of tiny gradients
    # on the first AdamW step. Configure cuBLAS before creating the model.
    os.environ.setdefault("CUBLAS_WORKSPACE_CONFIG", ":4096:8")
    torch.use_deterministic_algorithms(True)
    result = compare(
        json.loads(args.job.read_text()),
        checkpoint_decoder=args.checkpoint_decoder,
    )
    print(json.dumps(result, indent=2, allow_nan=False))
