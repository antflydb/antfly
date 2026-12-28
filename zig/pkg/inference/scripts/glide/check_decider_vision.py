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

"""Independently differentiate Decider vision LoRA updates from raw images."""

import argparse
import functools
import json
import math
from pathlib import Path

import torch
from safetensors.torch import load_file

from check_decider_publisher import match_precision, request
from check_readout_training import cross_entropy, training_records
from qualify_decider import check_vision_mode, decision_records


class GradientMismatch(ValueError):
    """Valid finite tensors exceeded the per-tensor gradient limit."""


def full_precision(model, job):
    """Use PyTorch FP32 autograd without retaining 27B expanded weights."""
    from torch.utils.checkpoint import checkpoint

    torch.set_float32_matmul_precision("highest")
    model.backbone.visual.float()
    trunk = model.backbone.language_model

    # Cast frozen matrices only for the current block. Retaining every
    # expanded weight or the delta recurrence tape for every layer can
    # exhaust a GB10 on just one multi-image request.
    for layer in trunk.modules():
        for key, param in layer.named_parameters(recurse=False):
            if isinstance(layer, torch.nn.Linear) and key == "weight":
                layer.forward = lambda x, layer=layer: torch.nn.functional.linear(
                    x, layer.weight.float(), layer.bias
                )
            else:
                setattr(
                    layer, key, torch.nn.Parameter(param.float(), requires_grad=False)
                )
        for key, buffer in layer.named_buffers(recurse=False):
            if buffer.is_floating_point():
                setattr(layer, key, buffer.float())
    for block in trunk.layers:
        block.forward = functools.partial(
            checkpoint, block.forward, use_reentrant=False
        )
    head = load_file(Path(job["model_dir"]) / "readout.safetensors")["weight"]
    model.readout.weight = torch.nn.Parameter(
        head.to(model.device, torch.float32), requires_grad=False
    )


def batch_gradient(model, job, targets, *, step=1, bf16_pixels=False):
    from pplx_decider.model import left_pad

    # The reference uses no native features, logits or input gradients.
    weights = {}
    for name in targets:
        if not name.startswith("visual.") or not name.endswith(".weight"):
            raise ValueError("Expected a Decider vision projection")
        weights[name] = model.backbone.get_parameter(name).requires_grad_()
        weights[name].grad = None
    all_labels = training_records(job, "train")
    batch_size = job.get("batch_size", 8)
    batches = math.ceil(len(all_labels) / batch_size)
    if not 1 <= step <= batches * job.get("epochs", 3):
        raise ValueError("Step outside training trajectory")
    skip = ((step - 1) % batches) * batch_size
    labels = all_labels[skip : skip + batch_size]
    end = 0
    total = 0.0
    images = False
    for row in decision_records(job["train_file"]):
        if end == len(labels):
            break
        if skip >= len(row["questions"]):
            skip -= len(row["questions"])
            continue
        chunk = model.encoder.encode(request(row, job["train_file"]))
        if len(chunk.markers) != len(row["questions"]):
            raise ValueError("Invalid marker count")
        inputs = {
            key: value.to(model.device)
            for key, value in left_pad([chunk], model.encoder.pad_id).items()
        }
        if bf16_pixels and "pixel_values" in inputs:
            # The released model publishes BF16 normalized pixels to its
            # patch convolution. Keep this input boundary when widening math.
            inputs["pixel_values"] = inputs["pixel_values"].bfloat16().float()
        # Keep all questions in the forward, even across a minibatch boundary.
        selected = labels[end : end + len(chunk.markers) - skip]
        hidden = model.backbone(**inputs, use_cache=False).last_hidden_state
        logits = model.readout(
            hidden[0, chunk.markers[skip : skip + len(selected)]]
        ).double()
        skip = 0
        loss = cross_entropy(logits, selected, model.temperature) * (
            len(selected) / len(labels)
        )
        if row.get("image_paths"):
            images = True
            loss.backward()
        total += float(loss.detach())
        end += len(selected)
    if end != len(labels) or not math.isfinite(total):
        raise ValueError("Invalid loss or marker count")
    if not images:
        return total, {name: torch.zeros(p.shape) for name, p in weights.items()}
    if any(p.grad is None or not p.grad.count_nonzero() for p in weights.values()):
        raise ValueError("Image gradients disconnected from a target")
    return total, {name: p.grad.detach().float().cpu() for name, p in weights.items()}


def compare(run, report, loss, gradients, *, index=1):
    step = load_file(run / f"step-{index}.safetensors")
    before = load_file(
        run / ("initial.safetensors" if index == 1 else f"step-{index - 1}.safetensors")
    )
    scale = report["alpha"] / report["rank"]
    relative = {}
    cosine = {}

    def measure(name, ref):
        actual = step["grad." + name]
        if actual.shape != ref.shape or not math.isfinite(ref.norm()):
            raise ValueError(f"Missing or invalid reference gradient for {name}")
        if not ref.count_nonzero():
            if actual.count_nonzero():
                raise ValueError(f"Expected an exactly zero gradient for {name}")
            relative[name] = 0.0
            cosine[name] = None
            return
        if not 0 < actual.norm() < math.inf:
            raise ValueError(f"Missing or invalid native gradient for {name}")
        # Single-precision reductions on millions of small values can
        # produce a cosine above one, obscuring the size of a close match.
        a, b = actual.flatten().double(), ref.flatten().double()
        relative[name] = float((a - b).norm() / b.norm())
        cosine[name] = float((a @ b) / (a.norm() * b.norm()))

    for name, ref in gradients.items():
        measure(name, ref)
        measure(name + ".lora_B", scale * (ref @ before[name + ".lora_A"].T))
        measure(name + ".lora_A", scale * (before[name + ".lora_B"].T @ ref))
    print(
        json.dumps(
            {
                "step": index,
                "reference_loss": loss,
                "native_loss": report["step_nll"][index - 1],
                "relative_l2": relative,
                "cosine": cosine,
            }
        ),
        flush=True,
    )
    if not relative or not all(error <= 0.05 for error in relative.values()):
        raise GradientMismatch("Vision gradient relative L2 exceeds 0.05")


def check(job, precision, trajectory=False):
    from pplx_decider.model import Decider

    run = Path(job["output_dir"])
    report = json.loads((run / "report.json").read_text())
    check_vision_mode(job, report)
    if (
        report.get("target") != "vision"
        or not report.get("joint")
        or not job.get("capture_trajectory")
    ):
        raise ValueError("Expected a captured Decider vision LoRA run")
    targets = report["target_weights"]
    batches = math.ceil(len(training_records(job, "train")) / job.get("batch_size", 8))
    if (
        not targets
        or not batches
        or report.get("world_size", 1) != 1
        or report["updates"] != batches * job.get("epochs", 3)
        or len(report["step_nll"]) != report["updates"]
    ):
        raise ValueError("Expected a complete single-GPU training trajectory")
    initial = load_file(run / "initial.safetensors")
    if any(torch.count_nonzero(initial[name + ".lora_B"]) for name in targets):
        raise ValueError("Expected zero initial LoRA B factors")
    model = Decider(Path(job["model_dir"]), fast=False)
    if precision == "matched":
        match_precision(model, job)
    elif precision == "fp32":
        full_precision(model, job)
    base = (
        {name: model.backbone.get_parameter(name).detach().clone() for name in targets}
        if trajectory
        else {}
    )
    scale = report["alpha"] / report["rank"]
    active = False
    failures = []
    for index in range(1, 1 + (report["updates"] if trajectory else 1)):
        # At each step re-evaluate the publisher graph at exactly the
        # parameters under test, independently of optimizer drift.
        if index > 1:
            before = load_file(run / f"step-{index - 1}.safetensors")
            with torch.no_grad():
                for name, weight in base.items():
                    delta = before[name + ".lora_B"] @ before[name + ".lora_A"]
                    effective = (
                        weight.float() + scale * delta.to(weight.device)
                    ).bfloat16()
                    model.backbone.get_parameter(name).copy_(effective)
        loss, grads = batch_gradient(
            model, job, targets, step=index, bf16_pixels=precision == "fp32"
        )
        active = active or any(grad.count_nonzero() for grad in grads.values())
        # Steps use independent snapshots. A numerical failure on one
        # step need not hide later failures on different request shapes.
        # Malformed captures and disconnected gradients still abort.
        try:
            compare(run, report, loss, grads, index=index)
        except GradientMismatch:
            failures.append(index)
    if failures:
        raise GradientMismatch(
            f"Vision gradient relative L2 exceeds 0.05 at steps {failures}"
        )
    if not active:
        raise ValueError(
            "No image gradients checked. Use --trajectory if the first batch is text-only."
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", type=Path)
    parser.add_argument(
        "--precision",
        choices=("publisher", "matched", "fp32"),
        default="publisher",
        help="Use fp32 for native vision training, publisher for the original BF16 model (default), or matched for the older FP16 decoder control.",
    )
    parser.add_argument(
        "--trajectory",
        action="store_true",
        help="Check every update at its captured pre-step factors and report all steps over the limit",
    )
    args = parser.parse_args()
    check(json.loads(args.job.read_text()), args.precision, args.trajectory)
