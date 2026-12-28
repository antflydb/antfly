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

"""Check raw Decider prompts with publisher BF16 or a precision-matched Torch control."""

import argparse
import hashlib
import json
from pathlib import Path

import torch
from safetensors.torch import load_file, save_file

from check_readout_training import cross_entropy, training_records
from qualify_decider import decision_records


def request(row, split_file):
    questions = {}
    for i, q in enumerate(row["questions"]):
        kind = q.get("kind", "choice")
        item = {"type": kind, "instructions": q["instruction"]}
        if kind == "choice":
            item["criteria"] = {
                o["key"]: None if o["key"] == o["description"] else o["description"]
                for o in q["options"]
            }
        elif kind == "score":
            item["criteria"] = [o["description"] for o in q["options"]]
        elif kind != "noul":
            raise ValueError(kind)
        questions[str(i)] = item
    result = {"state": row.get("text", ""), "questions": questions}
    if row.get("image_paths"):
        result["images"] = [
            str(Path(split_file).parent / name) for name in row["image_paths"]
        ]
    return result


def identity(job, precision="publisher"):
    digest = hashlib.sha256()
    if precision == "matched":
        digest.update(b"nf4-v1" if job["method"] == "qlora" else b"f16-v1")
    base = Path(job["model_dir"])
    # The publisher corrected the tokenizer after creating the shard manifest.
    for name in (
        "release-manifest.json",
        "config.json",
        "joint_config.json",
        "decision_config.json",
        "tokenizer.json",
        "readout.safetensors",
    ):
        with (base / name).open("rb") as f:
            digest.update(hashlib.file_digest(f, "sha256").digest())
    for split in ("train", "eval"):
        path = Path(job[split + "_file"])
        digest.update(hashlib.sha256(path.read_bytes()).digest())
        for row in decision_records(path):
            for name in row.get("image_paths", []):
                with (path.parent / name).open("rb") as image:
                    digest.update(hashlib.file_digest(image, "sha256").digest())
    return digest.hexdigest()


def match_precision(model, job):
    """Keep the publisher's graph, using half operands and FP32 projection outputs."""
    from merge_reference import is_projection, nf4_base

    torch.backends.cuda.matmul.allow_fp16_reduced_precision_reduction = False
    torch.set_float32_matmul_precision("highest")

    class FrozenProjection(torch.autograd.Function):
        # mm(out_dtype=...) has no PyTorch derivative. Vision training
        # differentiates the input only, through the frozen decoder.
        @staticmethod
        def forward(ctx, x, weight):
            ctx.save_for_backward(weight)
            return torch.mm(x.half(), weight.T, out_dtype=torch.float32)

        @staticmethod
        def backward(ctx, grad):
            (weight,) = ctx.saved_tensors
            return torch.mm(grad.half(), weight, out_dtype=torch.float32), None

    def linear(x, layer):
        y = FrozenProjection.apply(x.reshape(-1, x.size(-1)), layer.weight)
        if layer.bias is not None:
            y = y + layer.bias
        return y.view(*x.shape[:-1], layer.out_features)

    trunk = model.backbone.language_model
    for name, layer in trunk.named_modules():
        projection = isinstance(layer, torch.nn.Linear) and is_projection(
            "language_model." + name + ".weight", layer.weight
        )
        for key, param in layer.named_parameters(recurse=False):
            if projection and key == "weight":
                weight = nf4_base(param) if job["method"] == "qlora" else param.half()
                layer.weight = torch.nn.Parameter(weight, requires_grad=False)
                layer.forward = lambda x, layer=layer: linear(x, layer)
            else:
                setattr(
                    layer, key, torch.nn.Parameter(param.float(), requires_grad=False)
                )
        for key, buffer in layer.named_buffers(recurse=False):
            if buffer.is_floating_point():
                setattr(layer, key, buffer.float())
    head = load_file(Path(job["model_dir"]) / "readout.safetensors")["weight"]
    model.readout.weight = torch.nn.Parameter(
        head.to(model.device, torch.float32), requires_grad=False
    )


def capture(jobs, output, precision="publisher"):
    from pplx_decider.model import Decider

    model = Decider(Path(jobs[0]["model_dir"]), fast=False)
    if precision == "matched":
        match_precision(model, jobs[0])
    trunk = model.backbone.language_model
    for job in jobs:
        if job["model_dir"] != jobs[0]["model_dir"]:
            raise ValueError("Capture one checkpoint per process")
        if (job["method"] == "qlora") != (jobs[0]["method"] == "qlora") or (
            precision == "publisher" and job["method"] == "qlora"
        ):
            raise ValueError("Capture QLoRA separately with --precision matched")
        tensors = {}
        for split in ("train", "eval"):
            residual, hidden, logits = [], [], []
            for row in decision_records(job[split + "_file"]):
                chunk = model.encoder.encode(request(row, job[split + "_file"]))

                def before_mlp(module, inputs):
                    residual.append(inputs[0][0, chunk.markers].float().cpu())

                def before_head(module, inputs):
                    hidden.append(inputs[0].float().cpu())

                with (
                    trunk.layers[-1].post_attention_layernorm.register_forward_pre_hook(
                        before_mlp
                    ),
                    model.readout.register_forward_pre_hook(before_head),
                ):
                    answers = model.reference_logits([chunk])[0]
                logits.extend(torch.tensor(scores) for scores in answers)
            tensors[split + "_residual"] = torch.cat(residual)
            tensors[split + "_hidden"] = torch.cat(hidden)
            tensors[split + "_logits"] = torch.nn.utils.rnn.pad_sequence(
                logits, batch_first=True
            )
        path = output / (identity(job, precision) + ".safetensors")
        save_file(tensors, path)
        print(path, flush=True)


def adapter_tail(job, report, head):
    """Return the last MLP and decision head with differentiable FP32 adapters."""
    from safetensors import safe_open
    from torch.nn import functional as F
    from merge_reference import checkpoint_index, nf4_base

    base = Path(job["model_dir"])
    config = json.loads((base / "config.json").read_text())["text_config"]
    index = checkpoint_index(base)["weight_map"]
    gate, up, down = report["target_weights"]

    def load(name):
        with safe_open(base / index[name], framework="pt", device="cpu") as reader:
            return reader.get_tensor(name).float()

    def projection(name):
        weight = load(name)
        if job["method"] == "qlora":
            return nf4_base(weight).float()
        if report["projection_dtype"] == "f16":
            return weight.half().float()
        return weight

    weights = {name: projection(name) for name in (gate, up, down)}
    pre = 1 + load(gate.split(".mlp.")[0] + ".post_attention_layernorm.weight")
    final = 1 + load("language_model.norm.weight")
    scale = job["alpha"] / job["rank"]

    def norm(x, weight):
        return F.rms_norm(x, (weight.numel(),), weight, config["rms_norm_eps"])

    def forward(x, params):
        def project(values, name):
            a, b = (params[name + ".lora_" + suffix] for suffix in "AB")
            return F.linear(values, weights[name]) + scale * F.linear(
                F.linear(values, a), b
            )

        h = norm(x, pre)
        gated = F.silu(project(h, gate)) * project(h, up)
        return F.linear(norm(x + project(gated, down), final), head)

    return forward


def gradient_errors(reference, actual):
    if not reference or reference.keys() != actual.keys():
        raise ValueError("Gradient tensor sets differ")
    relative = {}
    for name, grad in reference.items():
        other = actual[name]
        if grad is None or other is None or grad.shape != other.shape:
            raise ValueError(f"Missing or mismatched gradient for {name}")
        delta, scale = (grad - other).norm(), grad.norm()
        if not torch.isfinite(delta) or not torch.isfinite(scale):
            raise ValueError(f"Non-finite gradient for {name}")
        relative[name] = float(delta / scale.clamp_min(1e-12))
    return relative


def _gradient_summary(forward, params, gradients, batch, rows, temp, precision):
    def differentiate(features, seed=None):
        weights = {
            name: value.detach().requires_grad_() for name, value in params.items()
        }
        scores = forward(features, weights)
        if seed is None:
            loss = cross_entropy(scores.double(), rows, temp)
            (seed,) = torch.autograd.grad(loss, scores)
        scores.backward(seed)
        return {name: p.grad for name, p in weights.items()}, seed

    # Change only the backbone features. Both checks start from the same
    # pre-update parameters, label distribution and temperature.
    ref_gradients, ref_seed = differentiate(batch["reference"])
    relative = gradient_errors(ref_gradients, gradients)
    native_gradients, native_seed = differentiate(batch["native"])
    control = gradient_errors(native_gradients, gradients)
    summary = {
        "max_gradient_relative_l2": max(relative.values()),
        "same_features_gradient_relative_l2": max(control.values()),
    }
    matched_features = batch.get("matched")
    if matched_features is not None:
        matched_gradients, matched_seed = differentiate(matched_features)
        summary["torch_precision_gradient_relative_l2"] = max(
            gradient_errors(ref_gradients, matched_gradients).values()
        )
        summary["matched_gradient_relative_l2"] = max(
            gradient_errors(matched_gradients, gradients).values()
        )
    elif precision == "matched":
        matched_features, matched_seed = batch["reference"], ref_seed
    if matched_features is not None:
        # Reuse the logit gradient computed on the native features to
        # isolate changes in the derivative of the trainable layers.
        fixed, _ = differentiate(matched_features, native_seed)
        summary["matched_fixed_seed_gradient_relative_l2"] = max(
            gradient_errors(fixed, gradients).values()
        )
        summary["matched_seed_relative_l2"] = gradient_errors(
            {"logits": matched_seed}, {"logits": native_seed}
        )["logits"]
    return summary, control, relative


def check(
    job, reference, precision="publisher", *, matched_reference=None, trajectory=False
):
    if matched_reference is not None and precision != "publisher":
        raise ValueError("Compare precision using a BF16 publisher reference")
    if job.get("target") == "vision":
        raise ValueError("Run check_decider_vision.py for vision LoRA gradients")
    if job["method"] not in ("lora", "readout") and not (
        precision == "matched" and job["method"] == "qlora"
    ):
        raise ValueError(
            "The publisher backbone is dense. Use the NF4 trajectory replay for QLoRA."
        )
    base, run = Path(job["model_dir"]), Path(job["output_dir"])
    report = json.loads((run / "report.json").read_text())
    native = load_file(run / "features.safetensors")
    publisher = load_file(reference / (identity(job, precision) + ".safetensors"))
    rows = {s: training_records(job, s) for s in ("train", "eval")}
    temp = json.loads((base / "decision_config.json").read_text())["temperature"]
    head = load_file(base / "readout.safetensors")["weight"].float()
    if job["method"] == "readout":
        key = "hidden"

        def forward(x, p):
            return x @ p["weight"].T

        final = load_file(run / "readout.safetensors")
        initial = {"weight": head}
    else:
        key = "residual"
        forward = adapter_tail(job, report, head)
        initial = load_file(run / "initial.safetensors")
        final = load_file(run / "adapter_model.safetensors")

    features = {"native": native["train"], "reference": publisher["train_" + key]}
    if matched_reference is not None:
        matched = load_file(
            matched_reference / (identity(job, "matched") + ".safetensors")
        )
        features["matched"] = matched["train_" + key]

    # Batches split the ordered list of supervised questions, including
    # partial requests and the shorter final batch of every epoch.
    n = len(rows["train"])
    size = job["batch_size"]
    updates = report["updates"]
    if size < 1 or n == 0 or updates < 1:
        raise ValueError("Expected nonempty training batches")
    if any(x.shape != native["train"].shape or len(x) != n for x in features.values()):
        raise ValueError("Training feature shapes differ")
    batches = (n + size - 1) // size
    if trajectory and updates != batches * job.get("epochs", 3):
        raise ValueError("Incomplete training trajectory")
    summary = {"precision": precision}
    if trajectory:
        summary["steps"] = []
    control, relative = {}, {}
    for step in range(1 if trajectory else updates, updates + 1):
        snapshot = load_file(run / f"step-{step}.safetensors")
        previous = (
            load_file(run / f"step-{step - 1}.safetensors") if step > 1 else initial
        )
        params = {name: previous[name] for name in initial}
        gradients = {
            name: snapshot["gradient" if key == "hidden" else "grad." + name]
            for name in initial
        }
        start = ((step - 1) % batches if trajectory else batches - 1) * size
        end = min(start + size, n)
        metrics, local, reference_errors = _gradient_summary(
            forward,
            params,
            gradients,
            {key: x[start:end] for key, x in features.items()},
            rows["train"][start:end],
            temp,
            precision,
        )
        if trajectory:
            summary["steps"].append(dict(step=step, start=start, end=end, **metrics))
        for metric, value in metrics.items():
            summary[metric] = max(summary.get(metric, 0.0), value)
        for worst, errors in ((control, local), (relative, reference_errors)):
            for name, error in errors.items():
                worst[name] = max(worst.get(name, 0.0), error)

    for stage in ("initial", "final"):
        errors, flips = [], 0
        for split in rows:
            x = publisher[split + "_" + key]
            raw = (
                publisher[split + "_logits"]
                if stage == "initial"
                else forward(x, final)
            )
            actual = forward(native[split], initial if stage == "initial" else final)
            for ref, got, row in zip(raw, actual, rows[split], strict=True):
                width = len(row["options"])
                want, have = [
                    (v[:width].double() / temp).softmax(0) for v in (ref, got)
                ]
                error = (want - have).abs().max()
                if not torch.isfinite(error):
                    raise ValueError("Non-finite decision probability")
                errors.append(float(error))
                flips += int(want.argmax() != have.argmax())
        summary[stage] = dict(rows=len(errors), flips=flips, max_dprob=max(errors))
    print(json.dumps(summary), flush=True)
    if not all(v <= 0.05 for v in control.values()):
        raise ValueError(f"Gradient control relative L2 exceeds 0.05: {control}")
    if not all(v <= 0.05 for v in relative.values()):
        raise ValueError(f"Publisher gradient relative L2 exceeds 0.05: {relative}")
    for stage in ("initial", "final"):
        if summary[stage]["flips"] or not summary[stage]["max_dprob"] <= 0.05:
            raise ValueError(f"Publisher probability or winner mismatch at {stage}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("capture", "check"))
    parser.add_argument("reference", type=Path)
    parser.add_argument("jobs", type=Path, nargs="+")
    parser.add_argument(
        "--precision", choices=("publisher", "matched"), default="publisher"
    )
    parser.add_argument(
        "--matched-reference",
        type=Path,
        help="also measure the BF16 vs matched Torch feature gradient gap during a publisher check",
    )
    parser.add_argument(
        "--trajectory",
        action="store_true",
        help="Check all updates at their captured pre-step weights (default last update)",
    )
    args = parser.parse_args()
    if args.trajectory and args.action != "check":
        parser.error("--trajectory requires check")
    if args.matched_reference is not None and (
        args.action != "check" or args.precision != "publisher"
    ):
        parser.error("--matched-reference requires check with --precision publisher")
    jobs = [json.loads(path.read_text()) for path in args.jobs]
    if args.action == "capture":
        args.reference.mkdir(exist_ok=True, parents=True)
        capture(jobs, args.reference, args.precision)
    else:
        for job in jobs:
            check(
                job,
                args.reference,
                args.precision,
                matched_reference=args.matched_reference,
                trajectory=args.trajectory,
            )
