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

"""Replay every native adapter gradient and AdamW update in independent CPU autograd."""

import argparse
import json
import math
from pathlib import Path

import torch
import torch.nn.functional as F
from safetensors import safe_open
from safetensors.torch import load_file

from check_readout_training import cross_entropy, training_records
from merge_reference import checkpoint_index, nf4_base


def check(job, device="cpu", local_replay=False):
    torch.set_float32_matmul_precision("highest")
    base, run = Path(job["model_dir"]), Path(job["output_dir"])
    if not (base / "joint_config.json").is_file():
        raise ValueError("expected a Decider checkpoint with joint_config.json")
    report = json.loads((run / "report.json").read_text())
    config = json.loads((base / "config.json").read_text())
    config = config.get("text_config", config)
    eps = config["rms_norm_eps"]
    layer = config["num_hidden_layers"] - 1
    prefix = "language_model"
    layer_prefix = f"{prefix}.layers.{layer}"
    targets = [
        f"{layer_prefix}.mlp.{m}.weight" for m in ("gate_proj", "up_proj", "down_proj")
    ]
    if targets != report["target_weights"] or report["method"] != job["method"]:
        raise ValueError("unexpected adapter targets or training method")
    rank, alpha = job.get("rank", 8), job.get("alpha", 16)
    if (report["rank"], report["alpha"]) != (rank, alpha):
        raise ValueError("exported rank or scaling does not match job")
    index = checkpoint_index(base)["weight_map"]

    def weight(name):
        with safe_open(base / index[name], framework="pt", device="cpu") as reader:
            return reader.get_tensor(name)

    dtype = {"f16": torch.float16, "f32": torch.float32}[
        report.get("projection_dtype", "f16")
    ]
    weights = {
        name: (
            nf4_base(weight(name))
            if job["method"] == "qlora"
            else weight(name).to(dtype)
        ).float()
        for name in targets
    }
    weights = {name: w.to(device) for name, w in weights.items()}
    pre = weight(layer_prefix + ".post_attention_layernorm.weight").float().to(device)
    final = weight(prefix + ".norm.weight").float().to(device)
    head = load_file(base / "readout.safetensors")["weight"].float().to(device)
    temperature = json.loads((base / "decision_config.json").read_text()).get(
        "temperature", 1
    )
    features = load_file(run / "features.safetensors", device=device)
    train, valid = training_records(job, "train"), training_records(job, "eval")
    active_options = max(len(row["options"]) for row in train + valid)
    params = {
        n: v.requires_grad_()
        for n, v in load_file(run / "initial.safetensors", device=device).items()
    }
    if set(params) != {f"{n}.lora_{letter}" for n in targets for letter in "AB"}:
        raise ValueError("missing or unexpected initial adapter matrices")
    for name, value in params.items():
        if name.endswith("lora_B") and value.count_nonzero():
            raise ValueError(f"expected zero-initialized B for {name}")

    def project(x, name):
        return F.linear(x, weights[name]) + (alpha / rank) * F.linear(
            F.linear(x, params[name + ".lora_A"]), params[name + ".lora_B"]
        )

    def norm(x, w):
        # Qwen3_5RMSNorm rounds the unweighted normalized value first.
        normalized = x * torch.rsqrt(x.square().mean(-1, keepdim=True) + eps)
        return normalized * (1 + w)

    def forward(x):
        h = norm(x, pre)
        gated = F.silu(project(h, targets[0])) * project(h, targets[1])
        return F.linear(
            norm(x + project(gated, targets[-1]), final), head[:active_options]
        )

    def evaluate(split, rows, key):
        scores = forward(features[split]).detach()
        loss = cross_entropy(scores.double(), rows, temperature).item()
        correct = sum(
            s[: len(r["options"])].argmax().item() == r["target"]
            for s, r in zip(scores, rows, strict=True)
        )
        metrics = report[key]
        if (
            not math.isclose(loss, metrics["nll"], abs_tol=2e-5, rel_tol=2e-5)
            or metrics["correct"] != correct
            or metrics["rows"] != len(rows)
        ):
            raise AssertionError((key, loss, correct, metrics))
        return scores

    evaluate("train", train, "initial_train")
    evaluate("eval", valid, "initial_eval")
    optimizer = torch.optim.AdamW(
        params.values(), lr=job.get("learning_rate", 0.0001), weight_decay=0
    )
    count = job.get("batch_size", 8)
    maxima = dict(loss=0.0, gradient=0.0, weight=0.0)
    checks = 0
    step = 0
    for _ in range(job.get("epochs", 3)):
        for i in range(0, len(train), count):
            rows = train[i : i + count]
            # The native masked loss reduces in FP64 and casts its seed to FP32.
            loss = cross_entropy(
                forward(features["train"][i : i + count]).double(), rows, temperature
            )
            optimizer.zero_grad(set_to_none=True)
            loss.backward()
            snapshot = load_file(run / f"step-{step + 1}.safetensors", device=device)
            reference_gradients = {name: param.grad for name, param in params.items()}
            if local_replay:
                # Isolate optimizer arithmetic from cross-backend trajectory drift.
                for name, param in params.items():
                    param.grad = snapshot["grad." + name]
            optimizer.step()
            error = abs(loss.detach().item() - report["step_nll"][step])
            if not math.isclose(
                loss.detach().item(),
                report["step_nll"][step],
                abs_tol=2e-5,
                rel_tol=2e-5,
            ):
                raise ValueError(f"step {step + 1} decision loss differs by {error}")
            maxima["loss"] = max(maxima["loss"], error)
            for name, param in params.items():
                grad = snapshot["grad." + name]
                reference_grad = reference_gradients[name]
                if step == 0 and name.endswith("lora_A"):
                    if grad.count_nonzero() or reference_grad.count_nonzero():
                        raise ValueError(f"unexpected first-step gradient for {name}")
                else:
                    if not grad.count_nonzero() or not reference_grad.count_nonzero():
                        raise ValueError(
                            f"disconnected or zero gradient at step {step + 1} for {name}"
                        )
                for kind, actual, ref in (
                    ("gradient", grad, reference_grad),
                    ("weight", snapshot[name], param.detach()),
                ):
                    torch.testing.assert_close(
                        actual,
                        ref,
                        atol=2e-5,
                        rtol=2e-4,
                        msg=lambda s: f"step {step + 1} {name} {kind}: {s}",
                    )
                    maxima[kind] = max(maxima[kind], (actual - ref).abs().max().item())
                checks += 1
                if local_replay:
                    with torch.no_grad():
                        param.copy_(snapshot[name])
            step += 1
    if step != report["updates"] or step != len(report["step_nll"]):
        raise ValueError("native and reference update counts differ")
    exported = load_file(run / "adapter_model.safetensors", device=device)
    if set(exported) != set(params):
        raise ValueError("exported adapter tensor set differs from optimizer")
    for name, value in exported.items():
        torch.testing.assert_close(value, snapshot[name], atol=0, rtol=0)
    evaluate("train", train, "final_train")
    evaluate("eval", valid, "final_eval")
    return {
        "method": job["method"],
        "model": base.name,
        "steps": step,
        "gradient_checks": checks,
        "max_absolute_error": maxima,
        "reference_device": device,
        "replay": "local_vjp_and_adam" if local_replay else "independent_trajectory",
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", type=Path)
    parser.add_argument(
        "--device", choices=("cpu", "cuda"), default="cpu", help="FP32 reference device"
    )
    parser.add_argument(
        "--local-replay",
        action="store_true",
        help="check each gradient at the exact native weights and AdamW with identical gradients",
    )
    args = parser.parse_args()
    torch.set_num_threads(min(8, torch.get_num_threads()))
    print(
        json.dumps(
            check(json.loads(args.job.read_text()), args.device, args.local_replay)
        )
    )
