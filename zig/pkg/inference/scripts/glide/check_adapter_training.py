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
import subprocess
import tempfile
from pathlib import Path

import torch
import torch.nn.functional as F
from safetensors import safe_open
from safetensors.torch import load_file

from check_readout_training import cross_entropy, records, serving_prompts
from merge_adapter import checkpoint_index, merge, nf4_base


def publisher_gradient(merged, run, job, weights, prefix, step, temperature):
    """Differentiate a raw-text decision through the publisher model at the last native step."""
    from contextlib import ExitStack
    from capture_reference import import_reference

    publisher, _ = import_reference(merged)
    from glide.model import left_pad

    torch.set_float32_matmul_precision("highest")
    model = publisher.Glide.from_pretrained(
        str(merged), device="cuda", dtype=torch.float32, vision=False
    )
    model.network.eval().requires_grad_(False)
    trunk = model.network.model if prefix == "model" else model.network.backbone
    state = load_file(
        run / (f"step-{step - 1}.safetensors" if step > 1 else "initial.safetensors")
    )
    expected = load_file(run / f"step-{step}.safetensors")
    params = {}
    train = records(job["train_file"])
    size = job.get("batch_size", 8)
    start = ((step - 1) % math.ceil(len(train) / size)) * size
    rows = train[start : start + size]
    texts = []
    for row in rows:
        choice = {
            "type": "choice",
            "instructions": row["instruction"],
            "criteria": {opt["key"]: opt["description"] for opt in row["options"]},
        }
        entries, _ = model._prepare(
            {"state": row["text"], "questions": {"route": choice}}
        )
        texts.append(entries[0][3])
    seqs = model.tokenizer(texts, add_special_tokens=False)["input_ids"]
    ids, mask = left_pad(seqs, model.pad_id, model.device)
    scale = job.get("alpha", 16) / job.get("rank", 8)
    with ExitStack() as hooks:
        for name, frozen in weights.items():
            layer = trunk.get_submodule(
                name.removeprefix(prefix + ".").removesuffix(".weight")
            )
            # The merged checkpoint supplies the standalone frozen prefix.
            # Restore the original target matrices before installing live A/B.
            layer.weight.copy_(frozen)
            a, b = (
                state[f"{name}.lora_{letter}"].cuda().requires_grad_()
                for letter in "AB"
            )
            params[name + ".lora_A"], params[name + ".lora_B"] = a, b

            def add_delta(module, inputs, output, a=a, b=b):
                return output + scale * F.linear(F.linear(inputs[0], a), b)

            hooks.enter_context(layer.register_forward_hook(add_delta))
        scores = model.network(ids, mask)
        loss = cross_entropy(scores.double(), rows, temperature)
        loss.backward()
    worst = 0.0
    for name, param in params.items():
        actual, ref = (
            param.grad.detach().cpu().double(),
            expected["grad." + name].double(),
        )
        if not ref.count_nonzero():
            torch.testing.assert_close(actual, ref, rtol=0, atol=0)
            continue
        relative_l2 = ((actual - ref).norm() / ref.norm()).item()
        if not math.isfinite(relative_l2) or relative_l2 > 0.05:
            raise ValueError(
                f"publisher raw-text gradient {name}: relative L2 {relative_l2}"
            )
        worst = max(worst, relative_l2)
    return {"step": step, "matrices": len(params), "max_relative_gradient_l2": worst}


def check(job, benchmark=None, publisher=False, device="cpu", local_replay=False):
    torch.set_float32_matmul_precision("highest")
    base, run = Path(job["model_dir"]), Path(job["output_dir"])
    report = json.loads((run / "report.json").read_text())
    config = json.loads((base / "config.json").read_text())
    encoder = config["model_type"] == "modernbert"
    config = config.get("text_config", config)
    eps = config["layer_norm_eps" if encoder else "rms_norm_eps"]
    layer = config["num_hidden_layers"] - 1
    prefix = "model" if encoder else "model.language_model"
    layer_prefix = f"{prefix}.layers.{layer}"
    modules = ("Wi", "Wo") if encoder else ("gate_proj", "up_proj", "down_proj")
    targets = [f"{layer_prefix}.mlp.{m}.weight" for m in modules]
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
    pre = (
        weight(
            layer_prefix
            + (".mlp_norm.weight" if encoder else ".post_attention_layernorm.weight")
        )
        .float()
        .to(device)
    )
    final = (
        weight(prefix + (".final_norm.weight" if encoder else ".norm.weight"))
        .float()
        .to(device)
    )
    head = load_file(base / "readout.safetensors")["weight"].float().to(device)
    temperature = json.loads((base / "decision_config.json").read_text()).get(
        "temperature", 1
    )
    features = load_file(run / "features.safetensors", device=device)
    train, valid = records(job["train_file"]), records(job["eval_file"])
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
        if encoder:
            return F.layer_norm(x, (len(w),), w, eps=eps)
        # Qwen3_5RMSNorm rounds the unweighted normalized value first.
        normalized = x * torch.rsqrt(x.square().mean(-1, keepdim=True) + eps)
        return normalized * (1 + w)

    def forward(x):
        h = norm(x, pre)
        gate = project(h, targets[0])
        if encoder:
            gate, up = gate.chunk(2, dim=-1)
            gated = F.gelu(gate, approximate="none") * up
        else:
            gated = F.silu(gate) * project(h, targets[1])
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
    scores = evaluate("eval", valid, "final_eval")
    publisher_result = None
    if benchmark or publisher:
        with tempfile.TemporaryDirectory(dir=run.parent) as tmp:
            model = Path(tmp) / "merged"
            merge(base, run, model)
            if publisher:
                publisher_result = publisher_gradient(
                    model, run, job, weights, prefix, step, temperature
                )
            if benchmark:
                fixture = Path(tmp) / "prompts.json"
                fixture.write_text(
                    json.dumps(
                        {"prompts": serving_prompts(base, valid, scores.tolist())}
                    )
                )
                subprocess.run(
                    [
                        str(benchmark.resolve()),
                        "--model-dir",
                        str(model),
                        "--fixture",
                        str(fixture),
                        "--backend",
                        "cuda",
                        "--mode",
                        "batched",
                        "--warmup",
                        "0",
                        "--iters",
                        "1",
                        "--max-dlogit",
                        "0.05",
                        "--max-dprob",
                        "0.01",
                    ],
                    check=True,
                )
    return {
        "method": job["method"],
        "model": base.name,
        "steps": step,
        "gradient_checks": checks,
        "max_absolute_error": maxima,
        "reference_device": device,
        "replay": "local_vjp_and_adam" if local_replay else "independent_trajectory",
        "serving_checked": bool(benchmark),
        "publisher_gradient": publisher_result,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", type=Path)
    parser.add_argument(
        "--benchmark",
        type=Path,
        help="reopen the merged checkpoint with the CUDA serving path",
    )
    parser.add_argument(
        "--publisher-backbone",
        action="store_true",
        help="differentiate the final update from raw prompts in the publisher CUDA model",
    )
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
            check(
                json.loads(args.job.read_text()),
                args.benchmark,
                args.publisher_backbone,
                args.device,
                args.local_replay,
            )
        )
    )
