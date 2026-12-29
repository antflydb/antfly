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

"""Offline Transformers comparison for the native joint LoRA trainer."""

import argparse
import json
import math
import statistics
import time
from pathlib import Path

import torch
from safetensors import safe_open
from torch import nn
from torch.nn import functional as F

from benchmark_modelopt import Chat, load_model


class Residual(nn.Module):
    def __init__(self, base, initial):
        super().__init__()
        self.base = base
        self.a = nn.Parameter(initial.to(base.weight.device))
        self.b = nn.Parameter(self.a.new_zeros(base.out_features, initial.shape[0]))

    def forward(self, x):
        out = self.base(x)
        return out + F.linear(F.linear(x.float(), self.a), self.b).to(out.dtype)


def attach(model, path):
    # With zero B and no weight decay, A is unchanged on the first step.
    # Recover the *initial* values, without converting RNG seeds across runtimes.
    report = json.loads((path / "result.json").read_text())
    plan = json.loads((path / "plan.json").read_text())
    if (report["steps"] != 1 or report["scope"] != "joint" or report["active_a"]
            or plan["version"] != 1 or plan["rank"] != report["rank"]):
        raise ValueError("Expected a one-step native joint run with zero A gradients")
    params = []
    with safe_open(path / "adapter_model.safetensors", framework="pt") as weights:
        for spec in plan["projections"]:
            name = spec["module"]
            base = model.get_submodule(name)
            a = weights.get_tensor(f"base_model.model.{name}.lora_A.weight")
            if (not isinstance(base, nn.Linear) or a.dtype != torch.float32
                    or a.shape != (plan["rank"], spec["inputs"])
                    or base.weight.shape != (spec["outputs"], spec["inputs"])):
                raise ValueError(f"Incompatible target {name}")
            module = Residual(base, a)
            model.set_submodule(name, module)
            params.extend((module.a, module.b))
    if sum(p.numel() for p in params) != report["parameters"]:
        raise ValueError("Parameter count mismatch")
    return params, report["learning_rate"]


def fused_ops():
    from causal_conv1d import causal_conv1d_fn
    from fla.ops.gated_delta_rule import chunk_gated_delta_rule
    from transformers.models.qwen4_exp import modeling_qwen4_exp as hf

    # The release passes unrelated Transformer kwargs into convolution.
    # Each record here is a single sequence without packed batch boundaries.
    def conv(x, weight, bias, activation, **kwargs):
        return causal_conv1d_fn(x, weight, bias, activation=activation)

    hf.causal_conv1d_fn = conv
    hf.torch_chunk_gated_delta_rule = chunk_gated_delta_rule


def batches(chat, path):
    rows = [chat.prepare(json.loads(s), path.parent, True)
            for s in path.read_text().splitlines() if s.strip()]
    if not rows:
        raise ValueError("Empty dataset")
    return rows


@torch.no_grad()
def score(chat, data):
    total = correct = exact = count = 0
    for inputs, labels in data:
        logits = chat.reference(inputs, len(labels)).float().flatten(0, 1)
        total += F.cross_entropy(logits, labels, reduction="sum").item()
        hits = logits.argmax(-1) == labels
        correct += hits.sum().item()
        exact += hits.all().item()
        count += len(labels)
    return dict(nll=total / count, correct=correct, labels=count,
                exact=exact, records=len(data))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model", type=Path)
    parser.add_argument("initial", type=Path, help="Native one-step joint output")
    parser.add_argument("train", type=Path)
    parser.add_argument("eval", type=Path)
    parser.add_argument("--steps", type=int, default=16)
    parser.add_argument("--fused", action="store_true", help="Use local FLA and causal-conv1d")
    parser.add_argument("--retain-experts", action="store_true",
                        help="Trade memory for avoiding expert recomputation")
    args = parser.parse_args()
    if args.steps < 2:
        parser.error("At least two steps are needed for a warm timing")
    torch.set_num_threads(4)
    if args.fused:
        fused_ops()
    model = load_model(args.model, recompute=not args.retain_experts)
    model.set_attn_implementation("sdpa")
    chat = Chat(args.model, model)
    params, lr = attach(model, args.initial)
    optimizer = torch.optim.AdamW(params, lr=lr, weight_decay=0, fused=True)
    data = batches(chat, args.train)
    holdout = batches(chat, args.eval)
    before = score(chat, holdout)
    print(json.dumps(dict(torch=torch.__version__, before=before, fused=args.fused,
                          retain_experts=args.retain_experts, targets=len(params)//2,
                          rows=[x["input_ids"].shape[1] for x, _ in data])), flush=True)
    torch.cuda.synchronize()
    torch.cuda.reset_peak_memory_stats()
    times = []
    for i in range(args.steps):
        inputs, labels = data[i % len(data)]
        start = time.monotonic()
        optimizer.zero_grad(set_to_none=True)
        logits = chat.reference(inputs, len(labels))
        loss = F.cross_entropy(logits.float().flatten(0, 1), labels)
        loss.backward()
        norm = torch.nn.utils.clip_grad_norm_(params, 1, foreach=True, error_if_nonfinite=True)
        optimizer.step()
        torch.cuda.synchronize()
        times.append(time.monotonic() - start)
        if not math.isfinite(loss.item()) or any(p.grad is None for p in params):
            raise ValueError("Nonfinite objective or disconnected projection")
        print(json.dumps(dict(step=i+1, seconds=times[-1], loss=loss.item(),
                              norm=norm.item())), flush=True)
    print(json.dumps(dict(peak_bytes=torch.cuda.max_memory_allocated(),
                          mean_seconds=statistics.mean(times[1:]),
                          median_seconds=statistics.median(times[1:]),
                          after=score(chat, holdout))))


if __name__ == "__main__":
    main()
