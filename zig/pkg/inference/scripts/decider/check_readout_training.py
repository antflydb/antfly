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

"""Check each CUDA readout update with independent FP32 PyTorch autograd on CPU."""

import argparse
import json
import math
import re
from pathlib import Path

import torch
from safetensors.torch import load_file


def records(path):
    # The trainers separate rows at CR and LF only.
    lines = re.split(r"[\r\n]", Path(path).read_text(encoding="utf-8"))
    return [json.loads(line) for line in lines if line.strip()]


def training_records(job, split):
    """Align one supervised row to each captured marker in the checkpoint's order."""
    examples = records(job[f"{split}_file"])
    fraction = job.get("teacher_weight", 0.5) if split == "train" else 0.0
    rows = []
    for example in examples:
        for question in example["questions"]:
            count = len(question["options"])
            target = question.get("target")
            teacher = question.get("teacher_probs")
            if target is None and teacher is None:
                raise ValueError("missing decision supervision")
            if question.get("kind") == "noul":
                if target is not None:
                    target = 1 - target
                if teacher is not None:
                    teacher = teacher[::-1]
            row = {"options": question["options"], "target": target}
            if teacher is not None:
                probs = torch.tensor(teacher, dtype=torch.float64)
                if (
                    len(teacher) != count
                    or not (probs >= 0).all()
                    or not (probs <= 1).all()
                    or not math.isclose(probs.sum().item(), 1.0, abs_tol=1e-5)
                ):
                    raise ValueError("invalid teacher distribution")
                probs /= probs.sum()
                if target is None:
                    row["target"] = probs.argmax().item()
                else:
                    probs *= fraction
                    probs[target] += 1 - fraction
                row["distribution"] = probs
            rows.append(row)
    return rows


def cross_entropy(scores, rows, temperature):
    losses = []
    for logits, row in zip(scores, rows, strict=True):
        count = len(row["options"])
        if "distribution" in row:
            log_probs = (logits[:count].double() / temperature).log_softmax(0)
            losses.append(-log_probs.dot(row["distribution"].to(logits.device)))
        else:
            log_probs = (logits[:count] / temperature).log_softmax(0)
            losses.append(-log_probs[row["target"]])
    return torch.stack(losses).mean()


def check(job, local_replay=False):
    base, run = Path(job["model_dir"]), Path(job["output_dir"])
    temperature = json.loads((base / "decision_config.json").read_text()).get(
        "temperature", 1.0
    )
    report = json.loads((run / "report.json").read_text())
    features = load_file(run / "features.safetensors")
    train, validation = training_records(job, "train"), training_records(job, "eval")
    initial = load_file(base / "readout.safetensors")["weight"].float()
    weight = initial.clone().requires_grad_()
    optimizer = torch.optim.AdamW(
        [weight], lr=job.get("learning_rate", 0.0001), weight_decay=0
    )
    batch = job.get("batch_size", 8)
    active = max(len(row["options"]) for row in train)
    step = 0
    maxima = {"gradient": 0.0, "weight": 0.0, "loss": 0.0}

    def metrics(split, data, weights, field):
        scores = features[split] @ weights.T
        loss = cross_entropy(scores, data, temperature)
        correct = sum(
            row["target"] == int(s[: len(row["options"])].argmax())
            for row, s in zip(data, scores, strict=True)
        )
        result = report[field]
        if not (
            len(data) == result["rows"]
            and correct == result["correct"]
            and math.isclose(
                result["nll"], float(loss.detach()), abs_tol=2e-5, rel_tol=2e-5
            )
        ):
            raise ValueError(f"{field} differs from independent evaluation")

    metrics("train", train, initial, "initial_train")
    metrics("eval", validation, initial, "initial_eval")
    for _ in range(job.get("epochs", 3)):
        for start in range(0, len(train), batch):
            rows = train[start : start + batch]
            x = features["train"][start : start + batch]
            loss = cross_entropy(x @ weight.T, rows, temperature)
            optimizer.zero_grad(set_to_none=True)
            loss.backward()
            snapshot = load_file(run / f"step-{step + 1}.safetensors")
            reference_gradient = weight.grad
            if local_replay:
                # Isolate optimizer arithmetic from independent trajectory drift.
                weight.grad = snapshot["gradient"].clone()
            optimizer.step()
            expected_loss = report["step_nll"][step]
            error = abs(float(loss.detach()) - expected_loss)
            if not math.isclose(
                float(loss.detach()), expected_loss, abs_tol=2e-5, rel_tol=2e-5
            ):
                raise ValueError(f"loss mismatch at update {step + 1}: {error}")
            maxima["loss"] = max(maxima["loss"], error)
            for key, expected in (
                ("gradient", reference_gradient),
                ("weight", weight.detach()),
            ):
                actual = snapshot[key]
                torch.testing.assert_close(
                    actual,
                    expected,
                    atol=2e-5,
                    rtol=2e-4,
                    msg=lambda msg: f"update {step + 1} {key}: {msg}",
                )
                maxima[key] = max(maxima[key], float((actual - expected).abs().max()))
            if torch.count_nonzero(snapshot["gradient"][active:]):
                raise ValueError("inactive options received a gradient")
            if local_replay:
                with torch.no_grad():
                    weight.copy_(snapshot["weight"])
            step += 1
    exported = load_file(run / "readout.safetensors")["weight"]
    torch.testing.assert_close(exported, snapshot["weight"], atol=0, rtol=0)
    torch.testing.assert_close(exported[active:], initial[active:], atol=0, rtol=0)
    if step != report["updates"] or len(report["step_nll"]) != step:
        raise ValueError("unexpected update count")
    metrics("train", train, weight.detach(), "final_train")
    metrics("eval", validation, weight.detach(), "final_eval")
    return {
        "steps": step,
        "max_absolute_error": maxima,
        "replay": "local_vjp_and_adam" if local_replay else "independent_trajectory",
        "unchanged_option_rows": len(weight) - active,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", type=Path)
    parser.add_argument(
        "--local-replay",
        action="store_true",
        help="check each gradient at the exact native weights and AdamW with identical gradients",
    )
    args = parser.parse_args()
    torch.set_num_threads(1)
    job = json.loads(args.job.read_text())
    if not job.get("capture_trajectory"):
        parser.error("the completed job must have capture_trajectory enabled")
    if not (Path(job["model_dir"]) / "joint_config.json").is_file():
        parser.error("expected a Decider checkpoint with joint_config.json")
    print(json.dumps(check(job, args.local_replay), indent=2))
