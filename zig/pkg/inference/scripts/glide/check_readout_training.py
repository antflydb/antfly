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
import errno
import json
import math
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import torch
from safetensors.torch import load_file


def records(path):
    return [
        json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()
    ]


def cross_entropy(scores, rows, temperature):
    losses = []
    for logits, row in zip(scores, rows, strict=True):
        count = len(row["options"])
        log_probs = (logits[:count] / temperature).log_softmax(0)
        losses.append(-log_probs[row["target"]])
    return torch.stack(losses).mean()


def check(job):
    base, run = Path(job["model_dir"]), Path(job["output_dir"])
    temperature = json.loads((base / "decision_config.json").read_text()).get(
        "temperature", 1.0
    )
    report = json.loads((run / "report.json").read_text())
    features = load_file(run / "features.safetensors")
    train, validation = records(job["train_file"]), records(job["eval_file"])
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
            optimizer.step()
            snapshot = load_file(run / f"step-{step + 1}.safetensors")
            expected_loss = report["step_nll"][step]
            error = abs(float(loss.detach()) - expected_loss)
            if not math.isclose(
                float(loss.detach()), expected_loss, abs_tol=2e-5, rel_tol=2e-5
            ):
                raise ValueError(f"loss mismatch at update {step + 1}: {error}")
            maxima["loss"] = max(maxima["loss"], error)
            for key, expected in (
                ("gradient", weight.grad),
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
        "unchanged_option_rows": len(weight) - active,
    }


def serving_prompts(base, rows, logits):
    from tokenizers import Tokenizer

    config = json.loads((base / "decision_config.json").read_text())
    tokenizer = Tokenizer.from_file(str(base / "tokenizer.json"))
    prompts = []
    for row, scores in zip(rows, logits, strict=True):
        choices = []
        for code, option in zip(config["codes"], row["options"]):
            value = option["key"]
            if value != option["description"]:
                value += ": " + option["description"]
            choices.append(f"({code}) {value}")
        body = (
            "Context:\n"
            + row["text"]
            + "\n\nQuestion: "
            + row["instruction"]
            + "\n\nOptions:\n"
            + "\n".join(choices)
        ).rstrip()
        text = (
            "<|im_start|>user\n"
            + body
            + "\n\nThink it through briefly, then answer with the option letter only."
            + "<|im_end|>\n<|im_start|>assistant\n<think>\n\n</think>\n\nAnswer: ("
        )
        ids = tokenizer.encode(text, add_special_tokens=False).ids
        if config.get("backbone") == "encoder":
            budget = config.get("max_len", 7999) - 2
            if len(ids) > budget:
                head = config.get("trunc_head", 1024)
                ids = ids[:head] + ids[len(ids) - (budget - head) :]
            ids = [tokenizer.token_to_id("[CLS]"), *ids, tokenizer.token_to_id("[SEP]")]
        prompts.append({"ids": ids, "logits": scores, "n": len(choices)})

    return prompts


def serving_check(job, benchmark):
    """Reopen the adapted checkpoint in the normal CUDA inference process."""

    base, run = Path(job["model_dir"]), Path(job["output_dir"])
    config = json.loads((base / "decision_config.json").read_text())
    rows = records(job["eval_file"])
    captured = load_file(run / "features.safetensors")
    features = captured["eval"]
    weight = load_file(run / "readout.safetensors")["weight"]
    logits = (features @ weight.T).tolist()
    prompts = serving_prompts(base, rows, logits)

    with tempfile.TemporaryDirectory(dir=run.parent) as temporary:
        directory = Path(temporary)
        # Link immutable inputs into a fresh checkpoint. Write only the
        # trained sidecar and fixture into this temporary directory.
        for source in base.iterdir():
            if (
                source.is_file()
                and source.name != "readout.safetensors"
                and source.suffix in {".json", ".safetensors"}
            ):
                try:
                    os.link(source, directory / source.name)
                except OSError as exc:
                    if exc.errno != errno.EXDEV:
                        raise
                    shutil.copyfile(source, directory / source.name)
        shutil.copyfile(run / "readout.safetensors", directory / "readout.safetensors")
        fixture = directory / "fixture.json"

        def verify(mode, rows):
            fixture.write_text(json.dumps({"prompts": rows}))
            subprocess.run(
                [
                    str(benchmark),
                    "--model-dir",
                    str(directory),
                    "--fixture",
                    str(fixture),
                    "--backend",
                    "cuda",
                    "--mode",
                    mode,
                    "--warmup",
                    "0",
                    "--iters",
                    "1",
                    "--max-dlogit",
                    "0.0005",
                    "--max-dprob",
                    "0.0001",
                ],
                check=True,
            )

        if "eval_single" in captured:
            batch_ends = json.loads((run / "report.json").read_text())[
                "eval_feature_batch_ends"
            ]
            start = 0
            for end in batch_ends:
                if not start < end <= len(prompts):
                    raise ValueError("invalid captured evaluation batch")
                verify("batched", prompts[start:end])
                start = end
            if start != len(prompts):
                raise ValueError("incomplete captured evaluation batches")
            single_logits = (captured["eval_single"] @ weight.T).tolist()
            max_dprob = 0.0
            for prompt, scores in zip(prompts, single_logits, strict=True):
                n = prompt["n"]
                temp = config.get("temperature", 1.0)
                single = (torch.tensor(scores[:n]) / temp).softmax(0)
                packed = (torch.tensor(prompt["logits"][:n]) / temp).softmax(0)
                max_dprob = max(max_dprob, (single - packed).abs().max().item())
                if (
                    not torch.isfinite(single).all()
                    or not torch.isfinite(packed).all()
                    or single.argmax() != packed.argmax()
                ):
                    raise ValueError(
                        "decision differs between packed and individual serving shapes"
                    )
                prompt["logits"] = scores
            if (
                max_dprob > 0.01
            ):  # The serving qualification's cross-precision probability gate.
                raise ValueError(f"cross-geometry probability error: {max_dprob}")
            print(
                f"packed vs single: {len(prompts)} decisions matched, max probability difference {max_dprob:.8f}"
            )
        verify("single", prompts)


def publisher_check(job):
    """Repeat the trajectory with independently rendered prompts and FP32 backbone states."""
    from capture_reference import import_reference

    base = Path(job["model_dir"])
    run = Path(job["output_dir"])
    glide, _ = import_reference(base)
    torch.set_float32_matmul_precision("highest")
    model = glide.Glide.from_pretrained(
        str(base), device="cuda", dtype=torch.float32, vision=False
    )
    captured = []

    def readout_input(_module, inputs):
        captured.append(inputs[0].detach().cpu())

    train, evaluation = records(job["train_file"]), records(job["eval_file"])
    rows = train + evaluation
    with model.network.readout.register_forward_pre_hook(readout_input):
        for row in rows:
            options = {
                option["key"]: option["description"] for option in row["options"]
            }
            model.decide(
                row["text"],
                {
                    "route": {
                        "type": "choice",
                        "instructions": row["instruction"],
                        "criteria": options,
                    }
                },
            )
    reference = torch.cat(captured)
    captured_features = load_file(run / "features.safetensors")
    native = torch.cat([captured_features["train"], captured_features["eval"]])
    if reference.shape != native.shape:
        raise ValueError("publisher and native feature shapes differ")
    initial = load_file(base / "readout.safetensors")["weight"].float()
    weight = initial.clone().requires_grad_()
    optimizer = torch.optim.AdamW(
        [weight], lr=job.get("learning_rate", 0.0001), weight_decay=0
    )
    temperature = model.config.get("temperature", 1.0)
    batch = job.get("batch_size", 8)
    for _ in range(job.get("epochs", 3)):
        for start in range(0, len(train), batch):
            examples = train[start : start + batch]
            scores = reference[start : start + len(examples)] @ weight.T
            loss = cross_entropy(scores, examples, temperature)
            optimizer.zero_grad(set_to_none=True)
            loss.backward()
            optimizer.step()
    exported = load_file(run / "readout.safetensors")["weight"]
    max_error = 0.0
    for native_weight, ref_weight in [(initial, initial), (exported, weight.detach())]:
        native_scores, ref_scores = native @ native_weight.T, reference @ ref_weight.T
        for row, left, right in zip(rows, native_scores, ref_scores, strict=True):
            n = len(row["options"])
            left, right = (
                (left[:n] / temperature).softmax(0),
                (right[:n] / temperature).softmax(0),
            )
            if (
                not torch.isfinite(left).all()
                or not torch.isfinite(right).all()
                or left.argmax() != right.argmax()
            ):
                raise ValueError("decision differs from independent FP32 backbone")
            max_error = max(max_error, float((left - right).abs().max()))
    if max_error > 0.01:  # Same probability tolerance as check_cuda_http.py.
        raise ValueError(f"independent backbone probability error: {max_error}")
    return {
        "decisions": 2 * len(rows),
        "max_probability_error": max_error,
        "max_final_weight_error": float((exported - weight.detach()).abs().max()),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", type=Path)
    parser.add_argument(
        "--publisher-backbone",
        action="store_true",
        help="also run the trusted pinned checkpoint's bundled glide package on CUDA",
    )
    parser.add_argument(
        "--serving-benchmark",
        type=Path,
        help="also verify a fresh CUDA inference session",
    )
    args = parser.parse_args()
    torch.set_num_threads(1)
    job = json.loads(args.job.read_text())
    if not job.get("capture_trajectory"):
        parser.error("the completed job must have capture_trajectory enabled")
    result = check(job)
    if args.serving_benchmark:
        serving_check(job, args.serving_benchmark.resolve())
        result["serving_reload"] = "passed"
    if args.publisher_backbone:
        result["publisher_backbone"] = publisher_check(job)
    print(json.dumps(result, indent=2))
