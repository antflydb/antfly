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
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

import torch
from safetensors.torch import load_file
from training_replay import ReplayAdamW


def records(path):
    # The trainers separate rows at CR and LF only.
    lines = re.split(r"[\r\n]", Path(path).read_text(encoding="utf-8"))
    return [json.loads(line) for line in lines if line.strip()]


def training_records(job, split):
    """Align one supervised row to each captured marker in the checkpoint's order."""
    examples = records(job[f"{split}_file"])
    if not (Path(job["model_dir"]) / "joint_config.json").is_file():
        return examples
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


def publisher_request(row, split_file):
    request = {
        "state": row.get("text", ""),
        "questions": {
            "route": {
                "type": "choice",
                "instructions": row["instruction"],
                "criteria": {
                    option["key"]: option["description"] for option in row["options"]
                },
            }
        },
    }
    if row.get("image_paths"):
        root = Path(split_file).parent
        request["images"] = [(root / name).read_bytes() for name in row["image_paths"]]
    return request


def decision_fixture(split_file, logits, temperature, path):
    """Save public requests and expected probabilities for check_vision_training.py serve."""
    from check_vision_training import requests_from

    requests, answers = [], []
    for (request, _), scores in zip(
        requests_from(Path(split_file)), logits, strict=True
    ):
        keys = list(request["questions"]["route"]["criteria"])
        probabilities = (
            torch.as_tensor(scores[: len(keys)], dtype=torch.float64) / temperature
        ).softmax(0)
        mapping = dict(zip(keys, probabilities.tolist(), strict=True))
        requests.append(request)
        answers.append(
            {
                "answers": {
                    "route": {
                        "type": "choice",
                        "choice": max(mapping, key=mapping.get),
                        "probabilities": mapping,
                    }
                }
            }
        )
    path.write_text(json.dumps({"requests": requests, "final": answers}) + "\n")


def cross_entropy(scores, rows, temperature):
    losses = []
    for logits, row in zip(scores, rows, strict=True):
        count = len(row["options"])
        # The masked CUDA loss reduces both hard and soft labels in FP64.
        # Autograd rounds the logit seed back to the projection dtype.
        log_probs = (logits[:count].double() / temperature).log_softmax(0)
        if "distribution" in row:
            losses.append(-log_probs.dot(row["distribution"].to(logits.device)))
        else:
            losses.append(-log_probs[row["target"]])
    return torch.stack(losses).mean()


def check(job, local_replay=False, match_arithmetic=False):
    base, run = Path(job["model_dir"]), Path(job["output_dir"])
    temperature = json.loads((base / "decision_config.json").read_text()).get(
        "temperature", 1.0
    )
    report = json.loads((run / "report.json").read_text())
    features = load_file(run / "features.safetensors")
    train, validation = training_records(job, "train"), training_records(job, "eval")
    initial = load_file(base / "readout.safetensors")["weight"].float()
    weight = initial.clone().requires_grad_()
    lr = job.get("learning_rate", 0.0001)
    optimizer = (
        ReplayAdamW([weight], lr, adapter=False)
        if match_arithmetic
        else torch.optim.AdamW([weight], lr=lr, weight_decay=0)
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
            loss = cross_entropy(x @ weight[:active].T, rows, temperature)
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
        "arithmetic": "matched" if match_arithmetic else "torch",
        "unchanged_option_rows": len(weight) - active,
    }


def serving_prompts(base, rows, logits):
    if any(row.get("image_paths") for row in rows):
        raise ValueError(
            "glide-bench accepts token-only fixtures. Use the CUDA decisions HTTP route to check image rows."
        )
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


def publisher_check(job, publisher_dtype="float32", tolerance=0.01):
    """Repeat the trajectory with independently rendered prompts and publisher backbone features."""
    from capture_reference import import_reference

    base = Path(job["model_dir"])
    run = Path(job["output_dir"])
    glide, _ = import_reference(base)
    torch.set_float32_matmul_precision("highest")
    train, evaluation = records(job["train_file"]), records(job["eval_file"])
    rows = train + evaluation
    model = glide.Glide.from_pretrained(
        str(base),
        device="cuda",
        dtype=getattr(torch, publisher_dtype),
        vision=any(row.get("image_paths") for row in rows),
    )
    captured = []

    def readout_input(_module, inputs):
        captured.append(inputs[0].detach().float().cpu())

    with model.network.readout.register_forward_pre_hook(readout_input):
        for split, examples in (
            (job["train_file"], train),
            (job["eval_file"], evaluation),
        ):
            for row in examples:
                model.decide(**publisher_request(row, split))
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
    max_error, near_ties = 0.0, 0
    for native_weight, ref_weight in [(initial, initial), (exported, weight.detach())]:
        native_scores, ref_scores = native @ native_weight.T, reference @ ref_weight.T
        for row, left, right in zip(rows, native_scores, ref_scores, strict=True):
            n = len(row["options"])
            left, right = (
                (left[:n] / temperature).softmax(0),
                (right[:n] / temperature).softmax(0),
            )
            if not torch.isfinite(left).all() or not torch.isfinite(right).all():
                raise ValueError(
                    "nonfinite decision from an independent publisher backbone"
                )
            # Within the probability tolerance, only options tied to twice
            # that tolerance can trade places.
            near_ties += int(left.argmax() != right.argmax())
            max_error = max(max_error, float((left - right).abs().max()))
    if (
        max_error > tolerance
    ):  # The default is check_cuda_http.py's probability tolerance.
        raise ValueError(f"independent backbone probability error: {max_error}")
    return {
        "decisions": 2 * len(rows),
        "publisher_dtype": publisher_dtype,
        "max_probability_error": max_error,
        "near_tie_winner_changes": near_ties,
        "max_final_weight_error": float((exported - weight.detach()).abs().max()),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", type=Path)
    parser.add_argument(
        "--match-arithmetic",
        action="store_true",
        help="use the resident FP32 AdamW rounding order for captured updates",
    )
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
    parser.add_argument(
        "--publisher-dtype",
        choices=("float32", "bfloat16"),
        default="float32",
        help="precision of the optional publisher CUDA backbone",
    )
    parser.add_argument(
        "--decisions-fixture",
        type=Path,
        help="save held-out requests and trained probabilities for check_vision_training.py serve",
    )
    parser.add_argument(
        "--max-dprob",
        type=float,
        default=0.01,
        help="probability tolerance against the optional publisher CUDA backbone",
    )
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
    if (Path(job["model_dir"]) / "joint_config.json").is_file() and (
        args.decisions_fixture or args.serving_benchmark or args.publisher_backbone
    ):
        parser.error("Decider supports replay on captured features only")
    result = check(job, args.local_replay, args.match_arithmetic)
    if args.decisions_fixture:
        base, run = Path(job["model_dir"]), Path(job["output_dir"])
        logits = (
            load_file(run / "features.safetensors")["eval_single"]
            @ load_file(run / "readout.safetensors")["weight"].T
        )
        temperature = json.loads((base / "decision_config.json").read_text()).get(
            "temperature", 1.0
        )
        decision_fixture(job["eval_file"], logits, temperature, args.decisions_fixture)
    if args.serving_benchmark:
        serving_check(job, args.serving_benchmark.resolve())
        result["serving_reload"] = "passed"
    if args.publisher_backbone:
        result["publisher_backbone"] = publisher_check(
            job, args.publisher_dtype, args.max_dprob
        )
    print(json.dumps(result, indent=2))
