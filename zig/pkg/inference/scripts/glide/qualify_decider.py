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

"""Prepare Decider training fixtures and check fresh exports against held-out data."""

import argparse
import base64
import filecmp
import hashlib
import json
import math
import os
import shutil
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path

FIXTURES = Path(__file__).resolve().parents[2] / "testdata/finetune/glide"


def normalize_record(row):
    """Match the native single-choice migration before scoring or exporting."""
    fields = {"instruction", "options", "target"}
    if "questions" in row:
        if fields.intersection(row) or "teacher_probs" in row or "kind" in row:
            raise ValueError("Mixed GLiDE and Decider record")
        return row
    if not fields <= row.keys() <= fields | {"image_paths", "text"}:
        raise ValueError("Expected a GLiDE choice or Decider questions")
    state = {key: value for key, value in row.items() if key not in fields}
    state["questions"] = [
        {key: row[key] for key in ("instruction", "options", "target")}
    ]
    return state


def records(path):
    # Universal newlines cover CR and LF. Unicode separators inside a
    # question or its evidence belong to the record.
    lines = Path(path).read_text(encoding="utf-8").split("\n")
    return [json.loads(line) for line in lines if line.strip()]


def decision_records(path):
    return [normalize_record(row) for row in records(path)]


def validate(probs, options):
    if (
        len(probs) != len(options)
        or not all(0 <= p <= 1 for p in probs)
        or not math.isclose(sum(probs), 1, abs_tol=1e-6)
    ):
        raise ValueError("Invalid decision distribution")


def prepare(args):
    root = args.output.resolve()
    if args.vision and (not args.images or args.method != "lora"):
        raise ValueError("Vision adapters require lora and --images")
    if args.vision_eval is not None and not args.vision:
        raise ValueError("--vision-eval requires --vision")
    if args.vision_precision is not None:
        if not args.vision:
            raise ValueError("--vision-precision requires --vision")
        if args.vision_eval == "inference":
            raise ValueError("BF16 training requires training evaluation")
    if args.epochs < 1:
        raise ValueError("Expected at least one epoch")
    joint = args.teacher is not None or args.images
    rate = args.learning_rate
    if rate is None:
        rate = 0.0001 if joint else 0.001
    if not math.isfinite(rate) or rate <= 0:
        raise ValueError("Expected a positive finite learning rate")
    prefix = "decider_images" if args.images else "decider"
    if args.teacher is not None:
        train = args.teacher.resolve()
        original = records(FIXTURES / f"{prefix}_train.jsonl")
        for source, row in zip(original, records(train), strict=True):
            if "image_paths" in source:
                source["image_paths"] = [
                    str((FIXTURES / name).resolve(strict=True))
                    for name in source["image_paths"]
                ]
            for expected, question in zip(
                source["questions"], row["questions"], strict=True
            ):
                # Native export materializes the protocol's default.
                expected.setdefault("kind", "choice")
                question.setdefault("kind", "choice")
                validate(question.pop("teacher_probs"), question["options"])
            if source != row:
                raise ValueError("Teacher changed the example or option order")
        evaluation = FIXTURES / f"{prefix}_eval.jsonl"
    elif args.images:
        train = FIXTURES / "decider_images_train.jsonl"
        evaluation = FIXTURES / "decider_images_eval.jsonl"
    root.mkdir(parents=True)
    if not joint:
        train, evaluation = root / "train.jsonl", root / "eval.jsonl"
        for split, dest in (("train", train), ("eval", evaluation)):
            with dest.open("w") as out:
                for row in decision_records(FIXTURES / f"routing_{split}.jsonl"):
                    print(json.dumps(row), file=out)
    job = dict(
        model_dir=str(args.model.resolve()),
        train_file=str(train),
        eval_file=str(evaluation),
        output_dir=str(root / "run"),
        method=args.method,
        capture_trajectory=not args.timing,
        rank=2 if joint else 4,
        alpha=4 if joint else 3,
        learning_rate=rate,
        teacher_weight=0.4 if args.teacher is not None else 0,
        epochs=args.epochs,
        batch_size=3 if joint else 6,
    )
    if args.vision:
        job["target"] = "vision"
        job["vision_eval"] = args.vision_eval or "training"
        if args.vision_precision is not None:
            job["vision_precision"] = args.vision_precision
    if args.feature_batch_rows is not None:
        job["feature_batch_rows"] = args.feature_batch_rows
    path = root / "job.json"
    with path.open("x") as out:
        json.dump(job, out, indent=2)
    print(path)


def check_vision_mode(job, report):
    if job.get("target") == "vision" and job.get(
        "vision_eval", "training"
    ) != report.get("vision_eval", "training"):
        raise ValueError("Vision evaluation mode differs from job")
    if job.get("target") == "vision":
        bf16 = job.get("vision_precision", "default") == "bf16"
        if bf16 != (report.get("projection_math") == "bf16") or (
            bf16
            and (
                report.get("readout_dtype") != "bf16"
                or report.get("trainer") == "publisher_torch_bf16"
            )
        ):
            raise ValueError("Native vision precision differs from job")


def expected_decisions(job, report):
    """Recompute individual decisions before merging, in the caller's option order."""
    check_vision_mode(job, report)
    from safetensors.torch import load_file
    from check_decider_publisher import adapter_tail

    base, run = Path(job["model_dir"]), Path(job["output_dir"])
    temperature = json.loads((base / "decision_config.json").read_text())["temperature"]
    if job.get("target") == "vision":
        logits = load_file(run / "eval_logits.safetensors")["logits"]
        if report.get("target") != "vision" or logits.shape != (
            report["final_eval"]["rows"],
            255,
        ):
            raise ValueError("Invalid vision evaluation capture")
    else:
        features = load_file(run / "features.safetensors")["eval"]
        if job["method"] == "readout":
            logits = features @ load_file(run / "readout.safetensors")["weight"].T
        else:
            head = load_file(base / "readout.safetensors")["weight"].float()
            forward = adapter_tail(job, report, head)
            logits = forward(features, load_file(run / "adapter_model.safetensors"))
    yield from probabilities(job["eval_file"], logits, temperature)


def probabilities(path, logits, temperature):
    questions = (q for row in decision_records(path) for q in row["questions"])
    for q, row in zip(questions, logits, strict=True):
        probs = (row[: len(q["options"])].double() / temperature).softmax(0).tolist()
        yield probs[::-1] if q.get("kind") == "noul" else probs


def public_request(row, split):
    from check_cuda_http import public_question
    from check_decider_publisher import request
    from check_image_decisions import public_input
    from PIL import Image

    raw = request(row, split)
    parts = []
    for name in raw.get("images", []):
        with Image.open(name) as image:
            mime = Image.MIME[image.format]
        data = base64.b64encode(Path(name).read_bytes()).decode("ascii")
        parts.append({"image_url": {"url": f"data:{mime};base64,{data}"}})
    state = raw["state"]
    if parts:
        state = public_input(parts + ([state] if state else []))
    questions = []
    for name, question in raw["questions"].items():
        if question["type"] == "choice":
            question["criteria"] = {k: v or k for k, v in question["criteria"].items()}
        questions.append(public_question(name, question))
    return {"input": state, "questions": questions}


def serve(args):
    """Compare a running decisions endpoint to raw publisher or pre-merge logits."""
    from check_cuda_http import check_answers
    from check_decider_publisher import identity
    from check_image_decisions import post
    from safetensors.torch import load_file

    job = json.loads(args.job.read_text())
    if args.reference:
        path = args.reference / (identity(job) + ".safetensors")
        reference = load_file(path)
        temp = json.loads(
            (Path(job["model_dir"]) / "decision_config.json").read_text()
        )["temperature"]
        splits = {
            job[s + "_file"]: probabilities(
                job[s + "_file"], reference[s + "_logits"], temp
            )
            for s in ("train", "eval")
        }
    else:
        report = json.loads((Path(job["output_dir"]) / "report.json").read_text())
        splits = {job["eval_file"]: expected_decisions(job, report)}
    maximum, count, tokens = 0.0, 0, 0
    for split, predictions in splits.items():
        for row in decision_records(split):
            body = public_request(row, split)
            expected = {}
            for i, q in enumerate(row["questions"]):
                probs = next(predictions)
                validate(probs, q["options"])
                kind = q.get("kind", "choice")
                gold = {"type": kind}
                if kind == "noul":
                    gold["noul"] = probs[0]
                else:
                    keys = [
                        o["key"] if kind == "choice" else str(k)
                        for k, o in enumerate(q["options"])
                    ]
                    gold["probabilities"] = dict(zip(keys, probs, strict=True))
                    winner = probs.index(max(probs))
                    if kind == "score":
                        gold["score"] = winner
                        gold["expected_level"] = sum(k * p for k, p in enumerate(probs))
                    else:
                        gold["choice"] = keys[winner]
                expected[str(i)] = gold
            response = post(args.url, args.model, body)
            maximum = max(maximum, check_answers(response["answers"], expected, 0.01))
            tokens += response["usage"]["input_tokens"]
            count += len(expected)
        if next(predictions, None) is not None:
            raise ValueError("Extra reference decisions")
    print(json.dumps(dict(decisions=count, tokens=tokens, max_dprob=maximum)))


def teacher_decisions(path, scored):
    """Validate alignment before consuming any exported probabilities."""
    for row, result in zip(decision_records(path), scored, strict=True):
        if result["text"] != row.get("text", ""):
            raise ValueError("State mismatch")
        root = Path(path).parent
        expected_images = [
            (root / name).resolve(strict=True) for name in row.get("image_paths", [])
        ]
        if [Path(name) for name in result.get("image_paths", [])] != expected_images:
            raise ValueError("Image mismatch")
        for q, answer in zip(row["questions"], result["questions"], strict=True):
            probs = answer["teacher_probs"]
            # The exporter materializes the protocol's default question kind.
            question = {"kind": "choice", **q}
            if question != {k: v for k, v in answer.items() if k != "teacher_probs"}:
                raise ValueError("Question or option mismatch")
            validate(probs, q["options"])
            yield q, probs


def state_ids(path):
    """Reject shared image bytes or repeated text-only states across splits."""
    ids = set()
    for row in records(path):
        if row.get("image_paths"):
            for name in row["image_paths"]:
                with (path.parent / name).open("rb") as image:
                    ids.add(("image", hashlib.file_digest(image, "sha256").digest()))
        else:
            text = " ".join(row.get("text", "").casefold().split())
            if not text:
                raise ValueError("Empty routing state")
            ids.add(("text", text))
    if not ids:
        raise ValueError("Empty routing split")
    return ids


def routing_metrics(path, exports, excluded):
    """Paired top-1 decisions at the observed route frequencies."""
    held_out = state_ids(path)
    for other in excluded:
        if held_out & state_ids(other):
            raise ValueError("Held-out routing state overlaps another split")
    summaries = {}
    outcomes = []
    for key, scores in zip(("base", "merged"), exports, strict=True):
        hits = []
        nll = brier = 0.0
        bins = [0.0] * 10
        for question, probs in teacher_decisions(path, scores):
            target = question.get("target")
            if type(target) is not int or not 0 <= target < len(probs):
                raise ValueError(
                    "Routing evaluation requires a hard target per decision"
                )
            winner = probs.index(max(probs))
            hits.append(winner == target)
            confidence = probs[winner]
            bins[min(9, int(confidence * 10))] += confidence - hits[-1]
            nll -= math.log(max(1e-15, probs[target]))
            brier += sum((p - (i == target)) ** 2 for i, p in enumerate(probs))
        n = len(hits)
        if not n:
            raise ValueError("No labeled routing decisions")
        outcomes.append(hits)
        summaries[key] = dict(
            decisions=n,
            correct=sum(hits),
            accuracy=sum(hits) / n,
            nll=nll / n,
            multiclass_brier=brier / n,
            top1_ece=sum(map(abs, bins)) / n,
        )
    before, after = outcomes
    summaries["paired"] = dict(
        corrected=sum(not a and b for a, b in zip(before, after, strict=True)),
        regressed=sum(a and not b for a, b in zip(before, after, strict=True)),
    )
    return summaries


def routing(args):
    if args.base.samefile(args.merged):
        raise ValueError("Expected separate base and merged exports")
    job = json.loads(args.job.read_text())
    excluded = [Path(job[key]) for key in ("train_file", "eval_file")]
    result = routing_metrics(
        args.held_out,
        [records(args.base), records(args.merged)],
        excluded + args.exclude,
    )
    print(json.dumps(result, indent=2, allow_nan=False))


def reload_metrics(job, scored):
    run = Path(job["output_dir"])
    report = json.loads((run / "report.json").read_text())
    predictions = list(expected_decisions(job, report))
    losses, correct, flips, max_dprob = [], 0, 0, 0.0
    close_rows = close_flips = 0
    for q, probs in teacher_decisions(job["eval_file"], scored):
        want = predictions[len(losses)]
        validate(want, q["options"])
        max_dprob = max(
            max_dprob, max(abs(p - w) for p, w in zip(probs, want, strict=True))
        )
        winner = max(range(len(probs)), key=probs.__getitem__)
        changed = winner != max(range(len(want)), key=want.__getitem__)
        flips += changed
        if len(want) >= 2:
            first, second = sorted(want, reverse=True)[:2]
            if first - second <= 0.05:
                close_rows += 1
                close_flips += changed
        losses.append(-math.log(probs[q["target"]]))
        correct += winner == q["target"]
    nll = sum(losses) / len(losses)
    expected = report["final_eval"]
    diff = abs(nll - expected["nll"])
    passed = (
        len(losses) == expected["rows"]
        and not flips
        and max_dprob <= 0.01
        and correct == expected["correct"]
        and diff <= 0.01
    )
    return dict(
        rows=len(losses),
        correct=correct,
        nll=nll,
        nll_error=diff,
        flips=flips,
        margin_le_005=dict(rows=close_rows, flips=close_flips),
        max_dprob=max_dprob,
        passed=passed,
    )


def check_reload(job, scored):
    result = reload_metrics(job, scored)
    print(json.dumps(result))
    if not result["passed"]:
        raise ValueError("Reloaded evaluation differs from training")


@contextmanager
def deployed_model(job, merge, directory):
    """Keep the materialized checkpoint alive across fresh evaluator processes."""
    base, run = Path(job["model_dir"]), Path(job["output_dir"])
    with tempfile.TemporaryDirectory(dir=directory) as temp:
        model = Path(temp) / "model"
        if job["method"] == "readout":
            model.mkdir()
            for path in base.iterdir():
                if path.is_file() and path.name not in (
                    "release-manifest.json",
                    "readout.safetensors",
                ):
                    try:
                        os.link(path, model / path.name)
                    except OSError:
                        shutil.copyfile(path, model / path.name)
            shutil.copyfile(run / "readout.safetensors", model / "readout.safetensors")
        else:
            subprocess.run([merge, base, run, model], check=True)
        yield model


def reload(args):
    job = json.loads(args.job.read_text())
    if not job["capture_trajectory"]:
        raise ValueError("Reload validation requires a captured trajectory")
    output = args.job.parent / "reload"
    with deployed_model(job, args.merge, args.job.parent) as model:
        env = os.environ.copy()
        env.pop("ANTFLY_DECIDER_CUDA_NF4", None)
        subprocess.run(
            [args.trainer, "--teacher", model, job["eval_file"], output],
            env=env,
            check=True,
        )
    check_reload(job, records(output / "teacher.jsonl"))


def compare(args):
    """Require the optimization to preserve the complete native trajectory."""
    jobs = [json.loads(path.read_text()) for path in (args.before, args.after)]
    runs = [Path(job.pop("output_dir")) for job in jobs]
    if runs[0].samefile(runs[1]):
        raise ValueError("Expected two separate training runs")
    reports = [json.loads((run / "report.json").read_text()) for run in runs]
    for job, report in zip(jobs, reports, strict=True):
        if job.get("target") == "vision":
            check_vision_mode(job, report)
            job.setdefault("vision_eval", "training")
            report.setdefault("vision_eval", "training")
        # Older joint trainers always extracted one state at a time. New
        # reports record the effective value even if the job used a default.
        if report.get("joint") and report.get("target") != "vision":
            actual = report.setdefault("feature_batch_rows", 1)
            if job.setdefault("feature_batch_rows", actual) != actual:
                raise ValueError("Feature batch size differs from training report")
        for key in ("train_file", "eval_file"):
            job[key] = Path(job[key]).read_bytes()
    if jobs[0] != jobs[1]:
        raise ValueError("Different job configurations or examples")
    losses = [report.pop("step_nll") for report in reports]
    if reports[0] != reports[1] or reports[0]["updates"] != len(losses[0]):
        raise ValueError("Different training reports")
    errors = [abs(a - b) for a, b in zip(*losses, strict=True)]
    if not all(error <= 1e-12 for error in errors):
        raise ValueError("Step loss changed")
    files = [{p.name for p in run.glob("*.safetensors")} for run in runs]
    expected = {
        "readout.safetensors"
        if jobs[0]["method"] == "readout"
        else "adapter_model.safetensors"
    }
    if jobs[0]["capture_trajectory"]:
        expected.add(
            "eval_logits.safetensors"
            if jobs[0].get("target") == "vision"
            else "features.safetensors"
        )
        expected.update(f"step-{step + 1}.safetensors" for step in range(len(errors)))
        if jobs[0]["method"] != "readout":
            expected.add("initial.safetensors")
    if files[0] != files[1] or not expected.issubset(files[0]):
        raise ValueError("Missing or inconsistent training artifacts")
    for name in sorted(files[0]):
        if not filecmp.cmp(runs[0] / name, runs[1] / name, shallow=False):
            raise ValueError(f"Tensor file changed: {name}")
    print(
        json.dumps(
            dict(
                updates=len(errors),
                max_loss_error=max(errors),
                identical_files=len(files[0]),
            )
        )
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True)
    setup = commands.add_parser("prepare")
    setup.add_argument("model", type=Path)
    setup.add_argument("output", type=Path)
    setup.add_argument("method", choices=("readout", "lora", "qlora"))
    setup.add_argument(
        "--vision",
        action="store_true",
        help="Train image LoRA with FP32 projection math. BF16 gradients can differ substantially.",
    )
    setup.add_argument(
        "--images",
        action="store_true",
        help="Use the mixed text and OCR image fixtures",
    )
    setup.add_argument(
        "--teacher",
        type=Path,
        help="Use the joint fixture with exported teacher labels",
    )
    setup.add_argument("--epochs", required=True, type=int)
    setup.add_argument("--vision-eval", choices=("training", "inference"))
    setup.add_argument(
        "--vision-precision",
        choices=("bf16",),
        help="Experimental native BF16 vision LoRA",
    )
    setup.add_argument(
        "--feature-batch-rows", type=int, choices=range(1, 33), metavar="1..32"
    )
    setup.add_argument(
        "--learning-rate", type=float, help="Override the fixture's learning rate"
    )
    setup.add_argument(
        "--timing", action="store_true", help="Disable trajectory capture"
    )
    setup.set_defaults(run=prepare)
    verify = commands.add_parser("reload")
    verify.add_argument("job", type=Path)
    verify.add_argument("--trainer", required=True, type=Path)
    verify.add_argument("--merge", required=True, type=Path)
    verify.set_defaults(run=reload)
    http = commands.add_parser("serve")
    http.add_argument("job", type=Path)
    http.add_argument("--url", default="http://127.0.0.1:8090/ai/v1")
    http.add_argument("--model", required=True)
    http.add_argument(
        "--reference",
        type=Path,
        help="Use the base checkpoint's publisher capture instead of trained outputs",
    )
    http.set_defaults(run=serve)
    diff = commands.add_parser("compare")
    diff.add_argument("before", type=Path)
    diff.add_argument("after", type=Path)
    diff.set_defaults(run=compare)
    labeled = commands.add_parser(
        "routing", help="Compare aligned exports on a fresh labeled joint split"
    )
    labeled.add_argument("job", type=Path)
    labeled.add_argument("held_out", type=Path)
    labeled.add_argument("base", type=Path)
    labeled.add_argument("merged", type=Path)
    labeled.add_argument(
        "--exclude",
        type=Path,
        action="append",
        default=[],
        help="Additional calibration or development split",
    )
    labeled.set_defaults(run=routing)
    args = parser.parse_args()
    args.run(args)
