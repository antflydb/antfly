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

"""Offline Flickr8k caption verification for base and merged CUDA Deciders."""

import argparse
import hashlib
import json
import math
import os
import random
import re
import subprocess
import tempfile
from collections import Counter
from pathlib import Path
from statistics import fmean

from qualify_decider import records, reload_metrics, teacher_decisions

SHA256 = "f3bc4c3548ec1d9bb3c445c871cfcd3aca6003e3d4786e404fc9356b5215410d"
PROMPT_SHA256 = "23c12c6ca80bd9a240cc3c997c199c27de91fd31d31080dff4c3f67ebc369704"
FIXTURE = (
    Path.home() / ".cache/antfly/conformance-fixtures/flickr8k" / (SHA256 + ".parquet")
)
STOP = set(
    """the and with while his her their this that they are has was its from
near into for over under through away off some other next wearing outside
two one three four there out behind front another down around sits standing""".split()
)
SPLITS = {
    "train": (0, 100, 40),
    "calibration": (100, 300, 120),
    "test": (300, 1000, 512),
}


def terms(caption):
    return set(re.findall("[a-z]{3,}", caption.lower())) - STOP


def quartets(pool, count):
    """Choose two similar pairs per group, with dissimilar cross-pair swaps."""
    words = {key: set().union(*map(terms, caps)) for key, caps in pool.items()}
    keys = sorted(pool)
    candidates = []
    for i, a in enumerate(keys):
        for b in keys[:i]:
            shared = words[a] & words[b]
            if len(shared) >= 2:
                candidates.append((len(shared) / len(words[a] | words[b]), a, b))
    used = set()
    pairs = []
    for _, a, b in sorted(candidates, reverse=True):
        if a in used or b in used:
            continue
        pair = []
        for x, y in ((a, b), (b, a)):
            # Require at least one term absent from the other photo's captions.
            options = [
                (len(terms(c) & words[y]), c) for c in pool[x] if terms(c) - words[y]
            ]
            if not options or max(options)[0] < 2:
                break
            pair.append((x, max(options)[1]))
        if len(pair) == 2:
            pairs.append(pair)
            used.update((a, b))
    groups = []
    while pairs:
        first = pairs.pop(0)
        for ix, second in enumerate(pairs):
            group = first + second
            easy = []
            for i, (key, hard) in enumerate(group):
                choices = [
                    c
                    for c in pool[key]
                    if c != hard and terms(c) and not terms(c) & words[group[i ^ 2][0]]
                ]
                if not choices:
                    break
                easy.append(max(choices, key=lambda c: len(terms(c))))
            if len(easy) == 4:
                pairs.pop(ix)
                groups.append(
                    [(k, c, e) for (k, c), e in zip(group, easy, strict=True)]
                )
                break
        if len(groups) * 4 == count:
            return groups
    raise ValueError(f"Only found {len(groups) * 4} of {count} requested photos")


def examples(group):
    # Each caption occurs exactly twice, once with each label. Shuffle within state.
    # XOR 1 swaps neighbors within a pair. XOR 2 swaps between the two pairs.
    for i, (key, hard, easy) in enumerate(group):
        items = [
            (hard, "match"),
            (easy, "match"),
            (group[i ^ 1][1], "hard"),
            (group[i ^ 2][2], "easy"),
        ]
        random.Random(key).shuffle(items)
        questions = [
            dict(
                instruction=f"Does this caption accurately describe the photo? {cap}",
                options=[
                    dict(key="yes", description="The caption matches the photo"),
                    dict(key="no", description="The caption does not match the photo"),
                ],
                target=int(kind != "match"),
            )
            for cap, kind in items
        ]
        yield (
            dict(image_paths=[key + ".jpg"], questions=questions),
            [kind for _, kind in items],
        )


def prepare(fixture, directory):
    import pyarrow.parquet as pq

    with fixture.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != SHA256:
            raise ValueError("Unexpected Flickr8k fixture")
    data = {}
    images = {}
    for row in pq.read_table(fixture).to_pylist():
        raw = row["image"]["bytes"]
        key = hashlib.sha256(raw).hexdigest()
        images[key] = raw
        data[key] = [" ".join(row[f"caption_{i}"].split()) for i in range(5)]
    if len(data) != 1000:
        raise ValueError("Expected 1000 distinct JPEGs")
    counts = Counter(c.lower() for captions in data.values() for c in captions)
    directory.mkdir(parents=True)
    labels = {}
    for name, (start, end, count) in SPLITS.items():
        pool = {
            k: [c for c in data[k] if counts[c.lower()] == 1]
            for k in sorted(data)[start:end]
        }
        labels[name] = []
        with (directory / (name + ".jsonl")).open("x") as out:
            for group in quartets(pool, count):
                for row, kinds in examples(group):
                    file = directory / row["image_paths"][0]
                    file.write_bytes(images[file.stem])
                    print(json.dumps(row), file=out)
                    labels[name].append(kinds)
    calibration = (directory / "calibration.jsonl").read_text()
    (directory / "eval.jsonl").write_text("".join(calibration.splitlines(True)[:4]))
    (directory / "score.jsonl").write_text(
        calibration + (directory / "test.jsonl").read_text()
    )
    (directory / "labels.json").write_text(json.dumps(labels))


def verify(data):
    """Pin prompts, split boundaries, hard/easy assignments and image bytes."""
    digest = hashlib.sha256()
    for name in (
        "train.jsonl",
        "eval.jsonl",
        "score.jsonl",
        "labels.json",
        "mixed-train.jsonl",
        "mixed-eval.jsonl",
    ):
        digest.update((data / name).read_bytes())
    if digest.hexdigest() != PROMPT_SHA256:
        raise ValueError("Unexpected photo prompts or labels")
    seen = set()
    for name in ("train.jsonl", "score.jsonl"):
        for row in records(data / name):
            path = data / row["image_paths"][0]
            if (
                path in seen
                or hashlib.sha256(path.read_bytes()).hexdigest() != path.stem
            ):
                raise ValueError("Repeated or modified image")
            seen.add(path)


def job(data, model, directory, cache_mib, *, mixed=False, vision_eval="training"):
    directory.mkdir(parents=True)
    prefix = "mixed-" if mixed else ""
    config = dict(
        model_dir=str(model.resolve()),
        train_file=str(data.resolve() / (prefix + "train.jsonl")),
        eval_file=str(data.resolve() / (prefix + "eval.jsonl")),
        output_dir=str(directory.resolve() / "run"),
        method="lora",
        target="vision",
        rank=8,
        alpha=16,
        batch_size=5 if mixed else 8,
        learning_rate=0.0002,
        epochs=1,
        capture_trajectory=True,
        vision_cache_mib=cache_mib,
        vision_eval=vision_eval,
    )
    (directory / "job.json").write_text(json.dumps(config, indent=2))
    return config


def logit(probability):
    p = min(1 - 1e-15, max(1e-15, probability))
    return math.log(p) - math.log1p(-p)


def sigmoid(x):
    return 1 / (1 + math.exp(-x))


def fit_temperature(calibration):
    """Minimize held-out log loss by bisection on the inverse temperature."""
    points = [(logit(p), kind == "match") for kind, p in calibration]
    if not points or not any(x for x, _ in points):
        raise ValueError("No informative calibration scores")
    lo, hi = 0.05, 20.0
    for _ in range(50):
        scale = (lo + hi) / 2
        gradient = math.fsum(x * (sigmoid(scale * x) - y) for x, y in points)
        if gradient > 0:
            hi = scale
        else:
            lo = scale
    return 1 / scale


def metrics(samples, temperature=1.0):
    """Binary event calibration for 'yes'. Preserve the original tie break."""
    bins = [0.0] * 10
    accepted = Counter()
    counts = Counter()
    loss = brier = 0.0
    for kind, raw in samples:
        yes = kind == "match"
        x = logit(raw) / temperature
        p = sigmoid(x)
        counts[kind] += 1
        accepted[kind] += raw >= 0.5
        loss += math.log1p(math.exp(-x if yes else x))
        brier += (p - yes) ** 2
        bins[min(9, int(10 * p))] += p - yes
    n = len(samples)
    correct = (
        accepted["match"]
        + counts["easy"]
        + counts["hard"]
        - accepted["hard"]
        - accepted["easy"]
    )
    return dict(
        decisions=n,
        correct=correct,
        accuracy=correct / n,
        nll=loss / n,
        brier=brier / n,
        ece=sum(map(abs, bins)) / n,
        recall=accepted["match"] / counts["match"],
        hard_false_accept=accepted["hard"] / counts["hard"],
        easy_false_accept=accepted["easy"] / counts["easy"],
    )


def paired(base, merged):
    """Resample whole quartets to keep all uses of the same captions together."""
    if len(base) % 16 or not base:
        raise ValueError("Incomplete test quartet")
    flips = []
    for (kind, p), (other, q) in zip(base, merged, strict=True):
        if kind != other:
            raise ValueError("Mismatched test labels")
        flips.append(
            int((q >= 0.5) == (kind == "match")) - int((p >= 0.5) == (kind == "match"))
        )
    groups = [fmean(flips[i : i + 16]) for i in range(0, len(flips), 16)]
    rng = random.Random(2211)
    draws = sorted(fmean(rng.choices(groups, k=len(groups))) for _ in range(5000))
    return dict(
        corrected=flips.count(1),
        regressed=flips.count(-1),
        accuracy_change=fmean(flips),
        accuracy_change_ci95=[draws[125], draws[-126]],
    )


def ranking(decisions, samples):
    """For each caption, route to the higher-scoring of the two photos."""
    pairs = {}
    for (question, _), (kind, p) in zip(decisions, samples, strict=True):
        pair = pairs.setdefault(question["instruction"], {})
        if kind in pair:
            raise ValueError("Duplicate caption within a stratum")
        pair[kind] = p
    result = {}
    for kind in ("hard", "easy"):
        margins = [
            pair["match"] - pair[kind] for pair in pairs.values() if kind in pair
        ]
        if len(margins) * 4 != len(samples):
            raise ValueError("Missing caption pair")
        result[kind] = dict(
            correct=sum(m > 0 for m in margins),
            ties=margins.count(0),
            pairs=len(margins),
        )
    return result


def samples(data, scored):
    labels = json.loads((data / "labels.json").read_text())
    predictions = list(teacher_decisions(data / "score.jsonl", scored))
    output = {}
    offset = 0
    for split in ("calibration", "test"):
        output[split] = []
        if len(labels[split]) != SPLITS[split][2]:
            raise ValueError("Unexpected photo count")
        for kinds in labels[split]:
            if sorted(kinds) != ["easy", "hard", "match", "match"]:
                raise ValueError("Invalid photo strata")
            for kind, (question, probs) in zip(
                kinds, predictions[offset : offset + 4], strict=True
            ):
                if question["target"] != int(kind != "match") or len(probs) != 2:
                    raise ValueError("Invalid photo label")
                output[split].append((kind, probs[0]))
            offset += 4
    if offset != len(predictions):
        raise ValueError("Unexpected number of predictions")
    return output, ranking(predictions[-len(output["test"]) :], output["test"])


def report(data, directory):
    config = json.loads((directory / "job.json").read_text())
    result = dict(
        vision_eval=config.get("vision_eval", "training"),
        training=json.loads((directory / "measurement.json").read_text()),
        update_max_abs_error=json.loads((directory / "updates.json").read_text()),
    )
    test = {}
    for name in ("base", "merged"):
        scored = records(directory / name / "teacher.jsonl")
        splits, routing = samples(data, scored)
        test[name] = splits["test"]
        temperature = fit_temperature(splits["calibration"])
        result[name] = dict(
            routing=routing,
            raw=metrics(test[name]),
            temperature=temperature,
            calibrated=metrics(test[name], temperature),
        )
        if name == "merged":
            result["reload"] = reload_metrics(
                config, scored[: len(records(config["eval_file"]))]
            )
    result["paired"] = paired(test["base"], test["merged"])
    return result


def mixed(data):
    """Keep each four-question state intact even where an update cuts across it."""
    for split, widths in (("train", [1, 4, 2]), ("eval", [2])):
        photos = iter(records(data / (split + ".jsonl")))
        with (data / ("mixed-" + split + ".jsonl")).open("x") as out:
            for width in widths:
                group = [next(photos) for _ in range(width)]
                # Neighboring images may also satisfy the caption. Name the intended one.
                item = group[-1]
                item["image_paths"] = [row["image_paths"][0] for row in group]
                item["text"] = "Answer each question about the last photo only."
                print(json.dumps(item), file=out)


def train(args):
    from check_vision_training import check_local_updates
    from measure_decider_vision import compare_eval_modes, measure

    directory = args.directory
    config = job(
        args.data,
        args.model,
        directory,
        args.cache_mib,
        mixed=args.mixed,
        vision_eval=args.vision_eval,
    )
    path = directory / "job.json"
    measure(args.trainer, path, args.nvml_device, reference=args.reference_run)
    run = Path(config["output_dir"])
    info = json.loads((run / "report.json").read_text())
    if info.get("vision_eval", "training") != args.vision_eval:
        raise ValueError("Trainer used a different vision evaluation mode")
    if args.training_control:
        print(
            f"Identical training files: {compare_eval_modes(run, args.training_control)}"
        )
    if info["projection_math"] != "f32" or info["updates"] != (3 if args.mixed else 20):
        raise ValueError("Unexpected photo training trajectory")
    updates = check_local_updates(config, info, run, config["alpha"] / config["rank"])
    (directory / "updates.json").write_text(json.dumps(updates))
    print(json.dumps(updates))


def score(args):
    config = json.loads((args.directory / "job.json").read_text())
    model = Path(config["model_dir"])
    env = os.environ.copy()
    env.pop("ANTFLY_DECIDER_CUDA_NF4", None)
    env.pop("ANTFLY_GLIDE_CUDA_FP32", None)
    with tempfile.TemporaryDirectory(dir=args.directory) as temp:
        if args.variant == "merged":
            merged = Path(temp) / "model"
            subprocess.run(
                [args.merge, model, config["output_dir"], merged], check=True, env=env
            )
            model = merged
        subprocess.run(
            [
                args.trainer,
                "--teacher",
                model,
                args.data / "score.jsonl",
                args.directory / args.variant,
            ],
            check=True,
            env=env,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="action", required=True)
    prepare_args = modes.add_parser("prepare")
    prepare_args.add_argument("--fixture", type=Path, default=FIXTURE)
    training = modes.add_parser("train")
    training.add_argument("model", type=Path)
    training.add_argument("--cache-mib", type=int, required=True)
    training.add_argument("--nvml-device", type=int)
    training.add_argument("--mixed", action="store_true")
    training.add_argument(
        "--vision-eval", choices=("training", "inference"), default="training"
    )
    controls = training.add_mutually_exclusive_group()
    controls.add_argument(
        "--reference-run", type=Path, help="Uncached run with the same evaluation mode"
    )
    controls.add_argument(
        "--training-control",
        type=Path,
        help="Training-mode evaluation control for --vision-eval inference",
    )
    scoring = modes.add_parser("score")
    scoring.add_argument("variant", choices=("base", "merged"))
    scoring.add_argument("--merge", type=Path)
    reporting = modes.add_parser("report")
    for command in (prepare_args, training, scoring, reporting):
        command.add_argument("data", type=Path)
        if command != prepare_args:
            command.add_argument("directory", type=Path)
        if command in (training, scoring):
            command.add_argument("--trainer", required=True, type=Path)
    args = parser.parse_args()
    if args.action == "prepare":
        prepare(args.fixture, args.data)
        mixed(args.data)
    verify(args.data)
    if args.action == "prepare":
        return
    if args.action == "train":
        if args.training_control and args.vision_eval != "inference":
            parser.error("--training-control requires --vision-eval inference")
        train(args)
    elif args.action == "score":
        if args.variant == "merged" and args.merge is None:
            parser.error("Merged scoring requires --merge")
        score(args)
    else:
        result = report(args.data, args.directory)
        print(json.dumps(result, indent=2, allow_nan=False))
        if not result["reload"]["passed"]:
            raise SystemExit("Reloaded evaluation differs from training")


if __name__ == "__main__":
    main()
