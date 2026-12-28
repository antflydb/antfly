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

"""Train Decider and score paired, held-out intent and document decisions."""

import argparse
import hashlib
import io
import json
import math
import os
import random
import shutil
import subprocess
import tempfile
import urllib.request
from pathlib import Path

import qualify_decider as qual
from measure_decider_vision import delta_counters

FIXTURES = Path.home() / ".cache/antfly/conformance-fixtures/decider"
# In each tuple the first file is the published test split.
SOURCES = {
    "banking": (
        "PolyAI/banking77",
        "1846984189f2bc0ac51c6fc3a600fa9e1714e0c6",
        "1f40f777c33f0edfa6c530ff84fe2878db6490838c12d22d036f626948905341",
        "8dc89b87a188509c42cce5a086e8f7c1ff4a225bdd9ae3f23e6cdfa5806e363a",
    ),
    "documents": (
        "hf-tuner/rvl-cdip-document-classification",
        "25b73ea8482e805ef40750464959e910e4579921",
        "b8cc3ea4af0c6871dc8ad76ac16cecbcfcc510347d075b9d63abdbf674985e7d",
        "626d8081a5bc7ec6033c4d59367b2cf693cee057ff417c546808bb4b08672ea9",
        "e47e66a7e386a0a7c0ea441165a4c4e1c96eb04eb15b74222c2c076be2bd0522",
    ),
}
INTENTS = (
    "card_arrival",
    "card_delivery_estimate",
    "get_physical_card",
    "getting_spare_card",
    "order_physical_card",
    "card_not_working",
    "declined_card_payment",
    "contactless_not_working",
    "pending_card_payment",
    "reverted_card_payment?",
    "card_payment_not_recognised",
    "transaction_charged_twice",
)


def thumbnail(encoded):
    from PIL import Image, ImageOps

    with Image.open(io.BytesIO(encoded)) as source:
        page = ImageOps.pad(
            source.convert("L"), (256, 320), Image.Resampling.LANCZOS, color=255
        )
    out = io.BytesIO()
    page.save(out, format="PNG")
    return out.getvalue()


def verified_file(cache, repo, revision, name, digest, download):
    path = cache / (digest + ".parquet")
    if not path.exists() and download:
        cache.mkdir(parents=True, exist_ok=True)
        url = f"https://huggingface.co/datasets/{repo}/resolve/{revision}/data/{name}.parquet"
        with tempfile.TemporaryDirectory(dir=cache) as tmp:
            partial = Path(tmp) / path.name
            with (
                urllib.request.urlopen(url, timeout=120) as response,
                partial.open("wb") as out,
            ):
                shutil.copyfileobj(response, out)
            verify(partial, digest)
            partial.replace(path)
    else:
        verify(path, digest)
    return path


def verify(path, digest):
    with path.open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != digest:
            raise ValueError(f"Unexpected content for {path.name}")


def examples(dataset, test, cache, download=False):
    import pyarrow.parquet as pq

    repo, revision, heldout, *training = SOURCES[dataset]
    for index, digest in enumerate([heldout] if test else training):
        name = (
            "test-00000-of-00001"
            if test
            else f"train-{index:05d}-of-{len(training):05d}"
        )
        path = verified_file(cache, repo, revision, name, digest, download)
        parquet = pq.ParquetFile(path)
        names = json.loads(parquet.metadata.metadata[b"huggingface"])["info"][
            "features"
        ]["label"]["names"]
        for batch in parquet.iter_batches(64):
            for row in batch.to_pylist():
                label = names[row["label"]]
                if dataset == "banking":
                    if label in INTENTS:
                        yield label, row["text"]
                else:
                    yield label, row["image"]["bytes"]


def select(rows, labels, count, seen):
    """Deduplicate states before sampling. Select the held-out set first."""
    grouped = {label: [] for label in labels}
    for label, value in rows:
        if isinstance(value, str):
            key = " ".join(value.casefold().split()).encode()
        else:
            value = thumbnail(value)
            key = value
        digest = hashlib.sha256(key).digest()
        if digest in seen:
            continue
        seen.add(digest)
        grouped[label].append(value)
    for label, values in grouped.items():
        if len(values) < count:
            raise ValueError(f"Insufficient distinct examples for {label}")
        random.Random(2211).shuffle(values)
    return grouped


def prepare(dataset, output, cache, download=False):
    banking = dataset == "banking"
    heldout = list(examples(dataset, True, cache, download))
    labels = list(INTENTS) if banking else sorted({label for label, _ in heldout})
    if not banking and len(labels) != 16:
        raise ValueError("Expected all 16 document classes")
    seen = set()
    ntrain, ntest = (24, 40) if banking else (32, 32)
    test = select(heldout, labels, ntest, seen)
    train = select(examples(dataset, False, cache, download), labels, ntrain + 8, seen)
    options = [
        dict(key=str(i), description=name.replace("_", " ").rstrip("?"))
        for i, name in enumerate(labels)
    ]
    instruction = (
        "Route this customer message to the most specific support intent."
        if banking
        else "Route this scanned page by document type."
    )
    output.mkdir(parents=True)
    for split, group, start, end in [
        ("train", train, 0, ntrain),
        ("eval", train, ntrain, ntrain + 8),
        ("test", test, 0, ntest),
    ]:
        rows = []
        for i, label in enumerate(labels):
            for value in group[label][start:end]:
                row = dict(
                    questions=[dict(instruction=instruction, options=options, target=i)]
                )
                if banking:
                    row["text"] = value
                else:
                    name = hashlib.sha256(value).hexdigest() + ".png"
                    (output / name).write_bytes(value)
                    row["image_paths"] = [name]
                rows.append(row)
        random.Random(2211).shuffle(rows)
        with (output / (split + ".jsonl")).open("x") as f:
            for row in rows:
                print(json.dumps(row), file=f)


def mcnemar(corrected, regressed):
    """Exact, two-sided sign test on discordant pairs, one decision per state."""
    n = corrected + regressed
    tail = sum(math.comb(n, i) for i in range(min(corrected, regressed) + 1))
    return min(1.0, (2 * tail) / (1 << n))


def paired_scores(job, test, base, merged):
    excluded = [Path(job[key]) for key in ("train_file", "eval_file")]
    if qual.state_ids(excluded[0]) & qual.state_ids(excluded[1]):
        raise ValueError("Training and development states overlap")
    scores = qual.routing_metrics(test, [base, merged], excluded)
    if scores["base"]["decisions"] != len(qual.state_ids(test)) or any(
        len(row["questions"]) != 1 for row in qual.decision_records(test)
    ):
        raise ValueError("Expected one decision per distinct test state")
    scores["paired"]["mcnemar_p"] = mcnemar(**scores["paired"])
    per_class = {}
    for stage, export in [("base", base), ("merged", merged)]:
        for q, probs in qual.teacher_decisions(test, export):
            target = q["target"]
            label = q["options"][target]["description"]
            counts = per_class.setdefault(label, dict(rows=0, base=0, merged=0))
            counts["rows"] += stage == "base"
            counts[stage] += probs.index(max(probs)) == target
    scores["per_class_correct"] = per_class
    return scores


def score(job, test, base, merged, dev):
    scores = paired_scores(job, test, base, merged)
    scores["reload"] = qual.reload_metrics(job, dev)
    return scores


def field_environment(bf16, *, replay=False):
    """Use the same precision for the base and both reloaded evaluations."""
    env = os.environ.copy()
    env.pop("ANTFLY_DECIDER_CUDA_NF4", None)
    env.pop("ANTFLY_DECIDER_CUDA_DECODER_AUTOGRAD_ORDER", None)
    if bf16:
        env.pop("ANTFLY_GLIDE_CUDA_FP32", None)
    for key in (
        "ANTFLY_CUDA_TRAINING_BF16_DECODER",
        "ANTFLY_CUDA_TRAINING_BF16_VISION",
        "ANTFLY_DECIDER_CUDA_MULTIMODAL_BF16",
    ):
        env[key] = "1" if bf16 else "0"
    env["ANTFLY_CUDA_TRAINING_BF16_DELTA"] = "1" if bf16 and not replay else "0"
    return env


def run(args):
    data, out = args.data.resolve(), args.output.resolve()
    vision = args.method == "vision"
    if (args.vision_eval or args.vision_bf16) and not vision:
        raise ValueError("Vision options require vision tuning")
    if args.vision_bf16 and args.vision_eval == "inference":
        raise ValueError("BF16 requires training arithmetic for development scores")
    if (args.require_tensor_delta or args.replay_delta) and not args.vision_bf16:
        raise ValueError("Delta schedule options require --vision-bf16")
    if vision and not all(
        row.get("image_paths") for row in qual.records(data / "train.jsonl")
    ):
        raise ValueError("Vision tuning requires image data")
    job = dict(
        model_dir=str(args.model.resolve()),
        output_dir=str(out / "run"),
        train_file=str(data / "train.jsonl"),
        eval_file=str(data / "eval.jsonl"),
        epochs=args.epochs,
        learning_rate=0.0002,
        batch_size=16,
        method="lora" if vision else args.method,
        capture_trajectory=True,
        rank=4,
        alpha=4,
    )
    if vision:
        job.update(
            target="vision",
            vision_cache_mib=1024,
            vision_eval=args.vision_eval or "training",
        )
        if args.vision_bf16:
            job["vision_precision"] = "bf16"
    out.mkdir(parents=True)
    path = out / "job.json"
    path.write_text(json.dumps(job, indent=2))
    env = field_environment(args.vision_bf16, replay=args.replay_delta)
    subprocess.run([args.trainer, path], env=env, check=True)

    counters = {}
    if vision:
        training = json.loads((out / "run" / "report.json").read_text())
        counters = delta_counters(training, require=args.require_tensor_delta)
        if args.replay_delta and counters.get("delta_tensor_scans"):
            raise ValueError("Unexpected tensor delta execution during replay")

    def teacher(model, split, name):
        dest = out / name
        subprocess.run(
            [args.trainer, "--teacher", model, split, dest], env=env, check=True
        )
        return qual.records(dest / "teacher.jsonl")

    test = data / "test.jsonl"
    base = teacher(args.model, test, "base")
    with qual.deployed_model(job, args.merge, out) as model:
        dev = teacher(model, job["eval_file"], "dev")
        merged = teacher(model, test, "merged")
    result = score(job, test, base, merged, dev)
    result.update(counters)
    report = json.dumps(result, indent=2, allow_nan=False)
    (out / "scores.json").write_text(report + "\n")
    print(report)
    if not result["reload"]["passed"]:
        raise SystemExit(
            "Reload drift exceeds tolerance. See scores.json for paired results."
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    prep = actions.add_parser("prepare")
    prep.add_argument("dataset", choices=SOURCES)
    prep.add_argument("output", type=Path)
    prep.add_argument("--cache", type=Path, default=FIXTURES)
    prep.add_argument(
        "--download", action="store_true", help="Fetch missing pinned Parquet files"
    )
    bench = actions.add_parser("run")
    bench.add_argument("data", type=Path)
    bench.add_argument("model", type=Path)
    bench.add_argument("method", choices=("readout", "lora", "vision"))
    bench.add_argument("output", type=Path)
    bench.add_argument("--trainer", default="train-decider")
    bench.add_argument("--merge", default="merge-decider")
    bench.add_argument("--epochs", type=int, default=4)
    bench.add_argument(
        "--vision-bf16",
        action="store_true",
        help="Use the experimental BF16 vision and decoder paths for training and reload",
    )
    delta = bench.add_mutually_exclusive_group()
    delta.add_argument(
        "--require-tensor-delta",
        action="store_true",
        help="Fail unless BF16 training actually ran the tensor delta backward pass",
    )
    delta.add_argument(
        "--replay-delta",
        action="store_true",
        help="Use the tokenwise BF16 replay control for this qualification",
    )
    bench.add_argument(
        "--vision-eval",
        choices=("training", "inference"),
        help="Choose training or deployment arithmetic for vision development scores",
    )
    args = parser.parse_args()
    if args.action == "prepare":
        prepare(args.dataset, args.output, args.cache, args.download)
    else:
        run(args)
