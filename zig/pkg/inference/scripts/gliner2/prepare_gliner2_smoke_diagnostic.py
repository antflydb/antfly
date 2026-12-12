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

"""Build synthetic GLiNER2 smoke diagnostics; never use these as release data."""

from __future__ import annotations

import argparse
import itertools
import json
from pathlib import Path


NER_SOURCES = ("ner_smoke.jsonl",)

FULL_TASK_SOURCES = (
    "ner_smoke.jsonl",
    "classification_smoke.jsonl",
    "json_smoke.jsonl",
    "relation_smoke.jsonl",
    "mixed_task_smoke.jsonl",
    "multicount_smoke.jsonl",
)

PROFILES = {
    "ner": NER_SOURCES,
    "full-task": FULL_TASK_SOURCES,
}


def read_jsonl(path: Path) -> list[str]:
    rows: list[str] = []
    for line_no, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = line.strip()
        if not line:
            continue
        try:
            json.loads(line)
        except json.JSONDecodeError as exc:
            raise SystemExit(f"{path}:{line_no}: invalid JSONL: {exc}") from exc
        rows.append(line)
    if not rows:
        raise SystemExit(f"{path}: no JSONL rows")
    return rows


def write_jsonl(path: Path, rows: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(rows) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--testdata-dir",
        type=Path,
        default=Path(__file__).resolve().parents[2] / "testdata" / "gliner2",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path("/private/tmp/antfly-inference-gliner2-smoke-diagnostic"),
    )
    parser.add_argument(
        "--profile",
        choices=sorted(PROFILES),
        default="ner",
        help="diagnostic profile: ner for perf/residency gates, full-task for schema stress",
    )
    parser.add_argument("--train-count", type=int, default=32)
    parser.add_argument("--eval-count", type=int, default=8)
    args = parser.parse_args()

    if args.train_count <= 0 or args.eval_count <= 0:
        parser.error("--train-count and --eval-count must be positive")

    source_names = PROFILES[args.profile]
    fixtures = [args.testdata_dir / name for name in source_names]
    missing = [str(path) for path in fixtures if not path.exists()]
    if missing:
        raise SystemExit("missing GLiNER2 fixture(s):\n  " + "\n  ".join(missing))

    groups = [read_jsonl(path) for path in fixtures]
    train_stream = itertools.cycle(row for group in groups for row in group)
    eval_seed = [group[0] for group in groups]
    eval_stream = itertools.cycle(eval_seed)

    train_rows = [next(train_stream) for _ in range(args.train_count)]
    eval_rows = [next(eval_stream) for _ in range(args.eval_count)]
    write_jsonl(args.out_dir / "train.jsonl", train_rows)
    write_jsonl(args.out_dir / "eval.jsonl", eval_rows)
    print(
        f"wrote synthetic profile={args.profile} train={len(train_rows)} eval={len(eval_rows)} out_dir={args.out_dir}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
