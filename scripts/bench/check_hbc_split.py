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

"""Check matched quick-HBC control, immediate reuse and rollback receipts."""

import argparse
from pathlib import Path
import random
import re


def read(path, rows):
    text = path.read_text()

    def one(pattern):
        matches = re.findall("^" + pattern + "$", text, re.MULTILINE)
        if len(matches) != 1:
            raise ValueError(f"{path} expected one {pattern}")
        return matches[0]

    one(f"quick_ingest rows={rows} ns=[0-9]+ rows_s=[0-9]+")
    digest = one(r"quick_reopen_and_search_us=\d+ ordered_hash=([a-f0-9]+)")
    loads, reads = one(
        r"quick_io stage=capture elapsed_ns=\d+ loads=(\d+) reads=(\d+|null) .*"
    )
    hits = re.findall(r"^quick_oracle query=(\d+) hits=(\d+)$", text, re.MULTILINE)
    if [int(q) for q, _ in hits] != list(range(256)):
        raise ValueError(f"{path} missing or reordered queries")
    scores = [int(n) for _, n in hits]
    if max(scores) > 10:
        raise ValueError(f"{path} invalid hit count")
    one(f"quick_recall k=10 queries=256 hits={sum(scores)} possible=2560")
    return digest, scores, int(loads), reads


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("rows", type=int)
    parser.add_argument("control", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--rollback", type=Path)
    parser.add_argument("--budget-pp", type=float, default=0.5)
    args = parser.parse_args()
    control = read(args.control, args.rows)
    candidate = read(args.candidate, args.rows)
    if args.rollback and read(args.rollback, args.rows)[:3] != control[:3]:
        raise SystemExit("Rollback changed order, recall or loader count")
    delta = [b - a for a, b in zip(control[1], candidate[1])]
    rng = random.Random(1)
    samples = sorted(sum(rng.choices(delta, k=256)) for _ in range(5000))
    scale = 100 / 2560
    for name, (digest, scores, loads, reads) in zip(
        ("control", "reuse"), (control, candidate)
    ):
        print(
            f"{name} hash={digest} recall={sum(scores) * scale:.3f}% loads={loads} reads={reads}"
        )
    print(
        f"delta_pp={sum(delta) * scale:.3f} paired_95=[{samples[125] * scale:.3f}, {samples[4874] * scale:.3f}]"
    )
    if candidate[2] >= control[2]:
        raise SystemExit("No loader reduction")
    if not (0 <= args.budget_pp <= 100 and sum(delta) * scale >= -args.budget_pp):
        raise SystemExit("Outside recall budget")


if __name__ == "__main__":
    main()
