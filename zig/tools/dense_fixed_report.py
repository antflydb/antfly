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

"""Compare paired fixed-effort dense trials after verifying the full ordered IDs.

Each .log requires a corresponding .bin file from ANTFLY_DENSE_FIXTURE_RANKINGS.
Aggregate repeats by query before bootstrapping. The interval measures variation
among query IDs and does not account for systematic differences between runs.
"""

import argparse
import re
import statistics
from pathlib import Path

from dense_effort_report import interval, percentile

ROW = re.compile(r"fixed arm=([01]) query=(\d+) round=([012]) hits=(\d+) ns=(\d+)")


def load_trials(paths, queries, rankings):
    samples = {(arm, q): [] for arm in range(2) for q in range(queries)}
    for path in paths:
        if path.with_suffix(".bin").read_bytes() != rankings:
            raise ValueError(f"ordered IDs changed in {path.name}")
        seen = set()
        for line in path.read_text().splitlines():
            if not line.startswith("fixed "):
                continue
            match = ROW.fullmatch(line)
            if not match:
                raise ValueError("malformed measurement")
            arm, q, repeat, hits, ns = map(int, match.groups())
            key = (arm, q, repeat)
            if key in seen or q >= queries or hits > 100 or not ns:
                raise ValueError("invalid or duplicate measurement")
            seen.add(key)
            samples[arm, q].append((hits, ns))
        if len(seen) != queries * 2 * 3:
            raise ValueError(f"incomplete trial in {path.name}")
    result = [{}, {}]
    for (arm, q), values in samples.items():
        hits, times = zip(*values)
        if len(set(hits)) != 1:
            raise ValueError("inconsistent recall across repeats")
        result[arm][q] = (hits[0], statistics.median(times))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", nargs="+", type=Path, required=True)
    parser.add_argument("--after", nargs="+", type=Path, required=True)
    parser.add_argument("--queries", type=int, default=128)
    args = parser.parse_args()
    rankings = args.before[0].with_suffix(".bin").read_bytes()
    if args.queries <= 0 or len(rankings) != args.queries * 2 * 100 * 8:
        raise ValueError("wrong reference ranking size")
    if len(args.before) != len(args.after):
        raise ValueError("unequal repeat counts")
    before = load_trials(args.before, args.queries, rankings)
    after = load_trials(args.after, args.queries, rankings)
    print(
        "arm recall_pct old_median_ms new_median_ms old_p95_ms new_p95_ms p95_delta_pct_CI95"
    )
    for arm, (old, new) in enumerate(zip(before, after)):
        if any(old[q][0] != new[q][0] for q in old):
            raise ValueError("oracle changed between trials")
        recall = statistics.mean(x[0] for x in old.values())
        times = [[v[1] / 1e6 for v in g.values()] for g in (old, new)]
        values = [statistics.median(t) for t in times]
        values.extend(percentile(t, 0.95) for t in times)
        values.extend(interval(new, old)[2:])
        print(arm, f"{recall:.3f}", *(f"{v:.2f}" for v in values))


if __name__ == "__main__":
    main()
