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

"""Summarize a complete paired dense replay effort sweep.

Each effort is compared with ordinary replay at 0.50 on the same queries.
Intervals resample queries, keeping opponents paired in every replicate.
"""

import argparse
import math
import random
import re
import statistics
from pathlib import Path

ROW = re.compile(r"effort arm=([01]) query=(\d+) pct=(\d+) hits=(\d+) ns=(\d+)")


def load(path, queries, fine):
    efforts = range(45, 51) if fine else range(20, 51, 5)
    points = {(a, e): {} for a in (0, 1) for e in efforts}
    for line in path.read_text().splitlines():
        if not line.startswith("effort "):
            continue
        match = ROW.fullmatch(line)
        if not match:
            raise ValueError("malformed measurement")
        arm, q, effort, hits, ns = map(int, match.groups())
        group = points.get((arm, effort))
        if group is None or q >= queries or q in group or hits > 100 or not ns:
            raise ValueError("invalid or duplicate measurement")
        group[q] = (hits, ns)
    if queries <= 0 or any(len(group) != queries for group in points.values()):
        raise ValueError("incomplete or empty sweep")
    return points


def percentile(values, fraction):
    return sorted(values)[math.ceil(fraction * len(values)) - 1]


def interval(group, baseline, draws=3000):
    rng = random.Random(591)
    deltas, ratios = [], []
    for _ in range(draws):
        ids = rng.choices(range(len(group)), k=len(group))
        deltas.append(statistics.mean(group[i][0] - baseline[i][0] for i in ids))
        new = percentile([group[i][1] for i in ids], 0.95)
        old = percentile([baseline[i][1] for i in ids], 0.95)
        ratios.append(100 * (new / old - 1))
    return [
        percentile(samples, p) for samples in (deltas, ratios) for p in (0.025, 0.975)
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("--queries", type=int, default=128)
    parser.add_argument("--fine", action="store_true")
    args = parser.parse_args()
    data = load(args.log, args.queries, args.fine)
    print(
        "arm effort recall_pct median_ms p95_ms recall_delta_pp_CI95 p95_delta_pct_CI95"
    )
    for (arm, effort), group in data.items():
        recall = statistics.mean(x[0] for x in group.values())
        times = [x[1] / 1e6 for x in group.values()]
        intervals = interval(group, data[0, 50])
        print(
            arm,
            effort / 100,
            f"{recall:.3f}",
            f"{statistics.median(times):.2f}",
            f"{percentile(times, 0.95):.2f}",
            *(f"{v:.2f}" for v in intervals),
        )


if __name__ == "__main__":
    main()
