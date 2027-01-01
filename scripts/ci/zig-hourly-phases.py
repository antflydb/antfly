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

"""Summarize a complete antfly-api-hourly-bench log. Sample zero warms each path."""

import statistics
import sys
from pathlib import Path


def summarize(log):
    groups = {
        ("local_acquire", 1): 21,
        ("local_acquire", 16): 21,
        ("pinned", 1): 11,
        ("pinned", 16): 11,
        ("mixed", 16): 11,
    }
    samples = {key: [] for key in groups}
    for line in log.splitlines():
        _, marker, fields = line.partition("hourly_bench mode=")
        if not marker:
            continue
        mode, *metrics = fields.split()
        row = dict(field.split("=", 1) for field in metrics)
        key = (row.pop("phase"), int(row.pop("shards")))
        values = {name: int(value) for name, value in row.items()}
        if mode != "fast" or values["rows"] != 120000:
            raise ValueError("Expected 120000 rows in fast")
        if values["sample"] != len(samples[key]):
            raise ValueError(f"Missing or repeated sample for {key}")
        samples[key].append(values)

    for key, expected in groups.items():
        if len(samples[key]) != expected:
            raise ValueError(f"Incomplete measurements for {key}")
    if not any(row["commits"] for row in samples["mixed", 16][1:]):
        raise ValueError("No concurrent commit observed in measured scans")

    print(
        "phase shards n wall_median_ms wall_max_ms process_median_ms fold_median_ms commits"
        " slowest_sample slowest_process_ms slowest_fold_ms slowest_fold_cores slowest_commits"
    )
    for (phase, shards), series in samples.items():
        rows = series[1:]
        wall = [r["wall_ns"] for r in rows]
        if min(wall) <= 0:
            raise ValueError(f"Invalid elapsed time for {(phase, shards)}")
        # Keep CPU and commit counts attached to the same wall-clock outlier.
        # Process CPU includes the writer. Only fold CPU measures scan workers.
        slow = max(rows, key=lambda r: r["wall_ns"])
        folded = phase != "local_acquire"
        print(
            phase,
            shards,
            len(rows),
            f"{statistics.median(wall) / 1e6:.3f}",
            f"{max(wall) / 1e6:.3f}",
            f"{statistics.median(r['process_cpu_ns'] for r in rows) / 1e6:.3f}",
            f"{statistics.median(r['fold_cpu_ns'] for r in rows) / 1e6:.3f}"
            if phase != "local_acquire"
            else "-",
            sum(r["commits"] for r in rows),
            slow["sample"],
            f"{slow['process_cpu_ns'] / 1e6:.3f}",
            f"{slow['fold_cpu_ns'] / 1e6:.3f}" if folded else "-",
            f"{slow['fold_cpu_ns'] / slow['wall_ns']:.2f}" if folded else "-",
            slow["commits"],
        )


if __name__ == "__main__":
    summarize(Path(sys.argv[1]).read_text())
