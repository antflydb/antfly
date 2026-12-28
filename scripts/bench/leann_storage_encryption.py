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

"""Compare direct and replicated LEANN persistence with the same synthetic corpus.

Peak RSS covers the whole process, including the resident vector dataset.
The medians retain the median peak for each group. max_peak_rss_bytes
records the highest individual process peak for each role and mode.
"""

import argparse
import json
import re
import statistics
import tempfile
from pathlib import Path

from lite_backup_encryption import archive_sha256, generation_guard, measure

ROLES = ("local", "replicated")
MODES = ("plain", "encrypted")
METRICS = (
    "build_ns",
    "sync_ns",
    "reopen_ns",
    "query_ns",
    "peak_rss_bytes",
    "graph_bytes",
)


def schedule(pairs):
    # Alternate the first member of each pair to balance warm-up effects.
    for role in ROLES:
        for i in range(pairs):
            for mode in reversed(MODES) if i % 2 else MODES:
                yield role, mode


def run_trial(binary, directory, role, mode, rows, dims, queries):
    command = [
        str(binary),
        str(directory / "graph"),
        role,
        mode,
        str(rows),
        str(dims),
        str(queries),
    ]
    with tempfile.TemporaryFile(dir=directory) as output:
        usage = measure(command, stdout=output)
        output.seek(0)
        return json.load(output) | usage


def compare(binary, directory, rows, dims, queries, pairs):
    if rows < 10 or dims < 2 or queries < 1 or pairs < 1:
        raise ValueError("invalid LEANN trial dimensions or count")
    check_binary = generation_guard([binary], "benchmark executable")
    digest = archive_sha256(binary)
    baselines = {}
    results = []
    for role, mode in schedule(pairs):
        check_binary()
        row = run_trial(binary, directory, role, mode, rows, dims, queries)
        check_binary()
        expected = {
            "role": role,
            "mode": mode,
            "rows": rows,
            "dims": dims,
            "queries": queries,
            "k": 10,
        }
        if (
            any(
                type(row.get(field)) is not type(value) or row[field] != value
                for field, value in expected.items()
            )
            or not isinstance(row.get("ranking_sha256"), str)
            or not re.fullmatch("[0-9a-f]{64}", row["ranking_sha256"])
            or any(
                type(row.get(field)) is not int or row[field] <= 0
                for field in (*METRICS, "vector_reads")
            )
        ):
            raise ValueError(f"invalid {role} {mode} benchmark result")
        # Compare each builder with its own unprotected graph. Committed
        # generations and local bulk builds can visit different candidates.
        outcome = (row["ranking_sha256"], row["vector_reads"])
        if baselines.setdefault(role, outcome) != outcome:
            raise ValueError(f"{role} {mode} rankings or vector reads changed")
        results.append(row)
    if archive_sha256(binary) != digest:
        raise ValueError("benchmark executable changed during comparison")
    check_binary()
    medians = []
    peaks = {role: {} for role in ROLES}
    for role in ROLES:
        for mode in MODES:
            group = [r for r in results if (r["role"], r["mode"]) == (role, mode)]
            if len({r["graph_bytes"] for r in group}) != 1:
                raise ValueError(f"unstable {role} {mode} graph size")
            peaks[role][mode] = max(row["peak_rss_bytes"] for row in group)
            medians.append(
                {"role": role, "mode": mode}
                | {k: statistics.median(r[k] for r in group) for k in METRICS}
            )
    return {
        "binary_sha256": digest,
        "medians": medians,
        "max_peak_rss_bytes": peaks,
        "trials": results,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--binary", type=Path, default=Path("zig/zig-out/bin/leann-storage-bench")
    )
    parser.add_argument("--rows", type=int, default=100000)
    parser.add_argument("--dims", type=int, default=128)
    parser.add_argument("--queries", type=int, default=512)
    parser.add_argument("--pairs", type=int, default=4)
    parser.add_argument("--work-dir", type=Path, default=Path("zig/zig-out"))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="leann-", dir=args.work_dir) as work:
        report = compare(
            args.binary.resolve(),
            Path(work),
            args.rows,
            args.dims,
            args.queries,
            args.pairs,
        )
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
