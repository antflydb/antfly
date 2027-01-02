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

"""Compare two five-unit stripped links using the current host's pinned Zig."""

import argparse
import json
import math
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def library_peak_mb(summary, mode):
    # Use the archive reporter's decimal units and ignore cached steps.
    sys.path.insert(0, str(ROOT.parent / "scripts"))
    try:
        from report_zig_archive_costs import compile_stats
    finally:
        sys.path.pop(0)
    stats = compile_stats(summary, mode)
    peaks = [
        row["peak_rss_bytes"]
        for name, row in stats.items()
        if name.startswith("table-")
    ]
    return f"{max(peaks) / 1_000_000:g}" if peaks else "cached or unavailable"


def build(mode, shared, probe="table"):
    name = "shared" if shared else "local"
    command = [
        sys.executable,
        "tools/run_bounded_zig_build.py",
        "--",
        "build",
        "--build-file",
        "build_support/runtime_tables.build.zig",
        "--cache-dir",
        str(ROOT / ".zig-cache"),
        "--prefix",
        str(ROOT / "zig-out"),
        "-Doptimize=" + mode,
        "-Dshared=" + str(shared).lower(),
        "--summary",
        "all",
        "-j3",
    ]
    if probe != "table":
        command.append(f"-D{probe}=true")
    if probe == "sql":
        command.extend(["install", "archives"])
    start = time.monotonic()
    result = subprocess.run(
        command,
        check=False,
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    if result.returncode:
        sys.exit(result.stdout)
    elapsed = time.monotonic() - start
    peak = library_peak_mb(result.stdout, mode)
    dest = ROOT / ".zig-cache" / f"{probe}-probe-{mode}-{name}"
    shutil.copy2(ROOT / "zig-out/bin/table-probe", dest)
    print(
        f"{mode} {name}  {dest.stat().st_size:,} bytes  {elapsed:.2f}s wall  peak library compiler MB {peak}"
    )
    metrics = {"file_bytes": dest.stat().st_size, "build_s": elapsed}
    if probe == "sql":
        sys.path.insert(0, str(ROOT.parent / "scripts"))
        try:
            from report_zig_archive_costs import measure as archive_costs
        finally:
            sys.path.pop(0)
        paths = {
            str(i): ROOT / "zig-out/lib" / f"libtable-user-{i}.a" for i in range(5)
        }
        report = archive_costs(paths, {})
        metrics["archive_text_bytes"] = sum(
            row["text_bytes"] for row in report["units"].values()
        )
        metrics["shared_names"] = report["shared_names"]
        print(f"  five archives {metrics['archive_text_bytes']:,} code bytes")
    return dest, metrics


def measure(mode, rounds, probe="table"):
    paths, metrics = zip(*(build(mode, flag, probe) for flag in (False, True)))
    samples = [[], []]
    checksums = set()
    for i in range(rounds + 1):
        for j in (i % 2, 1 - i % 2):
            output = subprocess.check_output([paths[j]], stderr=subprocess.STDOUT)
            checksum, ns = output.split()
            checksums.add(checksum)
            if i:
                samples[j].append(int(ns))
    if len(checksums) != 1:
        sys.exit(f"{mode} output mismatch")
    a, b = map(statistics.median, samples)
    changes = sorted((y / x - 1) * 100 for x, y in zip(*samples))
    change = statistics.median(changes)
    # Central order statistics for a distribution-free interval on the median.
    rank = 0
    tail = 0
    while rank < rounds // 2:
        tail += math.comb(rounds, rank)
        if 40 * tail > 2**rounds:
            break
        rank += 1
    interval = (
        f" (95% interval {changes[rank]:+.2f}% to {changes[-1 - rank]:+.2f}%)"
        if rounds >= 6
        else ""
    )
    print(
        f"{mode} median batch {a / 1e6:.3f} → {b / 1e6:.3f} ms, paired change {change:+.2f}%{interval}, checksums match"
    )
    # The small SQL probe can fit on the same Mach-O pages even when the
    # compiler emits less code. Check its actual archive code size. Keep
    # the linked-file checks for table, codec and native function probes.
    field = "archive_text_bytes" if probe == "sql" else "file_bytes"
    if metrics[1][field] >= metrics[0][field]:
        sys.exit(f"{mode} shared {field} did not shrink")
    return {
        "mode": mode,
        "probe": probe,
        "local": metrics[0],
        "shared": metrics[1],
        "paired_elapsed_ns": list(zip(*samples)),
        "median_percent": change,
        "interval95_percent": [changes[rank], changes[-1 - rank]]
        if rounds >= 6
        else None,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=31)
    parser.add_argument(
        "--report", type=Path, help="Write machine-readable paired measurements"
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--functions", dest="probe", action="store_const", const="functions"
    )
    group.add_argument("--aacplus", dest="probe", action="store_const", const="aacplus")
    group.add_argument("--sql", dest="probe", action="store_const", const="sql")
    group.add_argument("--mp3", dest="probe", action="store_const", const="mp3")
    parser.set_defaults(probe="table")
    args = parser.parse_args()
    if not 1 <= args.rounds <= 1000:
        parser.error("rounds must be in 1..1000")
    titles = {
        "aacplus": "Shared AAC decoder",
        "functions": "Shared native functions",
        "mp3": "Shared MP3 synthesis",
        "sql": "SQL function arity rules versus shared indexed metadata",
        "table": "Shared runtime tables",
    }
    print(titles[args.probe])
    results = [measure(mode, args.rounds, args.probe) for mode in ("debug", "fast")]
    if args.report:
        args.report.write_text(json.dumps(results, indent=2) + "\n")
