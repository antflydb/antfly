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

"""Aggregate a completed paper replacement around its largest full checkpoint.

The interval covers the source sequence advance from capture to installation.
It is not a clock join. A lagging index can process previously acknowledged
writes, so this report cannot prove a client waited on a worker.
"""

import argparse
import json
import math
import re
from pathlib import Path


def fields(line):
    return dict(re.findall(r"\b([a-z_]+)=(\w+)", line))


def full_checkpoint(lines):
    """Join only a published worker and its unique installation."""
    starts, built, published, installed = {}, {}, {}, {}
    for line in lines:
        if "dense posting checkpoint build started " in line:
            dest = starts
        elif "dense checkpoint worker " in line:
            dest = built
        elif "dense posting checkpoint published " in line:
            dest = published
        elif "dense checkpoint install " in line:
            dest = installed
        else:
            continue
        event = fields(line)
        generation = int(event["generation"])
        if dest is installed:
            # Two indexes can independently publish the same generation.
            dest.setdefault(generation, []).append(int(event["sequence"]))
            continue
        attempt = event.get("attempt", "")
        if not re.fullmatch(r"[0-9]+_[1-9][0-9]*", attempt):
            raise ValueError("untimed checkpoint")
        key = generation, int(event["sequence"]), event["kind"], attempt
        if key in dest:
            raise ValueError("ambiguous checkpoint identity")
        dest[key] = event
    full = [key for key in published if key[2] == "full"]
    if not full:
        raise ValueError("missing full checkpoint")
    key = max(full, key=lambda k: int(published[k]["bytes"]))
    start, worker, publication = starts[key], built[key], published[key]
    if worker["success"] != "true" or worker["staged_bytes"] != publication["bytes"]:
        raise ValueError("unverified full checkpoint")
    latest = max(published, key=lambda k: int(k[-1].split("_")[0]))
    if int(published[latest]["wal_tail_bytes"]) != 0:
        raise ValueError("unsealed final checkpoint")

    def install(k):
        values = installed.get(k[0], [])
        if len(values) != 1 or values[0] < k[1]:
            raise ValueError("ambiguous installed sequence")
        return values[0]

    return dict(
        captured=key[1],
        installed=install(key),
        final=install(latest),
        output_bytes=int(publication["bytes"]),
        delta_depth=int(start["chain_deltas"]),
        broad=start["broad_rewrite"] == "true",
        wal_trigger=start["trigger"] == "wal",
        wal_prefix_bytes=int(start["wal_prefix_bytes"]),
        wal_tail_bytes=int(publication["wal_tail_bytes"]),
        build_s=int(worker["build_wall_ns"]) / 1e9,
        pause_s=int(worker["build_pause_ns"]) / 1e9,
        cpu_s=int(worker["build_thread_cpu_ns"]) / 1e9,
    )


def p95(values):
    if not values:
        return None
    return 1000 * sorted(values)[math.ceil(0.95 * len(values)) - 1]


def windows(checkpoint, acknowledgments, calls, reads, flank=512):
    """Test both extremes for placement of non-batch source increments."""
    n = len(calls)
    if not n or n != len(acknowledgments) or flank <= 0:
        raise ValueError("incomplete write receipt")
    prior = (0, 0)
    for (t, rows), latency in zip(acknowledgments, calls):
        if not (
            math.isfinite(t)
            and t > prior[0]
            and type(rows) is int
            and rows > prior[1]
            and math.isfinite(latency)
            and latency > 0
        ):
            raise ValueError("invalid acknowledgement stream")
        prior = t, rows
    if any(
        "error" in r
        or r.get("ineligible", 0)
        or not math.isfinite(r["arrival"])
        or not math.isfinite(r["latency"])
        or r["latency"] <= 0
        for r in reads
    ):
        raise ValueError("invalid concurrent read stream")

    def interval(lo, hi):
        prev = acknowledgments[lo - 1] if lo else (0, 0)
        last = acknowledgments[hi - 1]
        elapsed = last[0] - prev[0]
        rows = last[1] - prev[1]
        concurrent = [r["latency"] for r in reads if prev[0] <= r["arrival"] < last[0]]
        return dict(
            rows=rows,
            seconds=elapsed,
            rows_s=rows / elapsed,
            write_p95_ms=p95(calls[lo:hi]),
            searches=len(concurrent),
            search_p95_ms=p95(concurrent),
        )

    extra = checkpoint["final"] - n
    if extra < 0 or checkpoint["installed"] - checkpoint["captured"] <= extra:
        raise ValueError("insufficient sequence coverage")

    def profile(lo, hi):
        if not 0 < lo < hi < n:
            raise ValueError("checkpoint does not have two observed flanks")
        return dict(
            before=interval(max(0, lo - flank), lo),
            covered=interval(lo, hi),
            after=interval(hi, min(n, hi + flank)),
        )

    left, right = checkpoint["captured"], checkpoint["installed"]
    # If each batch consumes one sequence, the inner range is common to all
    # placements of the extra sequence increments, including inside the build.
    return dict(
        checkpoint=checkpoint,
        extra_sequences=extra,
        aligned_to_end=profile(left - extra, right - extra),
        aligned_to_start=profile(left, right),
        common=interval(left, right - extra),
    )


def summarize(root):
    directory = root / "rankings"
    result = json.loads((directory / "result.json").read_text())

    def load(name):
        with (directory / name).open() as f:
            return [json.loads(line) for line in f]

    acks = load("b-acknowledgments.jsonl")
    reads = load("migration-reads.jsonl")
    if (
        not acks
        or acks[-1][1] != result["b_rows"]
        or not reads
        or len(reads) != math.ceil(result["b_load_seconds"] * result["qps"])
        or sorted(r["slot"] for r in reads) != list(range(len(reads)))
    ):
        raise ValueError("incomplete replacement")
    with (root / "server.log").open(errors="replace") as f:
        checkpoint = full_checkpoint(f)
    return windows(checkpoint, acks, result["write_samples_seconds"], reads)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trial", type=Path)
    try:
        print(json.dumps(summarize(parser.parse_args().trial), allow_nan=False))
    except (OSError, ArithmeticError, KeyError, ValueError, TypeError):
        parser.error("incomplete or inconsistent replacement receipts")
