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

"""Compare isolated fixed-cardinality DB lifetimes in fresh processes."""

import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys

PREFIX = "ANTFLY_BENCH_MEMORY_"
CASES = {
    "primary": {"NO_TEXT": "1", "NO_VECTOR": "1"},
    "text": {"NO_VECTOR": "1"},
    "dense": {"NO_TEXT": "1"},
    "both": {},
    "sync": {"SYNC": "1"},
    "collect": {"SYNC": "1", "COLLECT": "1"},
    "ann_cut": {"SYNC": "1", "COLLECT": "1", "ANN_CUT": str(2 * 1024**2)},
    "buckets": {"BUCKETS": "1"},
    "buckets_collect": {"BUCKETS": "1", "SYNC": "1", "COLLECT": "1"},
    "purge": {"PURGE": "1"},
}


def summarize(samples, cycles, purge):
    stages = ["ack", "indexed", "consolidated", "idle"]
    if purge:
        stages.append("purged")
    stages.append("resumed")
    expected = [("baseline", 0)]
    expected.extend((p, i) for i in range(cycles) for p in stages)
    expected.extend([("db_closed", cycles), ("closed", cycles)])
    if [(s["phase"], s["cycle"]) for s in samples] != expected:
        raise ValueError("incomplete or out-of-order lifecycle")
    baseline, closed = samples[0], samples[-1]
    for field in (
        "live",
        "blocks",
        "views",
        "references",
        "retired",
        "catalogs",
        "catalog_refs",
    ):
        if closed[field] != baseline[field]:
            raise ValueError(f"{field} did not return to its baseline")
    idle = [s for s in samples if s["phase"] == "idle"]
    resumed = [s for s in samples if s["phase"] == "resumed"]
    # Report the raw series so step changes and plateaus remain visible.
    report = {
        "idle": {
            k: [s[k] for s in idle]
            for k in idle[0]
            if k not in ("phase", "cycle", "search_us")
        },
        "resumed_search_us": [s["search_us"] for s in resumed],
        "indexed_self_rank": [
            s["self_rank"] for s in samples if s["phase"] == "indexed"
        ],
        "resumed_self_rank": [s["self_rank"] for s in resumed],
        "closed": closed,
    }
    # These are sampled advances. More than one checkpoint can occur
    # between samples. Do not count the initial base as a checkpoint.
    cuts = [s.get("ann_checkpoint_through") for s in idle]
    if any(cut is not None for cut in cuts):
        if any(cut is None for cut in cuts) or cuts != sorted(cuts):
            raise ValueError("incomplete or regressing serving checkpoint")
        report["serving_checkpoint_advances"] = sum(
            a < b for a, b in zip(cuts, cuts[1:])
        )
    if purge:
        after = [s for s in samples if s["phase"] == "purged"]
        if any(s["anon"] is None or s["malloc_used"] is None for s in after):
            raise ValueError(
                "purge comparison requires a GNU/Linux target with mallinfo2"
            )
        report["median_anon_release_bytes"] = statistics.median(
            x["anon"] - y["anon"] for x, y in zip(idle, after)
        )
    return report


def site_totals(lines, cycles):
    expected = {0, cycles // 2 - 1, cycles - 1}
    totals = {}
    for line in lines:
        if "memory_site {" not in line:
            continue
        site = json.loads(line.split("memory_site ", 1)[1])
        cycle = site["cycle"]
        address = hex(site["return_address"])
        group = totals.setdefault(cycle, {})
        if address in group or min(site["bytes"], site["count"]) <= 0:
            raise ValueError("inconsistent live allocation site")
        group[address] = dict(bytes=site["bytes"], count=site["count"])
    if set(totals) != expected:
        raise ValueError("missing allocation census")
    return totals


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--rows", type=int, default=1024)
    parser.add_argument("--cycles", type=int, default=8)
    parser.add_argument("--idle-ms", type=int, default=3000)
    parser.add_argument(
        "--sites",
        action="store_true",
        help="record live allocation return addresses at the first, middle and final idle samples",
    )
    parser.add_argument(
        "--cases",
        nargs="+",
        choices=CASES,
        default=["primary", "text", "dense", "both", "sync", "collect"],
    )
    args = parser.parse_args()
    base = {k: v for k, v in os.environ.items() if not k.startswith(PREFIX)}
    for name in args.cases:
        config = dict(
            CASES[name],
            ROWS=str(args.rows),
            CYCLES=str(args.cycles),
            IDLE_MS=str(args.idle_ms),
        )
        if args.sites:
            config["SITES"] = "1"
        env = {**base, **{PREFIX + k: v for k, v in config.items()}}
        print(f"measuring {name}", file=sys.stderr, flush=True)
        result = subprocess.run(
            [str(args.binary.resolve()), "--require-no-skips"],
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        if result.returncode:
            sys.stderr.write(result.stdout[-4000:])
            result.check_returncode()
        samples = [
            json.loads(line.split("memory_cycle ", 1)[1])
            for line in result.stdout.splitlines()
            if "memory_cycle {" in line
        ]
        summary = summarize(samples, args.cycles, name == "purge")
        if name == "ann_cut" and not summary.get("serving_checkpoint_advances"):
            raise ValueError(
                "no observed serving checkpoint, increase --cycles or --rows"
            )
        if args.sites:
            summary["sites"] = site_totals(result.stdout.splitlines(), args.cycles)
        print(
            json.dumps(
                dict(case=name, config=config, summary=summary, samples=samples)
            ),
            flush=True,
        )


if __name__ == "__main__":
    main()
