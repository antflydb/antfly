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

"""Compare two embedded libraries on the same encrypted search directory."""

import argparse
import json
import os
import random
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

from directory_primary_encryption import (
    build,
    inventory,
    latency_metrics,
    recovery_options,
    rewrap,
    secondary_pass,
    storage_options,
    stream_batches,
    verified_segments,
    verify_searches,
    verify_secondary,
)
from lite_backup_encryption import archive_sha256 as digest, generation_guard


def worker(mode, root, rows, searches, dimensions):
    import antfly_embedded as af

    options = (
        recovery_options(root)
        if mode == "recovery"
        else storage_options(root, True, create=mode == "seed")
    )
    if mode == "seed":
        if dimensions:
            fixture = SimpleNamespace(
                rows=rows,
                searches=searches,
                value_bytes=512,
                vector_dimensions=dimensions,
                secondary_searches=searches,
            )
            build(root / "db", options, stream_batches(fixture), True, dimensions)
            return
        rng = random.Random(2008)
        with af.open(root / "db", **options) as db:
            db.add_index(
                {
                    "name": "full_text_index_v0",
                    "type": "full_text",
                    "config_json": {"field": "term"},
                }
            )
            for start in range(0, rows, 32):
                batch = {
                    f"row{i}": {
                        "term": f"uniqueterm{i:06}",
                        "v": rng.randbytes(512).hex(),
                    }
                    for i in range(start, min(start + 32, rows))
                }
                db.batch_json({"inserts": batch})
            db.run_until_idle()
        return
    ids = random.Random(2011 if dimensions else 2008).sample(range(rows), searches)
    if not dimensions:
        probes = [(f"row{i}", f"uniqueterm{i:06}") for i in ids]
    started = time.monotonic_ns()
    with af.open(root / "db", mode=af.OpenMode.READONLY, **options) as db:
        opened = time.monotonic_ns()
        verified_segments(db, rows)
        if dimensions:
            verify_secondary(db, rows, dimensions)
            result = {"open_ms": (opened - started) / 1e6}
            for phase in ("first", "repeat"):
                samples = secondary_pass(db, ids, rows, dimensions, "profiles")
                result[f"{phase}_ms"] = sum(samples) / 1e6
                result.update(latency_metrics(phase, samples))
            print(json.dumps(result))
            return
        search_start = time.monotonic_ns()
        verify_searches(db, probes)
        first = time.monotonic_ns()
        verify_searches(db, probes)
        end = time.monotonic_ns()
    print(
        json.dumps(
            {
                "open_ms": (opened - started) / 1e6,
                "first_ms": (first - search_start) / 1e6,
                "repeat_ms": (end - first) / 1e6,
            }
        )
    )


def immutable_files(directory, dense=False):
    digests = inventory(directory)
    if Path("directory.key") not in digests:
        raise ValueError("fixture has no directory envelope")
    if dense and not any(
        path.suffix == ".afps" and path.parts[-3:-1] == ("profiles", "posting-segments")
        for path in digests
    ):
        raise ValueError("fixture has no dense posting segments")
    if not any(path.suffix == ".seg" for path in digests):
        raise ValueError("fixture has no full-text segments")
    return digests


def paired_reads(libraries, trials, run):
    samples = {name: [] for name in libraries}
    for trial in range(trials + 1):
        for name in libraries if trial % 2 == 0 else reversed(libraries):
            sample = run(libraries[name])
            if trial:
                samples[name].append(sample)
    return {
        "samples": samples,
        "median_ms": {
            name: {
                metric: statistics.median(s[metric] for s in values)
                for metric in values[0]
            }
            for name, values in samples.items()
        },
    }


def compare(root, args):
    # Resolve build links once, including the seed and the optional rewrap CLI.
    libraries = {
        "baseline": args.baseline.resolve(strict=True),
        "candidate": args.library.resolve(strict=True),
    }
    binaries = dict(libraries)
    if args.binary:
        binaries["cli"] = args.binary.resolve(strict=True)
    check_inputs = generation_guard(binaries.values(), "benchmark binary")

    def fingerprints():
        return {name: digest(path) for name, path in binaries.items()}

    hashes = fingerprints()
    check_inputs()
    if hashes["baseline"] == hashes["candidate"]:
        raise ValueError("expected two distinct library builds")

    def run(mode, library):
        check_inputs()
        output = subprocess.check_output(
            [
                sys.executable,
                __file__,
                "--worker",
                mode,
                str(root),
                str(args.rows),
                str(args.searches),
                str(args.dense_dimensions),
            ],
            env={**os.environ, "ANTFLY_LIBRARY": str(library)},
            text=True,
        )
        check_inputs()
        if mode != "seed":
            return json.loads(output)

    run("seed", libraries["baseline"])

    def measure(mode):
        image = immutable_files(root / "db", bool(args.dense_dimensions))
        result = paired_reads(libraries, args.trials, lambda path: run(mode, path))
        if immutable_files(root / "db", bool(args.dense_dimensions)) != image:
            raise ValueError("a read-only trial changed the enrolled files")
        return result

    report = {
        "rows": args.rows,
        "searches": args.searches,
        "dense_dimensions": args.dense_dimensions,
        "sha256": hashes,
        **measure("query"),
    }
    if args.binary:
        check_inputs()
        report["rewrap_ms"] = rewrap(root, binaries["cli"])
        check_inputs()
        report["recovery"] = measure("recovery")
    if hashes != fingerprints():
        raise ValueError("benchmark binary changed during the comparison")
    check_inputs()
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--baseline",
        type=Path,
        required=True,
        help="embedded library that creates the fixture",
    )
    parser.add_argument(
        "--library", type=Path, required=True, help="embedded library to compare"
    )
    parser.add_argument(
        "--work-dir", type=Path, help="parent filesystem for the disposable fixture"
    )
    parser.add_argument("--rows", type=int, default=4096)
    parser.add_argument("--searches", type=int, default=256)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument(
        "--dense-dimensions",
        type=int,
        default=0,
        help="probe dense self matches on a mixed-index fixture instead of full-text queries",
    )
    parser.add_argument(
        "--binary",
        type=Path,
        help="rewrap with this CLI and repeat with the successor key alone",
    )
    args = parser.parse_args()
    if args.dense_dimensions and (args.dense_dimensions < 8 or args.rows < 2):
        parser.error("dense fixtures require at least eight dimensions and two rows")
    if args.trials < 1 or not 1 <= args.searches <= args.rows:
        parser.error(
            "trials must be positive and searches must be between one and the row count"
        )
    with tempfile.TemporaryDirectory(dir=args.work_dir) as directory:
        print(json.dumps(compare(Path(directory).resolve(), args), indent=2))


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--worker":
        worker(
            sys.argv[2],
            Path(sys.argv[3]),
            int(sys.argv[4]),
            int(sys.argv[5]),
            int(sys.argv[6]),
        )
    else:
        main()
