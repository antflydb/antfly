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

"""Compare two embedded libraries on the same encrypted full-text directory."""

import argparse
import hashlib
import json
import os
import random
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import antfly_embedded as af

from directory_primary_encryption import verify_searches, write_keyring


def worker(mode, root, rows, searches):
    options = dict(
        storage=af.Storage.DIRECTORY,
        directory_owner="paired-benchmark",
        directory_keyring=root / "keyring",
    )
    if mode == "seed":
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
    ids = random.Random(2008).sample(range(rows), searches)
    probes = [(f"row{i}", f"uniqueterm{i:06}") for i in ids]
    started = time.monotonic_ns()
    with af.open(root / "db", mode=af.OpenMode.READONLY, **options) as db:
        opened = time.monotonic_ns()
        verify_searches(db, probes)
        first = time.monotonic_ns()
        verify_searches(db, probes)
        end = time.monotonic_ns()
    print(
        json.dumps(
            {
                "open_ms": (opened - started) / 1e6,
                "first_ms": (first - opened) / 1e6,
                "repeat_ms": (end - first) / 1e6,
            }
        )
    )


def immutable_files(directory):
    digests = {}
    for path in sorted(directory.rglob("*")):
        if path.suffix in {".seg", ".tbl"} or path.name == "directory.key":
            with path.open("rb") as source:
                digests[str(path.relative_to(directory))] = hashlib.file_digest(
                    source, "sha256"
                ).hexdigest()
    if not any(path.endswith(".seg") for path in digests):
        raise ValueError("fixture has no full-text segments")
    return digests


def compare(root, args):
    def run(mode, library):
        return subprocess.check_output(
            [
                sys.executable,
                __file__,
                "--worker",
                mode,
                str(root),
                str(args.rows),
                str(args.searches),
            ],
            env={**os.environ, "ANTFLY_LIBRARY": str(library.resolve())},
            text=True,
        )

    write_keyring(root / "keyring", "bench")
    run("seed", args.baseline)
    image = immutable_files(root / "db")
    libraries = {"baseline": args.baseline, "candidate": args.library}
    samples = {name: [] for name in libraries}
    for trial in range(args.trials + 1):
        for name in libraries if trial % 2 == 0 else reversed(libraries):
            sample = json.loads(run("query", libraries[name]))
            if trial:
                samples[name].append(sample)
    if immutable_files(root / "db") != image:
        raise ValueError("a read-only trial changed the enrolled files")
    return {
        "rows": args.rows,
        "searches": args.searches,
        "samples": samples,
        "median_ms": {
            name: {
                metric: statistics.median(s[metric] for s in values)
                for metric in values[0]
            }
            for name, values in samples.items()
        },
    }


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
    args = parser.parse_args()
    if args.trials < 1 or not 1 <= args.searches <= args.rows:
        parser.error(
            "trials must be positive and searches must be between one and the row count"
        )
    with tempfile.TemporaryDirectory(dir=args.work_dir) as directory:
        print(json.dumps(compare(Path(directory).resolve(), args), indent=2))


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--worker":
        worker(sys.argv[2], Path(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5]))
    else:
        main()
