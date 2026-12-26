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

"""Compare two CLI builds inspecting the same retained portable archive."""

import argparse
import hashlib
import json
import statistics
import tempfile
from pathlib import Path

from lite_backup_encryption import measure


def archive_sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def compare(args, directory):
    # Use an ordinary file to prove the current reader needs no scratch directory.
    sentinel = directory / "reserved"
    sentinel.write_bytes(b"reserved")
    scratch = directory / "baseline"
    scratch.mkdir()
    commands = {
        "baseline": (
            args.baseline.resolve(),
            sentinel if args.baseline_no_scratch else scratch,
        ),
        "direct": (args.binary.resolve(), sentinel),
    }
    ciphertext_digest = archive_sha256(args.archive)
    samples = {mode: [] for mode in commands}
    reference = None
    for trial in range(args.repeats + 1):
        order = commands if trial % 2 == 0 else reversed(commands)
        for mode in order:
            binary, staging = commands[mode]
            with tempfile.TemporaryFile(dir=directory) as report:
                cost = measure(
                    [
                        binary,
                        "--no-agent",
                        "backup",
                        "inspect",
                        "--input",
                        args.archive,
                        "--keyring",
                        args.keyring,
                        "--staging-dir",
                        staging,
                    ],
                    stdout=report,
                )
                report.seek(0)
                result = json.load(report)
            completeness = result["completeness"]
            if not (completeness["scan_complete"] and completeness["counts_complete"]):
                raise ValueError(f"{mode} returned an incomplete inventory")
            if reference is None:
                reference = result
            if result != reference:
                raise ValueError(f"{mode} returned a different inspection report")
            if sentinel.read_bytes() != b"reserved" or any(scratch.iterdir()):
                raise ValueError(
                    f"{mode} left scratch files or changed the staging sentinel"
                )
            if trial:
                samples[mode].append(cost)
    if archive_sha256(args.archive) != ciphertext_digest:
        raise ValueError("inspection changed the retained archive")
    return {
        "archive_bytes": args.archive.stat().st_size,
        "archive_sha256": ciphertext_digest,
        "inventory": reference["inventory"],
        "samples": samples,
        "median_seconds": {
            mode: statistics.median(cost["seconds"] for cost in costs)
            for mode, costs in samples.items()
        },
        "median_cpu_seconds": {
            mode: statistics.median(cost["cpu_seconds"] for cost in costs)
            for mode, costs in samples.items()
        },
        "highest_rss_bytes": {
            mode: max(cost["peak_rss_bytes"] for cost in costs)
            for mode, costs in samples.items()
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--baseline", required=True, type=Path, help="Earlier Antfly CLI"
    )
    parser.add_argument(
        "--binary", required=True, type=Path, help="CLI with direct inspection"
    )
    parser.add_argument(
        "--baseline-no-scratch",
        action="store_true",
        help="Require both CLI builds to inspect with scratch unavailable",
    )
    parser.add_argument(
        "--archive", required=True, type=Path, help="Retained portable AFE archive"
    )
    parser.add_argument("--keyring", required=True, type=Path)
    parser.add_argument(
        "--work-dir",
        required=True,
        type=Path,
        help="Encrypted volume for baseline scratch",
    )
    parser.add_argument(
        "--repeats",
        type=int,
        default=5,
        help="Measured inspections per CLI after one warmup",
    )
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be positive")
    with tempfile.TemporaryDirectory(dir=args.work_dir.resolve()) as temp:
        print(json.dumps(compare(args, Path(temp)), indent=2))


if __name__ == "__main__":
    main()
