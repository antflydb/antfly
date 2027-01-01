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
import json
import statistics
import tempfile
from pathlib import Path

from lite_backup_encryption import archive_sha256, generation_guard, measure


def compare(args, directory):
    baseline = args.baseline.resolve(strict=True)
    candidate = args.binary.resolve(strict=True)
    archive = args.archive.resolve(strict=True)
    keyring = args.keyring.resolve(strict=True)
    check_inputs = generation_guard(
        (baseline, candidate, archive, keyring), "inspection binary or fixture"
    )

    def fingerprints():
        return {
            "baseline_binary_sha256": archive_sha256(baseline),
            "binary_sha256": archive_sha256(candidate),
        }

    pins = fingerprints()
    check_inputs()
    if pins["baseline_binary_sha256"] == pins["binary_sha256"]:
        raise ValueError("expected two distinct CLI builds")
    archive_bytes = archive.stat().st_size
    ciphertext_digest = archive_sha256(archive)
    check_inputs()

    # Use an ordinary file to prove the current reader needs no scratch directory.
    sentinel = directory / "reserved"
    sentinel.write_bytes(b"reserved")
    scratch = directory / "baseline"
    scratch.mkdir()
    commands = {
        "baseline": (baseline, sentinel if args.baseline_no_scratch else scratch),
        "direct": (candidate, sentinel),
    }
    samples = {mode: [] for mode in commands}
    reference = None
    for trial in range(args.repeats + 1):
        order = commands if trial % 2 == 0 else reversed(commands)
        for mode in order:
            binary, staging = commands[mode]
            with tempfile.TemporaryFile(dir=directory) as report:
                check_inputs()
                cost = measure(
                    [
                        binary,
                        "--no-agent",
                        "backup",
                        "inspect",
                        "--input",
                        archive,
                        "--keyring",
                        keyring,
                        "--staging-dir",
                        staging,
                    ],
                    stdout=report,
                )
                check_inputs()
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
    if archive_sha256(archive) != ciphertext_digest:
        raise ValueError("inspection changed the retained archive")
    if fingerprints() != pins:
        raise ValueError("inspection binary changed during comparison")
    check_inputs()
    return {
        **pins,
        "archive_bytes": archive_bytes,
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
