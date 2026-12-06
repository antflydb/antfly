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

"""Compare plaintext and encrypted Lite exports and restores on one synthetic database."""

import argparse
import base64
import json
import os
import random
import secrets
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def measure(command):
    # wait4 gives this child's peak RSS, independent of earlier, larger jobs.
    start = time.monotonic()
    with subprocess.Popen(command, stdout=subprocess.DEVNULL) as process:
        _, status, usage = os.wait4(process.pid, 0)
        process.returncode = os.waitstatus_to_exitcode(status)
        if process.returncode:
            raise subprocess.CalledProcessError(process.returncode, command)
    return {
        "seconds": time.monotonic() - start,
        "peak_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
    }


def benchmark(args, root):
    lite = [str(args.binary.resolve()), "lite"]
    source = root / "source.aflite"
    key = root / "key.json"
    key.write_text(
        json.dumps(
            {"active": "bench", "keys": [{"id": "bench", "key": secrets.token_hex(32)}]}
        )
    )
    rng = random.Random(1977)
    probes = {0, args.rows // 2, args.rows - 1}
    expected = {}
    subprocess.run([*lite, "init", source], check=True, stdout=subprocess.DEVNULL)
    batch = root / "batch.json"
    for start in range(0, args.rows, 64):
        rows = {}
        for index in range(start, min(start + 64, args.rows)):
            value = base64.b64encode(rng.randbytes(args.value_bytes)).decode()
            rows[str(index)] = {"payload": value}
            if index in probes:
                expected[index] = value
        batch.write_text(json.dumps({"inserts": rows}))
        subprocess.run(
            [*lite, "batch", source, "--file", batch],
            check=True,
            stdout=subprocess.DEVNULL,
        )
    subprocess.run(
        [*lite, "run-until-idle", source], check=True, stdout=subprocess.DEVNULL
    )

    def lookup(database, index):
        return json.loads(
            subprocess.check_output(
                [*lite, "lookup", database, "--key", str(index), "--readonly"]
            )
        )

    def verify(database):
        for index, payload in expected.items():
            doc = lookup(database, index)
            if (
                doc.get("found") is not True
                or doc.get("_id") != str(index)
                or doc.get("_source", {}).get("payload") != payload
            ):
                raise ValueError(f"document {index} differs from the generated fixture")

    verify(source)
    samples = []
    for trial in range(args.repeats):
        # Alternate order so that the same mode does not always warm the source.
        modes = ("afb", "afe") if trial % 2 == 0 else ("afe", "afb")
        for mode in modes:
            with tempfile.TemporaryDirectory(dir=root) as folder:
                destination = Path(folder)
                archive = destination / f"backup.{mode}"
                restored = destination / "restored.aflite"
                credentials = ["--keyring", str(key)] if mode == "afe" else []
                export = measure(
                    [*lite, "backup", source, "--out", archive, *credentials]
                )
                archive_bytes = sum(
                    p.stat().st_size
                    for p in destination.glob("backup.*")
                    if p.is_file()
                )
                restore = measure(
                    [
                        *lite,
                        "restore",
                        archive,
                        "--out",
                        restored,
                        "--staging-dir",
                        destination,
                        *credentials,
                    ]
                )
                verify(restored)
                samples.append(
                    {
                        "trial": trial + 1,
                        "format": mode,
                        "archive_bytes": archive_bytes,
                        "export": export,
                        "restore": restore,
                    }
                )
    ratios = {}
    for operation in ("export", "restore"):
        times = {
            mode: statistics.median(
                row[operation]["seconds"] for row in samples if row["format"] == mode
            )
            for mode in ("afb", "afe")
        }
        ratios[operation] = times["afe"] / times["afb"]
    return {
        "rows": args.rows,
        "raw_value_bytes_per_row": args.value_bytes,
        "samples": samples,
        "median_encrypted_to_plain_time": ratios,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument(
        "--work-dir",
        required=True,
        type=Path,
        help="Parent for a private temporary fixture on the target volume",
    )
    parser.add_argument("--rows", type=int, default=512)
    parser.add_argument("--value-bytes", type=int, default=1024)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if min(args.rows, args.value_bytes, args.repeats) < 1:
        parser.error("rows, value bytes and repeats must be positive")
    with tempfile.TemporaryDirectory(dir=args.work_dir) as directory:
        print(json.dumps(benchmark(args, Path(directory).resolve()), indent=2))


if __name__ == "__main__":
    main()
