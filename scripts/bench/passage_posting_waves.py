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

"""Validate paired posting-plane receipts and summarize device I/O as CSV."""

import argparse
import csv
import re
import sys
from pathlib import Path


def fields(line):
    return dict(part.split("=", 1) for part in line.split()[1:])


def counters(lines, device):
    for line in lines:
        if line.split()[:1] == [device]:
            values = fields(line)
            return int(values.get("rios", 0)), int(values.get("rbytes", 0))
    raise ValueError(f"missing cgroup device {device}")


def waves(path, device):
    text = path.read_text()
    starts = [m.start() for m in re.finditer(r"^projection_query", text, re.M)]
    if not starts:
        raise ValueError(f"{path}: missing worker results")
    chunks = re.split(r"(?<=\n)(?=projection_query)", text[starts[0] :])
    workers = []
    for chunk in chunks:
        lines = chunk.splitlines()
        workers.append(fields(lines[0]))
        if len(lines) == 1:
            continue
        wave = fields(lines[1])
        if not lines[1].startswith("projection_wave ") or lines[2] != "BEFORE":
            raise ValueError(f"{path}: invalid wave")
        split = lines.index("AFTER")
        before = counters(lines[3:split], device)
        after = counters(lines[split + 1 :], device)
        yield wave, workers, tuple(a - b for a, b in zip(after, before))
        workers = []
    if workers:
        raise ValueError(f"{path}: incomplete receipt")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--device", required=True, help="data device major:minor")
    parser.add_argument(
        "directories",
        nargs="+",
        type=Path,
        help="each contains shape-width-trial-arm.log receipts",
    )
    args = parser.parse_args()
    digests = {}
    writer = csv.writer(sys.stdout)
    writer.writerow(
        [
            "directory",
            "shape",
            "callers",
            "trial",
            "arm",
            "warm",
            "wave_ms",
            "slowest_ms",
            "reads",
            "bytes",
            "exact_scores",
            "peak_rss_kib",
        ]
    )
    for directory in args.directories:
        for shape in ("sparse", "broad"):
            for width in (1, 8):
                for trial, arm in enumerate(
                    ("exact", "bounded", "bounded", "exact"), 1
                ):
                    path = directory / f"{shape}-{width}-{trial}-{arm}.log"
                    receipts = list(waves(path, args.device))
                    if [w["warm"] for w, _, _ in receipts] != ["false", "true"]:
                        raise ValueError(
                            f"{path}: expected a cold wave and its warm repeat"
                        )
                    for wave, rows, io in receipts:
                        ordered = {r["ordinal"]: r["sha"] for r in rows}
                        key = (shape, width)
                        if (
                            len(ordered) != width
                            or len(rows) != width
                            or any(r["warm"] != wave["warm"] for r in rows)
                            or ordered != digests.setdefault(key, ordered)
                            or min(io) < 0
                        ):
                            raise ValueError(
                                f"{path}: inconsistent workers, ranking or I/O"
                            )
                        writer.writerow(
                            [
                                directory.name,
                                shape,
                                width,
                                trial,
                                arm,
                                wave["warm"],
                                int(wave["ns"]) / 1e6,
                                max(int(r["ns"]) for r in rows) / 1e6,
                                *io,
                                sum(int(r["exact"]) for r in rows),
                                wave["peak_rss_kib"],
                            ]
                        )


if __name__ == "__main__":
    main()
