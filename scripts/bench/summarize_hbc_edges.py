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

import hashlib
from pathlib import Path
import re
from statistics import median
import sys

ORDER = (0, 1, 1, 0, 1, 0, 0, 1)


def parse(path, flag):
    lines = path.read_text().splitlines()

    def match(pattern):
        matches = [m for line in lines if (m := re.match(pattern, line))]
        if len(matches) != 1:
            raise ValueError(f"{path}: expected one match for {pattern}")
        return matches[0]

    def field(prefix, key):
        line = match(prefix)[0]
        return int(
            dict(item.split("=", 1) for item in line.split() if "=" in item)[key]
        )

    match(r"^quick_reopen_and_search_us=\d+ ordered_hash=e7906771abc533b0$")
    match(r"^oom_kill 0$")
    cpu = match(r"^quota=(\d+) period=(\d+)$")
    if int(cpu[1]) != 4 * int(cpu[2]):
        raise ValueError(f"{path}: expected four CPUs")
    match(r"^\d+:\d+ .*riops=300 ")
    limit = int(match(rf"^memory_limit=(\d+) edges={flag}$")[1])
    for phase in ("before", "fragmented", "published"):
        match(rf"^quick phase={phase} queries=2048 ")
    match(r"^quick phase=write_batch queries=192 ")
    segments = [s for s in lines if s.startswith("quick_build ")]
    if len(segments) != 2:
        raise ValueError(f"{path}: expected a full and a delta checkpoint")
    size = int(re.search(r" bytes=(\d+)", segments[-1])[1])
    if size <= 8 * 1024 * 1024:
        raise ValueError(f"{path}: segment under small-output threshold")
    hints = int(
        match(
            r"^info: dense posting checkpoint published .*kind=delta .* edge_hint_bytes=(\d+) "
        )[1]
    )
    if bool(hints) != bool(flag):
        raise ValueError(f"{path}: expected retention policy was not exercised")
    metrics = {
        "rows/s": field(r"^quick_ingest .*", "rows_s"),
        "write p99 us": field(r"^quick phase=write_batch .*", "p99_us"),
        "write p95 us": field(r"^quick phase=write_batch .*", "p95_us"),
        "checkpoint ms": field(r"^quick_io stage=checkpoint .*", "elapsed_ns") / 1e6,
        "checkpoint reads": field(r"^quick_io stage=checkpoint .*", "reads"),
        "checkpoint MiB read": field(r"^quick_io stage=checkpoint .*", "read_bytes")
        / 2**20,
        "checkpoint MiB written": field(
            r"^quick_io stage=checkpoint .*", "written_bytes"
        )
        / 2**20,
        "published first ms": field(r"^quick_io stage=published_first .*", "elapsed_ns")
        / 1e6,
        "published repeat ms": field(
            r"^quick_io stage=published_repeat .*", "elapsed_ns"
        )
        / 1e6,
        "reopen ms": int(match(r"^quick_reopen_and_search_us=(\d+) ")[1]) / 1000,
        "peak MiB": int(match(r"^peak_bytes=(\d+)$")[1]) / 2**20,
        "limit events": int(match(r"^max (\d+)$")[1]),
        "pages reclaimed": int(match(r"^pgsteal (\d+)$")[1]),
    }
    for phase in ("ingest", "fragmented", "consolidating", "published"):
        metrics[phase + " p95 us"] = field(rf"^quick phase={phase} .*", "p95_us")
    return limit, size, metrics


def summarize(folder):
    checksums = {}
    for line in (folder / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split(None, 1)
        checksums[name] = digest
    for i, flag in enumerate(ORDER, 1):
        path = folder / f"{i}-{flag}.log"
        if hashlib.sha256(path.read_bytes()).hexdigest() != checksums.get(path.name):
            raise ValueError(f"{path}: missing or invalid checksum")
    series = [
        parse(folder / f"{i}-{flag}.log", flag) for i, flag in enumerate(ORDER, 1)
    ]
    if len({(limit, size) for limit, size, _ in series}) != 1:
        raise ValueError("Mixed limits or unequal segment sizes")
    print(folder, "limit bytes", series[0][0], "segment bytes", series[0][1])
    print("metric                     off         on     change")
    for key in series[0][2]:
        off, on = (
            median(row[key] for (_, _, row), arm in zip(series, ORDER) if arm == flag)
            for flag in (0, 1)
        )
        delta = f"{(on / off - 1):+.1%}" if off else "n/a"
        print(f"{key:24} {off:9.2f} {on:9.2f} {delta:>9}")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("usage: summarize_hbc_edges.py SERIES_DIR ...")
    for arg in sys.argv[1:]:
        summarize(Path(arg))
