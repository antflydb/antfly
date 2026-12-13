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

"""Compare logical projection ranges visible to a single sorted probe batch."""

import argparse
from collections import Counter
import json
from pathlib import Path

PAGE = 4096
LIMIT = 1024 * 1024


def capture(lines):
    active = {}
    batches = {}
    events = []
    modes = Counter()
    lines = list(lines)
    intervals = [
        dict(x.split("=", 1) for x in line.split()[1:])
        for line in lines
        if line.startswith("passage_io_interval ") and "warm=false" in line
    ]
    if len(intervals) != 1:
        raise ValueError("expected one cold interval")
    release = int(intervals[0]["release_ns"])
    last = int(intervals[0]["last_response_ns"])
    for line in lines:
        if not line.startswith("PROJECTION_"):
            continue
        tag, *fields = line.split()
        f = dict(pair.split("=", 1) for pair in fields)
        batch, ns = int(f["id"]), int(f["ns"])
        if not release <= ns <= last:
            continue
        if tag == "PROJECTION_BEGIN":
            if batch in batches or int(f["keys"]) < 1:
                raise ValueError("invalid batch")
            active[batch] = ns
            batches[batch] = (ns, int(f["keys"]))
            continue
        if batch not in active or ns < active[batch]:
            raise ValueError("event outside batch")
        active[batch] = ns
        if tag == "PROJECTION_END":
            del active[batch]
            continue
        if tag != "PROJECTION_RANGE" or f["mode"] not in ("sync", "async"):
            raise ValueError("unknown event")
        offset, length = int(f["offset"]), int(f["len"])
        if offset < 0 or length <= 0:
            raise ValueError("invalid bounds")
        start = offset // PAGE * PAGE
        end = (offset + length + PAGE - 1) // PAGE * PAGE
        if end - start > LIMIT:
            raise ValueError("oversized range")
        modes[f["mode"]] += 1
        events.append((ns, batch, int(f["file"], 16), start, end))
    if active or not events:
        raise ValueError("incomplete cold capture")
    files = {}
    rows = []
    origin = min(ns for ns, _ in batches.values())
    for ns, batch, file_id, start, end in sorted(events):
        rows.append(
            [
                files.setdefault(file_id, len(files)),
                start,
                end - start,
                ns - origin,
                batch,
            ]
        )
    return batches, rows, modes


def grouping(rows, batches, gap, scope):
    # A batch can only group within one immutable file. Actual cache
    # misses are known after execution, so this is an optimistic estimate.
    groups = {}
    first = min(ns for ns, _ in batches.values())
    for file_id, offset, length, _, batch in rows:
        key = batch if scope == "batch" else 0
        if scope == "10ms":
            key = (batches[batch][0] - first) // 10_000_000
        groups.setdefault((file_id, key), []).append((offset, offset + length))
    calls = volume = 0
    for ranges in groups.values():
        start = end = None
        for lo, hi in sorted(ranges):
            if end is None or lo > end + gap or hi - start > LIMIT:
                calls += 1
                start = end = lo
            volume += max(0, hi - end)
            end = max(end, hi)
    return calls, volume


def batch_plan(batches, rows):
    """Optimistically expose all missed ranges at each batch's arrival."""
    first = min(ns for ns, _ in batches.values())
    return sorted(
        (
            [file_id, pos, size, batches[batch][0] - first, batch]
            for file_id, pos, size, _, batch in rows
        ),
        key=lambda r: (r[3], r[4]),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--plan", type=Path)
    parser.add_argument(
        "--batch-clock",
        action="store_true",
        help="write the optimistic batch arrival plan instead of submission times",
    )
    args = parser.parse_args()
    with args.capture.open() as source:
        batches, rows, modes = capture(source)
    print(
        "batches",
        len(batches),
        "keys",
        sum(n for _, n in batches.values()),
        "files",
        len(set(r[0] for r in rows)),
        "submissions",
        dict(modes),
    )
    for scope in ("batch", "10ms", "wave"):
        for gap in (0, 16, 64, 128):
            calls, volume = grouping(rows, batches, gap * 1024, scope)
            print(scope, "gap_KiB", gap, "ranges", calls, "bytes", volume)
    if args.plan:
        with args.plan.open("x") as out:
            json.dump(batch_plan(batches, rows) if args.batch_clock else rows, out)


if __name__ == "__main__":
    main()
