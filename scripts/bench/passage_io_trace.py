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

"""Reconcile a frozen DB wave with Linux block-layer file extent receipts."""

import argparse
import json
import re
from bisect import bisect_left, bisect_right
from pathlib import Path


def cold_clock(log):
    # A single process can run both a warm and a cold wave. Only the latter
    # belongs here. Never combine two different layers into one I/O total.
    [clock] = re.findall(
        r"^passage_io_interval counter_start_ns=(\d+) release_ns=(\d+) "
        r"last_response_ns=(\d+) counter_end_ns=(\d+) warm=false$",
        log,
        re.M,
    )
    before, release, response, after = map(int, clock)
    if not 0 < before <= release < response <= after:
        raise ValueError("invalid wave clock")
    return before, release, response, after


def device_windows(log, samples):
    """Bracket cold dispatch with guest CLOCK_MONOTONIC + sysfs disk stats."""
    _, release, response, _ = cold_clock(log)
    rows = [tuple(map(int, line.split())) for line in samples.splitlines()]
    # Linux exports eleven original counters plus optional discard and flush
    # counters. Field 9 (in-flight requests) is a gauge, not a counter.
    if not rows or len(rows[0]) not in (12, 16, 18):
        raise ValueError("missing disk statistics")
    if any(len(row) != len(rows[0]) or min(row) < 0 for row in rows):
        raise ValueError("malformed disk statistics")
    times = [row[0] for row in rows]
    if any(b <= a for a, b in zip(times, times[1:])):
        raise ValueError("nonmonotonic sample clock")
    if times[0] > release or times[-1] < response:
        raise ValueError("samples do not bracket cold dispatch")
    start = bisect_right(times, release) - 1
    end = bisect_left(times, response)
    for i in range(start, end):
        if times[i + 1] - times[i] > 150_000_000:
            raise ValueError("disk sampling gap")
        if any(rows[i + 1][j] < rows[i][j] for j in (1, 3, 4, 5, 7, 8, 10, 11)):
            raise ValueError("device counter reset")

    def window(a, b):
        d = [y - x for x, y in zip(rows[a], rows[b])]
        return dict(
            elapsed_ns=d[0],
            reads=d[1],
            read_bytes=d[3] * 512,
            read_ms=d[4],
            writes=d[5],
            write_bytes=d[7] * 512,
            write_ms=d[8],
            busy_ms=d[10],
            weighted_ms=d[11],
        )

    # Use disjoint bins. Expose actual durations including boundary slack.
    edges = [start]
    for t in range(release + 1_000_000_000, response, 1_000_000_000):
        i = bisect_left(times, t)
        if i < end:
            edges.append(i)
    edges.append(end)
    return dict(
        lead_ns=release - times[start],
        lag_ns=times[end] - response,
        whole_device=window(start, end),
        bins=[window(a, b) for a, b in zip(edges, edges[1:])],
    )


def reconcile(log, receipt):
    before, _, _, after = cold_clock(log)
    [counters] = re.findall(
        r"^passage_page_io reads=(\d+) bytes=(\d+) warm=false$", log, re.M
    )
    reads, size = map(int, counters)
    if min(reads, size) <= 0 or (reads, size, before, after) != tuple(
        receipt[key] for key in ("serving_reads", "serving_bytes", "begin_ns", "end_ns")
    ):
        raise ValueError("trace and cgroup cover different waves")
    if receipt["errors"] or receipt["extents"] <= 0:
        raise ValueError("incomplete file extent inventory")
    if log.count("1 passed; 0 skipped; 0 failed; 0 leaked.") != 1:
        raise ValueError("missing successful DB test")
    result = dict(cgroup_reads=reads, cgroup_bytes=size, layers={})
    for layer in ("block_bio_queue", "block_rq_issue"):
        counts = receipt["events"][layer]
        sizes = receipt["bytes_by_file_class"][layer]
        if not counts or set(counts) != set(sizes):
            raise ValueError("incomplete attribution")
        rows = {}
        for category, count in counts.items():
            amount = sizes[category]
            if (
                type(count) is not int
                or type(amount) is not int
                or count <= 0
                or amount < 512 * count
                or amount % 512
            ):
                raise ValueError("invalid device event")
            rows[category] = dict(reads=count, bytes=amount)
        total = sum(counts.values())
        result["layers"][layer] = dict(
            classes=rows,
            reads=total,
            bytes=sum(sizes.values()),
            reads_minus_cgroup=total - reads,
            bytes_minus_cgroup=sum(sizes.values()) - size,
        )
    queued, issued = result["layers"].values()
    # Queue and issue counts can differ after merges or splits. An exact
    # accounting claim requires the queue counters and both byte totals.
    result["reconciled"] = (
        queued["reads"] == reads
        and queued["bytes"] == issued["bytes"] == size
        and all(
            "unmapped_or_cross_extent" not in v["classes"] for v in (queued, issued)
        )
    )
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    parser.add_argument("counter", type=Path)
    parser.add_argument(
        "--disk-stats",
        action="store_true",
        help="summarize whole-device samples instead of extent receipts",
    )
    args = parser.parse_args()
    if args.disk_stats:
        print(
            json.dumps(
                device_windows(args.log.read_text(), args.counter.read_text()), indent=2
            )
        )
        raise SystemExit(0)
    report = reconcile(args.log.read_text(), json.loads(args.counter.read_text()))
    print(json.dumps(report, indent=2))
    if not report["reconciled"]:
        raise SystemExit("unreconciled counters, report each layer separately")
