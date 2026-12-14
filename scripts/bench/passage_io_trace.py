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
from pathlib import Path


def reconcile(log, receipt):
    # A single process can run both a warm and a cold wave. Only the latter
    # belongs here. Never combine two different layers into one I/O total.
    [counters] = re.findall(
        r"^passage_page_io reads=(\d+) bytes=(\d+) warm=false$", log, re.M
    )
    [clock] = re.findall(
        r"^passage_io_interval counter_start_ns=(\d+) release_ns=(\d+) "
        r"last_response_ns=(\d+) counter_end_ns=(\d+) warm=false$",
        log,
        re.M,
    )
    before, release, response, after = map(int, clock)
    if not 0 < before <= release < response <= after:
        raise ValueError("invalid wave clock")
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
    args = parser.parse_args()
    report = reconcile(args.log.read_text(), json.loads(args.counter.read_text()))
    print(json.dumps(report, indent=2))
    if not report["reconciled"]:
        raise SystemExit("unreconciled counters, report each layer separately")
