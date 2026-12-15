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

"""Model a compact four-bit serving layout. No document values enter reports."""

import argparse
import json
import random
from collections import deque
from pathlib import Path

PAGE = 4096
SPAN = 1024 * 1024
CODE = 96 + 16 + 384 + 8
GROUPS = (8, 16, 32, 64, 128)


def fixture(clustered, seed=42, leaves=128, rows=192):
    rng = random.Random(seed)
    partitions = []
    spans = []
    for _ in range(leaves):
        spans.append([len(partitions), rows])
        tenants = [i % 8 for i in range(rows)]
        if clustered:
            tenants.sort()
        else:
            rng.shuffle(tenants)
        partitions.extend(tenants)
    return dict(
        rows=len(partitions),
        partitions=partitions,
        queries=[
            dict(
                spans=spans,
                eligible=[
                    i
                    for i, tenant in enumerate(partitions)
                    if tenant == q % 2 and rng.random() < 0.8
                ],
            )
            for q in range(8)
        ],
    )


def footprint(pages):
    runs = []
    for p in sorted(pages):
        if not runs or runs[-1][1] != p:
            runs.append([p, p + 1])
        else:
            runs[-1][1] += 1
    return (
        len(pages),
        len(runs),
        sum((end - start + SPAN // PAGE - 1) // (SPAN // PAGE) for start, end in runs),
    )


def adaptive(pages, seek_pages=64, cap=SPAN // PAGE, intervals=None):
    """Minimize reads * seek_pages + pages transferred in linear time after sorting.

    A request can bridge gaps, but cannot exceed cap. For a run from i to j,
    the cost is dp[i-1] - page[i] + seek_pages + page[j] + 1. Keep a
    sliding minimum of the first two terms, breaking ties by fewer reads.
    """
    if cap <= 0 or seek_pages < 0:
        raise ValueError("invalid transfer costs")
    queue = deque()
    cost = reads = 0
    ordered = sorted(pages)
    origins = []
    for i, page in enumerate(ordered):
        while queue and page - queue[0][2] >= cap:
            queue.popleft()
        key = (cost - page, reads, page, i)
        while queue and key[:2] <= queue[-1][:2]:
            queue.pop()
        queue.append(key)
        base, count, _, origin = queue[0]
        origins.append(origin)
        cost = base + seek_pages + page + 1
        reads = count + 1
    if intervals is not None:
        end = len(ordered)
        while end:
            first = origins[end - 1]
            intervals.append([ordered[first], ordered[end - 1] + 1])
            end = first
        intervals.reverse()
    return reads, cost - reads * seek_pages


def layout(data, width, group, partition=None):
    """Reorder only inside a leaf, with a single fixed order for all callers."""
    if width not in (1, 8) or group not in GROUPS or len(data["queries"]) != 8:
        raise ValueError("invalid workload")
    if partition is not None and len(partition) != data["rows"]:
        raise ValueError("missing partition membership")
    spans = {}
    union = set()
    visits = 0
    for q in data["queries"][:width]:
        selected = set()
        for first, n in q["spans"]:
            if first in selected:
                raise ValueError("duplicate or overlapping selection")
            if (
                first < 0
                or n <= 0
                or first + n > data["rows"]
                or spans.setdefault(first, n) != n
            ):
                raise ValueError("invalid leaf")
            selected.update(range(first, first + n))
        eligible = set(q["eligible"])
        if len(eligible) != len(q["eligible"]) or not eligible <= selected:
            raise ValueError("eligibility outside selected leaves")
        visits += len(eligible)
        union.update(eligible)
    previous = groups = empty = empty_leaves = 0
    all_pages, used = set(), set()
    for first, n in sorted(spans.items()):
        if first < previous:
            raise ValueError("overlapping leaves")
        previous = first + n
        order = list(range(first, first + n))
        if partition is not None:
            order.sort(key=partition.__getitem__)
        empty_leaves += union.isdisjoint(order)
        for offset in range(0, n, group):
            members = order[offset : offset + group]
            start = (first + offset) * CODE
            pages = range(
                start // PAGE, (start + len(members) * CODE + PAGE - 1) // PAGE
            )
            all_pages.update(pages)
            groups += 1
            if union.isdisjoint(members):
                empty += 1
            else:
                used.update(pages)
    # One u32 per member, one u64 base and u32 count per leaf, one
    # CRC32 per payload group and per membership page. Metadata is
    # read contiguously in this model, separately from the code plane.
    membership = sum(spans.values()) * 4 + len(spans) * 12
    checksum = 4 * (groups + (membership + PAGE - 1) // PAGE)
    metadata = (membership + checksum + PAGE - 1) // PAGE
    total, runs, reads = footprint(all_pages)
    kept, kept_runs, kept_reads = footprint(used)
    # The adaptive layout has to pay for membership even if it ultimately
    # reads all the codes. Also compare an ordinary scan with no directory.
    broad_reads, broad_pages = adaptive(all_pages)
    adaptive_reads, adaptive_pages = adaptive(used)
    adaptive_reads += (metadata * PAGE + SPAN - 1) // SPAN
    adaptive_pages += metadata
    return dict(
        broad_reads=broad_reads,
        broad_bytes=broad_pages * PAGE,
        adaptive_reads=adaptive_reads,
        adaptive_bytes=adaptive_pages * PAGE,
        adaptive_better=adaptive_reads * 64 + adaptive_pages
        < broad_reads * 64 + broad_pages,
        width=width,
        group=group,
        leaves=len(spans),
        empty_leaves=empty_leaves,
        eligible_visits=visits,
        eligible_rows=len(union),
        groups=groups,
        empty_groups=empty,
        membership_bytes=membership,
        checksum_bytes=checksum,
        pages=total,
        pages_avoided=total - kept,
        ranges=runs,
        ranges_after=kept_runs,
        ranges_avoided=runs - kept_runs,
        reads=reads,
        payload_reads_after=kept_reads,
        extra_fragment_reads=kept_reads - reads,
        cold_reads_after=kept_reads + (metadata * PAGE + SPAN - 1) // SPAN,
        cold_bytes_after=(kept + metadata) * PAGE,
    )


def replay(data, group, policy, arrivals, sparse=False, decisions=None):
    """Produce private per-query device controls. Never plan using future arrivals."""
    layout(data, 8, group)
    if (
        len(arrivals) != 8
        or arrivals[0] != 0
        or sorted(arrivals) != arrivals
        or arrivals[-1] > 60_000_000_000
    ):
        raise ValueError("invalid arrival schedule")
    if policy not in ("broad", "group", "gather", "auto"):
        raise ValueError("invalid route")
    queries = []
    for query, arrival in zip(data["queries"], arrivals):
        selected = query["eligible"][:1] if sparse else query["eligible"]
        eligible = set(selected)

        def candidate(route):
            pages = set()
            groups = members = 0
            step = 1 if route == "gather" else group
            for start, n in query["spans"]:
                members += n
                groups += (n + group - 1) // group
                if route == "broad":
                    pages.update(
                        range(
                            start * CODE // PAGE,
                            ((start + n) * CODE + PAGE - 1) // PAGE,
                        )
                    )
                elif route == "group":
                    for first in range(start, start + n, step):
                        end = min(first + step, start + n)
                        if not eligible.isdisjoint(range(first, end)):
                            pages.update(
                                range(
                                    first * CODE // PAGE,
                                    (end * CODE + PAGE - 1) // PAGE,
                                )
                            )
            if route == "gather":
                for row in eligible:
                    pages.update(
                        range(row * CODE // PAGE, ((row + 1) * CODE + PAGE - 1) // PAGE)
                    )
            intervals = []
            reads, transferred = adaptive(pages, intervals=intervals)
            if route != "broad":
                membership = members * 4 + 12 * len(query["spans"])
                # Group CRCs or one CRC per payload page for gathering.
                checksums = (
                    groups if route == "group" else (members * CODE + PAGE - 1) // PAGE
                )
                metadata = membership + 4 * (
                    (membership + PAGE - 1) // PAGE + checksums
                )
                reads += (metadata + SPAN - 1) // SPAN
                transferred += (metadata + PAGE - 1) // PAGE
            return (reads * 64 + transferred, reads), route, intervals

        routes = ("broad", "group", "gather") if policy == "auto" else (policy,)
        _, choice, intervals = min(
            (candidate(route) for route in routes), key=lambda trial: trial[0]
        )
        if decisions is not None:
            decisions.append(choice)
        queries.append(
            dict(
                spans=query["spans"],
                eligible=selected,
                selected=[],
                intervals=intervals,
                arrival_ns=arrival,
            )
        )
    return dict(rows=data["rows"], queries=queries)


def report(data):
    orders = {"original": None}
    if "partitions" in data:
        orders["partition"] = data["partitions"]
    return {
        name: [layout(data, w, g, p) for w in (1, 8) for g in GROUPS]
        for name, p in orders.items()
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path)
    parser.add_argument("--device", choices=("broad", "group", "gather", "auto"))
    parser.add_argument("--group", type=int, choices=GROUPS, default=8)
    parser.add_argument(
        "--schedule", type=Path, help="private JSON array of eight nanosecond offsets"
    )
    parser.add_argument("--sparse", action="store_true")
    args = parser.parse_args()
    if args.device:
        if not args.plan or not args.schedule:
            parser.error("device plan requires a capture and schedule")
        print(
            json.dumps(
                replay(
                    json.loads(args.plan.read_bytes()),
                    args.group,
                    args.device,
                    json.loads(args.schedule.read_bytes()),
                    args.sparse,
                )
            )
        )
    elif args.plan:
        print(json.dumps(report(json.loads(args.plan.read_bytes()))))
    else:
        print(
            json.dumps(
                {
                    name: report(fixture(cluster))
                    for name, cluster in (("uniform", False), ("clustered", True))
                }
            )
        )
