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

"""Measure physical eligibility after the DB has applied all predicates."""

import argparse
import json
from pathlib import Path

from passage_refinement_plan import plan, rankings


def extract(lines):
    base, totals = plan(lines)
    masks = [{} for _ in range(8)]
    ids = [[] for _ in range(8)]
    controls = {}
    extents = {}
    observed = set()
    leaf_slots = {}
    directories = {}
    for line in lines:
        tag = line.split(" ", 1)[0]
        if tag not in {
            "passage_filter_total",
            "passage_eligible",
            "passage_leaf",
            "passage_extent",
        }:
            continue
        f = dict(x.split("=", 1) for x in line.split()[1:])
        q = int(f["ordinal"])
        if not 0 <= q < 8:
            raise ValueError("unknown query")
        if tag == "passage_filter_total":
            if q in controls:
                raise ValueError("duplicate filter counters")
            controls[q] = tuple(
                int(f[k]) for k in ("eligible", "candidates", "rejected")
            )
        elif tag == "passage_extent":
            posting = int(f["posting"])
            extent = tuple(int(f[key]) for key in ("slot", "offset", "bytes"))
            if (
                (q, posting) in observed
                or min(extent) < 0
                or extent[2] == 0
                or extents.setdefault(posting, extent) != extent
            ):
                raise ValueError("invalid or inconsistent posting extent")
            observed.add((q, posting))
        elif tag == "passage_leaf":
            ids[q].append(int(f["posting"]))
            posting = int(f["posting"])
            leaf_slots[q, posting] = int(f["slot"])
            # Match the directory identity used by passage_refinement_plan.
            size = int(f["directory_rows"])
            directories[posting] = (size, posting if size == 1 else 0)
        else:
            key = (int(f["posting"]), int(f["start"]))
            if key in masks[q]:
                raise ValueError("duplicate mask")
            masks[q][key] = int(f["mask"], 16)
    if extents:
        if observed != {(q, p) for q, postings in enumerate(ids) for p in postings}:
            raise ValueError("partial extent capture")
        if any(extents[p][0] != slot for (_, p), slot in leaf_slots.items()):
            raise ValueError("slot does not match the pinned leaf")
        # Offsets restart in each directory, including single-entry overlays.
        # The plan already checked slot uniqueness within each directory.
        ends = {}
        for posting, (_, offset, length) in sorted(
            extents.items(), key=lambda x: x[1][0]
        ):
            directory = directories[posting]
            if offset < ends.get(directory, 0):
                raise ValueError("ambiguous directory")
            ends[directory] = offset + length
    for i, query in enumerate(base["queries"]):
        if len(ids[i]) != len(query["spans"]) or len(set(ids[i])) != len(ids[i]):
            raise ValueError("incomplete leaf capture")
        if extents:
            query["extents"] = [[p, *extents[p]] for p in ids[i]]
        eligible = []
        expected = 0
        for p, (start, n) in zip(ids[i], query["spans"]):
            expected += n
            for offset in range(0, n, 64):
                mask = masks[i].pop((p, offset), -1)
                if mask < 0 or mask >> min(n - offset, 64):
                    raise ValueError("missing mask or out-of-range row")
                while mask:
                    low = mask & -mask
                    eligible.append(start + offset + low.bit_length() - 1)
                    mask -= low
        if (
            masks[i]
            or i not in controls
            or not set(query["selected"]).issubset(eligible)
        ):
            raise ValueError("unreconciled row or filter")
        count, candidates, rejected = controls[i]
        if (
            candidates != expected
            or count != len(eligible)
            or count + rejected != candidates
        ):
            raise ValueError("filter counts disagree")
        query["eligible"] = eligible
    return base, totals


def expand_groups(data, size):
    """Charge every row in a nonempty subgroup, without crossing a leaf."""
    for query in data["queries"]:
        eligible = set(query["eligible"])
        charged = []
        for start, n in query["spans"]:
            for first in range(start, start + n, size):
                positions = range(first, min(first + size, start + n))
                if not eligible.isdisjoint(positions):
                    charged.extend(positions)
        query["eligible"] = charged


def groups(data, size, width=8):
    # Keys are scoped to a posting. Never pad the last group or merge neighbors.
    visits = kept = passing = charged = 0
    seen = {}
    touched = set()
    for query in data["queries"][:width]:
        rows = set(query["eligible"])
        for start, n in query["spans"]:
            for first in range(start, start + n, size):
                end = min(start + n, first + size)
                visits += 1
                passing += end - first
                seen[first] = end - first
                if not rows.isdisjoint(range(first, end)):
                    kept += 1
                    charged += end - first
                    touched.add(first)
    return {
        "subgroup": size,
        "visits": visits,
        "empty": visits - kept,
        "visited_rows": passing,
        "skipped_rows": passing - charged,
        "unique_groups": len(seen),
        "unique_empty": len(seen) - len(touched),
        "unique_rows": sum(seen.values()),
        "unique_skipped_rows": sum(n for k, n in seen.items() if k not in touched),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("reference", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--charge-subgroups", type=int, choices=(8, 16, 32, 64, 128))
    args = parser.parse_args()
    lines = args.capture.read_text().splitlines()
    if rankings(lines) != rankings(args.reference.read_text().splitlines()):
        raise ValueError("scoped result changed")
    data, _ = extract(lines)
    print(
        json.dumps(
            {
                "rows": data["rows"],
                "eligible_visits": sum(len(q["eligible"]) for q in data["queries"]),
                "unique_eligible": len(
                    {r for q in data["queries"] for r in q["eligible"]}
                ),
                "groups": [groups(data, k) for k in (8, 16, 32, 64, 128, 1000000)],
            }
        )
    )
    if args.charge_subgroups:
        expand_groups(data, args.charge_subgroups)
    with args.output.open("x") as f:
        json.dump(data, f, separators=(",", ":"))
