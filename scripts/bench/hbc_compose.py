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

"""Compare sealed-WAL composition against ordinary and planned cold base reads."""

import json
import sys
from pathlib import Path

from hbc_lifecycle import checkpoint_records, member_chain, require, suffix_costs


def validated(log, arm):
    result = member_chain(log)
    records = checkpoint_records(log)

    validate_patches(records, result, arm, False)
    result["segment_per_wal_byte"] = result["segment_bytes"] / sum(result["wal_by_cut"])
    result["checkpoint_read_bytes"] = sum(
        r["read_bytes"] for r in result["phases"].values()
    )
    result["checkpoint_write_bytes"] = sum(
        r["write_bytes"] for r in result["phases"].values()
    )
    return result


def validate_patches(records, result, arm, logical):
    def cuts(name):
        rows = [
            r
            for k, r in records
            if k == name and (name != "layout" or r["layout"] == "delta")
        ]
        require(
            [int(r["through"]) for r in rows] == result["boundaries"],
            "missing or repeated " + name,
        )
        return rows

    layouts = cuts("layout")
    result["fallback_lookups"] = sum(int(r["patch_attempts"]) for r in layouts)
    audits = cuts("patch_audit")
    verified = [int(r["verified"]) for r in audits]
    full = [int(r["full"]) for r in audits]
    for row, total in zip(layouts, full):
        require(
            total >= 0
            and total
            == sum(
                int(r["entries"])
                for k, r in records
                if k == "component"
                and r["layout"] == "delta"
                and r["through"] == row["through"]
                and r["kind"] in ("base", "quantized_checkpoint")
            ),
            "unverified full values",
        )
    result["verified_full"] = sum(full)
    require(
        min(verified) > 0 and verified == [int(r["patches"]) for r in layouts],
        "unverified published patch",
    )
    result["verified_patches"] = sum(verified)
    # A fast patch encoder may still rewrite most of the serving index.
    # Account for the independently searchable directories separately.
    scan_bytes = 0
    for row in layouts:
        components = [
            r
            for k, r in records
            if k == "component"
            and r["layout"] == "delta"
            and r["through"] == row["through"]
        ]
        require(
            len({r["kind"] for r in components}) == len(components)
            and all(int(r["bytes"]) >= 0 for r in components)
            and sum(int(r["bytes"]) for r in components) == int(row["written"]),
            "incomplete delta components",
        )
        scan_bytes += sum(
            int(r["bytes"]) for r in components if r["kind"] == "quantized_directory"
        )
    require((scan_bytes > 0) != logical, "unmatched scan directories")
    result["scan_directory_bytes"] = scan_bytes
    advice = cuts("delta_advice")
    calls = [int(r["page_plan_calls"]) for r in advice]
    sizes = [int(r["page_plan_bytes"]) for r in advice]
    require(
        all(0 <= n <= size and bool(n) == bool(size) for n, size in zip(calls, sizes))
        and bool(sum(calls)) == (arm == "plan"),
        "wrong checkpoint planner",
    )
    result["planned_bytes"] = sum(sizes)
    require(
        any(k == "composed" for k, _ in records) == (arm in ("compose", "direct")),
        "wrong WAL composition mode",
    )
    if arm in ("compose", "direct"):
        rows = cuts("composed")
        require(
            [int(r["wal"]) for r in rows] == result["wal_by_cut"][: len(rows)],
            "wrong sealed WAL cut",
        )
        result["direct"] = sum(int(row["direct"]) for row in rows)
        require((result["direct"] > 0) == (arm == "direct"), "wrong full-value mode")
        for row, count, limit in zip(rows, verified, full):
            require(0 <= int(row["direct"]) <= limit, "wrong direct count")
            a, b = int(row["nodes"]), int(row["quantized"])
            require(min(a, b) >= 0 and 0 < a + b <= count, "impossible composed count")
        for kind in ("nodes", "quantized"):
            result[kind] = sum(int(r[kind]) for r in rows)
        require(result["quantized"] > 0, "no quantized reuse")


def lifecycle_trial(log, arm):
    policy, mode = arm.split("-")
    require(
        policy in ("direct", "plan")
        and mode in ("logical", "scan", "capture", "resolve"),
        "wrong lifecycle arm",
    )
    logical = mode != "scan"
    result = suffix_costs(log, logical)
    fixture, order, cuts, *_ = result["identity"]
    require(
        fixture.get("dims") == "1536"
        and fixture.get("db_policy") == "true"
        and int(order["queries"]) == 8
        and list(map(int, cuts)) == [3904, 3968, 4032, 4096]
        and result["cold_restart"]
        and result["identity"][-1],
        "missing lifecycle proof",
    )
    records = checkpoint_records(log)
    layouts = [r for k, r in records if k == "layout" and r["layout"] == "delta"]
    result["boundaries"] = list(map(int, cuts[:3]))
    result["wal_by_cut"] = [int(r["wal"]) for r in layouts]
    (flatten,) = [r for k, r in records if k == "flatten"]
    require(
        min(result["wal_by_cut"]) > 0
        and int(flatten["wal"]) > 0
        and sum(result["wal_by_cut"]) + int(flatten["wal"]) == result["wal_bytes"],
        "unbalanced WAL coverage",
    )
    result["wal_by_cut"].append(int(flatten["wal"]))
    costs = [r for k, r in records if k == "scan_costs"]
    if mode in ("capture", "resolve") or costs:
        require(
            logical and [int(r["through"]) for r in costs] == result["boundaries"],
            "missing or repeated scan cost audit",
        )
        result["scan_costs"] = []
        for row in costs:
            captured, resolved, checked = (
                int(row[key]) for key in ("captured", "resolved", "checked")
            )
            require(
                checked > 0
                and min(captured, resolved) >= 0
                and captured + resolved == checked
                and (captured == 0 if mode == "resolve" else captured > 0),
                "wrong scan cost path",
            )
            result["scan_costs"].append([captured, resolved, checked])
    # The final flatten has no staged delta reader. Keep it out of this
    # breakdown and in the lifecycle total. Null counters are not zeros.
    readers = [r for k, r in records if k == "reader"]
    require(
        [int(r["through"]) for r in readers] == list(map(int, cuts)),
        "missing or repeated reader preparation",
    )
    stages = ("open_ns", "blocks_ns", "scan_ns", "debt_ns")
    result["staged_reader_ns"] = dict.fromkeys(stages, 0)
    for layout, reader in zip(layouts, readers[:-1], strict=True):
        for stage in stages:
            elapsed = int(reader[stage])
            require(0 <= elapsed <= int(layout["readers_ns"]), "invalid reader stage")
            result["staged_reader_ns"][stage] += elapsed
    validate_patches(records, result, policy, logical)
    totals = result["totals"]
    require(
        totals["warm_reads"] == 0 and totals["warm_read_bytes"] == 0,
        "cold warm repeats",
    )
    restart = result["cold_restart"]
    # Count the first search exactly once. It is already included in search_ns.
    result["checkpoint_restart_search"] = {
        key: totals["checkpoint_" + key] + restart[key] + totals["search_" + key]
        for key in ("reads", "read_bytes", "ns")
    }
    result["segment_per_wal_byte"] = totals["segment_bytes"] / result["wal_bytes"]
    return result


def lifecycle_comparison(folder):
    runs = {}
    paired = (folder / "1-direct-resolve.log").exists()
    arms = (
        ("direct-resolve", "direct-capture")
        if paired
        else ("plan-scan", "plan-logical", "direct-scan", "direct-logical")
    )
    for n in (1, 2):
        for arm in arms:
            name = f"{n}-{arm}"
            row = lifecycle_trial((folder / (name + ".log")).read_text(), arm)
            for key in ("identity", "wal_by_cut"):
                require(
                    row[key] == runs.get("1-" + arms[0], row)[key],
                    "unmatched " + name + " " + key,
                )
            if paired:
                ref = runs.get("1-direct-resolve", row)
                require(
                    [c[2] for c in row["scan_costs"]]
                    == [c[2] for c in ref["scan_costs"]]
                    and row["totals"]["segment_bytes"]
                    == ref["totals"]["segment_bytes"],
                    "unmatched scan workload",
                )
            runs[name] = row
    return {"diagnostic_only": True, "runs": runs}


def compare(folder):
    if any(
        (folder / name).exists()
        for name in ("1-direct-logical.log", "1-direct-resolve.log")
    ):
        return lifecycle_comparison(folder)
    trials = {}
    for arm in ("control", "plan", "compose", "direct"):
        if arm == "direct" and trials["1-control"]["fixture"]["dims"] == "384":
            continue
        for n in (1, 2):
            name = f"{n}-{arm}"
            row = validated((folder / (name + ".log")).read_text(), arm)
            require(
                row["fixture"].get("dims") in ("384", "1536")
                and row["fixture"].get("db_policy") == "true"
                and row["tight"] == "true"
                and row["boundaries"] == [3904, 3968, 4032, 4096],
                "unexpected fixture settings",
            )
            for key in (
                "fixture",
                "order",
                "boundaries",
                "wal_by_cut",
                "recall",
                "tight",
                "checked_by_cut",
            ):
                require(
                    row[key] == trials.get("1-control", row)[key],
                    "unmatched " + name + " " + key,
                )
            trials[name] = row
    return {"diagnostic_only": True, "runs": trials}


if __name__ == "__main__":
    print(json.dumps(compare(Path(sys.argv[1])), allow_nan=False, indent=2))
