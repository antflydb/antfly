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

from hbc_lifecycle import checkpoint_records, member_chain, require


def validated(log, arm):
    result = member_chain(log)
    records = checkpoint_records(log)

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
    require(scan_bytes > 0, "missing scan directories")
    result["scan_directory_bytes"] = scan_bytes
    result["segment_per_wal_byte"] = result["segment_bytes"] / sum(result["wal_by_cut"])
    result["fallback_lookups"] = sum(int(r["patch_attempts"]) for r in layouts)
    result["checkpoint_read_bytes"] = sum(
        r["read_bytes"] for r in result["phases"].values()
    )
    result["checkpoint_write_bytes"] = sum(
        r["write_bytes"] for r in result["phases"].values()
    )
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
            [int(r["wal"]) for r in rows] == result["wal_by_cut"],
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
    return result


def compare(folder):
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
