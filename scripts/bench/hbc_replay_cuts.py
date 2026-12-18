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

"""Check sensitivity and order preservation in the HBC journal replay fixture."""

import argparse
import json
from pathlib import Path

from hbc_lifecycle import checkpoint_records, require


def check_schedule(log):
    records = checkpoint_records(log)

    def one(tag):
        rows = [r for k, r in records if k == tag]
        require(len(rows) == 1, "missing or duplicate " + tag)
        return rows[0]

    options = one("schedule_options")
    require(
        all(
            options[k] == "true"
            for k in (
                "streaming",
                "bulk",
                "coalesce",
                "deferred_splits",
                "deferred_codes",
            )
        ),
        "expected production replay options",
    )
    cuts = one("record_cuts")
    n = int(cuts["records"])
    require(
        n == int(cuts["separated"]) and 0 < int(cuts["joined"]) < n,
        "missing coalescing contrast",
    )
    runs = [r for k, r in records if k == "schedule"]
    arms = ("every", "final_only", "deltas", "alternate", "regroup", "records")
    require(
        [(r["schedule"], int(r["cut"])) for r in runs]
        == [(a, i) for a in arms for i in range(5)],
        "incomplete or repeated schedule",
    )
    rows = int(one("fixture")["rows"])
    base = int(runs[0]["through"])
    step, remainder = divmod(rows - base, 4)
    require(
        base > 0 and step > 0 and not remainder and (step + 127) // 128 == n,
        "unexpected journal coverage",
    )
    queries = int(runs[0]["queries"])
    require(queries > 0, "missing queries")
    changes = []
    for r in runs:
        cut = int(r["cut"])
        require(
            int(r["through"]) == base + step * cut and int(r["queries"]) == queries,
            "unmatched query or insert window",
        )
        changed = int(r["changed"])
        require(
            0 <= changed <= queries and r["placement"] in ("true", "false"),
            "invalid result",
        )
        if r["schedule"] == "regroup" and cut:
            changes.append(changed)
        else:
            require(
                changed == 0 and r["placement"] == "true",
                "placement or ranking changed",
            )
    require(any(changes), "negative control did not change rankings")
    require(
        "1 passed; 0 skipped; 0 failed; 0 leaked."
        in log.split("checkpoint_schedule schedule=records cut=4 ")[-1],
        "missing successful reopen",
    )
    return {
        "rows": rows,
        "queries": queries,
        "joined_changes": changes,
        "separated_changes": 0,
        "records_per_cut": n,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    print(json.dumps(check_schedule(parser.parse_args().log.read_text())))
