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

"""Extract the eight captured native posting visit orders for the local Zig fixture."""

import argparse
import json
import re
from pathlib import Path


def parse_plan(lines):
    orders = [[] for _ in range(8)]
    posting_by_slot = {}
    slot_by_posting = {}
    singleton_by_posting = {}
    cold_profiles = {}
    correct = {False: set(), True: set()}
    passed = 0
    for line in lines:
        if line.startswith("passage_leaf "):
            match = re.fullmatch(
                r"passage_leaf ordinal=(\d+) slot=(\d+) posting=(\d+) directory_rows=(\d+)",
                line.strip(),
            )
            if not match:
                raise ValueError("malformed posting capture")
            ordinal, slot, posting, rows = map(int, match.groups())
            if ordinal >= 8 or slot >= rows or rows not in (1, 2624):
                raise ValueError("captured directory differs from fixture")
            if rows == 1:
                if posting in slot_by_posting:
                    raise ValueError("conflicting base and singleton versions")
                slot = 2624 + singleton_by_posting.setdefault(
                    posting, len(singleton_by_posting)
                )
                if slot >= 5248:
                    raise ValueError("too many singleton postings")
            elif (
                posting in singleton_by_posting
                or posting_by_slot.setdefault(slot, posting) != posting
                or slot_by_posting.setdefault(posting, slot) != slot
            ):
                raise ValueError("ambiguous posting directory")
            orders[ordinal].append(slot)
        elif line.startswith("passage_frozen_phases ") and "warm=false " in line:
            prefix, profile = line.split(" profile=", 1)
            ordinal = int(dict(x.split("=") for x in prefix.split()[1:])["ordinal"])
            if ordinal in cold_profiles:
                raise ValueError("duplicate cold profile")
            cold_profiles[ordinal] = json.loads(profile)["hbc_native_leaf_scan_hits"]
        elif line.startswith("passage_frozen_query "):
            fields = dict(x.split("=", 1) for x in line.split()[1:])
            if fields["outcome"] != "ok" or fields["warm"] not in ("true", "false"):
                raise ValueError("frozen query failed")
            seen = correct[fields["warm"] == "true"]
            ordinal = int(fields["ordinal"])
            if ordinal in seen:
                raise ValueError("duplicate query")
            seen.add(ordinal)
        passed += int(line.strip() == "1 passed; 0 skipped; 0 failed; 0 leaked.")
    expected = set(range(8))
    if (
        passed != 1
        or any(ids != expected for ids in correct.values())
        or cold_profiles.keys() != expected
    ):
        raise ValueError("incomplete frozen wave")
    for ordinal, slots in enumerate(orders):
        if (
            len(slots) != cold_profiles[ordinal]
            or len(set(slots)) != 1212
            or len(slots) != 1212
        ):
            raise ValueError("incomplete or repeated posting traversal")
    return orders


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    with args.capture.open() as source:
        plan = parse_plan(source)
    with args.output.open("x") as target:
        json.dump(plan, target, separators=(",", ":"))
