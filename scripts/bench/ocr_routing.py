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

"""Compare paired OCR runs. Page rows are JSONL, ordered by unique page ID."""

import argparse
import collections
import json
import math
import re
from itertools import zip_longest


def tokens(s):
    return collections.Counter(re.findall(r"\w+", s.casefold()))


def summarize(baseline, candidate):
    results = {}
    previous = ""
    for left, right in zip_longest(baseline, candidate):
        if left is None or right is None:
            raise ValueError("unpaired page")
        old, new = json.loads(left), json.loads(right)
        if old["id"] != new["id"] or old["id"] <= previous:
            raise ValueError("expected paired, sorted, unique page IDs")
        previous = old["id"]
        if old["sha256"] != new["sha256"] or not re.fullmatch(
            "[0-9a-f]{64}", old["sha256"]
        ):
            raise ValueError("source mismatch")
        truth = tokens(old["reference"])
        for key, row in (("baseline", old), ("candidate", new)):
            stats = results.setdefault(key, collections.Counter())
            stats["pages"] += 1
            stats["missed_words"] += sum((truth - tokens(row["text"])).values())
            stats["reference_words"] += sum(truth.values())
            stats["failed"] += int(row["failed"])
            stats["calls"] += row["calls"]
            for name in ("gpu_ms", "pixels"):
                value = row[name]
                if not math.isfinite(value) or value < 0:
                    raise ValueError(name)
                stats[name] += value
        results["candidate"]["newly_missed_words"] += sum(
            ((truth & tokens(old["text"])) - tokens(new["text"])).values()
        )
        results["candidate"]["new_failures"] += int(new["failed"] and not old["failed"])
    if not results:
        raise ValueError("empty run")
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "candidate"):
        parser.add_argument(name, type=argparse.FileType("r"))
        parser.add_argument("--" + name + "-seconds", type=float, required=True)
    args = parser.parse_args()
    results = summarize(args.baseline, args.candidate)
    for name, stats in results.items():
        seconds = getattr(args, name + "_seconds")
        if seconds <= 0 or not math.isfinite(seconds):
            parser.error("expected positive elapsed wall time")
        stats["pages_per_minute"] = stats["pages"] * 60 / seconds
    print(json.dumps(results, indent=2))
    if (
        results["candidate"]["new_failures"]
        or results["candidate"]["newly_missed_words"]
    ):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
