#!/usr/bin/env python3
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

"""Estimate the cost and evidence at risk if footer-only context calls are removed.

Run on one sealed cohort per file. Each row projects a single fresh page's
recovery receipt and final flags. Optional candidate matches are computed
against independently observed literal labels on the same source generation.
"""

import argparse
import json
from collections import Counter
from pathlib import Path


def summarize(rows):
    totals = Counter(
        pages=0,
        recovery_calls=0,
        context_calls=0,
        candidates_matched=0,
        context_matches=0,
        labeled_pages=0,
        labeled_context_pages=0,
    )
    outcomes = Counter()
    for row in rows:
        calls = row["calls"]
        if type(calls) is not int or calls < 0:
            raise ValueError("invalid call count")
        reasons = row["reasons"] if "reasons" in row else row["flags"]
        if not isinstance(reasons, list):
            raise TypeError("expected a list of quality reasons")
        totals["pages"] += 1
        totals["recovery_calls"] += calls
        context = (
            reasons == ["footer_only"]
            and row["route"] == "quality_retry"
            and calls == 2
        )
        if context:
            totals["context_calls"] += 1
            outcomes[row["outcome"]] += 1

        # Generated descriptions can contain the label even when the OCR
        # missed it. Only literal review candidates count as evidence here.
        if "candidates" not in row:
            continue
        matches = [c["match"] for c in row["candidates"]]
        if any(type(m) is not bool for m in matches):
            raise ValueError("invalid candidate match")
        totals["labeled_pages"] += 1
        totals["candidates_matched"] += any(matches)
        if context:
            totals["labeled_context_pages"] += 1
            totals["context_matches"] += any(matches)
    return {
        **totals,
        "context_outcomes": dict(outcomes),
        "calls_without_context": totals["recovery_calls"] - totals["context_calls"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "cohort", type=Path, help="JSON array or one JSON object per line"
    )
    args = parser.parse_args()
    with args.cohort.open(encoding="utf-8") as stream:
        first = next((line for line in stream if line.strip()), "")
        if not first:
            parser.error("empty cohort")
        stream.seek(0)
        rows = (
            json.load(stream)
            if first.lstrip().startswith("[")
            else (json.loads(line) for line in stream if line.strip())
        )
        print(json.dumps(summarize(rows), sort_keys=True))


if __name__ == "__main__":
    main()
