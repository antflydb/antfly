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

"""Score repeated one- or eight-reader cold waves from the matched VM."""

import argparse
import json
import math
from pathlib import Path


def wave(path, oracle=None, width=8):
    with path.open() as f:
        rows = [r for r in map(json.loads, f) if r["warm"] is False]
    ids = [r["ordinal"] for r in rows]
    if width not in (1, 8):
        raise ValueError("expected one or eight callers")
    if len(ids) != width or len(set(ids)) != width:
        raise ValueError(f"{path.name} requires {width} distinct cold ordinals")
    expected = {str(i) for i in ids}
    if oracle is not None and (
        not expected.issubset(oracle) or (width == 8 and set(oracle) != expected)
    ):
        raise ValueError("oracle and cold wave ordinals differ")
    if oracle is not None and any(
        not isinstance(digest, str)
        or len(digest) != 64
        or any(c not in "0123456789abcdef" for c in digest)
        for digest in oracle.values()
    ):
        raise ValueError("invalid oracle digest")
    timings = [r["seconds"] for r in rows]
    ends = [r["completed_from_wave_start_s"] for r in rows]
    if not all(math.isfinite(t) and t >= 0 for t in timings + ends):
        raise ValueError(f"{path.name} contains an invalid clock")
    if any(end < elapsed for end, elapsed in zip(ends, timings)):
        raise ValueError(f"{path.name} request outlasts its wave clock")
    failures = []
    for row in rows:
        http = row.get("http_status")
        query = row.get("query_status", row.get("status"))
        if http is not None and http != 200:
            reason = "http_error"
        elif query is not None and query != 200:
            reason = "query_error"
        elif row.get("failure"):
            reason = "request_failure"
        elif query != 200:
            reason = "missing_query_status"
        elif row.get("scope_match") is False:
            reason = "scope_mismatch"
        elif (
            oracle is not None
            and row.get("ordered_digest") != oracle[str(row["ordinal"])]
        ):
            reason = "source_oracle_mismatch"
        elif row.get("rank_and_scope_match") is not True:
            reason = (
                "ranking_mismatch"
                if row.get("scope_match") is True
                else "ranking_or_scope_mismatch"
            )
        else:
            continue
        failures.append(
            {
                "ordinal": row["ordinal"],
                "reason": reason,
                "http_status": http,
                "query_status": query,
                "seconds": row["seconds"],
            }
        )
    return (
        frozenset(ids),
        timings,
        dict(
            correct=len(rows) - len(failures),
            failures=failures,
            slowest_s=max(timings),
            wave_s=max(ends),
        ),
    )


def compare(control, candidate, oracle=None, width=8):
    if min(len(control), len(candidate)) < 2:
        raise ValueError("need at least two independent cold starts per revision")
    canonical = None
    groups = []
    for paths in (control, candidate):
        timings = []
        waves = []
        for path in paths:
            ids, elapsed, metrics = wave(path, oracle, width)
            if canonical is None:
                canonical = ids
            elif ids != canonical:
                raise ValueError("cold waves used different frozen queries")
            timings.extend(elapsed)
            waves.append(metrics)
        p95 = sorted(timings)[math.ceil(0.95 * len(timings)) - 1]
        groups.append(dict(waves=waves, p95_s=p95))
    old, new = groups
    correct = all(w["correct"] == width for w in new["waves"])
    limits = (
        correct
        and new["p95_s"] <= 2
        and all(w["slowest_s"] <= 5 and w["wave_s"] <= 5 for w in new["waves"])
    )
    # Failed controls may terminate early. Compare durations only when every
    # control completed the same work, and report the individual repetitions.
    comparable = all(w["correct"] == width for w in old["waves"]) and correct
    improved = comparable and all(
        max(w[k] for w in new["waves"]) < min(w[k] for w in old["waves"])
        for k in ("slowest_s", "wave_s")
    )
    return dict(
        control=old,
        candidate=new,
        cold_latency_passed=limits,
        all_waves_correct=comparable,
        candidate_below_control_range=improved,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("control", "candidate"):
        parser.add_argument("--" + name, nargs="+", type=Path, required=True)
    parser.add_argument(
        "--oracle", type=Path, help="source-derived ordinal to ordered digest map"
    )
    parser.add_argument("--width", type=int, choices=(1, 8), default=8)
    args = parser.parse_args()
    paths = [p.resolve() for p in args.control + args.candidate]
    if len(set(paths)) != len(paths):
        parser.error("a receipt may be counted only once")
    result = compare(
        args.control,
        args.candidate,
        json.loads(args.oracle.read_text()) if args.oracle else None,
        args.width,
    )
    print(json.dumps(result, indent=2))
    if not (result["cold_latency_passed"] and result["candidate_below_control_range"]):
        raise SystemExit(1)
