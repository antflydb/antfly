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

"""Strict report fields, case membership and times shared by packaged drills."""

import argparse
from datetime import UTC, datetime
from pathlib import Path

from . import operation_control
from .authority import PinnedInventory
from .evidence import fresh_observation
from .generations import current_generations
from .key_dependency import valid_nonempty_pin


def require_matrix(report, scope, digests, cases, key=None):
    if not isinstance(report, dict):
        raise ValueError(f"missing package evidence for {scope}")
    passed = report.get("passed")
    expected = set(cases)
    if (
        report.get("scope") != scope
        or "selection" in report
        or not isinstance(passed, list)
        or len(passed) != len(expected)
        or not all(type(case) is str for case in passed)
        or set(passed) != expected
        or type(report.get("version")) is not int
        or report["version"] != 1
        or report.get("sha256") != digests
        or (
            key is not None
            and (
                not isinstance(report.get(key), dict) or report[key].keys() != expected
            )
        )
    ):
        raise ValueError(f"incomplete or mismatched package evidence for {scope}")


def require_fields(report, *fields):
    # The runner's envelope is common to every drill. Only the evidence
    # actually checked for this scope may be copied into the release report.
    envelope = {"version", "scope", "started_at", "finished_at", "sha256", "passed"}
    if report.keys() - envelope != set(fields):
        raise ValueError(f"unexpected release evidence fields for {report['scope']}")


def run_time(value):
    # Local reports use datetime.isoformat(), including microseconds
    # when present. Keep their precision for ordering and age checks.
    if not isinstance(value, str):
        raise ValueError("missing local qualification timestamp")
    observed = datetime.fromisoformat(value)
    if observed.tzinfo != UTC or observed.isoformat() != value:
        raise ValueError("invalid local qualification timestamp")
    return observed


def check_order(focus, start, finish, *, after=None):
    if (after is not None and start < after) or finish < start:
        raise ValueError(f"out of order release drill for {focus}")


def audit_suite(
    name, receipts, *, focuses, digests, verify, max_age_seconds, ordered=False
):
    """Accept files in any order. Ordered suites must run in focus order."""
    focuses = tuple(focuses)
    scopes = {f"local-loopback/{focus}": focus for focus in focuses}
    if (
        not scopes
        or len(focuses) != len(scopes)
        or len(receipts) != len(scopes)
        or not digests
        or not all(map(valid_nonempty_pin, digests.values()))
        or len(set(digests.values())) != len(digests)
        or type(max_age_seconds) is not int
        or max_age_seconds <= 0
    ):
        raise ValueError(
            f"expected all {name} reports, distinct package pins and maximum age"
        )
    pins = []
    drills = {}
    intervals = {}
    for path, digest in receipts:
        operation_control.check()
        if not valid_nonempty_pin(digest):
            raise ValueError(f"missing {name} report digest")
        source = PinnedInventory.load(Path(path), limit=1 << 20)
        if source.sha256 != digest:
            raise ValueError(f"{name} report differs from approved digest")
        report = source.document
        scope = report.get("scope") if isinstance(report, dict) else None
        if not isinstance(scope, str) or scope not in scopes:
            raise ValueError(f"unexpected or repeated {name} scope")
        focus = scopes.pop(scope)
        verify(focus, report, digests)
        start = run_time(report.get("started_at"))
        end = run_time(report.get("finished_at"))
        if not start <= end <= datetime.now(UTC):
            raise ValueError(f"inconsistent {name} drill interval")
        intervals[focus] = (start, end)
        pins.extend(source.pins)
        drills[focus] = {"report_sha256": digest, "cases": len(report["passed"])}

    if ordered:
        cursor = None
        for focus in focuses:
            start, end = intervals[focus]
            check_order(focus, start, end, after=cursor)
            cursor = end
    starts, ends = zip(*intervals.values(), strict=True)
    if not current_generations(pins, check=operation_control.check):
        raise ValueError(f"{name} reports changed during verification")
    if not fresh_observation(min(starts), datetime.now(UTC), max_age_seconds):
        raise ValueError(f"{name} evidence outside the accepted time window")
    return {
        "scope": f"local-loopback/{name}-recovery-suite",
        "status": "consistent",
        "sha256": digests,
        "started_at": min(starts).isoformat(),
        "finished_at": max(ends).isoformat(),
        "drills": drills,
    }


def suite_parser(description):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(
        "--receipt", action="append", required=True, nargs=2, metavar=("FILE", "SHA256")
    )
    parser.add_argument("--binary-sha256", required=True)
    parser.add_argument("--max-age-seconds", required=True, type=int)
    return parser
