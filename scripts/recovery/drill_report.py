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

from datetime import UTC, datetime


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
