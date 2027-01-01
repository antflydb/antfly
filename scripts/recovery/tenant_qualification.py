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

"""Reconcile five independent tenant drills without executing either package."""

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

from . import drill_report, operation_control
from . import local_transport as local
from .authority import PinnedInventory
from .evidence import canonical_json_sha256, fresh_observation
from .generations import current_generations
from .key_dependency import valid_nonempty_pin


def _large_restore(rows):
    if not isinstance(rows, dict) or rows.keys() != set(local.TENANT_PHASES):
        raise ValueError("incomplete tenant restore phases")
    result = {phase: {} for phase in local.TENANT_PHASES}
    for key, (phase, field) in local.TENANT_METRICS.items():
        row = rows[phase]
        if not isinstance(row, dict) or type(row.get(field)) is not int:
            raise ValueError(f"invalid tenant measurement: {key}")
        result[phase][field] = local.tenant_measurement(key, str(row[field]))
    return result


def _observations(focus, cases, report):
    # Chain, mounted and protected runs use the same field names with
    # different membership and remount counts. Never merge the reports.
    expected = {}
    for case in cases:
        if cold := local.tenant_cold_fields(case):
            fields = local.tenant_cold_report(case, cold)
            if expected.keys() & fields.keys():
                raise ValueError("repeated tenant receipt within drill")
            expected.update(fields)
    if local.TENANT_LARGE_CASE in cases:
        expected["tenant_restore"] = _large_restore(report.get("tenant_restore"))
    if focus in local.VOLUME_FOCUSES:
        volume = {**local.volume_environment(), "verified_cases": len(cases)}
        if focus == local.TENANT_VOLUME_FOCUS:
            volume.update(local.tenant_remounts(cases, expected))
        expected["volume_recovery"] = volume
    drill_report.require_fields(report, *expected)
    actual = {key: report[key] for key in expected}
    if canonical_json_sha256(actual) != canonical_json_sha256(expected):
        raise ValueError(f"inconsistent tenant receipts for {focus}")


def qualify_suite(receipts, *, binary_sha256, probe_sha256, max_age_seconds):
    """Require complete full-focus reports for the same CLI and Go probe."""
    digests = {"antfly": binary_sha256, "tenant_sdk": probe_sha256}
    if (
        len(receipts) != len(local.TENANT_FOCUSES)
        or not all(map(valid_nonempty_pin, digests.values()))
        or binary_sha256 == probe_sha256
        or type(max_age_seconds) is not int
        or max_age_seconds <= 0
    ):
        raise ValueError(
            "expected all tenant reports, CLI and probe pins and maximum age"
        )

    scopes = {f"local-loopback/{focus}": focus for focus in local.TENANT_FOCUSES}
    pins = []
    drills = {}
    starts, ends = [], []
    for path, digest in receipts:
        operation_control.check()
        if not valid_nonempty_pin(digest):
            raise ValueError("missing tenant report digest")
        source = PinnedInventory.load(Path(path), limit=1 << 20)
        if source.sha256 != digest:
            raise ValueError("tenant report differs from approved digest")
        report = source.document
        scope = report.get("scope") if isinstance(report, dict) else None
        if not isinstance(scope, str) or scope not in scopes:
            raise ValueError("unexpected or repeated tenant scope")
        focus = scopes.pop(scope)
        cases = local.expected_cases(local.FOCUSED[focus])
        drill_report.require_matrix(report, scope, digests, cases)
        _observations(focus, cases, report)
        start = drill_report.run_time(report.get("started_at"))
        end = drill_report.run_time(report.get("finished_at"))
        if not start <= end <= datetime.now(UTC):
            raise ValueError("inconsistent tenant drill interval")
        starts.append(start)
        ends.append(end)
        pins.extend(source.pins)
        drills[focus] = {"report_sha256": digest, "cases": len(cases)}

    if not current_generations(pins, check=operation_control.check):
        raise ValueError("tenant reports changed during verification")
    if not fresh_observation(min(starts), datetime.now(UTC), max_age_seconds):
        raise ValueError("tenant evidence outside the accepted time window")
    return {
        "scope": "local-loopback/tenant-recovery-suite",
        "status": "consistent",
        "sha256": digests,
        "started_at": min(starts).isoformat(),
        "finished_at": max(ends).isoformat(),
        "drills": drills,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--receipt", action="append", required=True, nargs=2, metavar=("FILE", "SHA256")
    )
    parser.add_argument("--binary-sha256", required=True)
    parser.add_argument("--probe-sha256", required=True)
    parser.add_argument("--max-age-seconds", required=True, type=int)
    args = parser.parse_args(argv)
    result = qualify_suite(
        args.receipt,
        binary_sha256=args.binary_sha256,
        probe_sha256=args.probe_sha256,
        max_age_seconds=args.max_age_seconds,
    )
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
