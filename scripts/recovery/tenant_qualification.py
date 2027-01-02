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

import json

from . import drill_report
from . import local_transport as local
from .evidence import canonical_json_sha256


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


def _verify(focus, report, digests):
    cases = local.expected_cases(local.FOCUSED[focus])
    drill_report.require_matrix(report, f"local-loopback/{focus}", digests, cases)
    _observations(focus, cases, report)


def qualify_suite(receipts, *, binary_sha256, probe_sha256, max_age_seconds):
    """Require complete full-focus reports for the same CLI and Go probe."""
    return drill_report.audit_suite(
        "tenant",
        receipts,
        focuses=local.TENANT_FOCUSES,
        digests={"antfly": binary_sha256, "tenant_sdk": probe_sha256},
        verify=_verify,
        max_age_seconds=max_age_seconds,
    )


def main(argv=None):
    parser = drill_report.suite_parser(__doc__)
    parser.add_argument("--probe-sha256", required=True)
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
