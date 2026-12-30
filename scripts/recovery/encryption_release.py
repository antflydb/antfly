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

"""Join engine checks, migration drills and packaged statement authorization.

This runs under the release ladder. Historical writers have their own
release-specific fixtures. A selected-case report cannot satisfy this gate.
"""

import argparse
import json
import re
from datetime import UTC, datetime
from pathlib import Path

from . import encryption_qualification as contract
from . import local_transport as local
from . import quepaxa_enrollment as rolling


def engine_checks(lines):
    """Only actual Zig runner results count, including warnings before OK."""
    if contract.READER_TESTS.keys() != contract.CAPABILITIES.keys():
        raise ValueError("missing retained-reader backend")
    required = {
        contract.PROOF_TEST,
        *contract.READER_TESTS.values(),
        *contract.STORAGE_TESTS,
        *contract.AUTHORIZATION_TESTS,
    }
    remaining = required.copy()
    current = None
    pending = False
    for line in lines:
        line = line.rstrip("\r\n")
        # A component log can concatenate several Zig invocations. Each
        # required test must belong to a completed successful invocation.
        # The runner also prints "failed command" after passing tests with
        # stderr, so use its result counts and build summary instead.
        if line.startswith("Build Summary:"):
            summary = re.fullmatch(
                r"Build Summary: ([1-9][0-9]*)/([1-9][0-9]*) steps succeeded", line
            )
            if not summary or summary[1] != summary[2] or current is not None:
                raise ValueError("unsuccessful encryption component build")
            pending = False
            continue
        result = re.fullmatch(
            r"[0-9]+ passed; [0-9]+ skipped; ([0-9]+) failed; ([0-9]+) leaked\.", line
        )
        if (result and (result[1] != "0" or result[2] != "0")) or re.match(
            r"^error: (?:[1-9][0-9]* compilation error|process exited|the following build command failed)",
            line,
        ):
            raise ValueError("failed encryption component")
        if re.match(r"^[1-9][0-9]*/[1-9][0-9]* ", line):
            if current is not None:
                raise ValueError(f"missing engine test outcome {current}")
            pending = True
            current = next(
                (name for name in required if f".test.{name}..." in line), None
            )
        if current is not None:
            if line == "OK" or line.endswith(f".test.{current}...OK"):
                remaining.discard(current)
                current = None
            elif line.startswith(("FAIL", "SKIP")) or re.search(
                r"\.\.\.(FAIL|SKIP)", line
            ):
                raise ValueError(f"required engine regression did not pass {current}")
    if pending:
        raise ValueError("missing successful encryption component build summary")
    if remaining:
        raise ValueError(f"missing engine evidence {sorted(remaining)}")
    return sorted(required)


def require_matrix(report, scope, pins, cases, key=None):
    passed = report.get("passed")
    expected = set(cases)
    if (
        report.get("scope") != scope
        or "selection" in report
        or not isinstance(passed, list)
        or len(passed) != len(expected)
        or not all(type(case) is str for case in passed)
        or set(passed) != expected
        or not isinstance(report.get("sha256"), dict)
        or report["sha256"].get("antfly") != pins["antfly"][1]
        or (
            key is not None
            and (
                not isinstance(report.get(key), dict) or report[key].keys() != expected
            )
        )
    ):
        raise ValueError(f"incomplete or mismatched package evidence for {scope}")


def _require_revocations(report, cases):
    # A passing node name alone cannot establish that the grant was revoked
    # after the owner finished its read. Use the same case-specific status
    # sequences as the JUnit verifier, including the active standby SQL fence.
    expected = {
        case: steps
        for case in cases
        if (steps := local.query_revocation_steps(case.split("::", 1)[1]))
    }
    observed = report.get("query_revocation")
    if not isinstance(observed, dict) or observed.keys() != expected.keys():
        raise ValueError("incomplete packaged revocation evidence")
    for case, steps in expected.items():
        rows = observed[case]
        if not isinstance(rows, dict) or rows.keys() != steps.keys():
            raise ValueError(f"incomplete packaged revocation checks for {case}")
        for step, allowed in steps.items():
            codes = rows[step]
            if (
                not isinstance(codes, list)
                or not all(type(code) is int for code in codes)
                or ":".join(map(str, codes)) not in allowed
            ):
                raise ValueError(
                    f"invalid packaged revocation outcome for {case}/{step}"
                )
    return observed


def _controller_takeover(binary, pins):
    focus = contract.TAKEOVER_FOCUS
    report = local.qualify_focused(binary, focus)
    require_matrix(
        report,
        f"local-loopback/{focus}",
        pins,
        contract.TAKEOVER_NODES,
        "replica_takeovers",
    )
    volume = report.get("volume_recovery")
    if (
        not isinstance(volume, dict)
        or volume.get("profile") != local.volume_profile()
        or type(volume.get("verified_cases")) is not int
        or volume["verified_cases"] != len(contract.TAKEOVER_NODES)
    ):
        raise ValueError("incomplete encrypted controller takeover volumes")
    contract.validate_takeovers(report["replica_takeovers"])
    return report


def _remote_reads(binary, pins):
    focus = local.REMOTE_DOCUMENT_FOCUS
    report = local.qualify_focused(binary, focus)
    voters = {
        backend
        for backend, capabilities in contract.CAPABILITIES.items()
        if contract.VOTERS <= capabilities
    }
    cases = {
        "test_remote_document_revocation.py::"
        f"test_remote_document_grant_revocation[{backend}]"
        for backend in voters
    }
    require_matrix(report, f"local-loopback/{focus}", pins, cases)
    checked = _require_revocations(report, cases)
    grants = report.get("remote_document_grants")
    if not isinstance(grants, dict) or grants.keys() != voters:
        raise ValueError("incomplete packaged remote voter evidence")
    for backend, surfaces in grants.items():
        if (
            not isinstance(surfaces, dict)
            or surfaces.keys() != local.REMOTE_DOCUMENT_STATUS.keys()
        ):
            raise ValueError(f"incomplete remote grant coverage for {backend}")
        for surface, row in surfaces.items():
            if not isinstance(row, dict) or row != local.remote_document_receipt(
                surface, row.get("key_withdrawal_status")
            ):
                raise ValueError(
                    f"invalid remote grant outcome for {backend}/{surface}"
                )
    required = {
        prefix + mode
        for mode in contract.MODES
        for prefix in ("remote-sql-", "remote-sql-same-key-")
    }
    if not all(required <= checked.get(case, {}).keys() for case in cases):
        raise ValueError("incomplete packaged retained SQL reads")
    return report


def _standby_promotion(binary, pins):
    focus = local.STANDBY_FOCUS
    report = local.qualify_focused(binary, focus)
    cases = local.expected_cases(local.FOCUSED[focus])
    require_matrix(report, f"local-loopback/{focus}", pins, cases)
    checked = _require_revocations(report, cases)
    volume = report.get("volume_recovery")
    if (
        not isinstance(volume, dict)
        or volume.get("profile") != local.volume_profile()
        or volume.get("verified_cases") != len(cases)
        or volume.get("verified_remounts") != len(cases)
    ):
        raise ValueError("incomplete standby remount evidence")

    # SQL is admitted before seeding. The active HA listener fences SQL
    # POST. Require the authenticated projections after replay and promotion.
    statement = "test_standby.py::test_standby_promotion_preserves_statement_grants"
    required = {
        name
        for mode in contract.MODES
        for name in (
            f"seed-sql-{mode}",
            f"streamed-{mode}-projection",
            f"primary-{mode}-projection",
            f"promoted-{mode}-projection",
            f"primary-sql-guard-{mode}",
            f"promoted-sql-guard-{mode}",
        )
    }
    if not required <= checked.get(statement, {}).keys():
        raise ValueError("incomplete standby projection or SQL fence evidence")
    return report


def qualify(binary, component_log):
    inputs = {
        "antfly": binary.resolve(strict=True),
        "components": component_log.resolve(strict=True),
    }
    pins = {key: local.fingerprint(path) for key, path in inputs.items()}
    with inputs["components"].open(errors="replace") as log:
        checks = engine_checks(log)
    started = datetime.now(UTC)
    migration = local.qualify_focused(inputs["antfly"], contract.FOCUS)
    require_matrix(
        migration,
        f"local-loopback/{contract.FOCUS}",
        pins,
        contract.NODES,
        "encryption_migrations",
    )
    if migration["volume_recovery"]["verified_cases"] != len(contract.NODES):
        raise ValueError("incomplete encrypted volume evidence")
    for node, record in migration["encryption_migrations"].items():
        contract.validate(node, record)

    takeover = _controller_takeover(inputs["antfly"], pins)
    enrollment = rolling.qualify(inputs["antfly"], pins["antfly"][1])
    require_matrix(enrollment, rolling.FOCUS, pins, rolling.CASES, "quepaxa_enrollment")
    if enrollment.get("complete") is not True:
        raise ValueError("incomplete rolling enrollment")
    for case, record in enrollment["quepaxa_enrollment"].items():
        rolling.validate(case, record)

    remote = _remote_reads(inputs["antfly"], pins)
    standby = _standby_promotion(inputs["antfly"], pins)
    return local.report_run(
        "local-loopback/encryption-release",
        inputs,
        pins,
        started,
        [
            *migration["passed"],
            *takeover["passed"],
            *enrollment["passed"],
            *remote["passed"],
            *standby["passed"],
        ],
        {
            "engine_checks": checks,
            "migration": migration,
            "controller_takeover": takeover,
            "rolling_enrollment": enrollment,
            "remote_reads": remote,
            "standby_promotion": standby,
        },
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--component-log", type=Path, required=True)
    args = parser.parse_args()
    print(
        json.dumps(qualify(args.binary, args.component_log), sort_keys=True, indent=2)
    )


if __name__ == "__main__":
    main()
