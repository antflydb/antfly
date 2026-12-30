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

"""Join private engine regressions and complete current-package migration drills.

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
    }
    remaining = required.copy()
    current = None
    for line in lines:
        line = line.rstrip("\r\n")
        if re.match(r"^[1-9][0-9]*/[1-9][0-9]* ", line):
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
    if remaining:
        raise ValueError(f"missing engine evidence {sorted(remaining)}")
    return sorted(required)


def require_matrix(report, scope, pins, cases, key):
    passed = report.get("passed")
    if (
        report.get("scope") != scope
        or "selection" in report
        or not isinstance(passed, list)
        or len(passed) != len(cases)
        or set(passed) != cases.keys()
        or report.get("sha256", {}).get("antfly") != pins["antfly"][1]
        or report.get(key, {}).keys() != cases.keys()
    ):
        raise ValueError(f"incomplete or mismatched package evidence for {scope}")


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

    enrollment = rolling.qualify(inputs["antfly"], pins["antfly"][1])
    require_matrix(enrollment, rolling.FOCUS, pins, rolling.CASES, "quepaxa_enrollment")
    if enrollment.get("complete") is not True:
        raise ValueError("incomplete rolling enrollment")
    for case, record in enrollment["quepaxa_enrollment"].items():
        rolling.validate(case, record)
    return local.report_run(
        "local-loopback/encryption-release",
        inputs,
        pins,
        started,
        [*migration["passed"], *enrollment["passed"]],
        {
            "engine_checks": checks,
            "migration": migration,
            "rolling_enrollment": enrollment,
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
