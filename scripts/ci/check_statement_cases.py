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

"""Verify the release ladder executed the selected workloads on every backend."""

import sys
import xml.etree.ElementTree as ET


def check(report, count, module, case):
    cases = ET.parse(report).findall(".//testcase")
    if len(cases) != count:
        raise ValueError(f"Expected {count} workloads for {case}, got {len(cases)}")
    for result in cases:
        for outcome in ("skipped", "failure", "error"):
            if result.find(outcome) is not None:
                raise ValueError(f"{result.get('name')} reported {outcome}")

    if module != "test_replication_conformance":
        return
    # Keep the contract independent of pytest parametrization. A duplicated
    # backend still produces four tests with distinct pytest IDs.
    backends = ("standalone", "hot_standby", "raft", "quepaxa")
    if case == "test_identified_insert_replays_after_schema_change":
        # Hot standby fences schema changes. QuePaxa also supports windowed IDs.
        backends = ("standalone-False", "raft-False", "quepaxa-False", "quepaxa-True")
    expected = sorted((module, f"{case}[{backend}]") for backend in backends)
    observed = sorted((r.get("classname", ""), r.get("name", "")) for r in cases)
    if observed != expected:
        raise ValueError(f"Expected {expected}, got {observed}")


if __name__ == "__main__":
    try:
        check(sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4])
    except ValueError as exc:
        sys.exit(str(exc))
