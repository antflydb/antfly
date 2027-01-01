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

"""Conformance evidence must name every selected adapter exactly once."""

import importlib.util
import io
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "check_statement_cases", Path(__file__).with_name("check_statement_cases.py")
)
cases = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cases)

MODULE = "test_replication_conformance"
ORDINARY = "test_concurrent_ordinary_increments_survive_recovery"
SCHEMA = "test_identified_insert_replays_after_schema_change"
ADAPTERS = ("quepaxa", "standalone", "hot_standby", "raft")


def report(adapters=ADAPTERS, *, case=ORDINARY, module=MODULE, outcome=None):
    suite = ET.Element("testsuite")
    for adapter in adapters:
        row = ET.SubElement(
            suite, "testcase", classname=module, name=f"{case}[{adapter}]"
        )
    if outcome:
        ET.SubElement(row, outcome)
    return io.BytesIO(ET.tostring(suite))


class StatementEvidence(unittest.TestCase):
    def test_any_order_and_schema_variants(self):
        cases.check(report(), 4, MODULE, ORDINARY)
        schema = ("raft-False", "quepaxa-True", "standalone-False", "quepaxa-False")
        cases.check(report(schema, case=SCHEMA), 4, MODULE, SCHEMA)

    def test_count_alone_cannot_prove_backend_coverage(self):
        for evidence in (
            report(("quepaxa", "standalone", "raft0", "raft1")),
            report(("quepaxa", "standalone", "raft", "raft")),
            report(case=SCHEMA),
            report(module="test_other"),
        ):
            with (
                self.subTest(report=evidence.getvalue()),
                self.assertRaises(ValueError),
            ):
                cases.check(evidence, 4, MODULE, ORDINARY)

    def test_incomplete_evidence(self):
        for outcome in ("failure", "error", "skipped"):
            with self.subTest(outcome=outcome), self.assertRaises(ValueError):
                cases.check(report(outcome=outcome), 4, MODULE, ORDINARY)
        with self.assertRaises(ValueError):
            cases.check(report(ADAPTERS[:3]), 4, MODULE, ORDINARY)


if __name__ == "__main__":
    unittest.main()
