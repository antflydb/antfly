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

import json

import managed_sql_encryption as bench
import pytest


def test_queries_have_independent_results_and_disclosure_limits():
    cases = {case.name: case for case in bench.cases(257, 512)}
    scan, indexed = cases["index_denied"], cases["index_allowed"]
    assert not scan.indexed and indexed.indexed
    assert (scan.sql, scan.parameters, scan.expected) == (
        indexed.sql,
        indexed.parameters,
        indexed.expected,
    )
    assert scan.expected == [["r000003", "512"], ["r000131", "512"]]
    assert cases["public_miss"].opened == 0
    assert cases["private_group"].expected == [["512", "257"]]
    assert cases["private_join"].opened == 2 * 257
    assert len(cases["public_join"].expected) == 8
    assert cases["public_join"].opened == 5
    assert cases["ranked"].expected[:2] == [["r000127", "512"], ["r000255", "512"]]


def profile():
    return {
        "result_rows": 1,
        "nodes_omitted": False,
        "retained_peak_bytes": 8192,
        "spill_written_bytes": 0,
        "nodes": [
            {"managed_access": None},
            {
                "managed_access": {"path": "range"},
                "managed_work": {
                    "records_examined": 129,
                    "owner_pages": 3,
                    "primary_lookups": 0,
                    "projected_bytes": 100,
                    "decrypted_cells": 1,
                },
            },
        ],
    }


@pytest.mark.parametrize(
    "field,value",
    [
        ("nodes_omitted", True),
        ("result_rows", 2),
        ("spill_written_bytes", None),
        ("retained_peak_bytes", -1),
    ],
)
def test_counter_evidence_is_required(field, value):
    case = next(bench.cases(129, 512))
    with pytest.raises(ValueError):
        bench.counters(json.dumps({"runtime": {**profile(), field: value}}), case)


def test_checks_actual_paths_and_opened_cells():
    case = next(bench.cases(129, 512))
    runtime = profile()
    node = runtime["nodes"][-1]
    node["managed_access"]["path"] = "public_index"
    with pytest.raises(ValueError, match="paths"):
        bench.counters(json.dumps({"runtime": runtime}), case)
    node["managed_access"]["path"] = "range"
    node["managed_work"]["decrypted_cells"] += 1
    with pytest.raises(ValueError, match="decrypted"):
        bench.counters(json.dumps({"runtime": runtime}), case)


def test_check_verifies_exact_result_and_reports_no_timing_or_raw_plan():
    case = next(bench.cases(129, 512))

    class Table:
        calls = 0

        def select(self, proof, sql, parameters, *, decrypt):
            self.calls += 1
            assert proof == b"grant" and decrypt and parameters == [3]
            if sql.startswith("EXPLAIN"):
                return {
                    "rows": [[json.dumps({"runtime": profile(), "extra": "sensitive"})]]
                }
            assert sql == case.sql
            return {"rows": case.expected if self.calls == 2 else []}

    table = Table()
    report = bench.verify(table, case, lambda: b"grant", 0)
    assert report["records_examined"] == 129
    assert report["decrypted_cells"] == 1
    assert not {"select_ns", "median_ns"}.intersection(report)
    assert "sensitive" not in json.dumps(report)
    assert table.calls == 2
    with pytest.raises(ValueError, match="unexpected result"):
        bench.verify(table, case, lambda: b"grant", 0)
