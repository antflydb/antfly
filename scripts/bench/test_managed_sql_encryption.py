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
import sqlite3
from contextlib import closing
from types import SimpleNamespace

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


@pytest.mark.parametrize("rows,matched", [(129, 1), (132, 2), (4096, 32), (16384, 128)])
def test_global_filter_and_cardinality_have_independent_open_counts(rows, matched):
    cases = {case.name: case for case in bench.cases(rows, 97)}
    filtered = cases["aggregate_filter"]
    assert filtered.expected == [[str(matched), str(matched * 97)]]
    assert filtered.parameters == (3,) and filtered.opened == matched
    assert filtered.sql.count("FILTER (WHERE visits=$1)") == 2
    conditional = cases["aggregate_case"]
    assert conditional.parameters == (3,) and conditional.opened == matched
    assert conditional.expected == filtered.expected
    assert conditional.sql.count("CASE WHEN visits=$1") == 2
    intersection = cases["aggregate_intersection"]
    assert intersection.expected == filtered.expected
    assert intersection.parameters == (3, 2) and intersection.opened == matched
    assert intersection.sql.endswith("WHERE visits >= $2")
    disjoint = cases["aggregate_disjoint"]
    assert disjoint.parameters == (3, 5)
    assert disjoint.opened == 0 and disjoint.expected == [["0"]]
    assert disjoint.sql.endswith("WHERE visits=$2")
    miss = cases["aggregate_miss"]
    assert miss.parameters == (128,) and miss.expected == [["0"]] and miss.opened == 0
    shared = cases["shared_count"]
    assert shared.expected == [[str(rows)]] and shared.opened == 0
    assert shared.shared_input and shared.rows_per_arm == rows


@pytest.mark.parametrize("rows,twos,fours", [(129, 2, 2), (130, 4, 2), (257, 4, 4)])
def test_lateral_producer_retains_both_consumers_without_reading_private_cells(
    rows, twos, fours
):
    case = next(
        item for item in bench.cases(rows, 128) if item.name == "lateral_public"
    )
    assert "CROSS JOIN LATERAL" in case.sql and "notes" in case.sql
    assert case.opened == 0
    assert case.expected == [["2"]] * twos + [["4"]] * fours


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


def union_pair(count, width):
    cases = {case.name: case for case in bench.cases(count, width)}
    return cases["union_all_public"], cases["union_all_private"]


@pytest.mark.parametrize("count,width", [(129, 32768), (4096, 1024), (16384, 2048)])
def test_union_pair_has_equal_bounded_outputs_and_opposite_disclosure(count, width):
    public, private = union_pair(count, width)
    assert (
        public.sql.replace("SUM(q.declared_bytes)", "SUM(q.note_bytes)") == private.sql
    )
    assert public.sql.count("UNION ALL") == 1
    assert public.sql.count("octet_length(") == 2
    assert public.parameters == private.parameters == (width,)
    assert public.rows_per_arm == private.rows_per_arm == count
    assert public.opened == 0 and private.opened == 2 * count
    assert public.expected == private.expected
    assert len(public.expected) == 128
    assert sum(int(row[1]) for row in public.expected) == 2 * count
    assert sum(int(row[2]) for row in public.expected) == 2 * count * width


@pytest.mark.parametrize("name,opened", [("shared_private", 257), ("shared_public", 0)])
def test_shared_producer_charges_one_physical_scan_and_all_references(name, opened):
    cases = {case.name: case for case in bench.cases(257, 1024)}
    case = cases[name]
    assert case.expected == cases["union_all_public"].expected
    assert case.sql.count("FROM cached") == 2 and case.sql.count("FROM reports") == 1
    assert case.parameters == (1024,) and case.opened == opened
    runtime = profile()
    runtime["result_rows"] = len(case.expected)
    scan = runtime["nodes"][-1]
    scan["rows"] = 257
    scan["managed_work"].update(records_examined=258, decrypted_cells=opened)
    result = bench.counters(json.dumps({"runtime": runtime}), case)
    assert result["decrypted_cells"] == opened
    # A second physical scan is wrong even if it opened no cells.
    other = profile()["nodes"][-1]
    other["managed_work"].update(records_examined=257, decrypted_cells=0)
    other["rows"] = 257
    runtime["nodes"].append(other)
    with pytest.raises(ValueError, match="per-arm"):
        bench.counters(json.dumps({"runtime": runtime}), case)


def union_profile(case):
    result = profile()
    result["result_rows"] = len(case.expected)
    result["nodes"].append(profile()["nodes"][-1])
    for node in result["nodes"][1:]:
        node["rows"] = case.rows_per_arm
        node["managed_work"].update(
            records_examined=case.rows_per_arm, decrypted_cells=case.opened // 2
        )
    return result


def test_union_measurements_check_live_values_and_exclude_warmup(monkeypatch):
    # An independent SQL evaluator checks the fixture arithmetic. The fake
    # profile below tests reporting only, never Antfly's execution behavior.
    public, private = union_pair(257, 8)
    with closing(sqlite3.connect(":memory:")) as db:
        db.create_function("octet_length", 1, len, deterministic=True)
        db.execute("CREATE TABLE reports(visits INTEGER, notes BLOB)")
        db.executemany(
            "INSERT INTO reports VALUES (?, ?)",
            ((i % 128, i.to_bytes(8, "big")) for i in range(257)),
        )

        def select(proof, sql, params, *, decrypt):
            assert proof == b"grant" and decrypt and params == [8]
            if sql.startswith("EXPLAIN"):
                case = public if sql.endswith(public.sql) else private
                return {"rows": [[json.dumps({"runtime": union_profile(case)})]]}
            # SQLite treats the repeated PostgreSQL $1 as a named bind.
            rows = db.execute(sql, {"1": params[0]})
            return {"rows": [list(map(str, row)) for row in rows]}

        table = SimpleNamespace(select=select)
        for case in (public, private):
            ticks = iter([0, 999, 1000, 1010, 1100, 1120])
            monkeypatch.setattr(
                bench, "time", SimpleNamespace(perf_counter_ns=ticks.__next__)
            )
            result = bench.verify(table, case, lambda: b"grant", 2)
            assert result["select_ns"] == [10, 20] and result["median_ns"] == 15
            assert result["rows_per_arm"] == 257
            assert result["records_examined"] == 514
            assert result["decrypted_cells"] == case.opened
            assert result["paths"] == ["range", "range"]
            assert result["result_rows"] == 128

        # A different private length must change the measured total in
        # both arms without altering the public result.
        db.execute("UPDATE reports SET notes=zeroblob(9) WHERE rowid=1")
        assert (
            select(b"grant", public.sql, [8], decrypt=True)["rows"] == public.expected
        )
        assert private.expected[0] == ["0", "6", "48"]
        assert select(b"grant", private.sql, [8], decrypt=True)["rows"][0] == [
            "0",
            "6",
            "50",
        ]


def test_union_charges_page_boundary_rechecks_without_double_decryption():
    _, case = union_pair(257, 1024)
    runtime = union_profile(case)
    for node in runtime["nodes"][1:]:
        node["managed_work"].update(owner_pages=3, records_examined=258)
    work = bench.counters(json.dumps({"runtime": runtime}), case)
    assert work["records_examined"] == 516
    assert work["decrypted_cells"] == 514
    runtime["nodes"][1]["managed_work"]["records_examined"] = 260
    with pytest.raises(ValueError, match="per-arm"):
        bench.counters(json.dumps({"runtime": runtime}), case)


@pytest.mark.parametrize(
    "fault", ["missing", "rows", "records_examined", "decrypted_cells", "negative"]
)
def test_union_measurements_require_both_arms_even_when_totals_match(fault):
    public, private = union_pair(129, 8)
    case = public if fault in ("missing", "negative") else private
    runtime = union_profile(case)
    left, right = (node["managed_work"] for node in runtime["nodes"][1:])
    if fault == "missing":
        runtime["nodes"].pop()
        left["records_examined"] *= 2
    elif fault == "rows":
        runtime["nodes"][1]["rows"] -= 1
        runtime["nodes"][2]["rows"] += 1
    elif fault == "negative":
        left["decrypted_cells"], right["decrypted_cells"] = -1, 1
    else:
        left[fault] -= 1
        right[fault] += 1
    with pytest.raises(ValueError, match="per-arm|decrypted_cells"):
        bench.counters(json.dumps({"runtime": runtime}), case)


@pytest.mark.parametrize(
    "field,value",
    [
        ("nodes_omitted", True),
        ("nodes_omitted", 0),
        ("result_rows", True),
        ("result_rows", 1.0),
        ("result_rows", 2),
        ("spill_written_bytes", None),
        ("retained_peak_bytes", -1),
    ],
)
def test_counter_evidence_is_required(field, value):
    case = next(bench.cases(129, 512))
    with pytest.raises(ValueError):
        bench.counters(json.dumps({"runtime": {**profile(), field: value}}), case)


@pytest.mark.parametrize(
    "name,inputs",
    [
        ("public_join", [("sparse", 0), ("scan", 5)]),
        ("private_join", [("scan", 257), ("scan", 257)]),
    ],
)
def test_join_binds_opened_cells_to_each_input_independent_of_build_order(name, inputs):
    case = next(case for case in bench.cases(257, 512) if case.name == name)
    runtime = profile()
    runtime["result_rows"] = len(case.expected)
    runtime["nodes"] = []
    for path, count in inputs:
        node = profile()["nodes"][-1]
        node["managed_access"]["path"] = path
        node["managed_work"].update(records_examined=257, decrypted_cells=count)
        runtime["nodes"].append(node)

    def measured():
        return bench.counters(json.dumps({"runtime": runtime}), case)

    for _ in range(2):
        result = measured()
        assert result["decrypted_cells"] == case.opened
        assert sorted(
            zip(result["paths"], result["decrypted_cells_per_scan"], strict=True)
        ) == sorted(inputs)
        runtime["nodes"].reverse()
    left, right = (n["managed_work"] for n in runtime["nodes"])
    left["decrypted_cells"] += 1
    right["decrypted_cells"] -= 1
    with pytest.raises(ValueError, match="join input"):
        measured()
    left["decrypted_cells"] += right["decrypted_cells"]
    runtime["nodes"].pop()
    with pytest.raises(ValueError, match="join input"):
        measured()


def test_work_cannot_be_detached_from_its_access_path():
    case = next(bench.cases(129, 512))
    runtime = profile()
    node = runtime["nodes"][0]
    node["managed_work"] = profile()["nodes"][-1]["managed_work"]
    with pytest.raises(ValueError, match="unpaired"):
        bench.counters(json.dumps({"runtime": runtime}), case)
    node["managed_access"] = {"path": "unexpected"}
    with pytest.raises(ValueError, match="unknown managed access"):
        bench.counters(json.dumps({"runtime": runtime}), case)
    node["managed_access"] = {"path": "range"}
    node["managed_work"]["decrypted_cells"] = 0
    with pytest.raises(ValueError, match="scan count"):
        bench.counters(json.dumps({"runtime": runtime}), case)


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
