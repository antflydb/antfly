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

"""The experimental rule preview through the public API.

Rules are checked against a real named graph and the statement they are
rewritten to runs through the ordinary graph query path.
"""

from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path

import pytest
import requests
from conftest import DEFAULT_ANTFLY_BIN, resolve_binary_path
from port_reservations import LoopbackPortReservations

pytestmark = pytest.mark.e2e_resource("antfly_process")

EDGES = ("leads", "part_of", "reports_to")


@pytest.fixture(scope="module")
def preview(tmp_path_factory):
    binary = resolve_binary_path(os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)))
    if not Path(binary).is_file():
        pytest.skip("Build Antfly or set ANTFLY_BIN")
    tmp_path = tmp_path_factory.mktemp("graph-rules")
    ports = LoopbackPortReservations()
    port = ports.reserve()
    url = f"http://127.0.0.1:{port}/db/v1"
    log_path = tmp_path / "server.log"
    proc = None
    with log_path.open("w") as log:
        try:
            proc = ports.handoff_to(
                (port,),
                lambda: subprocess.Popen(
                    [
                        binary,
                        "standalone",
                        "--host",
                        "127.0.0.1",
                        "--port",
                        str(port),
                        "--health",
                        "false",
                        "--data-dir",
                        str(tmp_path / "data"),
                        "--models-dir",
                        str(tmp_path / "models"),
                        "--ml-dir",
                        str(tmp_path / "ml"),
                    ],
                    stdout=log,
                    stderr=log,
                    cwd=tmp_path,
                ),
            )
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                assert proc.poll() is None, log_path.read_text()
                try:
                    if requests.get(url + "/tables", timeout=1).status_code == 200:
                        break
                except requests.RequestException:
                    pass
                time.sleep(0.1)
            else:
                pytest.fail("Antfly startup timed out: " + log_path.read_text())

            def accepted(response):
                assert response.status_code in (200, 201, 202, 204), response.text
                return response.json()

            def sql(statement):
                # A server that has just started answers DDL with a retryable
                # 503 until its relation catalog is published, and its first
                # statements can run out their deadline on a loaded machine.
                deadline = time.monotonic() + 30
                while True:
                    response = requests.post(
                        url + "/sql", json={"statement": statement}, timeout=30
                    )
                    starting = response.status_code == 503 or (
                        response.status_code == 400 and '"57014"' in response.text
                    )
                    if not starting or time.monotonic() > deadline:
                        return accepted(response)
                    time.sleep(0.1)

            sql(
                "CREATE TABLE nodes (id TEXT, status TEXT, leads TEXT, "
                "part_of TEXT, reports_to TEXT)"
            )
            accepted(
                requests.post(
                    url + "/tables/nodes/indexes/links",
                    json={
                        "type": "graph",
                        "edge_types": [{"name": name, "field": name} for name in EDGES],
                    },
                    timeout=30,
                )
            )
            # dana leads payments and reports to fay, who reports to gus.
            # erin leads search but has departed.
            sql(
                "INSERT INTO nodes (_id,id,status,leads,part_of,reports_to) VALUES "
                "('dana','dana','active','payments',NULL,'fay'),"
                "('erin','erin','departed','search',NULL,NULL),"
                "('fay','fay','active',NULL,NULL,'gus'),"
                "('gus','gus','active',NULL,NULL,NULL),"
                "('payments','payments','active',NULL,NULL,NULL),"
                "('search','search','active',NULL,NULL,NULL),"
                "('billing','billing','active',NULL,'payments',NULL),"
                "('ledger','ledger','active',NULL,'payments',NULL),"
                "('indexer','indexer','active',NULL,'search',NULL)"
            )
            accepted(
                requests.post(
                    url + "/graphs/org",
                    json={
                        "labels": [
                            {"name": "Node", "table": "nodes"},
                            {
                                "name": "Departed",
                                "table": "nodes",
                                "where": {"status": "departed"},
                            },
                        ],
                        "relationships": [
                            {
                                "name": name.upper(),
                                "index": "links",
                                "source_label": "Node",
                                "target_label": "Node",
                                "stored_type": name,
                            }
                            for name in EDGES
                        ],
                    },
                    timeout=30,
                )
            )

            def run(rules, predicate, **extra):
                return requests.post(
                    url + "/graphs/org/rules/preview",
                    json={"rules": rules, "predicate": predicate, **extra},
                    timeout=30,
                )

            # The edge index is asynchronous; wait until every edge is visible.
            deadline = time.monotonic() + 30
            while True:
                direct = requests.post(
                    url + "/graphs/org/query",
                    json={"query": "MATCH (a)-[r]->(b) RETURN count(r) AS edges"},
                    timeout=30,
                )
                if direct.status_code == 200 and direct.json()["rows"][0][0][
                    "value"
                ] in (7, "7"):
                    break
                assert time.monotonic() < deadline, direct.text
                time.sleep(0.1)

            def query(statement, rules, **extra):
                return requests.post(
                    url + "/graphs/org/query",
                    json={"query": statement, "rules": rules, **extra},
                    timeout=30,
                )

            run.query = query
            run.url = url
            yield run
        finally:
            if proc is not None:
                proc.terminate()
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            ports.close()


def _facts(response):
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["evaluation"] == "query_time", body
    return {tuple(cell["value"] for cell in row) for row in body["result"]["rows"]}


def test_rule_with_negation_runs_as_one_statement(preview):
    response = preview(
        "owner(Svc, P) :- 'PART_OF'(Svc, Team), 'LEADS'(P, Team), not 'Departed'(P).",
        "owner",
    )
    # indexer's team is led by erin, who has departed.
    assert _facts(response) == {("billing", "dana"), ("ledger", "dana")}
    body = response.json()
    assert body["result"]["columns"] == ["Svc", "P"]
    assert "NOT EXISTS" in body["cypher"]
    assert body["branches"] == 1
    described = {entry["name"]: entry for entry in body["predicates"]}
    assert described["owner"] == {
        "name": "owner",
        "arity": 2,
        "origin": "derived",
        "stratum": 1,
        "recursion": "none",
        "uses_negation": True,
    }
    assert described["LEADS"]["origin"] == "stored"
    assert described["Departed"]["arity"] == 1


def test_predicate_properties_change_how_stored_edges_are_read(preview):
    assert _facts(preview("boss(P, B) :- 'REPORTS_TO'(P, B).", "boss")) == {
        ("dana", "fay"),
        ("fay", "gus"),
    }
    assert _facts(
        preview(
            ":- transitive('REPORTS_TO').\nboss(P, B) :- 'REPORTS_TO'(P, B).", "boss"
        )
    ) == {("dana", "fay"), ("fay", "gus"), ("dana", "gus")}
    assert _facts(preview(":- inverse('PART_OF', has_part).", "has_part")) == {
        ("payments", "billing"),
        ("payments", "ledger"),
        ("search", "indexer"),
    }
    assert _facts(
        preview(":- symmetric('LEADS').\nlinked(A, B) :- 'LEADS'(A, B).", "linked")
    ) == {
        ("dana", "payments"),
        ("payments", "dana"),
        ("erin", "search"),
        ("search", "erin"),
    }


def test_constants_rules_and_unfolding(preview):
    assert _facts(preview("lead(P) :- 'LEADS'(P, payments).", "lead")) == {("dana",)}
    rules = (
        "owner(Svc, P) :- 'PART_OF'(Svc, Team), 'LEADS'(P, Team).\n"
        "owned(Svc) :- owner(Svc, _).\n"
        "orphan(Svc) :- 'PART_OF'(Svc, _), not owned(Svc).\n"
        "touches(X, Y) :- 'LEADS'(X, Y).\n"
        "touches(X, Y) :- 'PART_OF'(X, Y), X != billing.\n"
    )
    assert _facts(preview(rules, "orphan")) == set()
    response = preview(rules, "touches")
    assert _facts(response) == {
        ("dana", "payments"),
        ("erin", "search"),
        ("ledger", "payments"),
        ("indexer", "search"),
    }
    assert response.json()["branches"] == 2


def test_rejected_rules_name_the_position(preview):
    rules = "owner(Svc, P) :- 'PART_OF'(Svc, Team), heads(P, Team)."
    response = preview(rules, "owner")
    assert response.status_code == 400, response.text
    body = response.json()
    assert body["message"] == "unknown predicate"
    assert rules[body["span"]["start"] : body["span"]["end"]] == "heads(P, Team)"

    unsafe = preview("owner(Svc, P) :- 'PART_OF'(Svc, Team).", "owner")
    assert unsafe.status_code == 400
    assert "not bound" in unsafe.json()["message"]

    missing = preview("owner(Svc, T) :- 'PART_OF'(Svc, T).", "absent")
    assert missing.status_code == 400
    assert "not defined" in missing.json()["message"]


def test_recursion_written_as_rules_is_reported_not_run(preview):
    response = preview(
        "chain(X, Y) :- 'REPORTS_TO'(X, Y).\n"
        "chain(X, Z) :- 'REPORTS_TO'(X, Y), chain(Y, Z).",
        "chain",
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["evaluation"] == "fixpoint_required"
    assert "transitive" in body["reason"]
    assert "result" not in body and "cypher" not in body
    assert {entry["name"]: entry["recursion"] for entry in body["predicates"]}[
        "chain"
    ] == "linear"


ORG_RULES = (
    "owner(Svc, P) :- 'PART_OF'(Svc, Team), 'LEADS'(P, Team), not 'Departed'(P).\n"
    "owner(Team, P) :- 'LEADS'(P, Team), not 'Departed'(P).\n"
    "manager(P) :- 'REPORTS_TO'(_, P).\n"
    ":- transitive('REPORTS_TO').\n"
    "above(Boss, P) :- 'REPORTS_TO'(P, Boss).\n"
    "chain(X, Y) :- 'PART_OF'(X, Y).\n"
    "chain(X, Z) :- 'PART_OF'(X, Y), chain(Y, Z).\n"
)


def _rows(response):
    assert response.status_code == 200, response.text
    return {tuple(cell["value"] for cell in row) for row in response.json()["rows"]}


def test_statements_use_derived_predicates_as_relationships_and_labels(preview):
    query = preview.query
    # owner has two derivations; each pair is reported once.
    assert _rows(
        query("MATCH (s)-[:owner]->(p) RETURN s.id, p.id ORDER BY s.id", ORG_RULES)
    ) == {("billing", "dana"), ("ledger", "dana"), ("payments", "dana")}
    # The caller's own conditions, the reverse direction and a derived label.
    assert (
        _rows(
            query(
                "MATCH (p:manager)<-[:owner]-(s) WHERE s.id <> 'ledger' RETURN p.id, s.id",
                ORG_RULES,
            )
        )
        == set()
    )
    assert _rows(query("MATCH (p:manager) RETURN p.id", ORG_RULES)) == {
        ("fay",),
        ("gus",),
    }
    # A derived relationship between stored ones splits the path around it.
    assert _rows(
        query(
            "MATCH (s)-[:PART_OF]->(t)-[:owner]->(p)-[:REPORTS_TO]->(b) RETURN s.id, b.id",
            ORG_RULES,
        )
    ) == {("billing", "fay"), ("ledger", "fay")}
    # Counting sees a set of facts, and a transitive property is honoured.
    counted = query(
        "MATCH (b)-[:above]->(p) RETURN b.id, count(p) AS reports", ORG_RULES
    )
    assert _rows(counted) in ({("fay", 1), ("gus", 2)}, {("fay", "1"), ("gus", "2")})
    # Absence of a derived fact, tested inside EXISTS.
    assert _rows(
        query(
            "MATCH (s)-[:PART_OF]->(t) WHERE NOT EXISTS { MATCH (s)-[:owner]->(p) RETURN 1 AS found } RETURN s.id",
            ORG_RULES,
        )
    ) == {("indexer",)}
    # Statements that use no derived predicate run as before.
    assert _rows(query("MATCH (p)-[:LEADS]->(t) RETURN p.id", ORG_RULES)) == {
        ("dana",),
        ("erin",),
    }


def test_derived_relationships_start_from_matched_nodes_and_chain(preview):
    query = preview.query
    # From a pinned node, through two derived relationships in a row.
    assert _rows(
        query(
            "MATCH (s {id: 'billing'})-[:owner]->(p)<-[:above]-(b) RETURN p.id, b.id",
            ORG_RULES,
        )
    ) == {("dana", "fay"), ("dana", "gus")}
    # Pinned by an equality in WHERE, on the far end of the pattern.
    assert _rows(
        query(
            "MATCH (s)-[:owner]->(p)<-[:above]-(b) WHERE b.id = 'gus' RETURN s.id",
            ORG_RULES,
        )
    ) == {("billing",), ("ledger",), ("payments",)}
    # With nothing pinned, every fact of each predicate is produced once.
    assert _rows(
        query("MATCH (s)-[:owner]->(p)<-[:above]-(b) RETURN s.id, b.id", ORG_RULES)
    ) == {
        (service, boss)
        for service in ("billing", "ledger", "payments")
        for boss in ("fay", "gus")
    }
    # A node bound by an earlier clause counts as matched.
    assert _rows(
        query(
            "MATCH (s)-[:PART_OF]->(t) WITH s MATCH (s)-[:owner]->(p) RETURN s.id, p.id",
            ORG_RULES,
        )
    ) == {("billing", "dana"), ("ledger", "dana")}
    # An undirected use tests the predicate both ways.
    assert _rows(
        query(
            "MATCH (p {id: 'dana'})-[:owner]-(s) RETURN s.id",
            ORG_RULES,
        )
    ) == {("billing",), ("ledger",), ("payments",)}


def test_a_subquery_can_import_a_node_an_earlier_subquery_returned(preview):
    # Not a rules feature, but the form derived relationships expand to. It
    # used to read a freed variable name on the second input row.
    response = preview.query(
        "MATCH (s) "
        "CALL { WITH s MATCH (s)-[:PART_OF]->(t) RETURN DISTINCT t } "
        "CALL { WITH t MATCH (p)-[:LEADS]->(t) RETURN DISTINCT p } "
        "RETURN s.id, p.id",
        ORG_RULES,
    )
    assert _rows(response) == {
        ("billing", "dana"),
        ("ledger", "dana"),
        ("indexer", "erin"),
    }


def test_rule_errors_say_which_text_they_are_in(preview):
    query = preview.query
    statement = "MATCH (s)-[r:owner]->(p) RETURN s.id"
    used = query(statement, ORG_RULES)
    assert used.status_code == 400, used.text
    assert used.json()["code"] == "InvalidRuleUse"
    span = used.json()["span"]
    assert "r:owner" in statement[span["start"] : span["end"]]

    recursive = query("MATCH (s)-[:chain]->(p) RETURN s.id", ORG_RULES)
    assert recursive.status_code == 400
    assert "fixpoint" in recursive.json()["message"]

    rules = "owner(S, P) :- heads(P, S)."
    bad = query("MATCH (s)-[:owner]->(p) RETURN s.id", rules)
    assert bad.status_code == 400, bad.text
    assert bad.json()["code"] == "InvalidRule"
    span = bad.json()["span"]
    assert rules[span["start"] : span["end"]] == "heads(P, S)"

    written = query("CREATE (a:Node {id: 'z'})-[:owner]->(b:Node {id: 'y'})", ORG_RULES)
    assert written.status_code == 400
    assert "cannot be written" in written.json()["message"]


STORED_RULES = (
    "owner(Svc, P) :- 'PART_OF'(Svc, Team), 'LEADS'(P, Team), not 'Departed'(P).\n"
    "owner(Team, P) :- 'LEADS'(P, Team), not 'Departed'(P).\n"
    "manager(P) :- 'REPORTS_TO'(_, P).\n"
)


def test_rules_stored_on_a_graph_apply_to_statements_without_their_own(preview):
    url = preview.url
    definition = requests.get(url + "/graphs/org", timeout=30).json()["definition"]
    stored = {**definition, "rules": STORED_RULES}

    # A program that names something the definition lacks is refused whole.
    broken = requests.post(
        url + "/graphs/broken",
        json={**definition, "rules": "owner(S, P) :- 'MISSING'(S, P)."},
        timeout=30,
    )
    assert broken.status_code == 400, broken.text
    assert requests.get(url + "/graphs/broken", timeout=30).status_code == 404

    created = requests.post(url + "/graphs/ruled", json=stored, timeout=30)
    assert created.status_code in (200, 201, 202), created.text
    read = requests.get(url + "/graphs/ruled", timeout=30).json()
    assert read["definition"]["rules"] == STORED_RULES

    def ask(statement, **extra):
        return requests.post(
            url + "/graphs/ruled/query",
            json={"query": statement, **extra},
            timeout=30,
        )

    owners = "MATCH (s)-[:owner]->(p) RETURN s.id, p.id ORDER BY s.id"
    assert _rows(ask(owners)) == {
        ("billing", "dana"),
        ("ledger", "dana"),
        ("payments", "dana"),
    }
    assert _rows(ask("MATCH (p:manager) RETURN p.id")) == {("fay",), ("gus",)}
    # Rules in the request replace the stored ones for that statement.
    replaced = ask(owners, rules="lead(P) :- 'LEADS'(P, _).")
    assert replaced.status_code == 400, replaced.text
    # The graph without stored rules does not know the name.
    assert requests.post(
        url + "/graphs/org/query", json={"query": owners}, timeout=30
    ).status_code == 400

    # Removing the rules is an ordinary revision of the definition.
    updated = requests.put(
        url + "/graphs/ruled",
        json={"expected_revision": read["revision"], "definition": definition},
        timeout=30,
    )
    assert updated.status_code in (200, 202), updated.text
    assert "rules" not in requests.get(url + "/graphs/ruled", timeout=30).json()["definition"]
    assert ask(owners).status_code == 400
