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

"""Overlay labels: one label read through a base table and an overlay table."""

import uuid


def test_overlay_label_merges_layers_for_reads_writes_and_row_policies(monkeypatch):
    import os
    import time
    from pathlib import Path

    import pytest
    import requests
    from conftest import (
        AUTH_BOOTSTRAP_PASSWORD,
        DEFAULT_ANTFLY_BIN,
        StandaloneAntflyServer,
        find_free_port,
    )

    monkeypatch.setenv(
        "ANTFLY_TRUSTED_PRINCIPAL_SECRET", "cypher-overlay-policy-secret-32-bytes!"
    )
    monkeypatch.setenv("ANTFLY_TRUSTED_PRINCIPAL_ISSUER", "cypher-overlay-policy")
    binary = os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN))
    if not Path(binary).exists():
        pytest.skip("native Antfly binary is unavailable")
    server = StandaloneAntflyServer(binary, "127.0.0.1", find_free_port(), pgwire=True)
    session = requests.Session()
    session.auth = ("admin", AUTH_BOOTSTRAP_PASSWORD)
    session.headers["Content-Type"] = "application/json"
    base = server.api_url.rstrip("/")
    main = "overlay_main_" + uuid.uuid4().hex
    branch = "overlay_branch_" + uuid.uuid4().hex
    graph = "overlay_graph_" + uuid.uuid4().hex
    try:

        def call(path, body=None, method="POST", accepted=(200, 201, 202, 204)):
            response = session.request(method, base + path, json=body, timeout=40)
            assert response.status_code in accepted, (
                path,
                response.status_code,
                response.text,
                server.log_path.read_text()[-6000:],
            )
            return response.json() if response.content else None

        def schema(columns):
            return {
                "storage_mode": "relational",
                "default_type": "row",
                "column_defaults": [],
                "generated_columns": [],
                "document_schemas": {
                    "row": {
                        "schema": {
                            "type": "object",
                            "properties": columns,
                            "required": [],
                            "additionalProperties": False,
                        }
                    }
                },
            }

        text = {"type": "keyword", "nullable": True, "x-antfly-sql-type": "text"}
        flag = {"type": "boolean", "nullable": True, "x-antfly-sql-type": "boolean"}
        columns = {"id": text, "title": text, "tenant": text}
        call(f"/tables/{main}", {"num_shards": 1, "schema": schema(columns)})
        call(
            f"/tables/{branch}",
            {"num_shards": 1, "schema": schema({**columns, "deleted": flag})},
        )
        for table in (main, branch):
            call(
                f"/tables/{table}/indexes/links",
                {"type": "graph", "edge_types": [{"name": "knows"}]},
            )

        def row(key, title, **more):
            return {"id": key, "title": title, "tenant": "visible", **more}

        def edge(source, target):
            return {
                "index_name": "links",
                "source": source,
                "target": target,
                "edge_type": "knows",
                "edge_id": f"{source}-{target}",
            }

        call(
            f"/tables/{main}/batch",
            {
                "sync_level": "full_index",
                "inserts": {
                    key: row(key, title)
                    for key, title in (
                        ("a", "Alpha"),
                        ("b", "Beta"),
                        ("c", "Gamma"),
                        ("d", "Delta"),
                    )
                },
                "graph_writes": [
                    edge("a", "b"),
                    edge("a", "c"),
                    edge("c", "b"),
                    edge("d", "b"),
                ],
            },
        )
        # The branch changes a and drops its edge to b, deletes d and adds e.
        call(
            f"/tables/{branch}/batch",
            {
                "sync_level": "full_index",
                "inserts": {
                    "a": row("a", "Alpha2", deleted=False),
                    "d": {"id": "d", "tenant": "visible", "deleted": True},
                    "e": row("e", "Epsilon", deleted=False),
                },
                "graph_writes": [edge("a", "c"), edge("e", "b")],
            },
        )

        def knows(name, source):
            return {
                "name": name,
                "index": "links",
                "source_label": source,
                "target_label": "Document",
                "stored_type": "knows",
            }

        call(
            f"/graphs/{graph}",
            {
                "labels": [
                    {"name": "Document", "table": main},
                    {
                        "name": "Branch",
                        "table": branch,
                        "overlay_of": "Document",
                        "tombstone": "deleted",
                    },
                ],
                "relationships": [
                    knows("KNOWS", "Document"),
                    knows("KNOWS_BRANCH", "Branch"),
                ],
            },
        )

        def query(text, accepted=(200,)):
            return call(f"/graphs/{graph}/query", {"query": text}, accepted=accepted)

        def values(text):
            return [[cell["value"] for cell in r] for r in query(text)["rows"]]

        assert values("MATCH (n:Document) RETURN n.id,n.title ORDER BY n.id") == [
            ["a", "Alpha2"],
            ["b", "Beta"],
            ["c", "Gamma"],
            ["e", "Epsilon"],
        ]
        assert values("MATCH (n:Document {title:'Alpha'}) RETURN n.id") == []
        assert values("MATCH (n:Document) RETURN count(*)") == [["4"]]
        assert values(
            "MATCH (n:Document) WHERE n.title STARTS WITH 'A' RETURN count(n)"
        ) == [["1"]]
        assert values(
            "MATCH (x:Document)-[:KNOWS]->(y:Document {id:'b'}) RETURN x.id ORDER BY x.id"
        ) == [["c"], ["e"]]
        assert values(
            "MATCH (x:Document {id:'a'}), (y:Document {id:'c'}) MATCH (x)-[:KNOWS]->(y) RETURN y.id"
        ) == [["c"]]
        assert (
            values(
                "MATCH (x:Document {id:'a'}), (y:Document {id:'b'}) MATCH (x)-[:KNOWS]->(y) RETURN y.id"
            )
            == []
        )
        assert values(
            "MATCH (x:Document {id:'c'})-[:KNOWS*1..2]-(y:Document) RETURN DISTINCT y.id ORDER BY y.id"
        ) == [["a"], ["b"], ["e"]]
        statement = (
            f"SELECT g.id FROM GRAPH_TABLE({graph} MATCH (x IS Document)-[r IS KNOWS]->(y IS Document) "
            "WHERE y.id='b' COLUMNS (x.id AS id)) g ORDER BY g.id"
        )
        assert call("/sql", {"statement": statement})["rows"] == [["c"], ["e"]]
        # Index order is merged across the layers.
        assert values("MATCH (n:Document) RETURN n.title ORDER BY n.title LIMIT 2") == [
            ["Alpha2"],
            ["Beta"],
        ]
        assert values(
            "MATCH (n:Document) RETURN n.title ORDER BY n.title DESC LIMIT 2"
        ) == [["Gamma"], ["Epsilon"]]

        # Writes go to the overlay table; the table below never changes.
        call(
            f"/tables/{main}/batch",
            {
                "sync_level": "full_index",
                "inserts": {"g": row("g", "Eta")},
                "graph_writes": [edge("g", "b")],
            },
        )

        def write(text):
            body = {"query": text, "write_request_id": uuid.uuid4().hex}
            return call(f"/graphs/{graph}/query", body)

        def stored(table, key):
            found = call(
                "/sql", {"statement": f"SELECT title FROM {table} WHERE id='{key}'"}
            )
            return found["rows"]

        callers = "MATCH (x:Document)-[:KNOWS]->(y:Document {id:'b'}) RETURN x.id ORDER BY x.id"
        # An update copies the document up with the relationships it owns.
        write("MATCH (n:Document {id:'g'}) SET n.title='Eta2'")
        assert values("MATCH (n:Document {id:'g'}) RETURN n.title") == [["Eta2"]]
        assert values(callers) == [["c"], ["e"], ["g"]]
        assert stored(main, "g") == [["Eta"]]
        assert stored(branch, "g") == [["Eta2"]]
        # Deleting a document the base holds leaves a tombstone above it.
        write("MATCH (n:Document {id:'g'}) DETACH DELETE n")
        assert values("MATCH (n:Document {id:'g'}) RETURN n.title") == []
        assert values(callers) == [["c"], ["e"]]
        assert stored(main, "g") == [["Eta"]]
        write("MATCH (n:Document {id:'b'}) SET n.title='Beta2'")
        assert stored(main, "b") == [["Beta"]]
        write(
            "MATCH (y:Document {id:'b'}) CREATE (x:Document {id:'f',title:'Zeta',tenant:'visible'})-[:KNOWS]->(y)"
        )
        assert values(callers) == [["c"], ["e"], ["f"]]
        assert stored(main, "f") == []
        # A document only the overlay holds is deleted outright.
        write("MATCH (n:Document {id:'f'}) DETACH DELETE n")
        assert stored(branch, "f") == []
        assert values("MATCH (n:Document) RETURN n.id,n.title ORDER BY n.id") == [
            ["a", "Alpha2"],
            ["b", "Beta2"],
            ["c", "Gamma"],
            ["e", "Epsilon"],
        ]

        # A row policy on the table below filters its rows as usual.
        call(
            "/sql",
            {
                "statement": f"CREATE POLICY visible ON {main} USING (id<>'c') WITH CHECK (id<>'c')"
            },
        )
        call("/sql", {"statement": f"ALTER TABLE {main} ENABLE ROW LEVEL SECURITY"})
        deadline = time.monotonic() + 30
        while True:
            seen = query(
                "MATCH (n:Document) RETURN n.id ORDER BY n.id",
                accepted=(200, 403, 409, 503),
            )
            if seen.get("rows") == [
                [{"type": "string", "value": v}] for v in ("a", "b", "e")
            ]:
                break
            assert time.monotonic() < deadline, seen
            time.sleep(0.1)
        # One on the overlay hides its version and the version it replaces.
        call(
            "/sql",
            {
                "statement": f"CREATE POLICY visible ON {branch} USING (id<>'a') WITH CHECK (id<>'a')"
            },
        )
        call("/sql", {"statement": f"ALTER TABLE {branch} ENABLE ROW LEVEL SECURITY"})
        deadline = time.monotonic() + 30
        while True:
            seen = query(
                "MATCH (n:Document) RETURN n.id,n.title ORDER BY n.id",
                accepted=range(200, 600),
            )
            assert "Alpha" not in [
                cell["value"] for r in seen.get("rows", []) for cell in r
            ], seen
            if seen.get("rows") == [
                [{"type": "string", "value": key}, {"type": "string", "value": title}]
                for key, title in (("b", "Beta2"), ("e", "Epsilon"))
            ]:
                break
            assert time.monotonic() < deadline, seen
            time.sleep(0.1)
        assert values("MATCH (n:Document) RETURN count(*)") == [["2"]]
        assert values("MATCH (n:Document {id:'a'}) RETURN n.title") == []
        assert (
            values("MATCH (x:Document)-[:KNOWS]->(y:Document {id:'c'}) RETURN x.id")
            == []
        )
        assert call("/sql", {"statement": statement})["rows"] == [["e"]]
    finally:
        session.close()
        server.stop()


def test_overlay_search_ranks_layers_with_shared_statistics_and_counts_filters(
    backup_api,
):
    base = "overlay_rank_" + uuid.uuid4().hex
    branch = base + "_branch"
    graph = base + "_graph"
    created = []
    try:
        for table in (base, branch):
            backup_api.create_table(table)
            created.append(table)
        # "alpha" is rare below (2 of 12000); "zeta" exists only in the
        # overlay, whose single document would give every term the same low
        # weight if the overlay ranked with its own statistics.
        count = 12_000
        for start in range(0, count, 2000):
            backup_api.batch_write(
                base,
                inserts={
                    f"n{i:05d}": {
                        "id": f"n{i:05d}",
                        "body": "alpha" if i < 2 else "filler",
                        "kind": "function" if i % 2 else "type",
                        "line": i,
                    }
                    for i in range(start, min(start + 2000, count))
                },
                sync_level="full_index",
            )
        backup_api.batch_write(
            branch,
            inserts={"z": {"id": "z", "body": "zeta", "kind": "function", "line": 5}},
            sync_level="full_index",
        )
        backup_api.post(
            f"/graphs/{graph}",
            {
                "labels": [
                    {"name": "Document", "table": base},
                    {"name": "Branch", "table": branch, "overlay_of": "Document"},
                ],
                "relationships": [],
            },
        )
        created.append(graph)

        def query(text):
            return backup_api.post(f"/graphs/{graph}/query", {"query": text})

        ranked = query(
            f"CALL antfly.search('{base}', {{query:'body:alpha OR body:zeta',mode:'text',limit:3}}) "
            "YIELD node,score RETURN node.id,score"
        )
        ids = [row[0]["value"] for row in ranked["rows"]]
        scores = [float(row[1]["value"]) for row in ranked["rows"]]
        assert sorted(ids) == ["n00000", "n00001", "z"], ranked
        # One document in 12001 holds "zeta", two hold "alpha".
        assert ids[0] == "z", ranked
        assert scores[0] > scores[1] > 0, ranked

        # A filtered count folds at the owner without per-row interpreter
        # work, so it fits the default budget at any table size a scan does.
        def counted(text):
            result = query(text)
            assert result["complete"] is True, result
            return int(result["rows"][0][0]["value"])

        assert counted(
            "MATCH (n:Document) WHERE n.kind='function' RETURN count(n)"
        ) == (count // 2 + 1)
        assert counted("MATCH (n:Document) WHERE n.line >= 11000 RETURN count(*)") == (
            1000
        )
        assert (
            counted(
                "MATCH (n:Document {kind:'type'}) WHERE 10 <= n.line AND n.line < 20 RETURN count(n)"
            )
            == 5
        )
        assert (
            counted(
                "MATCH (n:Document) WHERE n.id STARTS WITH 'n0000' OR n.body = 'zeta' RETURN count(n)"
            )
            == 11
        )
        assert (
            counted(
                "MATCH (n:Document) WHERE NOT n.kind = 'type' AND n.missing IS NULL RETURN count(*)"
            )
            == count // 2 + 1
        )
    finally:
        if graph in created:
            backup_api.delete(f"/graphs/{graph}")
        for table in created:
            if table != graph:
                backup_api.delete_table(table)
