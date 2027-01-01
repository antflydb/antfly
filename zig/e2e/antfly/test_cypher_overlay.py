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


def test_overlay_label_reads_merge_layers_and_refuse_overlay_row_policies(monkeypatch):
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
        refused = query(
            "MATCH (n:Document {id:'b'}) SET n.title='x'", accepted=range(400, 600)
        )
        assert "CypherMutationsUnavailable" in str(refused), refused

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
        # One on the overlay could expose the row it replaces, so it is refused.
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
            if "CypherOverlayRowPolicyUnsupported" in str(seen):
                break
            assert time.monotonic() < deadline, seen
            time.sleep(0.1)
        hidden = session.post(base + "/sql", json={"statement": statement}, timeout=40)
        assert hidden.status_code >= 400, hidden.text
    finally:
        session.close()
        server.stop()
