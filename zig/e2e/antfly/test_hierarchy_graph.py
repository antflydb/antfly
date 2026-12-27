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

"""The `_hierarchy` graph reads extracted units from JSON graph queries and Cypher."""

import base64
import os
from pathlib import Path
from urllib.parse import quote

import conftest as harness
import pytest
import requests

from helpers import wait_until


def _cells(row):
    if isinstance(row, dict):
        return list(row.values())
    return [cell.get("value") if isinstance(cell, dict) else cell for cell in row]


@pytest.mark.e2e_resource("antfly_process")
@pytest.mark.parametrize(
    "storage_engine,num_shards", [("local", 1), ("local", 3), ("lite", 1)]
)
def test_hierarchy_graph_and_cypher_read_units_in_order(storage_engine, num_shards):
    binary = harness.resolve_binary_path(
        os.environ.get("ANTFLY_BIN", str(harness.DEFAULT_ANTFLY_BIN))
    )
    server = harness.StandaloneAntflyServer(
        binary, "127.0.0.1", 0, storage_engine=storage_engine
    )
    failed = True
    try:
        with requests.Session() as session:
            session.headers["Connection"] = "close"

            def request(method, path, body=None):
                return session.request(
                    method, server.api_url + path, json=body, timeout=60
                )

            def checked(method, path, body=None):
                response = request(method, path, body)
                assert response.ok, (path, response.text)
                return response.json()

            checked("POST", "/tables/docs", {"num_shards": num_shards})
            checked(
                "PUT",
                "/tables/docs/artifacts/document_units_v1/enrichment",
                {
                    "kind": "asset",
                    "field": "url",
                    "content_type": "application/json",
                    "producer": {
                        "type": "document_extraction",
                        "config": {
                            "source": {
                                "filename_field": "filename",
                                "content_type_field": "mime_type",
                                "version_field": "version",
                            },
                        },
                    },
                },
            )
            pdf = (
                Path(__file__).resolve().parents[2]
                / "lib/pdf/testdata/two_page_text_fixture.pdf"
            ).read_bytes()
            sources = [f"doc:{n}" for n in range(6)]
            checked(
                "POST",
                "/tables/docs/batch",
                {
                    "inserts": {
                        source: {
                            "filename": "two-pages.pdf",
                            "mime_type": "application/pdf",
                            "version": "1",
                            "url": "data:application/pdf;base64,"
                            + base64.b64encode(pdf).decode("ascii"),
                        }
                        for source in sources
                    },
                    "sync_level": "write",
                },
            )

            def ready(source):
                path = (
                    f"/tables/docs/documents/{quote(source, safe='')}"
                    "/artifacts/document_units_v1?detail=raw"
                )
                response = request("GET", path)
                if response.status_code == 404:
                    return None
                assert response.ok, response.text
                current = response.json()
                if (
                    current.get("unit_count") == 2
                    and current.get("merge_status") == "converged"
                ):
                    return current
                return None

            for source in sources:
                assert wait_until(lambda: ready(source), timeout_s=60, interval_s=0.1)

            source = sources[-1]
            browse = checked(
                "POST",
                "/tables/docs/query",
                {
                    "fields": ["provenance.page_number"],
                    "hierarchy": {
                        "children": {
                            "parent": {"level": "source", "id": source},
                            "level": "unit",
                        }
                    },
                    "order_by": [{"field": "_hierarchy.position"}],
                    "limit": 10,
                },
            )["responses"][0]["hits"]["hits"]
            units = [hit["_id"] for hit in browse]
            assert len(units) == 2

            # JSON graph: source -> units in position order, and back.
            def graph(name, spec):
                result = checked(
                    "POST",
                    "/tables/docs/query",
                    {"graph_queries": {name: spec}},
                )["responses"][0]
                return [node["key"] for node in result["graph_results"][name]["nodes"]]

            assert (
                graph(
                    "units",
                    {
                        "index": "_hierarchy",
                        "traverse": {
                            "start": {"keys": [source]},
                            "edge_types": ["_contains"],
                            "max_depth": 1,
                        },
                    },
                )
                == units
            )
            assert graph(
                "parent",
                {
                    "index": "_hierarchy",
                    "traverse": {
                        "start": {"keys": [units[1]]},
                        "direction": "in",
                        "max_depth": 1,
                    },
                },
            ) == [source]

            # Cypher: `_contains` with its position property.
            checked(
                "POST",
                "/graphs/docs_hierarchy",
                {
                    "labels": [
                        {"name": "Doc", "table": "docs"},
                        {
                            "name": "Unit",
                            "table": "docs",
                            "where": {"unit_type": "page"},
                        },
                    ],
                    "relationships": [
                        {
                            "name": "CONTAINS",
                            "index": "_hierarchy",
                            "source_label": "Doc",
                            "target_label": "Unit",
                            "stored_type": "_contains",
                        }
                    ],
                },
            )
            cypher = checked(
                "POST",
                "/graphs/docs_hierarchy/query",
                {
                    "query": "MATCH (d:Doc)-[c:CONTAINS]->(u:Unit) "
                    f"WHERE antfly.documentKey(d) = '{source}' "
                    "AND c.artifact = 'document_units_v1' "
                    "RETURN u.provenance.page_number, c.revision ORDER BY c.position"
                },
            )
            pages = [_cells(row) for row in cypher["rows"]]
            assert [str(row[0]) for row in pages] == ["1", "2"], cypher
            assert all(str(row[1]).startswith("source@") for row in pages), cypher
        failed = False
    finally:
        server.stop(test_failed=failed)
